//! The `db.optimize` job beside attention expiry, over the real SQLite adapter
//! and its stored due times, through real reopens.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::attention::{AttentionFacts, ResolutionReason};
use orch_core::store::{self, Caller, Lane, Principal, Storage, StorageExt};
use orch_core::test_support::assert_hermetic;
use orch_engine::attention::persist::Evaluator;
use orch_engine::maintenance::driver::{Driver, JobError, Stopped};
use orch_engine::maintenance::handlers::{DueTimes, Handlers, LeaseExpiry, WithOptimize};
use orch_engine::maintenance::jobs::wal::WalCheckpoint;
use orch_engine::maintenance::optimize::Optimizer;
use orch_engine::maintenance::prune::{EventPruner, Pruned, Retention};
use orch_engine::maintenance::timer::Job;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{self, CommitControl, CommitFault};
use orch_infra::sqlite::{
    ConnectionRole, DueJob, DueTimeStore, SqliteStorage, StorageOptions, Synchronous,
    open_connection,
};
use tokio_util::sync::CancellationToken;

const DAY: i64 = 86_400_000;
const NOW: i64 = 100 * DAY;
const NEXT: i64 = NOW + DAY;
const RETENTION: Duration = Duration::from_secs(90 * 86_400);
const WAIT: Duration = Duration::from_secs(60);
const PROJECT: &str = "p";
const DAEMON: &str = "";

struct Fixed(i64);

impl Clock for Fixed {
    fn now_ms(&self) -> i64 {
        self.0
    }
    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.0)
    }
}

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn open(root: &Path) -> (Arc<DataDir>, SqliteStorage, CommitControl) {
    assert_hermetic(root);
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let data = Arc::new(data);
    let (storage, control) = test_support::open(data.clone(), StorageOptions::default()).unwrap();
    (data, storage, control)
}

fn due_times(storage: &SqliteStorage, project: &str) -> DueTimeStore {
    storage.due_times(owner(project)).unwrap()
}

/// What the composition root will do: hand the job the adapter's operation.
struct Statistics {
    storage: SqliteStorage,
    passes: AtomicUsize,
}

#[async_trait]
impl Optimizer for Statistics {
    async fn optimize_database(&self, caller: Caller) -> store::Result<()> {
        self.passes.fetch_add(1, Ordering::SeqCst);
        self.storage.optimize_database(caller).await
    }
}

/// The adapter's due times. It stops the driver at the last expected save.
struct Due {
    store: DueTimeStore,
    after_attention_save: Option<Box<dyn Fn() + Send + Sync>>,
    /// Rolls back the COMMIT of the optimize save and hides the outcome.
    refuse: Option<CommitControl>,
    expected: usize,
    stop: CancellationToken,
    asked: Mutex<Vec<(Job, i64)>>,
}

#[async_trait]
impl DueTimes for Due {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        let key = match job {
            Job::ExpireAttention => DueJob::ExpireAttention,
            Job::OptimizeDb => DueJob::OptimizeDb,
            other => panic!("{other:?} is not scheduled here"),
        };
        if let (Job::OptimizeDb, Some(control)) = (job, &self.refuse) {
            control.arm(CommitFault::RolledBackUnknown).unwrap();
        }
        let result = self.store.save(key, due_at).await;
        if job == Job::ExpireAttention
            && result.is_ok()
            && let Some(check) = &self.after_attention_save
        {
            check();
        }
        let mut asked = self.asked.lock().unwrap();
        asked.push((job, due_at));
        if asked.len() == self.expected {
            self.stop.cancel();
        }
        result
    }
}

struct Unscheduled;

#[async_trait]
impl LeaseExpiry for Unscheduled {
    async fn pass(&self) -> Result<i64, JobError> {
        panic!("lease expiry is not scheduled here");
    }
}

#[async_trait]
impl EventPruner for Unscheduled {
    async fn prune(&self, _: Caller, _: Retention) -> store::Result<Pruned> {
        panic!("event pruning is not scheduled here");
    }
}

/// One daemon over the open database, for project `p`: attention expiry with the
/// optimize step, driven from the stored due times until `saves` were asked for.
async fn daemon(
    storage: &SqliteStorage,
    refuse: Option<CommitControl>,
    saves: usize,
    optimize_completed_at: i64,
    after_attention_save: Option<Box<dyn Fn() + Send + Sync>>,
) -> (Stopped, Vec<(Job, i64)>, usize) {
    let stop = CancellationToken::new();
    let store = due_times(storage, PROJECT);
    let stored: BTreeMap<Job, i64> = store
        .load()
        .await
        .unwrap()
        .into_iter()
        .map(|(key, due)| match key {
            DueJob::ExpireAttention => (Job::ExpireAttention, due),
            DueJob::OptimizeDb => (Job::OptimizeDb, due),
            other => panic!("{other:?} was not stored here"),
        })
        .collect();
    let due = Arc::new(Due {
        store,
        after_attention_save,
        refuse,
        expected: saves,
        stop: stop.clone(),
        asked: Mutex::default(),
    });
    let handlers = Handlers {
        storage: Arc::new(storage.clone()),
        caller: owner(PROJECT),
        clock: Arc::new(Fixed(NOW)),
        pruner: Arc::new(Unscheduled),
        retention: Retention::default(),
        expiry: Arc::new(Unscheduled),
        wal: WalCheckpoint::new(
            Arc::new(storage.clone()),
            owner(PROJECT),
            Arc::new(Fixed(NOW)),
            stop.clone(),
            i64::MAX,
        ),
        due: due.clone(),
    };
    let evaluator = Evaluator::new(Arc::new(storage.clone()), owner(PROJECT).principal);
    let attention = handlers.with_attention_expiry(&evaluator, RETENTION);
    let statistics = Statistics {
        storage: storage.clone(),
        passes: AtomicUsize::new(0),
    };
    let jobs = WithOptimize {
        jobs: &attention,
        optimizer: &statistics,
        clock: &Fixed(optimize_completed_at),
        caller: owner(PROJECT),
    };
    let grace = Duration::from_secs(5);
    let stopped = tokio::time::timeout(
        WAIT,
        Driver::new(stored).run(&jobs, &Fixed(NOW), stop, grace),
    )
    .await
    .expect("the expected saves were not asked for");
    let asked = due.asked.lock().unwrap().clone();
    (stopped, asked, statistics.passes.load(Ordering::SeqCst))
}

/// The stored due times of every queue: key, value and revision.
fn stored(data: &DataDir) -> Vec<(String, String, i64)> {
    let reader = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let mut statement = reader
        .prepare(
            "SELECT key, value, revision FROM daemon_config
             WHERE key LIKE 'maintenance/%' ORDER BY key",
        )
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn row(key: &str, value: i64, revision: i64) -> (String, String, i64) {
    (key.to_owned(), value.to_string(), revision)
}

/// Whether a pass has left planner statistics in the database.
fn has_statistics(data: &DataDir) -> bool {
    let reader = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    reader
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'sqlite_stat1'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        == 1
}

#[tokio::test]
async fn a_refused_optimize_save_repeats_the_pass_after_a_reopen() {
    const DUE: i64 = NOW - 1;
    let root = tempfile::tempdir().unwrap();
    let (data, storage, control) = open(root.path());
    due_times(&storage, PROJECT)
        .save(DueJob::OptimizeDb, DUE)
        .await
        .unwrap();
    assert!(!has_statistics(&data));

    // The pass commits its statistics, and then its due save rolls back.
    let (stopped, asked, passes) = daemon(&storage, Some(control), 1, NOW, None).await;
    assert_eq!((asked, passes), (vec![(Job::OptimizeDb, NEXT)], 1));
    assert_eq!(stopped.due[&Job::OptimizeDb], DUE);
    assert!(has_statistics(&data));
    assert_eq!(stored(&data), [row("maintenance/db.optimize", DUE, 1)]);
    storage.close().await.unwrap();
    drop((storage, data));

    let (data, storage, _) = open(root.path());
    assert_eq!(stored(&data), [row("maintenance/db.optimize", DUE, 1)]);
    let (stopped, asked, passes) = daemon(&storage, None, 1, NOW, None).await;
    assert_eq!((asked, passes), (vec![(Job::OptimizeDb, NEXT)], 1));
    assert_eq!(stopped.due[&Job::OptimizeDb], NEXT);
    storage.close().await.unwrap();
    drop((storage, data));

    let (data, storage, _) = open(root.path());
    assert!(has_statistics(&data));
    assert_eq!(stored(&data), [row("maintenance/db.optimize", NEXT, 2)]);
    storage.close().await.unwrap();
}

/// One item of `project`'s queue, resolved long enough ago to expire.
async fn seed_expired(storage: &SqliteStorage, project: &str) {
    let (facts, reason) = if project == DAEMON {
        (
            AttentionFacts::DiskFloor {
                subject: orch_core::store::attention::DiskSubject::DataDirectory,
                free_bytes: 1,
                floor_bytes: 2,
            },
            ResolutionReason::DiskSpaceRecovered,
        )
    } else {
        (
            AttentionFacts::DispatchOffWithWork {
                waiting_tasks: 1,
                oldest_waiting_at: 0,
            },
            ResolutionReason::DispatchEnabled,
        )
    };
    storage
        .transaction(owner(project), Lane::Maintenance, move |unit| {
            let item = unit.open_attention(&facts, 1)?;
            unit.resolve_attention(item.id, item.revision, reason, 2)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn items(storage: &SqliteStorage, project: &str) -> usize {
    let snapshot = storage.read(owner(project)).await.unwrap();
    snapshot
        .read_attention_page(orch_core::store::attention::AttentionFilter::All, None, 10)
        .await
        .unwrap()
        .items
        .len()
}

#[tokio::test]
async fn optimize_and_attention_expiry_each_save_only_their_own_key() {
    const OPTIMIZE_COMPLETED_AT: i64 = NOW + 1;
    const OPTIMIZE_NEXT: i64 = OPTIMIZE_COMPLETED_AT + DAY;
    let root = tempfile::tempdir().unwrap();
    let (data, storage, _) = open(root.path());
    for project in [PROJECT, DAEMON] {
        seed_expired(&storage, project).await;
    }
    for (project, key, due_at) in [
        (DAEMON, DueJob::ExpireAttention, NOW - 3),
        (PROJECT, DueJob::ExpireAttention, NOW - 2),
        (PROJECT, DueJob::OptimizeDb, NOW - 1),
    ] {
        due_times(&storage, project)
            .save(key, due_at)
            .await
            .unwrap();
    }

    let after_attention_save = {
        let data = Arc::clone(&data);
        move || {
            assert_eq!(
                stored(&data),
                [
                    row("maintenance/attention.expire", NOW - 3, 1),
                    row("maintenance/attention.expire/project/p", NEXT, 2),
                    row("maintenance/db.optimize", NOW - 1, 1),
                ],
                "only project attention may advance at its confirmed save"
            );
        }
    };
    let (stopped, asked, passes) = daemon(
        &storage,
        None,
        2,
        OPTIMIZE_COMPLETED_AT,
        Some(Box::new(after_attention_save)),
    )
    .await;
    assert_eq!(
        asked,
        [
            (Job::ExpireAttention, NEXT),
            (Job::OptimizeDb, OPTIMIZE_NEXT)
        ]
    );
    assert_eq!(passes, 1);
    assert!(has_statistics(&data));
    // Only the queue of the project that this daemon drives was expired.
    assert_eq!(items(&storage, PROJECT).await, 0);
    assert_eq!(items(&storage, DAEMON).await, 1);
    assert_eq!(
        stopped.due,
        BTreeMap::from([
            (Job::ExpireAttention, NEXT),
            (Job::OptimizeDb, OPTIMIZE_NEXT),
        ])
    );
    let expected = [
        row("maintenance/attention.expire", NOW - 3, 1),
        row("maintenance/attention.expire/project/p", NEXT, 2),
        row("maintenance/db.optimize", OPTIMIZE_NEXT, 2),
    ];
    assert_eq!(stored(&data), expected);
    storage.close().await.unwrap();
    drop((storage, data));

    let (data, storage, _) = open(root.path());
    assert_eq!(stored(&data), expected);
    storage.close().await.unwrap();
}
