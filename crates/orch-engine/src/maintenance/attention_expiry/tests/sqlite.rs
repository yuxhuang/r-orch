use super::*;
use crate::maintenance::driver::Driver;
use crate::maintenance::handlers::{DueTimes, Handlers, tests::fixture_handlers};
use crate::maintenance::timer::Job;
use orch_core::store;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{self, CommitControl, CommitFault};
use orch_infra::sqlite::{DueJob, DueTimeStore, SqliteStorage, StorageOptions};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;
use tokio_util::sync::CancellationToken;

const JOB: Job = Job::ExpireAttention;
const KEY: DueJob = DueJob::ExpireAttention;
const WAIT: Duration = Duration::from_secs(10);

fn open_sqlite(path: &Path) -> (Arc<SqliteStorage>, CommitControl) {
    let data = DataDir::acquire(
        path,
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let (storage, control) = test_support::open(Arc::new(data), StorageOptions::default()).unwrap();
    (Arc::new(storage), control)
}

async fn seed_queue(storage: &SqliteStorage, project: &str, old: usize) {
    seed_resolved(storage, project, CUTOFF - 1, old).await;
    seed_resolved(storage, project, CUTOFF, 1).await;
    seed_resolved(storage, project, CUTOFF + 1, 1).await;
    let facts = if project.is_empty() {
        disk()
    } else {
        waiting()
    };
    storage
        .transaction(caller(project), Lane::Maintenance, move |unit| {
            let row = unit.open_attention(&facts, CUTOFF - 2)?;
            unit.ack_attention(row.id, row.revision, CUTOFF - 1)?;
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn sqlite_reopen_preserves_the_full_batch_and_expires_only_the_remainder() {
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    let path = root.path().join("data");
    let (storage, _) = open_sqlite(&path);
    let s = storage.as_ref();
    seed_resolved(s, PROJECT, CUTOFF - 1, MAX_ATTENTION_DELETE + 1).await;
    s.transaction(caller(PROJECT), Lane::Maintenance, |unit| {
        // Both were opened before the cutoff, but neither was resolved before it.
        for resolved_at in [CUTOFF, CUTOFF + 1] {
            let item = unit.open_attention(&waiting(), CUTOFF - 1)?;
            unit.resolve_attention(
                item.id,
                item.revision,
                ResolutionReason::DispatchEnabled,
                resolved_at,
            )?;
        }
        let seen = unit.open_attention(&stranded("run_acknowledged"), 1)?;
        unit.ack_attention(seen.id, seen.revision, 2)?;
        unit.open_attention(&stranded("run_open"), 1)?;
        Ok(())
    })
    .await
    .unwrap();
    seed_resolved(s, FOREIGN, CUTOFF - 1, 1).await;
    seed_resolved(s, DAEMON, CUTOFF - 1, 1).await;
    let (foreign, daemon) = (rows(s, FOREIGN).await, rows(s, DAEMON).await);
    let before = rows(s, PROJECT).await;
    assert_eq!(before.len(), MAX_ATTENTION_DELETE + 5);
    // SQLite expires eligible items in numeric ID order.
    let after_full = &before[MAX_ATTENTION_DELETE..];
    let survivors = &after_full[1..];
    let evaluator = Evaluator::new(storage.clone(), principal());
    let expire = async |evaluator: &Evaluator| {
        step(evaluator, PROJECT, &Ticking::at(NOW), RETENTION)
            .await
            .unwrap()
    };

    assert_eq!(
        expire(&evaluator).await,
        Completion {
            deleted: MAX_ATTENTION_DELETE,
            next_due_at: NOW + 1,
        },
    );
    drop(evaluator);
    storage.close().await.unwrap();
    drop(storage);

    let (storage, _) = open_sqlite(&path);
    let s = storage.as_ref();
    assert_eq!(rows(s, PROJECT).await, after_full, "after reopening");
    let evaluator = Evaluator::new(storage.clone(), principal());
    for deleted in [1, 0] {
        assert_eq!(
            expire(&evaluator).await,
            Completion {
                deleted,
                next_due_at: NOW + 1 + DAY,
            },
        );
        assert_eq!(rows(s, PROJECT).await, survivors);
        assert_eq!(rows(s, FOREIGN).await, foreign);
        assert_eq!(rows(s, DAEMON).await, daemon);
    }
    drop(evaluator);
    storage.close().await.unwrap();
}

/// Give the expiry step different cutoff and completion times while keeping
/// the timer's eligibility clock independent of the step's two reads.
struct StepClock {
    reads: AtomicUsize,
    completed: i64,
}

impl Clock for StepClock {
    fn now_ms(&self) -> i64 {
        match self.reads.fetch_add(1, Ordering::SeqCst) {
            0 => NOW,
            _ => self.completed,
        }
    }

    fn now_iso(&self) -> String {
        orch_core::clock::iso_from_epoch_ms(self.completed)
    }
}

struct SaveOne {
    due: DueTimeStore,
    fault: Option<CommitControl>,
    stop: CancellationToken,
    attempted: Mutex<Vec<i64>>,
}

#[async_trait]
impl DueTimes for SaveOne {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        assert_eq!(job, JOB);
        self.attempted.lock().unwrap().push(due_at);
        if let Some(control) = &self.fault {
            // Only this separate commit is faulted. The real adapter must
            // distinguish the rolled-back deadline from a successful save.
            control.arm(CommitFault::RolledBackUnknown).unwrap();
        }
        let result = self.due.save(KEY, due_at).await;
        if self.fault.is_some() {
            assert!(
                matches!(&result, Err(error) if error.to_string().contains("daemon write did not commit")),
                "{result:?}"
            );
        } else {
            assert!(result.is_ok(), "{result:?}");
        }
        self.stop.cancel();
        result
    }
}

async fn pass(
    storage: &Arc<SqliteStorage>,
    project: &str,
    fault: Option<CommitControl>,
    completed: i64,
    attempted_due: i64,
) -> i64 {
    let stop = CancellationToken::new();
    let evaluator = Evaluator::new(storage.clone(), principal());
    let due = storage.due_times(caller(project)).unwrap();
    let driver = Driver::new(BTreeMap::from([(JOB, due.load().await.unwrap()[&KEY])]));
    let save = Arc::new(SaveOne {
        due,
        fault,
        stop: stop.clone(),
        attempted: Mutex::default(),
    });
    let clock = Arc::new(StepClock {
        reads: AtomicUsize::new(0),
        completed,
    });
    let defaults = fixture_handlers(&stop);
    let timer_clock = Ticking::at(NOW + 1);
    let handlers = Handlers {
        storage: storage.clone(),
        caller: caller(project),
        clock: clock.clone(),
        due: save.clone(),
        ..defaults
    };
    let jobs = handlers.with_attention_expiry(&evaluator, RETENTION);
    let stopped = tokio::time::timeout(WAIT, driver.run(&jobs, &timer_clock, stop, WAIT))
        .await
        .expect("one due pass and save must finish");
    assert_eq!(*save.attempted.lock().unwrap(), [attempted_due]);
    assert_eq!(clock.reads.load(Ordering::SeqCst), 2);
    stopped.due[&JOB]
}

async fn deadline(storage: &SqliteStorage, project: &str) -> i64 {
    storage
        .due_times(caller(project))
        .unwrap()
        .load()
        .await
        .unwrap()[&KEY]
}

async fn replay(project: &str, other: &str) {
    const FOREIGN: &str = "other";
    const FULL_DUE: i64 = NOW + 1;
    const REFUSED_AT: i64 = NOW + 2;
    const REPLAYED_AT: i64 = NOW + 3;
    const NEXT_DUE: i64 = REPLAYED_AT + DAY;
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    let path = root.path().join("data");
    let (storage, control) = open_sqlite(&path);
    for (queue, due, old) in [
        (project, NOW - 1, MAX_ATTENTION_DELETE + 1),
        (other, NOW - 2, 1),
        (FOREIGN, NOW - 3, 1),
    ] {
        seed_queue(&storage, queue, old).await;
        storage
            .due_times(caller(queue))
            .unwrap()
            .save(KEY, due)
            .await
            .unwrap();
    }
    let all = rows(storage.as_ref(), project).await;
    assert_eq!(all.len(), MAX_ATTENTION_DELETE + 4);
    let after_full = &all[MAX_ATTENTION_DELETE..];
    let survivors = &after_full[1..];
    let unrelated = [
        (other, NOW - 2, rows(storage.as_ref(), other).await),
        (FOREIGN, NOW - 3, rows(storage.as_ref(), FOREIGN).await),
    ];
    let check_others = async |storage: &SqliteStorage| {
        for (queue, due, items) in &unrelated {
            assert_eq!(deadline(storage, queue).await, *due);
            assert_eq!(&rows(storage, queue).await, items);
        }
    };

    assert_eq!(
        pass(&storage, project, None, FULL_DUE, FULL_DUE).await,
        FULL_DUE
    );
    assert_eq!(rows(storage.as_ref(), project).await, after_full);
    check_others(&storage).await;

    // A short batch commits its remaining deletion, then its due save rolls back.
    assert_eq!(
        pass(
            &storage,
            project,
            Some(control),
            REFUSED_AT,
            REFUSED_AT + DAY
        )
        .await,
        FULL_DUE
    );
    assert_eq!(rows(storage.as_ref(), project).await, survivors);
    assert_eq!(deadline(&storage, project).await, FULL_DUE);
    check_others(&storage).await;
    storage.close().await.unwrap();
    drop(storage);

    let (storage, _) = open_sqlite(&path);
    assert_eq!(deadline(&storage, project).await, FULL_DUE);
    assert_eq!(rows(storage.as_ref(), project).await, survivors);
    check_others(&storage).await;
    // The old deadline starts an empty pass. Only its completed save advances it.
    assert_eq!(
        pass(&storage, project, None, REPLAYED_AT, NEXT_DUE).await,
        NEXT_DUE
    );
    assert_eq!(rows(storage.as_ref(), project).await, survivors);
    storage.close().await.unwrap();
    drop(storage);

    let (storage, _) = open_sqlite(&path);
    assert_eq!(deadline(&storage, project).await, NEXT_DUE);
    assert_eq!(rows(storage.as_ref(), project).await, survivors);
    check_others(&storage).await;
    storage.close().await.unwrap();
}

#[tokio::test]
async fn named_attention_expiry_replays_after_a_refused_sqlite_save() {
    replay("p", "").await;
}

#[tokio::test]
async fn daemon_attention_expiry_replays_after_a_refused_sqlite_save() {
    replay("", "p").await;
}
