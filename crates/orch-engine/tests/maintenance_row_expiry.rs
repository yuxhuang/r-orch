//! `context.expire` and `messages.expire` beside attention expiry, over the real
//! SQLite adapter, through real reopens. The adapter keeps no due time for the
//! two row jobs, so the fixture supplies those deadlines explicitly.

use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::storage::ContextEntry;
use orch_core::store::attention::{AttentionFacts, AttentionFilter, ResolutionReason};
use orch_core::store::{
    self, Caller, CommitEvidence, Entity, EntityKind, Filter, Lane, PageRequest, Principal,
    ReadSnapshot, Record, Sort, Storage, StorageExt, StoreError, WriteWork,
};
use orch_core::test_support::assert_hermetic;
use orch_domain::{Message, MessageChannel, MessageStatus};
use orch_engine::attention::persist::Evaluator;
use orch_engine::maintenance::driver::{Driver, JobError, Stopped};
use orch_engine::maintenance::handlers::{DueTimes, Handlers, LeaseExpiry, WithRowExpiry};
use orch_engine::maintenance::jobs::wal::WalCheckpoint;
use orch_engine::maintenance::prune::{EventPruner, Pruned, Retention};
use orch_engine::maintenance::timer::Job;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{DueJob, DueTimeStore, SqliteStorage, StorageOptions, test_support};
use tokio_util::sync::CancellationToken;

const DAY: i64 = 86_400_000;
const NOW: i64 = 100 * DAY;
const CONTEXT_PERIOD: i64 = 10_000;
const MESSAGE_PERIOD: i64 = 30_000;
const RETENTION: Duration = Duration::from_secs(90 * 86_400);
const WAIT: Duration = Duration::from_secs(60);
const PROJECT: &str = "p";
const OTHER: &str = "q";
/// Both are compared with the fixed clock, which reads in 1970.
const EXPIRED: &str = "1970-01-01T00:00:00.000Z";
const LIVE: &str = "2999-01-01T00:00:00.000Z";
const CONTEXT: Filter = Filter::Context { live_at: None };
const MESSAGES: Filter = Filter::Messages {
    recipient: None,
    participant: None,
};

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

fn open(root: &Path) -> (Arc<DataDir>, SqliteStorage) {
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
    let (storage, _) = test_support::open(data.clone(), StorageOptions::default()).unwrap();
    (data, storage)
}

/// Attention goes to the adapter. The stop comes with the last expected save.
struct Due {
    attention: DueTimeStore,
    rows: Arc<Mutex<BTreeMap<Job, i64>>>,
    refuse_rows: bool,
    expected: usize,
    stop: CancellationToken,
    asked: Mutex<Vec<(Job, i64)>>,
}

#[async_trait]
impl DueTimes for Due {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        let result = match job {
            Job::ExpireAttention => self.attention.save(DueJob::ExpireAttention, due_at).await,
            Job::ExpireContext | Job::ExpireMessages if self.refuse_rows => {
                Err(StoreError::CounterExhausted)
            }
            Job::ExpireContext | Job::ExpireMessages => {
                self.rows.lock().unwrap().insert(job, due_at);
                Ok(())
            }
            other => panic!("{other:?} is not scheduled here"),
        };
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

/// One inactive driver over the open database, for project `p`, with the clock at `now`,
/// driven from the stored due times until `saves` were asked for. The row steps
/// use `steps`.
async fn daemon(
    storage: &SqliteStorage,
    steps: Arc<dyn Storage>,
    now: i64,
    rows: &Arc<Mutex<BTreeMap<Job, i64>>>,
    refuse_rows: bool,
    saves: usize,
) -> (Stopped, Vec<(Job, i64)>) {
    let stop = CancellationToken::new();
    let attention_due = storage.due_times(owner(PROJECT)).unwrap();
    let mut stored = rows.lock().unwrap().clone();
    if let Some(&due) = attention_due
        .load()
        .await
        .unwrap()
        .get(&DueJob::ExpireAttention)
    {
        stored.insert(Job::ExpireAttention, due);
    }
    let due = Arc::new(Due {
        attention: attention_due,
        rows: rows.clone(),
        refuse_rows,
        expected: saves,
        stop: stop.clone(),
        asked: Mutex::default(),
    });
    let handlers = Handlers {
        storage: steps,
        caller: owner(PROJECT),
        clock: Arc::new(Fixed(now)),
        pruner: Arc::new(Unscheduled),
        retention: Retention::default(),
        expiry: Arc::new(Unscheduled),
        wal: WalCheckpoint::new(
            Arc::new(storage.clone()),
            owner(PROJECT),
            Arc::new(Fixed(now)),
            stop.clone(),
            i64::MAX,
        ),
        due: due.clone(),
    };
    let evaluator = Evaluator::new(Arc::new(storage.clone()), owner(PROJECT).principal);
    let attention = handlers.with_attention_expiry(&evaluator, RETENTION);
    let jobs = WithRowExpiry {
        jobs: &attention,
        handlers: &handlers,
        context_period: NonZeroU64::new(CONTEXT_PERIOD.unsigned_abs()).unwrap(),
        message_period: NonZeroU64::new(MESSAGE_PERIOD.unsigned_abs()).unwrap(),
    };
    let grace = Duration::from_secs(5);
    let stopped = tokio::time::timeout(
        WAIT,
        Driver::new(stored).run(&jobs, &Fixed(now), stop, grace),
    )
    .await
    .expect("the expected saves were not asked for");
    let asked = due.asked.lock().unwrap().clone();
    (stopped, asked)
}

fn context(id: String, expires: &str) -> Entity {
    Entity::Context(ContextEntry {
        key: id,
        value: "synthetic".into(),
        created_at: EXPIRED.into(),
        updated_at: EXPIRED.into(),
        ttl_ms: None,
        expires_at: Some(expires.into()),
    })
}

fn message(id: &str, expires: Option<&str>, delivered: Option<&str>) -> Entity {
    Entity::Message(Box::new(Message {
        id: id.into(),
        channel: MessageChannel::Direct,
        from_agent_id: "sender".into(),
        to_agent_id: Some("receiver".into()),
        subject: "synthetic".into(),
        body: "synthetic".into(),
        created_at: EXPIRED.into(),
        expires_at: expires.map(Into::into),
        status: MessageStatus::Pending,
        delivered_at: delivered.map(Into::into),
        team_id: None,
        reply_to: None,
    }))
}

async fn seed(storage: &SqliteStorage, project: &str, entities: Vec<Entity>) {
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            for entity in entities {
                unit.create(entity)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn records(storage: &SqliteStorage, project: &str, filter: &Filter) -> Vec<Record> {
    let snapshot = storage.read(owner(project)).await.unwrap();
    let mut request = PageRequest {
        limit: 100,
        sort: Sort::Id,
        ..PageRequest::default()
    };
    let mut records = Vec::new();
    loop {
        let page = snapshot.list(filter, &request).await.unwrap();
        records.extend(page.items);
        let Some(next) = page.next_cursor else {
            return records;
        };
        request.cursor = Some(next);
    }
}

fn ids(records: &[Record]) -> Vec<&str> {
    records.iter().map(|record| record.entity.id()).collect()
}

/// One item of the project's queue, resolved long enough ago to expire.
async fn seed_attention(storage: &SqliteStorage) {
    let facts = AttentionFacts::DispatchOffWithWork {
        waiting_tasks: 1,
        oldest_waiting_at: 0,
    };
    storage
        .transaction(owner(PROJECT), Lane::Maintenance, move |unit| {
            let item = unit.open_attention(&facts, 1)?;
            unit.resolve_attention(item.id, item.revision, ResolutionReason::DispatchEnabled, 2)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn attention_items(storage: &SqliteStorage) -> usize {
    let snapshot = storage.read(owner(PROJECT)).await.unwrap();
    snapshot
        .read_attention_page(AttentionFilter::All, None, 10)
        .await
        .unwrap()
        .items
        .len()
}

#[tokio::test]
async fn a_refused_row_expiry_save_is_replayed_after_a_reopen_and_deletes_no_live_row() {
    let root = tempfile::tempdir().unwrap();
    let (data, storage) = open(root.path());
    let entries = |expired: usize| {
        (0..expired)
            .map(|n| context(format!("old{n:03}"), EXPIRED))
            .chain([context("live".into(), LIVE)])
            .collect::<Vec<_>>()
    };
    // One more than a batch.
    seed(&storage, PROJECT, entries(101)).await;
    seed(
        &storage,
        PROJECT,
        vec![
            message("expired", Some(EXPIRED), None),
            message("delivered", None, Some(EXPIRED)),
            message("live", Some(LIVE), None),
        ],
    )
    .await;
    seed(&storage, OTHER, entries(1)).await;
    seed(&storage, OTHER, vec![message("other", Some(EXPIRED), None)]).await;
    seed_attention(&storage).await;
    let foreign = (
        records(&storage, OTHER, &CONTEXT).await,
        records(&storage, OTHER, &MESSAGES).await,
    );
    storage
        .due_times(owner(PROJECT))
        .unwrap()
        .save(DueJob::ExpireAttention, NOW - 3)
        .await
        .unwrap();
    let before = BTreeMap::from([
        (Job::ExpireContext, NOW - 2),
        (Job::ExpireMessages, NOW - 1),
    ]);
    let rows = Arc::new(Mutex::new(before.clone()));

    // Each pass commits its batch and then its due save is refused. The full
    // context batch asks to be due at once.
    let steps = Arc::new(storage.clone());
    let (stopped, asked) = daemon(&storage, steps, NOW, &rows, true, 3).await;
    assert_eq!(
        asked,
        [
            (Job::ExpireAttention, NOW + DAY),
            (Job::ExpireContext, NOW),
            (Job::ExpireMessages, NOW + MESSAGE_PERIOD),
        ]
    );
    for (&job, &due) in &before {
        assert_eq!(stopped.due[&job], due);
    }
    assert_eq!(*rows.lock().unwrap(), before);
    assert_eq!(
        ids(&records(&storage, PROJECT, &CONTEXT).await),
        ["live", "old100"]
    );
    let messages = records(&storage, PROJECT, &MESSAGES).await;
    assert_eq!(ids(&messages), ["live"]);
    assert_eq!(attention_items(&storage).await, 0);
    storage.close().await.unwrap();
    drop((storage, data));

    let (data, storage) = open(root.path());
    let steps = Arc::new(storage.clone());
    let (stopped, asked) = daemon(&storage, steps, NOW, &rows, false, 2).await;
    let after = BTreeMap::from([
        (Job::ExpireContext, NOW + CONTEXT_PERIOD),
        (Job::ExpireMessages, NOW + MESSAGE_PERIOD),
    ]);
    assert_eq!(asked, Vec::from_iter(after.clone()));
    assert_eq!(*rows.lock().unwrap(), after);
    for (&job, &due) in &after {
        assert_eq!(stopped.due[&job], due);
    }
    // Attention expiry completed before the reopen and is not due again.
    assert_eq!(stopped.due[&Job::ExpireAttention], NOW + DAY);
    let kept = records(&storage, PROJECT, &CONTEXT).await;
    assert_eq!(ids(&kept), ["live"]);
    assert_eq!(records(&storage, PROJECT, &MESSAGES).await, messages);
    storage.close().await.unwrap();
    drop((storage, data));

    let (_data, storage) = open(root.path());
    assert_eq!(records(&storage, PROJECT, &CONTEXT).await, kept);
    assert_eq!(records(&storage, PROJECT, &MESSAGES).await, messages);
    assert_eq!(records(&storage, OTHER, &CONTEXT).await, foreign.0);
    assert_eq!(records(&storage, OTHER, &MESSAGES).await, foreign.1);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn successful_full_row_expiry_batches_leave_only_the_remainder_for_a_fresh_driver() {
    let root = tempfile::tempdir().unwrap();
    let (data, storage) = open(root.path());
    let context_rows = (0..101)
        .map(|n| context(format!("old{n:03}"), EXPIRED))
        .chain([context("live".into(), LIVE)])
        .collect();
    let message_rows = (0..100)
        .map(|n| message(&format!("old{n:03}"), Some(EXPIRED), None))
        .chain([
            message("old100", None, Some(EXPIRED)),
            message("live", Some(LIVE), None),
        ])
        .collect();
    seed(&storage, PROJECT, context_rows).await;
    seed(&storage, PROJECT, message_rows).await;
    seed(
        &storage,
        OTHER,
        vec![
            context("old000".into(), EXPIRED),
            context("old100".into(), EXPIRED),
            message("old000", Some(EXPIRED), None),
            message("old100", None, Some(EXPIRED)),
        ],
    )
    .await;
    seed_attention(&storage).await;
    let foreign_attention_due = NOW - 4;
    for (project, due) in [(PROJECT, NOW - 3), (OTHER, foreign_attention_due)] {
        storage
            .due_times(owner(project))
            .unwrap()
            .save(DueJob::ExpireAttention, due)
            .await
            .unwrap();
    }
    let filters = [&CONTEXT, &MESSAGES];
    let mut expected = Vec::new();
    for filter in filters {
        let before = records(&storage, PROJECT, filter).await;
        let remainder = before
            .into_iter()
            .filter(|row| matches!(row.entity.id(), "live" | "old100"))
            .collect::<Vec<_>>();
        assert_eq!(ids(&remainder), ["live", "old100"]);
        expected.push((filter, remainder, records(&storage, OTHER, filter).await));
    }

    let initial = Arc::new(Mutex::new(BTreeMap::from([
        (Job::ExpireContext, NOW - 2),
        (Job::ExpireMessages, NOW - 1),
    ])));
    let (stopped, asked) =
        daemon(&storage, Arc::new(storage.clone()), NOW, &initial, false, 3).await;
    assert_eq!(
        asked,
        [
            (Job::ExpireAttention, NOW + DAY),
            (Job::ExpireContext, NOW),
            (Job::ExpireMessages, NOW),
        ]
    );
    assert!(stopped.interrupted.is_empty());
    for (job, due) in asked {
        assert_eq!(stopped.due[&job], due);
    }
    assert_eq!(attention_items(&storage).await, 0);
    storage.close().await.unwrap();
    drop((storage, data, initial, stopped));

    let (data, storage) = open(root.path());
    for (filter, remainder, foreign) in &expected {
        assert_eq!(&records(&storage, PROJECT, filter).await, remainder);
        assert_eq!(&records(&storage, OTHER, filter).await, foreign);
    }
    for (project, due) in [(PROJECT, NOW + DAY), (OTHER, foreign_attention_due)] {
        let deadlines = storage
            .due_times(owner(project))
            .unwrap()
            .load()
            .await
            .unwrap();
        assert_eq!(deadlines, BTreeMap::from([(DueJob::ExpireAttention, due)]));
    }

    // The row jobs have no SQLite deadline key. Bootstrap a fresh fixture
    // schedule at this clock, without handing over the first driver's state.
    let restart = Arc::new(Mutex::new(BTreeMap::from([
        (Job::ExpireContext, NOW),
        (Job::ExpireMessages, NOW),
    ])));
    let (stopped, asked) =
        daemon(&storage, Arc::new(storage.clone()), NOW, &restart, false, 2).await;
    let next = BTreeMap::from([
        (Job::ExpireContext, NOW + CONTEXT_PERIOD),
        (Job::ExpireMessages, NOW + MESSAGE_PERIOD),
    ]);
    assert_eq!(BTreeMap::from_iter(asked.iter().copied()), next);
    assert_eq!(asked.len(), next.len());
    assert!(stopped.interrupted.is_empty());
    for (job, due) in next {
        assert_eq!(stopped.due[&job], due);
    }
    assert_eq!(stopped.due[&Job::ExpireAttention], NOW + DAY);
    storage.close().await.unwrap();
    drop((storage, data));

    let (_data, storage) = open(root.path());
    for (filter, remainder, foreign) in expected {
        assert_eq!(records(&storage, PROJECT, filter).await, remainder[..1]);
        assert_eq!(records(&storage, OTHER, filter).await, foreign);
    }
    storage.close().await.unwrap();
}

/// What happens to the next write of a row step.
enum Between {
    /// The batch is applied and then rolled back.
    RollBack,
    /// Three candidates of the scan change before the batch is applied.
    Change,
}

struct Interposed {
    inner: SqliteStorage,
    between: Mutex<VecDeque<Between>>,
    /// The context rows of the project as each write found them.
    found: Mutex<Vec<usize>>,
}

#[async_trait]
impl Storage for Interposed {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        let found = records(&self.inner, PROJECT, &CONTEXT).await.len();
        self.found.lock().unwrap().push(found);
        let between = self.between.lock().unwrap().pop_front();
        match between {
            Some(Between::RollBack) => {
                let work: WriteWork = Box::new(move |unit| {
                    work(unit)?;
                    Err(StoreError::CounterExhausted)
                });
                self.inner.write(caller, lane, work).await
            }
            Some(Between::Change) => {
                self.inner
                    .transaction(owner(PROJECT), Lane::Entities, |unit| {
                        let kind = EntityKind::Context;
                        let updated = unit.get(kind, "old000")?.unwrap();
                        unit.update(context("old000".into(), LIVE), updated.revision)?;
                        let deleted = unit.get(kind, "old001")?.unwrap();
                        unit.delete(kind, "old001", deleted.revision)?;
                        let recreated = unit.get(kind, "old002")?.unwrap();
                        unit.delete(kind, "old002", recreated.revision)?;
                        unit.create(context("old002".into(), EXPIRED))?;
                        Ok(())
                    })
                    .await?;
                self.inner.write(caller, lane, work).await
            }
            None => self.inner.write(caller, lane, work).await,
        }
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        panic!("the row steps write no daemon-owned row");
    }
}

#[tokio::test]
async fn a_batch_short_of_stale_candidates_leaves_the_rest_to_the_next_scheduled_scan() {
    let root = tempfile::tempdir().unwrap();
    let (_data, storage) = open(root.path());
    // Two full pages of rows to keep sort before the ones to remove.
    let entries = (0..201)
        .map(|n| context(format!("kept{n:03}"), LIVE))
        .chain((0..101).map(|n| context(format!("old{n:03}"), EXPIRED)))
        .collect();
    seed(&storage, PROJECT, entries).await;
    let steps = Arc::new(Interposed {
        inner: storage.clone(),
        between: Mutex::new(VecDeque::from([Between::RollBack, Between::Change])),
        found: Mutex::default(),
    });
    let rows = Arc::new(Mutex::new(BTreeMap::from([(Job::ExpireContext, NOW - 1)])));

    // The rolled back batch saves nothing and is run again. That one removes
    // 97 of its 100 candidates, so it does not look full.
    let (_, asked) = daemon(&storage, steps.clone(), NOW, &rows, false, 1).await;
    assert_eq!(asked, [(Job::ExpireContext, NOW + CONTEXT_PERIOD)]);
    assert_eq!(*steps.found.lock().unwrap(), [302, 302]);
    let left = records(&storage, PROJECT, &CONTEXT).await;
    assert_eq!(left.len(), 204);
    assert_eq!(ids(&left)[201..], ["old000", "old002", "old100"]);

    let later = NOW + CONTEXT_PERIOD;
    let (_, asked) = daemon(&storage, steps.clone(), later, &rows, false, 1).await;
    assert_eq!(asked, [(Job::ExpireContext, later + CONTEXT_PERIOD)]);
    let left = records(&storage, PROJECT, &CONTEXT).await;
    assert_eq!(left.len(), 202);
    assert_eq!(ids(&left)[201..], ["old000"]);
    drop(steps);
    storage.close().await.unwrap();
}
