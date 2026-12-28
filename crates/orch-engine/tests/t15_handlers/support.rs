//! The real adapter behind the handlers, and what the tests observe it with.
//! Each decorator passes every request to the adapter and only records it, holds
//! it or, where a test says so, answers one thing in its place.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use orch_core::RunUsage;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::events::SequencedEvent;
use orch_core::store::finish::{RunFinish, RunOutcome, RunResult, TotalsDelta};
use orch_core::store::intents::IntentPayload;
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::store::request_keys::{KEY_TTL_MS, KeyCheck, RequestScope};
use orch_core::store::wal::{CheckpointCall, WalBacklog, WalStore};
use orch_core::store::{
    self, Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Storage, StorageExt, StoreError,
    WriteWork,
};
use orch_core::test_support::assert_hermetic;
use orch_domain::{Run, RunEvent, RunEventType, RunStatus};
use orch_engine::maintenance::driver::{Driver, JobError, Jobs, Stopped};
use orch_engine::maintenance::handlers::{DueTimes, Handlers, LeaseExpiry};
use orch_engine::maintenance::jobs::wal::{SIZE_TRIGGER_BYTES, WalCheckpoint};
use orch_engine::maintenance::prune::{EventPruner, Pruned, Retention};
use orch_engine::maintenance::timer::Job;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{self, CommitControl, OfflineDatabase};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use tokio::sync::Notify;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::level_filters::LevelFilter;

pub const DAY: i64 = 86_400_000;
pub const MINUTE: i64 = 60_000;
/// The UTC time at which every test's clock starts.
pub const T0: i64 = 1_800_000_000_000;
const GRACE: Duration = Duration::from_secs(5);
/// Far more than any wait here takes, so that only a fault reaches it.
const PATIENCE: Duration = Duration::from_secs(60);

const OP: &str = "task.update";
/// The largest result a request key keeps.
const LARGEST_RESULT: usize = 64 * 1024;

/// The size of a database page, which is what the backlog moves by.
pub const PAGE: u64 = 4096;
/// The backlog frames that are exactly the size trigger.
pub const TRIGGER_FRAMES: u64 = SIZE_TRIGGER_BYTES / PAGE;

/// The adapter's refusal of work that it could not admit in time, which a
/// loaded host can cause at any step.
pub fn overloaded(error: &StoreError) -> bool {
    format!("{error:?}").contains("\"overloaded\"")
}

pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap()
}

/// Wait for `done`, which other tasks or threads bring about.
pub async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < deadline, "never: {what}");
        sleep(Duration::from_millis(10)).await;
    }
}

/// A UTC clock that starts at [`T0`] and can be moved on by the test.
pub struct Utc {
    started: Option<Instant>,
    ahead_ms: AtomicI64,
}

impl Utc {
    fn new(started: Option<Instant>) -> Self {
        Self {
            started,
            ahead_ms: AtomicI64::new(0),
        }
    }

    pub fn advance(&self, ms: i64) {
        self.ahead_ms.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Clock for Utc {
    fn now_ms(&self) -> i64 {
        let elapsed = self.started.map_or(0, |start| start.elapsed().as_millis());
        T0 + i64::try_from(elapsed).unwrap() + self.ahead_ms.load(Ordering::SeqCst)
    }
    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

pub fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn key(number: usize) -> String {
    format!("test-{number:011}")
}

fn digest() -> String {
    "a".repeat(64)
}

/// A real database in a directory of its own.
pub struct Real {
    pub root: tempfile::TempDir,
    pub data: Arc<DataDir>,
    pub storage: SqliteStorage,
    pub control: CommitControl,
    pub clock: Arc<Utc>,
    /// Request keys written only to lengthen the log.
    ballast: AtomicUsize,
}

fn open(
    root: &tempfile::TempDir,
    clock: &Arc<Utc>,
) -> (Arc<DataDir>, SqliteStorage, CommitControl) {
    let data = Arc::new(
        DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap(),
    );
    let options = StorageOptions {
        clock: clock.clone(),
        ..StorageOptions::default()
    };
    let (storage, control) = test_support::open(data.clone(), options).unwrap();
    (data, storage, control)
}

impl Real {
    pub fn new() -> Self {
        Self::with_clock(true)
    }

    pub fn with_manual_clock() -> Self {
        Self::with_clock(false)
    }

    fn with_clock(running: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let clock = Arc::new(Utc::new(running.then(Instant::now)));
        let (data, storage, control) = open(&root, &clock);
        Self {
            root,
            data,
            storage,
            control,
            clock,
            ballast: AtomicUsize::new(1_000_000),
        }
    }

    /// Close the database and open it again, as a restart does. The clock goes
    /// on. Everything built over the old storage must have been dropped.
    pub async fn reopen(self) -> Self {
        let Self {
            root,
            data,
            storage,
            control,
            clock,
            ballast,
        } = self;
        storage.close().await.unwrap();
        drop((storage, control, data));
        let (data, storage, control) = open(&root, &clock);
        Self {
            root,
            data,
            storage,
            control,
            clock,
            ballast,
        }
    }

    /// Reopen, and also give the stored due-time rows as they are while the
    /// database is closed: every column, with its SQLite storage class.
    pub async fn reopen_reading_due(self) -> (Self, Vec<String>) {
        let offline = OfflineDatabase::close(self.storage.clone()).await.unwrap();
        let rows = tokio::task::spawn_blocking(move || offline.rows())
            .await
            .unwrap()
            .unwrap();
        let due = rows.tables()["daemon_config"]
            .iter()
            .filter(|row| row.contains("maintenance/"))
            .cloned()
            .collect();
        (self.reopen().await, due)
    }

    /// A read snapshot. A refused admission is asked again.
    pub async fn snapshot(&self) -> Box<dyn ReadSnapshot> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            match self.storage.read(owner()).await {
                Ok(snapshot) => return snapshot,
                Err(error) if overloaded(&error) && Instant::now() < deadline => {
                    sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("no read snapshot: {error:?}"),
            }
        }
    }

    pub fn database(&self) -> PathBuf {
        self.data.database_path()
    }

    /// Request keys `from..from + count`, stored at `created_at`.
    pub async fn keys(&self, from: usize, count: usize, created_at: i64) {
        self.keys_with(from, count, created_at, "stored".into())
            .await;
    }

    /// Request keys `0..count` that have just expired, each with a result of
    /// the largest size, so that few rows make a long log.
    pub async fn expired_large_keys(&self, count: usize) {
        self.keys_with(0, count, T0 - KEY_TTL_MS, "r".repeat(LARGEST_RESULT))
            .await;
    }

    async fn keys_with(&self, from: usize, count: usize, created_at: i64, result: String) {
        self.storage
            .transaction(owner(), Lane::Maintenance, move |unit| {
                for number in from..from + count {
                    let scope = RequestScope::of(unit.caller(), &key(number))?;
                    unit.store_request_key(&scope, OP, &digest(), &result, created_at)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    /// How many of the keys `from..from + count` are still stored.
    pub async fn keys_left(&self, from: usize, count: usize) -> usize {
        self.storage
            .transaction(owner(), Lane::Maintenance, move |unit| {
                let mut left = 0;
                for number in from..from + count {
                    let scope = RequestScope::of(unit.caller(), &key(number))?;
                    // Long before any expiry, so only deletion hides a row.
                    let found = unit.check_request_key(&scope, OP, &digest(), 0)?;
                    left += usize::from(found != KeyCheck::New);
                }
                Ok(left)
            })
            .await
            .unwrap()
    }

    /// Intents that finished at `done_at`.
    pub async fn intents(&self, count: usize, done_at: i64) -> Vec<u64> {
        self.storage
            .transaction(owner(), Lane::Maintenance, move |unit| {
                (0..count)
                    .map(|number| {
                        let payload = IntentPayload::WorkspaceRemove {
                            task: format!("t{number}"),
                        };
                        let id = unit.add_intent(&payload, done_at)?.id;
                        unit.finish_intent(id, done_at)?;
                        Ok(id)
                    })
                    .collect()
            })
            .await
            .unwrap()
    }

    pub async fn intents_left(&self, ids: &[u64]) -> usize {
        let snapshot = self.snapshot().await;
        let mut left = 0;
        for &id in ids {
            left += usize::from(snapshot.read_intent(id).await.unwrap().is_some());
        }
        left
    }

    /// A run with `events` events and a result, finished at `finished_at`
    /// unless `status` is `Running`.
    pub async fn run(&self, id: &'static str, status: RunStatus, finished_at: i64, events: u64) {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id": id, "task_id": format!("t-{id}"), "agent_id": format!("a-{id}"),
            "attempt": 1, "status": "preparing", "started_at": iso_from_epoch_ms(finished_at),
            "workspace_path": "/synthetic", "prompt": "synthetic"
        }))
        .unwrap();
        let batch: Vec<SequencedEvent> = (1..=events)
            .map(|seq| SequencedEvent {
                seq,
                event: RunEvent {
                    timestamp: iso_from_epoch_ms(finished_at),
                    event_type: RunEventType::AgentOutput,
                    data: serde_json::json!({ "seq": seq }),
                },
            })
            .collect();
        self.storage
            .transaction(owner(), Lane::Maintenance, move |unit| {
                let ClaimedRunOutcome::Granted { lease, .. } =
                    unit.allocate_claimed_run(run, finished_at)?
                else {
                    panic!("fresh allocation held");
                };
                unit.append_events(id, &lease.lineage, lease.epoch, &batch)?;
                if status != RunStatus::Running {
                    unit.finish_run(
                        &RunFinish {
                            run: id.into(),
                            lineage: lease.lineage,
                            epoch: lease.epoch,
                            outcome: RunOutcome {
                                status,
                                finished_at: iso_from_epoch_ms(finished_at),
                                error: None,
                                error_kind: None,
                                tokens: None,
                            },
                            usage: RunUsage::default(),
                            result: Some(RunResult {
                                summary: format!("result of {id}"),
                            }),
                            task: None,
                            agent: None,
                            retry: None,
                            totals: TotalsDelta::default(),
                            remove_workspace: false,
                        },
                        finished_at,
                    )?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    pub async fn events(&self, id: &str) -> usize {
        let snapshot = self.snapshot().await;
        snapshot.read_events(id, 0, 1_000).await.unwrap().len()
    }

    /// The uncopied frames of the log, as the port reports them.
    pub fn frames(&self) -> u64 {
        let bytes = self.storage.wal_backlog(owner()).unwrap().bytes;
        let bytes = bytes.expect("something has committed or been checkpointed");
        assert_eq!(bytes % PAGE, 0, "the backlog is whole pages");
        bytes / PAGE
    }

    async fn ballast(&self, result: usize) {
        let number = self.ballast.fetch_add(1, Ordering::SeqCst);
        self.storage
            .transaction(owner(), Lane::Maintenance, move |unit| {
                let scope = RequestScope::of(unit.caller(), &key(number))?;
                let result = "r".repeat(result);
                unit.store_request_key(&scope, OP, &digest(), &result, T0)
            })
            .await
            .unwrap();
    }

    /// Commit until exactly `target` frames are uncopied. Every write takes two
    /// pages or more, so the parity is put right while there is still room and
    /// the last frames are taken two at a time.
    pub async fn fill_to(&self, target: u64) {
        // Intents to finish: a row each, written over in place.
        let mut spare = self.intents_pending(40, T0).await.into_iter();
        loop {
            let now = self.frames();
            let room = target
                .checked_sub(now)
                .unwrap_or_else(|| panic!("filled past {target} to {now}"));
            match room {
                0 => return,
                // A result of the largest size takes about 20 frames.
                61.. => self.ballast(LARGEST_RESULT).await,
                // A result of two pages takes five frames.
                5.. if room % 2 == 1 => self.ballast(2 * PAGE as usize - 8).await,
                _ => {
                    assert_eq!(room % 2, 0, "{room} frames cannot be written");
                    let id = spare.next().expect("a spare intent");
                    self.storage
                        .transaction(owner(), Lane::Maintenance, move |unit| {
                            unit.finish_intent(id, T0)
                        })
                        .await
                        .unwrap();
                }
            }
        }
    }

    pub async fn intents_pending(&self, count: usize, created_at: i64) -> Vec<u64> {
        self.storage
            .transaction(owner(), Lane::Maintenance, move |unit| {
                (0..count)
                    .map(|number| {
                        let payload = IntentPayload::WorkspaceRemove {
                            task: format!("spare{number}"),
                        };
                        Ok(unit.add_intent(&payload, created_at)?.id)
                    })
                    .collect()
            })
            .await
            .unwrap()
    }

    /// Make a small log and copy all of it, so that the frames written next are
    /// counted from nothing and a copy of them can be credited.
    pub async fn settle_log(&self) {
        self.ballast(LARGEST_RESULT).await;
        let call = self.storage.checkpoint_wal(owner()).await.unwrap();
        assert!(matches!(call, CheckpointCall::Succeeded(_)), "{call:?}");
        assert_eq!(self.frames(), 0);
        // Fewer frames than the log held, which is how a new start is seen.
        self.ballast(0).await;
    }
}

/// One call of the job, as it reached the adapter.
#[derive(Debug, Clone, Copy)]
pub struct Call {
    pub started: Instant,
    pub ended: Option<Instant>,
    pub result: Option<CheckpointCall>,
}

/// The adapter's write-ahead-log port, recorded.
pub struct Log {
    real: SqliteStorage,
    /// When each sample was read and what the adapter answered.
    pub samples: Mutex<Vec<(Instant, Option<u64>)>>,
    pub calls: Mutex<Vec<Call>>,
    /// The next call waits here before it reaches the adapter.
    pub hold: Mutex<Option<Arc<Notify>>>,
    /// Answer every sample with this many bytes in place of the adapter's.
    pub scripted: Mutex<Option<u64>>,
}

#[async_trait]
impl WalStore for Log {
    fn wal_backlog(&self, caller: Caller) -> store::Result<WalBacklog> {
        let real = self.real.wal_backlog(caller)?;
        lock(&self.samples).push((Instant::now(), real.bytes));
        let bytes = lock(&self.scripted).or(real.bytes);
        Ok(WalBacklog { bytes, ..real })
    }

    async fn checkpoint_wal(&self, caller: Caller) -> store::Result<CheckpointCall> {
        let index = {
            let mut calls = lock(&self.calls);
            calls.push(Call {
                started: Instant::now(),
                ended: None,
                result: None,
            });
            calls.len() - 1
        };
        let hold = lock(&self.hold).take();
        if let Some(hold) = hold {
            hold.notified().await;
        }
        let result = self.real.checkpoint_wal(caller).await;
        let mut calls = lock(&self.calls);
        calls[index].ended = Some(Instant::now());
        calls[index].result = result.as_ref().ok().copied();
        result
    }
}

impl Log {
    pub fn sampled(&self) -> usize {
        lock(&self.samples).len()
    }

    pub fn answered(&self) -> usize {
        lock(&self.calls)
            .iter()
            .filter(|call| call.ended.is_some())
            .count()
    }
}

/// Due times kept in memory.
pub struct Due {
    clock: Arc<Utc>,
    pub stored: Mutex<BTreeMap<Job, i64>>,
    /// Every save that was asked for: when, which job and the due time.
    pub asked: Mutex<Vec<(i64, Job, i64)>>,
    /// Saves of these jobs store nothing and report a failure.
    pub refused: Mutex<Vec<Job>>,
    refusals: Mutex<Vec<Job>>,
    /// The next save waits here before it stores.
    pub hold: Mutex<Option<Arc<Notify>>>,
    saved: Notify,
}

impl Due {
    pub fn of(&self, job: Job) -> Vec<(i64, i64)> {
        lock(&self.asked)
            .iter()
            .filter(|&&(_, saved, _)| saved == job)
            .map(|&(when, _, due)| (when, due))
            .collect()
    }

    pub fn stored(&self, job: Job) -> Option<i64> {
        lock(&self.stored).get(&job).copied()
    }

    pub fn refusals(&self, job: Job) -> usize {
        lock(&self.refusals)
            .iter()
            .filter(|&&seen| seen == job)
            .count()
    }

    /// Wait for a new acknowledged time. A test has only one save waiter.
    pub async fn wait_for_save(&self, job: Job, previous: Option<i64>) -> i64 {
        tokio::time::timeout(PATIENCE, async {
            loop {
                if let Some(due) = self.stored(job).filter(|&due| Some(due) != previous) {
                    return due;
                }
                self.saved.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{job:?}: no acknowledged save after {previous:?}; attempts: {:?}; fixture refusals: {}",
                self.of(job),
                self.refusals(job)
            )
        })
    }

    pub async fn attempt(&self, job: Job, due_at: i64) -> store::Result<()> {
        lock(&self.asked).push((self.clock.now_ms(), job, due_at));
        let hold = lock(&self.hold).take();
        if let Some(hold) = hold {
            hold.notified().await;
        }
        if lock(&self.refused).contains(&job) {
            lock(&self.refusals).push(job);
            return Err(StoreError::CounterExhausted);
        }
        Ok(())
    }

    pub fn confirm(&self, job: Job, due_at: i64) {
        lock(&self.stored).insert(job, due_at);
        self.saved.notify_one();
    }
}

#[async_trait]
impl DueTimes for Due {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.attempt(job, due_at).await?;
        self.confirm(job, due_at);
        Ok(())
    }
}

/// The adapter as the handlers write through it, counting their transactions.
pub struct Writes {
    real: SqliteStorage,
    pub count: AtomicUsize,
    pub rollback_next: AtomicBool,
}

#[async_trait]
impl Storage for Writes {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.real.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        assert_eq!(lane, Lane::Maintenance);
        self.count.fetch_add(1, Ordering::SeqCst);
        let work = if self.rollback_next.swap(false, Ordering::SeqCst) {
            Box::new(move |unit: &mut dyn store::UnitOfWork| {
                work(unit)?;
                Err(StoreError::InvalidIntent("synthetic rollback".into()))
            })
        } else {
            work
        };
        self.real.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        panic!("no handler of these writes for the daemon");
    }
}

/// The adapter's prune, recording the passes.
pub struct Pruner {
    real: SqliteStorage,
    /// For each pass, whether it completed. One that was not admitted is left
    /// out: it did not reach the database.
    pub passes: Mutex<Vec<bool>>,
}

#[async_trait]
impl EventPruner for Pruner {
    async fn prune(&self, caller: Caller, retention: Retention) -> store::Result<Pruned> {
        let done = self
            .real
            .prune_retained_run_events(caller, retention.success_days, retention.failed_days)
            .await;
        if !done.as_ref().is_err_and(overloaded) {
            lock(&self.passes).push(done.is_ok());
        }
        let (runs, events) = done?;
        Ok(Pruned { runs, events })
    }
}

/// Lease expiry has its own proofs; no test here schedules it.
struct Unscheduled;

#[async_trait]
impl LeaseExpiry for Unscheduled {
    async fn pass(&self) -> Result<i64, JobError> {
        panic!("lease expiry is not scheduled here");
    }
}

/// One `wal.checkpoint` record that the job logged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Logged {
    pub trigger: String,
    pub outcome: String,
    /// The frames the job credits to the call.
    pub copied: Option<u64>,
}

/// The records of the calls made while it is the thread's subscriber.
#[derive(Clone)]
pub struct Recorded(Arc<Mutex<Vec<Logged>>>);

impl Default for Recorded {
    fn default() -> Self {
        LazyLock::force(&ANCHOR);
        Self(Arc::default())
    }
}

/// Registered before the first recorder and kept for the life of the process.
/// While only one subscriber is registered, `tracing` asks just the thread that
/// first reaches a logging statement whether to listen, and caches the answer,
/// so a test without a recorder can switch off what another test records. With
/// this one kept, every recorder is at least the second, and all are asked.
static ANCHOR: LazyLock<tracing::Dispatch> = LazyLock::new(|| tracing::Dispatch::new(Off));

/// Listens to nothing and is never a thread's subscriber. Its hint keeps every
/// statement unreached, so uncached, while it is the only one registered.
struct Off;

impl tracing::Subscriber for Off {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }
    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::OFF)
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

impl Recorded {
    pub fn calls(&self) -> Vec<Logged> {
        lock(&self.0).clone()
    }

    pub fn triggers(&self) -> Vec<String> {
        self.calls().into_iter().map(|call| call.trigger).collect()
    }

    pub fn outcomes(&self) -> Vec<(String, Option<u64>)> {
        self.calls()
            .into_iter()
            .map(|call| (call.outcome, call.copied))
            .collect()
    }
}

#[derive(Default)]
struct Fields {
    trigger: Option<String>,
    outcome: Option<String>,
    record: Option<String>,
}

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "record" {
            self.record = Some(format!("{value:?}"));
        }
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        match field.name() {
            "trigger" => self.trigger = Some(value.into()),
            "outcome" => self.outcome = Some(value.into()),
            _ => {}
        }
    }
}

/// The record's own `copied`, which comes before the frame counts.
fn credited(record: &str) -> Option<u64> {
    let (_, rest) = record.split_once("copied: ").expect("a record has copied");
    let rest = rest.strip_prefix("Some(")?;
    Some(rest.split_once(')').unwrap().0.parse().unwrap())
}

impl tracing::Subscriber for Recorded {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        if let (Some(trigger), Some(outcome), Some(record)) =
            (fields.trigger, fields.outcome, fields.record)
        {
            lock(&self.0).push(Logged {
                trigger,
                outcome,
                copied: credited(&record),
            });
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// The handlers over one [`Real`] database, wired as the daemon would.
pub struct Wired {
    pub handlers: Handlers,
    pub log: Arc<Log>,
    pub due: Arc<Due>,
    pub writes: Arc<Writes>,
    pub pruner: Arc<Pruner>,
    pub stop: CancellationToken,
    clock: Arc<Utc>,
}

impl Wired {
    /// `stored` is what an earlier daemon confirmed.
    pub fn new(real: &Real, stored: BTreeMap<Job, i64>) -> Self {
        let stop = CancellationToken::new();
        let clock = real.clock.clone();
        let log = Arc::new(Log {
            real: real.storage.clone(),
            samples: Mutex::default(),
            calls: Mutex::default(),
            hold: Mutex::default(),
            scripted: Mutex::default(),
        });
        let due = Arc::new(Due {
            clock: clock.clone(),
            stored: Mutex::new(stored),
            asked: Mutex::default(),
            refused: Mutex::default(),
            refusals: Mutex::default(),
            hold: Mutex::default(),
            saved: Notify::new(),
        });
        let writes = Arc::new(Writes {
            real: real.storage.clone(),
            count: AtomicUsize::new(0),
            rollback_next: AtomicBool::new(false),
        });
        let pruner = Arc::new(Pruner {
            real: real.storage.clone(),
            passes: Mutex::default(),
        });
        let handlers = Handlers {
            storage: writes.clone(),
            caller: owner(),
            clock: clock.clone(),
            pruner: pruner.clone(),
            retention: Retention::default(),
            expiry: Arc::new(Unscheduled),
            // The driver holds the live due time.
            wal: WalCheckpoint::new(log.clone(), owner(), clock.clone(), stop.clone(), i64::MAX),
            due: due.clone(),
        };
        Self {
            handlers,
            log,
            due,
            writes,
            pruner,
            stop,
            clock,
        }
    }

    /// Drive from `due` while `meanwhile` runs, then ask for a stop.
    pub async fn drive(
        &self,
        due: impl IntoIterator<Item = (Job, i64)>,
        meanwhile: impl Future<Output = ()>,
    ) -> Stopped {
        self.run(Driver::new(due.into_iter().collect()), meanwhile)
            .await
    }

    /// Run `driver` while `meanwhile` runs, then ask for a stop.
    pub async fn run(&self, driver: Driver, meanwhile: impl Future<Output = ()>) -> Stopped {
        self.run_over(&self.handlers, driver, meanwhile).await
    }

    /// The same over `jobs`, which a test composes around the handlers.
    pub async fn run_over(
        &self,
        jobs: &dyn Jobs,
        driver: Driver,
        meanwhile: impl Future<Output = ()>,
    ) -> Stopped {
        let (stopped, ()) = tokio::join!(
            driver.run(jobs, self.clock.as_ref(), self.stop.clone(), GRACE),
            async {
                meanwhile.await;
                self.stop.cancel();
            }
        );
        stopped
    }
}
