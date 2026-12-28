//! The handlers under the real driver. Due times are kept in memory, the clock
//! follows tokio's paused one and the steps run over the fake store.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use futures::future::pending;
use orch_core::store::fake::FakeStorage;
use orch_core::store::intents::{DONE_RETENTION_MS, IntentPayload};
use orch_core::store::request_keys::{KEY_TTL_MS, KeyCheck, RequestScope};
use orch_core::store::wal::{
    CheckpointCall, CheckpointExtent, CheckpointFacts, WalBacklog, WalFrames, WalStore,
};
use orch_core::store::{
    CommitEvidence, Lane, Principal, ReadSnapshot, StorageExt, StoreError, WriteWork,
};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;
use tracing::level_filters::LevelFilter;

use super::super::driver::{Driver, Stopped, TICK};
use super::super::jobs::wal::SIZE_TRIGGER_BYTES;
use super::super::prune::Pruned;
use super::*;

mod attention;
mod optimize;
mod row_expiry;

const GRACE: Duration = Duration::from_secs(5);
const SEC: Duration = Duration::from_secs(1);
/// The UTC time at which every test starts.
const T0: i64 = 1_800_000_000_000;
const MINUTE: i64 = 60_000;
const DAY: i64 = 86_400_000;
const OP: &str = "task.update";

/// UTC milliseconds `seconds` after the start.
fn at(seconds: i64) -> i64 {
    T0 + seconds * 1_000
}

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap()
}

/// Take one of the remaining scripted failures.
fn take(left: &AtomicUsize) -> bool {
    left.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
        .is_ok()
}

struct Utc(Instant);

impl Clock for Utc {
    fn now_ms(&self) -> i64 {
        T0 + i64::try_from(self.0.elapsed().as_millis()).unwrap()
    }
    fn now_iso(&self) -> String {
        orch_core::clock::iso_from_epoch_ms(self.now_ms())
    }
}

/// The fake store, with a say in what a write's caller learns.
#[derive(Default)]
struct Store {
    inner: FakeStorage,
    /// Writes the handlers asked for.
    writes: AtomicUsize,
    /// Writes that run their work and then roll it back.
    rollbacks: AtomicUsize,
    /// Writes that commit and then report a failure.
    lose_replies: AtomicUsize,
    /// The next write waits here before it reaches the store.
    held: Mutex<Option<Arc<Notify>>>,
}

#[async_trait]
impl Storage for Store {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        assert_eq!(lane, Lane::Maintenance);
        self.writes.fetch_add(1, Ordering::SeqCst);
        let held = lock(&self.held).take();
        if let Some(held) = held {
            held.notified().await;
        }
        let rollback = take(&self.rollbacks);
        self.inner
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    work(unit)?;
                    if rollback {
                        return Err(StoreError::CounterExhausted);
                    }
                    Ok(())
                }),
            )
            .await?;
        if take(&self.lose_replies) {
            return Err(StoreError::CounterExhausted);
        }
        Ok(())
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

struct Pruner {
    clock: Arc<Utc>,
    calls: Mutex<Vec<i64>>,
    failures: AtomicUsize,
    holds: AtomicBool,
}

#[async_trait]
impl EventPruner for Pruner {
    async fn prune(&self, _: Caller, _: Retention) -> store::Result<Pruned> {
        lock(&self.calls).push(self.clock.now_ms());
        if self.holds.load(Ordering::SeqCst) {
            pending::<()>().await;
        }
        if take(&self.failures) {
            return Err(StoreError::CounterExhausted);
        }
        Ok(Pruned { runs: 1, events: 2 })
    }
}

struct Expiry {
    clock: Arc<Utc>,
    calls: Mutex<Vec<i64>>,
    failures: AtomicUsize,
}

#[async_trait]
impl LeaseExpiry for Expiry {
    async fn pass(&self) -> Result<i64, JobError> {
        lock(&self.calls).push(self.clock.now_ms());
        if take(&self.failures) {
            return Err("incomplete pass".into());
        }
        Ok(self.clock.now_ms() + 10_000)
    }
}

/// The write-ahead log as the port shows it.
struct Log {
    clock: Arc<Utc>,
    bytes: Mutex<Option<u64>>,
    samples: Mutex<Vec<i64>>,
    calls: Mutex<Vec<i64>>,
    /// Answers in order. When empty, a call copies all.
    answers: Mutex<VecDeque<store::Result<CheckpointCall>>>,
    /// The next call does not return until this is notified.
    held: Mutex<Option<Arc<Notify>>>,
}

fn copied_all() -> CheckpointCall {
    let frames = WalFrames { log: 0, copied: 0 };
    CheckpointCall::Succeeded(CheckpointFacts {
        before: Some(frames),
        after: frames,
        extent: CheckpointExtent::Complete,
        oldest_read: None,
        interrupted_reads: 0,
    })
}

#[async_trait]
impl WalStore for Log {
    fn wal_backlog(&self, _: Caller) -> store::Result<WalBacklog> {
        lock(&self.samples).push(self.clock.now_ms());
        Ok(WalBacklog {
            bytes: *lock(&self.bytes),
            oldest_read: None,
        })
    }

    async fn checkpoint_wal(&self, _: Caller) -> store::Result<CheckpointCall> {
        lock(&self.calls).push(self.clock.now_ms());
        let held = lock(&self.held).take();
        if let Some(held) = held {
            held.notified().await;
        }
        lock(&self.answers)
            .pop_front()
            .unwrap_or_else(|| Ok(copied_all()))
    }
}

/// Due times kept in memory.
struct Due {
    clock: Arc<Utc>,
    stored: Mutex<BTreeMap<Job, i64>>,
    /// Every save that was asked for: when, which job and the due time.
    asked: Mutex<Vec<(i64, Job, i64)>>,
    /// Saves that store nothing and report a failure.
    refusals: AtomicUsize,
    /// Saves that store and then report a failure.
    lost_replies: AtomicUsize,
    /// The next save does not return until this is notified.
    held: Mutex<Option<Arc<Notify>>>,
}

impl Due {
    fn of(&self, job: Job) -> Vec<(i64, i64)> {
        lock(&self.asked)
            .iter()
            .filter(|&&(_, saved, _)| saved == job)
            .map(|&(when, _, due)| (when, due))
            .collect()
    }

    fn stored(&self, job: Job) -> Option<i64> {
        lock(&self.stored).get(&job).copied()
    }
}

#[async_trait]
impl DueTimes for Due {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        lock(&self.asked).push((self.clock.now_ms(), job, due_at));
        let held = lock(&self.held).take();
        if let Some(held) = held {
            held.notified().await;
        }
        if take(&self.refusals) {
            return Err(StoreError::CounterExhausted);
        }
        lock(&self.stored).insert(job, due_at);
        if take(&self.lost_replies) {
            return Err(StoreError::CounterExhausted);
        }
        Ok(())
    }
}

struct Fixture {
    clock: Arc<Utc>,
    store: Arc<Store>,
    pruner: Arc<Pruner>,
    expiry: Arc<Expiry>,
    log: Arc<Log>,
    due: Arc<Due>,
}

impl Fixture {
    fn new() -> Self {
        let clock = Arc::new(Utc(Instant::now()));
        Self {
            store: Arc::default(),
            pruner: Arc::new(Pruner {
                clock: clock.clone(),
                calls: Mutex::default(),
                failures: AtomicUsize::new(0),
                holds: AtomicBool::new(false),
            }),
            expiry: Arc::new(Expiry {
                clock: clock.clone(),
                calls: Mutex::default(),
                failures: AtomicUsize::new(0),
            }),
            log: Arc::new(Log {
                clock: clock.clone(),
                bytes: Mutex::new(Some(0)),
                samples: Mutex::default(),
                calls: Mutex::default(),
                answers: Mutex::default(),
                held: Mutex::default(),
            }),
            due: Arc::new(Due {
                clock: clock.clone(),
                stored: Mutex::default(),
                asked: Mutex::default(),
                refusals: AtomicUsize::new(0),
                lost_replies: AtomicUsize::new(0),
                held: Mutex::default(),
            }),
            clock,
        }
    }

    fn handlers(&self, stop: &CancellationToken) -> Handlers {
        Handlers {
            storage: self.store.clone(),
            caller: owner(),
            clock: self.clock.clone(),
            pruner: self.pruner.clone(),
            retention: Retention::default(),
            expiry: self.expiry.clone(),
            wal: WalCheckpoint::new(
                self.log.clone(),
                owner(),
                self.clock.clone(),
                stop.clone(),
                // The driver holds the live due time.
                i64::MAX,
            ),
            due: self.due.clone(),
        }
    }

    /// Drive from `due` while `meanwhile` runs, then ask for a stop.
    async fn drive_while(
        &self,
        due: impl IntoIterator<Item = (Job, i64)>,
        meanwhile: impl Future<Output = ()>,
    ) -> Stopped {
        let stop = CancellationToken::new();
        let handlers = self.handlers(&stop);
        let driver = Driver::new(due.into_iter().collect());
        let (stopped, ()) = tokio::join!(
            driver.run(&handlers, self.clock.as_ref(), stop.clone(), GRACE),
            async {
                meanwhile.await;
                stop.cancel();
            }
        );
        stopped
    }

    async fn drive(&self, due: impl IntoIterator<Item = (Job, i64)>, span: Duration) -> Stopped {
        self.drive_while(due, sleep(span)).await
    }

    /// Request keys `from..from + count`, stored at `created_at`.
    async fn keys(&self, from: usize, count: usize, created_at: i64) {
        self.store
            .inner
            .transaction(owner(), Lane::Entities, move |unit| {
                for number in from..from + count {
                    let scope = RequestScope::of(unit.caller(), &key(number))?;
                    unit.store_request_key(&scope, OP, &digest(), "stored", created_at)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    /// How many of the keys `0..count` are still stored.
    async fn keys_left(&self, count: usize) -> usize {
        self.store
            .inner
            .transaction(owner(), Lane::Entities, move |unit| {
                let mut left = 0;
                for number in 0..count {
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
    async fn intents(&self, count: usize, done_at: i64) -> Vec<u64> {
        self.store
            .inner
            .transaction(owner(), Lane::Entities, move |unit| {
                (0..count)
                    .map(|number| {
                        let payload = IntentPayload::WorkspaceRemove {
                            task: format!("t{number}"),
                        };
                        let id = unit.add_intent(&payload, 0)?.id;
                        unit.finish_intent(id, done_at)?;
                        Ok(id)
                    })
                    .collect()
            })
            .await
            .unwrap()
    }

    async fn intents_left(&self, ids: &[u64]) -> usize {
        let snapshot = self.store.inner.read(owner()).await.unwrap();
        let mut left = 0;
        for &id in ids {
            left += usize::from(snapshot.read_intent(id).await.unwrap().is_some());
        }
        left
    }
}

fn key(number: usize) -> String {
    format!("test-{number:011}")
}

pub(in crate::maintenance) fn fixture_handlers(stop: &CancellationToken) -> Handlers {
    Fixture::new().handlers(stop)
}

fn digest() -> String {
    "a".repeat(64)
}

/// The five jobs, each due one second after the one before it.
fn five_due() -> [(Job, i64); 5] {
    [
        (Job::PerformIntents, at(2)),
        (Job::ExpireRequestKeys, at(3)),
        (Job::PruneEvents, at(4)),
        (Job::LeaseExpiry, at(5)),
        (Job::CheckpointWal, at(6)),
    ]
}

#[tokio::test(start_paused = true)]
async fn each_job_starts_when_due_and_not_before() {
    let f = Fixture::new();
    f.keys(0, 1, at(3) - KEY_TTL_MS).await;
    let ids = f.intents(1, at(2) - DONE_RETENTION_MS).await;
    let stopped = f.drive(five_due(), Duration::from_millis(6_500)).await;
    assert_eq!(*lock(&f.pruner.calls), [at(4)]);
    assert_eq!(*lock(&f.expiry.calls), [at(5)]);
    assert_eq!(*lock(&f.log.calls), [at(6)]);
    assert_eq!(
        *lock(&f.due.asked),
        [
            (at(2), Job::PerformIntents, at(32)),
            (at(3), Job::ExpireRequestKeys, at(3) + 5 * MINUTE),
            (at(4), Job::PruneEvents, at(4) + DAY),
            // Lease expiry committed its own due time, so none is saved.
            (at(6), Job::CheckpointWal, at(6) + 5 * MINUTE),
        ]
    );
    assert_eq!(f.intents_left(&ids).await, 0);
    assert_eq!(f.keys_left(1).await, 0);
    assert_eq!(stopped.due[&Job::LeaseExpiry], at(15));
    assert_eq!(stopped.unwired, BTreeSet::new());
    assert_eq!(stopped.interrupted, BTreeSet::new());
}

#[tokio::test(start_paused = true)]
async fn each_job_keeps_its_own_period() {
    let f = Fixture::new();
    f.drive(five_due(), Duration::from_millis(610_500)).await;
    let when = |job| -> Vec<i64> { f.due.of(job).into_iter().map(|(when, _)| when).collect() };
    let every = |first: i64, period: i64, n: i64| -> Vec<i64> {
        (0..n).map(|i| at(first + i * period)).collect()
    };
    assert_eq!(when(Job::PerformIntents), every(2, 30, 21));
    assert_eq!(when(Job::ExpireRequestKeys), every(3, 300, 3));
    assert_eq!(when(Job::PruneEvents), [at(4)]);
    assert_eq!(*lock(&f.expiry.calls), every(5, 10, 61));
    assert_eq!(*lock(&f.log.calls), every(6, 300, 3));
    assert_eq!(f.due.of(Job::LeaseExpiry), []);
    // The log was looked at once a second throughout.
    let samples: BTreeSet<i64> = lock(&f.log.samples).iter().copied().collect();
    assert_eq!(samples, (0..=610).map(at).collect());
}

#[tokio::test(start_paused = true)]
async fn a_job_with_no_handler_is_named_and_writes_nothing() {
    let f = Fixture::new();
    let others = [
        Job::EvaluateAttention,
        Job::ExpireContext,
        Job::ExpireMessages,
        Job::SweepBlobs,
        Job::ExpireAttention,
        Job::OptimizeDb,
    ];
    let stopped = f.drive(others.map(|job| (job, at(0))), 10 * SEC).await;
    assert_eq!(stopped.unwired, BTreeSet::from(others));
    assert_eq!(stopped.due, BTreeMap::from(others.map(|job| (job, at(0)))));
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 0);
    assert_eq!(*lock(&f.due.asked), []);
}

#[tokio::test(start_paused = true)]
async fn a_backlog_of_expired_keys_leaves_one_batch_a_pass() {
    let f = Fixture::new();
    f.keys(0, 2_001, T0 - KEY_TTL_MS).await;
    // One that is still replayable.
    f.keys(2_001, 1, T0).await;
    // Long overdue, so that a new due time is always one to save.
    f.drive(
        [(Job::ExpireRequestKeys, at(-60))],
        Duration::from_millis(1_500),
    )
    .await;
    assert_eq!(f.keys_left(2_002).await, 2, "two full batches");
    f.drive(
        [(Job::ExpireRequestKeys, at(0))],
        Duration::from_millis(500),
    )
    .await;
    assert_eq!(f.keys_left(2_002).await, 1);
    // A full batch is due again at once. A short one waits out the period.
    let dues: Vec<i64> = f
        .due
        .of(Job::ExpireRequestKeys)
        .into_iter()
        .map(|(when, due)| due - when)
        .collect();
    assert_eq!(dues, [0, 0, 5 * MINUTE]);
    let when: Vec<i64> = f
        .due
        .of(Job::ExpireRequestKeys)
        .into_iter()
        .map(|(when, _)| when)
        .collect();
    assert_eq!(when[1] - when[0], 1_000, "paced by the driver");
}

#[tokio::test(start_paused = true)]
async fn a_backlog_of_finished_intents_leaves_one_batch_a_pass() {
    let f = Fixture::new();
    let ids = f.intents(1_001, T0 - DONE_RETENTION_MS).await;
    let kept = f.intents(1, T0).await;
    f.drive([(Job::PerformIntents, at(-60))], Duration::from_millis(500))
        .await;
    assert_eq!(f.intents_left(&ids).await, 1);
    assert_eq!(f.due.stored(Job::PerformIntents), Some(at(0)));
    f.drive([(Job::PerformIntents, at(0))], Duration::from_millis(500))
        .await;
    assert_eq!(f.intents_left(&ids).await, 0);
    assert_eq!(f.intents_left(&kept).await, 1);
    let (when, due) = *f.due.of(Job::PerformIntents).last().unwrap();
    assert_eq!(due - when, 30_000);
}

/// Drive prune, lease expiry and key expiry for `span`.
async fn fail_then_recover(f: &Fixture, span: Duration) -> Stopped {
    f.drive(
        [
            (Job::PruneEvents, at(0)),
            (Job::LeaseExpiry, at(0)),
            (Job::ExpireRequestKeys, at(1)),
        ],
        span,
    )
    .await
}

#[tokio::test(start_paused = true)]
async fn a_failed_pass_saves_nothing_and_is_tried_again() {
    let f = Fixture::new();
    f.pruner.failures.store(2, Ordering::SeqCst);
    f.expiry.failures.store(2, Ordering::SeqCst);
    let stopped = fail_then_recover(&f, Duration::from_millis(1_500)).await;
    assert_eq!(f.due.of(Job::PruneEvents), []);
    assert_eq!(stopped.due[&Job::PruneEvents], at(0));
    assert_eq!(stopped.due[&Job::LeaseExpiry], at(0));

    lock(&f.pruner.calls).clear();
    lock(&f.expiry.calls).clear();
    f.pruner.failures.store(2, Ordering::SeqCst);
    f.expiry.failures.store(2, Ordering::SeqCst);
    let stopped = fail_then_recover(&f, Duration::from_millis(3_500)).await;
    // The second drive starts 1.5 s in. Attempts are a second apart.
    let third = |calls: &Mutex<Vec<i64>>| {
        let calls = lock(calls);
        assert_eq!(calls.len(), 3, "{calls:?}");
        assert!(calls.windows(2).all(|w| w[1] - w[0] >= 1_000), "{calls:?}");
        calls[2]
    };
    let pruned_at = third(&f.pruner.calls);
    let expired_at = third(&f.expiry.calls);
    assert_eq!(f.due.stored(Job::PruneEvents), Some(pruned_at + DAY));
    assert_eq!(stopped.due[&Job::LeaseExpiry], expired_at + 10_000);
}

#[tokio::test(start_paused = true)]
async fn a_delete_whose_reply_was_lost_is_run_again_and_takes_no_more() {
    let f = Fixture::new();
    f.keys(0, 3, T0 - KEY_TTL_MS).await;
    f.keys(3, 2, T0).await;
    let ids = f.intents(3, T0 - DONE_RETENTION_MS).await;
    let kept = f.intents(2, T0).await;
    // The first write of each job commits and reports a failure.
    f.store.lose_replies.store(2, Ordering::SeqCst);
    f.drive(
        [
            (Job::PerformIntents, at(0)),
            (Job::ExpireRequestKeys, at(0)),
        ],
        Duration::from_millis(2_500),
    )
    .await;
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 4);
    assert_eq!(f.keys_left(5).await, 2);
    assert_eq!(f.intents_left(&ids).await, 0);
    assert_eq!(f.intents_left(&kept).await, 2);
    // Only the confirmed passes saved a due time.
    for job in [Job::PerformIntents, Job::ExpireRequestKeys] {
        let saved = f.due.of(job);
        assert_eq!(saved.len(), 1, "{job:?} {saved:?}");
        assert!(saved[0].0 >= at(1), "{job:?} {saved:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_unconfirmed_due_save_repeats_the_pass() {
    for lost in [false, true] {
        let f = Fixture::new();
        let failures = if lost {
            &f.due.lost_replies
        } else {
            &f.due.refusals
        };
        failures.store(1, Ordering::SeqCst);
        let stopped = f
            .drive([(Job::PruneEvents, at(0))], Duration::from_millis(2_500))
            .await;
        // The driver keeps the old time until a save is confirmed, even one
        // that did store, and the step is safe to run again.
        assert_eq!(*lock(&f.pruner.calls), [at(0), at(1)], "lost={lost}");
        assert_eq!(stopped.due[&Job::PruneEvents], at(1) + DAY);
        assert_eq!(f.due.stored(Job::PruneEvents), Some(at(1) + DAY));
    }
}

#[tokio::test(start_paused = true)]
async fn expiry_and_the_log_go_on_beside_a_held_prune() {
    let f = Fixture::new();
    f.pruner.holds.store(true, Ordering::SeqCst);
    f.keys(0, 1, T0 - KEY_TTL_MS).await;
    let stopped = f
        .drive(
            [
                (Job::PruneEvents, at(0)),
                (Job::ExpireRequestKeys, at(1)),
                (Job::LeaseExpiry, at(0)),
                (Job::CheckpointWal, at(5)),
            ],
            Duration::from_millis(30_500),
        )
        .await;
    assert_eq!(*lock(&f.expiry.calls), [at(0), at(10), at(20), at(30)]);
    assert_eq!(*lock(&f.log.calls), [at(5)]);
    assert_eq!(f.due.stored(Job::CheckpointWal), Some(at(5) + 5 * MINUTE));
    let samples: BTreeSet<i64> = lock(&f.log.samples).iter().copied().collect();
    assert_eq!(samples, (0..=30).map(at).collect());
    // The other ordinary jobs wait for the one ordinary slot.
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 0);
    assert_eq!(stopped.interrupted, BTreeSet::from([Job::PruneEvents]));
    assert_eq!(stopped.due[&Job::PruneEvents], at(0));
}

#[tokio::test(start_paused = true)]
async fn the_log_is_called_by_size_from_64_mib_and_by_time_when_due() {
    const UNDER: u64 = SIZE_TRIGGER_BYTES - 1;
    // Backlog, whether the timer is due, and what is reported for the call.
    let cases = [
        (Some(UNDER), false, None),
        (Some(SIZE_TRIGGER_BYTES), false, Some("size")),
        (Some(SIZE_TRIGGER_BYTES), true, Some("size")),
        (Some(UNDER), true, Some("timer")),
        // A backlog that cannot be told leaves only the timer to decide.
        (None, false, None),
        (None, true, Some("timer")),
    ];
    for (bytes, due, trigger) in cases {
        let f = Fixture::new();
        *lock(&f.log.bytes) = bytes;
        let stop = CancellationToken::new();
        let handlers = f.handlers(&stop);
        let recorded = Recorded::default();
        let _guard = tracing::subscriber::set_default(recorded.clone());
        let timer = if due { at(0) } else { at(600) };
        let driver = Driver::new(BTreeMap::from([(Job::CheckpointWal, timer)]));
        tokio::join!(
            driver.run(&handlers, f.clock.as_ref(), stop.clone(), GRACE),
            async {
                sleep(Duration::from_millis(500)).await;
                stop.cancel();
            }
        );
        let expected: Vec<&str> = trigger.into_iter().collect();
        assert_eq!(lock(&f.log.calls).len(), expected.len());
        assert_eq!(recorded.triggers(), expected, "{bytes:?} due={due}");
    }
}

#[tokio::test(start_paused = true)]
async fn samples_go_on_while_a_call_and_then_its_save_are_held() {
    let f = Fixture::new();
    *lock(&f.log.bytes) = Some(SIZE_TRIGGER_BYTES);
    let call = Arc::new(Notify::new());
    let save = Arc::new(Notify::new());
    *lock(&f.log.held) = Some(call.clone());
    *lock(&f.due.held) = Some(save.clone());
    f.drive_while([(Job::CheckpointWal, at(600))], async {
        sleep(Duration::from_millis(5_500)).await;
        assert_eq!(*lock(&f.log.calls), [at(0)]);
        assert_eq!(lock(&f.log.samples).len(), 6);
        *lock(&f.log.bytes) = Some(0);
        call.notify_one();
        sleep(5 * SEC).await;
        // The call has returned and its save has not.
        assert_eq!(f.due.stored(Job::CheckpointWal), None);
        let samples: BTreeSet<i64> = lock(&f.log.samples).iter().copied().collect();
        assert!((0..=10).all(|second| samples.contains(&at(second))));
        save.notify_one();
        sleep(SEC).await;
    })
    .await;
    let completed = at(0) + 5_500;
    assert_eq!(
        f.due.stored(Job::CheckpointWal),
        Some(completed + 5 * MINUTE)
    );
}

#[tokio::test(start_paused = true)]
async fn a_busy_failed_or_refused_call_saves_nothing_and_is_tried_again() {
    let f = Fixture::new();
    lock(&f.log.answers).extend([
        Ok(CheckpointCall::Busy),
        Ok(CheckpointCall::Failed),
        Err(StoreError::Unrepresentable),
    ]);
    f.drive([(Job::CheckpointWal, at(0))], Duration::from_millis(10_500))
        .await;
    let calls = lock(&f.log.calls).clone();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert!(
        calls
            .windows(2)
            .all(|w| w[1] - w[0] >= TICK.as_millis() as i64)
    );
    assert_eq!(
        f.due.of(Job::CheckpointWal),
        [(calls[3], calls[3] + 5 * MINUTE)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_restart_runs_from_the_stored_due_times() {
    let f = Fixture::new();
    let first = f.drive(five_due(), Duration::from_millis(6_500)).await;
    // Expiry's time is its own to store, so its owner supplies it.
    let mut due = lock(&f.due.stored).clone();
    due.insert(Job::LeaseExpiry, first.due[&Job::LeaseExpiry]);
    assert_eq!(due, first.due);
    lock(&f.pruner.calls).clear();
    lock(&f.log.calls).clear();
    lock(&f.due.asked).clear();
    f.drive(due, 20 * SEC).await;
    assert!(lock(&f.pruner.calls).is_empty());
    assert!(lock(&f.log.calls).is_empty());
    let asked: Vec<Job> = lock(&f.due.asked).iter().map(|&(_, job, _)| job).collect();
    assert_eq!(asked, []);
    assert_eq!(*lock(&f.expiry.calls), [at(5), at(15), at(25)]);
}

#[tokio::test(start_paused = true)]
async fn a_stop_drops_a_pass_that_has_submitted_nothing() {
    let f = Fixture::new();
    f.keys(0, 1, T0 - KEY_TTL_MS).await;
    let held = Arc::new(Notify::new());
    *lock(&f.store.held) = Some(held.clone());
    let stopped = f.drive([(Job::ExpireRequestKeys, at(0))], 3 * SEC).await;
    held.notify_one();
    sleep(10 * SEC).await;
    assert_eq!(f.keys_left(1).await, 1);
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 1);
    assert_eq!(
        stopped.interrupted,
        BTreeSet::from([Job::ExpireRequestKeys])
    );
    assert_eq!(*lock(&f.due.asked), []);
}

#[tokio::test(start_paused = true)]
async fn a_call_in_progress_at_a_stop_returns_and_saves_nothing() {
    let f = Fixture::new();
    let held = Arc::new(Notify::new());
    *lock(&f.log.held) = Some(held.clone());
    let stop = CancellationToken::new();
    let handlers = f.handlers(&stop);
    let driver = Driver::new(BTreeMap::from([(Job::CheckpointWal, at(0))]));
    let (stopped, ()) = tokio::join!(
        driver.run(&handlers, f.clock.as_ref(), stop.clone(), GRACE),
        async {
            sleep(SEC).await;
            stop.cancel();
            sleep(SEC).await;
            held.notify_one();
        }
    );
    assert_eq!(stopped.interrupted, BTreeSet::new());
    assert_eq!(handlers.wal.due_at(), at(2) + 5 * MINUTE);
    assert_eq!(*lock(&f.due.asked), []);
    assert_eq!(stopped.due[&Job::CheckpointWal], at(0));
}

#[tokio::test(start_paused = true)]
async fn a_stop_before_the_call_submits_none() {
    let f = Fixture::new();
    let stop = CancellationToken::new();
    let handlers = f.handlers(&stop);
    // One call, so that the next has spacing to wait out.
    handlers.checkpoint(CheckpointTrigger::Size).await.unwrap();
    let (result, ()) = tokio::join!(handlers.checkpoint(CheckpointTrigger::Size), async {
        sleep(Duration::from_millis(500)).await;
        stop.cancel();
    });
    assert!(result.is_err());
    assert_eq!(lock(&f.log.calls).len(), 1);
}

/// The `wal.checkpoint` records that the job logs, by their trigger.
#[derive(Clone)]
struct Recorded(Arc<Mutex<Vec<String>>>);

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
    fn triggers(&self) -> Vec<String> {
        lock(&self.0).clone()
    }
}

struct TriggerField(Option<String>);

impl tracing::field::Visit for TriggerField {
    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "trigger" {
            self.0 = Some(value.into());
        }
    }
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
        let mut trigger = TriggerField(None);
        event.record(&mut trigger);
        lock(&self.0).extend(trigger.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
