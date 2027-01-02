//! Restart scheduling with an in-memory due-time port, and independent SQLite
//! reopens that load confirmed deadlines through the inactive due-time adapter.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::intents::DONE_RETENTION_MS;
use orch_core::store::request_keys::KEY_TTL_MS;
use orch_core::store::{self, StoreError};
use orch_domain::RunStatus;
use orch_engine::maintenance::driver::{
    CheckpointTrigger, Driver, JobError, Jobs, Ran, Stopped, TICK, WalSample,
};
use orch_engine::maintenance::handlers::DueTimes;
use orch_engine::maintenance::timer::Job;
use orch_infra::sqlite::test_support::{CommitControl, CommitFault};
use orch_infra::sqlite::{ConnectionRole, DueJob, DueTimeStore, Synchronous, open_connection};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::support::*;

const JOBS: [Job; 4] = [
    Job::PerformIntents,
    Job::ExpireRequestKeys,
    Job::PruneEvents,
    Job::CheckpointWal,
];

fn all_saved(wired: &Wired, jobs: &[Job]) -> bool {
    jobs.iter().all(|&job| !wired.due.of(job).is_empty())
}

/// Wait out two more looks of the driver, in which it starts what is due.
async fn two_looks(wired: &Wired) {
    let seen = wired.log.sampled();
    until("two more looks", || wired.log.sampled() >= seen + 2).await;
}

fn asked(wired: &Wired) -> Vec<Job> {
    let mut jobs: Vec<Job> = lock(&wired.due.asked)
        .iter()
        .map(|&(_, job, _)| job)
        .collect();
    jobs.sort();
    jobs
}

// These first two tests restart the handlers with the in-memory due-time port.
#[tokio::test]
async fn after_a_restart_each_job_runs_from_its_confirmed_due_time_and_not_before() {
    let real = Real::new();
    let wired = Wired::new(&real, BTreeMap::new());
    let stopped = wired
        .drive(JOBS.map(|job| (job, T0)), async {
            until("every first pass", || all_saved(&wired, &JOBS)).await;
        })
        .await;
    let stored = lock(&wired.due.stored).clone();
    assert_eq!(stored, stopped.due);
    drop(wired);

    let real = real.reopen().await;
    // Work for every job, which only a pass can take.
    let intents = real.intents(1, T0 - DONE_RETENTION_MS).await;
    real.keys(0, 1, T0 - KEY_TTL_MS).await;
    real.run("old", RunStatus::Succeeded, T0 - 91 * DAY, 1)
        .await;
    let wired = Wired::new(&real, stored.clone());
    wired
        .drive(stored.clone(), async {
            two_looks(&wired).await;
            assert_eq!(asked(&wired), []);
            assert_eq!(wired.writes.count.load(Ordering::SeqCst), 0);
            assert_eq!(lock(&wired.pruner.passes).len(), 0);
            assert!(lock(&wired.log.calls).is_empty());

            // Move the clock to each due time in turn.
            let past = |job: Job| {
                real.clock.advance(stored[&job] - real.clock.now_ms() + 1);
            };
            past(Job::PerformIntents);
            until("the intents", || all_saved(&wired, &[Job::PerformIntents])).await;
            two_looks(&wired).await;
            assert_eq!(asked(&wired), [Job::PerformIntents]);
            assert_eq!(real.intents_left(&intents).await, 0);
            assert_eq!(real.keys_left(0, 1).await, 1);

            past(Job::ExpireRequestKeys);
            past(Job::CheckpointWal);
            until("the keys and the log", || {
                all_saved(&wired, &[Job::ExpireRequestKeys, Job::CheckpointWal])
            })
            .await;
            two_looks(&wired).await;
            assert_eq!(real.keys_left(0, 1).await, 0);
            assert_eq!(lock(&wired.pruner.passes).len(), 0);
            assert_eq!(real.events("old").await, 1);

            past(Job::PruneEvents);
            until("the prune", || all_saved(&wired, &[Job::PruneEvents])).await;
            assert_eq!(real.events("old").await, 0);
        })
        .await;
}

#[tokio::test]
async fn a_due_time_that_was_not_confirmed_is_run_again_after_a_restart() {
    let real = Real::new();
    let initial = BTreeMap::from(JOBS.map(|job| (job, T0)));
    let wired = Wired::new(&real, initial.clone());
    let unconfirmed = [Job::ExpireRequestKeys, Job::CheckpointWal];
    *lock(&wired.due.refused) = unconfirmed.to_vec();
    let stopped = wired
        .drive(initial.clone(), async {
            until("every first pass", || all_saved(&wired, &JOBS)).await;
        })
        .await;
    let stored = lock(&wired.due.stored).clone();
    for job in unconfirmed {
        assert_eq!(stored[&job], T0, "{job:?}");
        // The driver does not use a time whose save it could not confirm.
        assert_eq!(stopped.due[&job], T0, "{job:?}");
    }
    drop(wired);

    let real = real.reopen().await;
    real.keys(0, 1, T0 - KEY_TTL_MS).await;
    let wired = Wired::new(&real, stored.clone());
    let recorded = Recorded::default();
    let _guard = tracing::subscriber::set_default(recorded.clone());
    wired
        .drive(stored, async {
            until("both passes again", || all_saved(&wired, &unconfirmed)).await;
            two_looks(&wired).await;
        })
        .await;

    assert_eq!(asked(&wired), unconfirmed);
    assert_eq!(lock(&wired.pruner.passes).len(), 0);
    assert_eq!(real.keys_left(0, 1).await, 0);
    // The first call since the database opened cannot tell what it copied.
    assert_eq!(recorded.outcomes(), [("unknown".to_owned(), None)]);
}

// The two bounded deletion jobs below keep their due times in the database,
// through the SQLite adapter.

const BATCHES: [(Job, i64); 2] = [
    (Job::ExpireRequestKeys, 5 * MINUTE),
    (Job::PerformIntents, 30_000),
];
const BACKLOG: usize = 1_001;
/// One more full batch than [`BACKLOG`] holds.
const TWO_BATCHES: usize = 2_001;
/// The number of the request key that has not expired.
const KEPT_KEY: usize = 10_000;

fn due_job(job: Job) -> DueJob {
    match job {
        Job::ExpireRequestKeys => DueJob::ExpireRequestKeys,
        Job::PerformIntents => DueJob::PerformIntents,
        Job::ExpireAttention => DueJob::ExpireAttention,
        Job::OptimizeDb => DueJob::OptimizeDb,
        Job::CheckpointWal => DueJob::CheckpointWal,
        Job::ExpireContext => DueJob::ExpireContext,
        Job::ExpireMessages => DueJob::ExpireMessages,
        Job::EvaluateAttention => DueJob::EvaluateAttention,
        Job::PruneEvents => DueJob::PruneEvents,
        Job::SweepBlobs => DueJob::SweepBlobs,
        Job::LeaseExpiry => unreachable!("lease expiry keeps its own deadline"),
    }
}

fn other_job(job: Job) -> Job {
    match job {
        Job::ExpireRequestKeys => Job::PerformIntents,
        Job::PerformIntents => Job::ExpireRequestKeys,
        _ => unreachable!("only bounded deletion jobs"),
    }
}

#[derive(Default)]
struct Rows {
    eligible: usize,
    eligible_intents: Vec<u64>,
    kept_intents: Vec<u64>,
    pending_intents: Vec<u64>,
}

impl Rows {
    async fn seed(real: &Real, job: Job, count: usize) -> Self {
        match job {
            Job::ExpireRequestKeys => {
                real.keys(0, count, T0 - KEY_TTL_MS).await;
                real.keys(KEPT_KEY, 1, T0).await;
                Self {
                    eligible: count,
                    ..Self::default()
                }
            }
            Job::PerformIntents => Self {
                eligible: count,
                eligible_intents: real.intents(count, T0 - DONE_RETENTION_MS).await,
                kept_intents: real.intents(1, T0).await,
                pending_intents: real.intents_pending(1, T0 - DONE_RETENTION_MS).await,
            },
            _ => unreachable!("only bounded deletion jobs"),
        }
    }

    async fn check(&self, real: &Real, job: Job, left: usize) {
        if job == Job::ExpireRequestKeys {
            assert_eq!(real.keys_left(0, self.eligible).await, left);
            assert_eq!(real.keys_left(KEPT_KEY, 1).await, 1);
        } else {
            assert_eq!(real.intents_left(&self.eligible_intents).await, left);
            assert_eq!(real.intents_left(&self.kept_intents).await, 1);
            let snapshot = real.snapshot().await;
            let pending = snapshot
                .read_intent(self.pending_intents[0])
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pending.done_at, None);
        }
    }
}

/// The time confirmed for the job that no test here drives.
const OTHER_DUE: i64 = T0 - 1;

/// Confirm `due` for `job`, and another time for the other job.
async fn confirm(real: &Real, job: Job, due: i64) {
    let store = real.storage.due_times(owner()).unwrap();
    store.save(due_job(job), due).await.unwrap();
    store
        .save(due_job(other_job(job)), OTHER_DUE)
        .await
        .unwrap();
}

/// Close the database, read both rows, and open it again. `job` holds `due` at
/// `revision`, and the other job's row is as [`confirm`] left it.
async fn reopen_holding(real: Real, job: Job, due: i64, revision: i64) -> Real {
    let (real, rows) = real.reopen_reading_due().await;
    let row = |job: Job, due: i64, revision: i64| {
        let key = match job {
            Job::ExpireRequestKeys => "maintenance/request_keys.expire",
            Job::PerformIntents => "maintenance/intents.perform",
            _ => unreachable!("only bounded deletion jobs"),
        };
        format!("[Text(\"{key}\"), Text(\"{due}\"), Integer({revision})]")
    };
    let mut expected = [row(job, due, revision), row(other_job(job), OTHER_DUE, 1)];
    expected.sort();
    assert_eq!(rows, expected, "{job:?}");
    real
}

/// Inspect committed rows together, including revisions the due-time port
/// does not expose. This reader does not feed any scheduling state to the driver.
fn due_rows(real: &Real) -> Vec<(String, String, i64)> {
    let reader = open_connection(&real.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let mut statement = reader
        .prepare("SELECT key, value, revision FROM daemon_config WHERE key LIKE 'maintenance/%' ORDER BY key")
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[tokio::test]
async fn one_reopened_driver_runs_both_sqlite_deadlines_and_saves_each_own_row() {
    const KEYS: Job = Job::ExpireRequestKeys;
    const INTENTS: Job = Job::PerformIntents;
    const KEYS_DUE: i64 = T0 + 5_000;
    const INTENTS_DUE: i64 = T0 + 10_000;
    const KEYS_NEXT: i64 = KEYS_DUE + 5 * MINUTE;
    const INTENTS_NEXT: i64 = INTENTS_DUE + 30_000;

    let expected_rows = |keys_due: i64, keys_rev, intents_due: i64, intents_rev| {
        [
            (
                "maintenance/intents.perform".into(),
                intents_due.to_string(),
                intents_rev,
            ),
            (
                "maintenance/request_keys.expire".into(),
                keys_due.to_string(),
                keys_rev,
            ),
        ]
    };

    let real = Real::new();
    {
        let store = real.storage.due_times(owner()).unwrap();
        store
            .save(DueJob::ExpireRequestKeys, KEYS_DUE)
            .await
            .unwrap();
        store
            .save(DueJob::PerformIntents, INTENTS_DUE)
            .await
            .unwrap();
    }

    // Rebuild the handlers and scheduling clock after closing the database.
    // Only SQLite supplies the deadlines; both defaults would run at startup.
    let real = real.reopen().await;
    let keys = Rows::seed(&real, KEYS, 1).await;
    let intents = Rows::seed(&real, INTENTS, 1).await;
    let mut driver = BatchDriver::for_jobs(&real, vec![KEYS, INTENTS], T0);
    driver.defaults = BTreeMap::from([(KEYS, T0), (INTENTS, T0)]);
    let stopped = driver
        .drive(async {
            driver.clock.at(KEYS_DUE - 1);
            two_looks(&driver.wired).await;
            assert_eq!(driver.wired.writes.count.load(Ordering::SeqCst), 0);
            assert!(lock(&driver.due.saves).is_empty());
            assert_eq!(due_rows(&real), expected_rows(KEYS_DUE, 1, INTENTS_DUE, 1));

            driver.clock.at(KEYS_DUE);
            driver.saved(1).await;
            driver.completed(0, KEYS_DUE, KEYS_NEXT);
            assert_eq!(*lock(&driver.due.saves), [(KEYS, KEYS_NEXT, true)]);
            assert_eq!(due_rows(&real), expected_rows(KEYS_NEXT, 2, INTENTS_DUE, 1));
            keys.check(&real, KEYS, 0).await;
            intents.check(&real, INTENTS, 1).await;

            driver.clock.at(INTENTS_DUE - 1);
            two_looks(&driver.wired).await;
            assert_eq!(driver.wired.writes.count.load(Ordering::SeqCst), 1);
            assert_eq!(*lock(&driver.due.saves), [(KEYS, KEYS_NEXT, true)]);

            driver.clock.at(INTENTS_DUE);
            driver.saved(2).await;
            driver.completed(1, INTENTS_DUE, INTENTS_NEXT);
            assert_eq!(
                *lock(&driver.due.saves),
                [(KEYS, KEYS_NEXT, true), (INTENTS, INTENTS_NEXT, true)]
            );
            assert_eq!(
                due_rows(&real),
                expected_rows(KEYS_NEXT, 2, INTENTS_NEXT, 2)
            );
            assert_eq!(driver.wired.writes.count.load(Ordering::SeqCst), 2);
            keys.check(&real, KEYS, 0).await;
            intents.check(&real, INTENTS, 0).await;
        })
        .await;
    assert_eq!(
        stopped.due,
        BTreeMap::from([(KEYS, KEYS_NEXT), (INTENTS, INTENTS_NEXT)])
    );
    drop((driver, stopped, keys, intents));

    let real = real.reopen().await;
    let store = real.storage.due_times(owner()).unwrap();
    assert_eq!(
        store.load().await.unwrap(),
        BTreeMap::from([
            (DueJob::ExpireRequestKeys, KEYS_NEXT),
            (DueJob::PerformIntents, INTENTS_NEXT)
        ])
    );
    assert_eq!(
        due_rows(&real),
        expected_rows(KEYS_NEXT, 2, INTENTS_NEXT, 2)
    );
}

// The #964 order among ordinary jobs. WAL has an independent slot and lease
// expiry uses a separate store and completion contract.
const ORDINARY_ORDER: [Job; 9] = [
    Job::PerformIntents,
    Job::EvaluateAttention,
    Job::ExpireRequestKeys,
    Job::ExpireContext,
    Job::ExpireMessages,
    Job::PruneEvents,
    Job::SweepBlobs,
    Job::ExpireAttention,
    Job::OptimizeDb,
];

struct TiedJobs {
    due: SqliteDue,
    next: BTreeMap<Job, i64>,
    started: Mutex<Vec<Job>>,
    release_first: Notify,
    checkpoints: Mutex<Vec<CheckpointTrigger>>,
}

#[async_trait]
impl Jobs for TiedJobs {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        let saved = lock(&self.due.saves)
            .iter()
            .filter(|&&(job, _, confirmed)| job != Job::CheckpointWal && confirmed)
            .count();
        let first = {
            let mut started = lock(&self.started);
            assert_eq!(
                started.len(),
                saved,
                "{job:?} started before the previous job's due save"
            );
            started.push(job);
            started.len() == 1
        };
        if first {
            self.release_first.notified().await;
        }
        Ok(Ran::Completed {
            next_due_at: self.next[&job],
        })
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        Ok(WalSample::BacklogBytes(0))
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        lock(&self.checkpoints).push(trigger);
        Ok(self.next[&Job::CheckpointWal])
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.due.save(job, due_at).await
    }
}

#[tokio::test]
async fn all_sqlite_deadlines_due_together_after_reopen_run_in_order_and_save_separately() {
    // The UTC clock stays at the common deadline. Give each scripted
    // completion a distinct future deadline so a crossed save is detectable.
    let next: BTreeMap<_, _> = ORDINARY_ORDER
        .into_iter()
        .chain([Job::CheckpointWal])
        .zip(T0 + MINUTE..)
        .collect();
    let real = Real::with_manual_clock();
    {
        let store = SqliteDue::open(&real);
        for job in ORDINARY_ORDER.into_iter().rev().chain([Job::CheckpointWal]) {
            store
                .save(job, T0)
                .await
                .expect("seed each job's due time before closing SQLite");
        }
    }

    let real = real.reopen().await;
    let due = SqliteDue::open(&real);
    let reopened = due.store.load().await.expect("read the reopened deadlines");
    assert_eq!(
        reopened,
        next.keys().map(|&job| (due_job(job), T0)).collect()
    );
    let stored = next
        .keys()
        .map(|&job| (job, reopened[&due_job(job)]))
        .collect();
    let jobs = TiedJobs {
        due,
        next,
        started: Mutex::default(),
        release_first: Notify::new(),
        checkpoints: Mutex::default(),
    };
    let stop = CancellationToken::new();
    let clock = PinnedUtc(AtomicI64::new(T0));
    let (stopped, ()) = tokio::join!(
        Driver::new(stored).run(&jobs, &clock, stop.clone(), Duration::from_secs(5)),
        async {
            until("first ordinary start and independent WAL save", || {
                !lock(&jobs.started).is_empty() && !lock(&jobs.due.saves).is_empty()
            })
            .await;
            assert_eq!(*lock(&jobs.started), [Job::PerformIntents]);
            assert_eq!(*lock(&jobs.checkpoints), [CheckpointTrigger::Timer]);
            assert_eq!(
                *lock(&jobs.due.saves),
                [(Job::CheckpointWal, jobs.next[&Job::CheckpointWal], true)]
            );
            jobs.release_first.notify_one();
            until("every due job's save", || {
                lock(&jobs.due.saves).len() >= jobs.next.len()
            })
            .await;
            stop.cancel();
        }
    );
    assert_eq!(*lock(&jobs.started), ORDINARY_ORDER);
    assert_eq!(*lock(&jobs.checkpoints), [CheckpointTrigger::Timer]);
    assert_eq!(*lock(&jobs.due.saves), {
        [Job::CheckpointWal]
            .into_iter()
            .chain(ORDINARY_ORDER)
            .map(|job| (job, jobs.next[&job], true))
            .collect::<Vec<_>>()
    });
    assert_eq!(stopped.due, jobs.next);
    assert!(stopped.unwired.is_empty());
    assert!(stopped.interrupted.is_empty());
    let expected = jobs
        .next
        .iter()
        .map(|(&job, &due)| (due_job(job), due))
        .collect();
    drop(jobs);

    let real = real.reopen().await;
    let due = SqliteDue::open(&real);
    assert_eq!(
        due.store.load().await.expect("read the replacements"),
        expected
    );
    let rows = due_rows(&real);
    assert_eq!(rows.len(), ORDINARY_ORDER.len() + 1);
    assert!(
        rows.iter().all(|(_, _, revision)| *revision == 2),
        "{rows:?}"
    );
}

/// What happens to one save between the driver and the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The writer rolls the save back and says so.
    Refused,
    /// The writer cannot tell what its COMMIT did, and the adapter reads it back.
    Unknown(CommitFault),
    /// The save commits, and the driver does not hear of it.
    LostReply,
}

/// The driver's due-time port over the SQLite adapter.
struct SqliteDue {
    store: DueTimeStore,
    control: CommitControl,
    /// Applies to the next save.
    fault: Mutex<Option<Fault>>,
    /// Each save the driver asked for, and whether it was told that it held.
    saves: Mutex<Vec<(Job, i64, bool)>>,
}

impl SqliteDue {
    fn open(real: &Real) -> Self {
        Self {
            store: real.storage.due_times(owner()).unwrap(),
            control: real.control.clone(),
            fault: Mutex::default(),
            saves: Mutex::default(),
        }
    }

    /// The job's stored time, from a snapshot of its own.
    async fn load(&self, job: Job) -> i64 {
        self.store.load().await.unwrap()[&due_job(job)]
    }
}

#[async_trait]
impl DueTimes for SqliteDue {
    async fn save(&self, job: Job, due: i64) -> store::Result<()> {
        let fault = lock(&self.fault).take();
        match fault {
            // The next admitted write is this save.
            Some(Fault::Refused) => self.control.expire_next_after_begin(),
            Some(Fault::Unknown(commit)) => self.control.arm(commit).unwrap(),
            Some(Fault::LostReply) | None => {}
        }
        let mut result = self.store.save(due_job(job), due).await;
        if fault == Some(Fault::LostReply) {
            result.unwrap();
            result = Err(StoreError::Unrepresentable);
        }
        lock(&self.saves).push((job, due, result.is_ok()));
        result
    }
}

struct PinnedUtc(AtomicI64);

impl PinnedUtc {
    fn at(&self, now: i64) {
        self.0.store(now, Ordering::SeqCst);
    }
}

impl Clock for PinnedUtc {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

struct Attempt {
    started: Instant,
    finished: Instant,
    look_count: usize,
    completion_utc: i64,
    result: Result<Ran, String>,
}

struct BatchDriver {
    wired: Wired,
    jobs: Vec<Job>,
    clock: Arc<PinnedUtc>,
    due: Arc<SqliteDue>,
    /// First-pass eligibility of a job that has no stored time.
    defaults: BTreeMap<Job, i64>,
    attempts: Mutex<Vec<Attempt>>,
}

impl BatchDriver {
    fn new(real: &Real, job: Job, now: i64) -> Self {
        Self::for_jobs(real, vec![job], now)
    }

    fn for_jobs(real: &Real, jobs: Vec<Job>, now: i64) -> Self {
        let mut wired = Wired::new(real, BTreeMap::new());
        let clock = Arc::new(PinnedUtc(AtomicI64::new(now)));
        let due = Arc::new(SqliteDue::open(real));
        wired.handlers.clock = clock.clone();
        wired.handlers.due = due.clone();
        Self {
            wired,
            jobs,
            clock,
            due,
            defaults: BTreeMap::new(),
            attempts: Mutex::default(),
        }
    }

    /// Start a driver from what the database holds now, and from nothing else.
    async fn drive(&self, during: impl Future<Output = ()>) -> Stopped {
        let stop = CancellationToken::new();
        let loaded = self.due.store.load().await.unwrap();
        let stored = self
            .jobs
            .iter()
            .filter_map(|&job| loaded.get(&due_job(job)).map(|&due| (job, due)))
            .collect();
        let driver = Driver::with_defaults(stored, self.defaults.clone());
        let (stopped, ()) = tokio::join!(
            driver.run(
                self,
                self.clock.as_ref(),
                stop.clone(),
                Duration::from_secs(5)
            ),
            async {
                during.await;
                stop.cancel();
            }
        );
        assert!(stopped.interrupted.is_empty());
        stopped
    }

    /// Sample at S and just before the cap before allowing the first deletion.
    async fn reach_cap(&self, job: Job, cap: i64, stored: i64) {
        until("startup look", || self.wired.log.sampled() >= 1).await;
        self.clock.at(cap - 1);
        until("look before cap", || self.wired.log.sampled() >= 2).await;
        assert_eq!(self.wired.writes.count.load(Ordering::SeqCst), 0);
        assert!(lock(&self.attempts).is_empty());
        assert!(lock(&self.due.saves).is_empty());
        assert_eq!(self.due.load(job).await, stored);
        self.clock.at(cap);
    }

    /// Wait for `count` passes that ask for no save.
    async fn settled(&self, count: usize) {
        // The joined driver polls the real handler and the pass result before
        // this branch can observe the completion.
        until("settled deletion pass", || {
            lock(&self.attempts).len() >= count
        })
        .await;
    }

    /// Wait for the answers of `count` saves.
    async fn saved(&self, count: usize) {
        // The joined driver takes the answer before this branch can see it.
        until("answered save", || lock(&self.due.saves).len() >= count).await;
    }

    fn completed(&self, index: usize, utc: i64, next_due_at: i64) {
        let attempts = lock(&self.attempts);
        assert_eq!(attempts[index].completion_utc, utc);
        assert_eq!(attempts[index].result, Ok(Ran::Completed { next_due_at }));
    }
}

#[async_trait]
impl Jobs for BatchDriver {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        let started = Instant::now();
        let look_count = self.wired.log.sampled();
        let result = self.wired.handlers.run(job).await;
        lock(&self.attempts).push(Attempt {
            started,
            finished: Instant::now(),
            look_count,
            completion_utc: self.clock.now_ms(),
            result: result.as_ref().copied().map_err(ToString::to_string),
        });
        result
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        self.wired.handlers.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        self.wired.handlers.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due: i64) -> store::Result<()> {
        self.wired.handlers.save_due(job, due).await
    }
}

#[tokio::test]
async fn capped_full_batches_of_request_keys_save_and_restart_on_the_first_eligible_tick() {
    capped_full_batch(Job::ExpireRequestKeys, 5 * MINUTE).await;
}

#[tokio::test]
async fn capped_full_batches_of_finished_intents_save_and_restart_on_the_first_eligible_tick() {
    capped_full_batch(Job::PerformIntents, 30_000).await;
}

async fn capped_full_batch(job: Job, period: i64) {
    let real = Real::new();
    let rows = Rows::seed(&real, job, BACKLOG).await;
    let cap = T0 + period;
    let stored = cap + 2 * period;
    confirm(&real, job, stored).await;

    // The previous boot's deadline is already stored when UTC steps back.
    let real = reopen_holding(real, job, stored, 1).await;
    let first = BatchDriver::new(&real, job, T0);
    let stopped = first
        .drive(async {
            first.reach_cap(job, cap, stored).await;
            first.saved(1).await;
        })
        .await;
    first.completed(0, cap, cap);
    assert_eq!(stopped.due[&job], cap);
    assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
    assert_eq!(*lock(&first.due.saves), [(job, cap, true)]);
    rows.check(&real, job, 1).await;
    drop(first);

    let real = reopen_holding(real, job, cap, 2).await;
    let restart = cap + 1;
    assert!(restart < stored.min(restart + period));
    let second = BatchDriver::new(&real, job, restart);
    assert_eq!(second.due.load(job).await, cap);
    let stopped = second.drive(second.saved(1)).await;
    second.completed(0, restart, restart + period);
    assert_eq!(lock(&second.attempts)[0].look_count, 0);
    assert_eq!(second.wired.writes.count.load(Ordering::SeqCst), 1);
    assert_eq!(stopped.due[&job], restart + period);
    assert_eq!(*lock(&second.due.saves), [(job, restart + period, true)]);
    rows.check(&real, job, 0).await;
    drop(second);

    reopen_holding(real, job, restart + period, 3).await;
}

#[tokio::test]
async fn capped_batch_rollback_keeps_the_deadline_and_paces_the_retry() {
    for (job, period) in BATCHES {
        let real = Real::new();
        let rows = Rows::seed(&real, job, BACKLOG).await;
        let cap = T0 + period;
        let stored = cap + 2 * period;
        confirm(&real, job, stored).await;
        let first = BatchDriver::new(&real, job, T0);
        first
            .wired
            .writes
            .rollback_next
            .store(true, Ordering::SeqCst);
        first
            .drive(async {
                first.reach_cap(job, cap, stored).await;
                first.settled(1).await;
                assert!(
                    lock(&first.attempts)[0]
                        .result
                        .as_ref()
                        .unwrap_err()
                        .contains("synthetic rollback")
                );
                assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
                assert!(lock(&first.due.saves).is_empty());
                // Keep the retry ineligible while counting the rolled-back rows.
                first.clock.at(cap - 1);
                assert_eq!(first.due.load(job).await, stored);
                rows.check(&real, job, BACKLOG).await;
                first.clock.at(cap);
                first.saved(1).await;
            })
            .await;
        {
            let attempts = lock(&first.attempts);
            assert_eq!(attempts.len(), 2);
            assert!(attempts[1].started.duration_since(attempts[0].finished) >= TICK);
        }
        first.completed(1, cap, cap);
        assert_eq!(*lock(&first.due.saves), [(job, cap, true)]);
        rows.check(&real, job, 1).await;
        drop(first);
        reopen_holding(real, job, cap, 2).await;
    }
}

#[tokio::test]
async fn capped_batches_with_unknown_commits_leave_the_stored_deadline() {
    for (job, period) in BATCHES {
        for (fault, left) in [
            (CommitFault::CommittedUnknown, 1),
            (CommitFault::RolledBackUnknown, BACKLOG),
        ] {
            let real = Real::new();
            let rows = Rows::seed(&real, job, BACKLOG).await;
            let cap = T0 + period;
            let stored = cap + 2 * period;
            confirm(&real, job, stored).await;
            let first = BatchDriver::new(&real, job, T0);
            real.control.arm(fault).unwrap();
            let stopped = first
                .drive(async {
                    first.reach_cap(job, cap, stored).await;
                    first.settled(1).await;
                })
                .await;
            assert!(
                lock(&first.attempts)[0].result.is_err(),
                "{job:?} {fault:?}"
            );
            assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
            assert!(lock(&first.due.saves).is_empty(), "{job:?} {fault:?}");
            assert_eq!(stopped.due[&job], cap);
            drop(first);

            let real = reopen_holding(real, job, stored, 1).await;
            rows.check(&real, job, left).await;
        }
    }
}

/// The deletion has committed, and the save of the completion does not happen.
#[tokio::test]
async fn a_refused_capped_due_save_restarts_with_the_original_deadline() {
    for (job, period) in BATCHES {
        for fault in [
            Fault::Refused,
            Fault::Unknown(CommitFault::RolledBackUnknown),
        ] {
            let real = Real::new();
            let rows = Rows::seed(&real, job, BACKLOG).await;
            let cap = T0 + period;
            let stored = cap + 2 * period;
            confirm(&real, job, stored).await;
            let first = BatchDriver::new(&real, job, T0);
            *lock(&first.due.fault) = Some(fault);
            let stopped = first
                .drive(async {
                    first.reach_cap(job, cap, stored).await;
                    first.saved(1).await;
                })
                .await;
            first.completed(0, cap, cap);
            assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
            assert_eq!(stopped.due[&job], cap);
            assert_eq!(*lock(&first.due.saves), [(job, cap, false)], "{fault:?}");
            assert!(!real.control.expiry_pending(), "{fault:?}");
            drop(first);

            let real = reopen_holding(real, job, stored, 1).await;
            rows.check(&real, job, 1).await;
            let restart = cap + 1;
            let second = BatchDriver::new(&real, job, restart);
            assert_eq!(second.due.load(job).await, stored);
            let restart_cap = stored.min(restart + period);
            assert!(restart_cap > restart);
            second
                .drive(async {
                    second.reach_cap(job, restart_cap, stored).await;
                    second.saved(1).await;
                })
                .await;
            second.completed(0, restart_cap, restart_cap + period);
            assert_eq!(
                *lock(&second.due.saves),
                [(job, restart_cap + period, true)]
            );
            rows.check(&real, job, 0).await;
            drop(second);
            reopen_holding(real, job, restart_cap + period, 2).await;
        }
    }
}

/// The save commits and its acknowledgement is lost. The adapter reads an
/// unknown COMMIT back and answers that it held; a reply lost on the way to the
/// driver does not. A restart loads the completion either way.
#[tokio::test]
async fn a_committed_capped_due_save_restarts_with_the_completion() {
    for (job, period) in BATCHES {
        for (fault, told) in [
            (Fault::Unknown(CommitFault::CommittedUnknown), true),
            (Fault::LostReply, false),
        ] {
            let real = Real::new();
            let rows = Rows::seed(&real, job, BACKLOG).await;
            let cap = T0 + period;
            let stored = cap + 2 * period;
            confirm(&real, job, stored).await;
            let first = BatchDriver::new(&real, job, T0);
            *lock(&first.due.fault) = Some(fault);
            first
                .drive(async {
                    first.reach_cap(job, cap, stored).await;
                    first.saved(1).await;
                })
                .await;
            first.completed(0, cap, cap);
            assert_eq!(*lock(&first.due.saves), [(job, cap, told)], "{fault:?}");
            rows.check(&real, job, 1).await;
            drop(first);

            let real = reopen_holding(real, job, cap, 2).await;
            let restart = cap + 1;
            let second = BatchDriver::new(&real, job, restart);
            assert_eq!(second.due.load(job).await, cap);
            second.drive(second.saved(1)).await;
            second.completed(0, restart, restart + period);
            assert_eq!(lock(&second.attempts)[0].look_count, 0);
            assert_eq!(*lock(&second.due.saves), [(job, restart + period, true)]);
            rows.check(&real, job, 0).await;
            drop(second);
            reopen_holding(real, job, restart + period, 3).await;
        }
    }
}

/// With a second full batch the retry completes at the same pinned time, so the
/// driver proposes the identical timestamp. Where the first save had committed
/// unheard, the repeat adds no revision.
#[tokio::test]
async fn a_due_save_that_was_not_acknowledged_is_repeated_after_a_tick() {
    for (job, period) in BATCHES {
        for fault in [
            Fault::Refused,
            Fault::Unknown(CommitFault::RolledBackUnknown),
            Fault::LostReply,
        ] {
            let real = Real::new();
            let rows = Rows::seed(&real, job, TWO_BATCHES).await;
            let cap = T0 + period;
            let stored = cap + 2 * period;
            confirm(&real, job, stored).await;
            let first = BatchDriver::new(&real, job, T0);
            *lock(&first.due.fault) = Some(fault);
            let stopped = first
                .drive(async {
                    first.reach_cap(job, cap, stored).await;
                    first.saved(2).await;
                })
                .await;
            {
                let attempts = lock(&first.attempts);
                assert_eq!(attempts.len(), 2);
                assert!(attempts[1].started.duration_since(attempts[0].finished) >= TICK);
            }
            first.completed(0, cap, cap);
            first.completed(1, cap, cap);
            assert_eq!(
                *lock(&first.due.saves),
                [(job, cap, false), (job, cap, true)]
            );
            assert_eq!(stopped.due[&job], cap);
            rows.check(&real, job, 1).await;
            drop(first);
            reopen_holding(real, job, cap, 2).await;
        }
    }
}

#[tokio::test]
async fn completed_batches_adopt_the_stored_deadline_without_a_duplicate_save() {
    for (job, period) in BATCHES {
        for count in [BACKLOG, 1] {
            let real = Real::new();
            let rows = Rows::seed(&real, job, count).await;
            let cap = T0 + period;
            // A full batch returns C. A short batch returns C + P, restoring
            // the original effective deadline after it had been capped to C.
            let stored = if count == BACKLOG { cap } else { cap + period };
            confirm(&real, job, stored).await;
            let first = BatchDriver::new(&real, job, T0);
            let stopped = first
                .drive(async {
                    first.reach_cap(job, cap, stored).await;
                    first.settled(1).await;
                })
                .await;
            first.completed(0, cap, stored);
            assert_eq!(stopped.due[&job], stored);
            assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
            assert!(lock(&first.due.saves).is_empty());
            rows.check(&real, job, usize::from(count == BACKLOG)).await;
            // Nor would a repeat of the stored time add a revision.
            first.due.store.save(due_job(job), stored).await.unwrap();
            drop(first);
            reopen_holding(real, job, stored, 1).await;
        }
    }
}

#[tokio::test]
async fn a_default_applies_only_where_no_time_is_stored() {
    for (job, period) in BATCHES {
        let real = Real::new();
        let rows = Rows::seed(&real, job, 1).await;
        let mut first = BatchDriver::new(&real, job, T0);
        assert!(first.due.store.load().await.unwrap().is_empty());
        first.defaults = BTreeMap::from([(job, T0)]);
        first.drive(first.saved(1)).await;
        first.completed(0, T0, T0 + period);
        assert_eq!(*lock(&first.due.saves), [(job, T0 + period, true)]);
        rows.check(&real, job, 0).await;
        drop(first);

        // The stored time wins over a default that would run at once.
        let real = real.reopen().await;
        let mut second = BatchDriver::new(&real, job, T0 + 1);
        second.defaults = BTreeMap::from([(job, T0)]);
        let stopped = second.drive(two_looks(&second.wired)).await;
        assert!(lock(&second.attempts).is_empty());
        assert_eq!(stopped.due[&job], T0 + period);
    }
}
