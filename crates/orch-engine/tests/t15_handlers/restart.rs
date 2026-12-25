//! A restart: the database is closed and opened again, and a new driver starts
//! from the due times that were confirmed.

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::path::PathBuf;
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
use orch_infra::sqlite::test_support::CommitFault;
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

const BATCHES: [(Job, i64); 2] = [
    (Job::ExpireRequestKeys, 5 * MINUTE),
    (Job::PerformIntents, 30_000),
];
const BACKLOG: usize = 1_001;

#[derive(Default)]
struct Rows {
    eligible_intents: Vec<u64>,
    kept_intents: Vec<u64>,
    pending_intents: Vec<u64>,
}

impl Rows {
    async fn seed(real: &Real, job: Job, count: usize) -> Self {
        match job {
            Job::ExpireRequestKeys => {
                real.keys(0, count, T0 - KEY_TTL_MS).await;
                real.keys(BACKLOG, 1, T0).await;
                Self::default()
            }
            Job::PerformIntents => Self {
                eligible_intents: real.intents(count, T0 - DONE_RETENTION_MS).await,
                kept_intents: real.intents(1, T0).await,
                pending_intents: real.intents_pending(1, T0 - DONE_RETENTION_MS).await,
            },
            _ => unreachable!("only bounded deletion jobs"),
        }
    }

    async fn check(&self, real: &Real, job: Job, left: usize) {
        if job == Job::ExpireRequestKeys {
            assert_eq!(real.keys_left(0, BACKLOG).await, left);
            assert_eq!(real.keys_left(BACKLOG, 1).await, 1);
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

/// A single test job's deadline. A new instance loads from disk and starts with
/// an empty save journal. The due-time store outlives each driver and adapter.
struct FileDue {
    path: PathBuf,
    job: Job,
    refuse: bool,
    saves: Mutex<Vec<(i64, bool)>>,
}

impl FileDue {
    fn open(real: &Real, job: Job, refuse: bool) -> Self {
        Self {
            path: real.root.path().join("test-due"),
            job,
            refuse,
            saves: Mutex::default(),
        }
    }

    fn load(&self) -> i64 {
        fs::read_to_string(&self.path).unwrap().parse().unwrap()
    }

    fn store(&self, due: i64) {
        let staged = self.path.with_extension("new");
        fs::write(&staged, due.to_string()).unwrap();
        fs::rename(staged, &self.path).unwrap();
    }
}

#[async_trait]
impl DueTimes for FileDue {
    async fn save(&self, job: Job, due: i64) -> store::Result<()> {
        assert_eq!(job, self.job);
        if !self.refuse {
            self.store(due);
        }
        lock(&self.saves).push((due, !self.refuse));
        if self.refuse {
            return Err(StoreError::Unrepresentable);
        }
        Ok(())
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
    clock: Arc<PinnedUtc>,
    due: Arc<FileDue>,
    attempts: Mutex<Vec<Attempt>>,
}

impl BatchDriver {
    fn new(real: &Real, job: Job, now: i64, refuse: bool) -> Self {
        let mut wired = Wired::new(real, BTreeMap::new());
        let clock = Arc::new(PinnedUtc(AtomicI64::new(now)));
        let due = Arc::new(FileDue::open(real, job, refuse));
        wired.handlers.clock = clock.clone();
        wired.handlers.due = due.clone();
        Self {
            wired,
            clock,
            due,
            attempts: Mutex::default(),
        }
    }

    async fn drive(&self, during: impl Future<Output = ()>) -> Stopped {
        let stop = CancellationToken::new();
        let driver = Driver::new(BTreeMap::from([(self.due.job, self.due.load())]));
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
    async fn reach_cap(&self, cap: i64, stored: i64) {
        until("startup look", || self.wired.log.sampled() >= 1).await;
        self.clock.at(cap - 1);
        until("look before cap", || self.wired.log.sampled() >= 2).await;
        assert_eq!(self.wired.writes.count.load(Ordering::SeqCst), 0);
        assert!(lock(&self.due.saves).is_empty());
        assert_eq!(self.due.load(), stored);
        self.clock.at(cap);
    }

    async fn settled(&self, count: usize) {
        // The joined driver polls the real handler, the synchronous test save
        // and the pass result before this branch can observe the completion.
        until("settled deletion pass", || {
            lock(&self.attempts).len() >= count
        })
        .await;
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
    FileDue::open(&real, job, false).store(stored);

    // The previous boot's deadline is already on disk when UTC steps back.
    let real = real.reopen().await;
    let first = BatchDriver::new(&real, job, T0, false);
    assert_eq!(first.due.load(), stored);
    let stopped = first
        .drive(async {
            first.reach_cap(cap, stored).await;
            first.settled(1).await;
        })
        .await;
    first.completed(0, cap, cap);
    assert_eq!(stopped.due[&job], cap);
    assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
    assert_eq!(first.due.load(), cap, "{job:?} durable deadline");
    assert_eq!(*lock(&first.due.saves), [(cap, true)]);
    rows.check(&real, job, 1).await;
    drop(first);

    let real = real.reopen().await;
    let restart = cap + 1;
    assert!(restart < stored.min(restart + period));
    let second = BatchDriver::new(&real, job, restart, false);
    assert_eq!(second.due.load(), cap);
    let stopped = second.drive(second.settled(1)).await;
    second.completed(0, restart, restart + period);
    assert_eq!(lock(&second.attempts)[0].look_count, 0);
    assert_eq!(second.wired.writes.count.load(Ordering::SeqCst), 1);
    assert_eq!(stopped.due[&job], restart + period);
    assert_eq!(second.due.load(), restart + period);
    assert_eq!(*lock(&second.due.saves), [(restart + period, true)]);
    rows.check(&real, job, 0).await;
}

#[tokio::test]
async fn capped_batch_rollback_keeps_the_deadline_and_paces_the_retry() {
    for (job, period) in BATCHES {
        let real = Real::new();
        let rows = Rows::seed(&real, job, BACKLOG).await;
        let cap = T0 + period;
        let stored = cap + 2 * period;
        let first = BatchDriver::new(&real, job, T0, false);
        first.due.store(stored);
        first
            .wired
            .writes
            .rollback_next
            .store(true, Ordering::SeqCst);
        first
            .drive(async {
                first.reach_cap(cap, stored).await;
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
                assert_eq!(first.due.load(), stored);
                // Keep the retry ineligible while counting the rolled-back rows.
                first.clock.at(cap - 1);
                rows.check(&real, job, BACKLOG).await;
                first.clock.at(cap);
                first.settled(2).await;
            })
            .await;
        {
            let attempts = lock(&first.attempts);
            assert_eq!(attempts.len(), 2);
            assert!(attempts[1].started.duration_since(attempts[0].finished) >= TICK);
        }
        first.completed(1, cap, cap);
        assert_eq!(*lock(&first.due.saves), [(cap, true)]);
        assert_eq!(first.due.load(), cap);
        rows.check(&real, job, 1).await;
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
            let first = BatchDriver::new(&real, job, T0, false);
            first.due.store(stored);
            real.control.arm(fault).unwrap();
            let stopped = first
                .drive(async {
                    first.reach_cap(cap, stored).await;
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

            let real = real.reopen().await;
            assert_eq!(FileDue::open(&real, job, false).load(), stored);
            rows.check(&real, job, left).await;
        }
    }
}

#[tokio::test]
async fn a_refused_capped_due_save_restarts_with_the_original_deadline() {
    for (job, period) in BATCHES {
        let real = Real::new();
        let rows = Rows::seed(&real, job, BACKLOG).await;
        let cap = T0 + period;
        let stored = cap + 2 * period;
        let first = BatchDriver::new(&real, job, T0, true);
        first.due.store(stored);
        let stopped = first
            .drive(async {
                first.reach_cap(cap, stored).await;
                first.settled(1).await;
            })
            .await;
        first.completed(0, cap, cap);
        assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
        assert_eq!(stopped.due[&job], cap);
        assert_eq!(*lock(&first.due.saves), [(cap, false)]);
        assert_eq!(first.due.load(), stored);
        drop(first);

        let real = real.reopen().await;
        rows.check(&real, job, 1).await;
        let restart = cap + 1;
        let second = BatchDriver::new(&real, job, restart, false);
        assert_eq!(second.due.load(), stored);
        let restart_cap = stored.min(restart + period);
        assert!(restart_cap > restart);
        second
            .drive(async {
                second.reach_cap(restart_cap, stored).await;
                second.settled(1).await;
            })
            .await;
        second.completed(0, restart_cap, restart_cap + period);
        assert_eq!(*lock(&second.due.saves), [(restart_cap + period, true)]);
        assert_eq!(second.due.load(), restart_cap + period);
        rows.check(&real, job, 0).await;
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
            let first = BatchDriver::new(&real, job, T0, false);
            first.due.store(stored);
            let stopped = first
                .drive(async {
                    first.reach_cap(cap, stored).await;
                    first.settled(1).await;
                })
                .await;
            first.completed(0, cap, stored);
            assert_eq!(stopped.due[&job], stored);
            assert_eq!(first.wired.writes.count.load(Ordering::SeqCst), 1);
            assert!(lock(&first.due.saves).is_empty());
            assert_eq!(first.due.load(), stored);
            rows.check(&real, job, usize::from(count == BACKLOG)).await;
        }
    }
}
