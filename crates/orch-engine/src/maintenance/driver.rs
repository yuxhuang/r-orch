//! The loop that drives the maintenance jobs from one timer (R43) and ends at
//! a stop (R139). Inactive: nothing in the daemon calls it. `handlers` gives it
//! the jobs that are built, the daemon builds no handlers, and no store of due
//! times is implemented.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{BoxFuture, pending, ready};
use futures::stream::{FuturesUnordered, StreamExt};
use orch_core::clock::Clock;
use orch_core::store;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;

use super::timer::Job;
use super::{attention_expiry, optimize, prune, request_keys};

/// The clock and WAL sample period and the minimum delay between attempts.
pub const TICK: Duration = Duration::from_millis(TICK_MS.unsigned_abs());

const TICK_MS: i64 = 1_000;

const WAL_THRESHOLD: u64 = 64 * 1024 * 1024;

/// The period of each ordinary job, from the spec's "Maintenance jobs". Lease
/// expiry and the checkpoint keep their own due-time rules. The spec gives
/// context and message expiry "as in 1.0" and nothing here defines a period for
/// them: the caller may supply one with [`Driver::with_period`], and otherwise
/// their deadlines stay as supplied.
fn period_ms(job: Job) -> Option<NonZeroU64> {
    const HALF_MINUTE: NonZeroU64 = NonZeroU64::new(30 * 1_000).unwrap();
    const DAY: NonZeroU64 = NonZeroU64::new(24 * 60 * 60 * 1_000).unwrap();
    match job {
        Job::PerformIntents | Job::EvaluateAttention => Some(HALF_MINUTE),
        Job::ExpireRequestKeys => Some(request_keys::PERIOD_MS),
        Job::PruneEvents => Some(prune::PERIOD_MS),
        Job::ExpireAttention => Some(attention_expiry::PERIOD_MS),
        Job::OptimizeDb => Some(optimize::PERIOD_MS),
        Job::SweepBlobs => Some(DAY),
        Job::LeaseExpiry | Job::CheckpointWal | Job::ExpireContext | Job::ExpireMessages => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSample {
    BacklogBytes(u64),
    NotWired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointTrigger {
    Size,
    Timer,
}

/// What one pass of an ordinary job or lease expiry established.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ran {
    /// The pass completed. The driver saves this due time and only then uses it.
    Completed { next_due_at: i64 },
    /// The job committed this due time together with its own effects, as lease
    /// expiry does, so the driver uses it and saves nothing.
    Saved { next_due_at: i64 },
    /// The pass settled one step of a round that has more. Ask again without
    /// the pause between attempts, behind the other jobs that are due, keeping
    /// the durable deadline.
    Continue,
    /// Ask again at this time in memory, keeping the durable deadline.
    Retry { next_due_at: i64 },
    /// Nothing implements this job. Nothing ran, and its due time stays.
    NotWired,
}

/// Why a pass, WAL sample or checkpoint could not complete.
pub type JobError = Box<dyn std::error::Error + Send + Sync>;

/// The jobs and the store of their due times, as the driver's caller wires them.
/// A lease expiry pass and one other pass can run concurrently, including
/// their due saves. WAL sampling, checkpointing and its due save are independent.
#[async_trait]
pub trait Jobs: Send + Sync {
    /// One pass of `job`, never [`Job::CheckpointWal`]. At a stop the driver
    /// drops this future: what it has submitted commits or rolls back by
    /// itself, and dropping it must submit nothing more.
    async fn run(&self, job: Job) -> Result<Ran, JobError>;

    /// Observe logical backlog without a checkpoint, writer admission or a
    /// lock held for the duration of a checkpoint. The adapter must return
    /// within the sampling period to meet R126.
    async fn look(&self) -> Result<WalSample, JobError>;

    /// Make one checkpoint call on its own connection. Only a successful call
    /// returns a replacement UTC deadline, calculated from its completion.
    /// At a stop the caller must fence submission at the actual call boundary.
    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError>;

    /// Durably replace the stored due time of `job`.
    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()>;
}

/// What a stop left behind.
#[derive(Debug, PartialEq, Eq)]
pub struct Stopped {
    /// The due times the driver was using. A save that the stop interrupted may
    /// have stored a newer one. Startup caps and defaults may still differ
    /// from what a restart will load.
    pub due: BTreeMap<Job, i64>,
    /// Jobs that were asked for and had nothing behind them.
    pub unwired: BTreeSet<Job>,
    /// Jobs still in progress when the driver gave up on them.
    pub interrupted: BTreeSet<Job>,
}

/// The single maintenance timer.
pub struct Driver {
    completions: JobCompletions,
    due: BTreeMap<Job, Deadline>,
    /// Periods from the caller, for jobs that [`period_ms`] gives none.
    periods: BTreeMap<Job, NonZeroU64>,
}

/// The last completed pass of each job in this runtime. An empty sample means
/// no job has completed since its owner started.
#[derive(Clone, Default)]
pub(crate) struct JobCompletions(Arc<Mutex<BTreeMap<Job, i64>>>);

impl JobCompletions {
    fn record(&self, job: Job, completed_at: i64) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(job, completed_at);
    }

    pub(crate) fn sample(&self) -> BTreeMap<Job, i64> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Deadline {
    effective: i64,
    stored: Option<i64>,
}

impl Deadline {
    fn confirmed(due: i64) -> Self {
        Self {
            effective: due,
            stored: Some(due),
        }
    }
}

impl Driver {
    /// Run only jobs with a loaded deadline, in UTC milliseconds.
    pub fn new(stored: BTreeMap<Job, i64>) -> Self {
        Self::with_defaults(stored, BTreeMap::new())
    }

    /// Use defaults for jobs that lack a stored deadline. The defaults set
    /// first-pass eligibility until the job or the due-time save confirms a
    /// deadline. A WAL default times the first timer checkpoint until a call
    /// succeeds. With neither deadline, only the backlog size calls one.
    pub fn with_defaults(stored: BTreeMap<Job, i64>, defaults: BTreeMap<Job, i64>) -> Self {
        let mut due: BTreeMap<_, _> = stored
            .into_iter()
            .map(|(job, due)| (job, Deadline::confirmed(due)))
            .collect();
        for (job, effective) in defaults {
            due.entry(job).or_insert(Deadline {
                effective,
                stored: None,
            });
        }
        Self {
            completions: JobCompletions::default(),
            due,
            periods: BTreeMap::new(),
        }
    }

    pub(crate) fn recording(mut self, completions: JobCompletions) -> Self {
        self.completions = completions;
        self
    }

    /// Supply the period that the caller runs `job` by, where the driver knows
    /// none, so that the start pulls its deadline in as well.
    pub fn with_period(mut self, job: Job, period: NonZeroU64) -> Self {
        self.periods.insert(job, period);
        self
    }

    /// Let a job do startup work before its usual deadline. Return the
    /// effective ordinary deadline so the job can resume its schedule.
    pub(crate) fn start_job_now(&mut self, job: Job, now: i64) -> Option<i64> {
        let deadline = self.due.get_mut(&job)?;
        let mut ordinary = deadline.effective;
        if let Some(period) = period_ms(job).or_else(|| self.periods.get(&job).copied()) {
            ordinary = ordinary.min(now.saturating_add_unsigned(period.get()));
        }
        deadline.effective = now;
        Some(ordinary)
    }

    /// Run jobs as they come due until `stop` is cancelled.
    ///
    /// A clock set back while nothing ran can leave a stored deadline further
    /// ahead than its job's period. The start pulls an ordinary job's deadline
    /// in to one period from now, and saves nothing.
    ///
    /// Start eligible jobs oldest first, with ties in declared order. A
    /// pending ordinary pass cannot occupy the lease expiry or WAL slots.
    ///
    /// On stop, drop the job and sample futures. Allow the checkpoint and any
    /// outstanding WAL due save to settle within the same bounded grace.
    pub async fn run(
        mut self,
        jobs: &dyn Jobs,
        clock: &dyn Clock,
        stop: CancellationToken,
        look_grace: Duration,
    ) -> Stopped {
        let mut wal = Wal::new(self.due.remove(&Job::CheckpointWal));
        let started = clock.now_ms();
        for (&job, due) in &mut self.due {
            if let Some(period) = period_ms(job).or_else(|| self.periods.get(&job).copied()) {
                due.effective = due
                    .effective
                    .min(started.saturating_add_unsigned(period.get()));
            }
        }
        let mut unwired = BTreeSet::new();
        let mut running = BTreeSet::new();
        let mut passes: FuturesUnordered<BoxFuture<'_, PassResult>> = FuturesUnordered::new();
        let mut cooldowns = BTreeMap::new();

        while !stop.is_cancelled() {
            let now = clock.now_ms();
            let instant = Instant::now();
            let mut wake = instant + TICK;
            let mut candidate = None;
            let ordinary_running = running.iter().any(|&job| job != Job::LeaseExpiry);
            for (&job, deadline) in &self.due {
                let due = deadline.effective;
                let expiry = job == Job::LeaseExpiry;
                if unwired.contains(&job)
                    || (expiry && running.contains(&job))
                    || (!expiry && ordinary_running)
                {
                    continue;
                }
                let (eligible_at, order) = cooldowns.get(&job).copied().unwrap_or((instant, due));
                if due <= now && eligible_at <= instant {
                    // A returned attempt goes behind work already due. Keep
                    // the UTC ordering key separate from elapsed eligibility.
                    let key = (due.max(order), job);
                    candidate = Some(candidate.map_or(key, |best| key.min(best)));
                } else {
                    let until_due = Duration::from_millis(due.saturating_sub(now).max(0) as u64);
                    wake = wake.min((instant + until_due.min(TICK)).max(eligible_at));
                }
            }
            if !unwired.contains(&Job::CheckpointWal) {
                wake = wake.min(wal.next_look);
            }

            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                Some(result) = passes.next(), if !passes.is_empty() => {
                    running.remove(&result.job);
                    if result.unwired {
                        unwired.insert(result.job);
                    }
                    if let Some(due) = result.due {
                        self.due.insert(result.job, due);
                    }
                    if let Some(at) = result.completed_at {
                        self.completions.record(result.job, at);
                    }
                    // The next step of a round is eligible at once, ordered
                    // behind what is due now.
                    let (pause, pause_ms) = if result.continues {
                        (Duration::ZERO, 1)
                    } else {
                        (TICK, TICK_MS)
                    };
                    cooldowns.insert(result.job, (Instant::now() + pause, clock.now_ms().saturating_add(pause_ms)));
                }
                result = poll_slot(&mut wal.checkpoint) => {
                    wal.checkpoint = None;
                    match result {
                        Ok(due) => {
                            self.completions.record(Job::CheckpointWal, clock.now_ms());
                            wal.next_due = Some(due);
                            wal.save_requested = true;
                        }
                        Err(error) => {
                            tracing::warn!(%error, "write-ahead-log checkpoint failed");
                            wal.retry_at = Instant::now() + TICK;
                        }
                    }
                }
                saved = poll_slot(&mut wal.save) => {
                    wal.save = None;
                    if let Some(due) = saved {
                        wal.stored_due = Some(due);
                    }
                }
                result = poll_slot(&mut wal.look) => {
                    wal.look = None;
                    match result {
                        Ok(WalSample::NotWired) => {
                            tracing::warn!(job = ?Job::CheckpointWal, "maintenance job is not wired");
                            unwired.insert(Job::CheckpointWal);
                        }
                        Ok(WalSample::BacklogBytes(bytes)) => {
                            wal.consider_checkpoint(jobs, &stop, clock.now_ms(), bytes);
                            wal.save_requested = true;
                        }
                        Err(error) => tracing::warn!(%error, "write-ahead-log look failed"),
                    }
                }
                () = ready(()), if candidate.is_some() || wake <= instant || wal.can_save() => {
                    if !unwired.contains(&Job::CheckpointWal) && wal.next_look <= instant {
                        wal.advance_look(instant);
                        if wal.look.is_none() {
                            let stop = &stop;
                            wal.look = Some(Box::pin(async move {
                                if stop.is_cancelled() {
                                    return Ok(WalSample::NotWired);
                                }
                                jobs.look().await
                            }));
                        }
                    }
                    if let Some((_, job)) = candidate {
                        running.insert(job);
                        passes.push(Box::pin(run_pass(jobs, clock, &stop, job, self.due[&job].stored)));
                    }
                    wal.start_save(jobs, &stop);
                }
                () = sleep_until(wake) => {}
            }
        }

        drop(passes);
        wal.look = None;
        if wal.checkpoint.is_some() || wal.save.is_some() {
            let _ = timeout(look_grace, async {
                let checkpoint = async {
                    if let Some(call) = wal.checkpoint.as_mut() {
                        match call.await {
                            Ok(_) => self.completions.record(Job::CheckpointWal, clock.now_ms()),
                            Err(error) => {
                                tracing::warn!(%error, "write-ahead-log checkpoint failed")
                            }
                        }
                        wal.checkpoint = None;
                    }
                };
                let save = async {
                    if let Some(save) = wal.save.as_mut() {
                        if let Some(due) = save.await {
                            wal.stored_due = Some(due);
                        }
                        wal.save = None;
                    }
                };
                tokio::join!(checkpoint, save);
            })
            .await;
        }
        if wal.checkpoint.is_some() || wal.save.is_some() {
            running.insert(Job::CheckpointWal);
        }
        let mut due: BTreeMap<_, _> = self
            .due
            .into_iter()
            .map(|(job, deadline)| (job, deadline.effective))
            .collect();
        if let Some(wal_due) = wal.stored_due.or(wal.supplied_due) {
            due.insert(Job::CheckpointWal, wal_due);
        }
        Stopped {
            due,
            unwired,
            interrupted: running,
        }
    }
}

async fn poll_slot<T>(slot: &mut Option<BoxFuture<'_, T>>) -> T {
    match slot {
        Some(work) => work.await,
        None => pending().await,
    }
}

struct PassResult {
    job: Job,
    due: Option<Deadline>,
    unwired: bool,
    continues: bool,
    completed_at: Option<i64>,
}

async fn run_pass(
    jobs: &dyn Jobs,
    clock: &dyn Clock,
    stop: &CancellationToken,
    job: Job,
    stored_due: Option<i64>,
) -> PassResult {
    let mut result = PassResult {
        job,
        due: None,
        unwired: false,
        continues: false,
        completed_at: None,
    };
    if stop.is_cancelled() {
        return result;
    }
    match jobs.run(job).await {
        Ok(Ran::NotWired) => {
            tracing::warn!(?job, "maintenance job is not wired");
            result.unwired = true;
        }
        Ok(Ran::Continue) => result.continues = true,
        Ok(Ran::Retry { next_due_at }) => {
            result.due = Some(Deadline {
                effective: next_due_at,
                stored: stored_due,
            });
        }
        Ok(ran) => {
            let at = clock.now_ms();
            result.due = accept(jobs, stop, job, stored_due, ran)
                .await
                .map(Deadline::confirmed);
            result.completed_at = result.due.is_some().then_some(at);
        }
        Err(error) => tracing::warn!(?job, %error, "maintenance pass is incomplete"),
    }
    result
}

struct Wal<'a> {
    next_look: Instant,
    retry_at: Instant,
    // A successful call moves the live timer even if its save is pending.
    // Only a confirmed save moves the deadline returned for restart custody.
    next_due: Option<i64>,
    stored_due: Option<i64>,
    // The loaded or default deadline. It is never saved: it times the call
    // while there is no next one.
    supplied_due: Option<i64>,
    save_requested: bool,
    look: Option<BoxFuture<'a, Result<WalSample, JobError>>>,
    checkpoint: Option<BoxFuture<'a, Result<i64, JobError>>>,
    save: Option<BoxFuture<'a, Option<i64>>>,
}

impl<'a> Wal<'a> {
    fn new(supplied: Option<Deadline>) -> Self {
        let now = Instant::now();
        let stored_due = supplied.as_ref().and_then(|due| due.stored);
        Self {
            next_look: now,
            retry_at: now,
            next_due: stored_due,
            stored_due,
            supplied_due: supplied.map(|due| due.effective),
            save_requested: false,
            look: None,
            checkpoint: None,
            save: None,
        }
    }

    fn advance_look(&mut self, now: Instant) {
        // Stay on the sample grid, dropping missed ticks without a burst.
        let remainder = now.duration_since(self.next_look).subsec_nanos();
        self.next_look = now + TICK - Duration::from_nanos(u64::from(remainder));
    }

    fn consider_checkpoint(
        &mut self,
        jobs: &'a dyn Jobs,
        stop: &'a CancellationToken,
        now: i64,
        bytes: u64,
    ) {
        if self.checkpoint.is_some() || Instant::now() < self.retry_at {
            return;
        }
        let trigger = if bytes >= WAL_THRESHOLD {
            CheckpointTrigger::Size
        } else if self
            .next_due
            .or(self.supplied_due)
            .is_some_and(|due| due <= now)
        {
            CheckpointTrigger::Timer
        } else {
            return;
        };
        self.checkpoint = Some(Box::pin(async move {
            if stop.is_cancelled() {
                return Err("checkpoint stopped before submission".into());
            }
            jobs.checkpoint(trigger).await
        }));
    }

    fn can_save(&self) -> bool {
        self.save_requested && self.save.is_none()
    }

    fn start_save(&mut self, jobs: &'a dyn Jobs, stop: &'a CancellationToken) {
        if !self.can_save() {
            return;
        }
        self.save_requested = false;
        if self.next_due != self.stored_due
            && let Some(next_due_at) = self.next_due
        {
            self.save = Some(Box::pin(accept(
                jobs,
                stop,
                Job::CheckpointWal,
                self.stored_due,
                Ran::Completed { next_due_at },
            )));
        }
    }
}

/// The completion boundary: the due time to use from now on, or `None` to keep
/// the old one. Adopt a due time already confirmed in storage, or use the
/// replacement once its save is acknowledged.
async fn accept(
    jobs: &dyn Jobs,
    stop: &CancellationToken,
    job: Job,
    stored_due: Option<i64>,
    ran: Ran,
) -> Option<i64> {
    match ran {
        Ran::Saved { next_due_at } => Some(next_due_at),
        Ran::Completed { next_due_at } if stored_due == Some(next_due_at) => Some(next_due_at),
        // A stop queues nothing more (R139), so the pass runs again later.
        Ran::Completed { .. } if stop.is_cancelled() => None,
        Ran::Completed { next_due_at } => match jobs.save_due(job, next_due_at).await {
            Ok(()) => Some(next_due_at),
            Err(error) => {
                tracing::warn!(?job, %error, "maintenance due time was not saved");
                None
            }
        },
        Ran::NotWired | Ran::Retry { .. } | Ran::Continue => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use std::sync::{Arc, Mutex};

    use orch_core::store::StoreError;
    use tokio::time::{Instant, sleep};

    const GRACE: Duration = Duration::from_secs(5);
    const HOUR: i64 = 3_600_000;

    /// UTC milliseconds that follow tokio's paused clock, plus any jump.
    struct Utc {
        started: Instant,
        jumped: AtomicI64,
    }

    impl Utc {
        fn new() -> Self {
            Self {
                started: Instant::now(),
                jumped: AtomicI64::new(0),
            }
        }
    }

    impl Clock for Utc {
        fn now_ms(&self) -> i64 {
            i64::try_from(self.started.elapsed().as_millis()).unwrap()
                + self.jumped.load(Ordering::SeqCst)
        }
        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.now_ms())
        }
    }

    /// How a scripted job or look behaves every time it is asked.
    #[derive(Clone)]
    enum Act {
        /// Complete and ask for the next pass this long after it ended.
        Every(i64),
        /// The same, for a job that commits its due time itself.
        CommitsEvery(i64),
        /// Report this due time, whatever the clock says.
        Due(i64),
        Fail,
        Unwired,
        /// Cancel the token, then complete.
        StopAndComplete(CancellationToken),
        /// A round of this many steps, then complete and ask for the next an
        /// hour later.
        Round(Arc<AtomicI64>),
    }

    fn round(steps: i64) -> Act {
        Act::Round(Arc::new(AtomicI64::new(steps)))
    }

    #[derive(Clone)]
    struct Script {
        takes: Duration,
        act: Act,
    }

    fn does(act: Act) -> Script {
        Script {
            takes: Duration::ZERO,
            act,
        }
    }

    fn after(millis: u64, act: Act) -> Script {
        Script {
            takes: Duration::from_millis(millis),
            act,
        }
    }

    /// Longer than any test runs.
    const FOREVER: u64 = 1_000_000_000;

    struct Fake<'a> {
        clock: &'a Utc,
        jobs: BTreeMap<Job, Script>,
        checkpoint: Script,
        sample_delay: Duration,
        size_from: Option<i64>,
        sample_fails: bool,
        calls: Mutex<Vec<(i64, CheckpointTrigger)>>,
        /// Every save is refused while set.
        refuses_saves: bool,
        refuse_next_save: AtomicBool,
        save_delay: Duration,
        runs: Mutex<Vec<(i64, Job)>>,
        looks: Mutex<Vec<i64>>,
        saves: Mutex<Vec<(Job, i64)>>,
        /// What a restart would load.
        stored: Mutex<BTreeMap<Job, i64>>,
    }

    impl<'a> Fake<'a> {
        fn new(clock: &'a Utc, jobs: impl IntoIterator<Item = (Job, Script)>) -> Self {
            Self {
                clock,
                jobs: jobs.into_iter().collect(),
                checkpoint: does(Act::Unwired),
                sample_delay: Duration::ZERO,
                size_from: None,
                sample_fails: false,
                calls: Mutex::default(),
                refuses_saves: false,
                refuse_next_save: AtomicBool::new(false),
                save_delay: Duration::ZERO,
                runs: Mutex::default(),
                looks: Mutex::default(),
                saves: Mutex::default(),
                stored: Mutex::default(),
            }
        }

        fn runs(&self) -> Vec<(i64, Job)> {
            self.runs.lock().unwrap().clone()
        }

        fn ran(&self) -> Vec<Job> {
            self.runs().into_iter().map(|(_, job)| job).collect()
        }

        fn saves(&self) -> Vec<(Job, i64)> {
            self.saves.lock().unwrap().clone()
        }

        fn looks(&self) -> Vec<i64> {
            self.looks.lock().unwrap().clone()
        }

        async fn play(&self, script: &Script) -> Result<Ran, JobError> {
            sleep(script.takes).await;
            let now = self.clock.now_ms();
            match &script.act {
                Act::Every(period) => Ok(Ran::Completed {
                    next_due_at: now + period,
                }),
                Act::CommitsEvery(period) => Ok(Ran::Saved {
                    next_due_at: now + period,
                }),
                Act::Due(next_due_at) => Ok(Ran::Completed {
                    next_due_at: *next_due_at,
                }),
                Act::Fail => Err("synthetic failure".into()),
                Act::Unwired => Ok(Ran::NotWired),
                Act::Round(left) => {
                    if left.fetch_sub(1, Ordering::SeqCst) > 1 {
                        Ok(Ran::Continue)
                    } else {
                        Ok(Ran::Completed {
                            next_due_at: now + HOUR,
                        })
                    }
                }
                Act::StopAndComplete(stop) => {
                    stop.cancel();
                    Ok(Ran::Completed {
                        next_due_at: now + HOUR,
                    })
                }
            }
        }
    }

    #[async_trait]
    impl Jobs for Fake<'_> {
        async fn run(&self, job: Job) -> Result<Ran, JobError> {
            {
                let mut runs = self.runs.lock().unwrap();
                runs.push((self.clock.now_ms(), job));
                // No test needs this many: fail at once, not by hanging.
                assert!(runs.len() < 100, "runaway timer: {job:?}");
            }
            self.play(&self.jobs[&job].clone()).await
        }

        async fn look(&self) -> Result<WalSample, JobError> {
            let now = self.clock.now_ms();
            self.looks.lock().unwrap().push(now);
            if !self.sample_delay.is_zero() {
                sleep(self.sample_delay).await;
            }
            if self.sample_fails {
                return Err("synthetic observation failure".into());
            }
            if matches!(self.checkpoint.act, Act::Unwired) {
                return Ok(WalSample::NotWired);
            }
            Ok(WalSample::BacklogBytes(
                if self.size_from.is_some_and(|at| now >= at) {
                    WAL_THRESHOLD
                } else {
                    WAL_THRESHOLD - 1
                },
            ))
        }

        async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
            self.calls
                .lock()
                .unwrap()
                .push((self.clock.now_ms(), trigger));
            match self.play(&self.checkpoint).await? {
                Ran::Completed { next_due_at } => Ok(next_due_at),
                other => panic!("unexpected checkpoint result: {other:?}"),
            }
        }

        async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
            if !self.save_delay.is_zero() {
                sleep(self.save_delay).await;
            }
            if self.refuses_saves || self.refuse_next_save.swap(false, Ordering::SeqCst) {
                return Err(StoreError::CounterExhausted);
            }
            self.saves.lock().unwrap().push((job, due_at));
            self.stored.lock().unwrap().insert(job, due_at);
            Ok(())
        }
    }

    /// Drive until `millis` from now, then ask for a stop.
    async fn drive_for(
        fake: &Fake<'_>,
        due: impl IntoIterator<Item = (Job, i64)>,
        millis: u64,
    ) -> Stopped {
        let stop = CancellationToken::new();
        let driver = Driver::new(due.into_iter().collect());
        let (stopped, ()) =
            tokio::join!(driver.run(fake, fake.clock, stop.clone(), GRACE), async {
                sleep(Duration::from_millis(millis)).await;
                stop.cancel();
            });
        stopped
    }

    #[tokio::test(start_paused = true)]
    async fn a_round_continues_without_a_pause_and_saves_once_at_its_end() {
        let clock = Utc::new();
        let job = Job::ExpireContext;
        let fake = Fake::new(&clock, [(job, after(10, round(3)))]);
        let stopped = drive_for(&fake, [(job, 0)], 500).await;
        assert_eq!(fake.runs(), [(0, job), (10, job), (20, job)]);
        assert_eq!(fake.saves(), [(job, 30 + HOUR)]);
        assert_eq!(stopped.due[&job], 30 + HOUR);
    }

    #[tokio::test(start_paused = true)]
    async fn status_records_only_confirmed_passes_since_start() {
        let clock = Utc::new();
        let good = Job::ExpireContext;
        let failed = Job::ExpireMessages;
        let fake = Fake::new(
            &clock,
            [(good, after(10, round(2))), (failed, does(Act::Fail))],
        );
        let stop = CancellationToken::new();
        let completions = JobCompletions::default();
        let driver = Driver::new([(good, 0), (failed, 0)].into()).recording(completions.clone());
        tokio::join!(driver.run(&fake, &clock, stop.clone(), GRACE), async {
            assert!(completions.sample().is_empty());
            sleep(Duration::from_millis(15)).await;
            assert!(completions.sample().is_empty());
            sleep(Duration::from_millis(30)).await;
            assert_eq!(completions.sample(), [(good, 20)].into());
            stop.cancel();
        });
        assert_eq!(completions.sample(), [(good, 20)].into());
    }

    #[tokio::test(start_paused = true)]
    async fn between_two_steps_of_a_round_due_jobs_and_lease_expiry_go_first() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::ExpireContext, after(10, round(3))),
                (Job::PruneEvents, does(Act::Every(HOUR))),
                (Job::LeaseExpiry, does(Act::CommitsEvery(HOUR))),
            ],
        );
        drive_for(
            &fake,
            [
                (Job::ExpireContext, 0),
                (Job::PruneEvents, 5),
                (Job::LeaseExpiry, 15),
            ],
            500,
        )
        .await;
        assert_eq!(
            fake.runs(),
            [
                (0, Job::ExpireContext),
                (10, Job::PruneEvents),
                (10, Job::ExpireContext),
                (15, Job::LeaseExpiry),
                (20, Job::ExpireContext),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_between_two_steps_ends_the_round_and_saves_nothing() {
        let clock = Utc::new();
        let job = Job::ExpireContext;
        let fake = Fake::new(&clock, [(job, after(10, round(50)))]);
        let stopped = drive_for(&fake, [(job, 0)], 25).await;
        assert_eq!(fake.runs(), [(0, job), (10, job), (20, job)]);
        assert_eq!(fake.saves(), []);
        assert_eq!(stopped.due[&job], 0);
    }

    #[tokio::test(start_paused = true)]
    async fn each_job_runs_when_due_and_saves_its_replacement() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::EvaluateAttention, does(Act::Every(HOUR))),
                (Job::ExpireContext, does(Act::Every(HOUR))),
            ],
        );
        let stopped = drive_for(
            &fake,
            [(Job::EvaluateAttention, 2_500), (Job::ExpireContext, 7_000)],
            20_500,
        )
        .await;
        assert_eq!(
            fake.runs(),
            [(2_500, Job::EvaluateAttention), (7_000, Job::ExpireContext)]
        );
        assert_eq!(
            fake.saves(),
            [
                (Job::EvaluateAttention, 2_500 + HOUR),
                (Job::ExpireContext, 7_000 + HOUR)
            ]
        );
        assert_eq!(
            stopped.due,
            BTreeMap::from([
                (Job::EvaluateAttention, 2_500 + HOUR),
                (Job::ExpireContext, 7_000 + HOUR)
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn due_jobs_run_oldest_first_and_ties_follow_the_declared_order() {
        let clock = Utc::new();
        let jobs = [
            Job::LeaseExpiry,
            Job::PerformIntents,
            Job::ExpireMessages,
            Job::OptimizeDb,
        ];
        let fake = Fake::new(&clock, jobs.map(|job| (job, does(Act::Every(HOUR)))));
        drive_for(
            &fake,
            [
                (Job::OptimizeDb, -20),
                (Job::ExpireMessages, -10),
                (Job::PerformIntents, -10),
                (Job::LeaseExpiry, -10),
            ],
            500,
        )
        .await;
        assert_eq!(
            fake.ran(),
            [
                Job::OptimizeDb,
                Job::LeaseExpiry,
                Job::PerformIntents,
                Job::ExpireMessages
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn due_times_survive_a_restart() {
        let clock = Utc::new();
        let jobs = [
            Job::PerformIntents,
            Job::ExpireRequestKeys,
            Job::PruneEvents,
        ];
        let fake = Fake::new(&clock, jobs.map(|job| (job, does(Act::Every(HOUR)))));
        let before = [
            (Job::PerformIntents, 100),
            (Job::ExpireRequestKeys, 60_000),
            (Job::PruneEvents, 2 * HOUR),
        ];
        let stopped = drive_for(&fake, before, 10_000).await;
        assert_eq!(fake.ran(), [Job::PerformIntents]);

        // Down past the second job's due time only.
        clock.jumped.store(600_000, Ordering::SeqCst);
        let mut loaded = BTreeMap::from(before);
        loaded.extend(fake.stored.lock().unwrap().clone());
        assert_eq!(loaded, stopped.due);
        drive_for(&fake, loaded, 10_000).await;
        assert_eq!(fake.ran(), [Job::PerformIntents, Job::ExpireRequestKeys]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_default_matching_the_completion_is_saved_once() {
        let clock = Utc::new();
        let job = Job::PerformIntents;
        let fake = Fake::new(&clock, [(job, does(Act::Due(0)))]);
        let stop = CancellationToken::new();
        let driver = Driver::with_defaults(BTreeMap::new(), BTreeMap::from([(job, 0)]));
        let (stopped, ()) = tokio::join!(driver.run(&fake, &clock, stop.clone(), GRACE), async {
            sleep(Duration::from_millis(1_500)).await;
            stop.cancel();
        });
        assert_eq!(fake.ran(), [job, job]);
        assert_eq!(fake.saves(), [(job, 0)]);
        assert_eq!(stopped.due[&job], 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_pass_keeps_its_due_time_and_runs_again_a_tick_later() {
        let clock = Utc::new();
        let fake = Fake::new(&clock, [(Job::PruneEvents, does(Act::Fail))]);
        let stopped = drive_for(&fake, [(Job::PruneEvents, -10)], 2_500).await;
        assert_eq!(
            fake.runs(),
            [
                (0, Job::PruneEvents),
                (1_000, Job::PruneEvents),
                (2_000, Job::PruneEvents)
            ]
        );
        assert_eq!(fake.saves(), []);
        assert_eq!(stopped.due, BTreeMap::from([(Job::PruneEvents, -10)]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_time_that_cannot_be_saved_is_not_used() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, [(Job::ExpireContext, does(Act::Every(HOUR)))]);
        fake.refuses_saves = true;
        let stopped = drive_for(&fake, [(Job::ExpireContext, -10)], 1_500).await;
        assert_eq!(fake.ran(), [Job::ExpireContext, Job::ExpireContext]);
        assert_eq!(stopped.due, BTreeMap::from([(Job::ExpireContext, -10)]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_capped_deadline_is_saved_when_the_same_completion_retries() {
        let cases = [
            (Job::ExpireRequestKeys, 300_000),
            (Job::PerformIntents, 30_000),
        ];
        for (job, cap) in cases {
            let clock = Utc::new();
            let stored = 3 * cap;
            let fake = Fake::new(&clock, [(job, does(Act::Due(cap)))]);
            fake.stored.lock().unwrap().insert(job, stored);
            fake.refuse_next_save.store(true, Ordering::SeqCst);

            let stopped = drive_for(&fake, [(job, stored)], cap as u64 + 1_500).await;

            let runs = fake.runs();
            assert_eq!(runs.len(), 2);
            assert_eq!(runs[0], (cap, job));
            assert_eq!(runs[1].1, job);
            assert!(runs[1].0 >= cap + TICK_MS);
            assert_eq!(fake.saves(), [(job, cap)]);
            assert_eq!(fake.stored.lock().unwrap()[&job], cap);
            assert_eq!(stopped.due[&job], cap);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_pass_at_a_supplied_cap_saves_it_over_the_later_stored_time() {
        let clock = Utc::new();
        let job = Job::ExpireContext;
        // The pass asks for the time it ran at, as a full batch does.
        let fake = Fake::new(&clock, [(job, does(Act::Due(1_000)))]);
        let stop = CancellationToken::new();
        let driver = Driver::new(BTreeMap::from([(job, HOUR)]))
            .with_period(job, NonZeroU64::new(1_000).expect("a second is not zero"));
        let (stopped, ()) = tokio::join!(driver.run(&fake, &clock, stop.clone(), GRACE), async {
            sleep(Duration::from_millis(1_500)).await;
            stop.cancel();
        });
        assert_eq!(fake.runs(), [(1_000, job)]);
        assert_eq!(fake.saves(), [(job, 1_000)]);
        assert_eq!(stopped.due[&job], 1_000);
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_time_the_job_committed_itself_is_used_and_not_saved_again() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [(Job::LeaseExpiry, does(Act::CommitsEvery(10_000)))],
        );
        let stopped = drive_for(&fake, [(Job::LeaseExpiry, 0)], 15_000).await;
        assert_eq!(
            fake.runs(),
            [(0, Job::LeaseExpiry), (10_000, Job::LeaseExpiry)]
        );
        assert_eq!(fake.saves(), []);
        assert_eq!(stopped.due, BTreeMap::from([(Job::LeaseExpiry, 20_000)]));
    }

    #[tokio::test(start_paused = true)]
    async fn jobs_that_keep_failing_slowly_do_not_starve_a_job_due_behind_them() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::PerformIntents, after(2_000, Act::Fail)),
                (Job::EvaluateAttention, after(2_000, Act::Fail)),
                (Job::ExpireContext, does(Act::Every(HOUR))),
            ],
        );
        drive_for(
            &fake,
            [
                (Job::PerformIntents, -30),
                (Job::EvaluateAttention, -20),
                (Job::ExpireContext, -10),
            ],
            9_000,
        )
        .await;
        assert_eq!(
            fake.ran()[..5],
            [
                Job::PerformIntents,
                Job::EvaluateAttention,
                Job::ExpireContext,
                Job::PerformIntents,
                Job::EvaluateAttention
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_time_that_is_already_past_is_run_once_a_tick() {
        let clock = Utc::new();
        let fake = Fake::new(&clock, [(Job::SweepBlobs, does(Act::Due(-5)))]);
        drive_for(&fake, [(Job::SweepBlobs, -10)], 2_500).await;
        assert_eq!(
            fake.runs(),
            [
                (0, Job::SweepBlobs),
                (1_000, Job::SweepBlobs),
                (2_000, Job::SweepBlobs)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_job_with_nothing_behind_it_is_reported_and_never_completed() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::SweepBlobs, does(Act::Unwired)),
                (Job::OptimizeDb, does(Act::Every(HOUR))),
            ],
        );
        let stopped = drive_for(
            &fake,
            [(Job::SweepBlobs, -10), (Job::OptimizeDb, -5)],
            5_000,
        )
        .await;
        assert_eq!(fake.ran(), [Job::SweepBlobs, Job::OptimizeDb]);
        assert_eq!(fake.saves(), [(Job::OptimizeDb, HOUR)]);
        assert_eq!(stopped.due[&Job::SweepBlobs], -10);
        assert_eq!(
            stopped.unwired,
            BTreeSet::from([Job::SweepBlobs, Job::CheckpointWal])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_log_is_looked_at_every_tick_while_a_long_job_runs() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, [(Job::PruneEvents, after(FOREVER, Act::Fail))]);
        fake.checkpoint = does(Act::Due(HOUR));
        drive_for(&fake, [(Job::PruneEvents, 0)], 3_500).await;
        assert_eq!(fake.ran(), [Job::PruneEvents]);
        assert_eq!(fake.looks(), [0, 1_000, 2_000, 3_000]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_checkpoint_due_time_is_saved_only_when_a_look_moves_it() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = does(Act::Due(HOUR));
        let stopped = drive_for(&fake, [(Job::CheckpointWal, -10)], 3_500).await;
        assert_eq!(fake.ran(), []);
        assert_eq!(fake.looks().len(), 4);
        assert_eq!(fake.saves(), [(Job::CheckpointWal, HOUR)]);
        assert_eq!(stopped.due, BTreeMap::from([(Job::CheckpointWal, HOUR)]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_default_times_the_first_checkpoint_and_only_a_completion_is_saved() {
        let cases = [
            (does(Act::Fail), vec![2_000, 3_000], vec![], 1_500),
            (does(Act::Due(HOUR)), vec![2_000], vec![HOUR], HOUR),
        ];
        for (script, called, saved, due) in cases {
            let clock = Utc::new();
            let mut fake = Fake::new(&clock, []);
            fake.checkpoint = script;
            let stop = CancellationToken::new();
            let defaults = BTreeMap::from([(Job::CheckpointWal, 1_500)]);
            let driver = Driver::with_defaults(BTreeMap::new(), defaults);
            let (stopped, ()) =
                tokio::join!(driver.run(&fake, &clock, stop.clone(), GRACE), async {
                    sleep(Duration::from_millis(3_500)).await;
                    stop.cancel();
                });
            let called: Vec<_> = called
                .into_iter()
                .map(|at| (at, CheckpointTrigger::Timer))
                .collect();
            assert_eq!(*fake.calls.lock().unwrap(), called);
            let saved: Vec<_> = saved
                .into_iter()
                .map(|due| (Job::CheckpointWal, due))
                .collect();
            assert_eq!(fake.saves(), saved);
            assert_eq!(stopped.due, BTreeMap::from([(Job::CheckpointWal, due)]));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_look_is_made_again_at_the_next_tick() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.sample_fails = true;
        let stopped = drive_for(&fake, [(Job::CheckpointWal, -10)], 2_500).await;
        assert_eq!(fake.looks(), [0, 1_000, 2_000]);
        assert_eq!(stopped.due, BTreeMap::from([(Job::CheckpointWal, -10)]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_clock_rollback_does_not_hold_back_a_failed_job_that_is_still_due() {
        let clock = Utc::new();
        let fake = Fake::new(&clock, [(Job::EvaluateAttention, does(Act::Fail))]);
        let stop = CancellationToken::new();
        let driver = Driver::new(BTreeMap::from([(Job::EvaluateAttention, -2 * HOUR)]));
        tokio::join!(driver.run(&fake, &clock, stop.clone(), GRACE), async {
            sleep(Duration::from_millis(500)).await;
            clock.jumped.store(-HOUR, Ordering::SeqCst);
            sleep(Duration::from_millis(2_000)).await;
            stop.cancel();
        });
        assert_eq!(
            fake.runs(),
            [
                (0, Job::EvaluateAttention),
                (1_000 - HOUR, Job::EvaluateAttention),
                (2_000 - HOUR, Job::EvaluateAttention),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_reads_the_clock_again_each_tick() {
        let clock = Utc::new();
        let fake = Fake::new(&clock, [(Job::ExpireAttention, does(Act::Every(HOUR)))]);
        let stop = CancellationToken::new();
        let driver = Driver::new(BTreeMap::from([(Job::ExpireAttention, HOUR)]));
        tokio::join!(driver.run(&fake, &clock, stop.clone(), GRACE), async {
            sleep(Duration::from_millis(500)).await;
            // UTC moved on while the monotonic clock did not, as after a sleep.
            clock.jumped.store(2 * HOUR, Ordering::SeqCst);
            sleep(TICK).await;
            stop.cancel();
        });
        assert_eq!(fake.ran(), [Job::ExpireAttention]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_before_the_start_runs_and_looks_at_nothing() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, [(Job::OptimizeDb, does(Act::Every(HOUR)))]);
        fake.checkpoint = does(Act::Due(HOUR));
        let stop = CancellationToken::new();
        stop.cancel();
        let driver = Driver::new(BTreeMap::from([(Job::OptimizeDb, -10)]));
        let stopped = driver.run(&fake, &clock, stop, GRACE).await;
        assert_eq!((fake.ran(), fake.looks()), (vec![], vec![]));
        assert_eq!(stopped.due, BTreeMap::from([(Job::OptimizeDb, -10)]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_drops_the_pass_in_progress_and_starts_nothing_more() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::PruneEvents, after(FOREVER, Act::Every(HOUR))),
                (Job::OptimizeDb, does(Act::Every(HOUR))),
            ],
        );
        let stopped = drive_for(
            &fake,
            [(Job::PruneEvents, -10), (Job::OptimizeDb, -5)],
            3_000,
        )
        .await;
        assert_eq!(clock.now_ms(), 3_000, "the stop waited for the pass");
        assert_eq!(fake.ran(), [Job::PruneEvents]);
        assert_eq!(fake.saves(), []);
        assert_eq!(stopped.interrupted, BTreeSet::from([Job::PruneEvents]));
        assert_eq!(stopped.due[&Job::PruneEvents], -10);
    }

    #[tokio::test(start_paused = true)]
    async fn a_pass_that_completes_after_the_stop_is_not_saved_and_nothing_follows() {
        let clock = Utc::new();
        let stop = CancellationToken::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::PruneEvents, does(Act::StopAndComplete(stop.clone()))),
                (Job::OptimizeDb, does(Act::Every(HOUR))),
            ],
        );
        let driver = Driver::new(BTreeMap::from([
            (Job::PruneEvents, -10),
            (Job::OptimizeDb, -5),
        ]));
        let stopped = driver.run(&fake, &clock, stop, GRACE).await;
        assert_eq!(fake.ran(), [Job::PruneEvents]);
        assert_eq!(fake.saves(), []);
        assert_eq!(stopped.due[&Job::PruneEvents], -10);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_leaves_a_checkpoint_call_to_return_and_starts_no_other() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = after(3_000, Act::Due(HOUR));
        let stopped = drive_for(&fake, [(Job::CheckpointWal, -10)], 500).await;
        assert_eq!(clock.now_ms(), 3_000);
        assert_eq!(fake.looks(), [0]);
        assert_eq!(fake.saves(), []);
        assert_eq!(stopped.interrupted, BTreeSet::new());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_gives_up_on_a_checkpoint_call_after_the_grace() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = after(FOREVER, Act::Due(HOUR));
        let stopped = drive_for(&fake, [(Job::CheckpointWal, 0)], 500).await;
        assert_eq!(clock.now_ms(), 5_500);
        assert_eq!(stopped.interrupted, BTreeSet::from([Job::CheckpointWal]));
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_progresses_during_a_blocked_prune_without_overlapping() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::PruneEvents, after(FOREVER, Act::Fail)),
                (Job::LeaseExpiry, after(1_500, Act::CommitsEvery(500))),
                (Job::OptimizeDb, does(Act::Every(HOUR))),
            ],
        );
        let stopped = drive_for(
            &fake,
            [
                (Job::PruneEvents, 0),
                (Job::LeaseExpiry, 500),
                (Job::OptimizeDb, 700),
            ],
            6_000,
        )
        .await;
        assert_eq!(
            fake.runs(),
            [
                (0, Job::PruneEvents),
                (500, Job::LeaseExpiry),
                (3_000, Job::LeaseExpiry),
                (5_500, Job::LeaseExpiry),
            ]
        );
        assert_eq!(
            stopped.interrupted,
            BTreeSet::from([Job::PruneEvents, Job::LeaseExpiry])
        );
        assert_eq!(stopped.due[&Job::LeaseExpiry], 5_000);
        assert!(fake.saves().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_delayed_wal_look_does_not_shift_the_sample_grid() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = does(Act::Due(HOUR));
        fake.sample_delay = Duration::from_millis(300);
        drive_for(&fake, [(Job::CheckpointWal, HOUR)], 3_500).await;
        assert_eq!(fake.looks(), [0, 1_000, 2_000, 3_000]);
    }

    #[tokio::test(start_paused = true)]
    async fn wal_samples_continue_while_the_due_save_is_pending() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = does(Act::Due(HOUR));
        fake.save_delay = Duration::from_millis(3_200);
        let stopped = drive_for(&fake, [(Job::CheckpointWal, -10)], 4_500).await;
        assert_eq!(fake.looks(), [0, 1_000, 2_000, 3_000, 4_000]);
        assert_eq!(fake.saves(), [(Job::CheckpointWal, HOUR)]);
        assert_eq!(*fake.calls.lock().unwrap(), [(0, CheckpointTrigger::Timer)]);
        assert_eq!(stopped.due[&Job::CheckpointWal], HOUR);
    }

    #[tokio::test(start_paused = true)]
    async fn size_calls_progress_during_save_and_checkpoint_calls_do_not_overlap() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = after(1_500, Act::Every(HOUR));
        fake.size_from = Some(2_000);
        fake.save_delay = Duration::from_millis(3_000);
        let stopped = drive_for(&fake, [(Job::CheckpointWal, 0)], 3_750).await;
        assert_eq!(fake.looks(), [0, 1_000, 2_000, 3_000]);
        assert_eq!(
            *fake.calls.lock().unwrap(),
            [
                (0, CheckpointTrigger::Timer),
                (2_000, CheckpointTrigger::Size),
            ]
        );
        // Stop settles the earlier admitted save. It starts no save for the
        // latest successful call, whose due time was still queued locally.
        assert_eq!(fake.saves(), [(Job::CheckpointWal, 1_500 + HOUR)]);
        assert_eq!(stopped.due[&Job::CheckpointWal], 1_500 + HOUR);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_size_checkpoint_keeps_due_and_respects_retry_cooldown() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = after(300, Act::Fail);
        fake.size_from = Some(0);
        let stopped = drive_for(&fake, [(Job::CheckpointWal, 0)], 3_500).await;
        assert_eq!(fake.looks(), [0, 1_000, 2_000, 3_000]);
        assert_eq!(
            *fake.calls.lock().unwrap(),
            [
                (0, CheckpointTrigger::Size),
                (2_000, CheckpointTrigger::Size),
            ]
        );
        assert!(fake.saves().is_empty());
        assert_eq!(stopped.due[&Job::CheckpointWal], 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_wal_due_save_keeps_stored_due_without_repeating_the_timer_call() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = does(Act::Due(HOUR));
        fake.refuses_saves = true;
        let stopped = drive_for(&fake, [(Job::CheckpointWal, 0)], 2_500).await;
        assert_eq!(fake.looks(), [0, 1_000, 2_000]);
        assert_eq!(*fake.calls.lock().unwrap(), [(0, CheckpointTrigger::Timer)]);
        assert!(fake.saves().is_empty());
        assert_eq!(stopped.due[&Job::CheckpointWal], 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stop_drops_a_sample_that_could_have_triggered_a_call() {
        let clock = Utc::new();
        let mut fake = Fake::new(&clock, []);
        fake.checkpoint = does(Act::Due(HOUR));
        fake.sample_delay = Duration::from_millis(800);
        fake.size_from = Some(0);
        let stopped = drive_for(&fake, [(Job::CheckpointWal, 0)], 500).await;
        assert_eq!(fake.looks(), [0]);
        assert!(fake.calls.lock().unwrap().is_empty());
        assert!(stopped.interrupted.is_empty());
        assert_eq!(clock.now_ms(), 500);
    }

    #[tokio::test(start_paused = true)]
    async fn a_forward_utc_step_does_not_shorten_retry_cooldown() {
        let clock = Utc::new();
        let fake = Fake::new(
            &clock,
            [
                (Job::PruneEvents, does(Act::Fail)),
                (Job::OptimizeDb, does(Act::Every(HOUR))),
            ],
        );
        let stop = CancellationToken::new();
        let driver = Driver::new(BTreeMap::from([
            (Job::PruneEvents, 0),
            (Job::OptimizeDb, 500),
        ]));
        tokio::join!(driver.run(&fake, &clock, stop.clone(), GRACE), async {
            sleep(Duration::from_millis(250)).await;
            clock.jumped.store(HOUR, Ordering::SeqCst);
            sleep(Duration::from_millis(1_000)).await;
            stop.cancel();
        });
        assert_eq!(
            fake.runs(),
            [
                (0, Job::PruneEvents),
                (HOUR + 500, Job::OptimizeDb),
                (HOUR + 1_000, Job::PruneEvents),
            ]
        );
    }
}
