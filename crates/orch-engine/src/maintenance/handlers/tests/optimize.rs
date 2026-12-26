use super::*;
use crate::attention::persist::Evaluator;
use crate::maintenance::optimize::{Optimizer, PERIOD_MS};

const JOB: Job = Job::OptimizeDb;

/// Records each pass, and fails or holds it as scripted.
pub(super) struct Statistics {
    clock: Arc<Utc>,
    calls: Mutex<Vec<i64>>,
    failures: AtomicUsize,
    holds: AtomicBool,
}

impl Statistics {
    pub(super) fn new(f: &Fixture) -> Self {
        Self {
            clock: f.clock.clone(),
            calls: Mutex::default(),
            failures: AtomicUsize::new(0),
            holds: AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl Optimizer for Statistics {
    async fn optimize_database(&self, caller: Caller) -> store::Result<()> {
        assert_eq!(caller, owner());
        lock(&self.calls).push(self.clock.now_ms());
        if self.holds.load(Ordering::SeqCst) {
            pending::<()>().await;
        }
        if take(&self.failures) {
            return Err(StoreError::CounterExhausted);
        }
        Ok(())
    }
}

/// Drive the handlers with the optimize step for `span`, from `due`.
async fn run(
    f: &Fixture,
    statistics: &Statistics,
    due: impl IntoIterator<Item = (Job, i64)>,
    span: Duration,
) -> Stopped {
    let stop = CancellationToken::new();
    let handlers = f.handlers(&stop);
    let jobs = WithOptimize {
        jobs: &handlers,
        optimizer: statistics,
        clock: f.clock.as_ref(),
        caller: owner(),
    };
    let driver = Driver::new(due.into_iter().collect());
    let (stopped, ()) = tokio::join!(
        driver.run(&jobs, f.clock.as_ref(), stop.clone(), GRACE),
        async {
            sleep(span).await;
            stop.cancel();
        }
    );
    stopped
}

#[tokio::test(start_paused = true)]
async fn optimize_runs_at_its_due_time_and_is_due_a_day_after_it_completed() {
    let f = Fixture::new();
    let statistics = Statistics::new(&f);
    let stopped = run(&f, &statistics, [(JOB, at(2))], SEC).await;
    assert!(lock(&statistics.calls).is_empty());
    assert_eq!(stopped.due[&JOB], at(2));

    let stopped = run(&f, &statistics, [(JOB, at(2))], 2 * SEC).await;
    assert_eq!(*lock(&statistics.calls), [at(2)]);
    assert_eq!(f.due.of(JOB), [(at(2), at(2) + DAY)]);
    assert_eq!(stopped.due[&JOB], at(2) + DAY);
    assert_eq!(stopped.unwired, BTreeSet::new());
}

/// The period that dates a completion also bounds what a start accepts.
#[tokio::test(start_paused = true)]
async fn a_start_pulls_a_later_optimize_deadline_in_to_one_period() {
    let f = Fixture::new();
    let statistics = Statistics::new(&f);
    let stopped = run(&f, &statistics, [(JOB, at(0) + 3 * DAY)], SEC / 2).await;
    let period = i64::try_from(PERIOD_MS.get()).unwrap();
    assert_eq!(stopped.due[&JOB], at(0) + period);
    assert!(lock(&statistics.calls).is_empty());
    assert_eq!(*lock(&f.due.asked), []);
}

#[tokio::test(start_paused = true)]
async fn a_failed_optimize_pass_saves_nothing_and_is_tried_again() {
    let f = Fixture::new();
    let statistics = Statistics::new(&f);
    statistics.failures.store(1, Ordering::SeqCst);
    let stopped = run(
        &f,
        &statistics,
        [(JOB, at(0))],
        Duration::from_millis(1_500),
    )
    .await;
    assert_eq!(*lock(&statistics.calls), [at(0), at(1)]);
    assert_eq!(f.due.of(JOB), [(at(1), at(1) + DAY)]);
    assert_eq!(stopped.due[&JOB], at(1) + DAY);
}

#[tokio::test(start_paused = true)]
async fn a_stop_drops_an_optimize_pass_in_progress_and_saves_nothing() {
    let f = Fixture::new();
    let statistics = Statistics::new(&f);
    statistics.holds.store(true, Ordering::SeqCst);
    let stopped = run(&f, &statistics, [(JOB, at(0))], 3 * SEC).await;
    assert_eq!(*lock(&statistics.calls), [at(0)]);
    assert_eq!(stopped.interrupted, BTreeSet::from([JOB]));
    assert_eq!(stopped.due[&JOB], at(0));
    assert_eq!(*lock(&f.due.asked), []);
}

/// The step is added around the attention expiry: each job runs its own step,
/// and the log's look, checkpoint and save still reach the handlers.
#[tokio::test(start_paused = true)]
async fn optimize_composes_with_attention_expiry_and_leaves_the_log_to_the_handlers() {
    let f = Fixture::new();
    let statistics = Statistics::new(&f);
    let stop = CancellationToken::new();
    let evaluator = Evaluator::new(f.store.clone(), owner().principal);
    let handlers = f.handlers(&stop);
    let attention = handlers.with_attention_expiry(&evaluator, Duration::from_secs(90 * 86_400));
    let jobs = WithOptimize {
        jobs: &attention,
        optimizer: &statistics,
        clock: f.clock.as_ref(),
        caller: owner(),
    };
    let driver = Driver::new(BTreeMap::from([
        (Job::ExpireAttention, at(1)),
        (JOB, at(2)),
        (Job::CheckpointWal, at(3)),
    ]));
    let (stopped, ()) = tokio::join!(
        driver.run(&jobs, f.clock.as_ref(), stop.clone(), GRACE),
        async {
            sleep(Duration::from_millis(3_500)).await;
            stop.cancel();
        }
    );
    assert_eq!(*lock(&statistics.calls), [at(2)]);
    // One delete, by the attention job.
    assert_eq!(f.store.writes.load(Ordering::SeqCst), 1);
    assert_eq!(*lock(&f.log.calls), [at(3)]);
    assert_eq!(
        *lock(&f.due.asked),
        [
            (at(1), Job::ExpireAttention, at(1) + DAY),
            (at(2), JOB, at(2) + DAY),
            (at(3), Job::CheckpointWal, at(3) + 5 * MINUTE),
        ]
    );
    assert_eq!(stopped.unwired, BTreeSet::new());
}
