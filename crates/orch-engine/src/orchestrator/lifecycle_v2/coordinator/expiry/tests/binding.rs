//! The lease expiry port over the checked pass, on real SQLite. Every wait is on
//! a barrier or a committed row; `within` is only a hang guard.

use super::super::binding::Binding;
use super::*;
use crate::maintenance::{
    driver::{Driver, JobError, Stopped},
    handlers::{DueTimes, Handlers, LeaseExpiry},
    jobs::wal::WalCheckpoint,
    prune::{EventPruner, Pruned, Retention},
    timer::Job,
};
use orch_core::store::{self, wal::WalStore};
use tokio::sync::{Notify, mpsc};

#[path = "roster_boundaries.rs"]
mod roster_boundaries;

const GRACE: std::time::Duration = std::time::Duration::from_secs(5);
/// From a completion's writer time to the due it commits.
const PERIOD_MS: i64 = 10_000;

fn bind(f: &Fixture, stop: &CancellationToken) -> Arc<Binding> {
    Arc::new(Binding::new(
        f.coordinator.clone(),
        f.writer.clone(),
        stop.clone(),
    ))
}

fn start_port_pass(binding: &Arc<Binding>) -> tokio::task::JoinHandle<Result<i64, JobError>> {
    let binding = binding.clone();
    tokio::spawn(async move { binding.pass().await })
}

fn refused(answer: Result<i64, JobError>) {
    let error = answer.expect_err("the pass was answered with a due");
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Unchecked)),
        "{error}"
    );
}

/// The two ways the shared stop is raised.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// Someone cancels the driver's token.
    Token,
    /// The binding closes admission first.
    Close,
}

const STOPS: [Stop; 2] = [Stop::Token, Stop::Close];

fn raise(how: Stop, binding: &Binding, stop: &CancellationToken) {
    match how {
        Stop::Token => stop.cancel(),
        Stop::Close => binding.close(),
    }
}

/// A prune that says it has started and never returns.
#[derive(Default)]
struct HeldPrune {
    entered: Notify,
}

#[async_trait::async_trait]
impl EventPruner for HeldPrune {
    async fn prune(&self, _: Caller, _: Retention) -> store::Result<Pruned> {
        self.entered.notify_one();
        std::future::pending().await
    }
}

/// Every due time the driver asked to have saved.
#[derive(Default)]
struct Saves(StdMutex<Vec<(Job, i64)>>);

#[async_trait::async_trait]
impl DueTimes for Saves {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.0.lock().expect("saves").push((job, due_at));
        Ok(())
    }
}

/// The binding, telling the test what each pass answered.
struct Reported {
    binding: Arc<Binding>,
    answers: mpsc::UnboundedSender<Result<i64, String>>,
}

#[async_trait::async_trait]
impl LeaseExpiry for Reported {
    async fn pass(&self) -> Result<i64, JobError> {
        let answer = self.binding.pass().await;
        let told = answer.as_ref().copied().map_err(ToString::to_string);
        let _ = self.answers.send(told);
        answer
    }
}

/// Run the driver over the real handlers until `meanwhile` returns, then stop it.
async fn drive(
    f: &Fixture,
    expiry: Arc<dyn LeaseExpiry>,
    stop: &CancellationToken,
    prune: Arc<HeldPrune>,
    saves: Arc<Saves>,
    due: impl IntoIterator<Item = (Job, i64)>,
    meanwhile: impl std::future::Future<Output = ()>,
) -> Stopped {
    let wal: Arc<dyn WalStore> = f.store.clone();
    let handlers = Handlers {
        storage: f.store.clone(),
        caller: caller(),
        clock: f.clock.clone(),
        pruner: prune,
        retention: Retention::default(),
        expiry,
        wal: WalCheckpoint::new(wal, caller(), f.clock.clone(), stop.clone(), i64::MAX),
        due: saves,
    };
    let driver = Driver::new(due.into_iter().collect());
    let (stopped, ()) = tokio::join!(
        driver.run(&handlers, f.clock.as_ref(), stop.clone(), GRACE),
        async {
            meanwhile.await;
            stop.cancel();
        }
    );
    stopped
}

#[tokio::test]
async fn the_driver_expires_beside_a_held_prune_and_saves_no_expiry_due() {
    let f = Fixture::new(Identity::Matching).await;
    // The writer's clock is ahead, so the committed due can only be its own.
    f.storage_clock.ahead_ms.store(7_000, Ordering::Release);
    let stop = CancellationToken::new();
    let binding = bind(&f, &stop);
    let (answers, mut answered) = mpsc::unbounded_channel();
    let reported = Arc::new(Reported {
        binding: binding.clone(),
        answers,
    });
    let prune = Arc::new(HeldPrune::default());
    let saves = Arc::new(Saves::default());
    let first = f.at + 7_000 + PERIOD_MS;
    // Run at `first`, it completes by the writer's clock again.
    let second = first + 7_000 + PERIOD_MS;

    let stopped = drive(
        &f,
        reported,
        &stop,
        prune.clone(),
        saves.clone(),
        [(Job::PruneEvents, f.at - 1), (Job::LeaseExpiry, f.at)],
        async {
            within("the prune", prune.entered.notified()).await;
            assert_eq!(
                within("the first pass", answered.recv()).await,
                Some(Ok(first))
            );
            f.assert_ended("r1", "t1").await;
            assert_eq!(f.job().await.unwrap().due_at, Some(first));
            // The next batch, on the same schedule owner.
            f.clock.set_ms(first);
            assert_eq!(
                within("the second pass", answered.recv()).await,
                Some(Ok(second))
            );
        },
    )
    .await;

    assert_eq!(stopped.due[&Job::LeaseExpiry], second);
    assert_eq!(f.job().await.unwrap().due_at, Some(second));
    assert_eq!(stopped.interrupted, BTreeSet::from([Job::PruneEvents]));
    assert_eq!(*saves.0.lock().unwrap(), []);
    within("settlement", binding.settled()).await;
    f.close().await;
}

#[tokio::test]
async fn a_pass_that_is_not_due_answers_the_committed_due_and_writes_nothing() {
    let f = Fixture::new(Identity::Matching).await;
    let binding = bind(&f, &CancellationToken::new());
    let due = within("the first pass", binding.pass()).await.unwrap();
    assert_eq!(due, f.at + PERIOD_MS);
    let committed = f.job().await.expect("a completed pass");
    // A lease that is already past due still waits for the schedule.
    f.add_independent(["r2", "t2", "a2"]).await;
    let lease = f.view().await.read_lease("t2").await.unwrap();
    assert!(lease.is_some());

    assert_eq!(within("the early pass", binding.pass()).await.unwrap(), due);
    assert_eq!(f.job().await, Some(committed));
    assert_eq!(f.view().await.read_lease("t2").await.unwrap(), lease);
    f.close().await;
}

#[tokio::test]
async fn an_incomplete_pass_is_an_error_and_the_driver_keeps_its_due() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    f.faults.traversal_fails.store(true, Ordering::Release);
    assert!(f.coordinator.finish.recover().await.is_err());
    let stop = CancellationToken::new();
    let (answers, mut answered) = mpsc::unbounded_channel();
    let reported = Arc::new(Reported {
        binding: bind(&f, &stop),
        answers,
    });
    let saves = Arc::new(Saves::default());

    let stopped = drive(
        &f,
        reported,
        &stop,
        Arc::default(),
        saves.clone(),
        [(Job::LeaseExpiry, f.at - 5)],
        async {
            let answer = within("the pass", answered.recv()).await.unwrap();
            assert!(answer.is_err(), "{answer:?}");
        },
    )
    .await;

    assert_eq!(stopped.due[&Job::LeaseExpiry], f.at - 5);
    assert_eq!(*saves.0.lock().unwrap(), []);
    f.assert_untouched(before).await;
    f.close().await;
}

#[tokio::test]
async fn a_supervised_run_that_cannot_be_renewed_refuses_the_pass() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    // The child is recorded under the lease, but no live process answers for it.
    let control = Arc::new(Control::new());
    let _supervising = control.supervise(Supervision {
        run: "r1".into(),
        lease: f.binding.lease.clone(),
        session: None,
    });
    f.coordinator
        .cancels
        .lock()
        .unwrap()
        .insert("t1".into(), control);
    let stop = CancellationToken::new();
    let binding = bind(&f, &stop);

    let error = within("the pass", binding.pass()).await.unwrap_err();
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Renewal(_))),
        "{error}"
    );
    f.assert_untouched(before.clone()).await;

    // Once stopped, the pass is refused before it asks for a renewal.
    stop.cancel();
    refused(within("the stopped pass", binding.pass()).await);
    f.assert_untouched(before).await;
    f.coordinator.cancels.lock().unwrap().remove("t1");
    f.close().await;
}

#[tokio::test]
async fn a_stop_before_the_row_is_handed_over_queues_no_row() {
    for how in STOPS {
        let f = Fixture::new(Identity::Matching).await;
        let before = f.run().await;
        let stop = CancellationToken::new();
        let binding = bind(&f, &stop);
        // Past every check the member makes before it submits its row.
        let (stopping, token) = (binding.clone(), stop.clone());
        f.processes
            .at_next_observation(move || raise(how, &stopping, &token));

        refused(within("the pass", binding.pass()).await);
        f.assert_untouched(before).await;
        f.close().await;
    }
}

#[tokio::test]
async fn a_stop_before_the_member_read_hands_over_nothing_more() {
    for how in STOPS {
        let f = Fixture::new(Identity::Matching).await;
        let before = f.run().await;
        let stop = CancellationToken::new();
        let binding = bind(&f, &stop);
        let (reached, release) = arm(&f.faults.lookup, "r1");
        let observed = Arc::new(AtomicBool::new(false));
        let seen = observed.clone();
        // The process is observed only after the member's read has returned.
        f.processes
            .at_next_observation(move || seen.store(true, Ordering::Release));
        let pass = start_port_pass(&binding);
        within("the custody lookup", reached).await.unwrap();

        raise(how, &binding, &stop);
        release.send(()).unwrap();
        refused(within("the pass", pass).await.unwrap());
        assert!(!observed.load(Ordering::Acquire), "{how:?}");
        f.assert_untouched(before).await;
        f.close().await;
    }
}

#[tokio::test]
async fn a_stop_after_the_last_row_hands_over_no_completion() {
    for how in STOPS {
        let f = Fixture::new(Identity::Matching).await;
        let stop = CancellationToken::new();
        let binding = bind(&f, &stop);
        let (reached, release) = f.storage_clock.arm_at_row(&f.processes);
        let pass = start_port_pass(&binding);
        within("the member row", reached).await.unwrap();
        let mut gate = std::pin::pin!(f.coordinator.serial.clone().lock_owned());
        assert!(futures::poll!(&mut gate).is_pending());
        release.send(()).unwrap();
        let gate = within("the coordinator lock", gate).await;

        raise(how, &binding, &stop);
        drop(gate);
        refused(within("the pass", pass).await.unwrap());
        f.assert_ended("r1", "t1").await;
        let job = f.job().await.expect("the committed row");
        assert!(matches!(job.step, ExpiryStepKind::Row { .. }), "{job:?}");
        assert_eq!(job.due_at, None, "{how:?}");
        f.close().await;
    }
}

#[tokio::test]
async fn a_closed_driver_leaves_the_handed_over_row_to_settle_and_starts_no_next_member() {
    assert_an_admitted_row_settles_without_a_successor(Stop::Close).await;
}

#[tokio::test]
async fn a_cancelled_driver_leaves_the_handed_over_row_to_settle_and_starts_no_next_member() {
    assert_an_admitted_row_settles_without_a_successor(Stop::Token).await;
}

async fn assert_an_admitted_row_settles_without_a_successor(how: Stop) {
    let f = Fixture::new(Identity::Matching).await;
    f.add_independent(["r2", "t2", "a2"]).await;
    let second = f
        .view()
        .await
        .get(EntityKind::Run, "r2")
        .await
        .expect("read the second Run before stop");
    let stop = CancellationToken::new();
    let binding = bind(&f, &stop);
    let (reached, release) = f.storage_clock.arm_at_row(&f.processes);

    let stopped = drive(
        &f,
        binding.clone(),
        &stop,
        Arc::default(),
        Arc::default(),
        [(Job::LeaseExpiry, f.at)],
        async {
            within("the first row", reached)
                .await
                .expect("the writer entered the first row");
            raise(how, &binding, &stop);
        },
    )
    .await;

    // The driver dropped its waiter while the writer still held the row.
    assert_eq!(stopped.interrupted, BTreeSet::from([Job::LeaseExpiry]));
    assert_eq!(stopped.due[&Job::LeaseExpiry], f.at);
    let mut settled = std::pin::pin!(binding.settled());
    assert!(futures::poll!(&mut settled).is_pending());
    release.send(()).expect("release the admitted row");
    within("settlement", settled).await;

    f.assert_ended("r1", "t1").await;
    let view = f.view().await;
    assert_eq!(
        view.get(EntityKind::Run, "r2")
            .await
            .expect("read the second Run after stop"),
        second
    );
    assert!(
        view.read_lease("t2")
            .await
            .expect("read the second lease after stop")
            .is_some()
    );
    let job = view
        .read_expiry_job()
        .await
        .expect("read the interrupted expiry job")
        .expect("the admitted row committed");
    assert!(
        matches!(&job.step, ExpiryStepKind::Row { run, .. } if run == "r1"),
        "{job:?}"
    );
    assert_eq!(job.due_at, None);
    drop(view);
    f.close().await;
}

#[tokio::test]
async fn a_dropped_waiter_keeps_the_pass_and_a_later_one_saves_nothing_more() {
    let f = Fixture::new(Identity::Matching).await;
    let binding = bind(&f, &CancellationToken::new());
    let (reached, release) = f.storage_clock.arm_at_row(&f.processes);
    let waiter = start_port_pass(&binding);
    within("the member row", reached).await.unwrap();
    waiter.abort();
    assert!(
        within("the waiter", waiter)
            .await
            .unwrap_err()
            .is_cancelled()
    );

    // No second pass is admitted beside the one that lost its waiter.
    refused(within("the second pass", binding.pass()).await);
    let mut settled = std::pin::pin!(binding.settled());
    assert!(futures::poll!(&mut settled).is_pending());
    release.send(()).unwrap();
    within("settlement", settled).await;

    let job = f.job().await.expect("the settled pass");
    assert_eq!(job.step, ExpiryStepKind::Complete);
    assert_eq!(
        within("the next pass", binding.pass()).await.unwrap(),
        f.at + PERIOD_MS
    );
    assert_eq!(f.job().await, Some(job));
    f.close().await;
}

#[tokio::test]
async fn close_closes_claim_admission_and_raises_the_shared_stop() {
    let f = Fixture::new(Identity::Matching).await;
    let stop = CancellationToken::new();
    let binding = bind(&f, &stop);
    assert!(f.coordinator.admit_claim().await.is_ok());

    binding.close();
    assert!(stop.is_cancelled());
    assert!(matches!(
        f.coordinator.admit_claim().await,
        Err(crate::orchestrator::lifecycle_v2::coordinator::Error::Stopped)
    ));
    refused(within("the pass", binding.pass()).await);
    assert!(f.job().await.is_none());
    f.close().await;
}

#[tokio::test]
async fn close_cannot_return_during_a_hand_off_and_admits_none_after_it() {
    let fence = Arc::new(Fence::new(CancellationToken::new()));
    let mut closing = None;
    let waited = fence
        .admit(std::future::poll_fn(|_| {
            let other = fence.clone();
            let close = std::thread::spawn(move || other.close());
            // A window for a `close` that does not wait. A waiting one cannot
            // finish however long this is.
            std::thread::sleep(std::time::Duration::from_millis(100));
            let waited = !close.is_finished();
            closing = Some(close);
            std::task::Poll::Ready(waited)
        }))
        .await;
    assert_eq!(waited, Some(true));
    closing.expect("a started close").join().expect("close");

    let after = fence
        .admit(std::future::poll_fn(|_| -> std::task::Poll<()> {
            panic!("a closed fence polled a submission")
        }))
        .await;
    assert_eq!(after, None);
}

/// On the current-thread runtime the adapter's spawned operation cannot
/// enqueue until this test yields. One poll transfers ownership to it.
#[tokio::test]
async fn an_expiry_handoff_can_enqueue_after_close_and_settle_without_its_waiter() {
    let f = Fixture::new(Identity::Matching).await;
    let stop = CancellationToken::new();
    let binding = bind(&f, &stop);
    let fence = Fence::new(stop.clone());
    {
        let mut writer = f.writer.lock().await;
        let mut unit = std::pin::pin!(fence.admit(f.authority.expire_complete(&mut writer)));
        assert!(futures::poll!(&mut unit).is_pending());
        fence.close();
        // The port waiter goes away before the adapter operation is polled.
    }
    assert!(stop.is_cancelled());
    refused(within("a new pass after close", binding.pass()).await);
    let committed = within("the handed-over unit", async {
        loop {
            if let Some(committed) = f.job().await {
                break committed;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(committed.step, ExpiryStepKind::Complete);
    assert_eq!(committed.due_at, Some(f.at + PERIOD_MS));
    f.close().await;
}

#[cfg(target_os = "linux")]
#[path = "driver_linux.rs"]
mod driver_linux;

#[path = "reopen.rs"]
mod reopen;
