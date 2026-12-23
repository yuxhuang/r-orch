//! #1020: an overload refused before its callback stays retryable within the
//! original supervision grace, on the live renewal, on both completion
//! confirmations and on the proof of an R37 cancel. Each refusal is injected
//! into one chosen write, so no row depends on a wall clock reaching a lane's
//! deadline.

use super::super::super::cancel;
use super::supervision_grace::park_writer;
use super::*;
use crate::container::assembly::CommitControl;
use crate::container::held_launch::HoldGate;
use crate::container::restart_authority::renewal_witness::Cause;
use crate::orchestrator::lifecycle_v2::assembly::typed::{Core, Failure, Finish, Settled, Store};
use futures::FutureExt;
use orch_core::store::UnitOfWork;
use std::panic::AssertUnwindSafe;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;

/// How the chosen write is made to answer `overloaded`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Inject {
    /// The bounded writer queue is full.
    Queue,
    /// The admission deadline passes between BEGIN and the callback.
    AfterBegin,
    /// The callback runs and then answers with the same text.
    Callback,
}

/// What happens after a refusal before the callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    Retry,
    /// The lease is released before the retry.
    Revoke,
    /// The original grace runs out before the retry.
    Expire,
}

/// Where the reaped original is confirmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Site {
    /// The confirmation before the first completion effect.
    Gate,
    /// The confirmation that follows a stale renewal and a definitive exit.
    Fallback,
}

/// A refusal that reaches the run ahead of a row's own injection, as a loaded
/// host adds one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Earlier {
    Nothing,
    /// On the live renewal that sets up the stale-exit race.
    Setup,
    /// On the chosen write, before BEGIN, with its injection unspent.
    Chosen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Write {
    entered: bool,
    committed: bool,
}
const REFUSED: Write = Write {
    entered: false,
    committed: false,
};
const UNCOMMITTED: Write = Write {
    entered: true,
    committed: false,
};
const COMMITTED: Write = Write {
    entered: true,
    committed: true,
};

#[derive(Default)]
struct Writes {
    armed: std::sync::Mutex<Option<(Inject, bool)>>,
    /// Every write from the injected one on.
    seen: std::sync::Mutex<Vec<Write>>,
    recording: AtomicBool,
    /// The chosen write is refused once before BEGIN, ahead of its injection.
    refuse_first: AtomicBool,
    /// Set once an attempt has taken the injection, after that write answered.
    delivered: tokio::sync::watch::Sender<bool>,
    sqlite: OnceLock<(Arc<SqliteStorage>, CommitControl)>,
}

impl Writes {
    /// Choose the next write of the coordinator's storage.
    fn arm(&self, inject: Inject, then: Then) {
        *self.armed.lock().unwrap() = Some((inject, then == Then::Revoke));
    }
    fn seen(&self) -> Vec<Write> {
        self.seen.lock().unwrap().clone()
    }
}

struct Injecting {
    inner: Arc<dyn Storage>,
    writes: Arc<Writes>,
}

#[async_trait::async_trait]
impl Storage for Injecting {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let armed = self.writes.armed.lock().unwrap().take();
        if armed.is_some() {
            self.writes.recording.store(true, Ordering::SeqCst);
        }
        if !self.writes.recording.load(Ordering::SeqCst) {
            return self.inner.write(caller, lane, work).await;
        }
        let inject = armed.map(|(inject, _)| inject);
        let entered = Arc::new(AtomicBool::new(false));
        let observed = entered.clone();
        let work: WriteWork = Box::new(move |unit| {
            observed.store(true, Ordering::SeqCst);
            work(unit)?;
            if inject == Some(Inject::Callback) {
                return Err(StoreError::Backend(orch_core::Error::other("overloaded")));
            }
            Ok(())
        });
        let (sqlite, faults) = self.writes.sqlite.get().unwrap();
        let early = armed.is_some() && self.writes.refuse_first.swap(false, Ordering::SeqCst);
        let parked = if early || inject == Some(Inject::Queue) {
            Some(park_writer(sqlite.clone(), None).await)
        } else {
            None
        };
        if inject == Some(Inject::AfterBegin) && !early {
            faults.expire_next_after_begin();
        }
        let result = self.inner.write(caller, lane, work).await;
        let entered = entered.load(Ordering::SeqCst);
        // A loaded host can refuse the chosen write on its own, before the
        // injection is reached. Keep it armed for the next attempt.
        let missed = early
            || match inject {
                Some(Inject::AfterBegin) => faults.expiry_pending(),
                Some(Inject::Callback) => !entered,
                Some(Inject::Queue) | None => false,
            };
        if missed {
            *self.writes.armed.lock().unwrap() = armed;
        }
        if let Some((release, writer, queued)) = parked {
            drop(release);
            writer.await.unwrap();
            futures::future::join_all(queued).await;
        }
        // The refusal from before BEGIN leaves the expiry nominated and unspent.
        // Armed only now: the drained writes would have taken it.
        if early && inject == Some(Inject::AfterBegin) {
            faults.expire_next_after_begin();
        }
        self.writes.seen.lock().unwrap().push(Write {
            entered,
            committed: result.is_ok(),
        });
        if !missed && armed.is_some_and(|(_, revoke)| revoke) {
            release_original(sqlite).await;
        }
        // The nominated expiry counts only for an attempt that was itself
        // answered as refused before its callback.
        if armed.is_some()
            && !missed
            && (inject != Some(Inject::AfterBegin) || (!entered && result.is_err()))
        {
            self.writes.delivered.send_replace(true);
        }
        result
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// A transaction of the test's own. A loaded host can let its lane deadline
/// pass; a write refused that way ran nothing, so it is sent again.
async fn own<T: Send + 'static>(
    storage: &SqliteStorage,
    work: impl Fn(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Clone + Send + 'static,
) -> T {
    loop {
        match storage
            .transaction(caller(), Lane::Entities, work.clone())
            .await
        {
            Err(error) if error.to_string() == "overloaded" => {}
            answer => return answer.unwrap(),
        }
    }
}

async fn lease_of_original(storage: &SqliteStorage) -> Option<Lease> {
    own(storage, |unit| unit.get_lease(ORIGINAL_TASK)).await
}

async fn release_original(storage: &SqliteStorage) {
    own(storage, |unit| {
        let lease = unit
            .get_lease(ORIGINAL_TASK)?
            .ok_or(StoreError::StaleEpoch)?;
        unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
    })
    .await;
}

async fn advance_past_grace() {
    tokio::time::pause();
    tokio::time::advance(SUPERVISION_GRACE + Duration::from_secs(1)).await;
    tokio::time::resume();
}

fn grace_elapsed() -> Settled {
    Settled::Failed(Failure::Store(Store::Backend(Core::DomainOther(
        "supervised lease renewal deadline elapsed".into(),
    ))))
}

fn stale() -> Settled {
    Settled::Failed(Failure::Store(Store::StaleEpoch))
}

async fn confirmation(site: Site, inject: Inject, then: Then, earlier: Earlier) {
    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let writes = Arc::new(Writes::default());
    let wrapped = writes.clone();
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        deps.storage = Arc::new(Injecting {
            inner: deps.storage.clone(),
            writes: wrapped,
        });
        spool
    }));
    let (gate, mut held) = HoldGate::new();
    let (owner, faults) = fixture.build(Some(gate)).await;
    assert!(writes.sqlite.set((owner.storage.clone(), faults)).is_ok());
    seed_bound_children(owner.storage.as_ref()).await;
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let mut reap_faults = None;
    let scenario = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let control = child.control.await.unwrap();
        let (notify, mut events) = tokio::sync::mpsc::unbounded_channel();
        *control.seams.supervision_events.lock().unwrap() = Some(notify);
        let effects = Arc::new(AtomicUsize::new(0));
        let observed_effects = effects.clone();
        *control.seams.criteria_before_run.lock().unwrap() = Some(Box::new(move || {
            observed_effects.fetch_add(1, Ordering::SeqCst);
        }));
        let tick = (site == Site::Fallback).then(|| {
            let (reached, at_tick) = oneshot::channel();
            let (proceed, wait) = oneshot::channel();
            *control.seams.before_live_renewal.lock().unwrap() = Some((reached, wait));
            (at_tick, proceed)
        });
        let launch = held.recv().await.unwrap();
        let signals = launch.reap_faults();
        reap_faults = Some(signals.clone());
        launch.proceed();
        let (lease, proof) = child.proof.await.unwrap();
        let proof = proof.unwrap();
        marker(root, "original.ready", b"ready").await;

        let result = job.wait();
        tokio::pin!(result);
        writes
            .refuse_first
            .store(earlier == Earlier::Chosen, Ordering::SeqCst);
        if let Some((at_tick, proceed)) = tick {
            // The original exits while its renewal is inside the writer, so
            // that renewal is stale before the reap proof is published.
            at_tick.await.unwrap();
            let (mut at_writer, release_writer) = control.seams.renewal.hold_writer();
            let parked = match earlier {
                Earlier::Setup => Some(park_writer(owner.storage.clone(), None).await),
                _ => None,
            };
            proceed.send(()).unwrap();
            if let Some((release, writer, queued)) = parked {
                loop {
                    match events.recv().await.expect("supervision event") {
                        SupervisionEvent::LiveRefused(..) => break,
                        SupervisionEvent::LiveTerminal(_) => panic!("the refusal was terminal"),
                        _ => {}
                    }
                }
                drop(release);
                writer.await.unwrap();
                futures::future::join_all(queued).await;
            }
            // The first renewal to enter its callback takes the hold, a retry
            // included. A run that ends before one does fails here.
            tokio::select! {
                arrived = &mut at_writer => arrived.unwrap(),
                ended = &mut result => panic!("ended unheld: {:?}", ended.unwrap().typed()),
            }
            signals.pause_settle(SettleStage::BeforeProof);
            drop(child.trigger);
            std::fs::write(root.join("original.exit"), []).unwrap();
            while signals.settle_paused_at() != Some(SettleStage::BeforeProof) {
                tokio::task::yield_now().await;
            }
            writes.arm(inject, then);
            release_writer.send(()).unwrap();
            loop {
                match events.recv().await.expect("supervision event") {
                    SupervisionEvent::AwaitingOriginalExit(_) => break,
                    SupervisionEvent::LiveTerminal(_) => panic!("stale before the exit proof"),
                    _ => {}
                }
            }
            assert!(writes.seen().is_empty(), "confirmed without an exit proof");
            signals.resume_reap();
        } else {
            writes.arm(inject, then);
            drop(child.trigger);
            std::fs::write(root.join("original.exit"), []).unwrap();
        }

        if then == Then::Expire {
            // A refusal event does not show that the injection has fired: the
            // host can refuse the chosen write first. Nor is an event certain
            // to follow the attempt that takes it, since a retried exit
            // confirmation reports none.
            let mut delivered = writes.delivered.subscribe();
            tokio::select! {
                fired = delivered.wait_for(|fired| *fired) => drop(fired.unwrap()),
                ended = &mut result => panic!("terminal refusal: {:?}", ended.unwrap().typed()),
            }
            advance_past_grace().await;
        }
        let result = result.await.unwrap().typed();
        let seen = writes.seen();
        assert!(*writes.delivered.borrow(), "never injected: {seen:?}");
        let finished = inject != Inject::Callback && then == Then::Retry;
        // The injected refusal, plus any the host added on its own.
        let refused = seen.iter().take_while(|write| **write == REFUSED).count();
        let answered = &seen[refused..];
        if earlier == Earlier::Chosen {
            assert!(refused >= 2, "no earlier refusal: {seen:?}");
        }
        if earlier == Earlier::Setup {
            let setup = control.seams.renewal.snapshot().refusals;
            let first = setup.first().expect("a refused setup renewal");
            assert_eq!(first.cause, Cause::Overloaded);
            assert!(!first.callback_entered);
        }
        match (inject, then) {
            (Inject::Callback, _) => {
                assert_eq!(result, renewal_overload::overloaded_result());
                assert_eq!(answered, [UNCOMMITTED]);
            }
            (_, Then::Retry) => {
                assert_eq!(result, Settled::Finished(Finish::Committed));
                assert!(refused > 0, "no refusal: {seen:?}");
                assert_eq!(answered.first(), Some(&COMMITTED));
            }
            (_, Then::Revoke) => {
                assert_eq!(result, stale());
                assert!(refused > 0, "no refusal: {seen:?}");
                // The stale confirmation, then R37's proof that no cancel took
                // the lease: it commits, and the run still fails as stale.
                assert_eq!(answered, [UNCOMMITTED, COMMITTED]);
            }
            (_, Then::Expire) => {
                assert_eq!(result, grace_elapsed());
                assert!(refused > 0 && answered.is_empty(), "{seen:?}");
            }
        }
        assert!(matches!(proof.state(), Proof::Reaped(_)));
        assert_eq!(signals.signals_sent(), 0);
        assert_eq!(effects.load(Ordering::SeqCst), usize::from(finished));
        assert_eq!(
            control.seams.finish_submissions.load(Ordering::SeqCst),
            usize::from(finished)
        );
        if !finished {
            let kept = (then != Then::Revoke).then_some(lease);
            assert_eq!(lease_of_original(&owner.storage).await, kept);
        }
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, scenario).await;
    if let Some(reap_faults) = reap_faults {
        reap_faults.resume_reap();
    }
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    drop(writes);
    fixture.close(owner).await;
    outcome
        .expect("confirmation refusal scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

/// R37 cancels the run while its child lives. The renewal finds the lease gone,
/// the child is stopped at once and the worker proves the cancel with a fenced
/// write of its own, which carries its own receipt.
async fn cancel_proof(inject: Inject) {
    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let writes = Arc::new(Writes::default());
    let wrapped = writes.clone();
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        deps.storage = Arc::new(Injecting {
            inner: deps.storage.clone(),
            writes: wrapped,
        });
        spool
    }));
    let (gate, mut held) = HoldGate::new();
    let (owner, faults) = fixture.build(Some(gate)).await;
    assert!(writes.sqlite.set((owner.storage.clone(), faults)).is_ok());
    seed_bound_children(owner.storage.as_ref()).await;
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let scenario = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let control = child.control.await.unwrap();
        let barrier = |seam: &StartBarrier| {
            let (reached, at) = oneshot::channel();
            let (proceed, wait) = oneshot::channel();
            *seam.lock().unwrap() = Some((reached, wait));
            (at, proceed)
        };
        let (at_tick, renew) = barrier(&control.seams.before_live_renewal);
        let (at_proof, prove) = barrier(&control.seams.before_cancel_proof);
        let launch = held.recv().await.unwrap();
        let signals = launch.reap_faults();
        launch.proceed();
        let (_, proof) = child.proof.await.unwrap();
        let proof = proof.unwrap();
        marker(root, "original.ready", b"ready").await;
        drop(child.trigger);
        let result = job.wait();
        tokio::pin!(result);

        at_tick.await.unwrap();
        let view = owner.storage.read(caller()).await.unwrap();
        let task = view.get(EntityKind::Task, ORIGINAL_TASK).await.unwrap();
        drop(view);
        let request = cancel::Request {
            task: ORIGINAL_TASK.into(),
            revision: task.unwrap().revision,
            key: "synthetic-refusal-cancel".into(),
        };
        assert_eq!(
            owner.lifecycle.cancel_unleased(request).await.unwrap(),
            cancel::Outcome::Cancelled
        );
        renew.send(()).unwrap();
        at_proof.await.unwrap();
        writes.arm(inject, Then::Retry);
        prove.send(()).unwrap();

        let result = result.await.unwrap().typed();
        let seen = writes.seen();
        assert!(*writes.delivered.borrow(), "never injected: {seen:?}");
        let refused = seen.iter().take_while(|write| **write == REFUSED).count();
        let answered = &seen[refused..];
        let cancelled = inject == Inject::AfterBegin;
        if cancelled {
            assert_eq!(result, Settled::Cancelled);
            assert!(refused > 0, "no refusal: {seen:?}");
            assert_eq!(answered.first(), Some(&COMMITTED));
        } else {
            assert_eq!(result, stale());
            assert_eq!(answered, [UNCOMMITTED]);
        }
        // The child never left on its own: the cancel it saw stopped it.
        assert!(matches!(proof.state(), Proof::Reaped(_)));
        assert_eq!(signals.signals_sent(), 1);
        assert_eq!(
            control.seams.finish_submissions.load(Ordering::SeqCst),
            usize::from(cancelled)
        );
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, scenario).await;
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    drop(writes);
    fixture.close(owner).await;
    outcome
        .expect("cancel proof refusal scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn live_renewal(inject: Inject, then: Then) {
    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let (owner, faults) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let scenario = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let control = child.control.await.unwrap();
        let (notify, mut events) = tokio::sync::mpsc::unbounded_channel();
        *control.seams.supervision_events.lock().unwrap() = Some(notify);
        let barrier = || {
            let (reached, at_tick) = oneshot::channel();
            let (proceed, wait) = oneshot::channel();
            *control.seams.before_live_renewal.lock().unwrap() = Some((reached, wait));
            (at_tick, proceed)
        };
        let (at_tick, proceed) = barrier();
        let launch = held.recv().await.unwrap();
        let signals = launch.reap_faults();
        launch.proceed();
        let (lease, proof) = child.proof.await.unwrap();
        let proof = proof.unwrap();
        marker(root, "original.ready", b"ready").await;
        drop(child.trigger);
        let result = job.wait();
        tokio::pin!(result);

        at_tick.await.unwrap();
        let parked = match inject {
            Inject::Queue => Some(park_writer(owner.storage.clone(), None).await),
            _ => {
                faults.expire_next_after_begin();
                None
            }
        };
        proceed.send(()).unwrap();
        let cutoff = loop {
            match events.recv().await.expect("supervision event") {
                SupervisionEvent::LiveRefused(refused, cutoff) => {
                    assert_eq!(refused, lease);
                    // A loaded host can refuse a renewal on its own first.
                    if !faults.expiry_pending() {
                        break cutoff;
                    }
                }
                SupervisionEvent::LiveTerminal(_) => panic!("the refusal was terminal"),
                _ => {}
            }
        };
        let retry = (then == Then::Revoke).then(barrier);
        if let Some((release, writer, queued)) = parked {
            drop(release);
            writer.await.unwrap();
            futures::future::join_all(queued).await;
        }
        let witness = control.seams.renewal.snapshot();
        assert!(!witness.refusals.is_empty(), "{witness:?}");
        for refusal in &witness.refusals {
            assert_eq!(refusal.cause, Cause::Overloaded);
            assert!(!refusal.callback_entered);
            assert_eq!(refusal.lease, lease);
        }
        assert_eq!(proof.state(), Proof::Pending);
        assert_eq!(signals.signals_sent(), 0);
        assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);

        match then {
            Then::Retry => {
                assert_eq!(lease_of_original(&owner.storage).await, Some(lease.clone()));
                control.seams.renewal.entered().await;
                // A later writer step: the renewal's receipt has been answered.
                lease_of_original(&owner.storage).await;
                std::fs::write(root.join("original.exit"), []).unwrap();
                assert_eq!(
                    result.await.unwrap().typed(),
                    Settled::Finished(Finish::Committed)
                );
                assert_eq!(signals.signals_sent(), 0);
                assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            }
            Then::Expire => {
                advance_past_grace().await;
                assert_eq!(result.await.unwrap().typed(), grace_elapsed());
                assert_eq!(signals.signals_sent(), 1);
                assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
                // No renewal was submitted after the refused ones.
                assert_eq!(control.seams.renewal.snapshot().attempts, witness.attempts);
                assert_eq!(lease_of_original(&owner.storage).await, Some(lease));
            }
            Then::Revoke => {
                let (at_retry, proceed) = retry.unwrap();
                at_retry.await.unwrap();
                release_original(&owner.storage).await;
                proceed.send(()).unwrap();
                let exit_cutoff = loop {
                    match events.recv().await.expect("supervision event") {
                        SupervisionEvent::AwaitingOriginalExit(cutoff) => break cutoff,
                        SupervisionEvent::LiveTerminal(_) => panic!("no wait for the exit proof"),
                        _ => {}
                    }
                };
                assert_eq!(exit_cutoff, cutoff, "a refusal extended the grant");
                advance_past_grace().await;
                assert_eq!(result.await.unwrap().typed(), stale());
                assert_eq!(signals.signals_sent(), 1);
                assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            }
        }
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, scenario).await;
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    outcome
        .expect("live renewal refusal scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

macro_rules! rows {
    ($($name:ident: $run:expr;)*) => {
        $(
            #[tokio::test]
            async fn $name() {
                $run.await;
            }
        )*
    };
}

rows! {
    live_renewal_queue_refusal_is_retried_unrun: live_renewal(Inject::Queue, Then::Retry);
    live_renewal_post_begin_refusal_is_retried_unrun: live_renewal(Inject::AfterBegin, Then::Retry);
    live_renewal_post_begin_refusal_keeps_the_original_grace: live_renewal(Inject::AfterBegin, Then::Expire);
    live_renewal_post_begin_refusal_does_not_outlive_its_lease: live_renewal(Inject::AfterBegin, Then::Revoke);

    completion_queue_refusal_is_retried_once: confirmation(Site::Gate, Inject::Queue, Then::Retry, Earlier::Nothing);
    completion_post_begin_refusal_is_retried_once: confirmation(Site::Gate, Inject::AfterBegin, Then::Retry, Earlier::Nothing);
    completion_post_begin_refusal_keeps_the_original_grace: confirmation(Site::Gate, Inject::AfterBegin, Then::Expire, Earlier::Nothing);
    completion_post_begin_refusal_does_not_outlive_its_lease: confirmation(Site::Gate, Inject::AfterBegin, Then::Revoke, Earlier::Nothing);
    completion_callback_overload_is_terminal: confirmation(Site::Gate, Inject::Callback, Then::Retry, Earlier::Nothing);

    exit_confirmation_queue_refusal_is_retried_once: confirmation(Site::Fallback, Inject::Queue, Then::Retry, Earlier::Nothing);
    exit_confirmation_post_begin_refusal_is_retried_once: confirmation(Site::Fallback, Inject::AfterBegin, Then::Retry, Earlier::Nothing);
    exit_confirmation_queue_refusal_keeps_the_original_grace: confirmation(Site::Fallback, Inject::Queue, Then::Expire, Earlier::Nothing);
    exit_confirmation_post_begin_refusal_keeps_the_original_grace: confirmation(Site::Fallback, Inject::AfterBegin, Then::Expire, Earlier::Nothing);
    exit_confirmation_queue_refusal_does_not_outlive_its_lease: confirmation(Site::Fallback, Inject::Queue, Then::Revoke, Earlier::Nothing);
    exit_confirmation_post_begin_refusal_does_not_outlive_its_lease: confirmation(Site::Fallback, Inject::AfterBegin, Then::Revoke, Earlier::Nothing);
    exit_confirmation_callback_overload_is_terminal: confirmation(Site::Fallback, Inject::Callback, Then::Retry, Earlier::Nothing);

    completion_post_begin_refusal_keeps_the_original_grace_after_an_earlier_refusal: confirmation(Site::Gate, Inject::AfterBegin, Then::Expire, Earlier::Chosen);
    exit_confirmation_post_begin_refusal_keeps_the_original_grace_after_an_earlier_refusal: confirmation(Site::Fallback, Inject::AfterBegin, Then::Expire, Earlier::Chosen);
    exit_confirmation_post_begin_refusal_is_retried_after_a_refused_setup: confirmation(Site::Fallback, Inject::AfterBegin, Then::Retry, Earlier::Setup);

    cancel_proof_post_begin_refusal_is_retried: cancel_proof(Inject::AfterBegin);
    cancel_proof_callback_overload_is_terminal: cancel_proof(Inject::Callback);
}
