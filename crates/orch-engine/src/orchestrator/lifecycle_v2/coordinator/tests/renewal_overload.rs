//! The one named outcome of the X5 pre-fault readiness check:
//! `LiveRenewalOverloadReaped`.
//!
//! The check requires both children to be pending. A live renewal the writer
//! refuses as overloaded makes the coordinator fail closed and reap the
//! original, so the original is already reaped by signal 9 when the check
//! runs. That is a refusal of the host's writer, not a defect of the scenario,
//! but only when every link of the chain is proven. This module decides that
//! from plain data and never from text, counts or a signal alone.

use super::*;
use crate::container::restart_authority::renewal_witness::{Cause, Reap, Refusal, Snapshot};
use orch_core::{
    process::{ExitOutcome, ProcessIdentity},
    store::leases::restart::ExecutionIdentity,
};

const SIGKILL: i32 = 9;

/// Everything the classifier reads, taken once at the readiness check.
#[derive(Clone)]
pub(super) struct Readiness {
    pub(super) original: Proof,
    pub(super) competitor: Proof,
    pub(super) original_child: ProcessIdentity,
    pub(super) original_lease: Lease,
    pub(super) witness: Snapshot,
    pub(super) original_cancelled: bool,
    pub(super) competitor_cancelled: bool,
    pub(super) original_exit_marker: bool,
    pub(super) competitor_exit_marker: bool,
    pub(super) original_finish_submissions: usize,
    pub(super) competitor_finish_submissions: usize,
    pub(super) competitor_worker_returned: bool,
    pub(super) signals_sent: usize,
    pub(super) fault_activity: bool,
}

/// The first link that fails. Every one leaves the readiness assertion red.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Disqualified {
    OriginalNotKilled,
    CompetitorNotPending,
    CompetitorTouched,
    OtherStopCause,
    CompetingTermination,
    FaultReleased,
    RefusalMissing,
    RefusalAmbiguous,
    RefusalNotOverload,
    CallbackEntered,
    WrongLease,
    WrongIdentity,
    ReapMissing,
    ReapAmbiguous,
    ReapNotPending,
    ReapNotFromOverload,
    ReapNotAfterRefusal,
}

impl Readiness {
    pub(super) fn classify(&self) -> std::result::Result<(), Disqualified> {
        use Disqualified::*;
        let killed = Proof::Reaped(ExitOutcome {
            code: None,
            signal: Some(SIGKILL),
        });
        if self.original != killed {
            return Err(OriginalNotKilled);
        }
        if self.competitor != Proof::Pending {
            return Err(CompetitorNotPending);
        }
        if self.competitor_cancelled
            || self.competitor_exit_marker
            || self.competitor_worker_returned
            || self.competitor_finish_submissions != 0
        {
            return Err(CompetitorTouched);
        }
        if self.original_cancelled
            || self.original_exit_marker
            || self.original_finish_submissions != 0
        {
            return Err(OtherStopCause);
        }
        // The original's own SIGKILL is the only signal any manager sent.
        if self.signals_sent != 1 {
            return Err(CompetingTermination);
        }
        if self.fault_activity {
            return Err(FaultReleased);
        }
        let refusal = match self.witness.refusals.as_slice() {
            [] => return Err(RefusalMissing),
            [refusal] => refusal,
            _ => return Err(RefusalAmbiguous),
        };
        if refusal.cause != Cause::Overloaded {
            return Err(RefusalNotOverload);
        }
        // The writer never ran the renewal callback: nothing was begun, so the
        // typed refusal is a NotStarted receipt and nothing could have committed.
        if refusal.callback_entered {
            return Err(CallbackEntered);
        }
        if refusal.lease != self.original_lease {
            return Err(WrongLease);
        }
        if !names(&refusal.evidence, &self.original_child) {
            return Err(WrongIdentity);
        }
        let reap = match self.witness.reaps.as_slice() {
            [] => return Err(ReapMissing),
            [reap] => reap,
            _ => return Err(ReapAmbiguous),
        };
        if reap.child != self.original_child {
            return Err(WrongIdentity);
        }
        if reap.state != Proof::Pending {
            return Err(ReapNotPending);
        }
        if reap.renewal != Some(Cause::Overloaded) {
            return Err(ReapNotFromOverload);
        }
        if reap.cancelled || reap.deadline || reap.adapter_error || reap.unconfirmed_exit {
            return Err(OtherStopCause);
        }
        if reap.at <= refusal.at {
            return Err(ReapNotAfterRefusal);
        }
        Ok(())
    }
}

/// Whether the renewal's evidence names exactly this original: the same boot,
/// PID and start ticks the child's own identity carries.
fn names(evidence: &ExecutionIdentity, child: &ProcessIdentity) -> bool {
    matches!(evidence, ExecutionIdentity::Local { boot_id, pid, start_ticks }
        if *pid == child.pid
            && child.start.as_str() == format!("linux:{boot_id}:{start_ticks}"))
}

/// The only typed result the original's worker may return for this outcome.
pub(super) fn overloaded_result() -> super::super::super::assembly::typed::Settled {
    use super::super::super::assembly::typed::{Core, Failure, Settled, Store};
    Settled::Failed(Failure::Store(Store::Backend(Core::DomainOther(
        "overloaded".into(),
    ))))
}

#[derive(Debug, Clone, Copy)]
pub(super) enum CompetitorTeardown {
    Completed,
    CancelledSpool,
}

/// Add to the exact competitor's one-shot worker witness only on the named path.
/// If the worker has already taken its witness, its result cannot qualify.
pub(super) fn observe_competitor_teardown(
    control: &Control,
    proof: OriginalProof,
) -> Option<oneshot::Receiver<Option<CompetitorTeardown>>> {
    let mut slot = control.seams.worker_outcome.lock().unwrap();
    let previous = slot.take()?;
    let renewal = control.seams.renewal.clone();
    let (send, receive) = oneshot::channel();
    *slot = Some(Box::new(move |result| {
        previous(result);
        let teardown = classify_competitor_teardown(
            result,
            proof.identity(),
            proof.state(),
            &renewal.snapshot(),
        );
        let _ = send.send(teardown);
    }));
    Some(receive)
}

fn classify_competitor_teardown(
    result: &Result<Outcome>,
    child: &ProcessIdentity,
    proof: Proof,
    witness: &Snapshot,
) -> Option<CompetitorTeardown> {
    match result {
        Ok(_) => Some(CompetitorTeardown::Completed),
        Err(Error::Finish {
            failure: FinishFailure::Spool(_),
            primary: None,
        }) if witness.refusals.is_empty()
            && matches!(witness.reaps.as_slice(), [reap]
                if &reap.child == child
                    && reap.state == Proof::Pending
                    && reap.cancelled
                    && reap.renewal.is_none()
                    && !reap.deadline
                    && !reap.adapter_error
                    && !reap.unconfirmed_exit)
            // Teardown also opens the exit gate. A normal exit through
            // that gate cannot stand in for termination by cancellation.
            && proof == Proof::Reaped(ExitOutcome { code: None, signal: Some(SIGKILL) }) =>
        {
            Some(CompetitorTeardown::CancelledSpool)
        }
        Err(_) => None,
    }
}

/// The retained inventory must agree with both workers' own results.
pub(super) fn only_the_named_outcome_and_its_teardown(
    errors: &[super::super::super::assembly::typed::Settled],
    competitor: Option<CompetitorTeardown>,
) -> bool {
    let overloaded = overloaded_result();
    let spool = spool_failure();
    match (errors, competitor) {
        ([error], Some(CompetitorTeardown::Completed)) => *error == overloaded,
        ([first, second], Some(CompetitorTeardown::CancelledSpool)) => {
            (*first == overloaded && *second == spool) || (*first == spool && *second == overloaded)
        }
        _ => false,
    }
}

/// One greppable line per test that took the branch. A passing test prints
/// nothing under the default nextest profile, so a run that must see these
/// lines passes `--success-output final` or `immediate`.
pub(super) fn announce(readiness: &Readiness) {
    eprintln!(
        "E323-NAMED-OUTCOME LiveRenewalOverloadReaped test={:?} original={:?} lease_run={} competitor={:?}; the normal-path assertions after the readiness check did not run, so this test gives no custody coverage",
        std::thread::current().name(),
        readiness.original_child,
        readiness.original_lease.run,
        readiness.competitor,
    );
}

fn child() -> ProcessIdentity {
    let start = orch_core::process::ProcessStart::from_recorded("linux:boot-a:4242")
        .expect("synthetic start token");
    ProcessIdentity { pid: 1234, start }
}

fn lease() -> Lease {
    Lease {
        task: ORIGINAL_TASK.into(),
        agent: "agent".into(),
        run: "run_original".into(),
        lineage: "lineage".into(),
        epoch: 3,
        expires_at: 1_000,
    }
}

fn evidence() -> ExecutionIdentity {
    ExecutionIdentity::Local {
        boot_id: "boot-a".into(),
        pid: 1234,
        start_ticks: 4242,
    }
}

fn refusal() -> Refusal {
    Refusal {
        at: 1,
        lease: lease(),
        evidence: evidence(),
        cause: Cause::Overloaded,
        callback_entered: false,
    }
}

fn reap() -> Reap {
    Reap {
        at: 2,
        child: child(),
        state: Proof::Pending,
        renewal: Some(Cause::Overloaded),
        cancelled: false,
        deadline: false,
        adapter_error: false,
        unconfirmed_exit: false,
    }
}

fn qualifying() -> Readiness {
    Readiness {
        original: Proof::Reaped(ExitOutcome {
            code: None,
            signal: Some(SIGKILL),
        }),
        competitor: Proof::Pending,
        original_child: child(),
        original_lease: lease(),
        witness: Snapshot {
            attempts: 3,
            entered: 2,
            refusals: vec![refusal()],
            reaps: vec![reap()],
        },
        original_cancelled: false,
        competitor_cancelled: false,
        original_exit_marker: false,
        competitor_exit_marker: false,
        original_finish_submissions: 0,
        competitor_finish_submissions: 0,
        competitor_worker_returned: false,
        signals_sent: 1,
        fault_activity: false,
    }
}

#[test]
fn the_complete_chain_is_the_named_outcome() {
    assert_eq!(qualifying().classify(), Ok(()));
}

macro_rules! disqualified {
    ($name:ident, $expected:ident, |$r:ident| $mutate:expr) => {
        #[test]
        fn $name() {
            let mut $r = qualifying();
            $mutate;
            assert_eq!($r.classify(), Err(Disqualified::$expected));
        }
    };
}

disqualified!(
    a_pending_original_is_the_normal_path,
    OriginalNotKilled,
    |r| { r.original = Proof::Pending }
);
disqualified!(
    a_normal_exit_of_the_original_is_not_a_kill,
    OriginalNotKilled,
    |r| {
        r.original = Proof::Reaped(ExitOutcome {
            code: Some(0),
            signal: None,
        })
    }
);
disqualified!(
    a_sigterm_of_the_original_is_not_the_reap_kill,
    OriginalNotKilled,
    |r| {
        r.original = Proof::Reaped(ExitOutcome {
            code: None,
            signal: Some(15),
        })
    }
);
disqualified!(
    a_lost_original_proof_is_not_a_completed_wait,
    OriginalNotKilled,
    |r| { r.original = Proof::Lost }
);
disqualified!(
    a_reaped_competitor_is_not_independent,
    CompetitorNotPending,
    |r| {
        r.competitor = Proof::Reaped(ExitOutcome {
            code: None,
            signal: Some(SIGKILL),
        })
    }
);
disqualified!(
    a_lost_competitor_is_not_pending,
    CompetitorNotPending,
    |r| { r.competitor = Proof::Lost }
);
disqualified!(a_cancelled_competitor_was_touched, CompetitorTouched, |r| {
    r.competitor_cancelled = true
});
disqualified!(
    a_competitor_exit_marker_was_touched,
    CompetitorTouched,
    |r| { r.competitor_exit_marker = true }
);
disqualified!(
    a_returned_competitor_worker_was_touched,
    CompetitorTouched,
    |r| { r.competitor_worker_returned = true }
);
disqualified!(
    a_competitor_finish_submission_was_touched,
    CompetitorTouched,
    |r| { r.competitor_finish_submissions = 1 }
);
disqualified!(
    a_cancelled_original_has_another_stop_cause,
    OtherStopCause,
    |r| { r.original_cancelled = true }
);
disqualified!(
    an_original_exit_marker_has_another_stop_cause,
    OtherStopCause,
    |r| { r.original_exit_marker = true }
);
disqualified!(
    an_original_finish_submission_has_another_stop_cause,
    OtherStopCause,
    |r| { r.original_finish_submissions = 1 }
);
disqualified!(
    no_manager_signal_leaves_the_kill_unattributed,
    CompetingTermination,
    |r| { r.signals_sent = 0 }
);
disqualified!(
    a_second_manager_signal_is_a_competing_termination,
    CompetingTermination,
    |r| { r.signals_sent = 2 }
);
disqualified!(
    an_armed_or_consumed_reap_fault_is_not_a_clean_readiness,
    FaultReleased,
    |r| { r.fault_activity = true }
);
disqualified!(
    a_missing_refusal_leaves_the_kill_unexplained,
    RefusalMissing,
    |r| { r.witness.refusals.clear() }
);
disqualified!(two_refusals_are_ambiguous, RefusalAmbiguous, |r| {
    r.witness.refusals.push(refusal())
});
disqualified!(
    a_stopped_renewal_is_not_an_overload,
    RefusalNotOverload,
    |r| { r.witness.refusals[0].cause = Cause::Stopped }
);
disqualified!(
    another_storage_error_is_not_an_overload,
    RefusalNotOverload,
    |r| { r.witness.refusals[0].cause = Cause::OtherStore }
);
disqualified!(
    an_entered_writer_callback_is_not_a_not_started_receipt,
    CallbackEntered,
    |r| { r.witness.refusals[0].callback_entered = true }
);
disqualified!(
    a_refusal_of_another_epoch_names_the_wrong_lease,
    WrongLease,
    |r| { r.witness.refusals[0].lease.epoch += 1 }
);
disqualified!(
    a_refusal_of_another_run_names_the_wrong_lease,
    WrongLease,
    |r| { r.witness.refusals[0].lease.run = "run_other".into() }
);
disqualified!(
    a_refusal_of_another_pid_names_the_wrong_identity,
    WrongIdentity,
    |r| {
        r.witness.refusals[0].evidence = ExecutionIdentity::Local {
            boot_id: "boot-a".into(),
            pid: 99,
            start_ticks: 4242,
        }
    }
);
disqualified!(
    a_refusal_of_another_start_names_the_wrong_identity,
    WrongIdentity,
    |r| {
        r.witness.refusals[0].evidence = ExecutionIdentity::Local {
            boot_id: "boot-a".into(),
            pid: 1234,
            start_ticks: 1,
        }
    }
);
disqualified!(
    a_refusal_of_another_boot_names_the_wrong_identity,
    WrongIdentity,
    |r| {
        r.witness.refusals[0].evidence = ExecutionIdentity::Local {
            boot_id: "boot-b".into(),
            pid: 1234,
            start_ticks: 4242,
        }
    }
);
disqualified!(
    a_refusal_of_a_peer_evidence_names_the_wrong_identity,
    WrongIdentity,
    |r| {
        r.witness.refusals[0].evidence = ExecutionIdentity::Peer {
            alias: "peer".into(),
            execution_key: "key".into(),
            session: "session".into(),
        }
    }
);
disqualified!(
    a_reap_that_was_not_recorded_is_late_or_missing,
    ReapMissing,
    |r| { r.witness.reaps.clear() }
);
disqualified!(two_reaps_are_ambiguous, ReapAmbiguous, |r| {
    r.witness.reaps.push(reap())
});
disqualified!(
    a_reap_of_another_child_names_the_wrong_identity,
    WrongIdentity,
    |r| { r.witness.reaps[0].child.pid = 99 }
);
disqualified!(
    a_reap_that_began_after_the_exit_was_not_pending,
    ReapNotPending,
    |r| {
        r.witness.reaps[0].state = Proof::Reaped(ExitOutcome {
            code: Some(0),
            signal: None,
        })
    }
);
disqualified!(
    a_reap_that_began_with_a_lost_proof_was_not_pending,
    ReapNotPending,
    |r| { r.witness.reaps[0].state = Proof::Lost }
);
disqualified!(
    a_reap_without_a_renewal_failure_has_another_cause,
    ReapNotFromOverload,
    |r| { r.witness.reaps[0].renewal = None }
);
disqualified!(
    a_reap_after_a_stop_has_another_cause,
    ReapNotFromOverload,
    |r| { r.witness.reaps[0].renewal = Some(Cause::Stopped) }
);
disqualified!(
    a_reap_after_a_cancel_has_another_stop_cause,
    OtherStopCause,
    |r| { r.witness.reaps[0].cancelled = true }
);
disqualified!(
    a_reap_after_a_deadline_has_another_stop_cause,
    OtherStopCause,
    |r| { r.witness.reaps[0].deadline = true }
);
disqualified!(
    a_reap_after_an_adapter_error_has_another_stop_cause,
    OtherStopCause,
    |r| { r.witness.reaps[0].adapter_error = true }
);
disqualified!(
    a_reap_after_an_unconfirmed_exit_has_another_stop_cause,
    OtherStopCause,
    |r| { r.witness.reaps[0].unconfirmed_exit = true }
);
disqualified!(
    a_reap_recorded_before_the_refusal_is_not_its_consequence,
    ReapNotAfterRefusal,
    |r| { r.witness.reaps[0].at = 1 }
);

fn spool_failure() -> super::super::super::assembly::typed::Settled {
    use super::super::super::assembly::typed::{Failure, FinishKind, Settled};
    Settled::Failed(Failure::Finish {
        failure: FinishKind::Spool,
        primary: None,
    })
}

fn competitor_spool_result() -> Result<Outcome> {
    Err(Error::Finish {
        failure: FinishFailure::Spool(spool_port::SpoolError::Conflict),
        primary: None,
    })
}

fn competitor_cancelled_reap() -> Snapshot {
    Snapshot {
        reaps: vec![Reap {
            renewal: None,
            cancelled: true,
            ..reap()
        }],
        ..Snapshot::default()
    }
}

fn cancelled_competitor_spool() -> Option<CompetitorTeardown> {
    classify_competitor_teardown(
        &competitor_spool_result(),
        &child(),
        Proof::Reaped(ExitOutcome {
            code: None,
            signal: Some(SIGKILL),
        }),
        &competitor_cancelled_reap(),
    )
}

#[test]
fn shutdown_retaining_only_the_overload_is_the_named_outcome() {
    assert!(only_the_named_outcome_and_its_teardown(
        &[overloaded_result()],
        Some(CompetitorTeardown::Completed),
    ));
}

#[test]
fn shutdown_retaining_the_overload_and_the_cancelled_competitors_spool_failure_is_the_named_outcome()
 {
    assert!(only_the_named_outcome_and_its_teardown(
        &[overloaded_result(), spool_failure()],
        cancelled_competitor_spool(),
    ));
}

#[test]
fn the_competitors_spool_failure_may_be_retained_before_the_overload() {
    assert!(only_the_named_outcome_and_its_teardown(
        &[spool_failure(), overloaded_result()],
        cancelled_competitor_spool(),
    ));
}

#[test]
fn an_unrelated_same_kind_spool_failure_stays_red_after_a_normal_competitor_exit() {
    // A late cancellation can be recorded even when the gate already let
    // the competitor exit normally.
    let competitor = classify_competitor_teardown(
        &competitor_spool_result(),
        &child(),
        Proof::Reaped(ExitOutcome {
            code: Some(0),
            signal: None,
        }),
        &competitor_cancelled_reap(),
    );
    assert!(!only_the_named_outcome_and_its_teardown(
        &[overloaded_result(), spool_failure()],
        competitor,
    ));
}

#[test]
fn shutdown_retaining_nothing_has_no_overload_to_name() {
    assert!(!only_the_named_outcome_and_its_teardown(
        &[],
        Some(CompetitorTeardown::Completed),
    ));
}

#[test]
fn shutdown_retaining_only_a_spool_failure_has_no_overload_to_name() {
    assert!(!only_the_named_outcome_and_its_teardown(
        &[spool_failure()],
        cancelled_competitor_spool(),
    ));
}

#[test]
fn two_overloads_are_not_the_one_named_outcome() {
    assert!(!only_the_named_outcome_and_its_teardown(
        &[overloaded_result(), overloaded_result()],
        Some(CompetitorTeardown::Completed),
    ));
}

#[test]
fn two_spool_failures_are_not_one_cancelled_competitor() {
    assert!(!only_the_named_outcome_and_its_teardown(
        &[overloaded_result(), spool_failure(), spool_failure()],
        cancelled_competitor_spool(),
    ));
}

#[test]
fn an_unrelated_retained_failure_is_never_part_of_the_named_outcome() {
    use super::super::super::assembly::typed::{Failure, Settled};
    assert!(!only_the_named_outcome_and_its_teardown(
        &[overloaded_result(), Settled::Failed(Failure::Stopped)],
        Some(CompetitorTeardown::Completed),
    ));
}

#[test]
fn only_the_exact_overloaded_store_error_is_an_overload() {
    use crate::container::restart_authority::RenewError;
    let overloaded = RenewError::Store(StoreError::Backend(orch_core::Error::other("overloaded")));
    assert_eq!(Cause::of(&overloaded), Cause::Overloaded);
}

#[test]
fn text_that_merely_contains_overloaded_is_not_an_overload() {
    use crate::container::restart_authority::RenewError;
    let other = RenewError::Store(StoreError::Backend(orch_core::Error::other(
        "storage overloaded by a sibling",
    )));
    assert_eq!(Cause::of(&other), Cause::OtherStore);
}

#[test]
fn an_overloaded_message_of_another_error_kind_is_not_an_overload() {
    use crate::container::restart_authority::RenewError;
    let other = RenewError::Store(StoreError::Backend(orch_core::Error::invalid_arguments(
        "overloaded",
    )));
    assert_eq!(Cause::of(&other), Cause::OtherStore);
}

#[test]
fn a_stale_epoch_is_not_an_overload() {
    use crate::container::restart_authority::RenewError;
    assert_eq!(
        Cause::of(&RenewError::Store(StoreError::StaleEpoch)),
        Cause::OtherStore
    );
}

#[test]
fn a_stopped_renewal_is_a_stop_and_not_an_overload() {
    use crate::container::restart_authority::RenewError;
    assert_eq!(Cause::of(&RenewError::Stopped), Cause::Stopped);
}

/// The coordinator's live renewal reaches the writer callback and records no
/// refusal when the renewal succeeds. This is the fill site the named outcome
/// depends on; if it stopped recording, every real overload would stay red.
#[tokio::test]
async fn a_successful_live_renewal_enters_the_writer_callback_and_is_not_refused() {
    use crate::container::held_launch::HoldGate;
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let (owner, _writer) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let original = observe_child(&fixture.probe, ORIGINAL_TASK);
    let scenario = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let control = original.control.await.unwrap();
        held.recv().await.expect("held original").proceed();
        let (_lease, proof) = original.proof.await.unwrap();
        proof.unwrap();
        marker(root, "original.ready", b"ready").await;
        control.seams.renewal.entered().await;
        let seen = control.seams.renewal.snapshot();
        std::fs::write(root.join("original.exit"), []).unwrap();
        let result = job.wait().await.unwrap();
        (seen, result.failed())
    })
    .catch_unwind();
    let scenario = tokio::time::timeout(HANG_GUARD, scenario).await;
    std::fs::write(root.join("original.exit"), []).unwrap();
    std::fs::write(root.join("competitor.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .expect("joined native lifecycle during teardown");
    fixture.close(owner).await;
    let (seen, failed) = scenario
        .expect("live renewal reached the writer within the hang guard")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    assert!(!failed);
    assert!(seen.attempts >= 1 && seen.entered >= 1, "{seen:?}");
    assert!(
        seen.refusals.is_empty() && seen.reaps.is_empty(),
        "{seen:?}"
    );
}
