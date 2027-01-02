//! Private normal daemon facade and trusted dispatch inputs. No file-daemon
//! entry point calls this module. Original typed completions remain owned here.
use std::sync::Arc;

use orch_core::{
    clock::Clock,
    ids::IdGenerator,
    process::{HeldProcessManager, SpawnAdmission},
    storage::ConfigStore,
    store::{
        Caller, CommitEvidence, Entity, EntityKind, Filter, Lane, PageRequest, ReadSnapshot,
        Record, Storage, StoreError, UnitOfWork, leases::Lease,
    },
    template::{GoalContext, GoalTaskRow, RetryContext},
    workspace::TaskWorkspaceManager,
};
use orch_domain::{Agent, AgentConfig, OrchestratorConfig, PromptMode, RunStatus, Task};
use orch_infra::sqlite::{CustodyClaim, RefusedRows, SqliteStorage};
use orch_infra::template::{
    BuildPromptOptions, build_eco_prompt_context, build_prompt_context, render_prompt,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

pub(crate) mod admission;

pub(crate) use super::completion::MergeMarkers;
pub(crate) use super::coordinator::{PromptStaging, TimerExpiry};
pub(crate) use super::start::StagedPrompt;
/// How long past the worker cutoff a stop waits for the reapers (R139, E868).
pub(crate) const STOP_REAP_WINDOW: std::time::Duration = super::coordinator::STOP_REAP_WINDOW;
use super::coordinator::{self, Dependencies};
use super::finish::collector::{Collector, standing_leases};
pub(crate) use super::start::Receipts;
use super::{cancel, pause};
use crate::container::{
    RetryDiagnosticScratch,
    finish_spool::port::FinishSpool,
    held_launch::Factory,
    restart_authority::{Authority, RenewError},
};
use crate::joined_controls::Launch;
use crate::maintenance::dispatch::SavedDispatch;
use crate::orchestrator::collect::custody::{
    ClaimCustody, CustodyBudget, CustodyInventory, Handover, Refused,
};

pub(crate) struct TrustedNormalSource {
    pub(crate) config: Arc<dyn ConfigStore>,
}

/// A native dispatch request naming stored entities and a request key.
pub struct Request {
    pub task: String,
    pub agent: String,
    pub key: String,
    pub explicit: bool,
}

/// The custody owner's claim as the engine's handle to it (T16).
struct RetainedClaim {
    claim: CustodyClaim,
    project: String,
    lease: Lease,
}

#[async_trait::async_trait]
impl ClaimCustody for RetainedClaim {
    fn number(&mut self) -> Option<u64> {
        self.claim.number()
    }

    fn submit(&mut self, fragment: Handover) -> Result<(), Box<Refused>> {
        match fragment {
            Handover::Rows(rows) => self.claim.rows(rows).map_err(|refused| {
                let RefusedRows { error, rows } = *refused;
                Box::new(Refused {
                    error,
                    fragment: Handover::Rows(rows),
                })
            }),
            Handover::Lost(gap) => self.claim.lost(gap).map_err(|error| {
                Box::new(Refused {
                    error,
                    fragment: Handover::Lost(gap),
                })
            }),
        }
    }

    fn seal(&mut self) -> orch_core::store::Result<()> {
        self.claim.seal(&self.project, &self.lease)
    }

    async fn settled(&mut self) -> orch_core::store::Result<()> {
        self.claim.settled().await
    }
}

impl super::finish::collector::TailExclusion for orch_infra::sqlite::CustodyTail {
    fn enter_tail(&self, high: u64, confirmed_through: u64) -> bool {
        orch_infra::sqlite::CustodyTail::enter_tail(self, high, confirmed_through)
    }

    fn admit_number(&self, next: u64) -> bool {
        orch_infra::sqlite::CustodyTail::admit_number(self, next)
    }

    fn confirm_through(&self, end: u64) {
        orch_infra::sqlite::CustodyTail::confirm_through(self, end);
    }
}

/// Each run takes its claim from the storage's one owner, under one budget.
/// Nothing here closes that owner: the ordered stop does.
pub(super) fn retainer(storage: SqliteStorage) -> coordinator::Retainer {
    let budget = CustodyBudget::default();
    Arc::new(
        move |caller: &Caller, lease: &Lease, high: u64| -> orch_core::store::Result<Collector> {
            let owner = storage.custody_owner().map_err(|_| {
                StoreError::Backend(orch_core::Error::other(
                    "the retained writer is unavailable".to_owned(),
                ))
            })?;
            let claim = owner.claim(caller, lease, high)?;
            let tail = Arc::new(claim.tail());
            let claimed = RetainedClaim {
                claim,
                project: caller.project.clone(),
                lease: lease.clone(),
            };
            Ok(Collector::retaining_with_tail(
                CustodyInventory::new(caller, lease, &budget, high, Box::new(claimed)),
                high,
                tail,
            ))
        },
    )
}

#[cfg(test)]
pub(crate) use super::coordinator::tests::held_durable_eof;

pub(crate) struct Lifecycle {
    inner: Arc<coordinator::Runtime>,
    cancellation: Arc<cancel::Transaction>,
    pause: pause::Transaction,
    stops: super::process_stop::Stops,
}

/// The actual R37 and R38 entries over a test's own coordinator and authority,
/// on either store.
#[cfg(test)]
impl Lifecycle {
    pub(super) fn over(
        inner: coordinator::Runtime,
        authority: Arc<Authority>,
        caller: Caller,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let cancellation = Arc::new(cancel::Transaction::new(
            authority.clone(),
            caller.clone(),
            clock.clone(),
        ));
        let pause = pause::Transaction::new(authority, caller, clock);
        Self {
            inner: Arc::new(inner),
            cancellation,
            pause,
            stops: Default::default(),
        }
    }

    pub(super) fn runtime(&self) -> &coordinator::Runtime {
        &self.inner
    }

    pub(crate) fn launch_permits(&self) -> usize {
        self.inner.launch_permits()
    }
}

/// The live original child of one task, as this lifecycle holds it. It exists
/// only in memory, only from the child's release until it is reaped, so a
/// lifecycle that did not launch the child has none and no stored row can
/// stand in for it.
#[derive(Clone)]
pub(crate) struct Supervision {
    /// The run the child belongs to.
    pub run: String,
    /// The fenced lease the child was launched under.
    pub lease: orch_core::store::leases::Lease,
    /// The authority session on the task when the child was launched.
    pub session: Option<String>,
}

impl Supervision {
    /// Whether `lease` is the one the child was launched under, for `task`
    /// and `run`, with the authority session it was launched for. A renewal
    /// may have moved the expiry; identity is what fences.
    pub(crate) fn covers(
        &self,
        task: &str,
        run: &str,
        session: Option<&str>,
        lease: &orch_core::store::leases::Lease,
    ) -> bool {
        self.run == run
            && self.session.as_deref() == session
            && lease.task == task
            && super::start::same_lease(lease, &self.lease)
    }
}
#[derive(Debug)]
/// Retained native dispatch outcome; dropping its waiter does not stop work.
pub struct Completion(
    pub(super) Arc<std::result::Result<coordinator::Outcome, coordinator::Error>>,
);
impl Completion {
    pub fn failed(&self) -> bool {
        self.0.is_err()
    }
    pub fn replayed(&self) -> bool {
        matches!(self.0.as_ref(), Ok(coordinator::Outcome::Replay(_)))
    }
    pub fn blocked(&self) -> bool {
        matches!(self.0.as_ref(), Ok(coordinator::Outcome::Blocked(_)))
    }
    /// Why a request did not start, for an owner that must tell the kinds
    /// apart. `None` when the request was not blocked.
    pub fn block_kind(&self) -> Option<&'static str> {
        match self.0.as_ref() {
            Ok(coordinator::Outcome::Blocked(reason)) => Some(reason.as_str()),
            _ => None,
        }
    }
}
impl Completion {
    /// What a test controller matches: the typed outcome, whole, never its
    /// rendering. Test builds only.
    #[cfg(test)]
    pub(crate) fn typed(&self) -> typed::Settled {
        typed::Settled::of(self.0.as_ref())
    }

    /// The returned replay receipt, including a replay with no retained result.
    #[cfg(test)]
    pub(crate) fn replay_receipt(&self) -> Option<Option<&str>> {
        match self.0.as_ref() {
            Ok(coordinator::Outcome::Replay(receipt)) => Some(receipt.as_deref()),
            _ => None,
        }
    }
}
/// A test-only, owned, comparable mirror of the typed outcome and error values
/// this module retains. Every variant of the coordinator's error and the start
/// error is mirrored with its nested fields; a value with no mirror here is
/// named by its variant only and is never equal to one that is. Nothing is
/// derived from `Debug` or `Display`.
#[cfg(test)]
pub(crate) mod typed {
    use super::super::{
        coordinator::{self, Blocked, Outcome},
        finish::owner::{Disposition, Failure as FinishFailure},
        start::{ClaimFailure, StartError, StartPhase},
    };
    use orch_core::store::{StoreError, retries::stream::RetryStreamError};

    /// A completed request: its outcome, or the whole typed failure.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum Settled {
        Finished(Finish),
        Cancelled,
        Blocked(&'static str),
        Replay,
        AtCapacity,
        Exhausted(usize),
        Failed(Failure),
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Finish {
        Committed,
        Closed,
        RestoreClosed,
        CounterExhausted,
        RecoveryRequired,
        NotSupervisor,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Phase {
        Preparing,
        CommitUnknown,
        RunningConfirmed,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum FinishKind {
        Storage,
        Invalid,
        Spool,
        Stopped,
        Full,
        RetrySpent,
    }
    /// A storage error, down to the fields a test asserts.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum Store {
        StaleEpoch,
        StaleRevision,
        Backend(Core),
        /// Any other variant of the port's error; never equal to a named one.
        Unmirrored,
    }
    /// The port's wrapped error, down to the fields a test asserts.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum Core {
        DomainOther(String),
        DomainWorkspace(String),
        Unmirrored,
    }
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum Start {
        Store(Store),
        AfterClaim {
            phase: Phase,
            cause: Box<Start>,
            cleanup: Option<Core>,
            delivery_cleanup: Option<Core>,
        },
        PrepareUnknown {
            primary: Store,
            settlement: Option<Store>,
        },
        RequestKeyConflict,
        Admission,
        Cancelled,
        ReleaseRefused,
        Process(Core),
        Diagnostics(Diagnostics),
    }
    /// The streaming failure of the retry diagnostics, by kind.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum Diagnostics {
        Resource,
        Cancelled,
        Corrupt,
        Store(Store),
    }
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum Failure {
        Store(Store),
        Start(Start),
        Finish {
            failure: FinishKind,
            primary: Option<Box<Failure>>,
        },
        Completion {
            primary: Box<Failure>,
            finish: Finish,
            cleanup: Option<Box<Failure>>,
        },
        Reap,
        RenewalReap,
        ElapsedStopped {
            adapter: Option<String>,
            cleanup: Option<Core>,
            start: Option<Box<Start>>,
        },
        UnconfirmedStart {
            start: Box<Start>,
            confirmation: Store,
        },
        Mail,
        Peer,
        Remote,
        Stopped,
        Full,
        WorkerTableBusy,
        Registered,
        WorkerLost,
        Process(Core),
    }

    impl Settled {
        pub(super) fn of(settled: &Result<Outcome, coordinator::Error>) -> Self {
            match settled {
                Ok(Outcome::Finished(finish)) => Self::Finished(Finish::of(*finish)),
                Ok(Outcome::Cancelled) => Self::Cancelled,
                Ok(Outcome::Blocked(kind)) => Self::Blocked(Blocked::as_str(*kind)),
                Ok(Outcome::Replay(_)) => Self::Replay,
                Ok(Outcome::AtCapacity) => Self::AtCapacity,
                Ok(Outcome::Exhausted(n)) => Self::Exhausted(*n),
                Err(error) => Self::Failed(Failure::of(error)),
            }
        }
    }
    impl Finish {
        fn of(finish: Disposition) -> Self {
            match finish {
                Disposition::Committed => Self::Committed,
                Disposition::Closed => Self::Closed,
                Disposition::RestoreClosed => Self::RestoreClosed,
                Disposition::CounterExhausted => Self::CounterExhausted,
                Disposition::RecoveryRequired => Self::RecoveryRequired,
                Disposition::NotSupervisor => Self::NotSupervisor,
            }
        }
    }
    impl Phase {
        fn of(phase: StartPhase) -> Self {
            match phase {
                StartPhase::Preparing => Self::Preparing,
                StartPhase::CommitUnknown => Self::CommitUnknown,
                StartPhase::RunningConfirmed => Self::RunningConfirmed,
            }
        }
    }
    impl Store {
        pub(super) fn of(error: &StoreError) -> Self {
            match error {
                StoreError::StaleEpoch => Self::StaleEpoch,
                StoreError::StaleRevision { .. } => Self::StaleRevision,
                StoreError::Backend(error) => Self::Backend(Core::of(error)),
                _ => Self::Unmirrored,
            }
        }
    }
    impl Core {
        fn of(error: &orch_core::Error) -> Self {
            match error {
                orch_core::Error::Domain(orch_domain::DomainError::Other(message)) => {
                    Self::DomainOther(message.clone())
                }
                orch_core::Error::Domain(orch_domain::DomainError::Workspace {
                    message, ..
                }) => Self::DomainWorkspace(message.clone()),
                _ => Self::Unmirrored,
            }
        }
    }
    impl Start {
        fn of(error: &StartError) -> Self {
            match error {
                StartError::Store(error) => Self::Store(Store::of(error)),
                StartError::AfterClaim(failure) => {
                    let ClaimFailure {
                        phase,
                        cause,
                        cleanup,
                        delivery_cleanup,
                        ..
                    } = failure.as_ref();
                    Self::AfterClaim {
                        phase: Phase::of(*phase),
                        cause: Box::new(Self::of(cause)),
                        cleanup: cleanup.as_ref().map(Core::of),
                        delivery_cleanup: delivery_cleanup.as_ref().map(Core::of),
                    }
                }
                StartError::PrepareUnknown {
                    primary,
                    settlement,
                    ..
                } => Self::PrepareUnknown {
                    primary: Store::of(primary),
                    settlement: settlement.as_deref().map(Store::of),
                },
                StartError::RequestKeyConflict => Self::RequestKeyConflict,
                StartError::Admission => Self::Admission,
                StartError::Cancelled => Self::Cancelled,
                StartError::ReleaseRefused => Self::ReleaseRefused,
                StartError::Process(error) => Self::Process(Core::of(error)),
                StartError::Diagnostics(error) => Self::Diagnostics(match error {
                    RetryStreamError::Resource => Diagnostics::Resource,
                    RetryStreamError::Cancelled => Diagnostics::Cancelled,
                    RetryStreamError::Corrupt => Diagnostics::Corrupt,
                    RetryStreamError::Store(error) => Diagnostics::Store(Store::of(error)),
                }),
            }
        }
    }
    impl Failure {
        pub(super) fn of(error: &coordinator::Error) -> Self {
            use coordinator::Error as E;
            match error {
                E::Store(error) => Self::Store(Store::of(error)),
                E::Start(error) => Self::Start(Start::of(error)),
                E::Finish { failure, primary } => Self::Finish {
                    failure: match failure {
                        FinishFailure::Storage => FinishKind::Storage,
                        FinishFailure::Invalid => FinishKind::Invalid,
                        FinishFailure::Spool(_) => FinishKind::Spool,
                        FinishFailure::Stopped => FinishKind::Stopped,
                        FinishFailure::Full => FinishKind::Full,
                        FinishFailure::RetrySpent => FinishKind::RetrySpent,
                    },
                    primary: primary.as_deref().map(|e| Box::new(Self::of(e))),
                },
                E::Completion {
                    primary,
                    finish,
                    cleanup,
                } => Self::Completion {
                    primary: Box::new(Self::of(primary)),
                    finish: Finish::of(*finish),
                    cleanup: cleanup.as_deref().map(|e| Box::new(Self::of(e))),
                },
                E::Reap { .. } => Self::Reap,
                E::RenewalReap { .. } => Self::RenewalReap,
                E::ElapsedStopped(stop) => Self::ElapsedStopped {
                    adapter: stop.adapter.clone(),
                    cleanup: stop.cleanup.as_ref().map(Core::of),
                    start: stop.start.as_deref().map(|s| Box::new(Start::of(s))),
                },
                E::UnconfirmedStart {
                    start,
                    confirmation,
                } => Self::UnconfirmedStart {
                    start: Box::new(Start::of(start)),
                    confirmation: Store::of(confirmation),
                },
                E::Mail { .. } => Self::Mail,
                E::Peer(_) => Self::Peer,
                E::Remote(_) => Self::Remote,
                E::Stopped => Self::Stopped,
                E::Full => Self::Full,
                E::WorkerTableBusy => Self::WorkerTableBusy,
                E::Registered(_) => Self::Registered,
                E::WorkerLost => Self::WorkerLost,
                E::Process(error) => Self::Process(Core::of(error)),
            }
        }
    }
}
/// A peer phase that ended in a refused enqueue with its claim on record:
/// the typed [`crate::peer_facade::runtime::Error::Unsent`], carrying the
/// lease of the claim it moved.
///
/// That error is made at one site (`peer_facade_runtime.rs`,
/// `claim_gated`), only after the claims transaction answered `Created` and
/// the reservation passed `valid()`, matched the request and was recorded
/// under the key. The task, Run, lease, request key and original reservation
/// are committed in that one unit, the key can never be claimed again, and
/// nothing was sent: the reservation stays held for recovery. Such a refusal
/// is no failed duty of the stop. The lease must still name what it moved,
/// with a lineage and an epoch only a backend issues; an `Unsent` without
/// them is not a recorded claim and fails like any other phase error.
fn accounted_refusal(phase: &crate::peer_facade::runtime::JoinedPhase) -> bool {
    match phase {
        Ok(phase) => match phase.as_ref() {
            Err(crate::peer_facade::runtime::Error::Unsent { lease, .. }) => {
                !lease.task.is_empty()
                    && !lease.run.is_empty()
                    && !lease.agent.is_empty()
                    && !lease.lineage.is_empty()
                    && lease.epoch >= 1
            }
            _ => false,
        },
        Err(_) => false,
    }
}
#[derive(Debug)]
pub(crate) struct Report(
    coordinator::Report,
    Vec<crate::peer_facade::runtime::JoinedPhase>,
    Vec<crate::container::assembly::native_facade::JoinedMessage>,
    Vec<Arc<crate::peer_facade::PeerWorkerCleanupFailure>>,
    Vec<String>,
);
impl Report {
    pub(crate) fn include_cleanup(
        &mut self,
        cleanup: Vec<Arc<crate::peer_facade::PeerWorkerCleanupFailure>>,
    ) {
        self.3.extend(cleanup);
    }
    pub(crate) fn include_peer(&mut self, peer: Vec<crate::peer_facade::runtime::JoinedPhase>) {
        self.1.extend(peer);
    }
    pub(crate) fn include_messages(
        &mut self,
        messages: Vec<crate::container::assembly::native_facade::JoinedMessage>,
    ) {
        self.2.extend(messages);
    }
    pub(crate) fn workspace_pending(outstanding: Vec<String>) -> Self {
        Self(Default::default(), vec![], vec![], vec![], outstanding)
    }
    pub(crate) fn into_workspace_outstanding(self) -> Vec<String> {
        self.4
    }
    /// Lifecycle, peer and message phases that ended in a typed failure, and
    /// the transport cleanups that failed. A refused enqueue with its claim
    /// on record is not one of them ([`accounted_refusal`]).
    pub(crate) fn failed(&self) -> usize {
        self.0.failed
            + self
                .2
                .iter()
                .filter(|result| match result {
                    Ok(phase) => phase.is_err(),
                    Err(_) => true,
                })
                .count()
            + self
                .1
                .iter()
                .filter(|result| {
                    !accounted_refusal(result)
                        && match result {
                            Ok(phase) => phase.is_err(),
                            Err(_) => true,
                        }
                })
                .count()
            + self.3.len()
    }
    /// The peer phases that ended in a refused enqueue with their claim on
    /// record: counted on their own, as a Blocked start is, and kept in this
    /// report for whoever reads the phases.
    #[cfg(test)]
    pub(crate) fn refused_sends(&self) -> usize {
        self.1
            .iter()
            .filter(|result| accounted_refusal(result))
            .count()
    }
    /// The peer phases this report holds, as `shutdown` joined them.
    #[cfg(test)]
    pub(crate) fn peer_phases(&self) -> &[crate::peer_facade::runtime::JoinedPhase] {
        &self.1
    }
    pub(crate) fn completed(&self) -> usize {
        self.0.completed
    }
    pub(crate) fn restart_remaining(&self) -> usize {
        self.0.restart_remaining
    }
    /// Whether a run, or the collector that ends with it, is not known to have
    /// ended clean. A failed finish shutdown is counted here too.
    pub(crate) fn runs_unsettled(&self) -> bool {
        self.0.failed > 0 || self.0.restart_remaining > 0
    }
    /// The same for finishes. A failed phase of the coordinator counts against
    /// them as against the runs: the report does not say whose it was.
    pub(crate) fn finishes_unsettled(&self) -> bool {
        let finish = &self.0.finish;
        self.0.failed > 0 || finish.failed || finish.active > 0 || finish.unspooled > 0
    }
    pub(crate) fn disposals_unsettled(&self) -> bool {
        self.0.pending_disposals > 0
    }
}
#[cfg(test)]
mod report_tests {
    use super::Report;
    use crate::peer_facade::runtime;
    use orch_core::store::{StoreError, leases::Lease};
    use std::sync::Arc;

    /// Over made-up counts: which shares a stop may not call done.
    #[test]
    fn a_share_is_unsettled_by_its_own_counts_and_by_a_failed_phase() {
        type Set = fn(&mut Report);
        let cases: [(&str, Set, [bool; 3]); 7] = [
            ("nothing", |_| {}, [false, false, false]),
            ("a failed phase", |r| r.0.failed = 1, [true, true, false]),
            (
                "an earlier lease",
                |r| r.0.restart_remaining = 1,
                [true, false, false],
            ),
            (
                "a failed finish",
                |r| r.0.finish.failed = true,
                [false, true, false],
            ),
            (
                "an active finish",
                |r| r.0.finish.active = 1,
                [false, true, false],
            ),
            (
                "an unspooled finish",
                |r| r.0.finish.unspooled = 1,
                [false, true, false],
            ),
            (
                "a pending disposal",
                |r| r.0.pending_disposals = 1,
                [false, false, true],
            ),
        ];
        for (name, set, unsettled) in cases {
            let mut report = Report::workspace_pending(vec![]);
            set(&mut report);
            assert_eq!(
                [
                    report.runs_unsettled(),
                    report.finishes_unsettled(),
                    report.disposals_unsettled(),
                ],
                unsettled,
                "{name}"
            );
        }
    }

    /// A lease as a backend issues one for a committed remote claim.
    fn lease() -> Lease {
        Lease {
            task: "tsk_a".into(),
            agent: "w-agent".into(),
            run: "run_a".into(),
            lineage: "fake-lineage-1".into(),
            epoch: 1,
            expires_at: 1_000,
        }
    }
    /// A peer phase that ended in a refused enqueue carrying `lease`.
    fn unsent(lease: Lease) -> runtime::JoinedPhase {
        Ok(Arc::new(Err(runtime::Error::Unsent {
            lease: Box::new(lease),
            reason: "enqueue failed".into(),
        })))
    }
    fn peer(error: runtime::Error) -> runtime::JoinedPhase {
        Ok(Arc::new(Err(error)))
    }
    /// A join whose task never answered, as `shutdown` retains one.
    async fn lost_join() -> runtime::JoinedPhase {
        let task = tokio::spawn(async {});
        task.abort();
        Err(Arc::new(
            task.await.expect_err("an aborted task has no result"),
        ))
    }
    async fn report_with(peer: Vec<runtime::JoinedPhase>) -> Report {
        let mut report = Report::workspace_pending(vec![]);
        report.include_peer(peer);
        report
    }

    /// The one refusal that is no failed duty: a typed Unsent whose lease
    /// names the claim it moved counts on its own, stays in the report, and
    /// leaves the stop at no failure. Two such refusals count as two.
    #[tokio::test]
    async fn a_refused_enqueue_with_its_claim_on_record_counts_on_its_own_and_not_as_failed() {
        let report = report_with(vec![unsent(lease()), unsent(lease())]).await;
        assert_eq!(report.failed(), 0);
        assert_eq!(report.refused_sends(), 2);
        assert_eq!(report.1.len(), 2, "both refusals stay in the report");
        assert!(
            report.1.iter().all(|phase| matches!(
                phase,
                Ok(phase) if matches!(
                    phase.as_ref(),
                    Err(runtime::Error::Unsent { lease, .. }) if lease.run == "run_a"
                )
            )),
            "{:?}",
            report.1
        );
        assert!(!report.runs_unsettled() && !report.finishes_unsettled());
    }

    /// An Unsent whose lease is not a recorded claim: nothing names the task,
    /// Run or agent it moved, or the lineage and epoch were never issued.
    /// Each fails like any other phase error and is not counted apart.
    #[test]
    fn an_unsent_whose_lease_is_not_a_recorded_claim_still_fails() {
        type Break = fn(&mut Lease);
        let cases: [(&str, Break); 5] = [
            ("no task", |lease| lease.task.clear()),
            ("no run", |lease| lease.run.clear()),
            ("no agent", |lease| lease.agent.clear()),
            ("no lineage", |lease| lease.lineage.clear()),
            ("epoch never issued", |lease| lease.epoch = 0),
        ];
        for (name, break_lease) in cases {
            let mut broken = lease();
            break_lease(&mut broken);
            let mut report = Report::workspace_pending(vec![]);
            report.include_peer(vec![unsent(broken)]);
            assert_eq!(report.failed(), 1, "{name}");
            assert_eq!(report.refused_sends(), 0, "{name}");
        }
    }

    /// Everything else a peer phase can end in still fails the stop, each on
    /// its own: a successful phase does not, and the typed errors and a lost
    /// join do.
    #[tokio::test]
    async fn every_other_peer_phase_error_and_a_lost_join_still_fail_on_their_own() {
        let cases: Vec<(&str, runtime::JoinedPhase)> = vec![
            ("an association", peer(runtime::Error::Association)),
            ("stopped", peer(runtime::Error::Stopped)),
            ("unknown", peer(runtime::Error::Unknown)),
            ("an elapsed stop", peer(runtime::Error::ElapsedStopped)),
            (
                "a store error",
                peer(runtime::Error::Store(StoreError::StaleEpoch)),
            ),
            (
                "a transport error",
                peer(runtime::Error::Transport(orch_core::Error::other(
                    "the link is gone",
                ))),
            ),
            ("a lost join", lost_join().await),
        ];
        for (name, phase) in cases {
            let report = report_with(vec![phase]).await;
            assert_eq!((report.failed(), report.refused_sends()), (1, 0), "{name}");
        }
        let report = report_with(vec![Ok(Arc::new(Ok(runtime::Phase::Submitted)))]).await;
        assert_eq!((report.failed(), report.refused_sends()), (0, 0));
    }

    /// A refused enqueue beside a failure elsewhere: the stop still counts
    /// that failure, and the refusal is still counted apart and still present.
    #[tokio::test]
    async fn a_refused_enqueue_beside_any_other_failure_still_fails_the_stop() {
        type Add = fn(&mut Report);
        let cases: [(&str, Add); 4] = [
            ("a failed lifecycle phase", |r| r.0.failed = 1),
            ("another peer phase's error", |r| {
                r.include_peer(vec![peer(runtime::Error::Association)])
            }),
            ("a message phase error", |r| {
                r.include_messages(vec![Ok(Arc::new(Err(StoreError::StaleEpoch)))])
            }),
            ("a failed transport cleanup", |r| {
                r.include_cleanup(vec![Arc::new(
                    crate::peer_facade::PeerWorkerCleanupFailure::Operation(
                        orch_core::Error::other("the listener ended with a failure"),
                    ),
                )])
            }),
        ];
        for (name, add) in cases {
            let mut report = report_with(vec![unsent(lease())]).await;
            add(&mut report);
            assert_eq!(report.failed(), 1, "{name}");
            assert_eq!(report.refused_sends(), 1, "{name}");
        }
        let beside = vec![unsent(lease()), lost_join().await];
        let report = report_with(beside).await;
        assert_eq!((report.failed(), report.refused_sends()), (1, 1));
        // A refusal does not settle what the stop still owes.
        let mut report = report_with(vec![unsent(lease())]).await;
        report.0.restart_remaining = 1;
        assert!(report.runs_unsettled() && report.failed() == 0);
    }
}

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct Error(#[from] coordinator::Error);
impl Error {
    /// The typed failure of an admission, whole, for a test controller.
    #[cfg(test)]
    pub(crate) fn typed(&self) -> typed::Failure {
        typed::Failure::of(&self.0)
    }
}
pub(crate) use coordinator::StartDisposition;

pub(crate) enum StartRefusal {
    Stopped,
    Full,
    WorkerTableBusy,
    Registered(Option<coordinator::Registration>),
    Lost,
}

impl Error {
    pub(crate) fn start_refusal(self) -> StartRefusal {
        match self.0 {
            coordinator::Error::Stopped => StartRefusal::Stopped,
            coordinator::Error::Full => StartRefusal::Full,
            coordinator::Error::WorkerTableBusy => StartRefusal::WorkerTableBusy,
            coordinator::Error::Registered(registration) => StartRefusal::Registered(registration),
            _ => StartRefusal::Lost,
        }
    }
}

impl From<Request> for coordinator::Dispatch {
    fn from(request: Request) -> Self {
        Self {
            task: request.task,
            agent: request.agent,
            key: request.key,
            explicit: request.explicit,
        }
    }
}
/// Response receiver for work retained by the native lifecycle owner.
pub struct Job(coordinator::Job);
impl Job {
    pub async fn wait(self) -> Result<Completion, Error> {
        Ok(Completion(self.0.wait().await?))
    }
}
/// The start decision, independently of a released child's completion.
#[derive(Debug)]
pub(crate) enum Began {
    Released { run: String },
    Replayed { run: Option<String> },
    Ended(Completion),
}

/// Observes the decision only. Dropping this receiver leaves the job retained.
pub(crate) struct StartReceipt(pub(super) oneshot::Receiver<Began>);
impl StartReceipt {
    pub(crate) async fn wait(self) -> Result<Began, Error> {
        self.0
            .await
            .map_err(|_| coordinator::Error::WorkerLost.into())
    }
}

/// The joined reply of one pause outcome; the flag tells a replay.
fn joined_answer(outcome: pause::Outcome) -> Result<pause::JoinedAnswer, crate::NativeReadError> {
    use orch_domain::DomainError;

    Ok(match outcome {
        pause::Outcome::Applied(text) => Ok((false, Some(text))),
        pause::Outcome::Replayed(text) => Ok((true, text)),
        pause::Outcome::KeyConflict => Err(DomainError::Other(
            "this request key was used with a different request".into(),
        )),
        pause::Outcome::CannotPause(old) => Err(DomainError::InvalidArguments(format!(
            "Cannot transition goal from '{old}' to 'paused'"
        ))),
        pause::Outcome::ActiveExecution => Err(DomainError::Other(
            "goal pause cannot verify a child task's execution".into(),
        )),
        _ => return Err(StoreError::Unrepresentable.into()),
    })
}

impl Lifecycle {
    #[allow(
        clippy::too_many_arguments,
        reason = "one assembly seam supplies the existing typed lifecycle dependencies"
    )]
    pub(crate) async fn assemble(
        storage: Arc<dyn Storage>,
        caller: Caller,
        scratch: Arc<RetryDiagnosticScratch>,
        process: Arc<dyn HeldProcessManager>,
        factory: Arc<Factory>,
        admission: Arc<dyn SpawnAdmission>,
        workspace: Arc<dyn TaskWorkspaceManager>,
        config: OrchestratorConfig,
        normal: Arc<TrustedNormalSource>,
        clock: Arc<dyn Clock>,
        ids: Arc<dyn IdGenerator>,
        events: Arc<crate::events::EventBus>,
        spool: Arc<dyn FinishSpool>,
        authority: Arc<Authority>,
        inbound: Option<std::sync::Weak<crate::peer_facade::inbound::Inbound>>,
        prompt_staging: Option<Arc<dyn PromptStaging>>,
    ) -> orch_core::Result<Self> {
        let cancellation = Arc::new(cancel::Transaction::new(
            authority.clone(),
            caller.clone(),
            clock.clone(),
        ));
        let pause = pause::Transaction::new(authority.clone(), caller.clone(), clock.clone());
        let deps = Dependencies {
            storage,
            caller,
            scratch,
            process,
            factory,
            admission,
            workspace,
            config,
            normal: Some(normal),
            inbound,
            templates: Arc::new(orch_infra::template::LiquidTemplateEngine::new()),
            skills: Arc::new(orch_infra::skills::FileSkillLoader::new()),
            clock,
            ids,
            events,
            #[cfg(test)]
            drop_completion_workspace: false,
        };
        let inner = coordinator::Runtime::new_bound_r41(deps, spool, authority)
            .await
            .map_err(|e| orch_core::Error::other(e.to_string()))?;
        if let Some(staging) = prompt_staging {
            inner.stage_prompts_with(staging);
        }
        Ok(Self {
            inner: Arc::new(inner),
            cancellation,
            pause,
            stops: Default::default(),
        })
    }
    pub(crate) async fn dispatch(&self, request: Request) -> Result<Job, Error> {
        Ok(Job(self.inner.dispatch(request.into()).await?))
    }
    /// Start under a launch's controls with separate start and completion replies.
    pub(crate) async fn start_planned(
        &self,
        request: Request,
        launch: Arc<Launch>,
        evidence: Box<crate::scheduler::stored::PlanEvidence>,
        current: impl Fn(&crate::scheduler::stored::PlanEvidence) -> bool + Send + Sync + 'static,
    ) -> Result<(StartReceipt, Job), Error> {
        let (send, response) = oneshot::channel();
        let plan = super::start::PlanFence::new(evidence, current);
        let job = self
            .inner
            .start_planned(request.into(), launch, send, plan)
            .await?;
        Ok((StartReceipt(response), Job(job)))
    }

    #[cfg(test)]
    pub(crate) async fn start_controlled(
        &self,
        request: Request,
        launch: Arc<Launch>,
    ) -> Result<(StartReceipt, Job), Error> {
        let (send, response) = oneshot::channel();
        let job = self
            .inner
            .start_controlled(request.into(), launch, send)
            .await?;
        Ok((StartReceipt(response), Job(job)))
    }

    /// [`Self::dispatch`] asked for by an owner of the served project.
    pub(crate) async fn dispatch_for_owner(
        &self,
        caller: &Caller,
        request: Request,
    ) -> Result<Job, Error> {
        Ok(Job(self
            .inner
            .dispatch_for_owner(caller, request.into())
            .await?))
    }
    pub(crate) async fn cancel(&self, task: &str) -> bool {
        self.inner.cancel(task).await
    }
    /// Inactive R37 entry. Settle parked finishes before admitting cancellation
    /// and share the serial gate with dispatch through the writer's reply.
    pub(crate) async fn cancel_unleased(
        &self,
        request: impl Into<cancel::Order>,
    ) -> Result<cancel::Outcome, cancel::Error> {
        let order = request.into();
        if let Some(run) = self.inner.cancel_observed_run(&order.task).await? {
            let _ = order.seen.waiting_run.set(run);
        }
        let mut waited = false;
        let gate = match self
            .inner
            .admit_transition_noting(&order.task, order.caller.as_ref(), &order.seen, &mut waited)
            .await
        {
            Ok(Ok(gate)) => gate,
            Ok(Err(_)) => return Ok(cancel::Outcome::RecoveryPending),
            Err(error) => {
                // A request refused on arrival is answered at once.
                let refusal = if waited {
                    self.inner
                        .refuse_waiting_cancel(&self.cancellation, order)
                        .await?
                } else {
                    None
                };
                return match refusal {
                    Some(outcome) => Ok(outcome),
                    None => Err(cancel::Error::Admission(error.into())),
                };
            }
        };
        Ok(self
            .inner
            .cancel_retained(gate, self.cancellation.clone(), order)
            .await?)
    }
    pub(crate) fn cancel_peers_with(&self, peer: &Arc<crate::peer_facade::runtime::PeerRuns>) {
        self.inner.cancel_peers_with(peer);
    }
    /// The stored answer for `order`'s key, asked before `cancel_unleased` so
    /// that a replay needs no gate.
    pub(crate) fn cancel_answered<'a>(
        &'a self,
        order: &cancel::Order,
    ) -> impl Future<Output = orch_core::store::Result<Option<cancel::Outcome>>> + Send + 'a {
        self.cancellation.answered(order)
    }

    pub(crate) async fn stop_cancelled(&self, stop: &(u64, String)) -> bool {
        self.inner
            .stop_cancelled(&self.stops, stop.0, &stop.1)
            .await
    }

    pub(crate) fn close_cancel_stops(&self) {
        self.stops.close();
    }

    pub(crate) fn arm_worker_shutdown(&self, cutoff: tokio::time::Instant, arm: impl FnOnce()) {
        self.inner.arm_worker_shutdown(cutoff, arm);
    }

    /// The instant a stop armed for the workers, if it armed one.
    #[cfg(test)]
    pub(crate) fn worker_cutoff(&self) -> Option<tokio::time::Instant> {
        self.inner.worker_cutoff()
    }
    /// Settle the exact retained execution before opening its final unit.
    pub(crate) async fn stop_agent(
        &self,
        storage: Arc<SqliteStorage>,
        caller: Caller,
        agent: String,
        work: orch_core::store::WriteWork,
    ) -> Result<orch_infra::sqlite::WriteAttempt, crate::NativeReadError> {
        let _gate = self.inner.agent_stop_gate().await?;
        let _releasing = self
            .inner
            .hold_release()
            .await
            .map_err(|_| crate::NativeReadError::Stopping)?;
        let (session, _) = self.cancellation.agent_stop_sample()?;
        let execution = storage
            .agent_stop_snapshot(caller.clone(), agent.clone())
            .await?;
        let lease = match execution {
            Some((lease, records)) => {
                if lease.agent != agent || lease.lineage != session.lineage {
                    return Err(StoreError::StaleEpoch.into());
                }
                cancel::StopExecution::validate(&lease, records)?;
                Some(lease)
            }
            None => None,
        };
        // A parked finish can own a gap that no collector holds any more, and
        // its replay stores that gap only while the lease stands. Refuse before
        // any cut, and hold the custody through the release.
        let _custody = match &lease {
            Some(lease) => Some(
                self.inner
                    .agent_stop_custody(&lease.run)
                    .await
                    .ok_or_else(cancel::agent_stop_unverified)?,
            ),
            None => None,
        };
        let collector = lease
            .as_ref()
            .and_then(|lease| self.inner.agent_stop_collector(lease));
        let cut = collector.as_ref().map(Collector::cut);
        let attempt = async {
            if let (Some(lease), Some(collector)) = (&lease, &collector) {
                collector.settle(storage.clone(), &caller, lease).await?;
            }
            let (_, now) = self.cancellation.agent_stop_sample()?;
            let expected = lease.clone();
            let retained = collector.as_ref().map(Collector::share);
            storage
                .retained_write(caller.clone(), Lane::Entities, None)
                .attempt_agent_stop(
                    agent,
                    lease.as_ref().map(|lease| lease.run.clone()),
                    move |unit, current, conflict| {
                        if conflict
                            || unit.get_restart_session()?.as_ref() != Some(&session)
                            || !cancel::agent_stop_lease_matches(
                                expected.as_ref(),
                                current.as_ref(),
                            )
                        {
                            return Err(StoreError::StaleEpoch);
                        }
                        match current {
                            None => work(unit),
                            Some(current) => {
                                let execution = cancel::StopExecution::validate(
                                    &current,
                                    [
                                        unit.get(EntityKind::Task, &current.task)?,
                                        unit.get(EntityKind::Run, &current.run)?,
                                        unit.get(EntityKind::Agent, &current.agent)?,
                                    ],
                                )?;
                                if let Some(collector) = retained {
                                    collector.sample_release(unit, &current.run)?;
                                }
                                execution.end(unit, now, work)
                            }
                        }
                    },
                )
                .await
        }
        .await;
        if let (Some(lease), Some(cut)) = (lease, cut) {
            let confirmed = attempt.as_ref().is_ok_and(|receipt| {
                receipt.outcome == orch_infra::sqlite::WriteOutcome::Committed
                    && receipt.result.is_ok()
            });
            if confirmed {
                cut.release();
                self.inner.forget_left(&lease);
            } else {
                match standing_leases(storage.as_ref(), caller, vec![lease.clone()]).await {
                    Ok(standing) if standing[0] => cut.give_up(),
                    Ok(_) => {
                        cut.release();
                        self.inner.forget_left(&lease);
                    }
                    // Keep the cut pending if the lease cannot be observed.
                    Err(_) => {}
                }
            }
        }
        Ok(attempt?)
    }

    /// Compose the storage's one retained writer into the runs that start from
    /// here on (T16). Inactive until the joined runtime is admitted.
    pub(crate) fn retain_in(&self, storage: SqliteStorage) {
        self.inner.retain_through(retainer(storage));
    }

    /// Runs with possible output loss at shutdown, including collectors that
    /// have already returned after stopping at a time limit.
    pub(crate) fn open_collected_runs(&self) -> Vec<String> {
        // Take the registrations first. A worker removed during the scan
        // must already have recorded that its output reading expired.
        let retained = self.inner.retained_runs();
        let mut runs = self.inner.timed_out_output();
        runs.extend(
            retained
                .into_iter()
                .filter(|(_, collector)| collector.output_may_be_lost_at_cutoff())
                .map(|(lease, _)| lease.run),
        );
        runs.into_iter().collect()
    }
    pub(crate) fn ask_controls(&self, controls: Arc<crate::joined_controls::Controls>) {
        self.inner.ask_controls(controls);
    }

    /// Every local start from here on is held to `disk` before its claim (R85).
    /// Inactive: nothing in production calls it.
    #[allow(
        dead_code,
        reason = "inactive until a composition owns the paths and the probe"
    )]
    pub(crate) fn ask_disk(&self, disk: Arc<admission::DiskAdmission>) {
        self.inner.ask_disk(disk);
    }

    /// Every start from here on asks `switch` under the claim gate (R44).
    pub(crate) fn ask_switch(&self, switch: Arc<dyn SavedDispatch>) {
        self.inner.ask_switch(switch);
    }
    /// Arm the holds of #1591 on this lifecycle's coordinator (E925).
    #[cfg(feature = "joined-cut-barrier")]
    pub(crate) fn arm_joined_cuts(
        &self,
        before_merge_warning: Option<coordinator::JoinedCut>,
        before_merge_git: Option<coordinator::JoinedCut>,
        before_cancel_gate: Option<coordinator::JoinedCut>,
    ) {
        self.inner
            .arm_joined_cuts(before_merge_warning, before_merge_git, before_cancel_gate);
    }
    /// Record the warning of every worktree merge through `markers`.
    pub(crate) fn mark_merges(&self, markers: Arc<dyn MergeMarkers>) {
        self.inner.mark_merges(markers);
    }
    /// Serve stored receipts from `storage` past its writer's drain cutoff.
    pub(crate) fn receipts_from(&self, storage: Arc<dyn Receipts>) {
        self.inner.receipts_from(storage);
    }
    /// The maintenance timer's expiry: this runtime's pass, close and settlement
    /// over the one expiry writer of its authority, which opens once. Inactive:
    /// nothing in production calls it.
    pub(crate) async fn timer_expiry(
        &self,
        storage: Arc<SqliteStorage>,
        stop: CancellationToken,
    ) -> orch_core::store::Result<TimerExpiry> {
        let authority = self.inner.authority().ok_or(StoreError::StaleEpoch)?;
        let writer = authority.open_expiry(storage).await?;
        Ok(self.inner.timer_expiry(writer, stop))
    }
    /// Inactive R38 entry, admitted as `cancel_unleased` is: parked finishes
    /// settle first and no dispatch is admitted until the writer replies.
    pub(crate) async fn pause_goal(
        &self,
        request: pause::Request,
    ) -> Result<pause::Outcome, cancel::Error> {
        let Some(hold) = self.hold_pause().await? else {
            return Ok(pause::Outcome::RecoveryPending);
        };
        Ok(self
            .pause
            .apply_owned(
                hold,
                request,
                self.inner.retained_runs(),
                self.inner.pause_retirement(),
            )
            .await?)
    }

    async fn hold_pause(&self) -> Result<Option<impl Send + 'static>, cancel::Error> {
        let gate = match self.inner.admit_transition().await {
            Ok(Ok(gate)) => gate,
            Ok(Err(_)) => return Ok(None),
            Err(error) => return Err(cancel::Error::Admission(error.into())),
        };
        let releasing = self.inner.hold_release().await?;
        Ok(Some((gate, releasing)))
    }

    /// The same R38 pause with the joined owner's authenticated request and
    /// optional revision and canonical key. A false replay flag is applied.
    /// A stored reply is answered before the barrier, as a cancel's is: the
    /// barrier recovers nothing for a caller that lost a committed pause's
    /// answer, and a fresh pause waits for recovery as before.
    pub(crate) async fn pause_joined_goal(
        &self,
        caller: Caller,
        goal: String,
        expected: Option<orch_core::store::Revision>,
        key: Option<(String, String)>,
    ) -> Result<super::pause::JoinedAnswer, crate::NativeReadError> {
        let order = pause::Order::joined(caller, goal, expected, key);
        if let Some(outcome) = self.pause.answered(&order).await? {
            return joined_answer(outcome);
        }
        let Some(hold) = self
            .hold_pause()
            .await
            .map_err(|_| crate::NativeReadError::Stopping)?
        else {
            return Ok(Err(orch_domain::DomainError::Other(
                "goal pause is waiting for recovery".into(),
            )));
        };
        let result = self
            .pause
            .apply_order_owned(
                hold,
                order,
                self.inner.retained_runs(),
                self.inner.pause_retirement(),
            )
            .await;
        Ok(match result {
            Ok(outcome) => joined_answer(outcome)?,
            Err(StoreError::Backend(orch_core::Error::Domain(
                orch_domain::DomainError::GoalNotFound(id),
            ))) => Err(orch_domain::DomainError::GoalNotFound(id)),
            Err(error) => return Err(error.into()),
        })
    }

    pub(crate) async fn switch_gate(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.inner.switch_gate().await
    }

    /// The serial claim gate alone, for tests that hold or contend it.
    #[cfg(test)]
    pub(super) async fn admit_claim(
        &self,
    ) -> Result<
        std::result::Result<tokio::sync::OwnedMutexGuard<()>, coordinator::Blocked>,
        coordinator::Error,
    > {
        self.inner.admit_claim().await
    }
    /// The claim gate, for a test that holds a start behind it.
    #[cfg(test)]
    pub(crate) async fn hold_claim_gate(&self) -> tokio::sync::OwnedMutexGuard<()> {
        match self.inner.admit_claim().await {
            Ok(Ok(gate)) => gate,
            _ => panic!("the claim gate refused"),
        }
    }
    /// The serial claim gate for the outbound path's claim of `task`; see the
    /// coordinator's `admit_task_claim_unless`.
    pub(super) async fn admit_task_claim_unless<T>(
        &self,
        task: &str,
        answered: impl std::future::Future<Output = Option<T>>,
    ) -> Result<std::result::Result<coordinator::AtGate<T>, coordinator::Blocked>, coordinator::Error>
    {
        self.inner.admit_task_claim_unless(task, answered).await
    }
    /// [`Self::admit_task_claim_unless`] with nothing to answer.
    #[cfg(test)]
    pub(super) async fn admit_task_claim(
        &self,
        task: &str,
    ) -> Result<
        std::result::Result<tokio::sync::OwnedMutexGuard<()>, coordinator::Blocked>,
        coordinator::Error,
    > {
        self.inner.admit_task_claim(task).await
    }
    /// Runs `start`, telling `pending` the first time it waits for the claim
    /// gate on either route.
    #[cfg(test)]
    pub(crate) async fn observing_gate_wait<F: std::future::Future>(
        pending: tokio::sync::oneshot::Sender<()>,
        start: F,
    ) -> F::Output {
        coordinator::WORKER_GATE_PENDING
            .scope(std::cell::Cell::new(Some(pending)), start)
            .await
    }
    /// See the coordinator's `fail_admission`.
    #[cfg(test)]
    pub(crate) fn fail_admission(&self) {
        self.inner.fail_admission();
    }
    /// See the coordinator's `hold_claims`.
    #[cfg(test)]
    pub(crate) fn hold_claims(&self, held: bool) {
        self.inner.hold_claims(held);
    }
    /// The saved switch for the outbound path; see the coordinator's
    /// `switch_refusal`.
    pub(crate) async fn switch_refusal(
        &self,
        origin: crate::joined_controls::Origin,
    ) -> Option<crate::joined_controls::Refusal> {
        self.inner.switch_refusal(origin).await
    }
    /// What this lifecycle supervises for `task` right now: none before its
    /// child is released, once a cancel has been asked, after the child is
    /// reaped, and always for a child this lifecycle did not launch.
    pub(crate) fn supervision(&self, task: &str) -> Option<Supervision> {
        self.inner.supervision(task)
    }
    pub(crate) fn live_events(
        &self,
        task: &str,
        run: &str,
    ) -> Vec<orch_core::store::events::SequencedEvent> {
        self.inner.live_events(task, run)
    }
    /// Read the two finish diagnostics without joining or draining work.
    pub(crate) async fn finish_report(&self) -> (usize, bool) {
        let report = self.inner.finish_report().await;
        (report.unspooled, report.counter_exhausted)
    }

    #[cfg(test)]
    pub(crate) async fn lock_finish_exhaustion(&self) -> tokio::sync::MappedMutexGuard<'_, bool> {
        self.inner.lock_finish_exhaustion().await
    }

    pub(crate) async fn drain(&self) -> Report {
        Report(self.inner.drain().await, vec![], vec![], vec![], vec![])
    }
    pub(crate) async fn shutdown(&self) -> Report {
        Report(self.inner.shutdown().await, vec![], vec![], vec![], vec![])
    }
    pub(crate) async fn take_errors(&self) -> Vec<Completion> {
        self.inner
            .take_results()
            .await
            .into_iter()
            .map(Completion)
            .collect()
    }
}

pub(super) struct Prepared {
    pub prompt: String,
    pub system_prompt: Option<String>,
    pub config: AgentConfig,
    pub mail: Vec<Record>,
}
async fn rows(view: &dyn ReadSnapshot, filter: Filter) -> Result<Vec<Record>, StoreError> {
    let mut request = PageRequest::default();
    let mut result = Vec::new();
    loop {
        let page = view.list(&filter, &request).await?;
        result.extend(page.items);
        match page.next_cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => return Ok(result),
        }
    }
}

/// Called after the owned claim freshly binds task and agent, before the held
/// child exists. Reads never acknowledge mail or reconstruct process authority.
pub(super) async fn prepare(
    deps: &Dependencies,
    claimed: &super::coordinator::preparing::Claimed<'_>,
    task: &Task,
    agent: &Agent,
    workspace: &str,
    agents: &[Agent],
) -> Result<Prepared, super::start::StartError> {
    let mirror = super::super::dispatch::mirror_peer(task).is_some();
    // A mirror reads nothing of this project: no context, mail, goal or
    // history, and no eco mode.
    let Some(normal) = deps.normal.as_ref().filter(|_| !mirror) else {
        let (prompt, system_prompt) = super::super::dispatch::render_local_prompt(
            deps.templates.as_ref(),
            deps.skills.as_ref(),
            task,
            agent,
            &deps.config,
            workspace,
            agents,
        )
        .await?;
        return Ok(Prepared {
            prompt,
            system_prompt,
            config: if deps.normal.is_some() {
                AgentConfig {
                    prompt_mode: agent.config.prompt_mode,
                    ..effective_agent_config(agent, &deps.config)
                }
            } else {
                agent.config.clone()
            },
            mail: vec![],
        });
    };
    let mut config = deps.config.clone();
    // Match the existing normal prompt path: capture the current project mode
    // once; other runtime settings retain the startup/refresh snapshot.
    config.defaults.agent.prompt_mode = normal.config.read().await?.defaults.agent.prompt_mode;
    let effective = effective_agent_config(agent, &config);
    if effective.prompt_mode == Some(PromptMode::Eco) {
        crate::prompt_mode::check_agent_candidate(&config, &agent.id, &agent.name, &effective)?;
    }
    let view = claimed.snapshot("prompt").await?;
    // Observed after the open, which can have waited: nothing that expired
    // during the wait is put in the prompt (#935).
    let now = deps.clock.now_ms();
    let mut context = indexmap::IndexMap::new();
    for row in rows(view.as_ref(), Filter::Context { live_at: None }).await? {
        if let Entity::Context(entry) = row.entity {
            let live = match &entry.expires_at {
                Some(at) => orch_core::clock::epoch_ms_from_iso(at).is_some_and(|at| at > now),
                None => true,
            };
            if live {
                context.insert(entry.key, entry.value);
            }
        }
    }
    context.sort_keys();
    let mail = rows(
        view.as_ref(),
        Filter::PendingMessages {
            recipient: agent.id.clone(),
            now: orch_core::clock::iso_from_epoch_ms(now),
        },
    )
    .await?;
    let messages = mail
        .iter()
        .filter_map(|r| {
            if let Entity::Message(m) = &r.entity {
                Some(m.as_ref().clone())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    let goal = if let Some(id) = &task.goal_id {
        match view.get(EntityKind::Goal, id).await? {
            Some(Record {
                entity: Entity::Goal(goal),
                ..
            }) => {
                let linked = rows(
                    view.as_ref(),
                    Filter::Tasks {
                        status: None,
                        goal: Some(id.clone()),
                    },
                )
                .await?
                .into_iter()
                .filter_map(|r| {
                    if let Entity::Task(t) = r.entity {
                        Some(*t)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
                Some(GoalContext {
                    id: goal.id.clone(),
                    title: goal.title,
                    description: goal.description,
                    status: goal.status,
                    progress: context.get(&format!("{}-progress", goal.id)).cloned(),
                    task_names: linked
                        .iter()
                        .map(|t| format!("[{}] {}", t.status, t.title))
                        .collect(),
                    task_rows: linked
                        .into_iter()
                        .map(|t| GoalTaskRow {
                            id: t.id,
                            status: t.status,
                            title: t.title,
                        })
                        .collect(),
                })
            }
            _ => None,
        }
    } else {
        None
    };
    let retry_context = if task.attempts > 1 {
        retry_context(view.as_ref(), &task.id).await?
    } else {
        None
    };
    drop(view);
    let options = BuildPromptOptions {
        all_agents: agents,
        retry_context,
        shared_context: Some(&context),
        feedback: task.feedback.clone(),
        messages: &messages,
        goal,
    };
    let prompt_context = if effective.prompt_mode == Some(PromptMode::Eco) {
        build_eco_prompt_context(task, agent, task.attempts, workspace, &config, options)
    } else {
        build_prompt_context(task, agent, task.attempts, workspace, &config, options)
    };
    let skills = deps
        .skills
        .load_skills(agent.config.skills.as_deref().unwrap_or_default())
        .await?;
    let prompt = render_prompt(
        deps.templates.as_ref(),
        config.prompt.as_ref(),
        &prompt_context,
        Some(&skills),
    )
    .await?;
    Ok(Prepared {
        prompt: prompt.prompt,
        system_prompt: prompt.system_prompt,
        config: effective,
        mail,
    })
}

async fn retry_context(
    view: &dyn ReadSnapshot,
    task: &str,
) -> orch_core::store::Result<Option<RetryContext>> {
    let mut failed = rows(
        view,
        Filter::Runs {
            task: Some(task.to_owned()),
            agent: None,
            finished_since: None,
        },
    )
    .await?
    .into_iter()
    .filter_map(|record| match record.entity {
        Entity::Run(run) if run.status == RunStatus::Failed => Some(run),
        _ => None,
    })
    .collect::<Vec<_>>();
    failed.sort_by(|a, b| {
        b.finished_at
            .as_deref()
            .unwrap_or("")
            .cmp(a.finished_at.as_deref().unwrap_or(""))
    });
    let Some(run) = failed.into_iter().next() else {
        return Ok(None);
    };

    let output = view
        .read_events_tail(&run.id, 50)
        .await?
        .into_iter()
        .filter(|row| {
            matches!(
                row.event.event_type,
                orch_domain::RunEventType::AgentOutput | orch_domain::RunEventType::Error
            )
        })
        .map(|row| match row.event.data {
            serde_json::Value::String(text) => text,
            value => value.to_string(),
        })
        .collect::<Vec<_>>()
        .join("\n");

    // Even a draining collector needs a lease naming this run to append. Read
    // the fence and the tail in the same snapshot, so a release cannot vouch
    // for a tail read before the last append. New claims allocate new run IDs.
    let stable = view
        .read_leases()
        .await
        .is_ok_and(|leases| leases.iter().all(|lease| lease.run != run.id));
    Ok(Some(RetryContext {
        previous_error: run.error.unwrap_or_else(|| "Unknown error".into()),
        previous_output: output,
        source_run_id: stable.then_some(run.id),
    }))
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use crate::orchestrator::lifecycle_v2::finish::synthetic_sqlite;
    use orch_core::store::{
        Principal, StorageExt, events::SequencedEvent, leases::ClaimedRunOutcome,
    };
    use orch_domain::{RunEvent, RunEventType};
    use orch_infra::template::eco::retry_preview;

    const TASK: &str = "tsk_test1";

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn event(seq: u64, event_type: RunEventType, data: serde_json::Value) -> SequencedEvent {
        SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: "2026-01-01T00:00:00.000Z".into(),
                event_type,
                data,
            },
        }
    }

    async fn failed_run(
        sql: &SqliteStorage,
        id: &'static str,
        finished_at: &'static str,
        events: Vec<SequencedEvent>,
        release: bool,
    ) -> Lease {
        sql.transaction(caller(), Lane::Claims, move |unit| {
            let mut run = orch_core::test_support::make_run();
            run.id = id.into();
            run.status = RunStatus::Failed;
            run.finished_at = Some(finished_at.into());
            run.error = Some(format!("failure from {id}"));
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("synthetic run should get its lease");
            };
            unit.append_events(&lease.run, &lease.lineage, lease.epoch, &events)?;
            if release {
                unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            }
            Ok(lease)
        })
        .await
        .expect("seed failed run and output")
    }

    async fn read_retry(sql: &SqliteStorage) -> Option<RetryContext> {
        let view = sql.read(caller()).await.expect("read synthetic snapshot");
        retry_context(view.as_ref(), TASK)
            .await
            .expect("read retry evidence")
    }

    async fn append_late(
        sql: &SqliteStorage,
        lease: Lease,
        seq: u64,
    ) -> orch_core::store::Result<()> {
        sql.transaction(caller(), Lane::Events, move |unit| {
            let event = event(seq, RunEventType::AgentOutput, "late output".into());
            unit.append_events(&lease.run, &lease.lineage, lease.epoch, &[event])?;
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn stable_retry_names_the_run_that_supplied_the_last_fifty_events() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let line = "stable output ".repeat(16);
        let mut events = (1..=50)
            .map(|seq| {
                event(
                    seq,
                    RunEventType::AgentOutput,
                    format!("{seq}: {line}").into(),
                )
            })
            .collect::<Vec<_>>();
        events.push(event(51, RunEventType::ToolCall, "excluded tool".into()));
        events.push(event(
            52,
            RunEventType::Error,
            serde_json::json!({"code": 1}),
        ));
        let lease = failed_run(&sql, "run_stable", "2026-01-01T00:01:00.000Z", events, true).await;

        assert!(matches!(
            append_late(&sql, lease, 53).await,
            Err(StoreError::StaleEpoch)
        ));
        let retry = read_retry(&sql).await.expect("failed run exists");
        let expected = (3..=50)
            .map(|seq| format!("{seq}: {line}"))
            .chain([r#"{"code":1}"#.to_owned()])
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(retry.previous_output, expected);
        assert_eq!(retry.previous_error, "failure from run_stable");
        let preview = retry_preview(&retry);
        assert!(preview.clipped);
        assert_eq!(preview.source_run_id.as_deref(), Some("run_stable"));
        sql.close().await.expect("close synthetic storage");
    }

    #[tokio::test]
    async fn failed_run_with_a_live_lease_keeps_full_output() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        let output = "draining output ".repeat(1024);
        let lease = failed_run(
            &sql,
            "run_draining",
            "2026-01-01T00:01:00.000Z",
            vec![event(1, RunEventType::AgentOutput, output.clone().into())],
            false,
        )
        .await;

        let retry = read_retry(&sql).await.expect("failed run exists");
        append_late(&sql, lease, 2)
            .await
            .expect("collector can still append");
        let preview = retry_preview(&retry);
        assert_eq!(preview.source_run_id, None);
        assert!(!preview.clipped);
        assert_eq!(preview.output, output);
        assert_eq!(
            read_retry(&sql)
                .await
                .expect("failed run exists")
                .previous_output,
            format!("{output}\nlate output")
        );
        sql.close().await.expect("close synthetic storage");
    }

    #[tokio::test]
    async fn retry_source_and_output_both_come_from_the_latest_failure() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        for (id, at, output) in [
            ("run_latest", "2026-01-01T00:02:00.000Z", "latest output"),
            ("run_older", "2026-01-01T00:01:00.000Z", "older output"),
        ] {
            failed_run(
                &sql,
                id,
                at,
                vec![event(1, RunEventType::AgentOutput, output.into())],
                true,
            )
            .await;
        }

        sql.transaction(caller(), Lane::Claims, |unit| {
            let mut run = orch_core::test_support::make_run();
            run.id = "run_preparing_retry".into();
            assert!(matches!(
                unit.allocate_claimed_run(run, 0)?,
                ClaimedRunOutcome::Granted { .. }
            ));
            Ok(())
        })
        .await
        .expect("claim a fresh run for the same task");

        let retry = read_retry(&sql).await.expect("failed run exists");
        assert_eq!(retry.source_run_id.as_deref(), Some("run_latest"));
        assert_eq!(retry.previous_output, "latest output");
        assert_eq!(retry.previous_error, "failure from run_latest");
        sql.close().await.expect("close synthetic storage");
    }

    #[tokio::test]
    async fn retry_without_a_failed_run_has_no_source() {
        let (_root, _data, sql, _) = synthetic_sqlite();
        assert!(read_retry(&sql).await.is_none());
        sql.close().await.expect("close synthetic storage");
    }
}

/// Invocation-only defaults; definitions and stored agent configuration stay intact.
pub(crate) fn effective_agent_config(agent: &Agent, config: &OrchestratorConfig) -> AgentConfig {
    let mut effective = agent.config.clone();
    effective
        .max_turns
        .get_or_insert(config.defaults.agent.max_turns);
    effective
        .timeout_ms
        .get_or_insert(config.defaults.agent.timeout_ms);
    effective
        .stall_timeout_ms
        .get_or_insert(config.defaults.agent.stall_timeout_ms);
    effective
        .workspace_mode
        .get_or_insert(config.defaults.agent.workspace_mode);
    effective
        .approval_policy
        .get_or_insert(config.defaults.agent.approval_policy);
    effective
        .prompt_mode
        .get_or_insert(config.defaults.agent.prompt_mode);
    effective
}

/// The exact messages one acknowledgment staged, before and after.
struct Acknowledgment {
    caller: orch_core::store::Caller,
    staged: std::sync::Mutex<Option<Vec<(Record, Record)>>>,
}

#[async_trait::async_trait]
impl CommitEvidence for Acknowledgment {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let Some(staged) = self
            .staged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return Ok(false);
        };
        // One unit: every row is as written, or every row is as it was. A unit
        // that delivered nothing has nothing to lose.
        let (mut written, mut untouched) = (0, 0);
        for (before, after) in &staged {
            let actual = view.get(EntityKind::Message, after.entity.id()).await?;
            written += usize::from(actual.as_ref() == Some(after));
            untouched += usize::from(actual.as_ref() == Some(before));
        }
        if written == staged.len() {
            Ok(true)
        } else if untouched == staged.len() {
            Ok(false)
        } else {
            Err(StoreError::StaleEpoch)
        }
    }
}

/// Only the owner of a confirmed released launch acknowledges the exact prompt
/// snapshot. A replaced message or a later arrival belongs to another prompt.
/// One daemon-owned write, ordered with the stop of a bound runtime (#935): a
/// busy writer is waited for, and the unit is never submitted twice, so it never
/// turns into permission to launch another child.
pub(super) async fn acknowledge(
    deps: &Dependencies,
    run: &Record,
    lease: &orch_core::store::leases::Lease,
    mail: Vec<Record>,
    authority: Option<&Authority>,
) -> Result<(), RenewError> {
    if mail.is_empty() {
        return Ok(());
    }
    let now = deps.clock.now_iso();
    let run = run.clone();
    let task_id = lease.task.clone();
    let agent_id = lease.agent.clone();
    let lease = lease.clone();
    let evidence = Arc::new(Acknowledgment {
        caller: deps.caller.clone(),
        staged: Default::default(),
    });
    let stage = evidence.clone();
    let work = Box::new(move |unit: &mut dyn UnitOfWork| {
        let delivered = deliver_mail(unit, &run, &lease, mail, &now)?;
        *stage.staged.lock().unwrap_or_else(|e| e.into_inner()) = Some(delivered);
        Ok(())
    });
    let caller = deps.caller.clone();
    match authority {
        Some(authority) => {
            authority
                .fenced_owned(
                    deps.storage.as_ref(),
                    caller,
                    Lane::Entities,
                    work,
                    evidence.clone(),
                )
                .await?
        }
        None => {
            deps.storage
                .write_daemon_owned(caller, Lane::Entities, work, evidence.clone())
                .await?
        }
    }
    let delivered = evidence
        .staged
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .unwrap_or_default();
    for (_, written) in delivered {
        deps.events
            .emit(orch_domain::OrchestratorEvent::MessageDelivered {
                message_id: written.entity.id().to_owned(),
                to_agent_id: agent_id.clone(),
                task_id: task_id.clone(),
            });
    }
    Ok(())
}

fn deliver_mail(
    unit: &mut dyn UnitOfWork,
    run: &Record,
    lease: &orch_core::store::leases::Lease,
    mail: Vec<Record>,
    now: &str,
) -> orch_core::store::Result<Vec<(Record, Record)>> {
    let Entity::Run(observed) = &run.entity else {
        return Err(StoreError::StaleEpoch);
    };
    if observed.id != lease.run
        || observed.task_id != lease.task
        || observed.agent_id != lease.agent
        || observed.status != orch_domain::RunStatus::Running
    {
        return Err(StoreError::StaleEpoch);
    }
    let attempt = observed.attempt;
    if unit.get(EntityKind::Run, &lease.run)?.as_ref() != Some(run)
        || unit
            .get_lease(&lease.task)?
            .as_ref()
            .is_none_or(|current| !super::start::same_lease(current, lease))
        || !matches!(unit.get(EntityKind::Task, &lease.task)?, Some(Record {entity:Entity::Task(task),..})
                if task.status == orch_domain::TaskStatus::InProgress && task.attempts == attempt)
        || !matches!(unit.get(EntityKind::Agent, &lease.agent)?, Some(Record {entity:Entity::Agent(agent),..})
                if agent.current_task.as_deref() == Some(lease.task.as_str()))
    {
        return Err(StoreError::StaleEpoch);
    }
    let mut delivered = Vec::new();
    for expected in mail {
        let Entity::Message(mut message) = expected.entity.clone() else {
            return Err(StoreError::Unrepresentable);
        };
        if message.status != orch_domain::MessageStatus::Pending
            || message.to_agent_id.as_deref() != Some(lease.agent.as_str())
            || message
                .expires_at
                .as_ref()
                .is_some_and(|at| at.as_str() < now)
            || unit.get(EntityKind::Message, &message.id)?.as_ref() != Some(&expected)
        {
            continue;
        }
        message.status = orch_domain::MessageStatus::Delivered;
        message.delivered_at = Some(now.to_owned());
        let written = unit.update(Entity::Message(message), expected.revision)?;
        delivered.push((expected, written));
    }
    Ok(delivered)
}

#[cfg(test)]
mod reassignment_mail_tests {
    use super::*;
    use crate::container::diagnostic_fixture::Fixture;
    use orch_core::store::StorageExt;

    #[tokio::test]
    async fn v26_retry_mail_remote_delivers_only_original_captured_mail_in_both_orders() {
        for assign_first in [false, true] {
            let fixture = Fixture::new("memory").await;
            let storage = fixture.storage.as_ref();
            let record = super::super::finish::disposal_test_record(storage).await;
            let caller = Caller {
                project: record.project,
                principal: orch_core::store::Principal::Owner {
                    identity: "daemon".into(),
                },
            };
            storage
                .transaction(caller, Lane::Entities, move |unit| {
                    let now = "2026-01-01T00:00:00.000Z";
                    let run = unit.get(EntityKind::Run, "run")?.expect("original run");
                    let lease = unit.get_lease("task")?.expect("original lease");
                    let mut create = |id: &str, recipient: &str| {
                        unit.create(Entity::Message(Box::new(orch_domain::Message {
                            id: id.into(),
                            channel: orch_domain::MessageChannel::Direct,
                            from_agent_id: "sender".into(),
                            to_agent_id: Some(recipient.into()),
                            subject: "synthetic".into(),
                            body: "synthetic".into(),
                            created_at: now.into(),
                            expires_at: None,
                            status: orch_domain::MessageStatus::Pending,
                            delivered_at: None,
                            team_id: None,
                            reply_to: None,
                        })))
                    };
                    let captured = create("captured", "agent")?;
                    let other = create("other", "replacement")?;
                    let arrival = create("arrival", "agent")?;
                    let assign = |unit: &mut dyn UnitOfWork| {
                        let row = unit.get(EntityKind::Task, "task")?.expect("claimed task");
                        let Entity::Task(mut task) = row.entity else {
                            panic!("expected task");
                        };
                        task.assignee = Some("replacement".into());
                        unit.update(Entity::Task(task), row.revision)
                    };
                    if assign_first {
                        assign(unit)?;
                    }
                    let changed = deliver_mail(
                        unit,
                        &run,
                        &lease,
                        vec![captured.clone(), other.clone()],
                        now,
                    )?;
                    assert_eq!(changed.len(), 1);
                    assert_eq!(changed[0].0, captured);
                    assert!(matches!(&changed[0].1.entity, Entity::Message(msg)
                    if msg.status == orch_domain::MessageStatus::Delivered));
                    if !assign_first {
                        assign(unit)?;
                    }
                    assert_eq!(unit.get(EntityKind::Message, "other")?, Some(other));
                    assert_eq!(unit.get(EntityKind::Message, "arrival")?, Some(arrival));
                    assert!(deliver_mail(unit, &run, &lease, vec![captured], now)?.is_empty());
                    Ok(())
                })
                .await
                .expect("deliver original captured mail across reassignment");
        }
    }

    #[tokio::test]
    async fn v26_retry_mail_remote_separately_committed_assignment_keeps_the_recipient() {
        for assign_first in [false, true] {
            let fixture = Fixture::new("sqlite").await;
            let storage = fixture.storage.as_ref();
            let record = super::super::finish::disposal_test_record(storage).await;
            let caller = Caller {
                project: record.project,
                principal: orch_core::store::Principal::Owner {
                    identity: "daemon".into(),
                },
            };
            let now = "2026-01-01T00:00:00.000Z";
            let (run, lease, captured, other) = storage
                .transaction(caller.clone(), Lane::Entities, move |unit| {
                    let run = unit.get(EntityKind::Run, "run")?.expect("original run");
                    let lease = unit.get_lease("task")?.expect("original lease");
                    let mut create = |id: &str, recipient: &str| {
                        unit.create(Entity::Message(Box::new(orch_domain::Message {
                            id: id.into(),
                            channel: orch_domain::MessageChannel::Direct,
                            from_agent_id: "sender".into(),
                            to_agent_id: Some(recipient.into()),
                            subject: "synthetic".into(),
                            body: "synthetic".into(),
                            created_at: now.into(),
                            expires_at: None,
                            status: orch_domain::MessageStatus::Pending,
                            delivered_at: None,
                            team_id: None,
                            reply_to: None,
                        })))
                    };
                    let captured = create("captured", "agent")?;
                    let other = create("other", "replacement")?;
                    Ok((run, lease, captured, other))
                })
                .await
                .expect("commit captured mail");
            let assign = async || {
                storage
                    .transaction(caller.clone(), Lane::Entities, |unit| {
                        let row = unit.get(EntityKind::Task, "task")?.expect("claimed task");
                        let Entity::Task(mut task) = row.entity else {
                            panic!("expected task");
                        };
                        task.assignee = Some("replacement".into());
                        unit.update(Entity::Task(task), row.revision)
                    })
                    .await
                    .expect("commit reassignment");
            };
            let deliver = async |mail: Vec<Record>| {
                let (run, lease) = (run.clone(), lease.clone());
                storage
                    .transaction(caller.clone(), Lane::Entities, move |unit| {
                        deliver_mail(unit, &run, &lease, mail, now)
                    })
                    .await
                    .expect("acknowledge the launch's mail")
            };

            if assign_first {
                assign().await;
            }
            let changed = deliver(vec![captured.clone(), other.clone()]).await;
            if !assign_first {
                assign().await;
            }

            assert_eq!(changed.len(), 1);
            assert!(deliver(vec![captured]).await.is_empty());
            let view = storage.read(caller.clone()).await.expect("snapshot");
            let Entity::Message(message) = view
                .get(EntityKind::Message, "captured")
                .await
                .expect("read message")
                .expect("captured message")
                .entity
            else {
                panic!("expected message");
            };
            assert_eq!(
                (
                    message.to_agent_id.as_deref(),
                    message.status,
                    message.delivered_at.as_deref()
                ),
                (
                    Some("agent"),
                    orch_domain::MessageStatus::Delivered,
                    Some(now)
                )
            );
            assert_eq!(
                view.get(EntityKind::Message, "other")
                    .await
                    .expect("read message"),
                Some(other)
            );
            drop(view);
            fixture
                .sqlite
                .as_ref()
                .expect("SQLite fixture")
                .close()
                .await
                .expect("close SQLite");
        }
    }
}

#[cfg(test)]
pub(super) mod recovery_fixture {
    use super::*;
    pub(in crate::orchestrator::lifecycle_v2) use orch_infra::sqlite::{
        ConnectionRole, SqliteStorage, Synchronous, open_connection,
        test_support::{CommitControl, OfflineDatabase},
    };
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{
            StorageOptions,
            test_support::{CommitFault, open},
        },
        storage::v2::FileStorage,
    };
    use std::path::Path;

    struct RefuseUntilSealed {
        inner: RetainedClaim,
        sealed: bool,
    }

    #[async_trait::async_trait]
    impl ClaimCustody for RefuseUntilSealed {
        fn number(&mut self) -> Option<u64> {
            self.inner.number()
        }

        fn submit(&mut self, fragment: Handover) -> Result<(), Box<Refused>> {
            if !self.sealed {
                return Err(Box::new(Refused {
                    error: StoreError::Backend(orch_core::Error::other(
                        "fixture refuses handover before settlement",
                    )),
                    fragment,
                }));
            }
            self.inner.submit(fragment)
        }

        fn seal(&mut self) -> orch_core::store::Result<()> {
            self.inner.seal()?;
            self.sealed = true;
            Ok(())
        }

        async fn settled(&mut self) -> orch_core::store::Result<()> {
            self.inner.settled().await
        }
    }

    /// Keep early handovers in the collector while leaving the original
    /// SQLite custody owner in charge of numbering and final settlement.
    pub(in crate::orchestrator::lifecycle_v2) fn retain_until_sealed(
        storage: SqliteStorage,
    ) -> coordinator::Retainer {
        let budget = CustodyBudget::default();
        Arc::new(move |caller, lease, high| {
            let owner = storage.custody_owner().expect("open fixture custody");
            let custody = RefuseUntilSealed {
                inner: RetainedClaim {
                    claim: owner.claim(caller, lease, high)?,
                    project: caller.project.clone(),
                    lease: lease.clone(),
                },
                sealed: false,
            };
            Ok(Collector::retaining(
                CustodyInventory::new(caller, lease, &budget, high, Box::new(custody)),
                high,
            ))
        })
    }

    pub(in crate::orchestrator::lifecycle_v2) fn data(path: &Path) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                path,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic".into(),
                },
            )
            .unwrap(),
        )
    }

    /// One ready pair under the file lifecycle for a start-registration proof.
    pub(in crate::orchestrator::lifecycle_v2) async fn registration_fixture() -> (
        tempfile::TempDir,
        crate::container::assembly::FileInactive,
        Caller,
        coordinator::Dispatch,
    ) {
        use crate::container::{
            EngineSeams,
            assembly::{ElapsedSeam, build_file_native},
        };
        use orch_core::{
            store::{Principal, StorageExt},
            test_support::{assert_hermetic, make_agent, make_task},
        };
        use orch_infra::process::EnvSnapshot;
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("invented project");
        let path = root.path();
        assert_hermetic(path);
        std::fs::create_dir(path.join(".orchestry")).expect("project marker");
        let bash = path.join("bash");
        std::fs::write(&bash, b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").expect("fake shell");
        std::fs::set_permissions(&bash, std::fs::Permissions::from_mode(0o700))
            .expect("executable fake shell");
        let image = path.join("held-image");
        crate::container::held_image::place(&image);
        let data = data(&path.join("data"));
        let caller = Caller {
            project: "retiring-start".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        };
        let owner = build_file_native(
            path.to_path_buf(),
            data,
            caller.clone(),
            image,
            EnvSnapshot {
                base: vec![("HOME".into(), path.into()), ("PATH".into(), path.into())],
                forced: Vec::new(),
            },
            EngineSeams {
                global_config_path: Some(path.join("global.yml")),
                claude_prompt_directory: Some(path.join("claude-prompts")),
                ..EngineSeams::default()
            },
            ElapsedSeam::default(),
            None,
        )
        .await
        .expect("invented file lifecycle");
        let mut agent = make_agent();
        agent.config.command = Some("printf finished".into());
        let task = orch_domain::Task {
            workspace_mode: Some(orch_domain::WorkspaceMode::Shared),
            assignee: Some(agent.id.clone()),
            ..make_task()
        };
        let request = coordinator::Dispatch {
            task: task.id.clone(),
            agent: agent.id.clone(),
            key: "old-start-fixture-key".into(),
            explicit: false,
        };
        owner
            .storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Agent(Box::new(agent)))?;
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .expect("seed the ready pair");
        (root, owner, caller, request)
    }

    pub(in crate::orchestrator::lifecycle_v2) fn sqlite(
        data: &Arc<DataDir>,
    ) -> (Arc<SqliteStorage>, CommitControl) {
        sqlite_with(data, StorageOptions::default())
    }

    pub(in crate::orchestrator::lifecycle_v2) type OpenSqlite =
        fn(&Arc<DataDir>) -> (Arc<SqliteStorage>, CommitControl);

    /// For a proof of what a busy SQLite writer refuses.
    pub(in crate::orchestrator::lifecycle_v2) fn sqlite_with_production_admission(
        data: &Arc<DataDir>,
    ) -> (Arc<SqliteStorage>, CommitControl) {
        sqlite_with(data, StorageOptions::default().with_production_admission())
    }

    fn sqlite_with(
        data: &Arc<DataDir>,
        options: StorageOptions,
    ) -> (Arc<SqliteStorage>, CommitControl) {
        let (store, controls) = open(data.clone(), options).unwrap();
        (Arc::new(store), controls)
    }

    pub(in crate::orchestrator::lifecycle_v2) fn roll_back_next_commit(control: &CommitControl) {
        control.arm(CommitFault::RolledBackUnknown).unwrap();
    }

    pub(in crate::orchestrator::lifecycle_v2) async fn restore(store: &SqliteStorage) {
        let mut offline = OfflineDatabase::close(store.clone()).await.unwrap();
        tokio::task::spawn_blocking(move || {
            let image = offline.backup().unwrap();
            offline.restore(image).unwrap();
        })
        .await
        .unwrap();
    }

    /// The data lock of a shut-down lifetime, once its workers have let go.
    pub(in crate::orchestrator::lifecycle_v2) async fn reacquired(path: &Path) -> Arc<DataDir> {
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic".into(),
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(data) = DataDir::acquire(path, &holder) {
                    break Arc::new(data);
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("previous storage workers must release their data lock")
    }

    /// One assembled lifetime over `root`, for a test that launches no child,
    /// so the launch environment stays empty.
    pub(in crate::orchestrator::lifecycle_v2) async fn assembled(
        root: &Path,
        data: Arc<DataDir>,
        caller: Caller,
    ) -> crate::container::assembly::Inactive {
        let image = root.join("held-image");
        crate::container::held_image::place(&image);
        crate::container::assembly::build_inactive_sqlite(
            root.into(),
            data,
            caller,
            image,
            orch_infra::process::EnvSnapshot {
                base: vec![],
                forced: vec![],
            },
            crate::container::EngineSeams {
                global_config_path: Some(root.join("global.yml")),
                claude_prompt_directory: Some(root.join("claude-prompts")),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    }

    pub(in crate::orchestrator::lifecycle_v2) async fn file(
        data: &Arc<DataDir>,
        caller: Caller,
    ) -> Authority {
        let storage = Arc::new(FileStorage::native(data).unwrap());
        Authority::begin_file(storage, caller, None).await.unwrap()
    }
}

#[cfg(test)]
mod s3_tail_prune_tests {
    use super::*;
    use crate::container::finish_spool::port::{FinishPolicy, FinishRecord};
    use async_trait::async_trait;
    use orch_core::store::{
        CommitEvidence, Lane, ReadSnapshot, Storage, StorageExt, StoreError, WriteWork,
        finish::RunOutcome, leases::Lease,
    };
    use orch_domain::{RunEvent, RunEventType, RunStatus};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{
        ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
    };
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};
    use tokio::sync::oneshot;

    const WATCHDOG: Duration = Duration::from_secs(15);
    const CUTOFF: i64 = 1_767_225_600_000; // 2026-01-01 UTC
    const MAX_SEQUENCE: u64 = i64::MAX as u64;

    fn holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        }
    }

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: orch_core::store::Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn event(text: &str) -> RunEvent {
        RunEvent {
            timestamp: "2026-01-01T00:00:00.000Z".into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!({ "text": text }),
        }
    }

    /// Real `SqliteStorage` wrapper that pauses delivery of one `write_daemon_owned`
    /// reply AFTER the real SQLite writer has committed the transaction, modelling
    /// a committed tail write whose answer has not yet reached the collector.
    struct GatedWriteStorage {
        inner: Arc<SqliteStorage>,
        gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    }

    impl GatedWriteStorage {
        fn new(
            inner: Arc<SqliteStorage>,
        ) -> (Arc<Self>, oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (committed_tx, committed_rx) = oneshot::channel();
            let (deliver_tx, deliver_rx) = oneshot::channel();
            let wrapper = Arc::new(Self {
                inner,
                gate: Mutex::new(Some((committed_tx, deliver_rx))),
            });
            (wrapper, committed_rx, deliver_tx)
        }
    }

    #[async_trait]
    impl Storage for GatedWriteStorage {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.inner.read(caller).await
        }

        async fn write(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            self.inner.write(caller, lane, work).await
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            let result = self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
            let gate = self.gate.lock().expect("lock write gate").take();
            if let Some((committed_tx, deliver_rx)) = gate {
                let _ = committed_tx.send(());
                let _ = deliver_rx.await;
            }
            result
        }
    }

    async fn setup_fixture() -> (tempfile::TempDir, Arc<DataDir>, Arc<SqliteStorage>, Lease) {
        let root = tempfile::tempdir().expect("create invented tempdir");
        let data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &holder())
                .expect("acquire invented data directory"),
        );
        let storage = Arc::new(
            SqliteStorage::open(data.clone(), StorageOptions::default())
                .expect("open invented sqlite storage"),
        );
        let c = caller();
        let run: orch_domain::Run = serde_json::from_value(serde_json::json!({
            "id":"run_tail", "task_id":"tsk_tail", "agent_id":"agt_tail", "attempt":1,
            "status":"succeeded", "started_at":"2025-01-01T00:00:00Z",
            "finished_at":"2025-01-02T00:00:00Z",
            "workspace_path":"/synthetic", "prompt":"synthetic"
        }))
        .expect("build synthetic run");
        let lease = storage
            .transaction(c.clone(), Lane::Entities, move |unit| {
                let orch_core::store::leases::ClaimedRunOutcome::Granted { lease, .. } =
                    unit.allocate_claimed_run(run, 0)?
                else {
                    panic!("fresh claim must be granted");
                };
                Ok(lease)
            })
            .await
            .expect("grant synthetic lease");
        // Mark the run terminal with an old finished_at while keeping its lease
        // row standing so real prune and tail append both operate on this run.
        {
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open setup connection");
            conn.execute(
                "UPDATE runs SET status='succeeded', finished_at=1735776000000 \
                 WHERE project_id='p' AND id='run_tail'",
                [],
            )
            .expect("mark run prune-eligible");
        }
        (root, data, storage, lease)
    }

    fn read_coverage(data: &DataDir, run: &str) -> (Vec<i64>, Vec<(i64, i64)>) {
        let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open inspection reader");
        let mut events_stmt = conn
            .prepare("SELECT seq FROM run_events WHERE project_id='p' AND run_id=?1 ORDER BY seq")
            .expect("prepare event query");
        let events = events_stmt
            .query_map([run], |row| row.get::<_, i64>(0))
            .expect("query events")
            .collect::<std::result::Result<Vec<_>, _>>()
            .expect("collect events");
        let mut gaps_stmt = conn
            .prepare(
                "SELECT after_seq, dropped FROM run_event_gaps \
                 WHERE project_id='p' AND run_id=?1 ORDER BY after_seq",
            )
            .expect("prepare gap query");
        let gaps = gaps_stmt
            .query_map([run], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
            })
            .expect("query gaps")
            .collect::<std::result::Result<Vec<_>, _>>()
            .expect("collect gaps");
        (events, gaps)
    }

    async fn seed_prefix_1_to_3_with_1_pruned_2_retained_3_gapped(
        data: &DataDir,
        storage: &Arc<SqliteStorage>,
        lease: &Lease,
    ) -> Collector {
        let retain = retainer((**storage).clone());
        let mut collector = retain(&caller(), lease, 0).expect("claim retained collector");
        // Number and settle rows 1 and 2 through the real retained claim.
        assert_eq!(collector.keep(event("one")).expect("keep 1"), Some(1));
        assert_eq!(collector.keep(event("two")).expect("keep 2"), Some(2));
        // Cut and settle so rows 1-2 settle and counted line 3 becomes a confirmed gap.
        let cut = collector.cut();
        assert_eq!(
            collector.keep(event("three-counted")).expect("count 3"),
            None
        );
        collector
            .settle(storage.clone(), &caller(), lease)
            .await
            .expect("settle 1-2 and gap 3");
        // Abandon the release to enter the post-release tail path (Held.numbers).
        cut.give_up();
        assert_eq!(read_coverage(data, &lease.run), (vec![1, 2], vec![(2, 1)]));

        // Prune row 1 so 1 is pruned, 2 is retained, and 3 is already gapped.
        {
            let conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open prune-prefix connection");
            conn.execute(
                "DELETE FROM run_events WHERE project_id='p' AND run_id='run_tail' AND seq=1",
                [],
            )
            .expect("remove row 1");
        }
        assert_eq!(read_coverage(data, &lease.run), (vec![2], vec![(2, 1)]));
        collector
    }

    async fn run_collector_tail_prune_case(
        missing_five: bool,
        confirm_late: bool,
        via_finish: bool,
    ) {
        let (root, data, storage, lease) = setup_fixture().await;
        let mut collector =
            seed_prefix_1_to_3_with_1_pruned_2_retained_3_gapped(&data, &storage, &lease).await;

        // Allocate tail number 4 through Collector::keep (Held.numbers under TailExclusion).
        assert_eq!(collector.keep(event("four")).expect("keep tail 4"), Some(4));

        // Commit row 4 through real Collector::settle or Collector::drain (finish),
        // pausing the reply after the real SQLite COMMIT so 4 is committed and unanswered.
        let (gated_storage, committed_rx, deliver_tx) = GatedWriteStorage::new(storage.clone());
        let settle_task = if via_finish {
            // Move the collector completely out of caller ownership into finish drain,
            // proving no registry snapshot is relied on.
            let mut record = FinishRecord {
                project: caller().project,
                task: lease.task.clone(),
                run: lease.run.clone(),
                agent: lease.agent.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
                outcome: RunOutcome {
                    status: RunStatus::Succeeded,
                    finished_at: "2025-01-02T00:00:00Z".into(),
                    error: None,
                    error_kind: None,
                    tokens: None,
                },
                result: None,
                usage: Default::default(),
                last_event_number: None,
                event_gaps: Vec::new(),
                policy: FinishPolicy {
                    decision: None,
                    attempt: 1,
                    max_attempts: 1,
                    task_autonomous: false,
                    remote_controlled: false,
                    approval_policy: None,
                    completion_override: None,
                    local_accounting: true,
                    runtime_ms: 0,
                    remove_workspace: false,
                    now_ms: CUTOFF,
                    retry: None,
                },
            };
            let finish_collector = collector.share();
            let finish_caller = caller();
            tokio::spawn(async move {
                let drained = finish_collector
                    .drain(gated_storage.as_ref(), finish_caller, &mut record)
                    .await;
                assert!(drained, "finish drain completes");
            })
        } else {
            let settle_collector = collector.share();
            let settle_caller = caller();
            let settle_lease = lease.clone();
            tokio::spawn(async move {
                settle_collector
                    .settle(gated_storage, &settle_caller, &settle_lease)
                    .await
                    .expect("tail settle commits row 4");
            })
        };

        tokio::time::timeout(WATCHDOG, committed_rx)
            .await
            .expect("tail row 4 commits before watchdog")
            .expect("tail row 4 committed in sqlite");
        assert_eq!(read_coverage(&data, &lease.run), (vec![2, 4], vec![(2, 1)]));

        if missing_five {
            // Allocate genuinely missing adjacent 5 on the tail after 4 committed.
            assert_eq!(
                collector.keep(event("five-missing")).expect("keep tail 5"),
                Some(5)
            );
        }

        // Real prune pass BEFORE Stop capture: must exclude deletion while 4 is unanswered.
        let pre_stop_prune = storage
            .begin_event_prune(caller())
            .expect("begin pre-stop real prune");
        let (pre_runs, pre_events, _) = pre_stop_prune
            .run_at(CUTOFF, Some(90), None, None, false)
            .await
            .expect("execute pre-stop real prune");
        assert_eq!(
            (pre_runs, pre_events),
            (0, 0),
            "real prune must not delete committed unanswered tail row 4"
        );
        assert_eq!(read_coverage(&data, &lease.run), (vec![2, 4], vec![(2, 1)]));

        // Hold the writer so we can gate Stop capture, optional late confirmation,
        // and an admitted prune transaction executing before Stop's final read.
        let (held_tx, held_rx) = oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let writer_hold = tokio::spawn({
            let storage = storage.clone();
            let c = caller();
            async move {
                storage
                    .transaction(c, Lane::Maintenance, move |_| {
                        held_tx.send(()).expect("report writer held");
                        release_rx
                            .recv_timeout(WATCHDOG)
                            .expect("release writer hold");
                        Ok(())
                    })
                    .await
                    .expect("writer hold finishes");
            }
        });
        tokio::time::timeout(WATCHDOG, held_rx)
            .await
            .expect("writer entered hold before watchdog")
            .expect("writer held");

        // Start a real prune pass while the writer is held.
        let racing_pass = storage
            .begin_event_prune(caller())
            .expect("begin racing prune pass");
        let (submitted, release_receipt) = racing_pass.hold_next_receipt();
        let racing_prune = tokio::spawn(racing_pass.run_at(CUTOFF, Some(90), None, None, false));
        tokio::time::timeout(WATCHDOG, submitted)
            .await
            .expect("prune admission before watchdog")
            .expect("prune batch enqueued behind the held writer");

        let report = {
            let owner = storage.custody_owner().expect("open custody owner");
            let now = Instant::now();
            let mut stopping =
                std::pin::pin!(
                    owner.stop(data.clone(), &[], now + WATCHDOG, now + WATCHDOG, None,)
                );
            assert!(futures::poll!(stopping.as_mut()).is_pending());

            // After cutoff, Collector::keep refuses new tail numbers with Ok(None).
            assert_eq!(
                collector
                    .keep(event("after-cutoff"))
                    .expect("post-cutoff keep returns Ok"),
                None
            );

            if confirm_late {
                // Deliver the commit answer for 4 AFTER capture and BEFORE prune executes.
                deliver_tx
                    .send(())
                    .expect("deliver late confirmation for row 4");
                tokio::time::timeout(WATCHDOG, settle_task)
                    .await
                    .expect("late confirmation settles before watchdog")
                    .expect("join settle task");
            } else {
                // Keep row 4 unanswered through Stop.
                let _keep_pending = deliver_tx;
                settle_task.abort();
            }

            release_tx.send(()).expect("release held writer");
            writer_hold.await.expect("join writer hold");
            release_receipt.send(()).expect("release prune receipt");
            let (runs, events, _) = tokio::time::timeout(WATCHDOG, racing_prune)
                .await
                .expect("racing prune finishes before watchdog")
                .expect("join racing prune task")
                .expect("admitted prune transaction completes");
            assert_eq!((runs, events), (0, 0), "captured tail survives pruning");

            tokio::time::timeout(WATCHDOG, stopping)
                .await
                .expect("ordered stop completes before watchdog")
        };
        assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
        let recorded: Vec<(&str, &str, u64, u64)> = report
            .recorded
            .iter()
            .map(|r| (r.project.as_str(), r.run.as_str(), r.first, r.last))
            .collect();
        if missing_five {
            assert_eq!(recorded, [("p", "run_tail", 5, 5)]);
        } else {
            assert!(
                recorded.is_empty(),
                "committed unanswered 4 must produce no false gap: {recorded:?}"
            );
        }

        drop(collector);
        drop(storage);
        drop(data);

        // Reopen with the product startup recovery call and verify idempotence.
        let reopened_data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &holder())
                .expect("reacquire stopped data directory"),
        );
        let (written, removed) = SqliteStorage::recover_startup_event_gaps(reopened_data.clone())
            .await
            .expect("recover startup event gaps");
        assert_eq!((written, removed), (usize::from(missing_five), 0));
        let expected_gaps = if missing_five {
            vec![(2, 1), (4, 1)]
        } else {
            vec![(2, 1)]
        };
        assert_eq!(
            read_coverage(&reopened_data, &lease.run),
            (vec![2, 4], expected_gaps.clone())
        );

        // Repeat startup recovery: idempotent (0 newly written).
        let (written_again, removed_again) =
            SqliteStorage::recover_startup_event_gaps(reopened_data.clone())
                .await
                .expect("repeat startup event gap recovery");
        assert_eq!((written_again, removed_again), (0, 0));
        assert_eq!(
            read_coverage(&reopened_data, &lease.run),
            (vec![2, 4], expected_gaps.clone())
        );

        // Fresh reopen allows normal pruning of rows 2 and 4.
        let reopened = SqliteStorage::open(reopened_data.clone(), StorageOptions::default())
            .expect("reopen storage after recovery");
        let after_pass = reopened
            .begin_event_prune(caller())
            .expect("begin post-recovery prune");
        let (after_runs, after_events, _) = after_pass
            .run_at(CUTOFF, Some(90), None, None, false)
            .await
            .expect("prune rows 2 and 4 after recovery");
        assert_eq!((after_runs, after_events), (1, 2));
        assert_eq!(
            read_coverage(&reopened_data, &lease.run),
            (vec![], expected_gaps)
        );
        reopened.close().await.expect("close reopened storage");
    }

    #[tokio::test]
    async fn collector_tail_committed_unanswered_4_has_no_false_gap_still_unanswered() {
        run_collector_tail_prune_case(false, false, false).await;
    }

    #[tokio::test]
    async fn collector_tail_committed_unanswered_4_has_no_false_gap_with_late_confirmation() {
        run_collector_tail_prune_case(false, true, false).await;
    }

    #[tokio::test]
    async fn collector_tail_missing_adjacent_5_records_only_5_still_unanswered() {
        run_collector_tail_prune_case(true, false, false).await;
    }

    #[tokio::test]
    async fn collector_tail_missing_adjacent_5_records_only_5_with_late_confirmation() {
        run_collector_tail_prune_case(true, true, false).await;
    }

    #[tokio::test]
    async fn collector_tail_handed_to_finish_protects_4_and_gaps_only_5_without_registry_snapshot()
    {
        run_collector_tail_prune_case(true, false, true).await;
    }

    #[tokio::test]
    async fn collector_tail_fences_abandoned_release_entry_and_advancement_on_both_cutoff_sides() {
        let (root, data, storage, lease) = setup_fixture().await;
        let retain = retainer((*storage).clone());
        let mut before_cut = retain(&caller(), &lease, 0).expect("claim first run");
        assert_eq!(before_cut.keep(event("one")).expect("keep 1"), Some(1));
        let cut_before = before_cut.cut();
        before_cut
            .settle(storage.clone(), &caller(), &lease)
            .await
            .expect("settle 1");
        // Enter abandoned-release tail BEFORE cutoff and allocate 2.
        cut_before.give_up();
        assert_eq!(
            before_cut.keep(event("two-before-cutoff")).expect("keep 2"),
            Some(2)
        );

        // Second run: cut before cutoff, but give_up() happens AFTER cutoff.
        let mut run2: orch_domain::Run = serde_json::from_value(serde_json::json!({
            "id":"run_tail_2", "task_id":"tsk_tail_2", "agent_id":"agt_tail_2", "attempt":1,
            "status":"running", "started_at":"2026-01-01T00:00:00Z",
            "workspace_path":"/synthetic", "prompt":"synthetic"
        }))
        .expect("build second synthetic run");
        run2.finished_at = None;
        let lease2 = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let orch_core::store::leases::ClaimedRunOutcome::Granted { lease, .. } =
                    unit.allocate_claimed_run(run2, 0)?
                else {
                    panic!("second claim must be granted");
                };
                Ok(lease)
            })
            .await
            .expect("grant second lease");
        let mut after_cut = retain(&caller(), &lease2, 0).expect("claim second run");
        let cut_after = after_cut.cut();
        assert!(
            after_cut.output_may_be_lost_at_cutoff(),
            "a collector with no refused line can still be open"
        );

        let owner = storage.custody_owner().expect("open custody owner");
        let now = Instant::now();
        let report = owner
            .stop(data.clone(), &[], now + WATCHDOG, now + WATCHDOG, None)
            .await;
        assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
        let recorded: Vec<(&str, &str, u64, u64)> = report
            .recorded
            .iter()
            .map(|r| (r.project.as_str(), r.run.as_str(), r.first, r.last))
            .collect();
        assert_eq!(recorded, [("p", "run_tail", 2, 2)]);

        // Post-cutoff advancement on the already-abandoned tail gets Ok(None).
        assert_eq!(
            before_cut
                .keep(event("after-cutoff"))
                .expect("post-cutoff keep"),
            None
        );
        before_cut.end_collection();
        assert!(
            before_cut.output_may_be_lost_at_cutoff(),
            "a refused line still counts after collection ends"
        );

        // Post-cutoff entry into abandoned-release tail is fenced and gets Ok(None).
        cut_after.give_up();
        assert_eq!(
            after_cut
                .keep(event("after-cutoff-entry"))
                .expect("post-cutoff entry keep"),
            None
        );

        drop(before_cut);
        drop(after_cut);
        drop(storage);
        drop(data);

        let reopened_data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &holder())
                .expect("reacquire stopped data dir"),
        );
        let (written, _) = SqliteStorage::recover_startup_event_gaps(reopened_data.clone())
            .await
            .expect("recover gap for pre-cutoff tail number 2");
        assert_eq!(written, 1);
        assert_eq!(
            read_coverage(&reopened_data, &lease.run),
            (vec![1], vec![(1, 1)])
        );
        assert_eq!(read_coverage(&reopened_data, &lease2.run), (vec![], vec![]));
    }

    #[tokio::test]
    async fn collector_tail_resumed_floor_max_sequence_and_no_reads_for_fully_confirmed_interval() {
        // Case 1: resumed high at MAX_SEQUENCE - 1 allocates MAX_SEQUENCE, then
        // reports true CounterExhausted (never silently returns Ok(None)).
        {
            let (_root, data, storage, lease) = setup_fixture().await;
            let retain = retainer((*storage).clone());
            let mut collector =
                retain(&caller(), &lease, MAX_SEQUENCE - 1).expect("claim near ceiling");
            let cut = collector.cut();
            cut.give_up();
            assert_eq!(
                collector
                    .keep(event("ceiling"))
                    .expect("allocate MAX_SEQUENCE"),
                Some(MAX_SEQUENCE)
            );
            assert!(matches!(
                collector.keep(event("past-ceiling")),
                Err(StoreError::CounterExhausted)
            ));
            let owner = storage.custody_owner().expect("open custody owner");
            let now = Instant::now();
            let report = owner
                .stop(data.clone(), &[], now + WATCHDOG, now + WATCHDOG, None)
                .await;
            assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
            assert_eq!(report.recorded.len(), 1);
            assert_eq!(
                (report.recorded[0].first, report.recorded[0].last),
                (MAX_SEQUENCE, MAX_SEQUENCE)
            );
        }

        // Case 2: fully confirmed tail interval triggers no database read at Stop.
        {
            let (_root, data, storage, lease) = setup_fixture().await;
            let retain = retainer((*storage).clone());
            let mut collector = retain(&caller(), &lease, 3).expect("claim resumed run at 3");
            let cut = collector.cut();
            cut.give_up();
            assert_eq!(collector.keep(event("four")).expect("keep 4"), Some(4));
            collector
                .settle(storage.clone(), &caller(), &lease)
                .await
                .expect("confirm tail row 4");

            // Damage run_event_gaps for this run: Stop must not read it since tail is confirmed.
            {
                let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("open damage connection");
                conn.execute(
                    "INSERT INTO run_event_gaps VALUES ('p','run_tail',0,-1)",
                    [],
                )
                .expect("plant corrupt gap row");
            }
            let owner = storage.custody_owner().expect("open custody owner");
            let now = Instant::now();
            let report = owner
                .stop(data.clone(), &[], now + WATCHDOG, now + WATCHDOG, None)
                .await;
            assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
            assert!(report.recorded.is_empty());
        }
    }
}
