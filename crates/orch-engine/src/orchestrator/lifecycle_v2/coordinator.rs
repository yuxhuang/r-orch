//! Inactive daemon-owned lifecycle. A request owns only its response receiver;
//! the daemon owns admission, native supervision and finish through shutdown.
#![allow(dead_code, reason = "T12 acceptance and T24 activation remain held")]
use super::{
    assembly::{
        Began,
        admission::{DiskAdmission, Held, Refusal as Floor},
    },
    finish::{
        collector::Collector,
        owner::{Disposition, Failure as FinishFailure, Handoff, Owner, Report as FinishReport},
    },
    start::{
        self, AdapterLifecycleOutcome, PrepareOutcome, PreparedAdapterLaunch, StartError,
        StartPhase,
    },
};
use crate::container::assembly::saved_off;
#[cfg(test)]
use crate::container::held_launch::LaunchRecord;
use crate::container::{
    RetryDiagnosticScratch,
    finish_spool::port::{FinishPolicy, FinishRecord, FinishSpool, RetryObservation},
    held_launch::{Factory, LaunchRefused, LaunchSettlement, ReapUnresolved, classify_shell_exit},
    restart_authority::{Authority, RenewError, observe_not_started},
};
use crate::joined_controls::{self, Launch, Origin};
use crate::maintenance::dispatch::SavedDispatch;
use crate::peer_facade::{inbound::controller_of, runtime::PeerRuns};
use crate::run_cap;
use crate::run_events::RunEventSequence;
mod disposal;
mod effort;
mod expiry;
pub(super) mod preparing;
mod recovery;
mod renewal;
mod retained;
mod shutdown;
use disposal::{Disposals, PendingDisposal};
pub(crate) use expiry::TimerExpiry;
use futures::StreamExt;
use orch_core::{
    adapter::{AgentEventKind, ExecuteParams},
    clock::Clock,
    ids::IdGenerator,
    process::{
        EnvInheritance, HeldEntry, HeldProcessManager, SpawnAdmission, SpawnReservation, SpawnScope,
    },
    skills::SkillLoader,
    store::{
        Caller, Entity, EntityKind, Filter, PageRequest, Principal, Record, Storage, StoreError,
        leases::{
            Lease,
            restart::{ExecutionIdentity, PeerReservation, PeerReservationState},
        },
    },
    template::TemplateEngine,
};
use orch_domain::{
    Agent, AgentConfig, ApprovalPolicy, OrchestratorConfig, RunStatus, Task, TaskStatus,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, oneshot, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

#[async_trait::async_trait]
pub(crate) trait PromptStaging: Send + Sync {
    async fn stage(
        &self,
        prompt: String,
    ) -> orch_core::store::Result<(String, Box<dyn start::StagedPrompt>)>;
}

/// One armed hold: the sender reports the arrival, the receiver is the release.
#[cfg(feature = "joined-cut-barrier")]
pub(super) type JoinedCut = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// The three points of #1591 where a test of the joined daemon holds this
/// runtime (E925). Each is taken once and changes no result, order or error.
#[cfg(feature = "joined-cut-barrier")]
#[derive(Default)]
struct JoinedCuts {
    before_merge_warning: std::sync::Mutex<Option<JoinedCut>>,
    before_merge_git: std::sync::Mutex<Option<JoinedCut>>,
    before_cancel_gate: std::sync::Mutex<Option<JoinedCut>>,
}

#[cfg(feature = "joined-cut-barrier")]
async fn hold_at(cut: &std::sync::Mutex<Option<JoinedCut>>) {
    let armed = cut
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some((arrived, release)) = armed {
        // A test that has gone away holds nothing.
        let _ = arrived.send(());
        let _ = release.await;
    }
}

pub(super) struct Dependencies {
    pub storage: Arc<dyn Storage>,
    pub caller: Caller,
    pub scratch: Arc<RetryDiagnosticScratch>,
    pub process: Arc<dyn HeldProcessManager>,
    pub factory: Arc<Factory>,
    pub admission: Arc<dyn SpawnAdmission>,
    pub workspace: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
    pub config: OrchestratorConfig,
    pub normal: Option<Arc<super::assembly::TrustedNormalSource>>,
    /// The admitted inbound controller, when this runtime serves one. It is
    /// the only authority by which a remote-controlled task may run locally.
    /// Held weakly: the owner holds this lifecycle, so the lifecycle must not
    /// hold the owner, or neither would ever be released.
    pub inbound: Option<std::sync::Weak<crate::peer_facade::inbound::Inbound>>,
    pub templates: Arc<dyn TemplateEngine>,
    pub skills: Arc<dyn SkillLoader>,
    pub clock: Arc<dyn Clock>,
    pub ids: Arc<dyn IdGenerator>,
    pub events: Arc<crate::events::EventBus>,
    #[cfg(test)]
    pub drop_completion_workspace: bool,
}
#[cfg(test)]
impl Dependencies {
    /// The same dependencies over another storage.
    fn rebound(&self, storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            caller: self.caller.clone(),
            scratch: self.scratch.clone(),
            process: self.process.clone(),
            factory: self.factory.clone(),
            admission: self.admission.clone(),
            workspace: self.workspace.clone(),
            config: self.config.clone(),
            normal: self.normal.clone(),
            inbound: self.inbound.clone(),
            templates: self.templates.clone(),
            skills: self.skills.clone(),
            clock: self.clock.clone(),
            ids: self.ids.clone(),
            events: self.events.clone(),
            #[cfg(test)]
            drop_completion_workspace: self.drop_completion_workspace,
        }
    }
}
#[derive(Clone, serde::Serialize)]
pub(super) struct Dispatch {
    pub task: String,
    pub agent: String,
    pub key: String,
    pub explicit: bool,
}
#[derive(Debug, Clone, Copy)]
pub(super) enum Blocked {
    Unavailable,
    Dependency,
    Goal,
    Scope,
    Remote,
    Approval,
    Criteria,
    Exhausted,
    Recovery,
    /// The start controls of a gated dispatch refused it.
    Controls(joined_controls::Refusal),
    /// A filesystem is under the disk floor (R85).
    DiskFloor,
    /// The disk floor's filesystems could not both be measured (R85).
    DiskUnavailable,
}
impl Blocked {
    /// The kind's name, for an owner that must tell the kinds apart without
    /// naming this type.
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Blocked::Unavailable => "unavailable",
            Blocked::Dependency => "dependency",
            Blocked::Goal => "goal",
            Blocked::Scope => "scope",
            Blocked::Remote => "remote",
            Blocked::Approval => "approval",
            Blocked::Criteria => "criteria",
            Blocked::Exhausted => "exhausted",
            Blocked::Recovery => "recovery",
            Blocked::Controls(refusal) => match refusal {
                joined_controls::Refusal::ShuttingDown => "shutting_down",
                joined_controls::Refusal::OwnershipLost => "ownership_lost",
                joined_controls::Refusal::Interrupted => "interrupted",
                joined_controls::Refusal::SwitchedOff => "switched_off",
                joined_controls::Refusal::Unreadable => "switch_unreadable",
                joined_controls::Refusal::SeatMismatch => "seat_mismatch",
            },
            Blocked::DiskFloor => "disk_floor",
            Blocked::DiskUnavailable => "disk_unavailable",
        }
    }
}
#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("start failed: {0}")]
    Start(Box<StartError>),
    #[error("finish failed: {failure:?}; primary: {primary:?}")]
    Finish {
        failure: FinishFailure,
        primary: Option<Box<Error>>,
    },
    #[error("completion failed after {finish:?}: {primary}; cleanup: {cleanup:?}")]
    Completion {
        primary: Box<Error>,
        finish: Disposition,
        cleanup: Option<Box<Error>>,
    },
    #[error("native termination failed; primary: {primary:?}; cleanup: {cleanup}")]
    Reap {
        primary: Option<String>,
        cleanup: orch_core::Error,
    },
    #[error("renewal failed: {primary}; adapter: {adapter:?}; cleanup: {cleanup}")]
    RenewalReap {
        primary: Box<StoreError>,
        adapter: Option<String>,
        cleanup: orch_core::Error,
    },
    /// The elapsed observation stopped. Not a replaced or missing lease: the
    /// run's original child (if any) was reaped or, when that failed, its
    /// unresolved cleanup is carried in `ElapsedStop::cleanup`. The row and
    /// lease were left as they were for restart recovery. A start failure the
    /// stop outranked rides along in `ElapsedStop::start`, unsettled.
    #[error("elapsed observation stopped: {0}")]
    ElapsedStopped(Box<ElapsedStop>),
    /// A start failed after its claim and the same-session confirmation that
    /// must precede any settlement failed for a reason of its own (a storage
    /// error, a replaced session or lease), not because of the stop. Nothing
    /// was admitted, spooled, finished or released: the claim, the Running row
    /// it may hold and the exact lease stay for restart recovery. Both causes
    /// stay typed and are displayed bounded.
    #[error(
        "start failure not settled, claim confirmation failed: {}; start: {}",
        bounded(.confirmation),
        bounded(.start)
    )]
    UnconfirmedStart {
        start: Box<StartError>,
        confirmation: Box<StoreError>,
    },
    #[error("mail acknowledgment failed: {primary}; cleanup: {cleanup:?}")]
    Mail {
        primary: Box<StoreError>,
        cleanup: Option<orch_core::Error>,
    },
    #[error("native peer phase failed: {0}")]
    Peer(String),
    #[error("remote directory or link: {0}")]
    Remote(String),
    #[error("lifecycle stopped or full")]
    Stopped,
    #[error("lifecycle worker table is busy")]
    WorkerTableBusy,
    #[error("lifecycle start capacity unavailable")]
    Full,
    #[error("the task already has a registered start")]
    Registered(Option<Registration>),
    #[error("lifecycle worker lost")]
    WorkerLost,
    #[error("process or workspace failure: {0}")]
    Process(#[from] orch_core::Error),
}
#[derive(Debug, thiserror::Error)]
#[error(
    "criterion aborted before release; authority: {}; child: {}; continuation: {}",
    bounded_debug(.authority),
    bounded_debug(.child),
    bounded_debug(.continuation)
)]
pub(super) struct CriterionAbort {
    pub authority: Option<Error>,
    pub child: Option<orch_core::Error>,
    pub continuation: Option<orch_core::Error>,
}

/// A refusal before a claim and an exit that retains native custody both
/// leave admission open. A retained error can still carry an independent
/// fatal cause.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkerFailure {
    RequestRefused,
    CustodyOnly,
    ParkedDisposal,
    Fatal,
}

fn classify_worker_failure(error: &Error, disposal_parked: bool) -> WorkerFailure {
    if disposal_parked {
        return WorkerFailure::ParkedDisposal;
    }
    let typed_reap = |error: &orch_core::Error| ReapUnresolved::of(error).is_some();
    let custody_only = match error {
        // The parked finish keeps its own run's lease (E456). What accompanies
        // it is still judged on its own.
        Error::Finish {
            failure: FinishFailure::RetrySpent,
            primary,
        } => primary.as_deref().is_none_or(|primary| {
            classify_worker_failure(primary, false) == WorkerFailure::CustodyOnly
        }),
        Error::Reap { cleanup, .. } => {
            let abort = match cleanup {
                orch_core::Error::Io { source, .. } => source
                    .get_ref()
                    .and_then(|cause| cause.downcast_ref::<CriterionAbort>()),
                _ => None,
            };
            match abort {
                Some(abort) => {
                    abort.authority.is_none()
                        && [&abort.child, &abort.continuation]
                            .into_iter()
                            .flatten()
                            .any(typed_reap)
                }
                None => typed_reap(cleanup) || start::retained_launch(cleanup).is_some(),
            }
        }
        Error::Start(start) => {
            use orch_core::store::retries::stream::RetryStreamError;

            match start.as_ref() {
                // The key mismatch changes no rows. The typed selection and
                // input refusals abort the unit before a claim can commit.
                // Cancellation and diagnostics here precede the claim; the
                // same errors after a claim are wrapped in AfterClaim.
                StartError::RequestKeyConflict
                | StartError::Store(
                    StoreError::StaleRevision { .. }
                    | StoreError::InvalidRequestKey(_)
                    | StoreError::LeaseIdTooLong { .. },
                )
                | StartError::Cancelled
                | StartError::Diagnostics(
                    RetryStreamError::Cancelled | RetryStreamError::Resource,
                ) => {
                    return WorkerFailure::RequestRefused;
                }
                StartError::AfterClaim(failure) => {
                    let native_only = match failure.cause.as_ref() {
                        StartError::Cancelled => true,
                        // These RunningConfirmed process errors come from release
                        // or delivery. Authority and storage have their own variants.
                        StartError::Process(cause) => {
                            typed_reap(cause)
                                || failure.launch_unconfirmed()
                                || failure.phase == StartPhase::RunningConfirmed
                        }
                        _ => false,
                    };
                    native_only
                        && (failure.launch_unconfirmed() || failure.native_errors().any(typed_reap))
                }
                // Missing authority, unknown writes and damaged state cannot
                // establish that the refusal is confined to this request.
                StartError::Store(_)
                | StartError::PrepareUnknown { .. }
                | StartError::Admission
                | StartError::ReleaseRefused
                | StartError::Process(_)
                | StartError::Diagnostics(RetryStreamError::Corrupt | RetryStreamError::Store(_)) => {
                    false
                }
            }
        }
        // Each wrapper has its own primary. A native cleanup error cannot
        // override a renewal, authority stop or failed mail acknowledgement.
        Error::RenewalReap { .. }
        | Error::ElapsedStopped(_)
        | Error::Mail { .. }
        | Error::Store(_)
        | Error::Finish { .. }
        | Error::Completion { .. }
        | Error::UnconfirmedStart { .. }
        | Error::Peer(_)
        | Error::Remote(_)
        | Error::Stopped
        | Error::Full
        | Error::WorkerTableBusy
        | Error::Registered(_)
        | Error::WorkerLost
        | Error::Process(_) => false,
    };
    if custody_only {
        WorkerFailure::CustodyOnly
    } else {
        WorkerFailure::Fatal
    }
}

/// Fatal closes new admission. A claim already waiting at the gate also
/// stays fenced while a child may still run or this start's reservation
/// remains unproved.
fn keeps_claims_held(
    failure: Option<WorkerFailure>,
    agent_unreaped: bool,
    result: &Result<Outcome>,
) -> bool {
    failure == Some(WorkerFailure::Fatal)
        && (agent_unreaped
            || matches!(result, Err(Error::Reap { .. }))
            || matches!(result, Err(Error::Start(error))
                if error.has_unsettled_plan()))
}

/// What accompanies a stop: the adapter's own error when the child ended
/// differently, the owned cleanup that is still unresolved when the reap
/// failed, which is kept typed and never compensated, and the start failure a
/// stop outranked, a diagnostic only: it settled nothing.
#[derive(Debug, thiserror::Error)]
#[error(
    "adapter: {}; unresolved cleanup: {}; start failure not settled: {}",
    bounded_debug(.adapter),
    bounded_debug(.cleanup),
    bounded_start(.start)
)]
pub(super) struct ElapsedStop {
    pub adapter: Option<String>,
    pub cleanup: Option<orch_core::Error>,
    pub start: Option<Box<StartError>>,
}
impl Error {
    pub(super) fn elapsed_stopped(
        adapter: Option<String>,
        cleanup: Option<orch_core::Error>,
    ) -> Self {
        Self::ElapsedStopped(Box::new(ElapsedStop {
            adapter,
            cleanup,
            start: None,
        }))
    }
    /// A start that failed after its claim, outranked by the stop: the failure
    /// is carried as a secondary diagnostic and nothing is finished.
    fn elapsed_stopped_start(failure: Box<start::ClaimFailure>) -> Self {
        Self::ElapsedStopped(Box::new(ElapsedStop {
            adapter: None,
            cleanup: None,
            start: Some(Box::new(StartError::AfterClaim(failure))),
        }))
    }
}
/// The most one diagnostic contributes to a displayed compound error. The typed
/// value stays whole in memory: only its rendering is cut.
const DISPLAYED_DIAGNOSTIC: usize = 256;
fn bounded(value: &dyn std::fmt::Display) -> String {
    let text = value.to_string();
    match text.char_indices().nth(DISPLAYED_DIAGNOSTIC) {
        None => text,
        Some((end, _)) => format!("{}...[truncated]", &text[..end]),
    }
}
fn bounded_debug(value: &dyn std::fmt::Debug) -> String {
    bounded(&format!("{value:?}"))
}
/// A start failure for display: its phase, cause and cleanup errors, never the
/// claim's task, run, caller or lease records.
fn bounded_start(start: &Option<Box<StartError>>) -> String {
    match start {
        Some(start) => format!("Some({})", bounded(start.as_ref())),
        None => "None".to_owned(),
    }
}
/// Take an elapsed observation. A failure here is always the stop: the
/// authority has no other way to fail a sample.
fn sampled(authority: &crate::container::restart_authority::Authority) -> Result<()> {
    authority
        .sample_stop()
        .map_err(|_| Error::elapsed_stopped(None, None))
}
type Result<T> = std::result::Result<T, Error>;
#[derive(Debug)]
pub(super) enum Outcome {
    Finished(Disposition),
    Cancelled,
    Blocked(Blocked),
    Replay(Option<String>),
    AtCapacity,
    Exhausted(usize),
}
#[derive(Default, Debug, Clone)]
pub(super) struct Report {
    pub completed: usize,
    pub failed: usize,
    #[cfg(test)]
    cancelled_joins: usize,
    pub blocked: usize,
    pub active: usize,
    pub stopping: bool,
    pub restart_remaining: usize,
    pub pending_disposals: usize,
    /// What the stop did with the leases of earlier generations (E761): what
    /// it settled, and every case it left in place, named.
    pub survivors: shutdown::Survivors,
    pub finish: FinishReport,
}
type Completion = Arc<Result<Outcome>>;
enum Joined {
    Run {
        task: Option<String>,
        result: Completion,
        failure: Option<WorkerFailure>,
    },
    Disposal,
}
struct Workers {
    tasks: JoinSet<Joined>,
    disposals: usize,
    retained: Vec<Completion>,
    report: Report,
}
pub(super) struct Job {
    response: oneshot::Receiver<Completion>,
    #[cfg(test)]
    worker: Option<tokio::task::AbortHandle>,
}
impl Job {
    pub(super) async fn wait(self) -> Result<Completion> {
        self.response.await.map_err(|_| Error::WorkerLost)
    }
}
pub(super) struct DisposalJob {
    response: oneshot::Receiver<Result<()>>,
}
impl DisposalJob {
    pub(super) async fn wait(self) -> Result<()> {
        self.response.await.map_err(|_| Error::WorkerLost)?
    }
}
/// What a competing start may do about this exact registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartDisposition {
    Retired,
    Occupied,
}

#[derive(Clone, Debug)]
pub(crate) struct Registration(watch::Receiver<Option<StartDisposition>>);

struct StartRegistration {
    observer: Registration,
    decision: std::sync::Weak<watch::Sender<Option<StartDisposition>>>,
}

impl Registration {
    pub(crate) async fn settled(mut self) -> Option<StartDisposition> {
        self.0
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|state| *state)
    }
}

#[derive(Clone, Copy)]
enum ControlPhase {
    Open,
    /// The main worker's child exited; its terminal record can still be pending.
    Reaped,
    Cancelled,
    Completing,
}
pub(super) struct Control {
    token: CancellationToken,
    disposal_failed: AtomicBool,
    reap_admission_held: AtomicBool,
    reaps_pending: Arc<std::sync::atomic::AtomicUsize>,
    /// Set from physical release until reap proof or failed-start handoff.
    child_unreaped: AtomicBool,
    /// Writer deadline for a released child included in an ordered stop.
    shutdown_cutoff: std::sync::OnceLock<tokio::time::Instant>,
    shutdown_armed: CancellationToken,
    phase: std::sync::Mutex<ControlPhase>,
    /// The original child while this lifecycle holds it: set when the child is
    /// released, cleared as soon as it is reaped. It is in memory only, so a
    /// lifecycle that did not launch the child never has it, and no stored
    /// lease or label can stand in for it.
    supervision: std::sync::Mutex<Option<super::assembly::Supervision>>,
    live: std::sync::Mutex<LiveEvents>,
    /// The run's retained output and the lease it arrives under, from before
    /// the startup gate unlocks, for R37 to settle before it releases that
    /// lease.
    retained: std::sync::Mutex<Option<(Lease, Collector)>>,
    /// Set before the collector goes to the finish owner: what becomes of its
    /// lines is the finish's to record from then on.
    finish_submitted: AtomicBool,
    /// The start controls of a gated dispatch; unset on every production path.
    gate: std::sync::OnceLock<Arc<start::Gate>>,
    registration: Option<StartRegistration>,
    /// Set where this control's completion may reach a worktree merge.
    #[cfg(feature = "joined-cut-barrier")]
    joined_cuts: std::sync::OnceLock<Arc<JoinedCuts>>,
    #[cfg(test)]
    seams: Seams,
}

#[cfg(test)]
type StartBarrier = std::sync::Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>;

#[cfg(test)]
type ProofWitness = (Lease, orch_core::Result<tests::OriginalProof>);
#[cfg(test)]
type WorkerWitness = Box<dyn FnOnce(&Result<Outcome>) + Send>;

#[cfg(test)]
pub(super) enum CriterionStream {
    Eof,
    Error(orch_core::adapter::AdapterError),
}

#[cfg(test)]
type CriterionPhysicalObservation = (
    tokio::time::Instant,
    bool,
    bool,
    Option<orch_core::process::ExitOutcome>,
);

/// Test pins inside the settlement of a failed start. Each runs once, holding
/// no lock of its own: `classified` after the start is classified and before
/// its terminal is chosen, `ordered` once the completion is admitted and before
/// the choice returns, which holds the latch lock when the start is bound.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Seams {
    original_proof: std::sync::Mutex<Option<oneshot::Sender<ProofWitness>>>,
    worker_outcome: std::sync::Mutex<Option<WorkerWitness>>,
    before_worker_outcome: StartBarrier,
    after_start_retired: StartBarrier,
    pub(super) classified: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(super) ordered: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(super) start_before_hold: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(super) criteria_before_run: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    before_completion_criteria: StartBarrier,
    before_completion_workspace: StartBarrier,
    /// Leaves a test runtime as a composition without the merge warning write.
    pub(super) merge_markers_absent: AtomicBool,
    /// Replaces the composed merge warning write, so that a test can park it.
    pub(super) merge_markers_held: std::sync::OnceLock<Arc<dyn super::completion::MergeMarkers>>,
    /// Hands the completion's merge no gate, as a Stop armed before it does.
    pub(super) completion_ungated: AtomicBool,
    before_reaped_confirmation: StartBarrier,
    pub(super) criterion_before_hold: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(super) criterion_physical_observation:
        std::sync::Mutex<Option<oneshot::Sender<CriterionPhysicalObservation>>>,
    pub(super) criterion_before_release: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(super) criterion_before_delivery: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(super) criterion_capture_error: std::sync::Mutex<Option<StoreError>>,
    pub(super) criterion_collector_sequence: std::sync::Mutex<Option<u64>>,
    ordinary_unconfirmed_exit: std::sync::Mutex<Option<AdvisoryObserver>>,
    after_advisory: std::sync::Mutex<Option<oneshot::Receiver<AdvisoryStop>>>,
    advisory_stop: std::sync::Mutex<Option<oneshot::Sender<AdvisoryStop>>>,
    pub(super) ordinary_stream_failure:
        std::sync::Mutex<Option<oneshot::Receiver<orch_core::adapter::AdapterError>>>,
    pub(super) ordinary_collector_sequence: std::sync::Mutex<Option<u64>>,
    pub(super) criterion_stream: std::sync::Mutex<Option<CriterionStream>>,
    pub(super) criterion_output_exceeded: AtomicBool,
    pub(super) criterion_timeout: std::sync::Mutex<Option<std::time::Duration>>,
    /// What this dispatch's live renewals and its reap observed, for a test.
    pub(super) renewal: Arc<crate::container::restart_authority::renewal_witness::RenewalWitness>,
    supervision_events:
        std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<SupervisionEvent>>>,
    pub(super) before_start_renewal: StartBarrier,
    pub(super) before_live_renewal: StartBarrier,
    pub(super) finish_submissions: std::sync::atomic::AtomicUsize,
    pub(super) before_hold: StartBarrier,
    /// Parks an exhausted start before its exhaustion write, with the admission
    /// gate held.
    pub(super) before_exhaustion: StartBarrier,
    pub(super) after_hold: StartBarrier,
    pub(super) ordinary_factory: std::sync::Mutex<Option<Arc<Factory>>>,
    pub(super) after_criterion_hold: StartBarrier,
    pub(super) before_criterion_hold: StartBarrier,
    pub(super) cancelled_launch_recheck: StartBarrier,
    pub(super) before_release: StartBarrier,
    completed_b2_aborts: std::sync::Mutex<Vec<orch_core::process::ProcessIdentity>>,
    x6_start: std::sync::Mutex<Option<Arc<start::X6Start>>>,
    pub(super) before_delivery: StartBarrier,
    pub(super) after_delivery: StartBarrier,
    /// Told when a finished run is about to wait for the serial gate.
    completion_waiting: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    reaped_stale_renewal: AtomicBool,
    /// What is left of this run's grace from its next grace-bounded step.
    grace_left: std::sync::Mutex<Option<std::time::Duration>>,
    /// The released child is supervised and its mail is not yet acknowledged.
    pub(super) before_acknowledgement: StartBarrier,
    /// A refused renewal is about to read its run row.
    pub(super) before_cancel_advisory: StartBarrier,
    after_acknowledgement_failure: StartBarrier,
    before_cancel_proof: StartBarrier,
    after_cancel_proof_refusal: StartBarrier,
    pub(super) before_criterion_delivery: StartBarrier,
    pub(super) after_criterion_delivery: StartBarrier,
    pub(super) launch_observer:
        std::sync::Mutex<Option<oneshot::Sender<(LaunchRecord, CancellationToken)>>>,
}

#[cfg(test)]
type AdvisoryObserver = Box<
    dyn FnOnce(
            &Lease,
            &orch_core::process::ProcessIdentity,
            Option<orch_core::process::ExitOutcome>,
        ) + Send,
>;

/// Test runtimes are built over stores that no composition gave a synced write.
/// They record the merge warning through the port, which proves no sync.
#[cfg(test)]
mod test_markers {
    use super::*;
    pub(super) struct Port(pub(super) Arc<dyn Storage>);
    #[async_trait::async_trait]
    impl super::super::completion::MergeMarkers for Port {
        async fn write_synced(
            &self,
            caller: Caller,
            work: orch_core::store::WriteWork,
            evidence: Arc<dyn orch_core::store::CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            self.0
                .write_daemon_owned(caller, orch_core::store::Lane::Entities, work, evidence)
                .await
        }
    }
}
#[cfg(test)]
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum AdvisoryStop {
    Cancel,
    Deadline,
    Stall,
}

#[cfg(feature = "joined-cut-barrier")]
impl Control {
    /// The completion is admitted and its merge warning is not yet written.
    pub(super) async fn hold_before_merge_warning(&self) {
        if let Some(cuts) = self.joined_cuts.get() {
            hold_at(&cuts.before_merge_warning).await;
        }
    }
    /// The merge warning is synced and Git has not yet started.
    pub(super) async fn hold_before_merge_git(&self) {
        if let Some(cuts) = self.joined_cuts.get() {
            hold_at(&cuts.before_merge_git).await;
        }
    }
}

#[cfg(test)]
impl Control {
    fn observe_advisory_stop(&self, stop: AdvisoryStop) {
        if let Some(observer) = self.seams.advisory_stop.lock().unwrap().take() {
            let _ = observer.send(stop);
        }
    }
}

/// A non-authoritative tail of the actual collector, using its own sequence
/// numbers. Loss is visible as a sequence gap. Final durable drain remains the
/// collector's responsibility; neither a subscriber nor a socket owns output.
#[derive(Default)]
struct LiveEvents {
    rows: std::collections::VecDeque<(usize, orch_core::store::events::SequencedEvent)>,
    bytes: usize,
}
impl LiveEvents {
    fn push(&mut self, seq: u64, event: &orch_domain::RunEvent) {
        struct Counter(usize);
        impl std::io::Write for Counter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 = self.0.saturating_add(bytes.len());
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut size = Counter(0);
        let valid = serde_json::to_writer(&mut size, event).is_ok();
        let event = if valid && size.0 <= 512 * 1024 {
            event.clone()
        } else {
            size.0 = 256;
            orch_domain::RunEvent {
                timestamp: String::new(),
                event_type: event.event_type,
                data: serde_json::json!({"truncated": true, "message": "event too large for remote replay"}),
            }
        };
        self.bytes += size.0;
        self.rows.push_back((
            size.0,
            orch_core::store::events::SequencedEvent { seq, event },
        ));
        while self.rows.len() > 256 || self.bytes > 1024 * 1024 {
            self.bytes -= self.rows.pop_front().expect("nonempty live tail").0;
        }
    }
    fn snapshot(&self) -> Vec<orch_core::store::events::SequencedEvent> {
        self.rows.iter().map(|(_, row)| row.clone()).collect()
    }
}
impl Control {
    #[cfg(test)]
    fn new() -> Self {
        Self::with_reap_counter(Arc::default())
    }

    fn with_reap_counter(reaps_pending: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        Self {
            token: CancellationToken::new(),
            disposal_failed: AtomicBool::new(false),
            reap_admission_held: AtomicBool::new(false),
            reaps_pending,
            child_unreaped: AtomicBool::new(false),
            shutdown_cutoff: std::sync::OnceLock::new(),
            shutdown_armed: CancellationToken::new(),
            phase: std::sync::Mutex::new(ControlPhase::Open),
            supervision: std::sync::Mutex::new(None),
            live: std::sync::Mutex::new(LiveEvents::default()),
            retained: std::sync::Mutex::new(None),
            finish_submitted: AtomicBool::new(false),
            gate: std::sync::OnceLock::new(),
            registration: None,
            #[cfg(feature = "joined-cut-barrier")]
            joined_cuts: Default::default(),
            #[cfg(test)]
            seams: Seams::default(),
        }
    }
    fn track_start(&mut self) -> Arc<watch::Sender<Option<StartDisposition>>> {
        let (send, recv) = watch::channel(None);
        let decision = Arc::new(send);
        self.registration = Some(StartRegistration {
            observer: Registration(recv),
            decision: Arc::downgrade(&decision),
        });
        decision
    }

    fn registered_start(&self) -> Error {
        Error::Registered(
            self.registration
                .as_ref()
                .map(|start| start.observer.clone()),
        )
    }

    pub(super) fn cancellation(&self) -> &CancellationToken {
        &self.token
    }

    fn retain(&self, lease: Lease, collector: Collector) {
        *self.retained.lock().unwrap_or_else(|e| e.into_inner()) = Some((lease, collector));
    }

    fn retained(&self) -> Option<(Lease, Collector)> {
        self.retained
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(lease, collector)| (lease.clone(), collector.share()))
    }

    #[cfg(test)]
    pub(super) fn observe_criterion_release(
        &self,
        token: &CancellationToken,
        advisory: Option<orch_core::process::ExitOutcome>,
    ) {
        if let Some(send) = self
            .seams
            .criterion_physical_observation
            .lock()
            .unwrap()
            .take()
        {
            let _ = send.send((
                tokio::time::Instant::now(),
                self.token.is_cancelled(),
                token.is_cancelled(),
                advisory,
            ));
        }
    }

    #[cfg(test)]
    pub(super) fn criterion_collector_sequence(&self) -> Option<u64> {
        self.seams
            .criterion_collector_sequence
            .lock()
            .unwrap()
            .take()
    }

    #[cfg(test)]
    pub(super) fn observe_criterion_output_limit(&self, exceeded: bool) {
        self.seams
            .criterion_output_exceeded
            .store(exceeded, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn criterion_stream(&self) -> Option<CriterionStream> {
        self.seams.criterion_stream.lock().unwrap().take()
    }

    #[cfg(test)]
    pub(super) fn criterion_timeout(&self, default: std::time::Duration) -> std::time::Duration {
        self.seams
            .criterion_timeout
            .lock()
            .unwrap()
            .unwrap_or(default)
    }

    #[cfg(test)]
    pub(super) fn seam(
        &self,
        which: impl FnOnce(&Seams) -> &std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    ) {
        let pinned = which(&self.seams)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(pinned) = pinned {
            pinned();
        }
    }
    pub(super) fn cancelled(&self) -> bool {
        self.token.is_cancelled()
    }
    fn cancel(&self) -> bool {
        let mut phase = self.phase.lock().unwrap_or_else(|error| error.into_inner());
        match *phase {
            ControlPhase::Completing => false,
            ControlPhase::Open | ControlPhase::Reaped | ControlPhase::Cancelled => {
                *phase = ControlPhase::Cancelled;
                self.token.cancel();
                true
            }
        }
    }
    /// Order an accepted cancel (including shutdown) with physical release.
    /// Release leaves the run cancellable so its supervisor can stop and reap it.
    pub(super) fn release(
        &self,
        child: orch_core::process::HeldChild,
        grace: Option<&SupervisionGrace>,
    ) -> std::result::Result<
        orch_core::Result<orch_core::process::SpawnedChild>,
        (orch_core::process::HeldChild, StartError),
    > {
        self.release_when(child, grace, || true)
    }

    /// [`Self::release`] that asks `go` last, after the cancel check.
    pub(super) fn release_when(
        &self,
        child: orch_core::process::HeldChild,
        grace: Option<&SupervisionGrace>,
        go: impl FnOnce() -> bool,
    ) -> std::result::Result<
        orch_core::Result<orch_core::process::SpawnedChild>,
        (orch_core::process::HeldChild, StartError),
    > {
        let _phase = self.phase.lock().unwrap_or_else(|error| error.into_inner());
        if self.token.is_cancelled() {
            return Err((child, StartError::Cancelled));
        }
        if !go() {
            return Err((child, StartError::ReleaseRefused));
        }
        let released = SupervisionGrace::release(grace, child);
        if matches!(&released, Ok(Ok(_))) {
            self.child_unreaped.store(true, Ordering::Relaxed);
        }
        #[cfg(test)]
        self.observe_supervision(SupervisionEvent::ReleaseChecked(tokio::time::Instant::now()));
        released
    }

    #[cfg(test)]
    pub(super) fn take_x6_start(&self) -> Option<Arc<start::X6Start>> {
        self.seams.x6_start.lock().unwrap().take()
    }

    #[cfg(test)]
    pub(super) async fn before_start_renewal(&self) {
        Self::start_barrier(&self.seams.before_start_renewal).await;
    }

    #[cfg(test)]
    pub(super) async fn before_release(&self) {
        Self::start_barrier(&self.seams.before_release).await;
    }

    #[cfg(test)]
    pub(super) fn record_b2_abort(&self, child: orch_core::process::ProcessIdentity) {
        self.seams.completed_b2_aborts.lock().unwrap().push(child);
    }

    #[cfg(test)]
    pub(super) async fn before_delivery(&self) {
        Self::start_barrier(&self.seams.before_delivery).await;
    }

    #[cfg(test)]
    fn cut_grace(&self, grace: &mut SupervisionGrace) {
        if let Some(left) = self.seams.grace_left.lock().unwrap().take() {
            grace.deadline = tokio::time::Instant::now() + left;
        }
    }
    #[cfg(test)]
    pub(super) async fn after_delivery(&self) {
        Self::start_barrier(&self.seams.after_delivery).await;
    }

    #[cfg(test)]
    pub(super) async fn before_criterion_delivery(&self) {
        Self::start_barrier(&self.seams.before_criterion_delivery).await;
    }

    #[cfg(test)]
    pub(super) async fn after_criterion_delivery(&self) {
        Self::start_barrier(&self.seams.after_criterion_delivery).await;
    }

    #[cfg(test)]
    pub(super) async fn after_criterion_hold(&self) {
        Self::start_barrier(&self.seams.after_criterion_hold).await;
    }

    #[cfg(test)]
    pub(super) async fn before_criterion_hold(&self) {
        Self::start_barrier(&self.seams.before_criterion_hold).await;
    }

    #[cfg(test)]
    async fn start_barrier(seam: &StartBarrier) {
        let barrier = seam.lock().unwrap().take();
        if let Some((reached, proceed)) = barrier {
            reached.send(()).unwrap();
            proceed.await.unwrap();
        }
    }
    #[cfg(test)]
    pub(super) fn observe_launch(&self, record: &LaunchRecord, token: &CancellationToken) {
        if let Some(observer) = self.seams.launch_observer.lock().unwrap().take() {
            let _ = observer.send((record.clone(), token.clone()));
        }
    }

    /// Atomic with cancel: once an irreversible completion is admitted, callers
    /// cannot report that they cancelled it. Its owner waits for settlement.
    pub(super) fn admit_completion(&self) -> bool {
        let mut phase = self.phase.lock().unwrap_or_else(|error| error.into_inner());
        match *phase {
            ControlPhase::Cancelled => false,
            _ => {
                *phase = ControlPhase::Completing;
                true
            }
        }
    }
    /// The irreversible admission of a completion that is Failed whatever was
    /// cancelled before it: a stop that won the latch first (C-1). An earlier
    /// accepted cancellation does not leave the control cancellable. The phase
    /// is Completing from here, so a later cancel is refused as it is after any
    /// admitted completion, and the token it already cancelled stays cancelled.
    pub(super) fn admit_failed_completion(&self) {
        *self.phase.lock().unwrap_or_else(|error| error.into_inner()) = ControlPhase::Completing;
    }
    fn hold_reap_admission(&self) {
        if !self.reap_admission_held.swap(true, Ordering::Relaxed) {
            self.reaps_pending.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn release_reap_admission(&self) {
        if self.reap_admission_held.swap(false, Ordering::Relaxed) {
            self.reaps_pending.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Publish the live original child of this dispatch.
    fn supervise(self: &Arc<Self>, supervision: super::assembly::Supervision) -> Supervising {
        self.child_unreaped.store(true, Ordering::Relaxed);
        *self.supervision.lock().unwrap_or_else(|e| e.into_inner()) = Some(supervision);
        Supervising {
            control: self.clone(),
            transferred_to_unproven: false,
        }
    }
    /// The child this dispatch is supervising, for as long as no cancel has
    /// been asked of it: a cancel asked of the lifecycle ends the custody a
    /// controller may be told about, before the reaper runs.
    fn supervision(&self) -> Option<super::assembly::Supervision> {
        if self.cancelled() {
            return None;
        }
        self.supervision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// The gate owns admission exclusion until supervision is published. On
/// worker loss during delivery, take the hold before the gate field unlocks.
struct StartingChild<'a> {
    _gate: tokio::sync::OwnedMutexGuard<()>,
    control: &'a Control,
    armed: bool,
}

/// Excludes another lifecycle settlement for as long as a finish can write.
/// Only the coordinator can wrap its held transition gate.
#[derive(Debug)]
pub(super) struct FinishGate(tokio::sync::OwnedMutexGuard<()>);

impl FinishGate {
    pub(super) async fn acquire(serial: Arc<Mutex<()>>) -> Self {
        Self(serial.lock_owned().await)
    }

    pub(super) async fn before(
        serial: Arc<Mutex<()>>,
        cutoff: tokio::time::Instant,
    ) -> Option<Self> {
        if tokio::time::Instant::now() >= cutoff {
            return None;
        }
        tokio::time::timeout_at(cutoff, serial.lock_owned())
            .await
            .ok()
            .map(Self)
    }

    #[cfg(test)]
    pub(super) async fn for_test() -> Self {
        Self(Arc::new(Mutex::new(())).lock_owned().await)
    }
}

impl StartingChild<'_> {
    fn release(mut self) {
        self.armed = false;
    }
}

impl Drop for StartingChild<'_> {
    fn drop(&mut self) {
        if self.armed && self.control.child_unreaped.load(Ordering::Relaxed) {
            self.control.hold_reap_admission();
        }
    }
}

/// Withdraws publication only after reap proof or a transfer of claim exclusion.
struct Supervising {
    control: Arc<Control>,
    transferred_to_unproven: bool,
}

impl Drop for Supervising {
    fn drop(&mut self) {
        let mut publication = self
            .control
            .supervision
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.control.child_unreaped.load(Ordering::Relaxed) && !self.transferred_to_unproven {
            // R37 can already have removed the lease. A claim that misses this
            // publication must see the hold, even before the worker is joined
            // or its result is classified.
            self.control.hold_reap_admission();
        }
        *publication = None;
    }
}
#[cfg(test)]
tokio::task_local! {
    static BOUND_TEST: Arc<tests::BoundProbe>;
    // Installed for one dispatch and moved into that dispatch's worker.
    pub(super) static WORKER_GATE_PENDING: std::cell::Cell<Option<oneshot::Sender<()>>>;
}

/// Test probe of the claim admissions at the gate: how many reached it and how
/// many took it, so a test can tell a waiting admission from one that passed.
#[cfg(test)]
#[derive(Default)]
pub(super) struct ClaimGate {
    pub(super) arrived: std::sync::atomic::AtomicUsize,
    pub(super) passed: std::sync::atomic::AtomicUsize,
}

/// The claim gate's lock. Starts on both routes wait here.
#[cfg(not(test))]
async fn lock_serial(serial: Arc<Mutex<()>>) -> tokio::sync::OwnedMutexGuard<()> {
    serial.lock_owned().await
}
/// The claim gate's lock. Starts on both routes wait here, and the first time
/// it is pending it tells the installed witness.
#[cfg(test)]
async fn lock_serial(serial: Arc<Mutex<()>>) -> tokio::sync::OwnedMutexGuard<()> {
    use std::future::{Future, poll_fn};

    let mut lock = std::pin::pin!(serial.lock_owned());
    poll_fn(|cx| {
        let outcome = lock.as_mut().poll(cx);
        if outcome.is_pending()
            && let Ok(Some(observer)) = WORKER_GATE_PENDING.try_with(std::cell::Cell::take)
        {
            let _ = observer.send(());
        }
        outcome
    })
    .await
}

/// What an admission holds once it has the claim gate.
pub(super) enum AtGate<T> {
    /// The gate, past every refusal of the admission.
    Held(tokio::sync::OwnedMutexGuard<()>),
    /// The request was answered during the wait; the gate is given back.
    Answered(T),
}
impl AtGate<std::convert::Infallible> {
    /// The gate of an admission that no late answer can end.
    fn into_gate(self) -> tokio::sync::OwnedMutexGuard<()> {
        match self {
            Self::Held(gate) => gate,
            Self::Answered(never) => match never {},
        }
    }
}

type Controls = Arc<std::sync::Mutex<BTreeMap<String, Arc<Control>>>>;

/// Takes a run into the retained writer at the high its counter resumes at.
pub(super) type Retainer =
    Arc<dyn Fn(&Caller, &Lease, u64) -> orch_core::store::Result<Collector> + Send + Sync>;

pub(super) struct Runtime {
    #[cfg(test)]
    bound_test: Option<Arc<tests::BoundProbe>>,
    #[cfg(test)]
    claim_gate: ClaimGate,

    deps: Arc<Dependencies>,
    finish: Arc<Owner>,
    serial: Arc<Mutex<()>>,
    failed: Arc<AtomicBool>,
    closed: AtomicBool,
    cancels: Controls,
    /// Runs of ended workers that nothing has settled. Locked after `cancels`.
    left: retained::LeftRuns,
    workers: Mutex<Workers>,
    authority: Option<Arc<crate::container::restart_authority::Authority>>,
    continuations: Arc<Continuations>,
    expiry_recovered: AtomicBool,
    expiry_pass: Arc<Mutex<()>>,
    #[cfg(test)]
    before_expiry_capture: StartBarrier,
}
#[derive(Default)]
struct Continuations {
    controls: Controls,
    /// Keep run IDs whose output reading expired during shutdown, even after
    /// their collectors are removed from the worker table.
    timed_out_output: std::sync::Mutex<BTreeSet<String>>,
    /// Makes a run's collector over the storage's retained writer (T16). Only
    /// an inactive composition sets it; without it a collector uses the port.
    retainer: std::sync::OnceLock<Retainer>,
    /// Where a stored receipt is read once the writer refuses its lookup (R139).
    /// Only a composition over SQLite sets it.
    receipts: std::sync::OnceLock<Arc<dyn start::Receipts>>,
    /// Only the native SQLite composition stages prompt objects.
    prompt_staging: std::sync::OnceLock<Arc<dyn PromptStaging>>,
    /// The synced write a worktree merge needs. Without it the merge is refused.
    markers: std::sync::OnceLock<Arc<dyn super::completion::MergeMarkers>>,
    /// The composed outbound owner retires a known controller cancellation.
    cancel_peers: std::sync::OnceLock<std::sync::Weak<PeerRuns>>,
    /// The saved dispatch state that a start asks under the claim gate (R44).
    /// A runtime without one asks nothing.
    switch: std::sync::OnceLock<Arc<dyn SavedDispatch>>,
    switch_controls: std::sync::OnceLock<Arc<joined_controls::Controls>>,
    /// The disk floor that a local start is held to (R85). Only an inactive
    /// composition installs one, and a runtime without one measures nothing.
    disk: std::sync::OnceLock<Arc<DiskAdmission>>,
    /// Workers whose failed supervision may have lost the lease before proving reap.
    reaps_pending: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    before_claim_custody: StartBarrier,
    /// Released children whose reap returned without proof. Until it arrives
    /// each holds its own task and agent, past its worker and whether or not
    /// its lease stands: R37 may release it at any later time.
    unproven: Mutex<Vec<(Lease, ReapUnresolved)>>,
    /// Earlier leases in place when last read.
    restart_remaining: std::sync::atomic::AtomicUsize,
    earlier: std::sync::Mutex<EarlierRuns>,
    /// Live earlier-survivor reporting tracker shared with native assembly
    /// when assembled under a native stop owner, or standalone for unit tests.
    earlier_survivors: Arc<crate::container::assembly::EarlierSurvivors>,
    disposals: Disposals,
    // A fresh token per publication. A scan retains its token, so a later
    // publication cannot compare equal even after a publication is withdrawn.
    supervision_publication: std::sync::Mutex<Arc<()>>,
    /// Completions waiting for the serial gate. A start that waits out a
    /// refused open while it holds that gate gives up when one arrives (#935).
    completions_waiting: tokio::sync::watch::Sender<usize>,
    /// Read-held by each mail task until its write has settled and its event
    /// is out, so `shutdown` can wait for one its worker stopped waiting for.
    mail_writes: Arc<tokio::sync::RwLock<()>>,
    /// Read-held by each R37 release until its cut has its end, so `shutdown`
    /// can wait for one its caller stopped waiting for.
    releases: Arc<tokio::sync::RwLock<()>>,
    #[cfg(feature = "joined-cut-barrier")]
    joined_cuts: Arc<JoinedCuts>,
}
/// One completion's place in `Continuations::completions_waiting`.
struct AwaitingGate<'a>(&'a tokio::sync::watch::Sender<usize>);
impl<'a> AwaitingGate<'a> {
    fn enter(waiting: &'a tokio::sync::watch::Sender<usize>) -> Self {
        waiting.send_modify(|count| *count += 1);
        Self(waiting)
    }
}
impl Drop for AwaitingGate<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count -= 1);
    }
}
impl Continuations {
    async fn switch_refusal(&self, origin: Origin) -> Option<joined_controls::Refusal> {
        if let Some(controls) = self.switch_controls.get() {
            return controls.step(|book, seen| {
                let sample = book.sample(seen);
                if seen.lost() {
                    Some(joined_controls::Refusal::OwnershipLost)
                } else if seen.t0().is_some() {
                    Some(joined_controls::Refusal::ShuttingDown)
                } else {
                    match origin {
                        Origin::Automatic if !sample.dispatch_on => {
                            Some(joined_controls::Refusal::SwitchedOff)
                        }
                        Origin::Batch(id) if !book.batch_is_active(id) => {
                            Some(joined_controls::Refusal::Interrupted)
                        }
                        _ => None,
                    }
                }
            });
        }
        match self.switch.get() {
            Some(switch) => saved_off::refusal(&switch.load().await, origin),
            None => {
                matches!(origin, Origin::Batch(_)).then_some(joined_controls::Refusal::Interrupted)
            }
        }
    }

    /// No claim starts while this holds. R37 and R38 are not claims.
    fn claims_held(&self) -> bool {
        self.reaps_pending.load(Ordering::Acquire) != 0
    }

    /// Whether a child with no reap proof holds `task` or `agent`.
    async fn unproven_holds(&self, task: &str, agent: Option<&str>) -> bool {
        for (lease, unresolved) in self.unproven.lock().await.iter() {
            if (lease.task == task || agent == Some(lease.agent.as_str()))
                && unresolved
                    .prove_within(std::time::Duration::ZERO)
                    .await
                    .is_err()
            {
                return true;
            }
        }
        false
    }

    /// R37 releases its lease before the worker observes the refusal. Under
    /// the serial gate, exclude new claims while any such child still has a
    /// local owner. The durable lease remains the exclusion for healthy runs.
    async fn withdrawn_child_pending(&self, deps: &Dependencies) -> Result<bool> {
        #[cfg(test)]
        Control::start_barrier(&self.before_claim_custody).await;
        let leases = self
            .controls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter_map(|control| {
                control
                    .supervision
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    .map(|supervision| supervision.lease.clone())
            })
            .collect::<Vec<_>>();
        // Check the hold after inspecting the publications. A drop that hid
        // a publication took its hold under that publication's lock. A lease
        // we did see cannot be withdrawn by R37 while we own the serial gate.
        if leases.is_empty() {
            return Ok(self.claims_held());
        }
        let view = deps.storage.read(deps.caller.clone()).await?;
        for lease in leases {
            if view
                .read_lease(&lease.task)
                .await?
                .as_ref()
                .is_none_or(|current| !start::same_lease(current, &lease))
            {
                return Ok(true);
            }
        }
        Ok(self.claims_held())
    }

    fn publish_supervision(
        &self,
        control: &Arc<Control>,
        supervision: super::assembly::Supervision,
    ) -> Supervising {
        let mut publication = self
            .supervision_publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let supervising = control.supervise(supervision);
        *publication = Arc::new(());
        supervising
    }
}
/// The runs that held a lease when startup recovery finished.
#[derive(Default)]
struct EarlierRuns {
    /// The recorded process matched: each holds only its own task and agent.
    matched: BTreeSet<String>,
    /// Earlier leases without a proven live process. A current exact parked
    /// finish can exempt one from the project-wide admission hold.
    uncleared: BTreeSet<String>,
    /// Last verified reporting identity for each standing earlier lease: run,
    /// task and recorded pid (never a command line, never an environment).
    /// Retained across failed reads so shutdown can still name every open case
    /// if the inventory read fails (E761, clarification 2).
    cases: BTreeMap<String, shutdown::Case>,
}
#[derive(Default)]
struct EarlierLeases {
    matched: Vec<Lease>,
    uncleared: bool,
}
impl Continuations {
    /// The earlier leases still in place, read each time so that a removal
    /// counts without a restart. No earlier lease comes back, so a count of
    /// zero ends the reading.
    async fn earlier_leases(
        &self,
        deps: &Dependencies,
        parked: &[Lease],
        cancelling: Option<&Lease>,
    ) -> Result<EarlierLeases> {
        let mut found = EarlierLeases::default();
        if self.restart_remaining.load(Ordering::Acquire) == 0 {
            return Ok(found);
        }
        let view = deps.storage.read(deps.caller.clone()).await?;
        let leases = view.read_leases().await?;
        let standing = {
            let mut earlier = self.earlier.lock().unwrap_or_else(|e| e.into_inner());
            let mut remaining = 0;
            let mut standing = BTreeSet::new();
            for lease in leases {
                if earlier.matched.contains(&lease.run) {
                    standing.insert(lease.run.clone());
                    found.matched.push(lease);
                    remaining += 1;
                } else if earlier.uncleared.contains(&lease.run) {
                    standing.insert(lease.run.clone());
                    remaining += 1;
                    found.uncleared |= !parked.iter().any(|held| same_claim(held, &lease))
                        && !cancelling.is_some_and(|selected| same_claim(selected, &lease));
                }
            }
            earlier.matched.retain(|run| standing.contains(run));
            earlier.uncleared.retain(|run| standing.contains(run));
            earlier.cases.retain(|run, _| standing.contains(run));
            self.restart_remaining.store(remaining, Ordering::Release);
            standing
        };
        self.earlier_survivors.retain_runs(&standing);
        Ok(found)
    }
}
fn same_claim(a: &Lease, b: &Lease) -> bool {
    a.run == b.run
        && a.task == b.task
        && a.agent == b.agent
        && a.lineage == b.lineage
        && a.epoch == b.epoch
}

impl Runtime {
    #[cfg(test)]
    pub(super) fn new(
        deps: Dependencies,
        spool: Arc<dyn FinishSpool>,
        lineage: String,
    ) -> Result<Self> {
        Self::assemble(deps, spool, lineage)
    }
    /// The launch permits this runtime's factory has free.
    #[cfg(test)]
    pub(super) fn launch_permits(&self) -> usize {
        self.deps.factory.worker_permits_available()
    }
    fn assemble(deps: Dependencies, spool: Arc<dyn FinishSpool>, lineage: String) -> Result<Self> {
        Self::assemble_with_survivors(deps, spool, lineage, None)
    }
    fn assemble_with_survivors(
        deps: Dependencies,
        spool: Arc<dyn FinishSpool>,
        lineage: String,
        earlier_survivors: Option<Arc<crate::container::assembly::EarlierSurvivors>>,
    ) -> Result<Self> {
        if !matches!(deps.caller.principal, Principal::Owner { .. }) {
            return Err(Error::Stopped);
        }
        let finish = Owner::new_runtime(deps.storage.clone(), spool, deps.caller.clone(), lineage);
        finish.publish_to(deps.events.clone());
        let continuations = Arc::new(Continuations {
            earlier_survivors: earlier_survivors.unwrap_or_default(),
            ..Continuations::default()
        });
        Ok(Self {
            #[cfg(test)]
            bound_test: None,
            #[cfg(test)]
            claim_gate: ClaimGate::default(),
            authority: None,
            expiry_recovered: AtomicBool::new(false),
            expiry_pass: Arc::new(Mutex::new(())),
            #[cfg(test)]
            before_expiry_capture: StartBarrier::default(),
            continuations: continuations.clone(),
            deps: Arc::new(deps),
            finish,
            serial: Arc::new(Mutex::new(())),
            failed: Arc::new(AtomicBool::new(false)),
            closed: AtomicBool::new(false),
            cancels: continuations.controls.clone(),
            left: Default::default(),
            workers: Mutex::new(Workers {
                tasks: JoinSet::new(),
                disposals: 0,
                retained: Vec::new(),
                report: Report::default(),
            }),
        })
    }
    /// Startup is inactive: no caller is connected to file-daemon dispatch.
    /// The concrete authority owns the exact storage and committed incarnation.
    pub(super) async fn new_bound(
        deps: Dependencies,
        spool: Arc<dyn FinishSpool>,
        authority: Arc<crate::container::restart_authority::Authority>,
    ) -> Result<Self> {
        let runtime = Self::assemble_bound(deps, spool, authority)?;
        runtime.recover_startup().await?;
        Ok(runtime)
    }

    /// Composition entry for R41 pending starts. Recover under exclusive
    /// startup ownership, before the constructed runtime can accept callers.
    pub(super) async fn new_bound_r41(
        deps: Dependencies,
        spool: Arc<dyn FinishSpool>,
        authority: Arc<crate::container::restart_authority::Authority>,
    ) -> Result<Self> {
        let runtime = Self::assemble_bound(deps, spool, authority)?;
        runtime.recover_startup_r41().await?;
        Ok(runtime)
    }

    fn assemble_bound(
        mut deps: Dependencies,
        spool: Arc<dyn FinishSpool>,
        authority: Arc<crate::container::restart_authority::Authority>,
    ) -> Result<Self> {
        deps.storage = authority.storage(&deps.caller)?;
        #[cfg(test)]
        let (spool, probe) = match BOUND_TEST.try_with(Arc::clone) {
            Ok(probe) => (probe.install(&mut deps, spool), Some(probe)),
            Err(_) => (spool, None),
        };
        let earlier_survivors = crate::container::assembly::EarlierSurvivors::attach(&authority);
        let mut runtime = Self::assemble_with_survivors(
            deps,
            spool,
            authority.session.lineage.clone(),
            earlier_survivors,
        )?;
        runtime.authority = Some(authority);
        #[cfg(test)]
        if let Some(probe) = probe {
            probe.observe(&runtime);
            runtime.bound_test = Some(probe);
        }
        Ok(runtime)
    }
    /// Replaying a finish is not process reattachment. Report every remaining
    /// prior lease. One matched to its live process holds its own task, agent
    /// and capacity; any other refuses new admission until it is gone.
    pub(super) async fn recover_startup(&self) -> Result<Report> {
        self.recover_startup_inner(false).await
    }

    /// Settle prior starts and unfinished runs before the inactive assembly
    /// can hand the runtime to its caller.
    async fn recover_startup_r41(&self) -> Result<Report> {
        self.recover_startup_inner(true).await
    }

    async fn recover_startup_inner(&self, settle_pending_starts: bool) -> Result<Report> {
        let gate = FinishGate(self.serial.clone().lock_owned().await);
        if self.continuations.disposals.pending() {
            return Err(Error::Stopped);
        }
        if !self
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
        {
            return Err(Error::Stopped);
        }
        if let Some(authority) = &self.authority {
            sampled(authority)?;
        }
        // The first pass also judges runs without intents. Later pending
        // passes replace only the matches they reassess.
        let matched = self
            .continuations
            .earlier
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .matched
            .clone();
        let (finish, matched, _gate) = if settle_pending_starts {
            let authority = self.authority.as_deref().ok_or(Error::Stopped)?;
            let pending = recovery::PendingStarts::new(
                authority,
                &self.deps.caller,
                self.deps.process.as_ref(),
                self.deps.clock.as_ref(),
            )?
            .with_matches(matched);
            let (finish, gate) = pending.recover_gated(&self.finish, gate).await?;
            (finish, pending.matched(), gate)
        } else {
            let (finish, gate) = replay(&self.finish, gate).await?;
            (finish, matched, gate)
        };
        let view = self.deps.storage.read(self.deps.caller.clone()).await?;
        let leases = view.read_leases().await?;
        let remaining = leases.len();
        if let Some(authority) = &self.authority {
            authority.record_earlier_runs(leases.iter().map(|lease| lease.run.clone()).collect());
        }
        let prior_cases = self
            .continuations
            .earlier
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cases
            .clone();
        let mut cases = BTreeMap::new();
        for lease in &leases {
            let prior = prior_cases.get(&lease.run).map(|case| case.pid);
            cases.insert(
                lease.run.clone(),
                shutdown::read_case(view.as_ref(), lease, prior).await,
            );
        }
        self.continuations
            .earlier_survivors
            .replace_inventory(cases.values().map(shutdown::earlier_case));
        {
            let mut earlier = self
                .continuations
                .earlier
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            earlier.cases = cases;
            (earlier.matched, earlier.uncleared) = leases
                .into_iter()
                .map(|lease| lease.run)
                .partition(|run| matched.contains(run));
        }
        self.continuations
            .restart_remaining
            .store(remaining, Ordering::Release);
        if settle_pending_starts && self.finish.examined().await {
            self.expiry_recovered.store(true, Ordering::Release);
        }
        Ok(Report {
            restart_remaining: remaining,
            finish,
            ..Report::default()
        })
    }
    pub(super) async fn dispatch(&self, request: Dispatch) -> Result<Job> {
        self.dispatch_controlled(request, None).await
    }

    /// [`Self::dispatch`] asked for by an owner of the served project, which
    /// dispatch being off does not refuse (R44).
    pub(super) async fn dispatch_for_owner(
        &self,
        caller: &Caller,
        request: Dispatch,
    ) -> Result<Job> {
        start::dispatcher(caller)?;
        if caller.project != self.deps.caller.project {
            return Err(StoreError::StaleEpoch.into());
        }
        self.dispatch_as(request, None, Origin::Owner, None, None)
            .await
    }

    /// [`Self::dispatch`] under the start controls of one launch request.
    /// Nothing in production passes them.
    pub(super) async fn dispatch_controlled(
        &self,
        request: Dispatch,
        launch: Option<Arc<Launch>>,
    ) -> Result<Job> {
        let origin = launch.as_deref().map_or(Origin::Automatic, Launch::origin);
        self.dispatch_as(request, launch, origin, None, None).await
    }

    #[cfg(test)]
    pub(super) async fn start_controlled(
        &self,
        request: Dispatch,
        launch: Arc<Launch>,
        began: oneshot::Sender<Began>,
    ) -> Result<Job> {
        let origin = launch.origin();
        self.dispatch_as(request, Some(launch), origin, Some(began), None)
            .await
    }

    pub(super) async fn start_planned(
        &self,
        request: Dispatch,
        launch: Arc<Launch>,
        began: oneshot::Sender<Began>,
        plan: start::PlanFence,
    ) -> Result<Job> {
        let origin = launch.origin();
        self.dispatch_as(request, Some(launch), origin, Some(began), Some(plan))
            .await
    }

    async fn dispatch_as(
        &self,
        request: Dispatch,
        launch: Option<Arc<Launch>>,
        origin: Origin,
        mut began: Option<oneshot::Sender<Began>>,
        plan: Option<start::PlanFence>,
    ) -> Result<Job> {
        #[cfg(test)]
        if let Some(command) = self
            .bound_test
            .as_ref()
            .and_then(|probe| probe.take_command(&request))
        {
            command(self).await;
            // A carrier performs no start admission and owns no start receipt.
            return Err(Error::Stopped);
        }

        if let Some(receipt) = start::retrieve_start(
            self.deps.storage.as_ref(),
            self.continuations.receipts.get().map(Arc::as_ref),
            self.deps.caller.clone(),
            request.key.clone(),
            request_hash(&request)?,
            self.deps.clock.now_ms(),
        )
        .await
        .map_err(|error| Error::Start(Box::new(error)))?
        {
            if let Some(run) = &receipt {
                self.continuations.disposals.offer(run);
                if let Some(launch) = &launch {
                    launch.observe(run.clone());
                }
            }
            let (send, response) = oneshot::channel();
            let result = Arc::new(Ok(Outcome::Replay(receipt)));
            report_unreleased(began, &result);
            let _ = send.send(result);
            return Ok(Job {
                response,
                #[cfg(test)]
                worker: None,
            });
        }

        // A matched survivor is a local run: it fills one worker slot for as
        // long as its lease stands.
        let survivors = self
            .continuations
            .earlier_leases(&self.deps, &[], None)
            .await?
            .matched
            .len();
        let round_start = began.is_some();
        let worker_table_busy = |_| {
            if !round_start || self.closed.load(Ordering::Acquire) {
                Error::Stopped
            } else if self.admission_failed() {
                Error::WorkerLost
            } else {
                Error::WorkerTableBusy
            }
        };
        let full = || {
            if round_start && !self.closed.load(Ordering::Acquire) {
                Error::Full
            } else {
                Error::Stopped
            }
        };
        // The worker bound is the project's limit (T21-O1), the one the claiming
        // writer enforces, never a 1.0 setting. Only workers in flight can fill
        // it; with none, the writer answers a full or zero limit itself.
        let in_flight = !self
            .workers
            .try_lock()
            .map_err(worker_table_busy)?
            .tasks
            .is_empty();
        let slots = if in_flight {
            let view = self.deps.storage.read(self.deps.caller.clone()).await?;
            let row = view.get(EntityKind::Config, run_cap::KEY).await?;
            run_cap::resolve(row.as_ref())?
                .limit()
                .map(|cap| cap.saturating_sub(survivors))
        } else {
            None
        };
        let mut workers = self.workers.try_lock().map_err(worker_table_busy)?;
        while let Some(result) = workers.tasks.try_join_next() {
            self.joined(&mut workers, result);
        }
        let mut cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        if self.admission_failed() {
            return Err(if round_start {
                Error::WorkerLost
            } else {
                Error::Stopped
            });
        }
        if self.continuations.claims_held() {
            return Err(full());
        }
        if let Some(old) = cancels.get(&request.task) {
            return Err(if round_start {
                old.registered_start()
            } else {
                Error::Stopped
            });
        }
        // A start that retired without a claim has already returned its slot,
        // even if its accounting result is still in the JoinSet.
        let active = cancels.len() + workers.disposals;
        if slots.is_some_and(|slots| active > 0 && active >= slots) {
            return Err(full());
        }
        let mut control = Control::with_reap_counter(self.continuations.reaps_pending.clone());
        let decision = round_start.then(|| control.track_start());
        let control = Arc::new(control);
        #[cfg(test)]
        if let Some(probe) = &self.bound_test {
            probe.prepare_control(&request, &control);
        }
        if let Some(launch) = launch {
            // A new control: nothing has set it.
            let _ = control.gate.set(Arc::new(start::Gate::new(
                launch,
                origin,
                plan,
                self.deps.clock.clone(),
                self.deps.inbound.clone(),
            )));
        }
        cancels.insert(request.task.clone(), control.clone());
        let deps = self.deps.clone();
        let finish = self.finish.clone();
        let serial = self.serial.clone();
        let failed = self.failed.clone();
        let authority = self.authority.clone();
        let continuations = self.continuations.clone();
        let (send, response) = oneshot::channel();
        #[cfg(test)]
        let gate_observer = WORKER_GATE_PENDING
            .try_with(std::cell::Cell::take)
            .ok()
            .flatten();
        let _worker = workers.tasks.spawn(async move {
            let id = request.task.clone();
            let execution = execute(
                deps,
                finish,
                serial,
                request,
                origin,
                control.clone(),
                authority,
                continuations.clone(),
                &mut began,
            );
            #[cfg(test)]
            let execution =
                WORKER_GATE_PENDING.scope(std::cell::Cell::new(gate_observer), execution);
            let result = execution.await;
            #[cfg(test)]
            Control::start_barrier(&control.seams.before_worker_outcome).await;
            #[cfg(test)]
            if let Some(observe) = control.seams.worker_outcome.lock().unwrap().take() {
                observe(&result);
            }
            let failure = result.as_ref().err().map(|error| {
                if control.shutdown_cutoff.get().is_some() {
                    WorkerFailure::Fatal
                } else {
                    classify_worker_failure(error, control.disposal_failed.load(Ordering::Acquire))
                }
            });
            let unreaped = control.child_unreaped.load(Ordering::Relaxed);
            let keep_hold = keeps_claims_held(failure, unreaped, &result);
            if keep_hold {
                control.hold_reap_admission();
            }
            if failure == Some(WorkerFailure::Fatal) {
                failed.store(true, Ordering::Release);
            }
            if !keep_hold {
                control.release_reap_admission();
            }
            let mut task = Some(id);
            let undecided = decision
                .as_ref()
                .is_some_and(|decision| decision.borrow().is_none());
            if let Some(decision) = &decision
                && undecided
                && (result.is_ok() || failure == Some(WorkerFailure::RequestRefused))
            {
                match &result {
                    Ok(Outcome::Exhausted(_) | Outcome::Replay(Some(_)) | Outcome::Finished(_)) => {
                        decision.send_replace(Some(StartDisposition::Occupied));
                    }
                    _ => {
                        retained::retire_start(
                            &continuations.controls,
                            task.take().expect("registered task").as_str(),
                        );
                        decision.send_replace(Some(StartDisposition::Retired));
                        #[cfg(test)]
                        Control::start_barrier(&control.seams.after_start_retired).await;
                    }
                }
            }
            let result = Arc::new(result);
            report_unreleased(began, &result);
            let _ = send.send(result.clone());
            Joined::Run {
                task,
                result,
                failure,
            }
        });
        Ok(Job {
            response,
            #[cfg(test)]
            worker: Some(_worker),
        })
    }
    /// One explicit resolution attempt for an already parked removal. The
    /// worker holds the same admission gate even if the response is dropped.
    pub(super) async fn resolve_disposal(&self, run: &str, intent: u64) -> Result<DisposalJob> {
        let mut workers = self.workers.lock().await;
        if self.closed.load(Ordering::Acquire) || self.finish.shutdown_cutoff().is_some() {
            return Err(Error::Stopped);
        }
        let permit = self.continuations.disposals.reserve(run, intent)?;
        let serial = self.serial.clone();
        let continuations = self.continuations.clone();
        let deps = self.deps.clone();
        let finish = self.finish.clone();
        let (send, response) = oneshot::channel();
        workers.disposals += 1;
        workers.tasks.spawn(async move {
            let _gate = serial.lock().await;
            let result = continuations
                .disposals
                .resolve(&deps, &finish, permit)
                .await;
            let _ = send.send(result.map_err(disposal_error));
            Joined::Disposal
        });
        Ok(DisposalJob { response })
    }

    fn joined(
        &self,
        workers: &mut Workers,
        result: std::result::Result<Joined, tokio::task::JoinError>,
    ) {
        match result {
            Ok(Joined::Run {
                task,
                result,
                failure,
            }) => {
                if let Some(task) = task {
                    self.unregister(&task, result.is_err());
                }
                match result.as_ref() {
                    Ok(Outcome::Blocked(_)) => workers.report.blocked += 1,
                    Ok(_) => workers.report.completed += 1,
                    Err(_) if failure == Some(WorkerFailure::Fatal) => workers.report.failed += 1,
                    Err(_) => {}
                }
                // Keep unexpected errors for the owner even if the response
                // receiver disappeared. A refusal before a claim has no
                // custody or runtime failure for the owner to settle.
                if result.is_err() && failure != Some(WorkerFailure::RequestRefused) {
                    workers.retained.push(result);
                }
            }
            Ok(Joined::Disposal) => workers.disposals -= 1,
            Err(_error) => {
                #[cfg(test)]
                if _error.is_cancelled() {
                    workers.report.cancelled_joins += 1;
                }
                workers.report.failed += 1;
                // An unwound or aborted worker proved no reap.
                self.continuations
                    .reaps_pending
                    .fetch_add(1, Ordering::AcqRel);
                self.failed.store(true, Ordering::Release);
            }
        }
    }
    fn admission_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// Admission for a claim that launches no local child: the same serial
    /// gate, restart-recovery and finish-replay refusals as a local dispatch.
    /// The caller holds the guard through its claim transaction.
    pub(super) async fn admit_claim(
        &self,
    ) -> Result<std::result::Result<tokio::sync::OwnedMutexGuard<()>, Blocked>> {
        self.admit_gate(true).await
    }
    /// The saved switch writer excludes both claim routes, also while draining
    /// an admitted off after Stop. This takes the gate without admitting a claim.
    pub(super) async fn switch_gate(&self) -> tokio::sync::OwnedMutexGuard<()> {
        lock_serial(self.serial.clone()).await
    }

    /// The same gate for R37 and R38, which start no work: a reap still
    /// pending refuses new claims, not the owner's next cancel or pause.
    pub(super) async fn admit_transition(
        &self,
    ) -> Result<std::result::Result<tokio::sync::OwnedMutexGuard<()>, Blocked>> {
        self.admit_gate(false).await
    }
    /// Exclude claims and finishes while preparing an agent stop. This path
    /// does not replay parked work before checking the requested execution.
    pub(super) async fn agent_stop_gate(
        &self,
    ) -> std::result::Result<tokio::sync::OwnedMutexGuard<()>, crate::NativeReadError> {
        let gate = self.serial.clone().lock_owned().await;
        if self.closed.load(Ordering::Acquire) || self.admission_failed() {
            return Err(crate::NativeReadError::Stopping);
        }
        Ok(gate)
    }
    /// The finish owner's custody of `run`, only while it holds nothing of that
    /// run's finish. A parked finish may own output that no collector has any
    /// more, and a lookup that fails counts as held. Take it under the stop gate
    /// and keep it through the write that releases the lease.
    pub(super) async fn agent_stop_custody(
        &self,
        run: &str,
    ) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        self.finish.custody_free(run).await
    }
    async fn admit_gate(
        &self,
        claim: bool,
    ) -> Result<std::result::Result<tokio::sync::OwnedMutexGuard<()>, Blocked>> {
        let unanswered = std::future::ready(None::<std::convert::Infallible>);
        Ok(self
            .admit(claim, unanswered, None)
            .await?
            .map(AtGate::into_gate))
    }
    /// `answered` is asked as soon as the gate is held, before any refusal
    /// that follows the wait for it.
    async fn admit<T>(
        &self,
        claim: bool,
        answered: impl std::future::Future<Output = Option<T>>,
        cancel: Option<(&str, &Caller, &super::cancel::Seen)>,
    ) -> Result<std::result::Result<AtGate<T>, Blocked>> {
        let refused = || {
            self.closed.load(Ordering::Acquire)
                || self.admission_failed()
                || (claim && self.continuations.claims_held())
        };
        if refused() {
            return Err(Error::Stopped);
        }
        #[cfg(test)]
        if let Some(probe) = &self.bound_test {
            probe.observe_claim_wait();
        }
        #[cfg(test)]
        self.claim_gate
            .arrived
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Only a cancel passes `cancel`: it is admitted and does not yet wait.
        #[cfg(feature = "joined-cut-barrier")]
        if cancel.is_some() {
            hold_at(&self.continuations.joined_cuts.before_cancel_gate).await;
        }
        let gate = lock_serial(self.serial.clone()).await;
        #[cfg(test)]
        self.claim_gate
            .passed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(answer) = answered.await {
            return Ok(Ok(AtGate::Answered(answer)));
        }
        if refused() {
            return Err(Error::Stopped);
        }
        if self.continuations.disposals.pending() {
            return Ok(Err(Blocked::Recovery));
        }
        if let Some(authority) = &self.authority {
            // The admission sample is the typed stop (E148), not StaleEpoch.
            sampled(authority)?;
        }
        if claim
            && self
                .continuations
                .withdrawn_child_pending(&self.deps)
                .await?
        {
            return Ok(Err(Blocked::Recovery));
        }
        let (report, FinishGate(gate)) = replay(&self.finish, FinishGate(gate)).await?;
        if !report.claims_allowed() {
            return Ok(Err(Blocked::Recovery));
        }
        let selected = match cancel {
            Some((task, caller, _)) => self.selected_peer_cancel(task, caller).await?,
            None => None,
        };
        if self
            .continuations
            .earlier_leases(
                &self.deps,
                &self.finish.parked_leases().await,
                selected.as_ref().map(|peer| &peer.lease),
            )
            .await?
            .uncleared
        {
            return Ok(Err(Blocked::Recovery));
        }
        if let Some((_, _, seen)) = cancel {
            let _ = seen.peer.set(selected);
        }
        Ok(Ok(AtGate::Held(gate)))
    }

    /// Only the owner's own target may be exempted from restart admission.
    /// The selected identity is passed to the closing writer for revalidation.
    async fn selected_peer_cancel(
        &self,
        task: &str,
        caller: &Caller,
    ) -> Result<Option<PeerReservation>> {
        if !matches!(caller.principal, Principal::Owner { .. }) {
            return Ok(None);
        }
        let view = self.deps.storage.read(caller.clone()).await?;
        let Some(lease) = view.read_lease(task).await? else {
            return Ok(None);
        };
        let Some((alias, key)) = run_cap::peer_key(&lease) else {
            return Ok(None);
        };
        let row = match view.read_peer_reservation(alias, key).await {
            Err(StoreError::StaleEpoch) => return Ok(None),
            result => result?,
        };
        Ok(row
            .filter(|row| {
                row.state != PeerReservationState::Closed
                    && row.reservation.alias == alias
                    && row.reservation.execution_key == key
                    && same_claim(&row.reservation.lease, &lease)
            })
            .map(|row| row.reservation))
    }
    /// `admit_claim` for a claim of `task`, which a pending removal of its
    /// workspace also refuses (E451). `answered` looks for what the request
    /// was answered with while it waited: an answer outranks the refusals that
    /// follow the wait, and comes without the gate (SR-1).
    pub(super) async fn admit_task_claim_unless<T>(
        &self,
        task: &str,
        answered: impl std::future::Future<Output = Option<T>>,
    ) -> Result<std::result::Result<AtGate<T>, Blocked>> {
        Ok(match self.admit(true, answered, None).await? {
            Ok(AtGate::Held(_))
                if self.continuations.unproven_holds(task, None).await
                    || self.finish.removal_pending(task).await =>
            {
                Err(Blocked::Recovery)
            }
            admitted => admitted,
        })
    }
    /// [`Self::admit_task_claim_unless`] with nothing to answer.
    #[cfg(test)]
    pub(super) async fn admit_task_claim(
        &self,
        task: &str,
    ) -> Result<std::result::Result<tokio::sync::OwnedMutexGuard<()>, Blocked>> {
        let unanswered = std::future::ready(None::<std::convert::Infallible>);
        let admitted = self.admit_task_claim_unless(task, unanswered).await?;
        Ok(admitted.map(AtGate::into_gate))
    }
    /// `admit_transition` for a cancel, which also says in `waited` whether the
    /// request passed the check before its wait. Only such a request can have
    /// been refused by what happened while it waited (#1591).
    pub(super) async fn admit_transition_noting(
        &self,
        task: &str,
        caller: Option<&Caller>,
        seen: &super::cancel::Seen,
        waited: &mut bool,
    ) -> Result<std::result::Result<tokio::sync::OwnedMutexGuard<()>, Blocked>> {
        // `admit` asks this only once the gate is held.
        let held = async {
            *waited = true;
            None::<std::convert::Infallible>
        };
        let cancel = (task, caller.unwrap_or(&self.deps.caller), seen);
        Ok(self
            .admit(false, held, Some(cancel))
            .await?
            .map(AtGate::into_gate))
    }
    /// Close admission for good as a lost or failed worker does.
    #[cfg(test)]
    pub(super) fn fail_admission(&self) {
        self.failed.store(true, Ordering::Release);
    }
    /// Refuse new claims as an unproven child's reap does, for a test that
    /// forces a refusal on a start already waiting at the gate.
    #[cfg(test)]
    pub(super) fn hold_claims(&self, held: bool) {
        let pending = &self.continuations.reaps_pending;
        if held {
            pending.fetch_add(1, Ordering::AcqRel);
        } else {
            pending.fetch_sub(1, Ordering::AcqRel);
        }
    }
    pub(super) async fn cancel(&self, task: &str) -> bool {
        let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(token) = cancels.get(task) {
            token.cancel()
        } else {
            false
        }
    }
    /// The live original child of `task`, while this lifecycle supervises it.
    pub(super) fn supervision(&self, task: &str) -> Option<super::assembly::Supervision> {
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(task)?
            .supervision()
    }
    /// Every run that starts from here on retains its output through
    /// `retainer`. The first call decides.
    pub(super) fn retain_through(&self, retainer: Retainer) {
        let _ = self.continuations.retainer.set(retainer);
    }
    pub(super) fn timed_out_output(&self) -> BTreeSet<String> {
        self.continuations
            .timed_out_output
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
    /// Stored receipts are read from `storage` past the writer's drain cutoff.
    /// The first call decides.
    pub(super) fn receipts_from(&self, storage: Arc<dyn start::Receipts>) {
        let _ = self.continuations.receipts.set(storage);
    }
    pub(super) fn stage_prompts_with(&self, staging: Arc<dyn PromptStaging>) {
        let installed = self.continuations.prompt_staging.set(staging).is_ok();
        assert!(installed, "one prompt stager per lifecycle");
    }

    /// Arm the holds of #1591 on this runtime (E925).
    #[cfg(feature = "joined-cut-barrier")]
    pub(super) fn arm_joined_cuts(
        &self,
        before_merge_warning: Option<JoinedCut>,
        before_merge_git: Option<JoinedCut>,
        before_cancel_gate: Option<JoinedCut>,
    ) {
        let cuts = &self.continuations.joined_cuts;
        for (slot, cut) in [
            (&cuts.before_merge_warning, before_merge_warning),
            (&cuts.before_merge_git, before_merge_git),
            (&cuts.before_cancel_gate, before_cancel_gate),
        ] {
            *slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = cut;
        }
    }
    /// Worktree merges record their warning through `markers`. The first call
    /// decides.
    pub(super) fn mark_merges(&self, markers: Arc<dyn super::completion::MergeMarkers>) {
        let _ = self.continuations.markers.set(markers);
    }
    /// Every start that reaches the claim gate from here on asks `switch`. The
    /// first call decides.
    pub(super) fn ask_switch(&self, switch: Arc<dyn SavedDispatch>) {
        let _ = self.continuations.switch.set(switch);
    }
    pub(super) fn ask_controls(&self, controls: Arc<joined_controls::Controls>) {
        let installed = self.continuations.switch_controls.set(controls).is_ok();
        assert!(installed, "one controls book per lifecycle");
    }

    /// Every local start that reaches its claim from here on measures `disk`
    /// first (R85). The first call decides.
    pub(super) fn ask_disk(&self, disk: Arc<DiskAdmission>) {
        let _ = self.continuations.disk.set(disk);
    }

    /// What the saved switch refuses a start of `origin` with, for a route that
    /// claims outside this coordinator; `None` lets it go on, as does a runtime
    /// that asks no switch. Ask under [`Self::admit_task_claim_unless`] and
    /// hold that gate through the claim's commit (R44).
    pub(super) async fn switch_refusal(&self, origin: Origin) -> Option<joined_controls::Refusal> {
        self.continuations.switch_refusal(origin).await
    }
    /// The authority of a bound runtime, which opens the timer's expiry writer.
    pub(super) fn authority(&self) -> Option<&Arc<Authority>> {
        self.authority.as_ref()
    }

    pub(super) async fn stop_cancelled(
        &self,
        stops: &super::process_stop::Stops,
        id: u64,
        run: &str,
    ) -> bool {
        match &self.authority {
            Some(authority) => stops.cancel(&self.deps, authority, id, run).await,
            None => false,
        }
    }
    /// Sample before waiting for the gate. Reaping has already withdrawn the
    /// process publication when completion starts workspace work.
    pub(super) async fn cancel_observed_run(
        &self,
        task: &str,
    ) -> orch_core::store::Result<Option<String>> {
        let retained = self
            .retained_runs()
            .into_iter()
            .filter(|(lease, _)| lease.task == task)
            .max_by_key(|(lease, _)| lease.epoch);
        let Some((lease, _)) = retained else {
            return Ok(None);
        };
        let view = self.deps.storage.read(self.deps.caller.clone()).await?;
        Ok(view
            .read_lease(task)
            .await?
            .filter(|current| super::start::same_lease(current, &lease))
            .map(|current| current.run))
    }
    /// #1591: a cancel that saw a run before it waited is still owed that run's
    /// merge warning when the worker's failed Git has since closed admission.
    /// The fence stays closed to everything else, and Stop keeps its own answer.
    pub(super) async fn refuse_waiting_cancel(
        &self,
        cancellation: &super::cancel::Transaction,
        order: super::cancel::Order,
    ) -> orch_core::store::Result<Option<super::cancel::Outcome>> {
        if !self.admission_failed() || order.seen.waiting_run.get().is_none() {
            return Ok(None);
        }
        let _gate = lock_serial(self.serial.clone()).await;
        let Ok(_releasing) = self.hold_release().await else {
            return Ok(None);
        };
        cancellation.refuse_waiting(order).await
    }
    /// R37 for a task that this runtime may be running: the run's retained
    /// output is settled before the cancel releases its lease. `gate` is the
    /// transition gate, which the release keeps until it has its answer and has
    /// dropped what it ended, also when this caller stops waiting.
    pub(super) async fn cancel_retained(
        &self,
        gate: tokio::sync::OwnedMutexGuard<()>,
        cancellation: Arc<super::cancel::Transaction>,
        request: impl Into<super::cancel::Order>,
    ) -> orch_core::store::Result<super::cancel::Outcome> {
        let order = request.into();
        let releasing = self.hold_release().await?;
        // Epochs rise with each claim of a task, so the greatest one is the
        // only run whose lease can stand. A stale left run may sort before it.
        let retained = self
            .retained_runs()
            .into_iter()
            .filter(|(lease, _)| lease.task == order.task)
            .max_by_key(|(lease, _)| lease.epoch);
        if let Some(reservation) = order.seen.peer.get().and_then(Option::as_ref).cloned() {
            if retained.is_some()
                || self.continuations.unproven_holds(&order.task, None).await
                || self.finish.removal_pending(&order.task).await
            {
                return Ok(super::cancel::Outcome::RecoveryPending);
            }
            let finish = self.finish.clone();
            let peer = self
                .continuations
                .cancel_peers
                .get()
                .and_then(std::sync::Weak::upgrade);
            return super::finish::collector::joined(tokio::spawn(async move {
                let _holds = (gate, releasing);
                let Some(custody) = finish.custody_free(&reservation.lease.run).await else {
                    return Ok(super::cancel::Outcome::RecoveryPending);
                };
                let number = peer
                    .as_ref()
                    .and_then(|peer| peer.aliases.registered_number(&reservation.alias));
                let outcome = cancellation.apply(order).await;
                drop(custody);
                if matches!(outcome, Ok(super::cancel::Outcome::Cancelled))
                    && let Some(peer) = peer
                {
                    peer.finish_owner_cancel(reservation, number).await;
                }
                outcome
            }))
            .await;
        }
        self.release_retained((gate, releasing), cancellation, order, retained)
            .await
    }

    pub(super) fn cancel_peers_with(&self, peer: &Arc<PeerRuns>) {
        assert!(
            self.continuations
                .cancel_peers
                .set(Arc::downgrade(peer))
                .is_ok()
        );
    }
    pub(super) fn live_events(
        &self,
        task: &str,
        run: &str,
    ) -> Vec<orch_core::store::events::SequencedEvent> {
        let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        let Some(control) = cancels.get(task) else {
            return vec![];
        };
        if control
            .supervision()
            .is_none_or(|supervision| supervision.run != run)
        {
            return vec![];
        }
        control
            .live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot()
    }
    pub(super) async fn finish_report(&self) -> FinishReport {
        self.finish.report().await
    }

    #[cfg(test)]
    pub(super) async fn lock_finish_exhaustion(&self) -> tokio::sync::MappedMutexGuard<'_, bool> {
        self.finish.lock_exhaustion().await
    }

    pub(super) async fn drain(&self) -> Report {
        let mut workers = self.workers.lock().await;
        while let Some(result) = workers.tasks.join_next().await {
            self.joined(&mut workers, result);
        }
        // A failed read leaves the last count standing.
        let _ = self
            .continuations
            .earlier_leases(&self.deps, &[], None)
            .await;
        workers.report.restart_remaining =
            self.continuations.restart_remaining.load(Ordering::Acquire);
        workers.report.pending_disposals = self.continuations.disposals.len();
        workers.report.finish = self.finish.joined_report().await;
        workers.report.clone()
    }
    pub(super) async fn take_results(&self) -> Vec<Completion> {
        let mut workers = self.workers.lock().await;
        std::mem::take(&mut workers.retained)
    }
    pub(super) fn arm_worker_shutdown(&self, cutoff: tokio::time::Instant, arm: impl FnOnce()) {
        let controls = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        // Freeze release through the same locks that publish it. No reaper
        // receives TERM from this stop before its worker can classify the exit.
        let phases: Vec<_> = controls
            .values()
            .map(|control| {
                (
                    control,
                    control.phase.lock().unwrap_or_else(|e| e.into_inner()),
                )
            })
            .collect();
        for (control, phase) in &phases {
            if !matches!(**phase, ControlPhase::Completing)
                && (matches!(**phase, ControlPhase::Reaped)
                    || control.child_unreaped.load(Ordering::Relaxed))
            {
                let _ = control.shutdown_cutoff.set(cutoff);
            }
        }
        self.finish.arm_shutdown(cutoff);
        arm();
        for (control, _) in &phases {
            if control.shutdown_cutoff.get().is_some() {
                control.shutdown_armed.cancel();
            }
        }
    }

    /// The instant armed for the workers by the stop, if one is armed.
    #[cfg(test)]
    pub(super) fn worker_cutoff(&self) -> Option<tokio::time::Instant> {
        self.finish.shutdown_cutoff()
    }

    pub(super) async fn shutdown(&self) -> Report {
        self.closed.store(true, Ordering::Release);
        // An armed Stop owns the live tickets until the writer cutoff. An
        // unarmed shutdown still cancels disposal immediately.
        let cutoff = self.finish.shutdown_cutoff();
        if cutoff.is_none() {
            self.continuations.disposals.stop();
        }
        {
            let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
            for control in cancels.values() {
                if control.shutdown_cutoff.get().is_none() {
                    control.cancel();
                }
            }
        }
        let drain = async {
            let expiry = self.expiry_pass.lock().await;
            (expiry, self.drain().await)
        };
        tokio::pin!(drain);
        let (_expiry, mut report) = if let Some(cutoff) = cutoff {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(cutoff) => {
                    self.continuations.disposals.stop();
                    drain.await
                }
                report = &mut drain => report,
            }
        } else {
            drain.await
        };
        self.continuations.disposals.stop();
        report.stopping = true;
        // Every worker is joined, so no new mail task can start.
        drop(self.continuations.mail_writes.write().await);
        drop(self.continuations.releases.write().await);
        // Own workers are joined and no release is in flight. A late own
        // finish may still hold a lease for spool replay. This pass only
        // reconciles the earlier generations' startup inventory (E761).
        report.survivors = self.reconcile_survivors().await;
        report.restart_remaining = self.continuations.restart_remaining.load(Ordering::Acquire);
        if (report.survivors.inventory_failed || !report.survivors.open.is_empty())
            && report.restart_remaining == 0
        {
            report.failed += 1;
        }
        match self.finish.shutdown().await {
            Ok(finish) => {
                if finish.unspooled > 0 {
                    for run in self.finish.unsafe_finishes().await {
                        tracing::error!(run_id = %run, "worker finish has no durable record at shutdown");
                    }
                }
                report.finish = finish;
            }
            Err(_) => report.failed += 1,
        }
        report
    }
}
struct Selected {
    task: Record,
    agent: Record,
    tasks: Vec<Task>,
    agents: Vec<Agent>,
    preapproval: bool,
}
pub(super) async fn rows(
    view: &dyn orch_core::store::ReadSnapshot,
    filter: Filter,
) -> Result<Vec<Record>> {
    let mut request = PageRequest::default();
    let mut records = Vec::new();
    loop {
        let page = view.list(&filter, &request).await?;
        records.extend(page.items);
        let Some(next) = page.next_cursor else {
            return Ok(records);
        };
        request.cursor = Some(next);
    }
}
fn publish_exhaustion(deps: &Dependencies, events: Vec<orch_domain::OrchestratorEvent>) -> Outcome {
    let affected = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                orch_domain::OrchestratorEvent::TaskStatusChanged { .. }
            )
        })
        .count();
    for event in events {
        deps.events.emit(event);
    }
    Outcome::Exhausted(affected)
}
async fn select(
    deps: &Dependencies,
    request: &Dispatch,
) -> Result<std::result::Result<Selected, Blocked>> {
    let view = deps.storage.read(deps.caller.clone()).await?;
    let Some(task) = view.get(EntityKind::Task, &request.task).await? else {
        return Ok(Err(Blocked::Unavailable));
    };
    let Some(agent) = view.get(EntityKind::Agent, &request.agent).await? else {
        return Ok(Err(Blocked::Unavailable));
    };
    let (Entity::Task(t), Entity::Agent(a)) = (&task.entity, &agent.entity) else {
        return Ok(Err(Blocked::Unavailable));
    };
    if t.awaits_approval()
        || a.status != orch_domain::AgentStatus::Idle
        || a.current_task.is_some()
        || t.assignee.as_ref().is_some_and(|id| id != &a.id)
    {
        return Ok(Err(Blocked::Unavailable));
    }
    if a.remote.is_some() {
        return Ok(Err(Blocked::Remote));
    }
    // A remote-controlled task is an inbound mirror. It runs locally only while
    // its own controller is the admitted inbound session; any other such task,
    // including one left behind by an earlier controller, stays refused.
    if let Some(controller) = controller_of(t)
        && !deps
            .inbound
            .as_ref()
            .and_then(|inbound| inbound.upgrade())
            .is_some_and(|inbound| inbound.dispatchable(controller))
    {
        return Ok(Err(Blocked::Remote));
    }
    let tasks = match task_blocker(view.as_ref(), t).await? {
        Ok(tasks) => tasks,
        Err(blocked) => return Ok(Err(blocked)),
    };
    let preapproval = start::preapproval(view.get(EntityKind::Config, "preapproval").await?)?;
    let agents = rows(view.as_ref(), Filter::Agents)
        .await?
        .into_iter()
        .filter_map(|r| {
            if let Entity::Agent(a) = r.entity {
                Some(*a)
            } else {
                None
            }
        })
        .collect();
    Ok(Ok(Selected {
        task,
        agent,
        tasks,
        agents,
        preapproval,
    }))
}
/// What keeps a task from starting on any agent: an unmet dependency, an
/// overlapping scope or a paused goal. Returns every task on success.
pub(super) async fn task_blocker(
    view: &dyn orch_core::store::ReadSnapshot,
    t: &Task,
) -> Result<std::result::Result<Vec<Task>, Blocked>> {
    let tasks: Vec<_> = rows(
        view,
        Filter::Tasks {
            status: None,
            goal: None,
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
    .collect();
    if orch_domain::is_blocked(t, tasks.as_slice()) {
        return Ok(Err(Blocked::Dependency));
    }
    if tasks.iter().any(|other| {
        other.id != t.id
            && other.status == TaskStatus::InProgress
            && orch_domain::scopes_overlap(t.scope.as_deref(), other.scope.as_deref())
    }) {
        return Ok(Err(Blocked::Scope));
    }
    if let Some(goal) = &t.goal_id
        && let Some(row) = view.get(EntityKind::Goal, goal).await?
        && matches!(row.entity,Entity::Goal(g) if g.status==orch_domain::GoalStatus::Paused)
    {
        return Ok(Err(Blocked::Goal));
    }
    Ok(Ok(tasks))
}
async fn replay(finish: &Arc<Owner>, mut gate: FinishGate) -> Result<(FinishReport, FinishGate)> {
    loop {
        let recovered = finish
            .recover_with_gate(gate, |owner| async move {
                // A replayed finish has no independent evidence of the branch its
                // attempt used: the task proof is mutable and nothing else binds a
                // branch to the attempt (#834). Every acknowledged replay ticket is
                // therefore refused before any conversion or workspace call; its
                // intent stays pending and the count joins the shared report.
                let refused = owner.replay_disposals().await.len();
                if refused != 0 {
                    tracing::warn!("recovered workspace disposal requires resolution");
                }
                Handoff { refused }
            })
            .await;
        let (report, returned) = match recovered {
            Ok(answer) => answer,
            Err(failure) => {
                // A failed inventory keeps the count it reached: say so before the
                // failure is returned and the pass is lost.
                note_unowned(&finish.report().await);
                return Err(Error::Finish {
                    failure,
                    primary: None,
                });
            }
        };
        gate = returned;
        note_unowned(&report);
        // No further pass moves a spent counter, so a completed one ends here.
        if report.claims_allowed()
            || report.recovery_required
            || report.failed
            || (report.counter_exhausted && report.recovered && report.active == 0)
        {
            return Ok((report, gate));
        }
        tokio::task::yield_now().await;
    }
}
/// Fixed text and counts only, never an identity, payload, path or error text
/// (#834). A failed inventory is reported too: a bound startup that fails on it
/// returns before it can yield a runtime, so this is where its counts survive.
fn note_unowned(report: &FinishReport) {
    if report.unowned_removals != 0 || report.inventory_incomplete {
        tracing::warn!(
            unowned_removals = report.unowned_removals,
            inventory_incomplete = report.inventory_incomplete,
            held_acknowledgements = report.held_acknowledgements,
            awaiting_handoff = report.awaiting_handoff,
            refused_replays = report.refused_replays,
            claims_allowed = report.claims_allowed(),
            "pending workspace removals need resolution"
        );
    }
}
fn request_hash(request: &Dispatch) -> Result<String> {
    let body = serde_json::to_vec(&("run.start", &request.task, &request.agent, request.explicit))
        .map_err(|_| StoreError::Unrepresentable)?;
    Ok(crate::container::held_launch::request_hash(&body))
}

/// The SQLite collector treated a message on any Error event as a run failure.
/// Keep that fallback for ambiguous reports, but let a provider completion
/// supersede it at any exit status, as the legacy collector does. The stream
/// independently raises explicitly failed results and owns the adapter's
/// final verdict.
fn is_reported_completion(adapter: &str, event: &orch_core::adapter::AgentEvent) -> bool {
    match adapter {
        "codex" => event.data["raw"]["type"].as_str() == Some("turn.completed"),
        "grok" => event.data["raw"]["type"].as_str() == Some("end"),
        "opencode" => matches!(event.data["reason"].as_str(), Some("stop" | "length")),
        "claude" => event.data["type"].as_str() == Some("result") && event.error_kind.is_none(),
        "cursor" => {
            event.data["type"].as_str() == Some("result")
                && event.data["is_error"].as_bool() != Some(true)
        }
        _ => false,
    }
}

/// The reservation of one new local start. Its final admission is refused once
/// the provider is closed, which a seal does before the spawn tracker closes.
/// An admitted start keeps its admission, and the other reservations of the
/// provider, which finishing an admitted run takes, are not refused.
struct NewStart {
    reservation: Box<dyn SpawnReservation>,
    provider: Arc<dyn SpawnAdmission>,
    admitted: bool,
}

impl SpawnReservation for NewStart {
    fn try_admit(&mut self) -> bool {
        // The held launch asks again, after the claim.
        if !self.admitted && self.provider.is_closed() {
            return false;
        }
        self.admitted = self.reservation.try_admit();
        self.admitted
    }

    fn enter(self: Box<Self>) -> Box<dyn SpawnScope> {
        self.reservation.enter()
    }
}

#[cfg(test)]
mod new_start_tests {
    use super::*;
    use orch_core::process::NoopSpawnAdmission;

    struct Provider(AtomicBool);

    #[async_trait::async_trait]
    impl SpawnAdmission for Provider {
        async fn reserve(&self) -> Box<dyn SpawnReservation> {
            NoopSpawnAdmission.reserve().await
        }

        fn is_closed(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    async fn new_start(provider: &Arc<Provider>) -> NewStart {
        NewStart {
            reservation: provider.reserve().await,
            provider: provider.clone(),
            admitted: false,
        }
    }

    #[tokio::test]
    async fn a_closed_provider_refuses_a_new_start_and_not_an_admitted_one() {
        let provider = Arc::new(Provider(AtomicBool::new(false)));
        let mut admitted = new_start(&provider).await;
        assert!(admitted.try_admit());
        let mut waiting = new_start(&provider).await;

        provider.0.store(true, Ordering::Release);

        assert!(admitted.try_admit(), "the held launch asks again");
        assert!(!waiting.try_admit());
    }
}

/// A worker that did not send Released still owes its start decision.
fn report_unreleased(began: Option<oneshot::Sender<Began>>, result: &Completion) {
    if let Some(began) = began {
        let decision = match result.as_ref() {
            Ok(Outcome::Replay(run)) => Began::Replayed { run: run.clone() },
            _ => Began::Ended(super::assembly::Completion(result.clone())),
        };
        let _ = began.send(decision);
    }
}

fn agent_launch_params(
    task: &Task,
    agent: &Agent,
    display: &str,
    prompt: String,
    system_prompt: Option<String>,
    config: AgentConfig,
    cancel: CancellationToken,
) -> ExecuteParams {
    let mut env = agent
        .config
        .env
        .clone()
        .unwrap_or_default()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    env.insert("ORCH_AGENT_ID".into(), agent.id.clone());
    env.insert("ORCH_AGENT_NAME".into(), agent.name.clone());
    env.insert("ORCH_TASK_ID".into(), task.id.clone());
    ExecuteParams {
        prompt,
        system_prompt,
        workspace: display.into(),
        env,
        // Use the same mirror classification as admission. The launch layer
        // applies the worker's passthrough and then the explicit overlay.
        inherit_env: if controller_of(task).is_some() {
            EnvInheritance::WithoutSecrets
        } else {
            EnvInheritance::Full
        },
        config,
        cancel,
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the admitted start's own state, handed to its job"
)]
async fn execute(
    deps: Arc<Dependencies>,
    finish: Arc<Owner>,
    serial: Arc<Mutex<()>>,
    request: Dispatch,
    origin: Origin,
    control: Arc<Control>,
    authority: Option<Arc<crate::container::restart_authority::Authority>>,
    continuations: Arc<Continuations>,
    began: &mut Option<oneshot::Sender<Began>>,
) -> Result<Outcome> {
    let token = control.token.clone();
    let controls = control.gate.get().cloned();
    let gate = lock_serial(serial.clone()).await;
    // SR-1: a receipt committed during that wait is looked for before anything
    // below can refuse. A lookup that could not tell confers nothing: the
    // refusals keep their place and its failure is raised after them.
    let hash = request_hash(&request)?;
    let undecided = match start::retrieve_start(
        deps.storage.as_ref(),
        continuations.receipts.get().map(Arc::as_ref),
        deps.caller.clone(),
        request.key.clone(),
        hash.clone(),
        deps.clock.now_ms(),
    )
    .await
    {
        Ok(Some(receipt)) => {
            if let (Some(controls), Some(run)) = (&controls, &receipt) {
                controls.observe(run);
            }
            return Ok(Outcome::Replay(receipt));
        }
        // A changed body under a live key is an answer too.
        Err(error @ StartError::RequestKeyConflict) => {
            return Err(Error::Start(Box::new(error)));
        }
        answer => answer.map(drop),
    };
    if continuations.claims_held() || continuations.disposals.pending() {
        return Ok(Outcome::Blocked(Blocked::Recovery));
    }
    if let Some(authority) = &authority {
        sampled(authority)?;
    }
    if continuations.withdrawn_child_pending(&deps).await? {
        return Ok(Outcome::Blocked(Blocked::Recovery));
    }
    let (report, FinishGate(gate)) = replay(&finish, FinishGate(gate)).await?;
    if !report.claims_allowed() {
        return Ok(Outcome::Blocked(Blocked::Recovery));
    }
    let parked = finish.parked_leases().await;
    let earlier = continuations.earlier_leases(&deps, &parked, None).await?;
    if earlier.uncleared {
        return Ok(Outcome::Blocked(Blocked::Recovery));
    }
    undecided.map_err(|error| Error::Start(Box::new(error)))?;
    if token.is_cancelled() {
        return Ok(Outcome::Cancelled);
    }
    // R44: a receipt replays first, then the seal refuses, then the saved
    // switch. It is read under the claim gate, held from here through the
    // claim's commit, so a save made under that gate cannot fall in between.
    // A refusal is a start not made: nothing is written and no retry is spent.
    if continuations.switch.get().is_some()
        || continuations.switch_controls.get().is_some()
        || matches!(origin, Origin::Batch(_))
    {
        let refusal = if deps.admission.is_closed() {
            Some(joined_controls::Refusal::ShuttingDown)
        } else {
            continuations.switch_refusal(origin).await
        };
        if let Some(refusal) = refusal {
            return Ok(Outcome::Blocked(Blocked::Controls(refusal)));
        }
    }
    // Refused before selection, whatever the two rows now say: a spent retry
    // budget would otherwise take the task to the exhaustion writer.
    if earlier
        .matched
        .iter()
        .chain(&parked)
        .any(|lease| lease.task == request.task || lease.agent == request.agent)
        || continuations
            .unproven_holds(&request.task, Some(&request.agent))
            .await
        || finish.removal_pending(&request.task).await
    {
        return Ok(Outcome::Blocked(Blocked::Recovery));
    }
    let selected = match select(&deps, &request).await? {
        Ok(selected) => selected,
        Err(reason) => return Ok(Outcome::Blocked(reason)),
    };
    if controls
        .as_ref()
        .is_some_and(|controls| !controls.matches_selection(&selected.task, &selected.agent))
    {
        return Ok(Outcome::Blocked(Blocked::Unavailable));
    }
    let Entity::Task(task) = &selected.task.entity else {
        unreachable!()
    };
    let Entity::Agent(agent) = &selected.agent.entity else {
        unreachable!()
    };
    if let Some(controls) = &controls {
        controls.bind_preapproval(selected.preapproval);
    }
    let task = task.clone();
    let agent = agent.clone();
    let clock = Instant::now();
    let capability = Arc::new(std::sync::Mutex::new(None));
    let prepared_capability = capability.clone();
    let mail = Arc::new(std::sync::Mutex::new(Vec::new()));
    let prepared_mail = mail.clone();
    let launched = Arc::new(std::sync::Mutex::new(None));
    let prepared_launched = launched.clone();
    let collector = Arc::new(std::sync::Mutex::new(Collector::default()));
    let prepared_collector = collector.clone();
    // Every write of the start (claim, Running publication, the readback that
    // precedes the release) is ordered with the stop. The ordinary Failed
    // finish of a start is not: it goes through the finish owner (C-1).
    let fence = authority
        .as_ref()
        .map(|authority| authority.fence(deps.storage.clone()));
    let completions_waiting = &continuations.completions_waiting;
    let retainer = continuations.retainer.get().cloned();
    let prompt_staging = continuations.prompt_staging.get();
    // The spawn reservation is the last wait before the claim's write.
    let reservation = deps.admission.reserve().await;
    // R85: measured under the claim gate, after every replay and before the
    // final seat, so it precedes each write of this start. A refusal is a start
    // not made. Whatever stops starts is asked again after the sample.
    if let Some(disk) = continuations.disk.get() {
        let book = continuations.switch_controls.get();
        let stopped = async {
            let published = async {
                match book {
                    Some(book) => book.fences().stopped().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = token.cancelled() => {}
                () = published => {}
            }
        };
        let fences = async {
            if token.is_cancelled() {
                return Some(Ok(Outcome::Cancelled));
            }
            let refusal = if deps.admission.is_closed() {
                Some(joined_controls::Refusal::ShuttingDown)
            } else {
                continuations.switch_refusal(origin).await
            };
            if let Some(refusal) = refusal {
                return Some(Ok(Outcome::Blocked(Blocked::Controls(refusal))));
            }
            authority
                .as_deref()
                .and_then(|authority| sampled(authority).err())
                .map(Err)
        };
        match disk.hold(stopped, fences).await {
            None => {}
            Some(Held::Fence(outcome)) => return outcome,
            Some(Held::Floor(floor)) => {
                return Ok(Outcome::Blocked(match floor {
                    Floor::Low => Blocked::DiskFloor,
                    Floor::Unavailable => Blocked::DiskUnavailable,
                }));
            }
            Some(Held::Stopped) => {
                return Ok(Outcome::Blocked(Blocked::Controls(
                    joined_controls::Refusal::ShuttingDown,
                )));
            }
        }
    }
    let gate = StartingChild {
        _gate: gate,
        control: &control,
        armed: true,
    };
    let started = start::start_adapter_lifecycle_gated(
        start::StartContext {
            storage: match &fence {
                Some(fence) => fence.as_ref(),
                None => deps.storage.as_ref(),
            },
            caller: deps.caller.clone(),
            scratch: deps.scratch.clone(),
            diagnostic_limit: 100,
            cancellation: token.clone(),
            owned: true,
        },
        start::StartRequest {
            selection: super::super::claim_v2::ClaimRequest {
                task_id: request.task.clone(),
                task_revision: selected.task.revision,
                agent_id: request.agent.clone(),
                agent_revision: selected.agent.revision,
                run_id: deps.ids.generate("run"),
                now_ms: deps.clock.now_ms(),
            },
            explicit: request.explicit,
            key: request.key,
            request_sha256: hash,
        },
        Box::new(NewStart {
            reservation,
            provider: deps.admission.clone(),
            admitted: false,
        }),
        |reader| {
            std::io::copy(reader, &mut std::io::sink()).map_err(|e| {
                orch_core::store::retries::stream::RetryStreamError::Store(StoreError::Backend(
                    orch_core::Error::other(e.to_string()),
                ))
            })?;
            Ok(())
        },
        |mut prepared| {
            if let Some(decision) = control
                .registration
                .as_ref()
                .and_then(|start| start.decision.upgrade())
            {
                // The task's claim committed. A competing round can skip it
                // even while we are still preparing the child.
                decision.send_replace(Some(StartDisposition::Occupied));
            }
            let authority = authority.clone();
            let deps = deps.clone();
            let token = token.clone();
            let control = control.clone();
            let retainer = retainer.clone();
            async move {
                let (Entity::Task(task), Entity::Agent(agent)) =
                    (&prepared.task.entity, &prepared.agent.entity)
                else {
                    return Err(StoreError::Unrepresentable.into());
                };
                // R61: the run's one counter starts above what the store already
                // holds for it, read before there is a child to read from, so a
                // failed read releases none. The publication below carries no
                // event. No stop record exists yet (R139), so its high is zero.
                // #935: the claim is committed and no child exists, so a refused
                // snapshot open goes again while the claim still stands.
                let claimed = preparing::Claimed {
                    storage: deps.storage.as_ref(),
                    caller: &deps.caller,
                    lease: &prepared.lease,
                    cancellation: &token,
                    authority: authority.as_deref(),
                    waiting: completions_waiting,
                };
                let numbers = RunEventSequence::restart(
                    claimed.snapshot("events").await?.as_ref(),
                    &prepared.lease.run,
                    0,
                )
                .await?;
                let collector = match &retainer {
                    Some(retainer) => retainer(&deps.caller, &prepared.lease, numbers.last())?,
                    None => Collector::new(numbers),
                }
                .publish_to(deps.events.clone());
                *prepared_collector.lock().unwrap_or_else(|e| e.into_inner()) = collector;
                let workspace = deps
                    .workspace
                    .prepare_for_task(task, agent, &deps.config)
                    .await?;
                let (display, branch) = match &workspace {
                    orch_core::workspace::LocalWorkspace::TaskDirectory {
                        display_path,
                        branch,
                        ..
                    } => (display_path.clone(), branch.clone()),
                    orch_core::workspace::LocalWorkspace::SharedRoot { project_root } => {
                        (project_root.display().to_string(), None)
                    }
                };
                let agents = &selected.agents;
                let prompt =
                    super::assembly::prepare(&deps, &claimed, task, agent, &display, agents)
                        .await?;
                let text = match prompt_staging {
                    Some(staging) => {
                        let (text, staged) = staging.stage(prompt.prompt).await?;
                        prepared.staged_prompt = Some(staged);
                        text
                    }
                    None => prompt.prompt,
                };
                if token.is_cancelled() {
                    return Err(StartError::Cancelled);
                }
                #[cfg(test)]
                let launch_cancel = token.clone();
                #[cfg(not(test))]
                let launch_cancel = token;
                let params = agent_launch_params(
                    task,
                    agent,
                    &display,
                    text.clone(),
                    prompt.system_prompt,
                    prompt.config,
                    launch_cancel,
                );
                effort::report(
                    &deps.events,
                    &prepared.lease.run,
                    &agent.id,
                    &agent.adapter,
                    &params.config,
                )?;
                let factory = &deps.factory;
                #[cfg(test)]
                let target = control.seams.ordinary_factory.lock().unwrap().take();
                #[cfg(test)]
                let factory = target.as_ref().unwrap_or(factory);
                let pending = factory.start(
                    &agent.adapter,
                    params,
                    prepared.admission.take().ok_or(StartError::Admission)?,
                )?;
                let entry = match &workspace {
                    orch_core::workspace::LocalWorkspace::TaskDirectory { directory, .. } => {
                        HeldEntry::Directory(directory)
                    }
                    orch_core::workspace::LocalWorkspace::SharedRoot { project_root } => {
                        HeldEntry::SharedRoot(project_root)
                    }
                };
                #[cfg(test)]
                {
                    Control::start_barrier(&control.seams.before_hold).await;
                    control.seam(|seams| &seams.start_before_hold);
                }
                let record = pending.launch_record();
                #[cfg(test)]
                control.observe_launch(&record, &token);
                prepared.retain_launch(record);
                *prepared_launched.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some(pending.launch_usage());
                let launch = pending
                    .hold_evidenced(entry)
                    .await
                    .map_err(LaunchRefused::into_cause)?;
                #[cfg(test)]
                Control::start_barrier(&control.seams.after_hold).await;
                if authority.is_some() {
                    prepared.supervision_clock = Some(deps.clock.clone());
                }
                prepared.restart = authority;
                prepared.control = Some(control);
                *prepared_capability
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some(workspace);
                *prepared_mail.lock().unwrap_or_else(|e| e.into_inner()) = prompt.mail;
                Ok(PreparedAdapterLaunch {
                    prepared,
                    launch,
                    publication: start::HeldPublication {
                        prompt: text,
                        workspace_display: display,
                        branch,
                        events: vec![],
                    },
                })
            }
        },
        deps.process.clone(),
        controls.clone(),
    )
    .await;
    let started = match started {
        Ok(AdapterLifecycleOutcome::Released(started)) => {
            if let Some(controls) = &controls {
                controls.end(false);
            }
            // The child is released and its start seat has settled. The
            // lifecycle still owns supervision and the finish.
            if let Some(began) = began.take() {
                let _ = began.send(Began::Released {
                    run: started.lease.run.clone(),
                });
            }
            started
        }
        Ok(AdapterLifecycleOutcome::NotStarted(outcome)) => {
            return Ok(match outcome {
                PrepareOutcome::Replay(receipt) => Outcome::Replay(receipt),
                PrepareOutcome::AtCapacity => Outcome::AtCapacity,
                PrepareOutcome::Controlled(refusal) => Outcome::Blocked(Blocked::Controls(refusal)),
                PrepareOutcome::ExhaustionCommitted(events) => {
                    drop(gate);
                    publish_exhaustion(&deps, events)
                }
                PrepareOutcome::Exhausted(row) => {
                    // The exhaustion is a further durable write of a start: it
                    // passes final admission again, a gated one on its own seat.
                    let refusal = if deps.admission.is_closed() {
                        Some(joined_controls::Refusal::ShuttingDown)
                    } else {
                        controls.as_ref().and_then(|c| c.admit().err())
                    };
                    if let Some(refusal) = refusal {
                        if let Some(controls) = &controls {
                            controls.end_held();
                        }
                        return Ok(Outcome::Blocked(Blocked::Controls(refusal)));
                    }
                    // Keep the gate until the exhaustion write is durable, as the
                    // outbound claim does. It is released before the events are
                    // published. The write asks for no workspace removal (E464).
                    #[cfg(test)]
                    Control::start_barrier(&control.seams.before_exhaustion).await;
                    let written = super::permanent_failure::exhausted(
                        deps.storage.as_ref(),
                        deps.caller.clone(),
                        row,
                        "retry budget exhausted".into(),
                        deps.clock.now_ms(),
                    )
                    .await;
                    if let Some(controls) = &controls {
                        match &written {
                            Ok(_) => {
                                controls.settle(joined_controls::Effect::CommittedNoRun);
                                controls.end(false);
                            }
                            Err(error) => controls.fail(error),
                        }
                    }
                    let events = written?;
                    drop(gate);
                    publish_exhaustion(&deps, events)
                }
                _ => Outcome::Blocked(Blocked::Unavailable),
            });
        }
        Err(StartError::AfterClaim(failure)) => {
            // A returned delivery failure already carries its cleanup result.
            // Keep its existing settlement and custody rules.
            control.child_unreaped.store(false, Ordering::Relaxed);
            // A refused `go` undoes nothing: the claim stands for recovery and
            // its seat stays open, so the stop's line is missed at `cut`.
            if let Some(refusal) = controls.as_ref().and_then(|c| c.refused_go()) {
                // A cleanup that failed may have left the child: the gate's
                // drop then keeps claims held.
                control.child_unreaped.store(
                    failure.cleanup.is_some() || failure.delivery_cleanup.is_some(),
                    Ordering::Relaxed,
                );
                drop(gate);
                return Ok(Outcome::Blocked(Blocked::Controls(refusal)));
            }
            gate.release();
            let settled = settle_failed_start(
                &deps,
                &finish,
                &serial,
                &control,
                authority.as_deref(),
                &task,
                &agent,
                clock,
                failure,
            )
            .await;
            if let Some(controls) = &controls {
                controls.end(custody_failed(&settled));
            }
            return settled;
        }
        Err(error) => {
            if error.has_unsettled_plan() {
                // Already queued workers also consult the hold under the serial
                // gate. Set it before relinquishing that gate.
                control.hold_reap_admission();
            }
            // A claim refused by the stop is no start failure: nothing was written.
            if !error.has_unsettled_plan() && fence.as_ref().is_some_and(|fence| fence.refused()) {
                return Err(Error::elapsed_stopped(None, None));
            }
            return Err(Error::Start(Box::new(error)));
        }
    };
    let start::AdapterStart {
        restart,
        run,
        lease,
        mut supervised,
        supervision_grace,
    } = *started;
    let mut grace =
        supervision_grace.unwrap_or_else(|| SupervisionGrace::new(tokio::time::Instant::now()));
    let Entity::Run(running) = &run.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    // Custody a controller may be told about exists only from here, with the
    // child released, until the reaper below has run. A lease claimed for a
    // child that never got this far was never custody.
    #[cfg(test)]
    if let Some(send) = control.seams.original_proof.lock().unwrap().take() {
        let _ = send.send((lease.clone(), supervised.original_completion()));
    }
    let mut supervision = continuations.publish_supervision(
        &control,
        super::assembly::Supervision {
            run: running.id.clone(),
            lease: lease.clone(),
            session: crate::peer_facade::inbound::session_of(&task).map(str::to_owned),
        },
    );
    let mut collector = std::mem::take(&mut *collector.lock().unwrap_or_else(|e| e.into_inner()));
    #[cfg(test)]
    if let Some(sequence) = control
        .seams
        .ordinary_collector_sequence
        .lock()
        .unwrap()
        .take()
    {
        collector = Collector::after(sequence);
    }
    // Before the gate unlocks: an R37 admitted from here on finds the run's
    // collector, also before the mail is acknowledged.
    control.retain(lease.clone(), collector.share());
    gate.release();
    let supervision_started = tokio::time::Instant::now();
    let mail = std::mem::take(&mut *mail.lock().unwrap_or_else(|e| e.into_inner()));
    #[cfg(test)]
    Control::start_barrier(&control.seams.before_acknowledgement).await;
    // A nonempty acknowledgement after a stop is not sent: the worker resends
    // (#721). It is one write ordered with the stop, so a refusal names the
    // stop and nothing else. The write and its `MessageDelivered` belong to a
    // task of their own (#935): a grace that ends meanwhile ends only the
    // waiting here.
    let graced = authority.is_some() && !mail.is_empty();
    // The task starts at the first poll, so a grace already over sends nothing.
    let write = async {
        let owned = continuations.mail_writes.clone().read_owned().await;
        let (deps, run, lease) = (deps.clone(), run.clone(), lease.clone());
        let authority = authority.clone();
        let task = tokio::spawn(async move {
            let _owned = owned;
            super::assembly::acknowledge(&deps, &run, &lease, mail, authority.as_deref()).await
        });
        match task.await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => {
                Err(StoreError::Backend(orch_core::Error::other(error.to_string())).into())
            }
        }
    };
    let acknowledgement = if graced {
        #[cfg(test)]
        control.cut_grace(&mut grace);
        grace.bounded(write).await
    } else {
        Ok(write.await)
    };
    let (mail_failure, mail_wait_expired) = match acknowledgement {
        Ok(result) => (result.err(), None),
        Err(expired) => (None, Some(expired)),
    };
    if mail_failure.is_some() {
        // The acknowledgement refused a released child. Stop it before
        // asking the writer why, and never return to event collection.
        control.hold_reap_admission();
        #[cfg(test)]
        Control::start_barrier(&control.seams.after_acknowledgement_failure).await;
    }
    #[cfg(test)]
    {
        let mock = control.seams.ordinary_stream_failure.lock().unwrap().take();
        if let Some(mock) = mock {
            supervised.handle.events = Box::pin(
                futures::stream::once(mock)
                    .filter_map(|observation| async move { observation.ok().map(Err) }),
            );
        }
    }
    let mut usage = requested_usage(&agent);
    let launched = launched
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .expect("a started run was launched");
    let mut error = None;
    let mut reported_completion = false;
    let mut ordinary_eof = false;
    let mut stream_failed = false;
    let mut result = None;
    let mut error_kind = None;
    let mut tokens = None;
    let evidence = restart.map(|bound| bound.evidence);
    let mut renewal =
        tokio::time::interval_at(tokio::time::Instant::now() + RENEWAL_TICK, RENEWAL_TICK);
    renewal.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Why the last renewal did not settle, by the failing call and never by a
    // later read of the latch.
    let mut renewal_failure: Option<RenewError> = None;
    let mut renewing = authority.is_some();
    let effective = super::assembly::effective_agent_config(&agent, &deps.config);
    let deadline = tokio::time::sleep_until(
        supervision_started
            + std::time::Duration::from_millis(effective.timeout_ms.expect("effective timeout")),
    );
    let stall_duration = std::time::Duration::from_millis(
        effective.stall_timeout_ms.expect("effective stall timeout"),
    );
    let stalled = tokio::time::sleep_until(supervision_started + stall_duration);
    tokio::pin!(deadline, stalled);
    let mut deadline_status = None;
    let mut unconfirmed_exit = false;
    let shutdown_proof = supervised.original_completion();
    // Leave the adapter's cancel token open: some adapters use their shorter
    // user-cancel grace on that token. Observe the original reaper directly so
    // a descendant holding stderr open cannot delay an early leader exit.
    const STOP_OUTPUT_DRAIN: std::time::Duration = std::time::Duration::from_millis(100);
    let mut shutdown_output_until = None;
    let mut shutdown_cutoff: Option<tokio::time::Instant> = None;
    let mut output_drain_expired = false;
    let handovers = collector.share();
    let collecting = async {
        loop {
            if mail_failure.is_some() || mail_wait_expired.is_some() {
                break;
            }
            let item = tokio::select! {
                biased;
                _ = token.cancelled() => break,
                () = control.shutdown_armed.cancelled(), if shutdown_cutoff.is_none() => {
                    shutdown_cutoff = control.shutdown_cutoff.get().copied();
                    continue;
                },
                until = async {
                    let until = shutdown_cutoff.expect("armed shutdown") + STOP_REAP_WINDOW;
                    if let Ok(proof) = &shutdown_proof {
                        proof.wait_within(until.saturating_duration_since(tokio::time::Instant::now())).await;
                    }
                    until
                }, if shutdown_cutoff.is_some() && shutdown_output_until.is_none() => {
                    // A result written as the leader exits can still be in the
                    // adapter's pipe. Give it a bounded drain without waiting
                    // for descendants to close inherited descriptors.
                    shutdown_output_until = Some(until.min(tokio::time::Instant::now() + STOP_OUTPUT_DRAIN));
                    continue;
                },
                _ = &mut deadline, if shutdown_output_until.is_none() => {
                    output_drain_expired = control.shutdown_cutoff.get().is_some();
                    deadline_status = Some(RunStatus::TimedOut);
                    error = Some("Agent execution timed out".into());
                    error_kind = Some(orch_domain::AdapterErrorKind::Timeout);
                    break;
                }
                _ = &mut stalled, if shutdown_output_until.is_none() => {
                    output_drain_expired = control.shutdown_cutoff.get().is_some();
                    error = Some("Agent stalled (no events)".into());
                    break;
                }
                _ = tokio::time::sleep_until(grace.deadline), if renewing && shutdown_cutoff.is_none() => {
                    renewal_failure = Some(supervision_expired().into());
                    break;
                }
                _ = renewal.tick(), if renewing && shutdown_cutoff.is_none() => {
                    let authority = authority.as_ref().expect("bound runtime");
                    let Some(evidence) = evidence.clone() else {
                        renewal_failure = Some(StoreError::StaleEpoch.into()); break;
                    };
                    #[cfg(test)]
                    Control::start_barrier(&control.seams.before_live_renewal).await;
                    let exit = supervised.original_exit();
                    let renewed = renew_supervised(&deps, authority, exit, &run, &lease, &evidence);
                    #[cfg(test)]
                    let renewed = control.seams.renewal.scope(renewed);
                    let submitted = tokio::time::Instant::now();
                    let mut renewal_result = grace.bounded(observe_not_started(renewed)).await;
                    // The writer's live-process check can race the original reap.
                    // Keep the stale refusal unless that exact reaper proves exit.
                    if exit.is_none()
                        && matches!(renewal_result, Ok((Err(RenewError::Store(StoreError::StaleEpoch)), _)))
                    {
                        control.hold_reap_admission();
                        #[cfg(test)]
                        control.observe_supervision(SupervisionEvent::AwaitingOriginalExit(grace.deadline));
                        // An advisory terminal row avoids waiting for a live child's
                        // natural exit after R37. It only chooses immediate reap.
                        // Admission still needs fenced proof after that reap. A
                        // cancel asked here waits for neither the read nor the exit.
                        // `grace` bounds the exit wait below; the future owns its
                        // proof and starts no clock until polled.
                        let exit_wait = supervised.wait_for_original_completion(
                            grace.deadline.saturating_duration_since(tokio::time::Instant::now()),
                        );
                        let completion = tokio::select! {
                            biased;
                            _ = token.cancelled() => Ok(None),
                            result = async {
                                let cancel_seen = grace.bounded(async {
                                    #[cfg(test)]
                                    Control::start_barrier(&control.seams.before_cancel_advisory).await;
                                    let view = deps.storage.read(deps.caller.clone()).await?;
                                    view.get(EntityKind::Run, &lease.run).await
                                }).await.is_ok_and(|row| row.is_ok_and(|row| is_cancelled_run(row, &lease)));
                                if cancel_seen {
                                    return Ok(None);
                                }
                                grace.bounded(exit_wait).await
                            } => result,
                        };
                        if let Ok(Some(outcome)) = completion
                            && (outcome.code.is_some() || outcome.signal.is_some())
                        {
                            // Its own write, so its own refusal receipt (#1020).
                            renewal_result = grace
                                .bounded(observe_not_started(confirm_original_completion(
                                    &deps, authority, &run, &lease, &evidence,
                                )))
                                .await
                                .map(|(confirmed, not_started)| (confirmed.map(|()| false), not_started));
                        }
                    }
                    match renewal_result {
                        Ok((Ok(true), _)) => {
                            grace.confirm_renewal(submitted);
                            renewal.reset_after(RENEWAL_TICK);
                        }
                        Ok((Ok(false), _)) => {
                            control.release_reap_admission();
                            #[cfg(test)]
                            control.observe_supervision(SupervisionEvent::OriginalExitConfirmed);
                            renewing = false;
                        }
                        Ok((Err(RenewError::Store(StoreError::Backend(_))), true)) => {
                            renewal.reset_at(grace.defer());
                            #[cfg(test)]
                            if exit.is_none() {
                                control.observe_supervision(SupervisionEvent::LiveRefused(lease.clone(), grace.deadline));
                            }
                        }
                        Ok((Err(error), _)) => {
                            control.hold_reap_admission();
                            #[cfg(test)]
                            control.observe_supervision(SupervisionEvent::LiveTerminal(tokio::time::Instant::now()));
                            renewal_failure = Some(error);
                            break;
                        }
                        Err(expired) => {
                            renewal_failure = Some(expired.into());
                            break;
                        }
                    }
                    continue;
                }
                item = supervised.handle.events.next() => item,
                () = async {
                    tokio::time::sleep_until(shutdown_output_until.expect("draining output")).await;
                }, if shutdown_output_until.is_some() => {
                    output_drain_expired = true;
                    break;
                },
            };
            let Some(item) = item else {
                ordinary_eof = true;
                break;
            };
            match item {
                Err(cause) if cause.is_unconfirmed_exit() => {
                    unconfirmed_exit = true;
                    #[cfg(test)]
                    {
                        let observer = control
                            .seams
                            .ordinary_unconfirmed_exit
                            .lock()
                            .unwrap()
                            .take();
                        let barrier = control.seams.after_advisory.lock().unwrap().take();
                        if let Some(observer) = observer {
                            let proof = supervised.original_completion().expect("original child");
                            observer(&lease, proof.identity(), supervised.original_exit());
                        }
                        if let Some(barrier) = barrier {
                            match barrier.await {
                                Ok(AdvisoryStop::Deadline) => {
                                    deadline.as_mut().reset(tokio::time::Instant::now());
                                }
                                Ok(AdvisoryStop::Stall) => {
                                    stalled.as_mut().reset(tokio::time::Instant::now());
                                }
                                Ok(AdvisoryStop::Cancel) | Err(_) => {}
                            }
                        }
                    }
                    break;
                }
                Err(cause) => {
                    stream_failed = true;
                    error_kind = error_kind.or(Some(cause.kind));
                    error = Some(cause.to_string());
                    break;
                }
                Ok(event) => {
                    // Activity is an emitted adapter event, never bytes read from
                    // an unparsed pipe. It cannot extend the total run deadline.
                    stalled
                        .as_mut()
                        .reset(tokio::time::Instant::now() + stall_duration);
                    launched.observe(&event, &mut usage);
                    if event.error_kind.is_some() {
                        error_kind = event.error_kind;
                    }
                    if event.kind == AgentEventKind::Done && event.tokens.is_some() {
                        tokens = event.tokens;
                    }
                    if event.kind == AgentEventKind::Error {
                        error = event
                            .data
                            .get("message")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned);
                    }
                    if event.kind == AgentEventKind::Done {
                        reported_completion |= is_reported_completion(&agent.adapter, &event);
                        result = event
                            .data
                            .get("result")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned);
                    }
                    let event = orch_domain::RunEvent {
                        timestamp: event.timestamp,
                        event_type: event.kind.to_run_event_type(),
                        data: event.data,
                    };
                    // A line behind R37's cut has no number to show it under.
                    if let Some(seq) = collector.keep(event.clone())? {
                        control
                            .live
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(seq, &event);
                    }
                    // An always-ready adapter stream must still yield to receipts.
                    tokio::task::consume_budget().await;
                    if shutdown_output_until
                        .is_some_and(|until| tokio::time::Instant::now() >= until)
                    {
                        output_drain_expired = true;
                        break;
                    }
                }
            }
        }
        // An Err item terminates the adapter stream as well (ExecuteHandle).
        let output_stream_ended = ordinary_eof || stream_failed || unconfirmed_exit;
        if output_drain_expired {
            // The original reaper proves the leader exited. An inherited
            // stream can still have producers, even after this run settles.
            continuations
                .timed_out_output
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .insert(lease.run.clone());
        }
        // However the loop ended: what the adapter read after the last consumed
        // event is part of this run's usage (ADR 0033).
        launched.drain(&mut usage);
        // Even an empty or dropped advisory must go through the original reaper.
        // Keep its bounded wait running through deadline or cancellation.
        #[cfg(test)]
        if let Ok(proof) = supervised.original_completion() {
            control.observe_supervision(SupervisionEvent::Reaping(
                proof.identity().clone(),
                tokio::time::Instant::now(),
            ));
            control.seams.renewal.reap_started(
                proof.identity(),
                proof.state(),
                renewal_failure.as_ref(),
                token.is_cancelled(),
                deadline_status.is_some(),
                error.is_some(),
                unconfirmed_exit,
            );
        }
        // Later transport or lifecycle polling cannot extend the time spent
        // waiting for proof into the stop's final storage-close window.
        let mail_wait_failed = mail_wait_expired.is_some();
        let reap = async {
            if !mail_wait_failed && let Some(cutoff) = control.shutdown_cutoff.get() {
                let until = *cutoff + STOP_REAP_WINDOW;
                supervised
                    .reap_outcome_within(
                        until.saturating_duration_since(tokio::time::Instant::now()),
                    )
                    .await
            } else {
                supervised.reap_outcome().await
            }
        };
        tokio::pin!(reap);
        let reaped = tokio::select! {
            biased;
            _ = token.cancelled(), if unconfirmed_exit => {
                #[cfg(test)]
                control.observe_advisory_stop(AdvisoryStop::Cancel);
                reap.await
            },
            _ = &mut deadline, if unconfirmed_exit => {
                #[cfg(test)]
                control.observe_advisory_stop(AdvisoryStop::Deadline);
                deadline_status = Some(RunStatus::TimedOut);
                error = Some("Agent execution timed out".into());
                error_kind = Some(orch_domain::AdapterErrorKind::Timeout);
                reap.await
            }
            _ = &mut stalled, if unconfirmed_exit => {
                #[cfg(test)]
                control.observe_advisory_stop(AdvisoryStop::Stall);
                error = Some("Agent stalled (no events)".into());
                reap.await
            }
            reaped = &mut reap => reaped,
        };
        // Preserve the acknowledgement waiter's original reap failure and
        // custody. Only a proven exit can enter the finish handoff below.
        let (reaped, mail_wait_expired) = match (reaped, mail_wait_expired) {
            (Err(cleanup), Some(expired)) => {
                return Err(reap_failure(Some(expired), None, cleanup));
            }
            other => other,
        };
        let reaped = if let Some(unresolved) = reaped.as_ref().err().and_then(ReapUnresolved::of)
            && let Some(cutoff) = control.shutdown_cutoff.get()
        {
            let until = *cutoff + STOP_REAP_WINDOW;
            unresolved
                .prove_within(until.saturating_duration_since(tokio::time::Instant::now()))
                .await
        } else {
            reaped
        };
        let signalled_by_shutdown = shutdown_proof
            .as_ref()
            .is_ok_and(|proof| proof.signalled_by_shutdown());
        // Pi's Done carries the provider's terminal result. It does not
        // otherwise participate in the older collector's error fallback.
        let completed_by_provider =
            reported_completion || (agent.adapter == "pi" && result.is_some());
        // A failed mail acknowledgement skips collection, so only the reaper
        // saw how this child ended.
        let mail_failed = mail_failure.is_some() || mail_wait_expired.is_some();
        let reaped = reaped.map(|outcome| {
            if (reported_completion && ordinary_eof)
                || (completed_by_provider && signalled_by_shutdown && !stream_failed)
            {
                error = None;
            }

            if (unconfirmed_exit
                || mail_failed
                || (shutdown_output_until.is_some() && !completed_by_provider))
                && !token.is_cancelled()
                && error.is_none()
                && let Some(cause) = classify_shell_exit(outcome)
            {
                error_kind = error_kind.or(Some(cause.kind));
                error = Some(cause.message);
            }
        });
        if reaped.is_ok() {
            let mut phase = control
                .phase
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if matches!(*phase, ControlPhase::Open) {
                *phase = ControlPhase::Reaped;
            }
            control.child_unreaped.store(false, Ordering::Relaxed);
        }
        // Without proof, the hold on this child's task and agent outlives its
        // published supervision: record it first, so no claim falls between them.
        let unresolved_recorded = if let Err(cleanup) = &reaped
            && let Some(unresolved) = ReapUnresolved::of(cleanup)
        {
            if control.shutdown_cutoff.get().is_some() {
                tracing::error!(run_id = %lease.run, "worker reap remains unconfirmed at shutdown");
            }
            continuations
                .unproven
                .lock()
                .await
                .push((lease.clone(), unresolved.clone()));
            true
        } else {
            false
        };
        let stale_mail = matches!(
            mail_failure,
            Some(RenewError::Store(StoreError::StaleEpoch))
        );
        let stale_renewal = matches!(
            renewal_failure,
            Some(RenewError::Store(StoreError::StaleEpoch))
        );
        #[cfg(test)]
        let stale_renewal =
            stale_renewal || control.seams.reaped_stale_renewal.load(Ordering::Relaxed);
        let classify_cancel = reaped.is_ok() && (stale_renewal || stale_mail);
        if reaped.is_err()
            && let Some(failure) = mail_failure
        {
            return Err(completion_mail_error(failure, reaped.err()));
        }
        let stopped_now = mail_wait_expired.is_none()
            && (mail_failure.is_none() || classify_cancel)
            && completion_stopped(renewal_failure.is_some(), renewing, authority.as_deref());
        let unproven = reaped.is_err();
        let stop = after_reap(
            reaped,
            if classify_cancel {
                None
            } else {
                renewal_failure
            },
            &error,
            stopped_now && !classify_cancel,
        );
        // A custody-only result already protects the exact task and agent. Other
        // unresolved results hold all claims when the publication is withdrawn.
        supervision.transferred_to_unproven =
            unresolved_recorded && matches!(stop, Some(Error::Reap { .. }));
        drop(supervision);
        if unproven {
            return Err(stop.expect("an unproven reap always fails"));
        }

        let ended_now = deps.clock.now_ms();
        let ended_runtime = clock.elapsed().as_millis() as u64;
        let mut withdrawn = false;
        let mut completion_gate = None;
        let mut terminal = None;
        let mut configuration = None;
        let mut criteria = None;
        let mut merge_diagnostic = None;
        let terminal_status = |withdrawn: bool| {
            let interrupted_by_shutdown = !completed_by_provider
                && !token.is_cancelled()
                && !withdrawn
                && signalled_by_shutdown
                && control.admit_completion();
            let status = if interrupted_by_shutdown || token.is_cancelled() || withdrawn {
                RunStatus::Cancelled
            } else if let Some(status) = deadline_status {
                status
            } else if error.is_some() {
                RunStatus::Failed
            } else {
                RunStatus::Succeeded
            };
            (status, interrupted_by_shutdown)
        };

        // Once reaped, every fallible step before construction reports through
        // the same handoff decision. A proof failure never authorizes effects.
        let effects = async {
            if let Some(expired) = mail_wait_expired {
                return Err(expired.into());
            }
            if let Some(failure) = mail_failure
                && !stale_mail
            {
                return Err(completion_mail_error(failure, None));
            }
            if let Some(stop) = stop {
                return Err(stop);
            }
            completion_gate =
                if classify_cancel {
                    let _waiting = AwaitingGate::enter(&continuations.completions_waiting);
                    #[cfg(test)]
                    control.observe_completion_wait();
                    let guard = tokio::select! {
                        biased;
                        () = control.shutdown_armed.cancelled() => None,
                        guard = tokio::time::timeout(GATE_WAIT, serial.clone().lock_owned()) => {
                            Some(guard.map_err(|_| supervision_expired())?)
                        }
                    };
                    let stale = || {
                        if stale_mail {
                            Error::Mail {
                                primary: Box::new(StoreError::StaleEpoch),
                                cleanup: None,
                            }
                        } else {
                            StoreError::StaleEpoch.into()
                        }
                    };
                    // A cancelled row is proof only if the same session confirms it.
                    if guard.is_none() {
                        return Err(stale());
                    }
                    match cancelled_by_task(&deps, authority.as_deref(), &lease, &control).await {
                        Ok(true) => withdrawn = true,
                        Err(RenewError::Stopped) => {
                            return Err(Error::elapsed_stopped(error.clone(), None));
                        }
                        Ok(false) | Err(RenewError::Store(_)) => return Err(stale()),
                    }
                    guard
                } else if control.shutdown_cutoff.get().is_some() {
                    None
                } else if renewing {
                    // Keep the gate through the first completion effect. A proven refusal
                    // releases it during the wait so other workers can settle. The child
                    // is reaped, so waiting for the lock spends no grace (#935).
                    let _waiting = AwaitingGate::enter(&continuations.completions_waiting);
                    let mut gate_wait = GATE_WAIT;
                    #[cfg(test)]
                    control.cut_grace(&mut grace);
                    let mut refused = None;
                    loop {
                        // Only the wait before submission can yield to Stop. Once
                        // the confirmation starts, keep its answer as usual.
                        let guard = tokio::select! {
                            biased;
                            () = control.shutdown_armed.cancelled() => {
                                if let Some(error) = refused {
                                    return Err(error);
                                }
                                break None;
                            }
                            result = async {
                                grace.bounded(tokio::time::sleep_until(grace.retry_at)).await?;
                                #[cfg(test)]
                                control.observe_completion_wait();
                                grace.wait_for_gate(&serial, &mut gate_wait).await
                            } => result?,
                        };
                        let (confirmed, not_started) = grace
                            .bounded(async {
                                #[cfg(test)]
                                Control::start_barrier(&control.seams.before_reaped_confirmation)
                                    .await;
                                #[cfg(test)]
                                control.observe_supervision(SupervisionEvent::CompletionSubmitted(
                                    lease.clone(),
                                ));
                                observe_not_started(confirm_completion(
                                    &deps,
                                    authority.as_deref(),
                                    true,
                                    &run,
                                    &lease,
                                    evidence.as_ref(),
                                    &error,
                                ))
                                .await
                            })
                            .await?;
                        let confirmed = match confirmed {
                            Err(error @ Error::Store(StoreError::Backend(_))) if not_started => {
                                if finish.shutdown_cutoff().is_some() {
                                    return Err(error);
                                }
                                refused = Some(error);
                                grace.defer();
                                #[cfg(test)]
                                control.observe_supervision(SupervisionEvent::CompletionRefused(
                                    lease.clone(),
                                ));
                                continue;
                            }
                            other => other,
                        };
                        if matches!(confirmed, Err(Error::Store(StoreError::StaleEpoch))) {
                            match cancelled_by_task(&deps, authority.as_deref(), &lease, &control)
                                .await
                            {
                                Ok(true) => {
                                    withdrawn = true;
                                    break Some(guard);
                                }
                                Err(RenewError::Stopped) => {
                                    return Err(Error::elapsed_stopped(error.clone(), None));
                                }
                                Ok(false) | Err(RenewError::Store(_)) => {}
                            }
                        }
                        confirmed?;
                        break Some(guard);
                    }
                } else {
                    #[cfg(test)]
                    control.observe_completion_wait();
                    let guard = tokio::select! {
                        biased;
                        () = control.shutdown_armed.cancelled() => None,
                        guard = serial.clone().lock_owned() => Some(guard),
                    };
                    if guard.is_some() {
                        // Nothing here confirmed the lease under this gate, which a cancel
                        // also takes: none can commit from now on.
                        withdrawn =
                            match cancelled_by_task(&deps, authority.as_deref(), &lease, &control)
                                .await
                            {
                                Ok(cancelled) => cancelled,
                                // Renewal already confirmed completion before a later stop.
                                Err(RenewError::Stopped) => false,
                                Err(RenewError::Store(error)) => return Err(error.into()),
                            };
                    }
                    guard
                };
            let status = terminal_status(withdrawn);
            terminal = Some(status);
            let workspace = capability.lock().unwrap_or_else(|e| e.into_inner()).take();
            #[cfg(test)]
            let workspace = if deps.drop_completion_workspace {
                None
            } else {
                workspace
            };
            if status.0 == RunStatus::Succeeded {
                // Capture the full configured sequence, including when only a
                // fail-fast prefix is later observed.
                #[cfg(test)]
                {
                    let fault = control.seams.criterion_capture_error.lock().unwrap().take();
                    if let Some(error) = fault {
                        return Err(Error::Store(error));
                    }
                }
                let row =
                    super::completion::authorized(&deps, &run, &lease, "capture", &token).await?;
                let Entity::Task(task) = row.entity else {
                    unreachable!()
                };
                let configured = configuration.insert(task.review_criteria.unwrap_or_default());
                #[cfg(test)]
                Control::start_barrier(&control.seams.before_completion_criteria).await;
                #[cfg(test)]
                control.seam(|seams| &seams.criteria_before_run);
                criteria = Some(
                    super::criteria::run(
                        &deps,
                        &run,
                        &lease,
                        workspace.as_ref(),
                        &control,
                        &mut collector,
                        configured,
                    )
                    .await?,
                );
            }
            // Keep driving handovers below while workspace work settles. A
            // time limit is insufficient evidence that the stream was drained.
            if output_stream_ended {
                collector.end_collection();
            }
            let approve = selected.preapproval
                && agent
                    .config
                    .approval_policy
                    .unwrap_or(deps.config.defaults.agent.approval_policy)
                    == ApprovalPolicy::Auto;
            if !token.is_cancelled()
                && let Some(criteria) = criteria.as_ref()
                && (!criteria.configured || criteria.executed)
            {
                #[cfg(test)]
                Control::start_barrier(&control.seams.before_completion_workspace).await;
                let workspace = workspace.as_ref().ok_or(StoreError::StaleEpoch)?;
                let markers = continuations.markers.get().map(Arc::as_ref);
                #[cfg(test)]
                let port = test_markers::Port(deps.storage.clone());
                #[cfg(test)]
                let markers = markers.or_else(|| {
                    (!control.seams.merge_markers_absent.load(Ordering::Acquire))
                        .then_some(&port as &dyn super::completion::MergeMarkers)
                });
                #[cfg(test)]
                let markers = control
                    .seams
                    .merge_markers_held
                    .get()
                    .map(Arc::as_ref)
                    .or(markers);
                #[cfg(feature = "joined-cut-barrier")]
                let _ = control.joined_cuts.set(continuations.joined_cuts.clone());
                let custody = super::completion::MergeCustody {
                    control: &control,
                    markers,
                    gated: completion_gate.is_some(),
                };
                #[cfg(test)]
                let custody = super::completion::MergeCustody {
                    gated: custody.gated
                        && !control.seams.completion_ungated.load(Ordering::Acquire),
                    ..custody
                };
                match super::completion::workspace(
                    &deps, &run, &lease, workspace, approve, criteria, custody,
                )
                .await?
                {
                    super::completion::WorkspaceOutcome::Completed(effects) => return Ok(effects),
                    super::completion::WorkspaceOutcome::AbortedConflict(info) => {
                        merge_diagnostic =
                            Some(format!("{}{info}", super::completion::MERGE_CONFLICT));
                    }
                    super::completion::WorkspaceOutcome::MergeError(
                        source @ orch_core::Error::WorkspaceMergeIdentity { .. },
                    ) => return Err(source.into()),
                    super::completion::WorkspaceOutcome::MergeError(source) => {
                        merge_diagnostic = Some(format!(
                            "{}{}",
                            super::completion::MERGE_ERROR,
                            bounded(&source)
                        ));
                        return Err(source.into());
                    }
                }
            }
            Ok(super::completion::Effects {
                branch: None,
                approved: false,
                remove: false,
            })
        }
        .await;
        let (effects, merge_identity_refusal) = match effects {
            Err(Error::Process(ref refusal @ orch_core::Error::WorkspaceMergeIdentity { .. })) => {
                // Git did not start the merge. Settle the successful run and
                // its Review diagnostic without closing worker admission.
                (
                    Ok(super::completion::Effects {
                        branch: None,
                        approved: false,
                        remove: false,
                    }),
                    Some(refusal.to_string()),
                )
            }
            effects => (effects, None),
        };
        let effects = reaped_finish_handoff(&control, &finish, terminal.is_some(), effects)?;
        if effects.is_err() && output_stream_ended {
            // Capture can fail before the normal EOF mark. The handoff has
            // ruled out an unreaped criterion, so no producer is still open.
            collector.end_collection();
        }
        let (status, interrupted_by_shutdown) =
            terminal.unwrap_or_else(|| terminal_status(withdrawn));
        if interrupted_by_shutdown {
            error = Some("Agent interrupted by daemon shutdown".into());
            error_kind = None;
        } else if merge_identity_refusal.is_some() {
            error = merge_identity_refusal;
        }
        let mut task = task;
        task.attempts = running.attempt;
        let configuration = configuration.unwrap_or_else(|| {
            if status == RunStatus::Succeeded {
                task.review_criteria.clone().unwrap_or_default()
            } else {
                vec![]
            }
        });
        let criteria = criteria.unwrap_or_else(|| {
            if status == RunStatus::Succeeded {
                super::criteria::Report::unexecuted(
                    configuration.clone(),
                    "Completion criteria not executed: authoritative observation failed.",
                )
            } else {
                super::criteria::Report::none()
            }
        });
        // Carry the integration diagnostic in the existing finish outcome so
        // recovery can settle it atomically with the task and the marker.
        if merge_diagnostic.is_some() {
            error = merge_diagnostic;
        }
        let complete_approved = effects.as_ref().is_ok_and(|e| e.approved);
        let remove_workspace = effects.as_ref().is_ok_and(|e| e.remove);
        let completion_cancelled = !control.admit_completion();
        let record = finish_record(
            &deps,
            &task,
            &agent,
            &lease,
            Terminal {
                status,
                error,
                result,
                usage,
                runtime_ms: ended_runtime,
                now_ms: ended_now,
                error_kind,
                tokens,
            },
            if interrupted_by_shutdown {
                // The run is cancelled, but its task takes the failure rule.
                // The sampled retry (if any) travels with this override.
                Some(TaskStatus::Failed)
            } else if completion_cancelled && status != RunStatus::Cancelled {
                Some(TaskStatus::Cancelled)
            } else if status != RunStatus::Succeeded {
                None
            } else if token.is_cancelled() {
                Some(TaskStatus::Cancelled)
            } else if criteria.configured && !criteria.executed {
                Some(TaskStatus::Review)
            } else if criteria.passed && complete_approved {
                Some(TaskStatus::Done)
            } else if complete_approved {
                None
            } else {
                Some(TaskStatus::Review)
            },
        )?;
        let mut record = record;
        record.policy.remove_workspace = remove_workspace;
        if status == RunStatus::Succeeded {
            use crate::container::finish_spool::port::{
                CriteriaObservation, CriteriaState, CriterionOutcome, DecisionContext,
            };
            let observation = CriteriaObservation {
                state: if completion_cancelled || token.is_cancelled() {
                    CriteriaState::Cancelled
                } else if !criteria.results.is_empty() || (!criteria.configured && effects.is_ok())
                {
                    CriteriaState::Observed
                } else {
                    CriteriaState::Unexecuted
                },
                results: criteria
                    .results
                    .iter()
                    .map(|r| CriterionOutcome {
                        criterion: r.criterion,
                        passed: r.passed,
                    })
                    .collect(),
            };
            record.policy.decision = Some(if record.policy.completion_override.is_none() {
                DecisionContext::Auto {
                    configuration,
                    observation,
                }
            } else {
                DecisionContext::Criteria {
                    configuration,
                    observation,
                }
            });
        }
        Ok::<_, Error>((
            collector,
            lease,
            effects,
            record,
            completion_gate,
            withdrawn,
        ))
    };
    let (collector, lease, effects, record, completion_gate, withdrawn) =
        handovers.while_collecting(collecting).await?;
    drop(handovers);
    let lease_task = lease.task.clone();
    #[cfg(test)]
    control
        .seams
        .finish_submissions
        .fetch_add(1, Ordering::Relaxed);
    control.finish_submitted.store(true, Ordering::Release);
    let gate = completion_gate.map(|guard| Arc::new(FinishGate(guard)));
    let result = settle_completed_reaped(
        &deps,
        &finish,
        &continuations.disposals,
        lease,
        effects,
        record,
        (collector, gate, serial),
    )
    .await;
    if result.is_err() && continuations.disposals.contains_task(&lease_task) {
        control.disposal_failed.store(true, Ordering::Release);
    }
    // The finish of a cancelled run only fills in its usage (R86): the run, its
    // task and its agent stay as the cancel left them.
    if withdrawn && matches!(result, Ok(Outcome::Finished(Disposition::Committed))) {
        return Ok(Outcome::Cancelled);
    }
    result
}

#[cfg(test)]
async fn settle_completed(
    deps: &Dependencies,
    finish: &Arc<Owner>,
    disposals: &Disposals,
    lease: Lease,
    effects: Result<super::completion::Effects>,
    record: FinishRecord,
    collector: Collector,
) -> Result<Outcome> {
    settle_completed_reaped(
        deps,
        finish,
        disposals,
        lease,
        effects,
        record,
        (
            collector,
            Some(Arc::new(FinishGate::for_test().await)),
            Arc::new(Mutex::new(())),
        ),
    )
    .await
}

async fn settle_completed_reaped(
    deps: &Dependencies,
    finish: &Arc<Owner>,
    disposals: &Disposals,
    lease: Lease,
    effects: Result<super::completion::Effects>,
    record: FinishRecord,
    collected: (Collector, Option<Arc<FinishGate>>, Arc<Mutex<()>>),
) -> Result<Outcome> {
    let (collector, gate, serial) = collected;
    let record_removes_workspace = record.policy.remove_workspace;
    #[cfg(test)]
    let submitted = record.clone();
    let settled = finish
        .submit_reaped(record, collector, gate.clone(), serial)
        .await;
    #[cfg(test)]
    finish.observe_finish(|| {
        super::finish::owner::FinishEvent::CoordinatorReturn(submitted, settled)
    });
    if record_removes_workspace
        && let Some(_gate) = gate
        && let Some(intent) = finish.workspace_intent(&lease.run).await
    {
        let effects = effects.expect("workspace removal requires successful completion effects");
        let ack_pending = match settled {
            Ok(Disposition::Committed) => false,
            Err(FinishFailure::Spool(_)) => true,
            Err(failure) => {
                return Err(Error::Finish {
                    failure,
                    primary: None,
                });
            }
            Ok(disposition) => return Ok(Outcome::Finished(disposition)),
        };
        disposals
            .run(
                deps,
                finish,
                PendingDisposal::new(lease, effects, intent, ack_pending),
            )
            .await
            .map_err(disposal_error)?;
        return Ok(Outcome::Finished(Disposition::Committed));
    }
    completion_outcome(effects, settled)
}

fn completion_mail_error(failure: RenewError, cleanup: Option<orch_core::Error>) -> Error {
    match failure {
        RenewError::Stopped => Error::elapsed_stopped(None, cleanup),
        RenewError::Store(primary) => Error::Mail {
            primary: Box::new(primary),
            cleanup,
        },
    }
}

fn reaped_finish_handoff(
    control: &Control,
    finish: &Owner,
    completion_started: bool,
    effects: Result<super::completion::Effects>,
) -> Result<Result<super::completion::Effects>> {
    match effects {
        // A criterion can have an unproven child of its own. Keep its claim hold
        // ahead of the gate release, even though the original worker was reaped.
        Err(error @ Error::Reap { .. }) => {
            if classify_worker_failure(&error, false) == WorkerFailure::Fatal {
                control.hold_reap_admission();
            }
            Err(error)
        }
        Err(error)
            if !completion_started
                && control.shutdown_cutoff.get().is_none()
                && finish.shutdown_cutoff().is_none() =>
        {
            Err(error)
        }
        effects => Ok(effects),
    }
}

fn completion_outcome(
    effects: Result<super::completion::Effects>,
    settled: std::result::Result<Disposition, FinishFailure>,
) -> Result<Outcome> {
    let disposition = match settled {
        Ok(disposition) => disposition,
        Err(failure) => {
            return Err(Error::Finish {
                failure,
                primary: effects.err().map(Box::new),
            });
        }
    };
    if let Err(primary) = effects {
        return Err(Error::Completion {
            primary: Box::new(primary),
            finish: disposition,
            cleanup: None,
        });
    }
    Ok(Outcome::Finished(disposition))
}
fn disposal_error(error: Error) -> Error {
    Error::Completion {
        primary: Box::new(error),
        finish: Disposition::Committed,
        cleanup: None,
    }
}
#[cfg(test)]
enum SupervisionEvent {
    InitialRefused,
    InitialConfirmed(tokio::time::Instant),
    ReleaseChecked(tokio::time::Instant),
    LiveRefused(Lease, tokio::time::Instant),
    AwaitingOriginalExit(tokio::time::Instant),
    LiveTerminal(tokio::time::Instant),
    OriginalExitConfirmed,
    Reaping(orch_core::process::ProcessIdentity, tokio::time::Instant),
    CompletionSubmitted(Lease),
    CompletionRefused(Lease),
}

#[cfg(test)]
impl Control {
    fn observe_completion_wait(&self) {
        if let Some(send) = self
            .seams
            .completion_waiting
            .lock()
            .expect("completion waiter")
            .take()
        {
            let _ = send.send(());
        }
    }

    fn observe_supervision(&self, event: SupervisionEvent) {
        if let Some(observer) = self.seams.supervision_events.lock().unwrap().as_ref() {
            let _ = observer.send(event);
        }
    }
}

const RENEWAL_TICK: Duration = Duration::from_secs(1);
/// How long past the worker cutoff a stop still waits for the original reaper
/// of a run: its output and its proof of exit (R139, E868). The cutoff is the
/// drain, 11 s after admission, so the last wait ends at the absolute 15 s of the
/// survivor report and never later; `assembly::STOP_REAP_WINDOW` shares the
/// number with the engine's own deadlines, which prove the sum at compile time.
pub(super) const STOP_REAP_WINDOW: Duration = Duration::from_secs(4);
const SUPERVISION_GRACE: Duration =
    Duration::from_millis(orch_core::store::leases::LEASE_MS as u64 / 2);
/// The most a reaped run waits for the serial gate, over all its attempts.
const GATE_WAIT: Duration = Duration::from_secs(60);

pub(super) struct SupervisionGrace {
    deadline: tokio::time::Instant,
    retry_at: tokio::time::Instant,
    refusals: u64,
}

impl SupervisionGrace {
    /// Confirm the installed binding after setup, while the child is held.
    pub(super) async fn confirm_start(
        authority: &crate::container::restart_authority::Authority,
        lease: &Lease,
        evidence: &ExecutionIdentity,
        clock: &Arc<dyn orch_core::clock::Clock>,
        cancellation: &CancellationToken,
        #[cfg(test)] control: Option<&Control>,
    ) -> std::result::Result<(Self, Lease), StartError> {
        let mut grace = Self::new(tokio::time::Instant::now());
        loop {
            let attempt = grace.bounded(async {
                tokio::time::sleep_until(grace.retry_at).await;
                grace.ensure_open()?;
                let submitted = tokio::time::Instant::now();
                let clock = clock.clone();
                let (renewed, not_started) = observe_not_started(authority.renew_with_time(
                    lease.clone(),
                    evidence.clone(),
                    move || clock.now_ms(),
                ))
                .await;
                Ok::<_, StoreError>((submitted, renewed, not_started))
            });
            let (submitted, renewed, not_started) = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(StartError::Cancelled),
                _ = authority.wait_stopped() => return Err(StartError::ReleaseRefused),
                result = attempt => result??,
            };
            match renewed {
                Ok(lease) => {
                    grace.confirm_renewal(submitted);
                    #[cfg(test)]
                    if let Some(control) = control {
                        control.observe_supervision(SupervisionEvent::InitialConfirmed(
                            grace.deadline,
                        ));
                    }
                    return Ok((grace, lease));
                }
                Err(RenewError::Store(StoreError::Backend(_))) if not_started => {
                    grace.defer();
                    #[cfg(test)]
                    if let Some(control) = control {
                        control.observe_supervision(SupervisionEvent::InitialRefused);
                    }
                }
                Err(RenewError::Store(error)) => return Err(error.into()),
                Err(RenewError::Stopped) => return Err(StartError::ReleaseRefused),
            }
        }
    }

    pub(super) fn release(
        grace: Option<&Self>,
        child: orch_core::process::HeldChild,
    ) -> std::result::Result<
        orch_core::Result<orch_core::process::SpawnedChild>,
        (orch_core::process::HeldChild, StartError),
    > {
        if let Some(grace) = grace {
            if tokio::time::Instant::now() >= grace.deadline {
                return Err((child, supervision_expired().into()));
            }
            Ok(crate::container::held_launch::with_release_deadline(
                grace.deadline,
                || child.release(),
            ))
        } else {
            Ok(child.release())
        }
    }

    fn new(grant: tokio::time::Instant) -> Self {
        Self {
            deadline: grant + SUPERVISION_GRACE,
            retry_at: grant,
            refusals: 0,
        }
    }

    fn confirm_renewal(&mut self, submitted: tokio::time::Instant) {
        // The grant is anchored at submission, before the writer samples the
        // lease clock. Slow receipt delivery cannot extend the deadline.
        self.deadline = submitted + SUPERVISION_GRACE;
        self.refusals = 0;
    }

    fn defer(&mut self) -> tokio::time::Instant {
        self.refusals = self.refusals.saturating_add(1);
        tracing::debug!(
            refusals = self.refusals,
            "supervised storage step refused before starting"
        );
        self.retry_at = tokio::time::Instant::now() + RENEWAL_TICK;
        self.retry_at
    }

    /// The serial gate for a reaped run's confirmation. Nothing is at risk
    /// while it waits, so the wait is added back to the grace (#935). `left`
    /// caps the waiting in total; at the cap the grace counts as expired.
    async fn wait_for_gate(
        &mut self,
        serial: &Arc<Mutex<()>>,
        left: &mut Duration,
    ) -> std::result::Result<tokio::sync::OwnedMutexGuard<()>, StoreError> {
        // A free gate is no wait: the cutoff stays exactly where it was.
        if let Ok(guard) = serial.clone().try_lock_owned() {
            return Ok(guard);
        }
        let asked = tokio::time::Instant::now();
        let guard = tokio::time::timeout(*left, serial.clone().lock_owned())
            .await
            .map_err(|_| supervision_expired())?;
        let waited = asked.elapsed();
        *left = left.saturating_sub(waited);
        self.deadline += waited;
        Ok(guard)
    }

    fn ensure_open(&self) -> std::result::Result<(), StoreError> {
        if tokio::time::Instant::now() >= self.deadline {
            return Err(supervision_expired());
        }
        Ok(())
    }

    async fn bounded<T>(
        &self,
        operation: impl Future<Output = T>,
    ) -> std::result::Result<T, StoreError> {
        self.ensure_open()?;
        // A timeout stops waiting, not the storage operation. Its outcome is
        // uncertain and the caller must fail closed without another write.
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(self.deadline) => Err(supervision_expired()),
            result = operation => {
                self.ensure_open()?;
                Ok(result)
            }
        }
    }
}

fn supervision_expired() -> StoreError {
    StoreError::Backend(orch_core::Error::other(
        "supervised lease renewal deadline elapsed",
    ))
}

/// A terminal original reaper result ends live renewal, but never replaces the
/// current session/run/lease fences. Expiry alone may have changed on wake.
async fn confirm_original_completion(
    deps: &Dependencies,
    authority: &crate::container::restart_authority::Authority,
    run: &Record,
    lease: &Lease,
    evidence: &ExecutionIdentity,
) -> std::result::Result<(), RenewError> {
    let session = authority.session.clone();
    let run = run.clone();
    let lease = lease.clone();
    let evidence = evidence.clone();
    authority
        .fenced(deps.storage.as_ref(), deps.caller.clone(), move |unit| {
            if unit.get_restart_session()?.as_ref() != Some(&session)
                || unit.get(EntityKind::Run, &lease.run)?.as_ref() != Some(&run)
                || unit
                    .get_lease(&lease.task)?
                    .as_ref()
                    .is_none_or(|current| !start::same_lease(current, &lease))
                || unit
                    .get_restart_binding(&lease.task)?
                    .is_none_or(|binding| {
                        binding.session != session.sequence
                            || binding.evidence != evidence
                            || !start::same_lease(&binding.lease, &lease)
                    })
            {
                return Err(StoreError::StaleEpoch);
            }
            Ok(())
        })
        .await
}

async fn renew_supervised(
    deps: &Dependencies,
    authority: &crate::container::restart_authority::Authority,
    exit: Option<orch_core::process::ExitOutcome>,
    run: &Record,
    lease: &Lease,
    evidence: &ExecutionIdentity,
) -> std::result::Result<bool, RenewError> {
    let exit = if let Some(exit) = exit {
        exit
    } else {
        let clock = deps.clock.clone();
        let renewed = authority
            .renew_with_time(lease.clone(), evidence.clone(), move || clock.now_ms())
            .await;
        #[cfg(test)]
        if let Err(error) = &renewed {
            crate::container::restart_authority::renewal_witness::refused(lease, evidence, error);
        }
        return renewed.map(|_| true);
    };
    if exit.code.is_none() && exit.signal.is_none() {
        return Err(StoreError::StaleEpoch.into());
    }
    confirm_original_completion(deps, authority, run, lease, evidence).await?;
    Ok(false)
}

/// What an exit owes before its first completion effect. An exit that no
/// renewal confirmed (`renewing`) settles only if the same session confirms it
/// now, as one writer step ordered with the stop: a stop wins, with the
/// adapter's own error kept, and an independent failure keeps its type. A
/// completion a renewal already confirmed was committed before any later stop
/// and owes nothing, whatever the latch says.
async fn confirm_completion(
    deps: &Dependencies,
    authority: Option<&crate::container::restart_authority::Authority>,
    renewing: bool,
    run: &Record,
    lease: &Lease,
    evidence: Option<&ExecutionIdentity>,
    adapter: &Option<String>,
) -> Result<()> {
    let (true, Some(authority)) = (renewing, authority) else {
        return Ok(());
    };
    let confirmed = match evidence {
        Some(evidence) => confirm_original_completion(deps, authority, run, lease, evidence).await,
        None => Err(StoreError::StaleEpoch.into()),
    };
    match confirmed {
        Ok(()) => Ok(()),
        Err(RenewError::Stopped) => Err(Error::elapsed_stopped(adapter.clone(), None)),
        Err(RenewError::Store(failure)) => Err(failure.into()),
    }
}

fn is_cancelled_run(row: Option<Record>, lease: &Lease) -> bool {
    matches!(row, Some(Record { entity: Entity::Run(run), .. })
        if run.status == RunStatus::Cancelled
            && run.error.is_none()
            && run.task_id == lease.task
            && run.agent_id == lease.agent)
}

fn task_cancel_proof(
    unit: &mut dyn orch_core::store::UnitOfWork,
    session: &orch_core::store::leases::restart::RestartSession,
    lease: &Lease,
) -> orch_core::store::Result<bool> {
    Ok(unit.get_restart_session()?.as_ref() == Some(session)
        && unit.get_lease(&lease.task)?.is_none()
        && is_cancelled_run(unit.get(EntityKind::Run, &lease.run)?, lease))
}

/// A reaped worker may recognize R37 only from its own terminal row in its
/// own restart session. Recovery closes a run with an error; bare revocation
/// leaves it unfinished. Neither is proof that its task was cancelled.
async fn cancelled_by_task(
    deps: &Dependencies,
    authority: Option<&crate::container::restart_authority::Authority>,
    lease: &Lease,
    #[cfg_attr(
        not(test),
        expect(unused_variables, reason = "writer refusal test barriers")
    )]
    control: &Control,
) -> std::result::Result<bool, RenewError> {
    let Some(authority) = authority else {
        return Ok(false);
    };
    let mut grace = SupervisionGrace::new(tokio::time::Instant::now());
    loop {
        let session = authority.session.clone();
        let lease = lease.clone();
        #[cfg(test)]
        Control::start_barrier(&control.seams.before_cancel_proof).await;
        tokio::select! {
            biased;
            _ = authority.wait_stopped() => return Err(RenewError::Stopped),
            result = grace.bounded(tokio::time::sleep_until(grace.retry_at)) => result?,
        }
        let (proof, not_started) = grace
            .bounded(observe_not_started(authority.fenced(
                deps.storage.as_ref(),
                deps.caller.clone(),
                move |unit| task_cancel_proof(unit, &session, &lease),
            )))
            .await?;
        if matches!(proof, Err(RenewError::Store(StoreError::Backend(_)))) && not_started {
            #[cfg(test)]
            Control::start_barrier(&control.seams.after_cancel_proof_refusal).await;
            grace.defer();
        } else {
            return proof;
        }
    }
}

/// What a start that failed after its claim owes a stop.
#[derive(Debug, PartialEq, Eq)]
enum ClaimStop {
    /// Finish as the failure says: no stop, or the ordinary Failed finish of
    /// the start phase before Running was published (C-1). A bound start's
    /// terminal is chosen with its completion admission, ordered with the latch
    /// (`admit_terminal`): the latch read here decides nothing.
    Settle,
    /// The stop outranked it and nothing is finished.
    Stopped,
    /// Running may be committed: settle only after the same session confirms
    /// it under the coordinator lock.
    Confirm,
    /// Unresolved cleanup, no stop: the claim stays for recovery, unsettled.
    Retain,
}
/// `latched` is whether the stop is latched, which includes every refusal of a
/// write of this very start or of its physical release: each is a read of the
/// latch. `unresolved` is whether cleanup of the original or the delivered
/// child failed, which is never authority to close a possibly live run.
fn claim_stop(bound: bool, phase: StartPhase, latched: bool, unresolved: bool) -> ClaimStop {
    match (bound, phase) {
        (false, _) if unresolved => ClaimStop::Retain,
        (false, _) => ClaimStop::Settle,
        (true, StartPhase::Preparing) => match (unresolved, latched) {
            (false, _) => ClaimStop::Settle,
            (true, true) => ClaimStop::Stopped,
            (true, false) => ClaimStop::Retain,
        },
        (true, _) => match (latched, unresolved) {
            (true, _) => ClaimStop::Stopped,
            (false, true) => ClaimStop::Retain,
            (false, false) => ClaimStop::Confirm,
        },
    }
}

/// Whether the settlement of a failed start left what it held unsettled. An
/// operation error that settled cleanly is not that.
fn custody_failed(settled: &Result<Outcome>) -> bool {
    match settled {
        Ok(_) => false,
        Err(Error::Start(error)) => matches!(
            error.as_ref(),
            StartError::AfterClaim(failure)
                if failure.cleanup.is_some()
                    || failure.delivery_cleanup.is_some()
                    || failure
                        .native_errors()
                        .any(|error| ReapUnresolved::of(error).is_some())
        ),
        Err(_) => true,
    }
}

/// What the worker owes a start that failed after its claim. A stop wins once
/// Running may exist and is then the primary outcome, the start failure and its
/// cleanup errors typed beside it and nothing settled. Admission, spool, finish
/// and lease release follow only `Ok(())` from the same-session confirmation;
/// any other answer leaves the claim for R41 with both causes typed.
///
/// An ordinary Failed settlement counts one attempt, leaves the task to its
/// backoff and keeps admission open. A recovery closure can end the run and
/// release its lease while still returning the worker's original error.
#[allow(
    clippy::too_many_arguments,
    reason = "the worker's own state, passed by reference"
)]
async fn settle_failed_start(
    deps: &Dependencies,
    finish: &Arc<Owner>,
    serial: &Mutex<()>,
    control: &Control,
    authority: Option<&crate::container::restart_authority::Authority>,
    task: &Task,
    agent: &Agent,
    started: Instant,
    mut failure: Box<start::ClaimFailure>,
) -> Result<Outcome> {
    // The caller has released the serial claim guard. A cancelled preparation
    // can settle if the original owner confirms no launch or reap within its
    // return bound, including when shutdown is already draining that child.
    if matches!(failure.cause.as_ref(), StartError::Cancelled)
        && let Some(record) = failure.cleanup.as_ref().and_then(start::retained_launch)
    {
        #[cfg(test)]
        Control::start_barrier(&control.seams.cancelled_launch_recheck).await;
        let proof = record.settle_within(deps.factory.reap_return_bound()).await;
        if matches!(
            proof,
            LaunchSettlement::NoLaunch | LaunchSettlement::Reaped(_)
        ) {
            failure.cleanup = None;
        }
    }
    let unresolved = failure.cleanup.is_some()
        || failure.delivery_cleanup.is_some()
        || failure
            .native_errors()
            .any(|error| ReapUnresolved::of(error).is_some());
    let decision = claim_stop(
        authority.is_some(),
        failure.phase,
        authority.is_some_and(|authority| authority.stopped()),
        unresolved,
    );
    // Held through the finish below: nothing else completes beside it.
    let _confirmed = match decision {
        ClaimStop::Settle => None,
        // The owned start waits for its admitted write. Cleanup errors never
        // become authority to close a potentially live run.
        ClaimStop::Retain => return Err(Error::Start(Box::new(StartError::AfterClaim(failure)))),
        ClaimStop::Stopped => return Err(Error::elapsed_stopped_start(failure)),
        ClaimStop::Confirm => {
            let authority = authority.expect("bound runtime");
            let held = serial.lock().await;
            match confirm_claim(deps, authority, &failure.claim.lease).await {
                Ok(()) => Some(held),
                // A cancel took the gate first: the finish below then only
                // fills in the run's usage.
                Err(RenewError::Store(StoreError::StaleEpoch)) => {
                    match cancelled_by_task(deps, Some(authority), &failure.claim.lease, control)
                        .await
                    {
                        Ok(true) => Some(held),
                        Err(RenewError::Stopped) => {
                            return Err(Error::elapsed_stopped_start(failure));
                        }
                        Ok(false) | Err(RenewError::Store(_)) => {
                            return Err(Error::UnconfirmedStart {
                                start: Box::new(StartError::AfterClaim(failure)),
                                confirmation: Box::new(StoreError::StaleEpoch),
                            });
                        }
                    }
                }
                Err(RenewError::Stopped) => return Err(Error::elapsed_stopped_start(failure)),
                Err(RenewError::Store(confirmation)) => {
                    return Err(Error::UnconfirmedStart {
                        start: Box::new(StartError::AfterClaim(failure)),
                        confirmation: Box::new(confirmation),
                    });
                }
            }
        }
    };
    // Delivery abort cancels the adapter token to join its worker. That
    // cleanup signal must not erase an unrelated original start failure. A
    // start that may still be Preparing chooses its terminal and admits its
    // completion in one step with the latch (C-1); a confirmed one was
    // committed before any later stop and takes no latch.
    let cancelled = match (decision, authority) {
        (ClaimStop::Settle, Some(authority)) => {
            #[cfg(test)]
            control.seam(|seams| &seams.classified);
            authority.ordered_with_stop(|latched| admit_terminal(control, &failure, latched))
        }
        _ => admit_terminal(control, &failure, false),
    };
    let mut failed_task = task.clone();
    if let Entity::Run(run) = &failure.claim.run.entity {
        failed_task.attempts = run.attempt;
    }
    let record = finish_record(
        deps,
        &failed_task,
        agent,
        &failure.claim.lease,
        Terminal {
            status: if cancelled {
                RunStatus::Cancelled
            } else {
                RunStatus::Failed
            },
            error: Some(failure.cause.to_string()),
            result: None,
            // No adapter event exists before a spawn, so only the requested
            // model is known: counters and version stay unknown, not zero.
            usage: requested_usage(agent),
            runtime_ms: started.elapsed().as_millis() as u64,
            now_ms: deps.clock.now_ms(),
            error_kind: None,
            tokens: None,
        },
        None,
    )?;
    #[cfg(test)]
    control
        .seams
        .finish_submissions
        .fetch_add(1, Ordering::Relaxed);
    match finish.submit_failed_start(record, &failure.claim).await {
        Err(finish_failure) => Err(Error::Finish {
            failure: finish_failure,
            primary: Some(Box::new(Error::Start(Box::new(StartError::AfterClaim(
                failure,
            ))))),
        }),
        Ok(_) if cancelled => Ok(Outcome::Cancelled),
        Ok(true) => Ok(Outcome::Finished(Disposition::Committed)),
        // Partial writes and recovery closures can retire the spool entry.
        // Only a full Failed settlement permits more work.
        Ok(false) => Err(Error::Start(Box::new(StartError::AfterClaim(failure)))),
    }
}

/// Whether a failed start finishes Cancelled, chosen with its first
/// irreversible completion admission as one step, and under the lock a latch is
/// published under for a start that may still be Preparing. A latched stop
/// ended the choice first: C-1's ordinary Failed, whatever cancellation was
/// accepted meanwhile, and admitted irreversibly even over one, so no later
/// cancel is accepted before the finish. Otherwise the admission came first
/// and its ordinary outcome stands, a stop that follows changing none of it. A
/// cancellation accepted before the admission wins it; one after finds it
/// admitted.
fn admit_terminal(control: &Control, failure: &start::ClaimFailure, latched: bool) -> bool {
    let cancelled = if latched {
        // Failed is final once the stop is first: admitted even over a prior
        // accepted cancel, so no later cancel is accepted before the finish.
        control.admit_failed_completion();
        false
    } else {
        !control.admit_completion() || matches!(failure.cause.as_ref(), StartError::Cancelled)
    };
    #[cfg(test)]
    control.seam(|seams| &seams.ordered);
    cancelled
}

/// The same-session confirmation of a claim whose start failed after Running
/// may have been published: its session is active and its exact lease is still
/// held. One daemon-owned barrier ordered with the stop (#935): a busy writer
/// is waited for, not taken as an unconfirmed start.
async fn confirm_claim(
    deps: &Dependencies,
    authority: &crate::container::restart_authority::Authority,
    lease: &Lease,
) -> std::result::Result<(), RenewError> {
    let session = authority.session.clone();
    let lease = lease.clone();
    authority
        .fenced_barrier(deps.storage.as_ref(), deps.caller.clone(), move |unit| {
            if unit.get_restart_session()?.as_ref() != Some(&session)
                || unit
                    .get_lease(&lease.task)?
                    .is_none_or(|current| !start::same_lease(&current, &lease))
            {
                return Err(StoreError::StaleEpoch);
            }
            Ok(())
        })
        .await
}

/// The completion-admission sample: whether a stop wins over an exit that no
/// renewal confirmed. A run whose renewal already failed has its own cause, and
/// one confirmed complete (`renewing == false`) or never bound takes no sample.
fn completion_stopped(
    renewal_failed: bool,
    renewing: bool,
    authority: Option<&crate::container::restart_authority::Authority>,
) -> bool {
    !renewal_failed && renewing && authority.is_some_and(|a| a.sample_stop().is_err())
}

/// What a worker owes once its original child has been reaped, before any
/// completion effect: `Some` is the error it returns with no finish and no row
/// or lease change, `None` lets it complete. `origin` is the renewal that
/// failed (the stop, or an independent storage or custody error), and
/// `stopped_now` the completion-admission sample of an unconfirmed exit. A
/// stop keeps a failed reap typed beside it and never compensates it.
fn after_reap(
    reaped: std::result::Result<(), orch_core::Error>,
    origin: Option<RenewError>,
    adapter: &Option<String>,
    stopped_now: bool,
) -> Option<Error> {
    match (reaped, origin) {
        (Err(cleanup), Some(RenewError::Stopped)) => {
            Some(Error::elapsed_stopped(adapter.clone(), Some(cleanup)))
        }
        (Err(cleanup), Some(RenewError::Store(primary))) => {
            Some(reap_failure(Some(primary), adapter.clone(), cleanup))
        }
        (Err(cleanup), None) if stopped_now => {
            Some(Error::elapsed_stopped(adapter.clone(), Some(cleanup)))
        }
        (Err(cleanup), None) => Some(reap_failure(None, adapter.clone(), cleanup)),
        (Ok(()), Some(RenewError::Stopped)) => Some(Error::elapsed_stopped(adapter.clone(), None)),
        (Ok(()), Some(RenewError::Store(error))) => Some(error.into()),
        (Ok(()), None) if stopped_now => Some(Error::elapsed_stopped(adapter.clone(), None)),
        (Ok(()), None) => None,
    }
}

fn reap_failure(
    renewal: Option<StoreError>,
    adapter: Option<String>,
    cleanup: orch_core::Error,
) -> Error {
    match renewal {
        Some(primary) => Error::RenewalReap {
            primary: Box::new(primary),
            adapter,
            cleanup,
        },
        None => Error::Reap {
            primary: adapter,
            cleanup,
        },
    }
}

/// What a run's usage holds before any adapter event: the model the agent
/// requests and nothing else. Counters stay unknown (never zero), and so does
/// the CLI version: 1.1 probes for none (owner decision E401). Every finish of
/// a run starts from this, so a failure or cancellation before the spawn still
/// records the requested model.
fn requested_usage(agent: &Agent) -> orch_core::RunUsage {
    orch_core::RunUsage::new(agent.config.model.as_deref(), None)
}

struct Terminal {
    status: RunStatus,
    error: Option<String>,
    result: Option<String>,
    usage: orch_core::RunUsage,
    runtime_ms: u64,
    now_ms: i64,
    error_kind: Option<orch_domain::AdapterErrorKind>,
    tokens: Option<orch_domain::TokenUsage>,
}
fn finish_record(
    deps: &Dependencies,
    task: &Task,
    agent: &Agent,
    lease: &orch_core::store::leases::Lease,
    terminal: Terminal,
    completion_override: Option<TaskStatus>,
) -> Result<FinishRecord> {
    let Terminal {
        status,
        error,
        result,
        usage,
        runtime_ms,
        now_ms: now,
        error_kind,
        tokens,
    } = terminal;
    let follow_failure_rule = matches!(status, RunStatus::Failed | RunStatus::TimedOut)
        || (status == RunStatus::Cancelled && completion_override == Some(TaskStatus::Failed));
    let retry = if follow_failure_rule && task.attempts < task.max_attempts {
        let delay = orch_domain::calculate_retry_delay(
            task.attempts.saturating_sub(1),
            deps.config.scheduling.retry_base_delay_ms,
            deps.config.scheduling.retry_max_delay_ms,
        );
        Some(RetryObservation {
            next_attempt: task
                .attempts
                .checked_add(1)
                .ok_or(StoreError::CounterExhausted)?,
            base_delay_ms: deps.config.scheduling.retry_base_delay_ms,
            max_delay_ms: deps.config.scheduling.retry_max_delay_ms,
            sampled_delay_ms: delay,
            due_at_ms: now
                .checked_add(i64::try_from(delay).map_err(|_| StoreError::CounterExhausted)?)
                .ok_or(StoreError::CounterExhausted)?,
        })
    } else {
        None
    };
    let approval = agent
        .config
        .approval_policy
        .unwrap_or(deps.config.defaults.agent.approval_policy);
    Ok(FinishRecord {
        project: deps.caller.project.clone(),
        run: lease.run.clone(),
        task: lease.task.clone(),
        agent: lease.agent.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        outcome: orch_core::store::finish::RunOutcome {
            status,
            finished_at: orch_core::clock::iso_from_epoch_ms(now),
            error,
            error_kind,
            tokens,
        },
        result,
        usage,
        last_event_number: None,
        event_gaps: vec![],
        policy: FinishPolicy {
            decision: Some(if completion_override.is_some() {
                crate::container::finish_spool::port::DecisionContext::ExplicitOverride
            } else {
                crate::container::finish_spool::port::DecisionContext::Ordinary
            }),
            attempt: task.attempts,
            max_attempts: task.max_attempts,
            task_autonomous: task.is_autonomous(),
            remote_controlled: false,
            approval_policy: Some(approval),
            completion_override,
            local_accounting: true,
            runtime_ms,
            remove_workspace: false,
            now_ms: now,
            retry,
        },
    })
}
#[cfg(test)]
mod environment_tests;
#[cfg(test)]
pub(super) mod tests;
