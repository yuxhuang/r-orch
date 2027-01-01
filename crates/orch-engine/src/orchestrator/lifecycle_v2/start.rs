//! R35 and R146 transactions. This private consumer does not enable dispatch.
//!
//! The caller authenticates the dispatcher, checks dependencies/goals/scope and
//! obtains disk/process admission before calling. The run cap is checked again
//! in the claim transaction. Workspace and executable preparation remain owned
//! by their ports; a held child is the only accepted second-transaction input.
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[cfg(target_os = "linux")]
use crate::container::held_launch::{LaunchRecord, LaunchSettlement};
#[cfg(target_os = "linux")]
use crate::container::restart_authority::RenewError;
#[cfg(target_os = "linux")]
use std::sync::Mutex;

use orch_core::{
    clock::Clock,
    process::{HeldChild, HeldProcessManager, SpawnReservation, SpawnedChild},
    store::{
        Caller, Entity, EntityKind, Lane, Principal, Record, Storage, StorageExt, StoreError,
        UnitOfWork,
        events::SequencedEvent,
        intents::{Intent, IntentPayload},
        leases::Lease,
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_domain::{RunStatus, TaskStatus};
use tokio_util::sync::CancellationToken;

use super::super::claim_v2::{self, ClaimRequest, ClaimResult, Mode, Refusal};
#[cfg(target_os = "linux")]
use super::read_open;
use crate::joined_controls::{self, Effect, Launch, Origin, Start};
use crate::run_cap;
use crate::scheduler::stored::PlanEvidence;

#[derive(Debug, thiserror::Error)]
pub(super) enum StartError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    AfterClaim(Box<ClaimFailure>),
    #[error("preparing receipt unknown: {primary}; settlement: {settlement:?}")]
    PrepareUnknown {
        primary: Box<StoreError>,
        settlement: Option<Box<StoreError>>,
        attempt: Arc<PreparingAttempt>,
    },
    #[error("start request key conflicts with an earlier body")]
    RequestKeyConflict,
    #[error("launch admission refused")]
    Admission,
    #[error("launch cancelled")]
    Cancelled,
    /// The elapsed stop was latched before the held child could be released.
    /// Nothing was released: the original child was aborted and reaped.
    #[error("elapsed observation stopped before the held child was released")]
    ReleaseRefused,
    #[error(transparent)]
    Process(#[from] orch_core::Error),
    #[error(transparent)]
    Diagnostics(#[from] orch_core::store::retries::stream::RetryStreamError),
}
impl StartError {
    pub(super) fn has_unsettled_plan(&self) -> bool {
        matches!(self, Self::PrepareUnknown { attempt, .. }
            if attempt.gate.as_ref().is_some_and(|gate| gate.plan.is_some()))
    }
}

type Result<T> = std::result::Result<T, StartError>;

#[cfg(test)]
pub(super) struct X6Start {
    pub(super) process: orch_core::process::ProcessIdentity,
    pub(super) claim: Lease,
    pub(super) readback: tokio::sync::Notify,
    pub(super) confirm: tokio::sync::Semaphore,
}

/// Durable identity only: this is never admission or release authority.
#[derive(Debug, Clone)]
pub(super) struct ClaimedStart {
    pub(super) caller: Caller,
    pub(super) task: Record,
    pub(super) agent_revision: orch_core::store::Revision,
    pub(super) run: Record,
    pub(super) lease: Lease,
    pub(super) intent: Intent,
    pub(super) process: Option<orch_core::process::ProcessIdentity>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartPhase {
    Preparing,
    /// Recovery must settle or serialize behind the admitted write. An early
    /// Preparing snapshot cannot establish rollback and must not end recovery.
    CommitUnknown,
    RunningConfirmed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CleanupOutcome {
    Reaped,
    Identified(orch_core::process::IdentifiedStop),
}

#[derive(Debug, thiserror::Error)]
#[error(
    "{phase:?}: {cause}; cleanup failure: {cleanup:?}; delivery cleanup failure: {delivery_cleanup:?}"
)]
pub(super) struct ClaimFailure {
    pub(super) claim: ClaimedStart,
    pub(super) phase: StartPhase,
    #[source]
    pub(super) cause: Box<StartError>,
    pub(super) cleanup: Option<orch_core::Error>,
    pub(super) delivery_cleanup: Option<orch_core::Error>,
    pub(super) cleanup_outcome: Option<CleanupOutcome>,
}

/// Keeps the original launch's evidence available after preparation drops.
#[cfg(target_os = "linux")]
#[derive(Debug, thiserror::Error)]
#[error("held launch may have created a child before preparation ended")]
struct LaunchUnconfirmed {
    record: LaunchRecord,
    #[source]
    cause: Option<orch_core::Error>,
}

#[cfg(target_os = "linux")]
pub(super) fn unconfirmed_launch(record: LaunchRecord) -> orch_core::Error {
    launch_custody_error(record, None)
}

#[cfg(target_os = "linux")]
pub(super) fn unconfirmed_launch_after(
    record: LaunchRecord,
    cause: orch_core::Error,
) -> orch_core::Error {
    launch_custody_error(record, Some(cause))
}

#[cfg(target_os = "linux")]
fn launch_custody_error(record: LaunchRecord, cause: Option<orch_core::Error>) -> orch_core::Error {
    orch_core::Error::Io {
        context: "held launch custody".into(),
        path: None,
        source: std::io::Error::other(LaunchUnconfirmed { record, cause }),
    }
}

#[cfg(target_os = "linux")]
fn launch_custody(error: &orch_core::Error) -> Option<&LaunchUnconfirmed> {
    let orch_core::Error::Io { source, .. } = error else {
        return None;
    };
    source.get_ref()?.downcast_ref::<LaunchUnconfirmed>()
}

#[cfg(target_os = "linux")]
pub(super) fn retained_launch(error: &orch_core::Error) -> Option<&LaunchRecord> {
    launch_custody(error).map(|pending| &pending.record)
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn retained_launch_cause(error: &orch_core::Error) -> Option<&orch_core::Error> {
    launch_custody(error)?.cause.as_ref()
}

impl ClaimFailure {
    #[cfg(target_os = "linux")]
    pub(super) fn launch_unconfirmed(&self) -> bool {
        self.cleanup.as_ref().and_then(retained_launch).is_some()
    }

    pub(super) fn native_errors(&self) -> impl Iterator<Item = &orch_core::Error> {
        self.cleanup
            .iter()
            .chain(&self.delivery_cleanup)
            .chain(match self.cause.as_ref() {
                StartError::Process(error) => Some(error),
                _ => None,
            })
    }
}

impl PreparedStart {
    fn identity(&self, caller: Caller) -> ClaimedStart {
        ClaimedStart {
            caller,
            task: self.task.clone(),
            agent_revision: self.agent.revision,
            run: self.run.clone(),
            lease: self.lease.clone(),
            intent: self.intent.clone(),
            process: None,
        }
    }
}

impl StartError {
    fn after_claim(
        self,
        claim: &ClaimedStart,
        phase: StartPhase,
        cleanup: Option<orch_core::Error>,
    ) -> Self {
        self.after_child_cleanup(claim, phase, None, cleanup)
    }

    fn after_child_cleanup(
        self,
        claim: &ClaimedStart,
        phase: StartPhase,
        outcome: Option<CleanupOutcome>,
        cleanup: Option<orch_core::Error>,
    ) -> Self {
        Self::AfterClaim(Box::new(ClaimFailure {
            claim: claim.clone(),
            phase,
            cause: Box::new(self),
            cleanup,
            delivery_cleanup: None,
            cleanup_outcome: outcome,
        }))
    }
}

async fn abort_held(
    child: HeldChild,
    claim: &ClaimedStart,
    phase: StartPhase,
    cause: StartError,
) -> StartError {
    let (outcome, cleanup) = match child.abort().await {
        Ok(()) => (Some(CleanupOutcome::Reaped), None),
        Err(error) => (None, Some(error)),
    };
    cause.after_child_cleanup(claim, phase, outcome, cleanup)
}

/// Trusted dispatcher inputs. The hash is of its canonical request body, as
/// required by the request-key port; it is never taken from a task principal.
pub(super) struct StartRequest {
    pub(super) selection: ClaimRequest,
    pub(super) explicit: bool,
    pub(super) key: String,
    pub(super) request_sha256: String,
}

#[derive(Clone)]
pub(super) struct RestartStart {
    pub session: orch_core::store::leases::restart::RestartSession,
    pub evidence: orch_core::store::leases::restart::ExecutionIdentity,
}

/// An already-durable prompt, held against deletion until TX2 takes custody.
pub(crate) trait StagedPrompt: Send + Sync {
    fn matches(&self, prompt: &str) -> bool;
}

pub(super) struct PreparedStart {
    #[cfg(target_os = "linux")]
    pub(super) restart: Option<Arc<crate::container::restart_authority::Authority>>,
    pub(super) control: Option<Arc<super::coordinator::Control>>,
    gate: Option<Arc<Gate>>,
    /// The runtime's injected clock: supervision and the completion time of
    /// the start intent.
    #[cfg(target_os = "linux")]
    pub(super) supervision_clock: Option<Arc<dyn Clock>>,
    #[cfg(target_os = "linux")]
    launch_record: Arc<Mutex<Option<LaunchRecord>>>,
    delivery_owns_cleanup: bool,
    pub(super) staged_prompt: Option<Box<dyn StagedPrompt>>,
    pub(super) task: Record,
    pub(super) agent: Record,
    pub(super) run: Record,
    pub(super) lease: Lease,
    pub(super) intent: Intent,
    pub(super) admission: Option<Box<dyn SpawnReservation>>,
}

#[cfg(target_os = "linux")]
impl PreparedStart {
    pub(super) fn retain_launch(&self, record: LaunchRecord) {
        *self.launch_record.lock().unwrap_or_else(|e| e.into_inner()) = Some(record);
    }
}

impl PreparedStart {
    /// Reads the completion time of the start intent, when called. The bound
    /// runtime, the only composition outside tests, injects its clock; a
    /// caller with none gets the system's wall time, never the claim time.
    fn completion_time(&self) -> impl FnOnce() -> i64 + Send + 'static {
        #[cfg(target_os = "linux")]
        let injected = self.supervision_clock.clone();
        #[cfg(not(target_os = "linux"))]
        let injected: Option<Arc<dyn Clock>> = None;
        move || injected.map_or_else(system_ms, |clock| clock.now_ms())
    }
}

/// Milliseconds since the Unix epoch.
fn system_ms() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

pub(super) enum PrepareOutcome {
    Prepared(Box<PreparedStart>),
    Refused(Refusal),
    AtCapacity,
    /// The caller must send this to R39 final-failure recording, never launch.
    Exhausted(Record),
    ExhaustionCommitted(Vec<orch_domain::OrchestratorEvent>),
    /// A replay is a receipt, never fresh authority to prepare another child.
    Replay(Option<String>),
    /// Final admission refused it, under the seal or a gated start's own
    /// controls: nothing was written.
    Controlled(joined_controls::Refusal),
}

type CurrentPlan = dyn Fn(&PlanEvidence) -> bool + Send + Sync;

pub(super) struct PlanFence {
    evidence: Box<PlanEvidence>,
    current: Box<CurrentPlan>,
}

impl PlanFence {
    pub(super) fn new(
        evidence: Box<PlanEvidence>,
        current: impl Fn(&PlanEvidence) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            evidence,
            current: Box::new(current),
        }
    }
}

/// The start controls of one local launch request and the seat its writes are
/// admitted on. Nothing in production makes one.
pub(super) struct Gate {
    launch: Arc<Launch>,
    origin: Origin,
    plan: Option<PlanFence>,
    clock: Arc<dyn Clock>,
    inbound: Option<std::sync::Weak<crate::peer_facade::inbound::Inbound>>,
    preapproval: OnceLock<bool>,
    seat: std::sync::Mutex<Option<Start>>,
    /// Why `go` refused the release, once it has.
    refused: OnceLock<joined_controls::Refusal>,
}

impl Gate {
    pub(super) fn new(
        launch: Arc<Launch>,
        origin: Origin,
        plan: Option<PlanFence>,
        clock: Arc<dyn Clock>,
        inbound: Option<std::sync::Weak<crate::peer_facade::inbound::Inbound>>,
    ) -> Self {
        Self {
            launch,
            origin,
            plan,
            clock,
            inbound,
            preapproval: OnceLock::new(),
            seat: std::sync::Mutex::new(None),
            refused: OnceLock::new(),
        }
    }

    pub(super) fn bind_preapproval(&self, value: bool) {
        if self.plan.is_some() {
            let _ = self.preapproval.set(value);
        }
    }

    /// The selected records are inputs to process preparation. A later
    /// snapshot can only supply those inputs for the original incarnation.
    pub(super) fn matches_selection(&self, task: &Record, agent: &Record) -> bool {
        self.plan.as_ref().is_none_or(|plan| {
            plan.evidence.task == (task.revision, task.position)
                && plan.evidence.agent == (agent.revision, agent.position)
        })
    }

    fn seat(&self) -> std::sync::MutexGuard<'_, Option<Start>> {
        self.seat.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Final admission, directly before a durable write: a new seat for the
    /// first one, the same seat for a further one.
    pub(super) fn admit(&self) -> std::result::Result<(), joined_controls::Refusal> {
        let mut seat = self.seat();
        match seat.as_mut() {
            Some(held) => held.admit_next(),
            None => {
                *seat = Some(self.launch.admit()?);
                Ok(())
            }
        }
    }

    pub(super) fn settle(&self, effect: Effect) {
        if let Some(seat) = self.seat().as_ref() {
            seat.settle(effect);
        }
    }

    pub(super) fn end(&self, custody_failed: bool) {
        if let Some(seat) = self.seat().take() {
            seat.end(custody_failed);
        }
    }

    pub(super) fn end_held(&self) {
        if let Some(seat) = self.seat().take() {
            seat.end_held();
        }
    }

    /// The admitted write returned `error`.
    pub(super) fn fail(&self, error: &StoreError) {
        if let Some(seat) = self.seat().take() {
            seat.fail(error);
        }
    }

    pub(super) fn observe(&self, run: &str) {
        self.launch.observe(run.to_owned());
    }

    /// The second permission. Without a seat there is none.
    fn go(&self) -> bool {
        let permitted = self
            .seat()
            .as_ref()
            .map_or(Err(joined_controls::Refusal::Interrupted), Start::go);
        match permitted {
            Ok(()) => true,
            Err(refusal) => {
                let _ = self.refused.set(refusal);
                false
            }
        }
    }

    /// Set once `go` refused the release: the claim then stands with its seat
    /// open, and recovery judges it.
    pub(super) fn refused_go(&self) -> Option<joined_controls::Refusal> {
        self.refused.get().copied()
    }

    /// What the claim's transaction says about its admitted write. A committed
    /// claim and a spent retry budget keep the seat: the start goes on.
    fn claimed(&self, reserved: &Result<Reserved>) {
        match reserved {
            Ok(Reserved::Prepared(value)) => self.settle(Effect::Committed {
                run: value.2.run.clone(),
            }),
            Ok(Reserved::Exhausted(_)) => self.settle(Effect::NotCommitted),
            Ok(Reserved::ExhaustionCommitted { .. }) => {
                self.settle(Effect::CommittedNoRun);
                self.end(false);
            }

            Ok(Reserved::Replay(run)) => {
                self.settle(Effect::NotCommitted);
                if let Some(run) = run {
                    self.observe(run);
                }
                self.end(false);
            }
            Ok(Reserved::Refused(_) | Reserved::AtCapacity | Reserved::KeyConflict) => {
                self.settle(Effect::NotCommitted);
                self.end(false);
            }
            Err(StartError::PrepareUnknown { .. }) => {
                self.settle(Effect::Undecided);
                if self.plan.is_none() {
                    self.end(true);
                }
            }
            Err(StartError::Store(error)) => self.fail(error),
            Err(_) => {
                self.settle(Effect::Undecided);
                self.end(true);
            }
        }
    }
}

enum Reserved {
    Prepared(Box<(Record, Record, Lease, Intent, Record)>),
    Refused(Refusal),
    AtCapacity,
    Exhausted(Record),
    ExhaustionCommitted {
        stage: super::permanent_failure::Staged,
        events: Vec<orch_domain::OrchestratorEvent>,
    },
    Replay(Option<String>),
    KeyConflict,
}

/// The separately owned workspace/process producer supplies this after the
/// preparing transaction. Dropping its future must retain port cleanup owners.
pub(super) struct PreparedLaunch {
    pub(super) prepared: PreparedStart,
    pub(super) child: HeldChild,
    pub(super) publication: HeldPublication,
}

pub(super) struct StartContext<'a> {
    /// Owned daemon jobs settle admitted writes before observing cancellation.
    pub(super) owned: bool,
    pub(super) storage: &'a dyn Storage,
    pub(super) caller: Caller,
    pub(super) scratch: Arc<crate::container::RetryDiagnosticScratch>,
    pub(super) diagnostic_limit: usize,
    pub(super) cancellation: CancellationToken,
}

pub(super) enum LifecycleOutcome {
    NotStarted(PrepareOutcome),
    Released(Box<ReleasedStart>),
}

/// Actual inactive start call order. Diagnostics are consumed and their
/// snapshot is dropped before the claim. This does not replay finishes; the
/// caller must finish R129 replay successfully before invoking this entry.
pub(super) async fn start_lifecycle<C, F, Fut>(
    context: StartContext<'_>,
    request: StartRequest,
    admission: Box<dyn SpawnReservation>,
    consume: C,
    prepare: F,
    process: Arc<dyn HeldProcessManager>,
) -> Result<LifecycleOutcome>
where
    C: FnMut(&mut dyn std::io::Read) -> orch_core::store::retries::stream::Result<()>
        + Send
        + 'static,
    F: FnOnce(PreparedStart) -> Fut,
    Fut: std::future::Future<Output = Result<PreparedLaunch>>,
{
    start_lifecycle_gated(context, request, admission, consume, prepare, process, None).await
}

/// [`start_lifecycle`] under the start controls of `gate`: final admission
/// directly before the claim, and `go` in the step that releases the child.
async fn start_lifecycle_gated<C, F, Fut>(
    context: StartContext<'_>,
    request: StartRequest,
    admission: Box<dyn SpawnReservation>,
    consume: C,
    prepare: F,
    process: Arc<dyn HeldProcessManager>,
    gate: Option<Arc<Gate>>,
) -> Result<LifecycleOutcome>
where
    C: FnMut(&mut dyn std::io::Read) -> orch_core::store::retries::stream::Result<()>
        + Send
        + 'static,
    F: FnOnce(PreparedStart) -> Fut,
    Fut: std::future::Future<Output = Result<PreparedLaunch>>,
{
    dispatcher(&context.caller)?;
    if gate.as_ref().is_none_or(|gate| gate.plan.is_none()) {
        let snapshot = context.storage.read(context.caller.clone()).await?;
        super::consume_retry_diagnostics(
            context.scratch,
            snapshot.as_ref(),
            context.diagnostic_limit,
            context.cancellation.clone(),
            consume,
        )
        .await?;
        drop(snapshot);
    }
    let outcome = prepare_start_gated(
        context.storage,
        context.caller.clone(),
        request,
        admission,
        context.cancellation.clone(),
        context.owned,
        gate.clone(),
    )
    .await?;
    let mut prepared = match outcome {
        PrepareOutcome::Prepared(prepared) => *prepared,
        outcome => return Ok(LifecycleOutcome::NotStarted(outcome)),
    };
    prepared.gate = gate;
    let claim = prepared.identity(context.caller.clone());
    // Keep the native record outside the preparation future cancellation can drop.
    #[cfg(target_os = "linux")]
    let launch_record = prepared.launch_record.clone();
    let launch = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => Err(StartError::Cancelled),
        result = prepare(prepared) => result,
    };
    let launch = launch.map_err(|cause| {
        #[cfg(target_os = "linux")]
        let cleanup = launch_record
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .filter(|record| matches!(record.settlement(), LaunchSettlement::Uncertain { .. }))
            .map(unconfirmed_launch);
        #[cfg(not(target_os = "linux"))]
        let cleanup = None;
        cause.after_claim(&claim, StartPhase::Preparing, cleanup)
    })?;
    let started = commit_held_start_mode(
        context.storage,
        context.caller,
        launch.prepared,
        launch.child,
        process,
        launch.publication,
        context.cancellation,
        context.owned,
    )
    .await?;
    Ok(LifecycleOutcome::Released(Box::new(started)))
}

pub(super) fn dispatcher(caller: &Caller) -> orch_core::store::Result<()> {
    match caller.principal {
        Principal::Owner { .. } => Ok(()),
        // A task's authenticated lease is never dispatcher reservation authority.
        Principal::Task { .. } => Err(StoreError::StaleEpoch),
        Principal::Worker { .. } => Err(StoreError::Unrepresentable),
    }
}

pub(super) async fn prepare_start(
    storage: &dyn Storage,
    caller: Caller,
    request: StartRequest,
    admission: Box<dyn SpawnReservation>,
    cancellation: CancellationToken,
) -> Result<PrepareOutcome> {
    prepare_start_mode(storage, caller, request, admission, cancellation, false).await
}

async fn prepare_start_mode(
    storage: &dyn Storage,
    caller: Caller,
    request: StartRequest,
    admission: Box<dyn SpawnReservation>,
    cancellation: CancellationToken,
    owned: bool,
) -> Result<PrepareOutcome> {
    prepare_start_gated(
        storage,
        caller,
        request,
        admission,
        cancellation,
        owned,
        None,
    )
    .await
}

async fn prepare_start_gated(
    storage: &dyn Storage,
    caller: Caller,
    request: StartRequest,
    mut admission: Box<dyn SpawnReservation>,
    cancellation: CancellationToken,
    owned: bool,
    gate: Option<Arc<Gate>>,
) -> Result<PrepareOutcome> {
    dispatcher(&caller)?;
    if cancellation.is_cancelled() {
        return Err(StartError::Cancelled);
    }
    // Final admission, directly before the claim's write. The reservation is
    // refused only once the runtime is sealed or its spawn tracker closed, and
    // that is no failed start: nothing has been written.
    if !admission.try_admit() {
        return Ok(PrepareOutcome::Controlled(
            joined_controls::Refusal::ShuttingDown,
        ));
    }
    if let Some(gate) = &gate
        && let Err(refusal) = gate.admit()
    {
        return Ok(PrepareOutcome::Controlled(refusal));
    }
    let reserved = if owned {
        settled_prepare(storage, caller, request, gate.clone()).await
    } else {
        storage
            .transaction(caller, Lane::Claims, move |unit| {
                reserve_start(unit, request, false, None)
            })
            .await
            .map_err(StartError::from)
    };
    if let Some(gate) = gate {
        gate.claimed(&reserved);
    }
    Ok(match reserved? {
        Reserved::Prepared(value) => {
            let (task, run, lease, intent, agent) = *value;
            PrepareOutcome::Prepared(Box::new(PreparedStart {
                #[cfg(target_os = "linux")]
                restart: None,
                control: None,
                gate: None,
                #[cfg(target_os = "linux")]
                supervision_clock: None,
                #[cfg(target_os = "linux")]
                launch_record: Arc::new(Mutex::new(None)),
                delivery_owns_cleanup: false,
                staged_prompt: None,
                task,
                agent,
                run,
                lease,
                intent,
                admission: Some(admission),
            }))
        }
        Reserved::Refused(reason) => PrepareOutcome::Refused(reason),
        Reserved::AtCapacity => PrepareOutcome::AtCapacity,
        Reserved::Exhausted(row) => PrepareOutcome::Exhausted(row),
        Reserved::ExhaustionCommitted { events, .. } => PrepareOutcome::ExhaustionCommitted(events),
        Reserved::Replay(result) => PrepareOutcome::Replay(result),
        Reserved::KeyConflict => return Err(StartError::RequestKeyConflict),
    })
}

/// Request receipts are checked before mutable selection policy. The port's
/// lookup lives on a unit of work; this read-only callback changes no state.
pub(super) async fn replay_start(
    storage: &dyn Storage,
    caller: Caller,
    key: String,
    hash: String,
    now: i64,
) -> Result<Option<Option<String>>> {
    dispatcher(&caller)?;
    let scope = RequestScope::of(&caller, &key)?;
    let answer = storage
        .transaction(caller, Lane::Entities, move |unit| {
            unit.check_request_key(&scope, "run.start", &hash, now)
        })
        .await?;
    match answer {
        KeyCheck::New => Ok(None),
        KeyCheck::Replay(result) => Ok(Some(Some(result))),
        KeyCheck::ReplayWithoutResult => Ok(Some(None)),
        KeyCheck::Mismatch => Err(StartError::RequestKeyConflict),
    }
}

/// Stored request receipts, read from a committed snapshot and not through the
/// writer. Assembly implements it for the concrete storage.
#[async_trait::async_trait]
pub(crate) trait Receipts: Send + Sync {
    /// The receipt committed under `scope`, checked against `op` and
    /// `req_sha256` as the writer checks it. [`KeyCheck::New`] says only that
    /// this view holds no live receipt.
    async fn receipt(
        &self,
        caller: Caller,
        scope: RequestScope,
        op: &'static str,
        req_sha256: String,
        now_ms: i64,
    ) -> orch_core::store::Result<KeyCheck>;
}

/// [`replay_start`], answered from a committed snapshot when the writer cannot
/// answer (R139): at its drain cutoff it refuses a lookup that a stored receipt
/// still answers, a queued one included. Only a receipt that is there answers.
/// Without one the writer's refusal stands, as it says nothing about the key.
pub(super) async fn retrieve_start(
    storage: &dyn Storage,
    receipts: Option<&dyn Receipts>,
    caller: Caller,
    key: String,
    hash: String,
    now: i64,
) -> Result<Option<Option<String>>> {
    // `replay_start` refuses a caller who is no dispatcher, and that refusal is
    // not the backend's: it is returned before anything is read here.
    let refused = match replay_start(storage, caller.clone(), key.clone(), hash.clone(), now).await
    {
        Err(StartError::Store(error @ StoreError::Backend(_))) => error,
        answer => return answer,
    };
    if let Some(receipts) = receipts {
        let scope = RequestScope::of(&caller, &key)?;
        match receipts
            .receipt(caller, scope, "run.start", hash, now)
            .await
        {
            Ok(KeyCheck::Replay(result)) => return Ok(Some(Some(result))),
            Ok(KeyCheck::ReplayWithoutResult) => return Ok(Some(None)),
            Ok(KeyCheck::Mismatch) => return Err(StartError::RequestKeyConflict),
            Ok(KeyCheck::New) | Err(_) => {}
        }
    }
    Err(refused.into())
}

/// Identity, not expiry, fences the held write. A renewal may change expiry.
pub(super) fn same_lease(actual: &Lease, expected: &Lease) -> bool {
    actual.task == expected.task
        && actual.agent == expected.agent
        && actual.run == expected.run
        && actual.lineage == expected.lineage
        && actual.epoch == expected.epoch
}

fn fence(unit: &dyn UnitOfWork, lease: &Lease) -> orch_core::store::Result<()> {
    let leases = unit.list_leases()?;
    // Do not emit even an empty event batch until duplicate run leases have
    // been rejected. A corrupt row cannot choose which fence to honor (#449).
    if !unique_run_lease(&leases, lease) {
        return Err(StoreError::StaleEpoch);
    }
    Ok(())
}

fn unique_run_lease(leases: &[Lease], expected: &Lease) -> bool {
    let mut matching = leases.iter().filter(|lease| lease.run == expected.run);
    matching
        .next()
        .is_some_and(|lease| same_lease(lease, expected))
        && matching.next().is_none()
}

pub(super) struct ReleasedStart {
    #[cfg(target_os = "linux")]
    supervision_grace: Option<super::coordinator::SupervisionGrace>,
    pub(super) restart: Option<RestartStart>,
    pub(super) run: Record,
    pub(super) lease: Lease,
    pub(super) child: SpawnedChild,
}

pub(super) struct HeldPublication {
    pub(super) branch: Option<String>,
    pub(super) prompt: String,
    pub(super) workspace_display: String,
    pub(super) events: Vec<SequencedEvent>,
}

/// Commits a complete native Run update. Native storage publishes/syncs prompt
/// chunks on its blocking writer before the transaction can name those bytes.
/// There is no independent prompt linkage writer and no PID-only path.
pub(super) async fn commit_held_start(
    storage: &dyn Storage,
    caller: Caller,
    prepared: PreparedStart,
    child: HeldChild,
    process: Arc<dyn HeldProcessManager>,
    publication: HeldPublication,
    cancellation: CancellationToken,
) -> Result<ReleasedStart> {
    commit_held_start_mode(
        storage,
        caller,
        prepared,
        child,
        process,
        publication,
        cancellation,
        false,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "owned settlement is internal to the existing fenced start"
)]
pub(super) async fn commit_held_start_mode(
    storage: &dyn Storage,
    caller: Caller,
    mut prepared: PreparedStart,
    child: HeldChild,
    process: Arc<dyn HeldProcessManager>,
    publication: HeldPublication,
    cancellation: CancellationToken,
    owned: bool,
) -> Result<ReleasedStart> {
    let identity = child.identity().clone();
    let mut claim = prepared.identity(caller.clone());
    claim.process = Some(identity.clone());
    if let Err(error) = dispatcher(&caller) {
        return Err(abort_held(child, &claim, StartPhase::Preparing, error.into()).await);
    }
    if prepared.admission.is_some() {
        return Err(abort_held(child, &claim, StartPhase::Preparing, StartError::Admission).await);
    }
    if cancellation.is_cancelled() {
        return Err(abort_held(child, &claim, StartPhase::Preparing, StartError::Cancelled).await);
    }
    // The adapter continuation and held child are already split and owned.
    // Every fallible authority observation therefore uses the same definite
    // abort/reap and typed secondary-cleanup path as other after-claim failures.
    #[cfg(target_os = "linux")]
    let restart = match &prepared.restart {
        Some(authority) => match authority.observe(process.as_ref(), &identity) {
            Ok(evidence) => Some(RestartStart {
                session: authority.session.clone(),
                evidence,
            }),
            Err(error) => {
                return Err(abort_held(child, &claim, StartPhase::Preparing, error.into()).await);
            }
        },
        None => None,
    };
    #[cfg(not(target_os = "linux"))]
    let restart: Option<RestartStart> = None;
    let mut expected = prepared.run.clone();
    let Entity::Run(run) = &mut expected.entity else {
        return Err(abort_held(
            child,
            &claim,
            StartPhase::Preparing,
            StoreError::Unrepresentable.into(),
        )
        .await);
    };
    if run.status != RunStatus::Preparing
        || run.pid.is_some()
        || run.process_start.is_some()
        || run.id != prepared.lease.run
        || run.task_id != prepared.lease.task
        || run.agent_id != prepared.lease.agent
    {
        return Err(abort_held(
            child,
            &claim,
            StartPhase::Preparing,
            StoreError::StaleEpoch.into(),
        )
        .await);
    }
    let staged_prompt = prepared.staged_prompt.take();
    if staged_prompt
        .as_ref()
        .is_some_and(|staged| !staged.matches(&publication.prompt))
    {
        return Err(abort_held(
            child,
            &claim,
            StartPhase::Preparing,
            StoreError::Backend(orch_core::Error::other(
                "staged run prompt does not match TX2",
            ))
            .into(),
        )
        .await);
    }
    run.status = RunStatus::Running;
    run.pid = Some(identity.pid);
    run.process_start = Some(identity.start.as_str().to_owned());
    run.prompt = publication.prompt;
    run.workspace_path = publication.workspace_display;
    expected.revision = match expected.revision.next() {
        Ok(revision) => revision,
        Err(error) => {
            return Err(abort_held(child, &claim, StartPhase::Preparing, error.into()).await);
        }
    };
    let workspace_display = run.workspace_path.clone();
    let written = expected.clone();
    let lease = prepared.lease.clone();
    let old_revision = prepared.run.revision;
    let intent = prepared.intent.clone();
    let mut expected_task = prepared.task.clone();
    let changed_task = publication.branch.is_some();
    if let Some(branch) = publication.branch {
        let Entity::Task(task) = &mut expected_task.entity else {
            return Err(abort_held(
                child,
                &claim,
                StartPhase::Preparing,
                StoreError::Unrepresentable.into(),
            )
            .await);
        };
        task.workspace = Some(workspace_display);
        task.proof.get_or_insert_with(Default::default).branch = Some(branch);
        expected_task.revision = match expected_task.revision.next() {
            Ok(revision) => revision,
            Err(error) => {
                return Err(abort_held(child, &claim, StartPhase::Preparing, error.into()).await);
            }
        };
    }
    let task = prepared.task.clone();
    let task_write = expected_task.clone();
    let agent = prepared.agent.clone();
    let published = Arc::new(Publication {
        caller: caller.clone(),
        preparing: prepared.run.clone(),
        running: expected.clone(),
        task: expected_task.clone(),
        agent: prepared.agent.clone(),
        lease: prepared.lease.clone(),
        intent: prepared.intent.clone(),
        completed: OnceLock::new(),
    });
    let stamp = published.clone();
    let completion_time = prepared.completion_time();
    let written_restart = restart.clone();
    #[cfg(test)]
    let x6 = prepared
        .control
        .as_ref()
        .and_then(|control| control.take_x6_start());
    #[cfg(test)]
    let x6_writer = x6.clone().map(|probe| {
        (
            probe,
            identity.clone(),
            prepared.run.clone(),
            expected.clone(),
            expected_task.clone(),
        )
    });
    let publish = move |unit: &mut dyn UnitOfWork| -> orch_core::store::Result<Record> {
        // A dropped receipt does not end custody of an admitted write. The
        // writer's reservation protects the objects through settlement.
        let _staged_prompt = staged_prompt;
        #[cfg(test)]
        if let Some((x6, selected, preparing, _, _)) = &x6_writer {
            assert_eq!(x6.claim, lease);
            assert_eq!(&x6.process, selected);
            assert_eq!(
                unit.get(EntityKind::Run, &lease.run)?.as_ref(),
                Some(preparing)
            );
            assert_eq!(
                unit.get(EntityKind::Task, &lease.task)?.as_ref(),
                Some(&task)
            );
            assert_eq!(
                unit.get(EntityKind::Agent, &lease.agent)?.as_ref(),
                Some(&agent)
            );
        }
        fence(unit, &lease)?;
        claim_v2::selected(unit, EntityKind::Task, &lease.task, task.revision)?;
        claim_v2::selected(unit, EntityKind::Agent, &lease.agent, agent.revision)?;
        let stored_intent = unit.get_intent(intent.id)?.ok_or(StoreError::StaleEpoch)?;
        if stored_intent != intent
            || intent.done_at.is_some()
            || intent.payload
                != (IntentPayload::ProcessStart {
                    run: lease.run.clone(),
                })
        {
            return Err(StoreError::StaleEpoch);
        }
        if changed_task {
            unit.update(task_write.entity, task.revision)?;
        }
        if let Some(restart) = &written_restart {
            unit.reserve_restart_binding(&restart.session, &lease, &restart.evidence)?;
        }
        let record = unit.update(written.entity, old_revision)?;
        unit.append_events(&lease.run, &lease.lineage, lease.epoch, &publication.events)?;
        // Read on the writer, so after every wait for it, and read once: the
        // reconciliation compares the stored row with this value. Retention
        // counts from it, so it cannot be the claim time.
        let completed = *stamp.completed.get_or_init(completion_time);
        unit.finish_intent(intent.id, completed)?;
        #[cfg(test)]
        if let Some((_, _, _, running, next_task)) = &x6_writer {
            let mut done = intent.clone();
            done.done_at = Some(completed);
            assert_eq!(&record, running);
            assert_eq!(
                unit.get(EntityKind::Task, &lease.task)?.as_ref(),
                Some(next_task)
            );
            assert_eq!(
                unit.get(EntityKind::Agent, &lease.agent)?.as_ref(),
                Some(&agent)
            );
            assert_eq!(unit.get_intent(intent.id)?.as_ref(), Some(&done));
            assert_eq!(unit.get_lease(&lease.task)?.as_ref(), Some(&lease));
        }
        Ok(record)
    };
    // The publication, its reconciliation and the readback share one window: a
    // start that settles them later than that is not released (#935).
    #[cfg(target_os = "linux")]
    let accept_until = owned.then(|| tokio::time::Instant::now() + publication_window());
    let receipt = if owned {
        // One daemon-owned write: it waits for a busy writer, is never
        // submitted twice, and an unknown commit is settled by what the rows
        // show (#935). A bound runtime's stop still refuses it.
        let staged = Arc::new(std::sync::Mutex::new(None));
        let stage = staged.clone();
        let work = Box::new(move |unit: &mut dyn UnitOfWork| {
            let record = publish(unit)?;
            *stage.lock().unwrap_or_else(|e| e.into_inner()) = Some(record);
            Ok(())
        });
        let evidence = published.clone();
        #[cfg(target_os = "linux")]
        let settled = match prepared.restart.as_deref() {
            Some(authority) => authority
                .fenced_owned(storage, caller.clone(), Lane::Claims, work, evidence)
                .await
                .map_err(RenewError::into_store),
            None => {
                storage
                    .write_daemon_owned(caller.clone(), Lane::Claims, work, evidence)
                    .await
            }
        };
        #[cfg(not(target_os = "linux"))]
        let settled = storage
            .write_daemon_owned(caller.clone(), Lane::Claims, work, evidence)
            .await;
        settled.and_then(|()| {
            staged
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .ok_or_else(|| {
                    StoreError::Backend(orch_core::Error::other(
                        "publication writer returned no result",
                    ))
                })
        })
    } else {
        let write = storage.transaction(caller.clone(), Lane::Claims, publish);
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                // Dropping the waiter cannot cancel an admitted writer job.
                return Err(abort_held(child, &claim, StartPhase::CommitUnknown, StartError::Cancelled).await);
            }
            result = write => result,
        }
    };
    // The answer of a writer that failed after its COMMIT: the case the
    // reconciliation below is for.
    #[cfg(test)]
    let receipt = if x6.is_some() {
        receipt.and(Err(StoreError::Backend(orch_core::Error::other(
            "synthetic lost publication receipt",
        ))))
    } else {
        receipt
    };
    let confirmed = match receipt {
        Ok(ref record) => *record == expected,
        Err(ref error) if matches!(error, StoreError::Backend(_)) => {
            // A new snapshot, never the pre-write one. No retry of the callback.
            let reconcile = async {
                #[cfg(test)]
                if let Some(x6) = &x6 {
                    x6.readback.notify_one();
                    x6.confirm.acquire().await.unwrap().forget();
                }
                // Only an owned start waits out a refused open here; a
                // request caller keeps its one attempt and its own deadline.
                #[cfg(target_os = "linux")]
                let opened = if owned {
                    read_open::open(
                        storage,
                        &caller,
                        "reconcile",
                        &mut read_open::Window::default(),
                        &cancellation,
                        prepared.restart.as_deref(),
                    )
                    .await
                    .map(|opened| opened.view)
                    .map_err(StoreError::from)
                } else {
                    storage.read(caller.clone()).await
                };
                #[cfg(not(target_os = "linux"))]
                let opened = storage.read(caller.clone()).await;
                match opened {
                    Ok(view) => published.stored(view.as_ref()).await.unwrap_or(false),
                    Err(_) => false,
                }
            };
            tokio::select! {
                biased;
                _ = cancellation.cancelled(), if !owned => false,
                matched = reconcile => matched,
            }
        }
        Err(_) => false,
    };
    if !confirmed || cancellation.is_cancelled() {
        let phase = if confirmed {
            StartPhase::RunningConfirmed
        } else if matches!(&receipt, Err(error) if !matches!(error, StoreError::Backend(_))) {
            StartPhase::Preparing
        } else {
            StartPhase::CommitUnknown
        };
        let cause = if confirmed && cancellation.is_cancelled() {
            StartError::Cancelled
        } else {
            match receipt {
                Err(error) => error.into(),
                Ok(_) => StoreError::StaleEpoch.into(),
            }
        };
        return Err(abort_held(child, &claim, phase, cause).await);
    }
    let checked = if let Some(binding) = restart.clone() {
        let lease = prepared.lease.clone();
        let expected_run = expected.clone();
        let check = move |unit: &mut dyn UnitOfWork| -> orch_core::store::Result<()> {
            fence(unit, &lease)?;
            if unit.get(EntityKind::Run, &lease.run)?.as_ref() != Some(&expected_run)
                || unit.get_restart_session()?.as_ref() != Some(&binding.session)
                || !unit
                    .get_restart_binding(&lease.task)?
                    .is_some_and(|current| {
                        current.session == binding.session.sequence
                            && current.evidence == binding.evidence
                            && same_lease(&current.lease, &lease)
                    })
            {
                return Err(StoreError::StaleEpoch);
            }
            Ok(())
        };
        #[cfg(target_os = "linux")]
        let checked = match prepared.restart.as_deref() {
            // A barrier on the writer, not a snapshot: it is ordered after
            // every write already admitted and with the stop.
            Some(authority) if owned => authority
                .fenced_barrier(storage, caller, check)
                .await
                .map_err(RenewError::into_store),
            _ => storage.transaction(caller, Lane::Entities, check).await,
        };
        #[cfg(not(target_os = "linux"))]
        let checked = storage.transaction(caller, Lane::Entities, check).await;
        checked
    } else if owned && receipt.is_ok() {
        // For a lost receipt the reconciliation snapshot already checked the
        // live lease and exact Running row. A direct receipt needs that read
        // as well: a revocation can commit before the receipt reaches us.
        async {
            #[cfg(target_os = "linux")]
            let view = read_open::open(
                storage,
                &caller,
                "unbound",
                &mut read_open::Window::default(),
                &cancellation,
                None,
            )
            .await?
            .view;
            #[cfg(not(target_os = "linux"))]
            let view = storage.read(caller.clone()).await?;
            let lease = &prepared.lease;
            if view.caller() != &caller
                || !view
                    .read_lease(&lease.task)
                    .await?
                    .is_some_and(|current| same_lease(&current, lease))
                || view.get(EntityKind::Run, &lease.run).await?.as_ref() != Some(&expected)
            {
                return Err(StoreError::StaleEpoch);
            }
            Ok(())
        }
        .await
    } else {
        Ok(())
    };
    if let Err(error) = checked {
        return Err(abort_held(child, &claim, StartPhase::RunningConfirmed, error.into()).await);
    }
    // The writes settled and stand; only the release is refused. Settlement is
    // the failed start's, with the child still held here.
    #[cfg(target_os = "linux")]
    if accept_until.is_some_and(|until| tokio::time::Instant::now() >= until) {
        let late = StoreError::Backend(orch_core::Error::other(
            "running publication settled after its window",
        ));
        return Err(abort_held(child, &claim, StartPhase::RunningConfirmed, late.into()).await);
    }
    #[cfg(target_os = "linux")]
    let (supervision_grace, lease) =
        match (&prepared.restart, &restart, &prepared.supervision_clock) {
            (Some(authority), Some(binding), Some(clock)) => {
                #[cfg(test)]
                if let Some(control) = &prepared.control {
                    control.before_start_renewal().await;
                }
                match super::coordinator::SupervisionGrace::confirm_start(
                    authority,
                    &prepared.lease,
                    &binding.evidence,
                    clock,
                    &cancellation,
                    #[cfg(test)]
                    prepared.control.as_deref(),
                )
                .await
                {
                    Ok((grace, lease)) => (Some(grace), lease),
                    Err(cause) => {
                        return Err(
                            abort_held(child, &claim, StartPhase::RunningConfirmed, cause).await,
                        );
                    }
                }
            }
            _ => (None, prepared.lease),
        };
    #[cfg(not(target_os = "linux"))]
    let lease = prepared.lease;
    #[cfg(test)]
    if let Some(control) = &prepared.control {
        control.before_release().await;
    }
    // A gated start asks `go` as its last permission before the child starts.
    // Nothing from it to the release is awaited.
    let go = || prepared.gate.as_ref().is_none_or(|gate| gate.go());
    #[cfg(target_os = "linux")]
    let release = |child: HeldChild| match &prepared.control {
        Some(control) => control.release_when(child, supervision_grace.as_ref(), go),
        None if cancellation.is_cancelled() => Err((child, StartError::Cancelled)),
        None if !go() => Err((child, StartError::ReleaseRefused)),
        None => super::coordinator::SupervisionGrace::release(supervision_grace.as_ref(), child),
    };
    #[cfg(not(target_os = "linux"))]
    let release = |child: HeldChild| {
        if cancellation.is_cancelled() {
            Err((child, StartError::Cancelled))
        } else if !go() {
            Err((child, StartError::ReleaseRefused))
        } else {
            Ok(child.release())
        }
    };
    // Match the failed-start order: publication lock, then the cancel lock.
    // Neither guard stays held when the original child is aborted and reaped.
    #[cfg(target_os = "linux")]
    let released = match prepared.restart.as_deref() {
        Some(authority) => authority.ordered_with_stop(|latched| {
            if latched {
                Err((child, StartError::ReleaseRefused))
            } else {
                release(child)
            }
        }),
        None => release(child),
    };
    #[cfg(not(target_os = "linux"))]
    let released = release(child);
    let released = match released {
        Ok(result) => result,
        Err((child, cause)) => {
            #[cfg(test)]
            if let Some(control) = &prepared.control {
                let aborted = child.identity().clone();
                let failure = abort_held(child, &claim, StartPhase::RunningConfirmed, cause).await;
                if matches!(&failure, StartError::AfterClaim(witness) if witness.cleanup.is_none())
                {
                    control.record_b2_abort(aborted);
                }
                return Err(failure);
            }
            return Err(abort_held(child, &claim, StartPhase::RunningConfirmed, cause).await);
        }
    };
    let child = match released {
        Ok(child) => child,
        Err(error) => {
            // The adapter continuation already owns the original child.
            // Return the release failure so it can drive definitive cleanup.
            let (outcome, cleanup) = if prepared.delivery_owns_cleanup {
                (None, None)
            } else {
                const FAILED_RELEASE_GRACE: Duration = Duration::from_secs(3);
                match process
                    .stop_identified(&identity, FAILED_RELEASE_GRACE)
                    .await
                {
                    Ok(outcome) => (Some(CleanupOutcome::Identified(outcome)), None),
                    Err(error) => (None, Some(error)),
                }
            };
            return Err(StartError::Process(error).after_child_cleanup(
                &claim,
                StartPhase::RunningConfirmed,
                outcome,
                cleanup,
            ));
        }
    };
    Ok(ReleasedStart {
        #[cfg(target_os = "linux")]
        supervision_grace,
        restart,
        run: expected,
        lease,
        child,
    })
}

#[cfg(target_os = "linux")]
pub(super) struct PreparedAdapterLaunch {
    pub(super) prepared: PreparedStart,
    pub(super) launch: crate::container::held_launch::Prepared,
    pub(super) publication: HeldPublication,
}

#[cfg(target_os = "linux")]
pub(super) struct AdapterStart {
    pub(super) supervision_grace: Option<super::coordinator::SupervisionGrace>,
    pub(super) restart: Option<RestartStart>,
    pub(super) run: Record,
    pub(super) lease: Lease,
    pub(super) supervised: crate::container::held_launch::Supervised,
}

#[cfg(target_os = "linux")]
pub(super) enum AdapterLifecycleOutcome {
    NotStarted(PrepareOutcome),
    Released(Box<AdapterStart>),
}

#[cfg(target_os = "linux")]
/// Real adapter coordination for the inactive lifecycle. The caller retains
/// the ordinary supervisor through finish and completes R129 replay before
/// calling. Diagnostic consumption and both start transactions remain in the
/// existing start entry; no adapter may release independently of its receipt.
pub(super) async fn start_adapter_lifecycle<C, F, Fut>(
    context: StartContext<'_>,
    request: StartRequest,
    admission: Box<dyn SpawnReservation>,
    consume: C,
    prepare: F,
    process: Arc<dyn HeldProcessManager>,
) -> Result<AdapterLifecycleOutcome>
where
    C: FnMut(&mut dyn std::io::Read) -> orch_core::store::retries::stream::Result<()>
        + Send
        + 'static,
    F: FnOnce(PreparedStart) -> Fut,
    Fut: std::future::Future<Output = Result<PreparedAdapterLaunch>>,
{
    start_adapter_lifecycle_gated(context, request, admission, consume, prepare, process, None)
        .await
}

/// [`start_adapter_lifecycle`] under the start controls of `gate`.
pub(super) async fn start_adapter_lifecycle_gated<C, F, Fut>(
    context: StartContext<'_>,
    request: StartRequest,
    admission: Box<dyn SpawnReservation>,
    consume: C,
    prepare: F,
    process: Arc<dyn HeldProcessManager>,
    gate: Option<Arc<Gate>>,
) -> Result<AdapterLifecycleOutcome>
where
    C: FnMut(&mut dyn std::io::Read) -> orch_core::store::retries::stream::Result<()>
        + Send
        + 'static,
    F: FnOnce(PreparedStart) -> Fut,
    Fut: std::future::Future<Output = Result<PreparedAdapterLaunch>>,
{
    let caller = context.caller.clone();
    let mut continuation = None;
    let slot = &mut continuation;
    #[cfg(test)]
    let mut delivery_control = None;
    #[cfg(test)]
    let delivery_control_slot = &mut delivery_control;
    let result = start_lifecycle_gated(
        context,
        request,
        admission,
        consume,
        move |prepared| async move {
            let mut launch = prepare(prepared).await?;
            #[cfg(test)]
            {
                *delivery_control_slot = launch.prepared.control.clone();
            }
            let mut claim = launch.prepared.identity(caller);
            let (child, delivery) = launch.launch.into_parts()?;
            claim.process = Some(child.identity().clone());
            *slot = Some((delivery, claim));
            launch.prepared.delivery_owns_cleanup = true;
            Ok(PreparedLaunch {
                prepared: launch.prepared,
                child,
                publication: launch.publication,
            })
        },
        process,
        gate,
    )
    .await;
    match result {
        Err(mut error) => {
            if let Some((delivery, _)) = continuation {
                let cleanup = delivery.abort().await;
                // The start entry has already retained the original primary
                // and held-child cleanup. Keep delivery cleanup separately.
                if let StartError::AfterClaim(failure) = &mut error {
                    match cleanup {
                        Ok(()) => {
                            failure.cleanup_outcome = Some(CleanupOutcome::Reaped);
                            if failure.cleanup.as_ref().is_some_and(|error| {
                                crate::container::held_launch::ReapUnresolved::of(error).is_some()
                            }) {
                                // The continuation has now proved the original reap.
                                failure.cleanup = None;
                            }
                        }
                        Err(error) => failure.delivery_cleanup = Some(error),
                    }
                }
            }
            Err(error)
        }
        Ok(LifecycleOutcome::NotStarted(outcome)) => {
            Ok(AdapterLifecycleOutcome::NotStarted(outcome))
        }
        Ok(LifecycleOutcome::Released(started)) => {
            let (delivery, claim) = continuation.expect("prepared adapter owns continuation");
            #[cfg(test)]
            if let Some(control) = &delivery_control {
                control.before_delivery().await;
            }
            let delivered = delivery.deliver(started.child).await.map_err(|error| {
                let mut failure = StartError::Process(error.cause).after_claim(
                    &claim,
                    StartPhase::RunningConfirmed,
                    None,
                );
                if let StartError::AfterClaim(claim) = &mut failure {
                    match error.cleanup {
                        None => claim.cleanup_outcome = Some(CleanupOutcome::Reaped),
                        Some(error) => claim.delivery_cleanup = Some(error),
                    }
                }
                failure
            })?;
            #[cfg(test)]
            if let Some(control) = &delivery_control {
                control.after_delivery().await;
            }
            Ok(AdapterLifecycleOutcome::Released(Box::new(AdapterStart {
                supervision_grace: started.supervision_grace,
                restart: started.restart,
                run: started.run,
                lease: started.lease,
                supervised: delivered.supervise(),
            })))
        }
    }
}

#[cfg(test)]
mod tests;

/// Final admission of a start over the in-memory store. No dispatch.
#[cfg(test)]
mod final_admission_tests {
    use super::*;
    use crate::container::diagnostic_fixture::Fixture;

    /// The reservation of a sealed runtime.
    struct Refused;

    impl SpawnReservation for Refused {
        fn try_admit(&mut self) -> bool {
            false
        }

        fn enter(self: Box<Self>) -> Box<dyn orch_core::process::SpawnScope> {
            unreachable!("a refused reservation is never entered")
        }
    }

    #[tokio::test]
    async fn a_refused_reservation_is_not_started_and_never_reaches_the_claim_writer() {
        let f = Fixture::new("memory").await;
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        };
        // No task and no agent is stored, so the claim writer could only fail.
        let request = StartRequest {
            selection: ClaimRequest {
                task_id: "task".into(),
                task_revision: orch_core::store::Revision::ONE,
                agent_id: "agent".into(),
                agent_revision: orch_core::store::Revision::ONE,
                run_id: "run".into(),
                now_ms: 1000,
            },
            explicit: false,
            key: "synthetic-start-1".into(),
            request_sha256: "a".repeat(64),
        };
        let outcome = prepare_start(
            f.storage.as_ref(),
            caller,
            request,
            Box::new(Refused),
            CancellationToken::new(),
        )
        .await;
        assert!(matches!(
            outcome,
            Ok(PrepareOutcome::Controlled(
                joined_controls::Refusal::ShuttingDown
            ))
        ));
    }
}

/// Stored receipts past the writer's drain cutoff (R139), on a database of the
/// test's own. No runtime is built and nothing is dispatched.
#[cfg(test)]
mod retrieval_tests {
    use super::*;
    use crate::container::assembly::test_storage::{
        DataDir, Holder, LockKind, SqliteStorage, StorageOptions,
    };
    use orch_core::store::request_keys::KEY_TTL_MS;
    use orch_core::test_support::assert_hermetic;
    use std::sync::Arc;

    const KEY: &str = "synthetic-retrieve-0001";
    const RUN: &str = "run_stored";
    const NOW: i64 = 10_000;

    fn hash() -> String {
        "a".repeat(64)
    }

    fn other_hash() -> String {
        "b".repeat(64)
    }

    fn owner(project: &str, identity: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: identity.into(),
            },
        }
    }

    fn daemon() -> Caller {
        owner("synthetic", "daemon")
    }

    struct Fixture {
        storage: SqliteStorage,
        _temp: tempfile::TempDir,
    }

    impl Fixture {
        /// A new database holding one receipt of `caller` under [`KEY`].
        async fn holding(caller: Caller) -> Self {
            let temp = tempfile::tempdir().expect("an invented folder");
            assert_hermetic(temp.path());
            let data = DataDir::acquire(
                &temp.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("the invented data directory");
            let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
                .expect("a new database");
            let scope = RequestScope::of(&caller, KEY).expect("a well-formed key");
            storage
                .transaction(caller, Lane::Entities, move |unit| {
                    unit.store_request_key(&scope, "run.start", &hash(), RUN, NOW)
                })
                .await
                .expect("the receipt is stored");
            Self {
                storage,
                _temp: temp,
            }
        }

        async fn retrieve(
            &self,
            caller: Caller,
            key: &str,
            hash: String,
            now: i64,
        ) -> Result<Option<Option<String>>> {
            retrieve_start(
                &self.storage,
                Some(&self.storage),
                caller,
                key.into(),
                hash,
                now,
            )
            .await
        }

        /// The writer's drain deadline has passed: it takes nothing more.
        fn cut_off(&self) {
            self.storage
                .set_write_drain_deadline(std::time::Instant::now());
        }

        /// A write of any kind is still refused.
        async fn assert_writes_stay_closed(&self) {
            let written = self
                .storage
                .transaction(daemon(), Lane::Entities, |_| Ok(()))
                .await;
            assert!(writer_closed(&written), "{written:?}");
        }
    }

    fn writer_closed<T>(answer: &orch_core::store::Result<T>) -> bool {
        matches!(answer, Err(error) if error.to_string().contains("SQLite writer is closed"))
    }

    /// The writer's own refusal, passed on: nothing is inferred about the key.
    fn uncertain(answer: &Result<Option<Option<String>>>) -> bool {
        matches!(answer, Err(StartError::Store(error))
            if error.to_string().contains("SQLite writer is closed"))
    }

    #[tokio::test]
    async fn a_stored_receipt_and_a_changed_body_answer_past_the_writer_cutoff() {
        let f = Fixture::holding(daemon()).await;
        let replayed = Some(Some(RUN.to_owned()));
        let before = f.retrieve(daemon(), KEY, hash(), NOW).await;
        assert_eq!(before.expect("the writer answers"), replayed);

        f.cut_off();

        // The writer is entered and refuses: the lookup alone cannot answer.
        let written = replay_start(&f.storage, daemon(), KEY.into(), hash(), NOW).await;
        assert!(uncertain(&written), "{written:?}");

        let after = f.retrieve(daemon(), KEY, hash(), NOW).await;
        assert_eq!(after.expect("the stored receipt"), replayed);
        let changed = f.retrieve(daemon(), KEY, other_hash(), NOW).await;
        assert!(
            matches!(changed, Err(StartError::RequestKeyConflict)),
            "{changed:?}"
        );
        // Without the read-only retrieval the refusal is all there is.
        let without = retrieve_start(&f.storage, None, daemon(), KEY.into(), hash(), NOW).await;
        assert!(uncertain(&without), "{without:?}");
        f.assert_writes_stay_closed().await;
    }

    #[tokio::test]
    async fn an_absent_expired_or_foreign_key_stays_uncertain_past_the_cutoff() {
        let f = Fixture::holding(daemon()).await;
        f.cut_off();

        for (case, caller, key, now) in [
            ("absent", daemon(), "synthetic-retrieve-0002", NOW),
            ("expired", daemon(), KEY, NOW + KEY_TTL_MS),
            ("identity", owner("synthetic", "other"), KEY, NOW),
            ("project", owner("elsewhere", "daemon"), KEY, NOW),
        ] {
            // Either body: a receipt that is not there conflicts with nothing.
            for body in [hash(), other_hash()] {
                let answer = f.retrieve(caller.clone(), key, body, now).await;
                assert!(uncertain(&answer), "{case}: {answer:?}");
            }
        }
        // The last live millisecond still replays.
        let live = f
            .retrieve(daemon(), KEY, hash(), NOW + KEY_TTL_MS - 1)
            .await;
        assert_eq!(live.expect("a live key"), Some(Some(RUN.to_owned())));
    }

    #[tokio::test]
    async fn only_a_dispatcher_retrieves_a_receipt() {
        let task = Caller {
            project: "synthetic".into(),
            principal: Principal::Task {
                identity: "agent".into(),
                task: "task".into(),
                run: "run_holder".into(),
                lineage: "synthetic-lineage".into(),
                epoch: 1,
            },
        };
        // The task principal's own scope holds a receipt, and it still gets none.
        let f = Fixture::holding(task.clone()).await;
        for _ in 0..2 {
            let answer = f.retrieve(task.clone(), KEY, hash(), NOW).await;
            assert!(
                matches!(answer, Err(StartError::Store(StoreError::StaleEpoch))),
                "{answer:?}"
            );
            f.cut_off();
        }
    }

    #[tokio::test]
    async fn a_lookup_queued_before_the_cutoff_answers_after_the_writer_refuses_it() {
        let f = Fixture::holding(daemon()).await;
        let (entered, holding) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let storage = f.storage.clone();
        let blocker = tokio::spawn(async move {
            storage
                .transaction(daemon(), Lane::Claims, move |_| {
                    let _ = entered.send(());
                    let _ = held.recv_timeout(Duration::from_secs(30));
                    Ok(())
                })
                .await
        });
        holding.await.expect("the writer is busy");

        // One poll each hands the lookup to the busy writer's queue.
        let mut plain = std::pin::pin!(replay_start(&f.storage, daemon(), KEY.into(), hash(), NOW));
        assert!(futures::poll!(plain.as_mut()).is_pending());
        let mut retrieved = std::pin::pin!(f.retrieve(daemon(), KEY, hash(), NOW));
        assert!(futures::poll!(retrieved.as_mut()).is_pending());
        f.cut_off();
        release.send(()).expect("the writer still waits");

        let plain = plain.await;
        assert!(uncertain(&plain), "{plain:?}");
        assert_eq!(
            retrieved.await.expect("the stored receipt"),
            Some(Some(RUN.to_owned()))
        );
        blocker
            .await
            .expect("joined")
            .expect("an entered transaction finishes");
    }
}

fn reserve_start(
    unit: &mut dyn UnitOfWork,
    mut request: StartRequest,
    runtime_policy: bool,
    gate: Option<&Gate>,
) -> orch_core::store::Result<Reserved> {
    let scope = RequestScope::of(unit.caller(), &request.key)?;
    let planned = gate.and_then(|gate| gate.plan.as_ref().map(|plan| (gate, plan)));
    let now = planned.map_or(request.selection.now_ms, |(gate, _)| gate.clock.now_ms());
    request.selection.now_ms = now;
    let check = unit.check_request_key(&scope, "run.start", &request.request_sha256, now)?;
    match check {
        KeyCheck::Replay(result) => return Ok(Reserved::Replay(Some(result))),
        KeyCheck::ReplayWithoutResult => return Ok(Reserved::Replay(None)),
        // A well-formed key reused with another body is a conflict,
        // distinct from the port's malformed-key refusals (R46).
        KeyCheck::Mismatch => return Ok(Reserved::KeyConflict),
        KeyCheck::New => {}
    }
    let selected = &request.selection;
    let row = if let Some((gate, plan)) = planned {
        let Some(row) = planned_task(unit, &request, gate, plan)? else {
            return Ok(Reserved::Refused(Refusal::TaskUnavailable));
        };
        row
    } else {
        claim_v2::selected(
            unit,
            EntityKind::Task,
            &selected.task_id,
            selected.task_revision,
        )?
    };
    let Entity::Task(task) = &row.entity else {
        return Ok(Reserved::Refused(Refusal::TaskUnavailable));
    };
    let mode = if request.explicit {
        Mode::Explicit
    } else {
        Mode::Automatic
    };
    if !mode.accepts(task.status) || task.awaits_approval() {
        return Ok(Reserved::Refused(Refusal::TaskUnavailable));
    }
    if runtime_policy && !dispatch_policy(unit, task)? {
        return Ok(Reserved::Refused(Refusal::TaskUnavailable));
    }
    // Preserve 1.0: only a retrying task exhausts its retry budget.
    // Todo retains its attempt count; explicit terminal reruns reset it.
    if task.status == TaskStatus::Retrying && task.attempts >= task.max_attempts {
        if planned.is_some() {
            let (stage, events) = super::permanent_failure::record_exhaustion(
                unit,
                &row,
                "retry budget exhausted",
                now,
            )?;
            return Ok(Reserved::ExhaustionCommitted { stage, events });
        }
        return Ok(Reserved::Exhausted(row));
    }
    // The project's one limit on local runs (T21-O1), read on this claim's
    // writer. No caller supplies, raises or lowers it.
    if run_cap::full_on_writer(unit)? {
        return Ok(Reserved::AtCapacity);
    }
    let (task, run, lease) = match claim_v2::reserve(unit, request.selection, mode)? {
        ClaimResult::Reserved { task, run, lease } => (task, run, lease),
        ClaimResult::Refused(reason) => return Ok(Reserved::Refused(reason)),
    };
    // Finish's supervisor authority includes this assignment. Keep it
    // atomic with the claim so neither a crash nor another dispatcher
    // can observe a running reservation with an idle, unbound agent.
    let agent = unit
        .get(EntityKind::Agent, &lease.agent)?
        .ok_or(StoreError::Unrepresentable)?;
    let Entity::Agent(mut next) = agent.entity else {
        return Err(StoreError::Unrepresentable);
    };
    next.status = orch_domain::AgentStatus::Running;
    next.current_task = Some(lease.task.clone());
    let agent = unit.update(Entity::Agent(next), agent.revision)?;
    let intent = unit.add_intent(
        &IntentPayload::ProcessStart {
            run: lease.run.clone(),
        },
        now,
    )?;
    unit.store_request_key(
        &scope,
        "run.start",
        &request.request_sha256,
        &lease.run,
        now,
    )?;
    Ok(Reserved::Prepared(Box::new((
        *task, *run, lease, intent, agent,
    ))))
}

/// Check the original proposal inside the same unit that may change its rows.
fn planned_task(
    unit: &dyn UnitOfWork,
    request: &StartRequest,
    gate: &Gate,
    plan: &PlanFence,
) -> orch_core::store::Result<Option<Record>> {
    use orch_core::scheduler::Request;

    let evidence = &plan.evidence;
    let selected = &request.selection;
    let origin = gate.origin;
    let same_request = match (&evidence.request, origin) {
        (Request::Tick, Origin::Automatic | Origin::Owner | Origin::Batch(_)) => !request.explicit,
        (
            Request::Launch {
                task_id,
                override_retry_wait,
            },
            Origin::Owner | Origin::Batch(_),
        ) => *task_id == selected.task_id && *override_retry_wait == request.explicit,
        _ => false,
    };
    if !same_request
        || origin != evidence.origin
        || unit.caller() != &evidence.admitted.caller
        || !(plan.current)(evidence)
        || evidence.pair.task_id != selected.task_id
        || evidence.pair.agent_id != selected.agent_id
        || evidence.task.0 != selected.task_revision
        || evidence.agent.0 != selected.agent_revision
    {
        return Ok(None);
    }
    let Some(row) = unit.get(EntityKind::Task, &selected.task_id)? else {
        return Ok(None);
    };
    let Some(agent_row) = unit.get(EntityKind::Agent, &selected.agent_id)? else {
        return Ok(None);
    };
    let (Entity::Task(task), Entity::Agent(agent)) = (&row.entity, &agent_row.entity) else {
        return Ok(None);
    };
    if evidence.task != (row.revision, row.position)
        || evidence.agent != (agent_row.revision, agent_row.position)
        || agent.status != orch_domain::AgentStatus::Idle
        || agent.current_task.is_some()
        || agent.remote.is_some()
        || task.assignee.as_ref().is_some_and(|id| id != &agent.id)
        || evidence.exhausted
            != (task.status == TaskStatus::Retrying && task.attempts >= task.max_attempts)
    {
        return Ok(None);
    }
    let controller = crate::peer_facade::inbound::controller_of(task);
    if controller != evidence.controller.as_deref()
        || controller.is_some_and(|controller| {
            !gate
                .inbound
                .as_ref()
                .and_then(std::sync::Weak::upgrade)
                .is_some_and(|inbound| inbound.dispatchable(controller))
        })
    {
        return Ok(None);
    }
    if evidence.goal_seen
        && let Some(goal) = &task.goal_id
        && !matches!(
            unit.get(EntityKind::Goal, goal)?,
            Some(Record {
                entity: Entity::Goal(_),
                ..
            })
        )
    {
        return Ok(None);
    }
    if gate.preapproval.get().copied()
        != Some(preapproval(unit.get(EntityKind::Config, "preapproval")?)?)
    {
        return Ok(None);
    }
    // A lease keeps its seats and scopes until its own settlement, whatever
    // the current Task status or clock says.
    let scoped = task.scope.as_ref().is_some_and(|scope| !scope.is_empty());
    for lease in unit.list_leases()? {
        if lease.task == task.id || lease.agent == agent.id {
            return Ok(None);
        }
        if scoped {
            let Some(Record {
                entity: Entity::Task(other),
                ..
            }) = unit.get(EntityKind::Task, &lease.task)?
            else {
                return Ok(None);
            };
            if orch_domain::scopes_overlap(task.scope.as_deref(), other.scope.as_deref()) {
                return Ok(None);
            }
        }
    }
    Ok(Some(row))
}

pub(super) fn preapproval(row: Option<Record>) -> orch_core::store::Result<bool> {
    match row {
        Some(Record {
            entity: Entity::Config(entry),
            ..
        }) => serde_json::from_str(&entry.value).map_err(|_| StoreError::Unrepresentable),
        _ => Ok(false),
    }
}

// Selection is advisory; dependency, goal and competing scope can change
// without changing the selected Task or Agent revision.
pub(super) fn dispatch_policy(
    unit: &dyn UnitOfWork,
    task: &orch_domain::Task,
) -> orch_core::store::Result<bool> {
    if let Some(goal) = &task.goal_id
        && let Some(row) = unit.get(EntityKind::Goal, goal)?
        && matches!(row.entity,Entity::Goal(g) if g.status==orch_domain::GoalStatus::Paused)
    {
        return Ok(false);
    }
    if task.depends_on.is_empty() && task.scope.as_ref().is_none_or(Vec::is_empty) {
        return Ok(true);
    }
    let mut page = orch_core::store::PageRequest::default();
    let mut tasks = Vec::new();
    loop {
        let next = unit.list(
            &orch_core::store::Filter::Tasks {
                status: None,
                goal: None,
            },
            &page,
        )?;
        tasks.extend(next.items.into_iter().filter_map(|row| match row.entity {
            Entity::Task(t) => Some(*t),
            _ => None,
        }));
        let Some(cursor) = next.next_cursor else {
            break;
        };
        page.cursor = Some(cursor);
    }
    Ok(!orch_domain::is_blocked(task, tasks.as_slice())
        && !tasks.iter().any(|other| {
            other.id != task.id
                && other.status == TaskStatus::InProgress
                && orch_domain::scopes_overlap(task.scope.as_deref(), other.scope.as_deref())
        }))
}

#[cfg(test)]
tokio::task_local! {
    /// A shorter publication window, for a test that settles one late.
    pub(super) static PUBLICATION_WINDOW: Duration;
}
#[cfg(target_os = "linux")]
fn publication_window() -> Duration {
    #[cfg(test)]
    if let Ok(window) = PUBLICATION_WINDOW.try_with(|window| *window) {
        return window;
    }
    read_open::WINDOW
}

/// The rows one Running publication leaves behind. Its commit evidence and its
/// reconciliation both ask a fresh view for exactly these.
struct Publication {
    caller: Caller,
    preparing: Record,
    running: Record,
    task: Record,
    agent: Record,
    lease: Lease,
    /// As staged: not yet done.
    intent: Intent,
    /// The completion time the write gave the intent; unset if it never ran.
    completed: OnceLock<i64>,
}
impl Publication {
    async fn stored(
        &self,
        view: &dyn orch_core::store::ReadSnapshot,
    ) -> orch_core::store::Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let run = view.get(EntityKind::Run, &self.lease.run).await?;
        let leases = view.read_leases().await?;
        let done = view.read_intent(self.intent.id).await?;
        let task = view.get(EntityKind::Task, &self.lease.task).await?;
        let agent = view.get(EntityKind::Agent, &self.lease.agent).await?;
        let Some(&completed) = self.completed.get() else {
            return Ok(false);
        };
        Ok(run.as_ref() == Some(&self.running)
            && unique_run_lease(&leases, &self.lease)
            && done.is_some_and(|done| {
                done.id == self.intent.id
                    && done.payload == self.intent.payload
                    && done.created_at == self.intent.created_at
                    && done.done_at == Some(completed)
            })
            && task.as_ref() == Some(&self.task)
            && agent.as_ref() == Some(&self.agent))
    }
}
#[async_trait::async_trait]
impl orch_core::store::CommitEvidence for Publication {
    async fn committed(
        &self,
        view: &dyn orch_core::store::ReadSnapshot,
    ) -> orch_core::store::Result<bool> {
        if self.stored(view).await? {
            return Ok(true);
        }
        // One unit: with its Run untouched, none of it was written.
        match view.get(EntityKind::Run, &self.lease.run).await? {
            Some(run) if run == self.preparing => Ok(false),
            _ => Err(StoreError::StaleEpoch),
        }
    }
}

// A no-effect writer boundary orders a fresh read after a previously admitted
// claim has settled. It does not change Claims admission or its deadline.
struct PreparingBoundary {
    caller: Caller,
    entered: Arc<std::sync::atomic::AtomicBool>,
}
#[async_trait::async_trait]
impl orch_core::store::CommitEvidence for PreparingBoundary {
    async fn committed(
        &self,
        view: &dyn orch_core::store::ReadSnapshot,
    ) -> orch_core::store::Result<bool> {
        if view.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        Ok(self.entered.load(std::sync::atomic::Ordering::Acquire))
    }
}
/// The ordered writer owns this attempt even when the round drops its reply.
/// On an unproved result it stays with the worker's retained error.
pub(super) struct PreparingAttempt {
    caller: Caller,
    key: String,
    body: String,
    _selection: ClaimRequest,
    gate: Option<Arc<Gate>>,
    staged: std::sync::Mutex<Option<Reserved>>,
}

impl PreparingAttempt {
    fn verify_key(&self, unit: &dyn UnitOfWork) -> orch_core::store::Result<()> {
        let Some(gate) = self.gate.as_ref().filter(|gate| gate.plan.is_some()) else {
            return Ok(());
        };
        if unit.caller() != &self.caller {
            return Err(StoreError::StaleEpoch);
        }
        let staged = self.staged.lock().unwrap_or_else(|e| e.into_inner());
        let Some(Reserved::Prepared(value)) = staged.as_ref() else {
            return Ok(());
        };
        let scope = RequestScope::of(&self.caller, &self.key)?;
        match unit.check_request_key(&scope, "run.start", &self.body, gate.clock.now_ms())? {
            KeyCheck::Replay(run) if run == value.2.run => Ok(()),
            _ => Err(StoreError::StaleEpoch),
        }
    }
}

impl std::fmt::Debug for PreparingAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparingAttempt").finish_non_exhaustive()
    }
}

async fn settled_prepare(
    storage: &dyn Storage,
    caller: Caller,
    request: StartRequest,
    gate: Option<Arc<Gate>>,
) -> Result<Reserved> {
    let attempt = Arc::new(PreparingAttempt {
        caller: caller.clone(),
        key: request.key.clone(),
        body: request.request_sha256.clone(),
        _selection: request.selection.clone(),
        gate,
        staged: std::sync::Mutex::new(None),
    });
    let stage = attempt.clone();
    let receipt = storage
        .write(
            caller.clone(),
            Lane::Claims,
            Box::new(move |unit| {
                let outcome = reserve_start(unit, request, true, stage.gate.as_deref())?;
                *stage.staged.lock().unwrap_or_else(|e| e.into_inner()) = Some(outcome);
                Ok(())
            }),
        )
        .await;
    match receipt {
        Ok(()) => {
            let outcome = attempt
                .staged
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            let missing = || {
                StoreError::Backend(orch_core::Error::other(
                    "preparing writer returned no result",
                ))
            };
            match outcome {
                Some(outcome) => Ok(outcome),
                None if attempt
                    .gate
                    .as_ref()
                    .is_some_and(|gate| gate.plan.is_some()) =>
                {
                    Err(StartError::PrepareUnknown {
                        primary: Box::new(missing()),
                        settlement: None,
                        attempt,
                    })
                }
                None => Err(StartError::Store(missing())),
            }
        }
        Err(primary @ StoreError::Backend(_)) => {
            let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let callback = entered.clone();
            let proof = attempt.clone();
            let barrier = storage
                .write_daemon_owned(
                    caller.clone(),
                    Lane::Entities,
                    Box::new(move |unit| {
                        proof.verify_key(unit)?;
                        callback.store(true, std::sync::atomic::Ordering::Release);
                        Ok(())
                    }),
                    Arc::new(PreparingBoundary {
                        caller: caller.clone(),
                        entered,
                    }),
                )
                .await;
            if let Err(settlement) = barrier {
                return Err(StartError::PrepareUnknown {
                    primary: Box::new(primary),
                    settlement: Some(Box::new(settlement)),
                    attempt,
                });
            }
            let reserved = attempt
                .staged
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            let matched = match &reserved {
                Some(Reserved::Prepared(value)) => {
                    preparing_matches(storage, caller.clone(), value).await
                }
                Some(Reserved::ExhaustionCommitted { stage, .. }) => {
                    match storage.read(caller.clone()).await {
                        Ok(view) if view.caller() == &caller => {
                            stage.committed(view.as_ref()).await
                        }
                        Ok(_) => Err(StoreError::StaleEpoch),
                        Err(error) => Err(error),
                    }
                }
                _ => Ok(false),
            };
            match matched {
                Ok(true) => Ok(reserved.expect("matched preparing record")),
                other => {
                    *attempt.staged.lock().unwrap_or_else(|e| e.into_inner()) = reserved;
                    Err(StartError::PrepareUnknown {
                        primary: Box::new(primary),
                        settlement: other.err().map(Box::new),
                        attempt,
                    })
                }
            }
        }
        Err(error) => Err(error.into()),
    }
}
async fn preparing_matches(
    storage: &dyn Storage,
    caller: Caller,
    expected: &(Record, Record, Lease, Intent, Record),
) -> orch_core::store::Result<bool> {
    let (task, run, lease, intent, agent) = expected;
    let view = storage.read(caller.clone()).await?;
    Ok(view.caller() == &caller
        && view.get(EntityKind::Task, &lease.task).await?.as_ref() == Some(task)
        && view.get(EntityKind::Run, &lease.run).await?.as_ref() == Some(run)
        && view.get(EntityKind::Agent, &lease.agent).await?.as_ref() == Some(agent)
        && unique_run_lease(&view.read_leases().await?, lease)
        && view.read_intent(intent.id).await?.as_ref() == Some(intent))
}
