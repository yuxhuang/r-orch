//! Inactive daemon-owned lifecycle. A request owns only its response receiver;
//! the daemon owns admission, native supervision and finish through shutdown.
#![allow(dead_code, reason = "T12 acceptance and T24 activation remain held")]
use super::{
    finish::{
        collector::Collector,
        owner::{Disposition, Failure as FinishFailure, Owner, Report as FinishReport},
    },
    start::{
        self, AdapterLifecycleOutcome, PrepareOutcome, PreparedAdapterLaunch, StartError,
        StartPhase,
    },
};
use crate::container::{
    RetryDiagnosticScratch,
    finish_spool::port::{FinishPolicy, FinishRecord, FinishSpool, RetryObservation},
    held_launch::Factory,
    restart_authority::RenewError,
};
use futures::StreamExt;
use orch_core::{
    adapter::{AgentEventKind, ExecuteParams},
    clock::Clock,
    ids::IdGenerator,
    process::{EnvInheritance, HeldEntry, HeldProcessManager, SpawnAdmission},
    skills::SkillLoader,
    store::{
        Caller, Entity, EntityKind, Filter, PageRequest, Principal, Record, Storage, StoreError,
        leases::{Lease, restart::ExecutionIdentity},
    },
    template::TemplateEngine,
};
use orch_domain::{Agent, ApprovalPolicy, OrchestratorConfig, RunStatus, Task, TaskStatus};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::{
    sync::{Mutex, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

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
impl Dependencies {
    /// The same dependencies over another storage: the one an operation that
    /// must not settle after a stop writes through.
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
    #[error("lifecycle worker lost")]
    WorkerLost,
    #[error("process or workspace failure: {0}")]
    Process(#[from] orch_core::Error),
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
    pub blocked: usize,
    pub active: usize,
    pub stopping: bool,
    pub restart_remaining: usize,
    pub finish: FinishReport,
}
type Completion = Arc<Result<Outcome>>;
struct Workers {
    tasks: JoinSet<(String, Completion)>,
    retained: Vec<Completion>,
    report: Report,
}
pub(super) struct Job {
    response: oneshot::Receiver<Completion>,
}
impl Job {
    pub(super) async fn wait(self) -> Result<Completion> {
        self.response.await.map_err(|_| Error::WorkerLost)
    }
}
#[derive(Clone, Copy)]
enum ControlPhase {
    Open,
    Cancelled,
    Completing,
}
pub(super) struct Control {
    token: CancellationToken,
    phase: std::sync::Mutex<ControlPhase>,
    /// The original child while this lifecycle holds it: set when the child is
    /// released, cleared as soon as it is reaped. It is in memory only, so a
    /// lifecycle that did not launch the child never has it, and no stored
    /// lease or label can stand in for it.
    supervision: std::sync::Mutex<Option<super::assembly::Supervision>>,
    live: std::sync::Mutex<LiveEvents>,
    #[cfg(test)]
    seams: Seams,
}

/// Test pins inside the settlement of a failed start. Each runs once, holding
/// no lock of its own: `classified` after the start is classified and before
/// its terminal is chosen, `ordered` once the completion is admitted and before
/// the choice returns, which holds the latch lock when the start is bound.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Seams {
    pub(super) classified: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(super) ordered: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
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
    fn new() -> Self {
        Self {
            token: CancellationToken::new(),
            phase: std::sync::Mutex::new(ControlPhase::Open),
            supervision: std::sync::Mutex::new(None),
            live: std::sync::Mutex::new(LiveEvents::default()),
            #[cfg(test)]
            seams: Seams::default(),
        }
    }
    #[cfg(test)]
    fn seam(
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
            ControlPhase::Open | ControlPhase::Cancelled => {
                *phase = ControlPhase::Cancelled;
                self.token.cancel();
                true
            }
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
    /// Publish the live original child of this dispatch, and withdraw it again
    /// when the guard is dropped. The guard must be dropped as soon as the
    /// child is reaped, on every path.
    fn supervise(self: &Arc<Self>, supervision: super::assembly::Supervision) -> Supervising {
        *self.supervision.lock().unwrap_or_else(|e| e.into_inner()) = Some(supervision);
        Supervising(self.clone())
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

/// Withdraws a dispatch's published supervision when dropped.
struct Supervising(Arc<Control>);

impl Drop for Supervising {
    fn drop(&mut self) {
        *self.0.supervision.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}
pub(super) struct Runtime {
    deps: Arc<Dependencies>,
    finish: Arc<Owner>,
    serial: Arc<Mutex<()>>,
    failed: Arc<AtomicBool>,
    closed: AtomicBool,
    cancels: std::sync::Mutex<BTreeMap<String, Arc<Control>>>,
    workers: Mutex<Workers>,
    authority: Option<Arc<crate::container::restart_authority::Authority>>,
    restart_remaining: Arc<std::sync::atomic::AtomicUsize>,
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
    fn assemble(deps: Dependencies, spool: Arc<dyn FinishSpool>, lineage: String) -> Result<Self> {
        if !matches!(deps.caller.principal, Principal::Owner { .. })
            || deps.config.scheduling.max_concurrent_agents == 0
        {
            return Err(Error::Stopped);
        }
        let finish = Owner::new_runtime(deps.storage.clone(), spool, deps.caller.clone(), lineage);
        Ok(Self {
            authority: None,
            restart_remaining: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            deps: Arc::new(deps),
            finish,
            serial: Arc::new(Mutex::new(())),
            failed: Arc::new(AtomicBool::new(false)),
            closed: AtomicBool::new(false),
            cancels: std::sync::Mutex::new(BTreeMap::new()),
            workers: Mutex::new(Workers {
                tasks: JoinSet::new(),
                retained: Vec::new(),
                report: Report::default(),
            }),
        })
    }
    /// Startup is inactive: no caller is connected to file-daemon dispatch.
    /// The concrete authority owns the exact storage and committed incarnation.
    pub(super) async fn new_bound(
        mut deps: Dependencies,
        spool: Arc<dyn FinishSpool>,
        authority: Arc<crate::container::restart_authority::Authority>,
    ) -> Result<Self> {
        deps.storage = authority.storage(&deps.caller)?;
        let mut runtime = Self::assemble(deps, spool, authority.session.lineage.clone())?;
        runtime.authority = Some(authority);
        runtime.recover_startup().await?;
        Ok(runtime)
    }
    /// Replaying a finish is not process reattachment. Report every remaining
    /// prior lease and refuse new admission until its actual recovery settles.
    pub(super) async fn recover_startup(&self) -> Result<Report> {
        let _gate = self.serial.lock().await;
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
        let finish = replay(&self.finish).await?;
        let view = self.deps.storage.read(self.deps.caller.clone()).await?;
        let remaining = view.read_leases().await?.len();
        self.restart_remaining.store(remaining, Ordering::Release);
        Ok(Report {
            restart_remaining: remaining,
            finish,
            ..Report::default()
        })
    }
    pub(super) async fn dispatch(&self, request: Dispatch) -> Result<Job> {
        if let Some(receipt) = start::replay_start(
            self.deps.storage.as_ref(),
            self.deps.caller.clone(),
            request.key.clone(),
            request_hash(&request)?,
            self.deps.clock.now_ms(),
        )
        .await
        .map_err(|error| Error::Start(Box::new(error)))?
        {
            let (send, response) = oneshot::channel();
            let _ = send.send(Arc::new(Ok(Outcome::Replay(receipt))));
            return Ok(Job { response });
        }

        let mut workers = self.workers.try_lock().map_err(|_| Error::Stopped)?;
        while let Some(result) = workers.tasks.try_join_next() {
            self.joined(&mut workers, result);
        }
        let mut cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
        if self.closed.load(Ordering::Acquire)
            || workers.report.failed > 0
            || self.failed.load(Ordering::Acquire)
            || cancels.contains_key(&request.task)
            || workers.tasks.len() >= self.deps.config.scheduling.max_concurrent_agents
        {
            return Err(Error::Stopped);
        }
        let control = Arc::new(Control::new());
        cancels.insert(request.task.clone(), control.clone());
        let deps = self.deps.clone();
        let finish = self.finish.clone();
        let serial = self.serial.clone();
        let failed = self.failed.clone();
        let authority = self.authority.clone();
        let remaining = self.restart_remaining.clone();
        let (send, response) = oneshot::channel();
        workers.tasks.spawn(async move {
            let id = request.task.clone();
            let result =
                execute(deps, finish, serial, request, control, authority, remaining).await;
            let ok = result.is_ok();
            if !ok {
                failed.store(true, Ordering::Release);
            }
            let result = Arc::new(result);
            let _ = send.send(result.clone());
            (id, result)
        });
        Ok(Job { response })
    }
    fn joined(
        &self,
        workers: &mut Workers,
        result: std::result::Result<(String, Completion), tokio::task::JoinError>,
    ) {
        match result {
            Ok((task, result)) => {
                self.cancels
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&task);
                match result.as_ref() {
                    Ok(Outcome::Blocked(_)) => workers.report.blocked += 1,
                    Ok(_) => workers.report.completed += 1,
                    Err(_) => workers.report.failed += 1,
                }
                // Preserve typed primary and secondary errors even when the
                // response receiver disappeared. The owner drains this inventory.
                if result.is_err() {
                    workers.retained.push(result);
                }
            }
            Err(_) => {
                workers.report.failed += 1;
                self.failed.store(true, Ordering::Release);
            }
        }
    }
    /// Admission for a claim that launches no local child: the same serial
    /// gate, restart-recovery and finish-replay refusals as a local dispatch.
    /// The caller holds the guard through its claim transaction.
    pub(super) async fn admit_claim(
        &self,
    ) -> Result<std::result::Result<tokio::sync::OwnedMutexGuard<()>, Blocked>> {
        if self.closed.load(Ordering::Acquire) || self.failed.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        let gate = self.serial.clone().lock_owned().await;
        if self.restart_remaining.load(Ordering::Acquire) != 0 {
            return Ok(Err(Blocked::Recovery));
        }
        if let Some(authority) = &self.authority {
            // The admission sample is the typed stop (E148), not StaleEpoch.
            sampled(authority)?;
        }
        if !replay(&self.finish).await?.claims_allowed() {
            return Ok(Err(Blocked::Recovery));
        }
        Ok(Ok(gate))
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
    pub(super) async fn drain(&self) -> Report {
        let mut workers = self.workers.lock().await;
        while let Some(result) = workers.tasks.join_next().await {
            self.joined(&mut workers, result);
        }
        workers.report.restart_remaining = self.restart_remaining.load(Ordering::Acquire);
        workers.report.finish = self.finish.report().await;
        workers.report.clone()
    }
    pub(super) async fn take_results(&self) -> Vec<Completion> {
        let mut workers = self.workers.lock().await;
        std::mem::take(&mut workers.retained)
    }
    pub(super) async fn shutdown(&self) -> Report {
        self.closed.store(true, Ordering::Release);
        {
            let cancels = self.cancels.lock().unwrap_or_else(|e| e.into_inner());
            for token in cancels.values() {
                token.cancel();
            }
        }
        let mut report = self.drain().await;
        report.stopping = true;
        match self.finish.shutdown().await {
            Ok(finish) => report.finish = finish,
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
    if let Some(controller) = crate::peer_facade::inbound::controller_of(t)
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
    let preapproval = match view.get(EntityKind::Config, "preapproval").await? {
        Some(Record {
            entity: Entity::Config(entry),
            ..
        }) => {
            serde_json::from_str::<bool>(&entry.value).map_err(|_| StoreError::Unrepresentable)?
        }
        _ => false,
    };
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
async fn replay(finish: &Arc<Owner>) -> Result<FinishReport> {
    loop {
        let report = finish.recover().await.map_err(|failure| Error::Finish {
            failure,
            primary: None,
        })?;
        if report.claims_allowed() || report.recovery_required || report.failed {
            return Ok(report);
        }
        if report.unexamined == 0 && report.counter_exhausted {
            return Ok(report);
        }
        tokio::task::yield_now().await;
    }
}
fn request_hash(request: &Dispatch) -> Result<String> {
    let body = serde_json::to_vec(&("run.start", &request.task, &request.agent, request.explicit))
        .map_err(|_| StoreError::Unrepresentable)?;
    Ok(crate::container::held_launch::request_hash(&body))
}
async fn execute(
    deps: Arc<Dependencies>,
    finish: Arc<Owner>,
    serial: Arc<Mutex<()>>,
    request: Dispatch,
    control: Arc<Control>,
    authority: Option<Arc<crate::container::restart_authority::Authority>>,
    remaining: Arc<std::sync::atomic::AtomicUsize>,
) -> Result<Outcome> {
    let token = control.token.clone();
    let gate = serial.lock().await;
    if remaining.load(Ordering::Acquire) != 0 {
        return Ok(Outcome::Blocked(Blocked::Recovery));
    }
    if let Some(authority) = &authority {
        sampled(authority)?;
    }
    if !replay(&finish).await?.claims_allowed() {
        return Ok(Outcome::Blocked(Blocked::Recovery));
    }
    let hash = request_hash(&request)?;
    if let Some(receipt) = start::replay_start(
        deps.storage.as_ref(),
        deps.caller.clone(),
        request.key.clone(),
        hash.clone(),
        deps.clock.now_ms(),
    )
    .await
    .map_err(|error| Error::Start(Box::new(error)))?
    {
        return Ok(Outcome::Replay(receipt));
    }
    if token.is_cancelled() {
        return Ok(Outcome::Cancelled);
    }
    let selected = match select(&deps, &request).await? {
        Ok(selected) => selected,
        Err(reason) => return Ok(Outcome::Blocked(reason)),
    };
    let Entity::Task(task) = &selected.task.entity else {
        unreachable!()
    };
    let Entity::Agent(agent) = &selected.agent.entity else {
        unreachable!()
    };
    let task = task.clone();
    let agent = agent.clone();
    let clock = Instant::now();
    let capability = Arc::new(std::sync::Mutex::new(None));
    let prepared_capability = capability.clone();
    let mail = Arc::new(std::sync::Mutex::new(Vec::new()));
    let prepared_mail = mail.clone();
    // Every write of the start (claim, Running publication, the readback that
    // precedes the release) is ordered with the stop. The ordinary Failed
    // finish of a start is not: it goes through the finish owner (C-1).
    let fence = authority
        .as_ref()
        .map(|authority| authority.fence(deps.storage.clone()));
    let started = start::start_adapter_lifecycle(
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
            run_cap: Some(deps.config.scheduling.max_concurrent_agents),
            key: request.key,
            request_sha256: hash,
        },
        deps.admission.reserve().await,
        |reader| {
            std::io::copy(reader, &mut std::io::sink()).map_err(|e| {
                orch_core::store::retries::stream::RetryStreamError::Store(StoreError::Backend(
                    orch_core::Error::other(e.to_string()),
                ))
            })?;
            Ok(())
        },
        |mut prepared| {
            let authority = authority.clone();
            let deps = deps.clone();
            let token = token.clone();
            async move {
                let (Entity::Task(task), Entity::Agent(agent)) =
                    (&prepared.task.entity, &prepared.agent.entity)
                else {
                    return Err(StoreError::Unrepresentable.into());
                };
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
                let prompt =
                    super::assembly::prepare(&deps, task, agent, &display, &selected.agents)
                        .await?;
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
                let params = ExecuteParams {
                    prompt: prompt.prompt.clone(),
                    system_prompt: prompt.system_prompt,
                    workspace: display.clone().into(),
                    env,
                    inherit_env: EnvInheritance::Full,
                    config: prompt.config,
                    cancel: token,
                };
                let pending = deps.factory.start(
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
                let launch = pending.hold(entry).await?;
                prepared.restart = authority;
                *prepared_capability
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some(workspace);
                *prepared_mail.lock().unwrap_or_else(|e| e.into_inner()) = prompt.mail;
                Ok(PreparedAdapterLaunch {
                    prepared,
                    launch,
                    publication: start::HeldPublication {
                        prompt: prompt.prompt,
                        workspace_display: display,
                        branch,
                        events: vec![],
                    },
                })
            }
        },
        deps.process.clone(),
    )
    .await;
    drop(gate);
    let started = match started {
        Ok(AdapterLifecycleOutcome::Released(started)) => started,
        Ok(AdapterLifecycleOutcome::NotStarted(outcome)) => {
            return Ok(match outcome {
                PrepareOutcome::Replay(receipt) => Outcome::Replay(receipt),
                PrepareOutcome::AtCapacity => Outcome::AtCapacity,
                PrepareOutcome::Exhausted(row) => {
                    let events = super::permanent_failure::exhausted(
                        deps.storage.as_ref(),
                        deps.caller.clone(),
                        row,
                        "retry budget exhausted".into(),
                        deps.clock.now_ms(),
                    )
                    .await?;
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
                _ => Outcome::Blocked(Blocked::Unavailable),
            });
        }
        Err(StartError::AfterClaim(failure)) => {
            return settle_failed_start(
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
        }
        Err(error) => {
            // A claim refused by the stop is no start failure: nothing was written.
            if fence.as_ref().is_some_and(|fence| fence.refused()) {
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
    } = *started;
    let Entity::Run(running) = &run.entity else {
        return Err(StoreError::Unrepresentable.into());
    };
    // Custody a controller may be told about exists only from here, with the
    // child released, until the reaper below has run. A lease claimed for a
    // child that never got this far was never custody.
    let supervision = control.supervise(super::assembly::Supervision {
        run: running.id.clone(),
        lease: lease.clone(),
        session: crate::peer_facade::inbound::session_of(&task).map(str::to_owned),
    });
    let supervision_started = tokio::time::Instant::now();
    let mail = std::mem::take(&mut *mail.lock().unwrap_or_else(|e| e.into_inner()));
    // A nonempty acknowledgement after a stop is not sent: the worker resends
    // (#721). It is one write ordered with the stop, so a refusal names the
    // stop and nothing else.
    let acknowledgement = match authority.as_ref() {
        Some(authority) if !mail.is_empty() => {
            let fence = authority.fence(deps.storage.clone());
            let bound = deps.rebound(fence.clone());
            let result = super::assembly::acknowledge(&bound, &run, &lease, mail).await;
            (result, fence.refused())
        }
        _ => (
            super::assembly::acknowledge(&deps, &run, &lease, mail).await,
            false,
        ),
    };
    if let (Err(primary), refused) = acknowledgement {
        let cleanup = supervised.reap().await.err();
        return Err(if refused {
            Error::elapsed_stopped(None, cleanup)
        } else {
            Error::Mail {
                primary: Box::new(primary),
                cleanup,
            }
        });
    }
    let mut collector = Collector::default();
    let mut usage = orch_core::RunUsage::new(agent.config.model.as_deref(), None);
    let mut error = None;
    let mut result = None;
    let mut error_kind = None;
    let mut tokens = None;
    let evidence = restart.map(|bound| bound.evidence);
    let mut renewal = tokio::time::interval_at(
        tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(1),
    );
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
    loop {
        let item = tokio::select! {
            biased;
            _ = token.cancelled() => break,
            _ = &mut deadline => {
                deadline_status = Some(RunStatus::TimedOut);
                error = Some("Agent execution timed out".into());
                error_kind = Some(orch_domain::AdapterErrorKind::Timeout);
                break;
            }
            _ = &mut stalled => {
                error = Some("Agent stalled (no events)".into());
                break;
            }
            _ = renewal.tick(), if renewing => {
                let authority = authority.as_ref().expect("bound runtime");
                let Some(evidence) = evidence.clone() else {
                    renewal_failure = Some(StoreError::StaleEpoch.into()); break;
                };
                match renew_supervised(&deps, authority, &mut supervised, &run, &lease, &evidence).await {
                    Ok(live) => renewing = live,
                    Err(error) => {
                        renewal_failure = Some(error);
                        break;
                    }
                }
                continue;
            }
            item = supervised.handle.events.next() => item,
        };
        let Some(item) = item else { break };
        match item {
            Err(cause) => {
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
                usage.observe_event(&agent.adapter, &event);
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
                collector.push(event.clone())?;
                control
                    .live
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(collector.last_sequence(), &event);
            }
        }
    }
    let reaped = supervised.reap().await;
    // Live custody ends with the reap attempt, before completion can wait.
    drop(supervision);
    // An exit that no renewal confirmed (EOF, a stream error, cancel, deadline
    // or stall between ticks) reaches the first completion effect only if a
    // fresh sample still passes: a stop that won must leave the Running row and
    // exact lease for restart recovery. A confirmed completion skips this.
    let stopped_now = completion_stopped(renewal_failure.is_some(), renewing, authority.as_deref());
    if let Some(stop) = after_reap(reaped, renewal_failure, &error, stopped_now) {
        return Err(stop);
    }
    let ended_now = deps.clock.now_ms();
    let ended_runtime = clock.elapsed().as_millis() as u64;
    let _completion_gate = serial.lock().await;
    // An exit that no renewal confirmed settles only after the same session
    // confirms it here, under the coordinator lock and before the first finish,
    // effect or lease release. The sample above confers nothing on its own: a
    // stop that arrived since, or arrives in this step, wins. A completion a
    // renewal already confirmed (`renewing == false`) was committed before any
    // later stop and finishes normally.
    confirm_completion(
        &deps,
        authority.as_deref(),
        renewing,
        &run,
        &lease,
        evidence.as_ref(),
        &error,
    )
    .await?;
    let mut task = task;
    task.attempts = running.attempt;
    let status = if token.is_cancelled() {
        RunStatus::Cancelled
    } else if let Some(status) = deadline_status {
        status
    } else if error.is_some() {
        RunStatus::Failed
    } else {
        RunStatus::Succeeded
    };
    let workspace = capability.lock().unwrap_or_else(|e| e.into_inner()).take();
    #[cfg(test)]
    let workspace = if deps.drop_completion_workspace {
        None
    } else {
        workspace
    };
    // Capture the complete configured sequence before command execution, even
    // when a later observation fails or only a fail-fast prefix is produced.
    let captured = if status == RunStatus::Succeeded {
        super::completion::authorized(&deps, &run, &lease)
            .await
            .map(|row| {
                let Entity::Task(task) = row.entity else {
                    unreachable!()
                };
                task.review_criteria.unwrap_or_default()
            })
    } else {
        Ok(vec![])
    };
    let (configuration, capture_error) = match captured {
        Ok(configuration) => (configuration, None),
        // Retain only an unexecuted decision against the original typed claim
        // configuration when current execution authority cannot be confirmed.
        Err(error) => (
            task.review_criteria.clone().unwrap_or_default(),
            Some(error),
        ),
    };
    let criteria = if let Some(error) = capture_error {
        Err(error)
    } else if status == RunStatus::Succeeded {
        super::criteria::run(
            &deps,
            &run,
            &lease,
            workspace.as_ref(),
            token.clone(),
            &mut collector,
            &configuration,
        )
        .await
    } else {
        Ok(super::criteria::Report::none())
    };
    let (criteria, criteria_error) = match criteria {
        Ok(report) => (report, None),
        Err(error @ Error::Reap { .. }) => return Err(error),
        Err(primary) => (
            super::criteria::Report::unexecuted(
                configuration.clone(),
                "Completion criteria not executed: authoritative observation failed.",
            ),
            Some(primary),
        ),
    };
    let approve = selected.preapproval
        && agent
            .config
            .approval_policy
            .unwrap_or(deps.config.defaults.agent.approval_policy)
            == ApprovalPolicy::Auto;
    let may_complete = !criteria.configured || criteria.executed;
    let effects = if let Some(primary) = criteria_error {
        Err(primary)
    } else if token.is_cancelled() {
        Ok(super::completion::Effects {
            branch: None,
            approved: false,
            remove: false,
        })
    } else if status == RunStatus::Succeeded && may_complete {
        match workspace.as_ref() {
            Some(capability) => {
                super::completion::workspace(
                    &deps, &run, &lease, capability, approve, &criteria, &control,
                )
                .await
            }
            None => Err(StoreError::StaleEpoch.into()),
        }
    } else {
        Ok(super::completion::Effects {
            branch: None,
            approved: false,
            remove: false,
        })
    };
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
        if completion_cancelled && status != RunStatus::Cancelled {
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
            } else if !criteria.results.is_empty() || (!criteria.configured && effects.is_ok()) {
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
    let disposition = match finish.submit_collected(record, collector).await {
        Ok(disposition) => disposition,
        Err(failure) => {
            return Err(Error::Finish {
                failure,
                primary: effects.err().map(Box::new),
            });
        }
    };
    match effects {
        Ok(effects) => {
            if disposition == Disposition::Committed {
                let intent = finish.workspace_intent(&lease.run).await;
                let id = intent.as_ref().map(|i| i.id);
                if intent.is_some() {
                    super::completion::cleanup(&deps, &lease, &effects, intent).await?;
                    if let Some(id) = id {
                        finish.forget_workspace_intent(&lease.run, id).await;
                    }
                }
            }
        }
        Err(primary) => {
            return Err(Error::Completion {
                primary: Box::new(primary),
                finish: disposition,
                cleanup: None,
            });
        }
    }
    Ok(Outcome::Finished(disposition))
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
    supervised: &mut crate::container::held_launch::Supervised,
    run: &Record,
    lease: &Lease,
    evidence: &ExecutionIdentity,
) -> std::result::Result<bool, RenewError> {
    let exit = if let Some(exit) = supervised.original_exit() {
        exit
    } else {
        match authority
            .renew_checked(lease.clone(), evidence.clone(), deps.clock.now_ms())
            .await
        {
            Ok(_) => return Ok(true),
            // A stopped lifetime never waits for an exit that cannot be committed.
            // Only the stop itself is that: a replaced or missing lease keeps its
            // grace even when a sibling latched the stop meanwhile.
            Err(RenewError::Stopped) => return Err(RenewError::Stopped),
            Err(RenewError::Store(StoreError::StaleEpoch)) => {
                // Kernel exit can precede the original reaper's notification.
                // Give only that owned result one interval to settle. A live
                // replacement or missing custody still times out and is reaped;
                // PID absence is never completion evidence.
                tokio::time::timeout(std::time::Duration::from_secs(1), async move {
                    loop {
                        if let Some(exit) = supervised.original_exit() {
                            break exit;
                        }
                        // Supervised owns a Send, non-Sync event stream; retain
                        // its mutable owner across waits rather than sharing it.
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .map_err(|_| StoreError::StaleEpoch)?
            }
            Err(error) => return Err(error),
        }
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

/// What the worker owes a start that failed after its claim. A stop wins once
/// Running may exist and is then the primary outcome, the start failure and its
/// cleanup errors typed beside it and nothing settled. Admission, spool, finish
/// and lease release follow only `Ok(())` from the same-session confirmation;
/// any other answer leaves the claim for R41 with both causes typed.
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
    failure: Box<start::ClaimFailure>,
) -> Result<Outcome> {
    let unresolved = failure.cleanup.is_some() || failure.delivery_cleanup.is_some();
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
            usage: orch_core::RunUsage::default(),
            runtime_ms: started.elapsed().as_millis() as u64,
            now_ms: deps.clock.now_ms(),
            error_kind: None,
            tokens: None,
        },
        None,
    )?;
    if let Err(finish_failure) = finish.submit(record).await {
        return Err(Error::Finish {
            failure: finish_failure,
            primary: Some(Box::new(Error::Start(Box::new(StartError::AfterClaim(
                failure,
            ))))),
        });
    }
    if cancelled {
        Ok(Outcome::Cancelled)
    } else {
        Err(Error::Start(Box::new(StartError::AfterClaim(failure))))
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
/// held. One writer step ordered with the stop, like every confirmation.
async fn confirm_claim(
    deps: &Dependencies,
    authority: &crate::container::restart_authority::Authority,
    lease: &Lease,
) -> std::result::Result<(), RenewError> {
    let session = authority.session.clone();
    let lease = lease.clone();
    authority
        .fenced(deps.storage.as_ref(), deps.caller.clone(), move |unit| {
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
    let retry = if matches!(status, RunStatus::Failed | RunStatus::TimedOut)
        && task.attempts < task.max_attempts
    {
        let delay = orch_domain::calculate_retry_delay(
            task.attempts,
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
pub(super) mod tests;
