//! Normal inactive SQLite assembly; never connected to file-daemon dispatch.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io,
    ops::ControlFlow,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use orch_core::{
    adapter::AdapterRegistry,
    clock::Clock,
    error::{Error, Result},
    process::{ProcessManager, SpawnAdmission, SpawnReservation},
    remote::{RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority},
    storage::ConfigStore,
    store::{
        Caller, Entity, EntityKind, Page, PageRequest, Principal, ReadSnapshot, Record, Storage,
        StoreError, WriteWork,
        leases::restart::PeerAuthority,
        request_keys::{KeyCheck, RequestScope},
    },
};
#[cfg(test)]
use orch_infra::data_dir::DataDirError;
use orch_infra::data_dir::staging::Staging;
use orch_infra::sqlite::{AttachedWork, PublishedAttachments, RetainedWrite, WriteOutcome};
#[cfg(test)]
use orch_infra::sqlite::{ConnectionRole, SavedDispatchStore, open_connection};
use orch_infra::{
    adapters::registry::AdapterRegistryFactory,
    data_dir::{DataDir, confined::ConfinedDir},
    disk_sampler::DiskSampler,
    process::{
        EnvSnapshot, SnapshotEnvProcessManager,
        gate::{SpawnDomain, SpawnWork, TrackedSpawnAdmission},
        held::LinuxHeldProcessManager,
    },
    sqlite::{
        ActiveClaim, AttachmentRead, BackupRefusal, BackupRefused, CloseState, DatabaseRecords,
        DeletionExclusion, EventPruneAdmission, EventPrunePass, ExportRefusal, ExportRefused,
        ExportReport, Failure, FailureSource, FatalCause, QueryError, QuerySink, Role,
        SqliteStorage, StopReport, StorageOptions, Synchronous, VerifiedStatus, VerifyOptions,
        WriteAttempt,
    },
    storage::{FileConfigStore, Paths},
    workspace::GitWorkspaceManager,
};
// What the joined export test names; its own file may not reach `orch-infra`.
#[cfg(test)]
use orch_infra::{
    blob::BlobHash,
    sqlite::{EXPORT_NOTICE, ExportBackup},
};

// The attached-write fixture uses the same assembly boundary as the writer.
#[cfg(test)]
use orch_infra::{
    blob::DiskBlobStore,
    data_dir::{Holder, LockKind},
    sqlite::{BlobRetirement, test_support::open as open_attachment_storage},
};

use crate::{
    attention::inputs::DiskProbe,
    db_status::{self, DatabaseFacts, DbStatus, DbStatusError, Origin, SyncMode},
    disk_floor::FilesystemSpace,
    events::{EventBus, EventSubscription},
    joined_controls::{BookLines, SetRefusal, Setting},
    orchestrator::lifecycle_v2::assembly::{
        Lifecycle, MergeMarkers, PromptStaging, Receipts, Report, StagedPrompt, TrustedNormalSource,
    },
    peer_facade::{
        RegistrationNote, RegistryEdit, RemoveAnswer, alias::AliasTable, runtime::Associations,
    },
    scheduler::metrics::TickSample,
};
use tokio::{
    sync::{OwnedSemaphorePermit, oneshot},
    task::{JoinHandle, JoinSet},
};
use tracing::instrument::WithSubscriber as _;

mod attachment_read;
mod database;
mod health;
mod launches;
mod request_handle;
mod settings;
mod task_cancel;
mod write;

use health::{
    FailureCause, FailureConnection, FailureSide, FatalKind, LatchedFailure, StorageHealth,
    ToolFailure, ToolFailures,
};
pub use launches::{LaunchError, LaunchKind, LaunchTicket, Launched, Round, RoundResult};
pub use request_handle::JoinedRequestHandle;
pub use stop_report::{StopPart, StopReporter};
pub use task_cancel::{CancelTask, TaskCancelled};
pub use write::AttachmentCustody;

type DatabaseOwner = NativeRuntime;

#[async_trait::async_trait]
impl DiskProbe for DiskSampler {
    async fn space(&self, path: &Path) -> io::Result<FilesystemSpace> {
        let measured = self.sample(path).await?;
        Ok(FilesystemSpace {
            available_bytes: measured.available_bytes,
            total_bytes: measured.total_bytes,
        })
    }
}

/// The start services read a receipt past the writer's drain cutoff here.
#[async_trait::async_trait]
impl Receipts for SqliteStorage {
    async fn receipt(
        &self,
        caller: Caller,
        scope: RequestScope,
        op: &'static str,
        req_sha256: String,
        now_ms: i64,
    ) -> orch_core::store::Result<KeyCheck> {
        self.request_receipt(caller, scope, op, req_sha256, now_ms)
            .await
    }
}

/// A worktree merge stores its warning here before Git runs.
#[async_trait::async_trait]
impl MergeMarkers for SqliteStorage {
    async fn write_synced(
        &self,
        caller: Caller,
        work: orch_core::store::WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.write_daemon_owned_synced(caller, orch_core::store::Lane::Entities, work, evidence)
            .await
    }
}

/// The removal of a peer reads the alias's whole history here (SD-13).
#[async_trait::async_trait]
impl Associations for SqliteStorage {
    async fn runs_of(
        &self,
        caller: Caller,
        alias: String,
    ) -> orch_core::store::Result<Vec<orch_core::store::leases::restart::AliasRun>> {
        self.peer_alias_runs(caller, alias).await
    }
}

/// Permits of the held process manager and launch factory of an inactive
/// runtime. The project's limit on local runs ([`crate::run_cap`]) is enforced
/// on the claiming writer and can change after assembly, so a pool sized here
/// would be a second limit.
const HELD_LAUNCH_PERMITS: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// The authenticated session source supplied by the command dispatcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PruneSession {
    LocalSocket,
    Remote,
    Mcp,
    Agent,
}

/// What the configured policy would prune on this invocation.
#[derive(Debug, PartialEq, Eq)]
pub struct PrunePreview {
    pub runs: u64,
    pub events: u64,
    pub explanations: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum PrunePreviewError {
    #[error("operation is not permitted for this session")]
    NotPermitted,
    #[error("event prune dry run interrupted")]
    Interrupted,
    #[error(transparent)]
    Store(#[from] orch_core::store::StoreError),
}

/// Inactive owner command handler. The dispatcher supplies the served project,
/// authenticated caller and session, and the served project's configured policy.
/// Only `older_than` comes from the command.
pub async fn preview_event_prune(
    storage: &SqliteStorage,
    project: &str,
    caller: &Caller,
    session: PruneSession,
    configured: crate::maintenance::prune::Retention,
    older_than: Option<u32>,
    cancelled: &tokio_util::sync::CancellationToken,
) -> std::result::Result<PrunePreview, PrunePreviewError> {
    if session != PruneSession::LocalSocket
        || !matches!(caller.principal, Principal::Owner { .. })
        || caller.project != project
    {
        return Err(PrunePreviewError::NotPermitted);
    }

    // Dropping the dry run leaves at most its outstanding read snapshot.
    let (runs, events, explanations) = tokio::select! {
        biased;
        () = cancelled.cancelled() => return Err(PrunePreviewError::Interrupted),
        report = storage.preview_run_event_prune(
            caller.clone(),
            configured.success_days,
            configured.failed_days,
            older_than,
        ) => report?,
    };
    Ok(PrunePreview {
        runs,
        events,
        explanations,
    })
}

/// One inactive daemon owner. Its storage, scratch and spool retain the
/// acquired data lock. Only explicit shutdown or stop drains its work.
pub(crate) struct Inactive {
    pub(crate) lifecycle: Arc<Lifecycle>,
    pub(crate) storage: Arc<SqliteStorage>,
    pub(crate) peer: Arc<crate::peer_facade::runtime::PeerRuns>,
    pub(crate) outbound: Arc<crate::orchestrator::lifecycle_v2::outbound::Outbound>,
    remote_projection: Arc<PersistedRemote>,
    pub(crate) facade: Arc<native_facade::NativeFacade>,
    events: Arc<EventBus>,
    /// The last scheduler tick this owner recorded. Empty until its first.
    last_tick: Arc<Mutex<Option<TickSample>>>,
    adapters: Arc<AdapterRegistry>,
    caller: Caller,
    config: orch_domain::OrchestratorConfig,
    source: Arc<dyn ConfigStore>,
    scratch: Arc<super::RetryDiagnosticScratch>,
    work: Arc<SpawnWork>,
    held: Arc<LinuxHeldProcessManager>,
    workspace: Arc<GitWorkspaceManager>,
    workspace_work: Arc<SpawnWork>,
    directory: Weak<DataDir>,
    staging: orch_infra::data_dir::staging::Staging,
    reads: Mutex<JoinSet<()>>,
    writes: Arc<write::Writes>,
    transitions: write::Writes,
    launch_routes: std::sync::OnceLock<Arc<launches::Routes>>,
    launches_ready: Arc<AtomicBool>,
    launch_port: std::sync::OnceLock<Arc<saved_dispatch::SavedRow>>,
    automatic: std::sync::OnceLock<Arc<launches::Automatic>>,
    requests: Arc<RequestGate>,
    peer_listener: std::sync::OnceLock<
        tokio::sync::watch::Receiver<Option<crate::peer_facade::PeerListenerSnapshot>>,
    >,
    #[cfg(test)]
    cancel_between_units: Mutex<Option<stop_tests::CancelPhase>>,
    #[cfg(test)]
    request_stop_steps:
        Mutex<Option<tokio::sync::mpsc::UnboundedSender<stop_tests::RequestStopStep>>>,
    database_walk: Arc<tokio::sync::Semaphore>,
    authority: Arc<super::restart_authority::Authority>,
    earlier_survivors: Arc<EarlierSurvivors>,
    timers: timers::Timers,
    /// The switch writer of `dispatch.set`, once something starts one.
    switch: std::sync::OnceLock<switch_writer::SwitchWriter>,
    /// A start's save with no known end, for which no writer serves.
    outstanding_save: Mutex<Option<Box<switch_writer::OutstandingSave>>>,
    /// The book a switch writer was started over, also one that never served.
    switch_book: std::sync::OnceLock<Arc<crate::joined_controls::Controls>>,
    deletion_exclusion: DeletionExclusion,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn orch_core::ids::IdGenerator>,
    backup_failure: Arc<Mutex<Option<BackupToolFailure>>>,
    export_failure: Arc<Mutex<Option<ExportToolFailure>>>,
    /// The served project's `.orchestry/`.
    state_root: PathBuf,
    /// Whether this runtime installed retained SQLite event custody and must
    /// end storage through the ordered custody stop (W-1).
    event_custody: bool,
}

/// Only handout holds the gate. The answer and the job use their own custody.
#[derive(Default)]
struct RequestGate {
    closed: AtomicBool,
    handing_out: tokio::sync::RwLock<()>,
}

impl RequestGate {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    async fn quiesce(&self) {
        let _handoffs = self.handing_out.write().await;
    }
}

struct RequestOwner {
    gate: Arc<RequestGate>,
    owner: Weak<Inactive>,
    #[cfg(test)]
    upgrades: std::sync::atomic::AtomicUsize,
}

impl RequestOwner {
    fn admit<T>(
        &self,
        begin: impl FnOnce(&Inactive) -> T,
    ) -> std::result::Result<T, NativeReadError> {
        self.admit_owner(|owner| begin(owner))
    }

    /// [`Self::admit`], lending the strong owner itself. The share lives only
    /// as long as `begin` and is dropped before the handoff permit.
    fn admit_owner<T>(
        &self,
        begin: impl FnOnce(&Arc<Inactive>) -> T,
    ) -> std::result::Result<T, NativeReadError> {
        if self.gate.is_closed() {
            return Err(NativeReadError::Stopping);
        }
        let _handoff = self
            .gate
            .handing_out
            .try_read()
            .map_err(|_| NativeReadError::Stopping)?;
        if self.gate.is_closed() {
            return Err(NativeReadError::Stopping);
        }
        // Drop the strong owner before the handoff permit, including on unwind.
        #[cfg(test)]
        self.upgrades.fetch_add(1, Ordering::Relaxed);
        let owner = self.owner.upgrade().ok_or(NativeReadError::Stopping)?;
        if owner.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        Ok(begin(&owner))
    }

    /// Run `begin` on a runtime view that shares the upgraded owner, under the
    /// gate's handoff permit. The view and the owner are dropped before this
    /// returns, so `begin` may only start work and return what it owns.
    fn lend<T>(
        &self,
        begin: impl FnOnce(&NativeRuntime) -> T,
    ) -> std::result::Result<T, NativeReadError> {
        self.admit_owner(|owner| {
            let view = NativeRuntime {
                inner: Arc::clone(owner),
                retained_drain: Default::default(),
            };
            begin(&view)
        })
    }
}

struct SqlitePromptStaging {
    storage: Arc<SqliteStorage>,
    deletion_exclusion: DeletionExclusion,
}

impl StagedPrompt for orch_infra::sqlite::StagedRunPrompt {
    fn matches(&self, prompt: &str) -> bool {
        self.matches(prompt)
    }
}

#[async_trait::async_trait]
impl PromptStaging for SqlitePromptStaging {
    async fn stage(
        &self,
        prompt: String,
    ) -> orch_core::store::Result<(String, Box<dyn StagedPrompt>)> {
        let storage = self.storage.clone();
        let exclusion = self.deletion_exclusion.clone();
        tokio::task::spawn_blocking(move || {
            let staged = storage.stage_run_prompt(&prompt, &exclusion)?;
            Ok((prompt, Box::new(staged) as Box<dyn StagedPrompt>))
        })
        .await
        .map_err(|_| StoreError::Backend(Error::other("run prompt publication lost")))?
    }
}

/// The lifecycle's launch admissions. A seal closes it to new starts while the
/// spawn tracker stays open, so reservations already made, and those that
/// finishing an admitted run takes, are still served.
struct SealedSpawnAdmission {
    tracked: TrackedSpawnAdmission,
    sealed: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl SpawnAdmission for SealedSpawnAdmission {
    async fn reserve(&self) -> Box<dyn SpawnReservation> {
        self.tracked.reserve().await
    }

    fn is_closed(&self) -> bool {
        self.sealed.load(Ordering::Acquire) || self.tracked.is_closed()
    }
}

/// The backup sample for storage health.
struct BackupToolFailure {
    at_ms: i64,
    code: BackupFailureCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BackupFailureCode {
    Unavailable,
    Generation,
    Project,
    Naming,
    Space,
    Measurement,
    Calculation,
    Parent,
    Failed,
}

impl BackupFailureCode {
    fn for_refusal(why: &BackupRefusal) -> Option<Self> {
        Some(match why {
            BackupRefusal::NotOwner
            | BackupRefusal::Busy
            | BackupRefusal::Sealed
            | BackupRefusal::Stopped => {
                return None;
            }
            BackupRefusal::Unavailable => Self::Unavailable,
            BackupRefusal::Generation => Self::Generation,
            BackupRefusal::Project => Self::Project,
            BackupRefusal::Naming { .. } => Self::Naming,
            BackupRefusal::Space { .. } => Self::Space,
            BackupRefusal::Measurement => Self::Measurement,
            BackupRefusal::Calculation => Self::Calculation,
            BackupRefusal::Parent(_) => Self::Parent,
            BackupRefusal::Failed => Self::Failed,
        })
    }
}

fn latched_health(failure: Failure) -> LatchedFailure {
    let connection = match failure.source {
        FailureSource::Writer => FailureConnection::Writer,
        FailureSource::Reader => FailureConnection::Reader,
        FailureSource::Checkpoint => FailureConnection::Checkpoint,
        FailureSource::Tool => FailureConnection::Tool,
        FailureSource::Artifact => FailureConnection::Artifact,
    };
    let mut causes = Vec::new();
    for (role, cause) in failure.causes {
        let pair = FailureCause {
            side: match role {
                Role::Operation => FailureSide::Operation,
                Role::Rollback => FailureSide::Rollback,
            },
            cause: match cause {
                FatalCause::SqliteCorrupt => FatalKind::SqliteCorrupt,
                FatalCause::SqliteNotADatabase => FatalKind::SqliteNotADatabase,
                FatalCause::ConsecutiveIoErrors => FatalKind::ConsecutiveIoErrors,
                FatalCause::RetryWithoutCommit => FatalKind::RetryWithoutCommit,
                FatalCause::SettlementFailed => FatalKind::SettlementFailed,
                FatalCause::LogicalCorruption => FatalKind::LogicalCorruption,
                FatalCause::RollbackLeftTransactionOpen => FatalKind::RollbackLeftTransactionOpen,
                FatalCause::SynchronousNotRestored => FatalKind::SynchronousNotRestored,
            },
        };
        // Repeated rollback leaves can repeat a pair. Keep every distinct pair
        // in observation order while bounding the result by the closed enums.
        if !causes.contains(&pair) {
            causes.push(pair);
        }
    }
    LatchedFailure { connection, causes }
}

/// The export sample for storage health.
#[allow(
    dead_code,
    reason = "the inactive storage health projection is separate"
)]
struct ExportToolFailure {
    at_ms: i64,
    code: ExportFailureCode,
}

enum ExportFailureCode {
    Unavailable,
    Generation,
    Project,
    Naming,
    Space,
    Unmeasured,
    TooLarge,
    Failed,
}

impl ExportFailureCode {
    /// `None` where the refusal is the caller's: who asked, when, or where to.
    fn for_refusal(why: &ExportRefusal) -> Option<Self> {
        Some(match why {
            ExportRefusal::NotOwner
            | ExportRefusal::Busy
            | ExportRefusal::Sealed
            | ExportRefusal::Stopped
            | ExportRefusal::Destination(_) => return None,
            ExportRefusal::Unavailable => Self::Unavailable,
            ExportRefusal::Generation => Self::Generation,
            ExportRefusal::Project => Self::Project,
            ExportRefusal::Naming { .. } => Self::Naming,
            ExportRefusal::Space { .. } => Self::Space,
            ExportRefusal::Unmeasured { .. } => Self::Unmeasured,
            ExportRefusal::TooLarge(_) => Self::TooLarge,
            // The health code set has no record check of its own.
            ExportRefusal::Record { .. } | ExportRefusal::Failed => Self::Failed,
        })
    }
}

impl Inactive {
    pub(crate) fn install_peer_transport(
        &self,
        bridge: Arc<dyn RemoteBridge>,
        authority: Arc<dyn RemoteExecutionAuthority>,
        recovered: Vec<RemoteExecuteHandle>,
        acceptance: Option<Arc<dyn crate::joined_controls::Acceptance>>,
    ) -> Result<()> {
        let policy = crate::peer_facade::runtime::RecoveryPolicy::new(
            self.clock.clone(),
            self.config.scheduling.clone(),
            self.remote_projection.clone(),
        );
        self.peer
            .install_with_acceptance(
                bridge,
                authority,
                recovered,
                acceptance,
                Some(policy),
                same_peer_event,
            )
            .map_err(|e| Error::other(e.to_string()))
    }

    #[allow(dead_code, reason = "the blob sweep has no active driver")]
    fn blob_sweeper(&self) -> sweep::SqliteBlobSweeper {
        sweep::SqliteBlobSweeper {
            storage: self.storage.clone(),
            exclusion: self.deletion_exclusion.clone(),
        }
    }

    /// Probe a stored local agent through the same ordinary registry family as
    /// held launch. A request supplies an identity, never adapter configuration.
    pub(crate) async fn probe(&self, agent: &str) -> Result<orch_core::adapter::AdapterTestResult> {
        if self.work.is_sealed() {
            return Err(Error::other("inactive runtime is stopping"));
        }
        let view = self
            .storage
            .read(self.caller.clone())
            .await
            .map_err(store_error)?;
        let row = view
            .get(orch_core::store::EntityKind::Agent, agent)
            .await
            .map_err(store_error)?;
        let Some(orch_core::store::Record {
            entity: orch_core::store::Entity::Agent(agent),
            ..
        }) = row
        else {
            return Err(Error::invalid_arguments("agent not found"));
        };
        if agent.remote.is_some() {
            return Err(Error::invalid_arguments(
                "inactive runtime requires a local agent",
            ));
        }
        Ok(self.adapters.require(&agent.adapter)?.test().await)
    }

    pub(crate) async fn effective_config(&self, agent: &str) -> Result<orch_domain::AgentConfig> {
        let view = self
            .storage
            .read(self.caller.clone())
            .await
            .map_err(store_error)?;
        let row = view
            .get(orch_core::store::EntityKind::Agent, agent)
            .await
            .map_err(store_error)?;
        let Some(orch_core::store::Record {
            entity: orch_core::store::Entity::Agent(agent),
            ..
        }) = row
        else {
            return Err(Error::invalid_arguments("agent not found"));
        };
        let mut config = self.config.clone();
        config.defaults.agent.prompt_mode = self.source.read().await?.defaults.agent.prompt_mode;
        Ok(crate::orchestrator::lifecycle_v2::assembly::effective_agent_config(&agent, &config))
    }

    fn start_read<T: Send + 'static>(
        &self,
        job: impl Future<Output = T> + Send + 'static,
    ) -> oneshot::Receiver<T> {
        let (reply, read) = oneshot::channel();
        let mut reads = self.reads.lock().expect("native status reads");
        while reads.try_join_next().is_some() {}
        reads.spawn(async move {
            let _ = reply.send(job.await);
        });
        read
    }

    /// Stop closes outer requests, new claims, and the timer before waiting.
    /// The spawn tracker stays open for already admitted lifecycle work.
    fn seal_admission(&self) {
        self.requests.close();
        self.lifecycle.close_cancel_stops();
        self.outbound.seal();
        self.storage.seal_event_prune(&self.caller.project);
        self.timers.close();
        if let Some(switch) = self.switch.get() {
            switch.stop(tokio::time::Instant::now());
        }
    }

    fn seal(&self) {
        self.seal_admission();
        self.work.seal();
    }

    async fn stop_workspace(&self) -> Vec<String> {
        self.seal();
        self.workspace_work.seal();
        self.workspace.shutdown_custody().await
    }

    #[cfg(test)]
    async fn shutdown(&self) -> Report {
        assert!(self.stop_workspace().await.is_empty());
        self.drain_shutdown(None, None).await
    }

    async fn drain_shutdown(
        &self,
        to: Option<&StopReporter>,
        workspace_close: Option<oneshot::Sender<()>>,
    ) -> Report {
        // Inbound admission stops here whether or not a transport still serves
        // it. The owner drains the transport cleanups it retained; the worker's
        // own shutdown callback must not.
        let mut cleanup = Vec::new();
        if let Err(error) = crate::peer_facade::PeerWorker::shutdown(self.facade.as_ref()).await {
            cleanup.push(Arc::new(
                crate::peer_facade::PeerWorkerCleanupFailure::Operation(error),
            ));
        }
        cleanup.extend(self.facade.drain_cleanup().await);
        // PeerRuns retains the original outcomes through both following awaits;
        // this snapshot is safe to lose if the shutdown caller disappears.
        let messages = self.facade.shutdown().await;
        let peer = self.peer.shutdown().await;
        let lifecycle = self.lifecycle.shutdown();
        #[cfg(test)]
        let lifecycle = async {
            let mut lifecycle = std::pin::pin!(lifecycle);
            let mut entered = false;
            std::future::poll_fn(|cx| {
                let result = lifecycle.as_mut().poll(cx);
                if !std::mem::replace(&mut entered, true) {
                    self.report_request_stop(stop_tests::RequestStopStep::JoiningLifecycle);
                }
                result
            })
            .await
        };
        let mut report = lifecycle.await;
        // The armed Stop can close checked custody early once its last
        // lifecycle continuation has returned.
        drop(workspace_close);
        report.include_peer(peer);
        report.include_messages(messages);
        report.include_cleanup(cleanup);
        if let Some(to) = to {
            stop_report::lifecycle(to, &report);
        }
        self.scratch.shutdown();
        self.work.wait_idle().await;
        self.writes.drain().await;
        // Storage is closed only after this: what the timer handed over before
        // its fence has then returned.
        self.timers.settled().await;
        // After the owners it shares the claim gate with, and before storage.
        if let Some(switch) = self.switch.get() {
            switch.join().await;
        }
        report
    }

    /// Account for retained controls that could not settle.
    fn count_controls(&self, mut shutdown: NativeShutdown) -> NativeShutdown {
        shutdown.failed += self.switch_lines().map_or(0, switch_writer::unresolved);
        shutdown.failed += usize::from(self.automatic.get().is_some_and(|loop_| loop_.failed()));
        shutdown
    }

    /// The stop lines of the saved switch, or `None` where no start's save was
    /// ever given to a writer.
    fn switch_lines(&self) -> Option<BookLines> {
        if let Some(writer) = self.switch.get() {
            return Some(writer.lines());
        }
        self.outstanding_save
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|save| save.lines())
    }

    /// Start the one switch writer over `controls`, which the claim routes ask
    /// from here on. It answers once the start's own save has ended, or at the
    /// cut of a stop.
    async fn install_switch(
        &self,
        controls: Arc<crate::joined_controls::Controls>,
        policy: crate::scheduler::stored::AdmissionPolicy,
        initial: Setting,
        choice: switch_writer::StartChoice,
        activation: switch_writer::Activation,
        receipt: Option<StartupReceipt>,
    ) -> orch_core::store::Result<(switch_writer::Installed, Arc<saved_dispatch::SavedRow>)> {
        let port =
            saved_dispatch::SavedRow::bind(self.storage.clone(), self.caller.clone(), policy)?
                .with_startup_receipt(receipt);
        let lifecycle = self.lifecycle.clone();
        let gate: switch_writer::ClaimGate = Arc::new(move || {
            let lifecycle = lifecycle.clone();
            Box::pin(async move { lifecycle.switch_gate().await })
        });
        // Select paired mode before installing either launch route.
        self.outbound.require_pairing(self.launches_ready.clone());
        self.lifecycle.ask_controls(controls.clone());
        // `ask_controls` takes one book for a runtime.
        let _ = self.switch_book.set(controls.clone());
        let port = Arc::new(port);
        let installed = switch_writer::SwitchWriter::install(
            controls,
            port.clone(),
            gate,
            initial,
            choice,
            activation,
        )
        .await;
        Ok((installed, port))
    }

    /// The stop lines of the book, or `None` where no switch writer was
    /// started.
    fn book_lines(&self) -> Option<BookLines> {
        self.switch_book
            .get()
            .map(|controls| controls.step(|book, seen| book.lines(false, seen)))
    }

    fn keep_outstanding_save(&self, save: Box<switch_writer::OutstandingSave>) {
        *self
            .outstanding_save
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(save);
    }

    fn observe_switch_debt(&self, to: Option<&StopReporter>) {
        if let (Some(writer), Some(to)) = (self.switch.get(), to) {
            writer.observe_debt(to.clone());
        }
    }

    /// Tell of the saved switch once its writer has ended. It does nothing
    /// for a stop that tells nobody.
    async fn report_switch(&self, to: Option<&StopReporter>) {
        let Some(to) = to else { return };
        let writer = self.switch.get();
        if let Some(writer) = writer {
            writer.join().await;
        }
        stop_report::switch(to, self.book_lines(), writer.is_none());
    }

    /// Tell of the timer and the event prune once both have ended.
    async fn report_maintenance(&self, to: Option<&StopReporter>) {
        let Some(to) = to else { return };
        self.timers.settled().await;
        let pruned = self.storage.drain_event_prune(&self.caller.project).await;
        stop_report::maintenance(to, pruned.is_ok());
    }

    fn spawn_drain(
        self: &Arc<Self>,
        to: Option<StopReporter>,
        workspace_close: Option<oneshot::Sender<()>>,
    ) -> JoinHandle<Report> {
        let owner = self.clone();
        tokio::spawn(
            async move {
                let retained_workspace = workspace_close.is_some();
                let report = owner.drain_shutdown(to.as_ref(), workspace_close).await;
                if !retained_workspace {
                    owner.workspace.wait_for_custody().await;
                    owner.workspace_work.wait_idle().await;
                }
                report
            }
            .with_current_subscriber(),
        )
    }
}

impl Drop for Inactive {
    /// The installed transport's hub holds the facade, which holds `peer`, so
    /// without this an owner dropped with no shutdown keeps its storage, and
    /// the data directory lock, until the process exits.
    fn drop(&mut self) {
        self.timers.close();
        self.peer.abandon();
    }
}

/// What the native owner's shutdown settled, for whoever called it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeShutdown {
    /// Lifecycle jobs that completed with a result.
    pub completed: usize,
    /// Lifecycle, peer and message phases that ended in a typed failure.
    pub failed: usize,
    /// Prior leases whose recovery this owner could not settle.
    pub restart_remaining: usize,
    /// Workspace duties still outstanding at the custody shutdown bound.
    pub workspace_outstanding: Vec<String>,
}

impl From<Report> for NativeShutdown {
    fn from(report: Report) -> Self {
        Self {
            completed: report.completed(),
            failed: report.failed(),
            restart_remaining: report.restart_remaining(),
            workspace_outstanding: report.into_workspace_outstanding(),
        }
    }
}

/// Work lent one snapshot by [`NativeRuntime::read`]. It may borrow the
/// snapshot, and only until it completes.
pub type SnapshotWork<'s, T> = Pin<Box<dyn Future<Output = T> + Send + 's>>;

/// The reply of one [`NativeRuntime::joined_peer_removal`] call.
type PeerRemovalReply =
    Pin<Box<dyn Future<Output = std::result::Result<RemoveAnswer, NativeReadError>> + Send>>;

/// Why a joined storage request returned no result or write receipt.
#[derive(Debug, thiserror::Error)]
pub enum NativeReadError {
    #[error("read is not permitted for this project")]
    NotPermitted,
    #[error("the native runtime is stopping")]
    Stopping,
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl NativeReadError {
    /// The served diagnostic for an execution whose ownership cannot be verified.
    #[doc(hidden)]
    pub const AGENT_STOP_UNVERIFIED: &'static str =
        "Worker execution ownership cannot verify; not signalled; reservation retained";
}

/// A live subscription that owns neither a read snapshot nor the runtime.
pub struct NativeEvents {
    events: EventSubscription,
    work: Arc<SpawnWork>,
}

impl NativeEvents {
    /// The next event, or `None` once the runtime seals or loses its bus.
    pub async fn next(&mut self) -> Option<Arc<orch_domain::OrchestratorEvent>> {
        tokio::select! {
            biased;
            () = self.work.cancelled() => None,
            event = self.events.recv() => event.filter(|_| !self.work.is_sealed()),
        }
    }
}

/// The facts known when a joined native stop could not report success.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "native stop failed (drain settled: {}, storage: {storage:?}, directory free: {directory_free})",
    .settled.is_some()
)]
pub struct NativeStopError {
    /// The drain report, if the drain returned one.
    pub settled: Option<NativeShutdown>,
    /// A prune drain or storage close error, loss of the stop driver, a failed
    /// begun build, or, at the stop's bound, what the stop still waits for.
    pub storage: Option<String>,
    /// Whether the stop proved that it left no other owner of the data
    /// directory: the lock is released, or, where the caller asked for the
    /// directory, that caller now has the only share.
    pub directory_free: bool,
}

impl NativeStopError {
    fn driver_lost() -> Self {
        Self {
            settled: None,
            storage: Some("stop driver lost".into()),
            directory_free: false,
        }
    }

    fn outcome(
        settled: Option<NativeShutdown>,
        storage: Option<String>,
        directory_free: bool,
    ) -> std::result::Result<NativeShutdown, Self> {
        match (settled, storage, directory_free) {
            (Some(report), None, true) => Ok(report),
            (settled, storage, directory_free) => Err(Self {
                settled,
                storage,
                directory_free,
            }),
        }
    }
}

/// Output and the lifecycle drain for this long once a stop is admitted
/// (R139, E868): the writer takes what was handed over until then, and the
/// workers' cutoff is the same instant. It is one second after the kill grace
/// ([`orch_core::process::DEFAULT_KILL_GRACE`], 10 s from admission), so that
/// what an agent that ignored TERM wrote up to its kill still reaches the
/// writer. Every other deadline here is absolute from admission and does not
/// move with it. A begun build that returns at or after it is parked.
pub(crate) const STOP_DRAIN: std::time::Duration = crate::joined_controls::DRAIN_BOUND;
/// Wait at most this long from admission for the writer to finish ending before
/// reporting open and uncertain earlier survivors independently of a late
/// writer (E777 F1-R).
const STOP_WRITER_WAIT: std::time::Duration = std::time::Duration::from_secs(12);
/// Finish cutoff survivor reporting no later than this after admission, clearly
/// before [`STOP_BOUND`] (19 s), regardless of pending reads or writer commits
/// (E777 F1-R).
const STOP_REPORT_BY: std::time::Duration = std::time::Duration::from_secs(15);
/// Ordered event custody ends inside this bound so unrecorded runs are named
/// before [`STOP_BOUND`] (19 s) fires (wiring.md W-3).
const STOP_CUSTODY_BOUND: std::time::Duration = std::time::Duration::from_secs(18);
/// A stop gives its outcome no later than this after its admission, inside the
/// 20 s that R139 allows the whole stop of a process.
const STOP_BOUND: std::time::Duration = std::time::Duration::from_secs(19);

// The order of the deadlines, counted from admission (R139, E868): kill 10, drain
// 11, writer wait 12, survivor report and final reaper horizon 15, custody 18, stop
// bound 19, the whole stop of a process 20. A move of one of them that breaks the
// order does not compile.
const _: () = {
    const fn ms(duration: std::time::Duration) -> u128 {
        duration.as_millis()
    }
    assert!(ms(orch_core::process::DEFAULT_KILL_GRACE) == 10_000);
    assert!(ms(STOP_DRAIN) > ms(orch_core::process::DEFAULT_KILL_GRACE));
    assert!(ms(STOP_DRAIN) < ms(STOP_WRITER_WAIT));
    assert!(ms(STOP_WRITER_WAIT) < ms(STOP_REPORT_BY));
    assert!(ms(STOP_REPORT_BY) < ms(STOP_CUSTODY_BOUND));
    assert!(ms(STOP_CUSTODY_BOUND) < ms(STOP_BOUND));
    assert!(ms(STOP_BOUND) < 20_000);
    // The reapers' last wait is counted from the drain, so their horizon is the
    // survivor report's and never later.
    assert!(
        ms(STOP_DRAIN) + ms(crate::orchestrator::lifecycle_v2::assembly::STOP_REAP_WINDOW)
            == ms(STOP_REPORT_BY)
    );
};

/// The recorded pid of an earlier-generation survivor for cutoff reporting
/// (E761 clarification 2, E773 option 1, E777). Never logs argv or environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EarlierPid {
    Recorded(u32),
    Missing,
    Unavailable,
}

impl EarlierPid {
    fn from_run(run: &orch_domain::Run) -> Self {
        match run.pid.filter(|pid| *pid != 0) {
            Some(pid) => Self::Recorded(pid),
            None => Self::Missing,
        }
    }

    pub(crate) fn as_text(self) -> String {
        match self {
            Self::Recorded(pid) => pid.to_string(),
            Self::Missing => "none".to_owned(),
            Self::Unavailable => "unavailable".to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EarlierCase {
    pub(crate) run: String,
    pub(crate) task: String,
    pub(crate) pid: EarlierPid,
}

type AuthorityKey = (usize, String, i64, String);

fn authority_key(authority: &Arc<super::restart_authority::Authority>) -> AuthorityKey {
    (
        Arc::as_ptr(authority) as usize,
        authority.session.lineage.clone(),
        authority.session.sequence,
        authority.session.identity.clone(),
    )
}

fn earlier_survivor_registry() -> &'static Mutex<BTreeMap<AuthorityKey, Weak<EarlierSurvivors>>> {
    static REGISTRY: std::sync::OnceLock<Mutex<BTreeMap<AuthorityKey, Weak<EarlierSurvivors>>>> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(BTreeMap::new()))
}

#[derive(Default)]
struct EarlierSurvivorsState {
    cases: BTreeMap<String, EarlierCase>,
    entered_writes: BTreeSet<String>,
    reported: BTreeSet<String>,
}

#[cfg(test)]
type SettlementWriteHook = Arc<dyn Fn(&str, SettlementWritePhase) + Send + Sync>;

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SettlementWritePhase {
    BeforeChecks,
    AfterChanges,
}

#[cfg(test)]
#[derive(Default)]
struct EarlierSurvivorHooks {
    refresh_pause: Option<oneshot::Receiver<()>>,
    on_settlement_write: Option<SettlementWriteHook>,
    after_collecting_report_candidates: Option<Box<dyn FnOnce() + Send>>,
}

/// Live earlier-generation survivor inventory shared between startup recovery,
/// coordinator shutdown reconciliation and native stop cutoff/bound reporting
/// (E773 option 1, E777 F1-R / W1 / W2). Settled siblings are removed
/// immediately on commit, entered writes with unknown outcome are tracked as
/// uncertain, and each case is logged at most once (marked only after its
/// warning line is written).
#[derive(Default)]
pub(crate) struct EarlierSurvivors {
    key: Option<AuthorityKey>,
    state: Mutex<EarlierSurvivorsState>,
    #[cfg(test)]
    hooks: Mutex<EarlierSurvivorHooks>,
}

impl Drop for EarlierSurvivors {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            let mut registry = earlier_survivor_registry()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if registry
                .get(&key)
                .is_some_and(|weak| weak.strong_count() == 0)
            {
                registry.remove(&key);
            }
        }
    }
}

impl EarlierSurvivors {
    fn register(authority: &Arc<super::restart_authority::Authority>) -> Arc<Self> {
        let key = authority_key(authority);
        let tracker = Arc::new(Self {
            key: Some(key.clone()),
            state: Mutex::default(),
            #[cfg(test)]
            hooks: Mutex::default(),
        });
        let mut registry = earlier_survivor_registry()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        registry.retain(|_, weak| weak.strong_count() > 0);
        registry.insert(key, Arc::downgrade(&tracker));
        tracker
    }

    pub(crate) fn attach(
        authority: &Arc<super::restart_authority::Authority>,
    ) -> Option<Arc<Self>> {
        let key = authority_key(authority);
        let mut registry = earlier_survivor_registry()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let found = registry.get(&key).and_then(Weak::upgrade);
        registry.retain(|_, weak| weak.strong_count() > 0);
        found
    }

    pub(crate) fn replace_inventory(&self, cases: impl IntoIterator<Item = EarlierCase>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cases = cases
            .into_iter()
            .map(|case| (case.run.clone(), case))
            .collect();
        state.entered_writes.clear();
    }

    pub(crate) fn retain_runs(&self, standing: &BTreeSet<String>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cases.retain(|run, _| standing.contains(run));
        state.entered_writes.retain(|run| standing.contains(run));
    }

    pub(crate) fn sync_standing(&self, standing: impl IntoIterator<Item = EarlierCase>) {
        let standing: Vec<EarlierCase> = standing.into_iter().collect();
        let live: BTreeSet<&str> = standing.iter().map(|case| case.run.as_str()).collect();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cases.retain(|run, _| live.contains(run.as_str()));
        state
            .entered_writes
            .retain(|run| live.contains(run.as_str()));
        for case in standing {
            state.entered_writes.remove(&case.run);
            state.cases.insert(case.run.clone(), case);
        }
    }

    pub(crate) fn update_pid(&self, run: &str, pid: EarlierPid) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(case) = state.cases.get_mut(run) {
            case.pid = pid;
        }
    }

    pub(crate) fn mark_write_entered(&self, run: &str) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entered_writes
            .insert(run.to_owned());
    }

    pub(crate) fn mark_settled(&self, run: &str) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cases.remove(run);
        state.entered_writes.remove(run);
    }

    #[cfg(test)]
    fn set_refresh_pause(&self, pause: oneshot::Receiver<()>) {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refresh_pause = Some(pause);
    }

    #[cfg(test)]
    fn take_refresh_pause(&self) -> Option<oneshot::Receiver<()>> {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refresh_pause
            .take()
    }

    #[cfg(test)]
    fn set_on_settlement_write(
        &self,
        hook: impl Fn(&str, SettlementWritePhase) + Send + Sync + 'static,
    ) {
        self.hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .on_settlement_write = Some(Arc::new(hook));
    }

    #[cfg(test)]
    pub(crate) fn pause_settlement_write(&self, run: &str, phase: SettlementWritePhase) {
        let hook = self
            .hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .on_settlement_write
            .clone();
        if let Some(hook) = hook {
            hook(run, phase);
        }
    }

    fn has_unreported_cases(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cases.keys().any(|run| !state.reported.contains(run))
    }

    async fn read_pid(
        view: &dyn ReadSnapshot,
        run_id: &str,
        prior: Option<EarlierPid>,
    ) -> EarlierPid {
        match view.get(EntityKind::Run, run_id).await {
            Ok(Some(Record {
                entity: Entity::Run(run),
                ..
            })) => EarlierPid::from_run(&run),
            Ok(_) => EarlierPid::Unavailable,
            Err(_) => prior.unwrap_or(EarlierPid::Unavailable),
        }
    }

    /// Bound coordinators report from live inventory. Unbound coordinators can
    /// report a case supplied directly by reconciliation.
    pub(crate) fn report_reconciled(&self, case: &EarlierCase, reason: &'static str) {
        self.report_case(
            &case.run,
            self.key.is_none().then_some(case),
            reason,
            reason,
        );
    }

    fn report_case(
        &self,
        run: &str,
        unbound_case: Option<&EarlierCase>,
        open_reason: &'static str,
        uncertain_reason: &'static str,
    ) {
        // Hold the inventory lock through emission so settlement, entry and
        // another reporter cannot invalidate the notice after classification.
        // No storage is accessed under this lock.
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.reported.contains(run) {
            return;
        }
        let Some(case) = state.cases.get(run).or(unbound_case) else {
            return;
        };
        if state.entered_writes.contains(run) {
            let reason = uncertain_reason;
            tracing::warn!(
                run = %case.run,
                task = %case.task,
                pid = %case.pid.as_text(),
                outcome = "uncertain",
                reason,
                "daemon stop entered a settlement write for an earlier generation's survivor whose outcome is uncertain (neither confirmed open nor confirmed settled); if its lease remains at restart, R41 rechecks identity (a matching live survivor remains leased; if the process is gone, R41 closes the run and cancels the still-owned task for operator retry)"
            );
        } else {
            let reason = open_reason;
            tracing::warn!(
                run = %case.run,
                task = %case.task,
                pid = %case.pid.as_text(),
                outcome = "open",
                reason,
                "daemon stop left an earlier generation's lease in place; restart rechecks identity under R41 (a matching live survivor remains leased; if the process is gone, R41 closes the run and cancels the still-owned task with no automatic retry and operator retry only)"
            );
        }
        state.reported.insert(run.to_owned());
    }

    async fn refresh_snapshot(
        &self,
        storage: &SqliteStorage,
        caller: &Caller,
    ) -> orch_core::store::Result<Vec<EarlierCase>> {
        let tracked: BTreeMap<String, EarlierCase> = {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.cases.clone()
        };
        if tracked.is_empty() {
            return Ok(Vec::new());
        }
        #[cfg(test)]
        let pause = self.take_refresh_pause();
        let view = storage.read(caller.clone()).await?;
        #[cfg(test)]
        if let Some(pause) = pause {
            let _ = pause.await;
        }
        let leases = view.read_leases().await?;
        let mut standing = Vec::new();
        for lease in leases {
            let Some(cached) = tracked.get(&lease.run) else {
                continue;
            };
            let pid = Self::read_pid(view.as_ref(), &lease.run, Some(cached.pid)).await;
            standing.push(EarlierCase {
                run: lease.run,
                task: lease.task,
                pid,
            });
        }
        Ok(standing)
    }

    fn reconcile_post_writer_snapshot(&self, standing: Vec<EarlierCase>) {
        let live: BTreeSet<&str> = standing.iter().map(|case| case.run.as_str()).collect();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cases.retain(|run, _| live.contains(run.as_str()));
        state
            .entered_writes
            .retain(|run| live.contains(run.as_str()));
        for case in standing {
            if let Some(existing) = state.cases.get_mut(&case.run) {
                existing.pid = case.pid;
            }
            // The writer has ended and this lease still stands in SQLite, so
            // any entered settlement write for this run did not commit.
            state.entered_writes.remove(&case.run);
        }
    }

    fn report_current_inventory(
        &self,
        open_reason: &'static str,
        uncertain_reason: &'static str,
        log_refresh_warning: bool,
    ) {
        let runs: Vec<String> = {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state
                .cases
                .keys()
                .filter(|run| !state.reported.contains(*run))
                .cloned()
                .collect()
        };
        if runs.is_empty() {
            return;
        }
        #[cfg(test)]
        {
            let hook = self
                .hooks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .after_collecting_report_candidates
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
        if log_refresh_warning {
            tracing::warn!(
                unreported_cases = runs.len(),
                reason = open_reason,
                "daemon stop could not refresh the earlier-lease inventory before the reporting deadline; reporting from current live inventory"
            );
        }
        for run in runs {
            self.report_case(&run, None, open_reason, uncertain_reason);
        }
    }

    /// Run after the T0 + 11 s writer cutoff (`drain_by`): bound both the
    /// writer wait (`writer_wait_by`) and the snapshot refresh (`report_by`)
    /// strictly before the 19 s stop bound, exclude settled siblings, preserve
    /// uncertainty on entered writes whose outcome is unknown, and never mark
    /// a case reported until its warning line is emitted (E777 F1-R, W2).
    async fn report_at_cutoff(
        &self,
        storage: &SqliteStorage,
        caller: &Caller,
        writer_done: oneshot::Receiver<bool>,
        writer_wait_by: tokio::time::Instant,
        report_by: tokio::time::Instant,
    ) {
        if !self.has_unreported_cases() {
            return;
        }
        let writer_ended = match tokio::time::timeout_at(writer_wait_by, writer_done).await {
            Ok(Ok(true)) => true,
            Ok(Ok(false)) | Ok(Err(_)) | Err(_) => false,
        };
        if !self.has_unreported_cases() {
            return;
        }
        if !writer_ended {
            self.report_current_inventory(
                "the native stop writer had not ended by the reporting deadline",
                "a settlement write entered the writer and its outcome is unknown at the reporting deadline",
                false,
            );
            return;
        }
        match tokio::time::timeout_at(report_by, self.refresh_snapshot(storage, caller)).await {
            Ok(Ok(standing)) => {
                self.reconcile_post_writer_snapshot(standing);
                self.report_current_inventory(
                    "the survivor exit was not confirmed before the writer cutoff",
                    "a settlement write was entered and its outcome is unknown at the writer cutoff",
                    false,
                );
            }
            Ok(Err(_)) => {
                self.report_current_inventory(
                    "the earlier-lease inventory could not be read at the writer cutoff",
                    "a settlement write was entered and the cutoff inventory read failed before its outcome could be confirmed",
                    true,
                );
            }
            Err(_) => {
                self.report_current_inventory(
                    "the earlier-lease inventory read remained pending at the reporting deadline",
                    "a settlement write was entered and the cutoff inventory read remained pending at the reporting deadline",
                    true,
                );
            }
        }
    }

    /// Synchronous fallback if the 19 s stop bound fires before cutoff
    /// reporting emitted every case: still name every unreported open or
    /// uncertain survivor from the live inventory before returning the
    /// incomplete stop error.
    fn report_at_bound(&self) {
        self.report_current_inventory(
            "the native stop reached its bound before survivor reconciliation finished",
            "a settlement write was entered and the native stop reached its bound before its outcome was confirmed",
            false,
        );
    }
}

/// What a stop has reached, so that an answer at its bound can name it.
#[derive(Default)]
struct StopProgress {
    step: std::sync::Mutex<&'static str>,
    /// What the drain reported, once it has.
    settled: std::sync::OnceLock<NativeShutdown>,
    storage: std::sync::OnceLock<Weak<SqliteStorage>>,
    /// Live earlier-generation survivors handed from startup, for bound
    /// fallback reporting. Absent when startup was parked or has not finished.
    survivors: std::sync::OnceLock<Arc<EarlierSurvivors>>,
    /// Deduplicates the parked/missing-inventory notice (E777 W3).
    inventory_unavailable_reported: AtomicBool,
    /// Unrecorded or still-open runs reported before `STOP_BOUND` so an
    /// incomplete answer at the bound still names them (E846 b, W-6).
    unrecorded_runs: std::sync::Mutex<BTreeSet<String>>,
    /// First cause associated with `unrecorded_runs`.
    unrecorded_cause: std::sync::Mutex<Option<String>>,
    /// Told how each part ends, for a caller that asked.
    report: Option<StopReporter>,
}

impl StopProgress {
    fn reached(&self, step: &'static str) {
        *self.step.lock().expect("native stop step") = step;
    }

    fn note_unrecorded(
        &self,
        runs: impl IntoIterator<Item = String>,
        cause: Option<&str>,
    ) -> Vec<String> {
        let mut recorded = self
            .unrecorded_runs
            .lock()
            .expect("native stop unrecorded runs");
        let new = runs
            .into_iter()
            .filter(|run| recorded.insert(run.clone()))
            .collect();
        if let Some(cause) = cause {
            let mut slot = self
                .unrecorded_cause
                .lock()
                .expect("native stop unrecorded cause");
            if slot.is_none() {
                *slot = Some(cause.to_owned());
            }
        }
        new
    }

    fn format_unrecorded(&self) -> Option<String> {
        let runs = self
            .unrecorded_runs
            .lock()
            .expect("native stop unrecorded runs");
        if runs.is_empty() {
            return None;
        }
        let total = runs.len();
        let listed = runs
            .iter()
            .take(20)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        let cause = self
            .unrecorded_cause
            .lock()
            .expect("native stop unrecorded cause");
        match cause.as_deref() {
            Some(cause) if total > 20 => Some(format!(
                "unrecorded run output ({total} runs, first 20: {listed}): {cause}"
            )),
            Some(cause) => Some(format!(
                "unrecorded run output ({total} runs: {listed}): {cause}"
            )),
            None if total > 20 => Some(format!(
                "unrecorded run output ({total} runs, first 20: {listed})"
            )),
            None => Some(format!("unrecorded run output ({total} runs: {listed})")),
        }
    }

    /// Report once that startup supplied no earlier-survivor inventory
    /// (E777 W3): never imply that all earlier survivors were identified.
    fn report_inventory_unavailable(&self, reason: &'static str) {
        if self
            .inventory_unavailable_reported
            .swap(true, Ordering::AcqRel)
        {
            return;
        }
        tracing::warn!(
            reason,
            "daemon stop has no earlier-survivor inventory because startup supplied none (inventory unavailable); leaving the stop unclean without implying all earlier survivors were identified"
        );
    }

    /// The answer at the bound: not finished, and what the stop still waits for.
    fn incomplete(&self) -> NativeStopError {
        match self.survivors.get() {
            Some(survivors) => survivors.report_at_bound(),
            None => self.report_inventory_unavailable(
                "the native stop reached its bound before startup supplied an earlier-survivor inventory",
            ),
        }
        let step = *self.step.lock().expect("native stop step");
        let copy = self
            .storage
            .get()
            .and_then(Weak::upgrade)
            .and_then(|storage| storage.pending_copy());
        let (operation, operation_step) = copy.unzip();
        tracing::warn!(
            step,
            operation,
            operation_step,
            "the native stop is not finished at its bound; unsettled work keeps the data directory"
        );
        let mut waiting = step.to_owned();
        if let Some((operation, operation_step)) = copy {
            waiting = format!("{waiting} ({operation}: {operation_step})");
        }
        let mut storage = format!("stop incomplete at its bound, still waiting for {waiting}");
        if let Some(unrecorded) = self.format_unrecorded() {
            storage.push_str("; ");
            storage.push_str(&unrecorded);
        }
        NativeStopError {
            settled: self.settled.get().cloned(),
            storage: Some(storage),
            directory_free: false,
        }
    }
}

/// Answer for `settlement` no later than `bound` (R139). Past it the stop is not
/// finished: the settlement runs on, detached and never aborted, and keeps what
/// it holds, the data directory lock among it, until it settles or the process
/// ends.
async fn bounded_stop(
    settlement: impl Future<Output = std::result::Result<NativeShutdown, NativeStopError>>
    + Send
    + 'static,
    progress: Arc<StopProgress>,
    bound: tokio::time::Instant,
) -> std::result::Result<NativeShutdown, NativeStopError> {
    match tokio::time::timeout_at(bound, tokio::spawn(settlement.with_current_subscriber())).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) => Err(NativeStopError::driver_lost()),
        Err(_) => Err(progress.incomplete()),
    }
}

/// The stop's share of the data directory, and where its caller wants it sent.
/// Without a caller to send it to, dropping the share releases it. With one, the
/// share is sent however the stop ends, a panic included, so that the lock
/// stays until that caller lets go as well.
struct StopDirectory {
    data: Option<Arc<DataDir>>,
    give_back: Option<oneshot::Sender<Arc<DataDir>>>,
}

impl StopDirectory {
    /// Ends the share: whether no other owner was found.
    fn end(mut self) -> bool {
        let Some(data) = self.data.take() else {
            return false;
        };
        let (data, alone) = match Arc::try_unwrap(data) {
            Ok(data) => (Arc::new(data), true),
            Err(shared) => (shared, false),
        };
        self.data = Some(data);
        alone
    }
}

impl Drop for StopDirectory {
    fn drop(&mut self) {
        if let (Some(data), Some(give_back)) = (self.data.take(), self.give_back.take()) {
            // A receiver that is gone drops it here, which releases it.
            let _ = give_back.send(data);
        }
    }
}

/// A receipt for the owned native stop. Dropping it leaves the stop running.
#[must_use]
pub struct NativeStop {
    driver: JoinHandle<std::result::Result<NativeShutdown, NativeStopError>>,
    outcome: Option<std::result::Result<NativeShutdown, NativeStopError>>,
}

impl NativeStop {
    fn start(
        settlement: impl Future<Output = std::result::Result<NativeShutdown, NativeStopError>>
        + Send
        + 'static,
        progress: Arc<StopProgress>,
        admitted: tokio::time::Instant,
    ) -> Self {
        Self {
            driver: tokio::spawn(
                bounded_stop(settlement, progress, admitted + STOP_BOUND).with_current_subscriber(),
            ),
            outcome: None,
        }
    }

    /// Wait for settlement, worker joins and directory release or return, or
    /// for the stop's bound. An interrupted wait can be retried. Every
    /// completed wait returns the same outcome.
    pub async fn wait(&mut self) -> &std::result::Result<NativeShutdown, NativeStopError> {
        if self.outcome.is_none() {
            self.outcome = Some(
                (&mut self.driver)
                    .await
                    .unwrap_or_else(|_| Err(NativeStopError::driver_lost())),
            );
        }
        self.outcome.as_ref().expect("joined stop outcome")
    }
}
pub use crate::orchestrator::lifecycle_v2::assembly::{
    Completion as NativeCompletion, Error as NativeDispatchError, Job as NativeJob,
    Request as NativeDispatch,
};
pub use crate::orchestrator::lifecycle_v2::outbound::{
    Dispatched as NativeRemoteOutcome, Error as NativeRemoteError, Request as NativeRemoteDispatch,
};
pub use native_facade::NativeFacade;

/// The inactive native runtime as one shared owner. It is kept separate from
/// [`FullEngine`](super::FullEngine) and its active file orchestrator: nothing
/// here binds a socket, starts a link or calls file-daemon dispatch. A peer
/// transport, if any, is prepared by the caller from [`Self::owner`] and is
/// shut down before this owner.
pub struct NativeRuntime {
    inner: Arc<Inactive>,
    retained_drain: tokio::sync::Mutex<Option<JoinHandle<Report>>>,
}

fn same_peer_event(
    incoming: orch_core::store::events::SequencedEvent,
    stored: &orch_core::store::events::SequencedEvent,
) -> bool {
    &*orch_infra::sqlite::MaskedEvent::mask(incoming) == stored
}

/// One hold of [`NativeRuntime::arm_joined_cuts`]: arrival and release.
#[cfg(feature = "joined-cut-barrier")]
type JoinedCut = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

impl NativeRuntime {
    /// Test support for #1591 (E925), absent from a normal build. Each pair
    /// handed in holds this runtime once at its point: the sender reports the
    /// arrival and the receiver is the release. Arm before dispatch starts.
    #[cfg(feature = "joined-cut-barrier")]
    #[doc(hidden)]
    pub fn arm_joined_cuts(
        &self,
        before_merge_warning: Option<JoinedCut>,
        before_merge_git: Option<JoinedCut>,
        before_cancel_gate: Option<JoinedCut>,
    ) {
        self.inner.lifecycle.arm_joined_cuts(
            before_merge_warning,
            before_merge_git,
            before_cancel_gate,
        );
    }

    /// Start this recovered runtime's single maintenance owner. The composer
    /// supplies the disk probe and calls this before publishing READY.
    pub async fn start_maintenance(&self, disk: Arc<dyn DiskProbe>) -> Result<()> {
        self.inner.start_timers(disk).await
    }

    /// Install one paired disk check before publishing either launch route.
    /// Until it succeeds on a runtime that serves the saved switch, a fresh
    /// [`Self::dispatch_remote`] start answers blocked, `not_installed`.
    pub fn install_launches(
        &self,
        disk: Arc<dyn DiskProbe>,
    ) -> std::result::Result<(), LaunchError> {
        self.joined_request_handle().install_launches(disk)
    }

    /// Normal compiled construction. The caller already holds the exact
    /// exclusive data directory, and `image` is an installed absolute
    /// bootstrap image; there is no PATH discovery.
    pub async fn build(
        project_root: PathBuf,
        data: Arc<DataDir>,
        caller: Caller,
        image: PathBuf,
        environment: EnvSnapshot,
        seams: super::EngineSeams,
    ) -> Result<Self> {
        build_inactive_sqlite(project_root, data, caller, image, environment, seams)
            .await
            .and_then(Self::served)
    }

    /// As [`Self::build`], with one check the start has to pass before it
    /// recovers anything. `check` runs once, after storage is open and before
    /// the new restart session, and is lent the served project's recorded
    /// import (`None` is a database no import wrote). An error from it, or a
    /// record that cannot be read, refuses the start: storage is closed and the
    /// error returned, with no session begun and nothing recovered.
    ///
    /// A refusal does not promise an unchanged database: opening it may already
    /// have migrated it.
    pub async fn build_checked<C, F>(
        project_root: PathBuf,
        data: Arc<DataDir>,
        caller: Caller,
        image: PathBuf,
        environment: EnvSnapshot,
        seams: super::EngineSeams,
        check: C,
    ) -> Result<Self>
    where
        C: FnOnce(start_check::RecordedImport) -> F + Send + 'static,
        F: Future<Output = Result<()>> + Send + 'static,
    {
        Self::build_checked_with_events(
            project_root,
            data,
            caller,
            image,
            environment,
            seams,
            Arc::default(),
            check,
        )
        .await
    }

    /// Build with the daemon's initialized event bus so its observers can see
    /// diagnostics emitted during recovery as well as during later operations.
    #[allow(
        clippy::too_many_arguments,
        reason = "composition supplies the startup observers alongside the checked build inputs"
    )]
    pub async fn build_checked_with_events<C, F>(
        project_root: PathBuf,
        data: Arc<DataDir>,
        caller: Caller,
        image: PathBuf,
        environment: EnvSnapshot,
        seams: super::EngineSeams,
        events: Arc<EventBus>,
        check: C,
    ) -> Result<Self>
    where
        C: FnOnce(start_check::RecordedImport) -> F + Send + 'static,
        F: Future<Output = Result<()>> + Send + 'static,
    {
        build_gated(
            project_root,
            data,
            caller,
            image,
            environment,
            seams,
            events,
            ElapsedSeam::default(),
            BuildCheck::Legacy(Box::new(|imported| Box::pin(check(imported)))),
            None,
            #[cfg(test)]
            TestSeam::default(),
            #[cfg(test)]
            None,
        )
        .await
        .and_then(Self::served)
    }

    /// Verify project binding and import barrier on a stopped, locked data
    /// directory via bounded read-only access BEFORE database creation, backup,
    /// writable open or migration (SR-2). Writes nothing.
    #[doc(hidden)]
    pub fn check_start_binding(data: &DataDir, caller: &Caller) -> Result<()> {
        start_check::require_binding_before_open(data, caller)
    }

    /// Format the unfinished-import refusal text for `project` once an
    /// authorized destination has been verified read-only under locks.
    #[doc(hidden)]
    pub fn unfinished_import_refusal(project: &str) -> String {
        start_check::unfinished_import(project)
    }

    /// Inactive Slice 5 draft. Check the recorded import and project binding
    /// before recovery, and build from the same settings the joined runtime reads.
    /// The composer still owns dispatch settlement and the stop boundary.
    #[doc(hidden)]
    #[allow(
        clippy::too_many_arguments,
        reason = "composition supplies the startup observers alongside the checked build inputs"
    )]
    pub async fn build_draft_checked<C, F>(
        project_root: PathBuf,
        data: Arc<DataDir>,
        caller: Caller,
        image: PathBuf,
        environment: EnvSnapshot,
        seams: super::EngineSeams,
        events: Arc<EventBus>,
        peer_name: Option<String>,
        check: C,
    ) -> Result<Self>
    where
        C: FnOnce(Arc<SqliteStorage>, start_check::RecordedImport) -> F + Send + 'static,
        F: Future<Output = Result<()>> + Send + 'static,
    {
        build_gated(
            project_root,
            data,
            caller,
            image,
            environment,
            seams,
            events,
            ElapsedSeam::default(),
            BuildCheck::Draft(Box::new(|storage, imported| {
                Box::pin(check(storage, imported))
            })),
            peer_name,
            #[cfg(test)]
            TestSeam::default(),
            #[cfg(test)]
            None,
        )
        .await
        .and_then(Self::served)
    }

    /// The served form of a composed runtime: its dispatch, local and remote,
    /// asks the saved dispatch state (R44) and retains one SQLite event custody
    /// owner (W-1).
    fn served(mut inner: Inactive) -> Result<Self> {
        let switch =
            saved_dispatch::bind(&inner.storage, inner.caller.clone()).map_err(store_error)?;
        inner.lifecycle.ask_switch(Arc::new(switch));
        inner.install_event_custody()?;
        Ok(Self {
            inner: Arc::new(inner),
            retained_drain: Default::default(),
        })
    }

    /// The inactive integration seam. Composition owns the book and supplies
    /// the attested scheduler facts and its startup decision. It returns once
    /// the start's own save has ended, or at the cut of a stop.
    #[allow(dead_code, reason = "inactive until the joined composer is admitted")]
    async fn served_with_switch(
        mut inner: Inactive,
        controls: Arc<crate::joined_controls::Controls>,
        policy: crate::scheduler::stored::AdmissionPolicy,
        initial: Setting,
        choice: switch_writer::StartChoice,
    ) -> std::result::Result<Self, ServeFailure> {
        let (installed, _) = inner
            .install_switch(
                controls,
                policy,
                initial,
                choice,
                switch_writer::Activation::Standalone,
                None,
            )
            .await
            .map_err(ServeFailure::Failed)?;
        let writer = match installed {
            switch_writer::Installed::Serving(writer) => writer,
            // A standalone build answers an unknown effect with its error.
            switch_writer::Installed::Failed(error)
            | switch_writer::Installed::Undecided(_, error) => {
                return Err(ServeFailure::Failed(error));
            }
            switch_writer::Installed::Outstanding(save) => {
                return Err(ServeFailure::Outstanding {
                    runtime: Box::new(inner),
                    save,
                });
            }
        };
        assert!(inner.switch.set(writer).is_ok(), "a runtime is served once");
        inner
            .install_event_custody()
            .map_err(|error| ServeFailure::Failed(StoreError::Backend(error)))?;
        Ok(Self {
            inner: Arc::new(inner),
            retained_drain: Default::default(),
        })
    }

    /// The one owner arc that supplies both peer ports to the transport.
    pub fn owner(&self) -> Arc<native_facade::NativeFacade> {
        self.inner.facade.clone()
    }

    #[cfg(test)]
    pub(crate) fn over(inner: Inactive) -> Self {
        Self {
            inner: Arc::new(inner),
            retained_drain: Default::default(),
        }
    }

    fn request_owner(&self) -> RequestOwner {
        RequestOwner {
            gate: self.inner.requests.clone(),
            owner: Arc::downgrade(&self.inner),
            #[cfg(test)]
            upgrades: Default::default(),
        }
    }

    fn admit_request<T>(
        &self,
        caller: Caller,
        begin: impl FnOnce(&Inactive, Caller) -> T,
    ) -> std::result::Result<T, NativeReadError> {
        if caller.project != self.inner.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        self.request_owner().admit(|owner| begin(owner, caller))
    }

    /// Admit one database status read for the local owner of the served project.
    /// The runtime owns the read even if the response future is dropped.
    pub fn db_status(
        &self,
        caller: Caller,
        origin: Origin,
    ) -> impl Future<Output = std::result::Result<DbStatus, DbStatusError>> + Send + use<> {
        let read =
            if origin != Origin::Local || !matches!(caller.principal, Principal::Owner { .. }) {
                Err(DbStatusError::NotPermitted)
            } else {
                self.admit_request(caller, |owner, caller| {
                    let storage = owner.storage.clone();
                    owner.start_read(async move {
                        db_status::execute(storage.as_ref(), caller, origin, |caller| async {
                            let facts = storage.database_status(caller).await?;
                            Ok(DatabaseFacts {
                                tasks: facts.tasks,
                                schema_version: facts.schema_version,
                                journal_mode: facts.journal_mode,
                                writer_sync: match facts.writer_sync {
                                    Synchronous::Normal => SyncMode::Normal,
                                    Synchronous::Full => SyncMode::Full,
                                },
                            })
                        })
                        .await
                    })
                })
                .map_err(|error| match error {
                    NativeReadError::NotPermitted => DbStatusError::NotPermitted,
                    NativeReadError::Stopping => {
                        StoreError::Backend(Error::other(error.to_string())).into()
                    }
                    NativeReadError::Store(error) => error.into(),
                })
            };
        async move {
            read?
                .await
                .map_err(|_| StoreError::Backend(Error::other("native status read lost")))?
        }
    }

    /// Subscribe from now on behalf of an already authorized caller. Another
    /// project is refused, and a sealed runtime cannot admit a follower.
    pub fn follow_events(
        &self,
        caller: &Caller,
    ) -> std::result::Result<NativeEvents, NativeReadError> {
        if caller.project != self.inner.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        let events = self.inner.events.subscribe();
        if self.inner.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        Ok(NativeEvents {
            events,
            work: self.inner.work.clone(),
        })
    }

    /// The last scheduler tick this owner recorded, or `None` before its first.
    /// From memory: no snapshot is opened. The caller is already authorized; as
    /// for [`Self::follow_events`], this checks its project and that the runtime
    /// is not sealed.
    pub fn last_tick(
        &self,
        caller: &Caller,
    ) -> std::result::Result<Option<TickSample>, NativeReadError> {
        if caller.project != self.inner.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        let sample = self
            .inner
            .last_tick
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if self.inner.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        Ok(sample)
    }

    /// Check runtime admission before the inactive doctor route runs probes.
    /// The transport has already authorized the caller, including callers that
    /// may run probes but cannot see storage health.
    pub fn admit_health_read(&self, caller: &Caller) -> std::result::Result<(), NativeReadError> {
        if caller.project != self.inner.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        self.request_owner().admit(|_| ())
    }

    /// The inactive protocol 3 health object. Only the owner's CLI session may
    /// receive it, as decided by the daemon.
    pub async fn health_report(
        &self,
        caller: &Caller,
    ) -> std::result::Result<serde_json::Value, NativeReadError> {
        Ok(self.health(caller).await?.report())
    }

    /// Sample the served project's storage health without opening a snapshot or
    /// taking the writer. The caller is already authorized by the transport.
    pub(crate) fn health(
        &self,
        caller: &Caller,
    ) -> impl Future<Output = std::result::Result<StorageHealth, NativeReadError>> + Send + use<>
    {
        let sample = self.admit_request(caller.clone(), |owner, _| {
            let lifecycle = owner.lifecycle.clone();
            let storage = owner.storage.clone();
            let backup_failure = owner.backup_failure.clone();
            let requests = owner.requests.clone();
            let work = owner.work.clone();
            owner.start_read(async move {
                let finishes = health::bounded_finishes(lifecycle.finish_report()).await;
                let state = storage.failure_state();
                let backup = backup_failure
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
                    .map(|sample| ToolFailure {
                        at_ms: sample.at_ms,
                        code: health::ToolCode::Backup(sample.code),
                    });
                let sample = StorageHealth {
                    writer: state.failure().map(latched_health),
                    pooled_read_failures: health::reported_streak(state.pool_failure_streak()),
                    checkpoint: None,
                    finishes,
                    last_tool_failure: ToolFailures {
                        backup,
                        export: None,
                        query: None,
                    },
                };
                if requests.is_closed() || work.is_sealed() {
                    return Err(NativeReadError::Stopping);
                }
                Ok(sample)
            })
        });
        write::settle(sample, "native health read lost")
    }

    /// Lend one snapshot of the served project, opened for `caller`, to `work`,
    /// and return what it owns. The caller is already authorized: this checks
    /// only that it names the served project and that the runtime is not sealed.
    ///
    /// The runtime owns the read even if the response future is dropped, and
    /// drops the snapshot before it replies. `work` must await nothing but that
    /// snapshot: stop interrupts the snapshot's reads and then waits for `work`.
    ///
    /// The snapshot cannot be kept past the work:
    ///
    /// ```compile_fail
    /// use orch_core::store::Caller;
    /// use orch_engine::container::NativeRuntime;
    ///
    /// fn keep(runtime: &NativeRuntime, caller: Caller) {
    ///     drop(runtime.read(caller, |snapshot| Box::pin(async move { snapshot })));
    /// }
    /// ```
    ///
    /// What the work copies out of it can:
    ///
    /// ```no_run
    /// use orch_core::store::Caller;
    /// use orch_engine::container::NativeRuntime;
    ///
    /// fn keep(runtime: &NativeRuntime, caller: Caller) {
    ///     drop(runtime.read(caller, |snapshot| {
    ///         Box::pin(async move { snapshot.caller().project.clone() })
    ///     }));
    /// }
    /// ```
    pub fn read<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = std::result::Result<T, NativeReadError>> + Send + use<T, W>
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        self.admit_read(caller, |storage, caller| async move {
            let snapshot = storage.read(caller).await?;
            let value = work(snapshot.as_ref()).await;
            // A slow receiver must not keep a reader slot.
            drop(snapshot);
            Ok(value)
        })
    }

    /// [`Self::read`] with every claim the lent snapshot holds, for a state
    /// view. Its rules are those of `read`; where a claim was sent is named for
    /// display only and permits nothing.
    pub fn read_active<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = std::result::Result<T, NativeReadError>> + Send + use<T, W>
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T>
            + Send
            + 'static,
    {
        self.read_active_at_pin(caller, std::future::ready(Ok(())), work)
    }

    fn read_active_at_pin<T, W, A>(
        &self,
        caller: Caller,
        after_pin: A,
        work: W,
    ) -> impl Future<Output = std::result::Result<T, NativeReadError>> + Send + use<T, W, A>
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T>
            + Send
            + 'static,
        A: Future<Output = std::result::Result<(), StoreError>> + Send + 'static,
    {
        self.admit_read(caller, |storage, caller| async move {
            let (snapshot, claims) = storage.read_with_activity_at_pin(caller, after_pin).await?;
            let value = work(snapshot.as_ref(), claims).await;
            // A slow receiver must not keep a reader slot.
            drop(snapshot);
            Ok(value)
        })
    }

    /// [`Self::read`] for the bootstrap snapshot: the value is withheld until
    /// that snapshot's own reader has ended its transaction and returned its
    /// connection to the pool, so what the caller reads next cannot overlap it.
    /// A retirement that fails after the work succeeded is a failed read. The
    /// shared pool stays open, and the runtime owns the wait even if the reply
    /// future is dropped.
    pub fn read_retired<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = std::result::Result<T, NativeReadError>> + Send + use<T, W>
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        self.admit_read(caller, |storage, caller| async move {
            let bootstrap = storage.read_bootstrap(caller).await?;
            let value = work(bootstrap.snapshot()).await;
            bootstrap.retire().await?;
            Ok(value)
        })
    }

    /// A non-owning request handle onto this runtime for one operation: see
    /// [`JoinedRequestHandle`]. Nothing in production calls it.
    pub fn joined_request_handle(&self) -> JoinedRequestHandle {
        JoinedRequestHandle::new(self.request_owner())
    }

    /// The dormant joined host's removal of a peer. The closure holds only the
    /// request handle and leaves the runtime's Stop in charge of admission.
    pub fn joined_peer_removal(
        &self,
    ) -> impl Fn(Caller, String, bool, RegistryEdit) -> PeerRemovalReply + Send + Sync + use<> {
        let handle = self.joined_request_handle();
        move |caller, alias, assume_stopped, edit| {
            Box::pin(handle.remove_remote(caller, alias, assume_stopped, edit))
        }
    }

    /// The dormant joined host's note of each peer it adds, which a removal
    /// needs to tell a new registration from the one it selected. It holds the
    /// alias table alone, so an add that outlives Stop still notes it.
    pub fn joined_peer_registration(&self) -> impl Fn() -> RegistrationNote + Send + Sync + use<> {
        let aliases = self.inner.peer.aliases.clone();
        move || {
            let aliases = aliases.clone();
            Box::new(move |config: &orch_domain::RemoteConfig| aliases.added(config))
        }
    }

    /// Read the daemon-wide saved switch for an already admitted caller of the
    /// served project. Storage restricts the switch to the runtime's own caller.
    /// This entry supplies only the saved value; the daemon decides whether it
    /// still owns dispatch and is running.
    pub fn saved_dispatch(
        &self,
        caller: &Caller,
    ) -> impl Future<Output = std::result::Result<Option<bool>, NativeReadError>> + Send + use<>
    {
        let owner = self.inner.caller.clone();
        self.admit_read(caller.clone(), move |storage, _| async move {
            storage.saved_dispatch(owner)?.load().await
        })
    }

    /// [`Self::read`] for one Team page, whose reply bytes are reserved before
    /// any row is loaded, which a lent snapshot cannot do. `prepare` builds the
    /// reply from the page, or asks for a smaller one. The permit that comes
    /// back holds the reservation for as long as the caller keeps it, and holds
    /// no snapshot. Stop interrupts the page's reads and then waits for
    /// `prepare`.
    pub fn read_team_page<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        prepare: P,
    ) -> impl Future<Output = std::result::Result<(T, OwnedSemaphorePermit), NativeReadError>>
    + Send
    + use<T, P>
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        self.read_team_page_at_pin(caller, page, std::future::ready(Ok(())), prepare)
    }

    fn read_team_page_at_pin<T, P, A>(
        &self,
        caller: Caller,
        page: PageRequest,
        after_pin: A,
        prepare: P,
    ) -> impl Future<Output = std::result::Result<(T, OwnedSemaphorePermit), NativeReadError>>
    + Send
    + use<T, P, A>
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
        A: Future<Output = std::result::Result<(), StoreError>> + Send + 'static,
    {
        self.admit_read(caller, |storage, caller| async move {
            storage
                .read_team_page_at_pin(caller, page, after_pin, prepare)
                .await
        })
    }

    /// Return the run's events from one snapshot, bounded before payload reads
    /// and again during encoding. Dropping the reply future abandons the read.
    pub fn read_event_array(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
    ) -> impl Future<Output = std::result::Result<Option<Vec<u8>>, NativeReadError>> + Send + use<>
    {
        self.read_event_array_at_pin(caller, run, last, max_bytes, std::future::ready(Ok(())))
    }

    fn read_event_array_at_pin<A>(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
        after_pin: A,
    ) -> impl Future<Output = std::result::Result<Option<Vec<u8>>, NativeReadError>> + Send + use<A>
    where
        A: Future<Output = std::result::Result<(), StoreError>> + Send + 'static,
    {
        let abandoned = tokio_util::sync::CancellationToken::new();
        let abandon_on_drop = abandoned.clone().drop_guard();
        let read = self.admit_read(caller, move |storage, caller| async move {
            tokio::select! {
                biased;
                () = abandoned.cancelled() => Err(StoreError::Backend(Error::other("event read abandoned"))),
                result = storage.read_event_array_at_pin(caller, &run, last, max_bytes, after_pin) => result,
            }
        });
        async move {
            let _abandon_on_drop = abandon_on_drop;
            read.await
        }
    }

    /// Remove the served project's peer `alias` by running `edit` once, unless
    /// a run tied to it has no confirmed end or one is being started on it. See
    /// [`RemoveAnswer`]. The runtime owns the removal once it is admitted, even
    /// if the reply is dropped.
    pub fn remove_remote(
        &self,
        caller: Caller,
        alias: String,
        assume_stopped: bool,
        edit: RegistryEdit,
    ) -> impl Future<Output = std::result::Result<RemoveAnswer, NativeReadError>> + Send + use<>
    {
        let admitted = if matches!(caller.principal, Principal::Owner { .. }) {
            self.admit_request(caller, |owner, _| {
                let facade = owner.facade.clone();
                let reread: Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync> =
                    Arc::new(move || {
                        let facade = facade.clone();
                        Box::pin(async move {
                            // A failed read leaves the removal unsettled.
                            if let Err(error) =
                                crate::peer_facade::PeerFacade::remotes(facade.as_ref()).await
                            {
                                tracing::debug!(%error, "Peer registry reread failed");
                            }
                        })
                    });
                owner
                    .peer
                    .remove_remote(alias, assume_stopped, owner.storage.clone(), reread, edit)
                    .map_err(|_| NativeReadError::Stopping)
            })
        } else {
            Err(NativeReadError::NotPermitted)
        };
        async move {
            match admitted??.await {
                Ok(answer) => Ok(answer),
                Err(crate::peer_facade::runtime::Error::Store(error)) => {
                    Err(NativeReadError::Store(error))
                }
                Err(_) => Err(NativeReadError::Stopping),
            }
        }
    }

    /// One backup or export at a time. Admitted work runs to its settlement
    /// even if the reply is dropped.
    pub fn back_up(
        &self,
        caller: Caller,
    ) -> impl Future<
        Output = std::result::Result<std::result::Result<String, BackupRefused>, NativeReadError>,
    > + Send
    + use<> {
        let exclusion = self.inner.deletion_exclusion.clone();
        let clock = self.inner.clock.clone();
        let failure = self.inner.backup_failure.clone();
        self.admit_read(caller, move |storage, caller| async move {
            let result = tokio::task::spawn_blocking(move || {
                storage.backup_current_generation(caller, &exclusion)
            })
            .await;
            let sample = match &result {
                Ok(Ok(_)) => Some(None),
                Ok(Err(refusal)) => BackupFailureCode::for_refusal(&refusal.why).map(Some),
                Err(_) => Some(Some(BackupFailureCode::Failed)),
            };
            if let Some(sample) = sample {
                *failure
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    sample.map(|code| BackupToolFailure {
                        at_ms: clock.now_ms(),
                        code,
                    });
            }
            result.map_err(|error| StoreError::Backend(Error::other(error.to_string())))
        })
    }

    /// Write the served project's archive to `to`, under the turn, deletion
    /// exclusion and stored generation of [`Self::back_up`]. Admitted work runs
    /// to its settlement even if the reply is dropped. `started` is given the
    /// export's notice before any copy is made.
    pub fn export_archive<S>(
        &self,
        caller: Caller,
        to: PathBuf,
        started: S,
    ) -> impl Future<
        Output = std::result::Result<
            std::result::Result<ExportReport, ExportRefused>,
            NativeReadError,
        >,
    > + Send
    + use<S>
    where
        S: FnOnce(&str) -> std::io::Result<()> + Send + 'static,
    {
        let exclusion = self.inner.deletion_exclusion.clone();
        let clock = self.inner.clock.clone();
        let failure = self.inner.export_failure.clone();
        let state_root = self.inner.state_root.clone();
        self.admit_read(caller, move |storage, caller| async move {
            let result = tokio::task::spawn_blocking(move || {
                // Measured for free space only. Until the first workspace is
                // made, its filesystem is that of `.orchestry/`.
                let workspaces = move || {
                    let state = ConfinedDir::open(&state_root).map_err(std::io::Error::other)?;
                    let made = state
                        .open_dir_if_present("workspaces")
                        .map_err(std::io::Error::other)?;
                    Ok(made.unwrap_or(state))
                };
                storage.export_current_generation(caller, &exclusion, workspaces, &to, started)
            })
            .await;
            let sample = match &result {
                Ok(Ok(_)) => Some(None),
                Ok(Err(refusal)) => ExportFailureCode::for_refusal(&refusal.why).map(Some),
                Err(_) => Some(Some(ExportFailureCode::Failed)),
            };
            if let Some(sample) = sample {
                *failure
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    sample.map(|code| ExportToolFailure {
                        at_ms: clock.now_ms(),
                        code,
                    });
            }
            result.map_err(|error| StoreError::Backend(Error::other(error.to_string())))
        })
    }

    /// Start `job` as one read of the served project that the runtime owns
    /// through settlement, unless `caller` names another project or the runtime
    /// is sealed. A refused `job` never starts.
    fn admit_read<T, J, F>(
        &self,
        caller: Caller,
        job: J,
    ) -> impl Future<Output = std::result::Result<T, NativeReadError>> + Send + use<T, J, F>
    where
        T: Send + 'static,
        J: FnOnce(Arc<SqliteStorage>, Caller) -> F + Send + 'static,
        F: Future<Output = std::result::Result<T, StoreError>> + Send + 'static,
    {
        let admitted = self.admit_request(caller, |owner, caller| {
            let storage = owner.storage.clone();
            owner.start_read(
                async move { job(storage, caller).await.map_err(NativeReadError::Store) },
            )
        });
        async move {
            admitted?
                .await
                .map_err(|_| StoreError::Backend(Error::other("native read lost")))?
        }
    }

    /// Return a scratch handle after the daemon has admitted this caller.
    pub fn open_staging(
        &self,
        caller: &Caller,
    ) -> std::result::Result<orch_infra::data_dir::staging::Staging, NativeReadError> {
        if caller.project != self.inner.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        if self.inner.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        Ok(self.inner.staging.clone())
    }

    /// Run one write for an already authorized caller of the served project.
    /// Once admitted, the work belongs to the runtime through settlement, even
    /// if the reply is dropped. The caller receives the owned writer receipt.
    pub async fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> std::result::Result<WriteAttempt, NativeReadError> {
        write::settle(self.begin_write(caller, work), "native write receipt lost").await
    }

    fn begin_write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> std::result::Result<write::Receipt<WriteAttempt>, NativeReadError> {
        self.begin_write_job(caller, |mut write| async move { write.attempt(work).await })
    }

    fn begin_write_job<F>(
        &self,
        caller: Caller,
        run: impl FnOnce(RetainedWrite) -> F + Send + 'static,
    ) -> std::result::Result<write::Receipt<WriteAttempt>, NativeReadError>
    where
        F: Future<Output = orch_core::store::Result<WriteAttempt>> + Send + 'static,
    {
        self.admit_request(caller, |owner, caller| {
            owner.writes.write_job(owner.storage.clone(), caller, run)
        })
    }

    /// Publish staged bytes outside the writer, with the runtime's deletion exclusion.
    pub async fn publish_attachments(
        &self,
        caller: Caller,
        files: Vec<(String, Vec<u8>)>,
    ) -> std::result::Result<PublishedAttachments, NativeReadError> {
        self.begin_publish_attachments(caller, files).await
    }

    fn begin_publish_attachments(
        &self,
        caller: Caller,
        files: Vec<(String, Vec<u8>)>,
    ) -> impl Future<Output = std::result::Result<PublishedAttachments, NativeReadError>> + Send + use<>
    {
        let exclusion = self.inner.deletion_exclusion.clone();
        self.admit_read(caller, move |storage, caller| async move {
            tokio::task::spawn_blocking(move || {
                storage.publish_attachments(caller, files, &exclusion)
            })
            .await
            .map_err(|_| StoreError::Backend(Error::other("attachment publication lost")))?
        })
    }

    /// [`Self::publish_attachments`] for a producer that opens its own sources
    /// one at a time: `publish` runs as one read the runtime owns through
    /// settlement, with the runtime's storage and deletion exclusion.
    pub async fn publish_sources<T, P>(
        &self,
        caller: Caller,
        publish: P,
    ) -> std::result::Result<T, NativeReadError>
    where
        T: Send + 'static,
        P: FnOnce(&SqliteStorage, Caller, &DeletionExclusion) -> T + Send + 'static,
    {
        self.begin_publish_sources(caller, publish).await
    }

    fn begin_publish_sources<T, P>(
        &self,
        caller: Caller,
        publish: P,
    ) -> impl Future<Output = std::result::Result<T, NativeReadError>> + Send + use<T, P>
    where
        T: Send + 'static,
        P: FnOnce(&SqliteStorage, Caller, &DeletionExclusion) -> T + Send + 'static,
    {
        let exclusion = self.inner.deletion_exclusion.clone();
        self.admit_read(caller, move |storage, caller| async move {
            tokio::task::spawn_blocking(move || publish(&storage, caller, &exclusion))
                .await
                .map_err(|_| StoreError::Backend(Error::other("attachment publication lost")))
        })
    }

    /// Use the retained unit to verify attachment-name availability before publication.
    pub async fn check_attachment_names(
        &self,
        caller: Caller,
        names: Vec<String>,
        work: AttachedWork,
    ) -> std::result::Result<WriteAttempt, NativeReadError> {
        let receipt = self.begin_check_names(caller, names, work);
        write::settle(receipt, "native write receipt lost").await
    }

    fn begin_check_names(
        &self,
        caller: Caller,
        names: Vec<String>,
        work: AttachedWork,
    ) -> std::result::Result<write::Receipt<WriteAttempt>, NativeReadError> {
        self.begin_write_job(caller, |mut write| async move {
            write.check_attachment_names(names, work).await
        })
    }

    /// Settle attachment registration and its task together. The owning job
    /// takes custody before a caller can drop its receipt.
    pub fn write_attached(
        &self,
        caller: Caller,
        files: PublishedAttachments,
        work: AttachedWork,
        custody: Box<dyn AttachmentCustody>,
    ) -> impl Future<Output = std::result::Result<WriteAttempt, NativeReadError>> + Send + use<'_>
    {
        // Keep the callback before custody even if never polled or refused.
        let submission = (work, custody);
        async move {
            let receipt = self.begin_write_attached(caller, files, submission);
            write::settle(receipt, "native write receipt lost").await
        }
    }

    fn begin_write_attached(
        &self,
        caller: Caller,
        files: PublishedAttachments,
        submission: (AttachedWork, Box<dyn AttachmentCustody>),
    ) -> std::result::Result<write::Receipt<WriteAttempt>, NativeReadError> {
        self.admit_request(caller, |owner, caller| {
            owner
                .writes
                .attached_job(owner.storage.clone(), caller, files, submission)
        })
    }

    /// Inactive agent.stop. Keep the exact execution and its receipt in the
    /// shutdown drain even if the session stops waiting for the answer.
    pub async fn stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> std::result::Result<WriteAttempt, NativeReadError> {
        let receipt = self.begin_stop_agent(caller, agent, work);
        write::settle(receipt, "agent stop receipt lost").await
    }

    fn begin_stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> std::result::Result<write::Receipt<WriteAttempt>, NativeReadError> {
        if !matches!(caller.principal, orch_core::store::Principal::Owner { .. })
            || agent.contains('@')
        {
            return Err(NativeReadError::NotPermitted);
        }
        self.admit_request(caller, |owner, caller| {
            owner.begin_stop_agent(caller, agent, work)
        })
    }

    /// Observe the restart debt for an owner's attention list (E376). Call it
    /// after the request is admitted and before the list is read.
    pub fn restart_debt(
        &self,
        caller: Caller,
    ) -> impl Future<Output = orch_core::store::Result<u64>> + Send + use<> {
        self.inner.restart_debt(&caller)
    }

    /// Open the retained prune pass for a caller already authorized by the
    /// daemon. The pass exposes only its two policy rows and event pruning.
    pub fn begin_event_prune(
        &self,
        caller: Caller,
    ) -> std::result::Result<EventPrunePass, NativeReadError> {
        if caller.project != self.inner.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        self.inner
            .storage
            .begin_event_prune(caller)
            .map_err(|error| match error {
                EventPruneAdmission::Stopping => NativeReadError::Stopping,
                other => NativeReadError::Store(other.into()),
            })
    }

    /// Sweep expired context for an authorized caller at its admitted time.
    /// An outer error precedes submission. An inner error means some changes
    /// may have committed and the count is diagnostic only.
    pub async fn expire_context(
        &self,
        caller: Caller,
        now: String,
    ) -> std::result::Result<(usize, Option<NativeReadError>), NativeReadError> {
        let receipt = self.admit_request(caller, |owner, caller| owner.begin_expiry(caller, now));
        write::settle_expiry(receipt).await
    }

    /// Hand the reserved peer issuer to the transport, once, before it starts.
    pub fn take_issuer(&self) -> Result<Box<dyn PeerAuthority>> {
        self.inner
            .peer
            .take_issuer()
            .map_err(|e| Error::other(e.to_string()))
    }

    /// Attach the prepared listener's read-only observation before serving requests.
    pub fn install_peer_listener(
        &self,
        listener: tokio::sync::watch::Receiver<Option<crate::peer_facade::PeerListenerSnapshot>>,
    ) -> Result<()> {
        self.inner
            .peer_listener
            .set(listener)
            .map_err(|_| Error::other("Peer listener observation is already installed"))
    }

    /// Retain every execution stream the transport recovered, in its discovery
    /// order, so this owner consumes each one through native finish. Until this
    /// succeeds the transport must not start a link.
    pub fn install_transport(
        &self,
        bridge: Arc<dyn RemoteBridge>,
        authority: Arc<dyn RemoteExecutionAuthority>,
        recovered: Vec<RemoteExecuteHandle>,
    ) -> Result<()> {
        self.inner
            .install_peer_transport(bridge, authority, recovered, None)
    }

    /// Install the prepared transport and its ordered acceptance together,
    /// before starting any links or automatic rounds.
    pub fn install_transport_with_acceptance(
        &self,
        bridge: Arc<dyn RemoteBridge>,
        authority: Arc<dyn RemoteExecutionAuthority>,
        recovered: Vec<RemoteExecuteHandle>,
        acceptance: Arc<dyn crate::joined_controls::Acceptance>,
    ) -> Result<()> {
        self.inner
            .install_peer_transport(bridge, authority, recovered, Some(acceptance))
    }

    /// Dispatch through the same stored-entity selection, claim, held launch
    /// and finish path the native owner retains. Caller loss drops only the
    /// response; shutdown still drains the admitted job.
    ///
    /// A served runtime does not start it while dispatch is off (R44): the job
    /// answers blocked, `switched_off` or `switch_unreadable`, and this start
    /// claims and writes nothing, though finishes parked by earlier runs may
    /// settle on its way. A stored receipt replays whatever the state, also one
    /// committed while this start waited for the claim gate.
    pub async fn dispatch(
        &self,
        request: NativeDispatch,
    ) -> std::result::Result<NativeJob, NativeDispatchError> {
        self.inner.lifecycle.dispatch(request).await
    }

    /// [`Self::dispatch`] asked for by an owner of the served project: it
    /// starts while dispatch is off (R44), and a saved state that cannot be
    /// read still refuses it. Nothing in production calls it.
    pub async fn dispatch_for_owner(
        &self,
        caller: &Caller,
        request: NativeDispatch,
    ) -> std::result::Result<NativeJob, NativeDispatchError> {
        self.inner
            .lifecycle
            .dispatch_for_owner(caller, request)
            .await
    }

    /// Dispatch a task to a projected remote agent (`<id>@<alias>`) through
    /// the claim that binds the request key, Run, lease and original peer
    /// reservation in one transaction, with no controller Agent row, and the
    /// one Submit that follows only a known commit. The transport must have
    /// been installed. `Submitted` reports that Submit's enqueue on the
    /// pinned link, not its delivery. For a fresh call whose outcome the caller
    /// received, nothing was queued unless that outcome is `Submitted`; `Held`
    /// means a claim committed whose Submit the transport refused, its
    /// reservation kept for recovery and never resent. An error, or an outcome
    /// the caller never received, says nothing about whether a claim exists:
    /// replay the key.
    ///
    /// A served runtime claims and sends nothing for this request while
    /// dispatch is off (R44): it answers blocked, `switched_off` or
    /// `switch_unreadable`, though finishes parked by earlier runs may settle
    /// on its way. A served switch whose paired launch installation is
    /// incomplete answers blocked, `not_installed`, for a fresh start, before
    /// any place, claim or Submit. A stored receipt replays whatever the state, also one
    /// committed while this request waited for the claim gate. Work another
    /// controller sends here is not this entry: it is stored as before,
    /// whatever the state.
    pub async fn dispatch_remote(
        &self,
        request: NativeRemoteDispatch,
    ) -> std::result::Result<NativeRemoteOutcome, NativeRemoteError> {
        self.inner.outbound.dispatch(request).await
    }

    /// `dispatch.set` (T24 7.3) for an owner of the served project: the order
    /// book's answer, with the error of this request's own save. A refusal
    /// reached no storage. Inactive: nothing in production calls it.
    #[allow(dead_code, reason = "inactive entry exercised by hosted proofs")]
    pub(crate) async fn set_dispatch(
        &self,
        caller: &Caller,
        value: Setting,
    ) -> std::result::Result<std::result::Result<switch_writer::Told, SetRefusal>, NativeReadError>
    {
        self.joined_request_handle()
            .set_dispatch(caller, value)
            .await
    }

    /// Ask the retained lifecycle to cancel a task. It continues to own reap
    /// and fenced settlement; the boolean reports acceptance, not closure.
    pub async fn cancel(&self, task: &str) -> bool {
        self.inner.lifecycle.cancel(task).await
    }

    /// Stop admission after the transport has shut down. Outstanding workspace
    /// duties are returned before waiting for the remaining drain. In that
    /// case the counts are still unpopulated and an owned task keeps draining,
    /// even if the caller drops the runtime. A later call can collect the
    /// drained result once workspace custody is settled. The caller releases
    /// its own runtime and storage handles separately.
    pub async fn shutdown(&self) -> NativeShutdown {
        let mut drain = self.retained_drain.lock().await;
        let outstanding = if drain.is_some() {
            self.inner.workspace.outstanding_duties()
        } else {
            self.inner.seal_admission();
            self.inner.requests.quiesce().await;
            self.inner.transitions.drain().await;
            self.inner.stop_workspace().await
        };
        let report = if !outstanding.is_empty() {
            drain.get_or_insert_with(|| self.inner.spawn_drain(None, None));
            Report::workspace_pending(outstanding)
        } else if let Some(task) = drain.as_mut() {
            // Await by reference so cancellation leaves the join with the owner.
            let result = task.await;
            *drain = None;
            result.expect("retained native shutdown task panicked")
        } else {
            let report = self.inner.drain_shutdown(None, None).await;
            self.inner.workspace_work.wait_idle().await;
            report
        };
        let mut shutdown = NativeShutdown::from(report);
        if shutdown.workspace_outstanding.is_empty() {
            shutdown = self.inner.count_controls(shutdown);
        }
        let prune = self
            .inner
            .storage
            .drain_event_prune(&self.inner.caller.project);
        if shutdown.workspace_outstanding.is_empty() && prune.await.is_err() {
            shutdown.failed += 1;
        }
        shutdown
    }

    /// Consume the runtime and start an owned stop on the current Tokio runtime,
    /// admitted by this call: see [`Self::stop_admitted`]. Shut down any
    /// installed peer transport first.
    pub fn stop(self) -> NativeStop {
        self.stop_admitted(tokio::time::Instant::now())
    }

    /// As [`Self::stop`], for a caller that admitted the stop at `admitted`,
    /// which is where its bound counts from. Writes drain until 11 s after it
    /// and an outcome is given by 19 s after it. A stop not finished by then
    /// reports that and what it waits for, while the unsettled work goes on and
    /// keeps the data directory. A retained directory owner is reported as an
    /// error.
    pub fn stop_admitted(self, admitted: tokio::time::Instant) -> NativeStop {
        self.start_stop(admitted, None, None)
    }

    /// [`Self::stop_admitted`] for a caller that keeps both locks past the
    /// stop. The stop does not release the data directory: once it has ended,
    /// which can be long after its bound, it sends the directory through
    /// `give_back`, and the lock stays until the receiver is dropped too. The
    /// caller drops its own share before this call, so that
    /// [`NativeStopError::directory_free`] speaks of the other owners. Where
    /// one was found, what is sent is shared with it.
    pub fn stop_admitted_giving_back(
        self,
        admitted: tokio::time::Instant,
        give_back: oneshot::Sender<Arc<DataDir>>,
    ) -> NativeStop {
        self.start_stop(admitted, Some(give_back), None)
    }

    /// [`Self::stop_admitted_giving_back`], telling `report` how each part of
    /// the stop ends.
    pub fn stop_admitted_reporting(
        self,
        admitted: tokio::time::Instant,
        give_back: oneshot::Sender<Arc<DataDir>>,
        report: StopReporter,
    ) -> NativeStop {
        self.start_stop(admitted, Some(give_back), Some(report))
    }

    fn start_stop(
        self,
        admitted: tokio::time::Instant,
        give_back: Option<oneshot::Sender<Arc<DataDir>>>,
        report: Option<StopReporter>,
    ) -> NativeStop {
        self.inner.observe_switch_debt(report.as_ref());
        self.seal_stop(admitted);
        let progress = Arc::new(StopProgress {
            report,
            ..Default::default()
        });
        let _ = progress
            .survivors
            .set(Arc::clone(&self.inner.earlier_survivors));
        // Boxed, here and after a begun build: the whole stop is a large future.
        let settlement = Box::pin(self.join_stop(admitted, progress.clone(), give_back));
        NativeStop::start(settlement, progress, admitted)
    }

    /// The stop of a runtime whose build had begun when the stop was admitted.
    /// The build is not dropped: it runs on, over the directory also held here,
    /// and the ordinary stop follows it. The bound still counts from `admitted`.
    /// A build that returns, or fails, at or past the drain deadline,
    /// [`STOP_DRAIN`] after `admitted`, is parked: no part is drained and storage is not
    /// closed, what it holds and the directory stay until the process ends, and
    /// nothing is sent to `give_back`.
    pub fn stop_begun_build<B>(
        data: Arc<DataDir>,
        admitted: tokio::time::Instant,
        build: B,
    ) -> NativeStop
    where
        B: Future<Output = Result<Self>> + Send + 'static,
    {
        Self::start_begun_stop(data, admitted, time_build(build), None, None)
    }

    /// [`Self::stop_begun_build`] for a caller that keeps both locks past the
    /// stop, as [`Self::stop_admitted_giving_back`] does. `data` is the
    /// caller's own share, which it hands to the stop here.
    pub fn stop_begun_build_giving_back<B>(
        data: Arc<DataDir>,
        admitted: tokio::time::Instant,
        build: B,
        give_back: oneshot::Sender<Arc<DataDir>>,
    ) -> NativeStop
    where
        B: Future<Output = Result<Self>> + Send + 'static,
    {
        Self::start_begun_stop(data, admitted, time_build(build), Some(give_back), None)
    }

    /// [`Self::stop_begun_build_giving_back`], telling `report` how each part
    /// of the stop ends. A parked build tells it nothing.
    pub fn stop_begun_build_reporting<B>(
        data: Arc<DataDir>,
        admitted: tokio::time::Instant,
        build: B,
        give_back: oneshot::Sender<Arc<DataDir>>,
        report: StopReporter,
    ) -> NativeStop
    where
        B: Future<Output = Result<Self>> + Send + 'static,
    {
        Self::start_begun_stop(
            data,
            admitted,
            time_build(build),
            Some(give_back),
            Some(report),
        )
    }

    /// Stop a begun composed build. Its future gives the build's own return
    /// instant separately from subsequent cleanup, and explicitly requests
    /// parking when the ledger or a later unwind rules out ordinary custody.
    pub fn stop_begun_build_with_return_time<B>(
        data: Arc<DataDir>,
        admitted: tokio::time::Instant,
        build: B,
        give_back: oneshot::Sender<Arc<DataDir>>,
        report: Option<StopReporter>,
    ) -> NativeStop
    where
        B: Future<Output = (tokio::time::Instant, bool, Result<Self>)> + Send + 'static,
    {
        Self::start_begun_stop(data, admitted, build, Some(give_back), report)
    }

    fn start_begun_stop<B>(
        data: Arc<DataDir>,
        admitted: tokio::time::Instant,
        build: B,
        give_back: Option<oneshot::Sender<Arc<DataDir>>>,
        report: Option<StopReporter>,
    ) -> NativeStop
    where
        B: Future<Output = (tokio::time::Instant, bool, Result<Self>)> + Send + 'static,
    {
        let progress = Arc::new(StopProgress {
            report,
            ..Default::default()
        });
        progress.reached("the begun build");
        let reached = progress.clone();
        let mut directory = StopDirectory {
            data: Some(data),
            give_back,
        };
        let settlement = async move {
            let (returned_at, must_park, built) = build.await;
            if must_park || returned_at >= admitted + STOP_DRAIN {
                return Err(Self::park(built, directory, admitted, &reached));
            }
            match built {
                Ok(runtime) => {
                    // The runtime has its own share; the stop takes that one.
                    let give_back = directory.give_back.take();
                    drop(directory);
                    runtime.inner.observe_switch_debt(reached.report.as_ref());
                    runtime.seal_stop(admitted);
                    let _ = reached
                        .survivors
                        .set(Arc::clone(&runtime.inner.earlier_survivors));
                    Box::pin(runtime.join_stop(admitted, reached, give_back)).await
                }
                Err(error) => {
                    reached.report_inventory_unavailable(
                        "the begun build failed before supplying an earlier-survivor inventory to the stop",
                    );
                    NativeStopError::outcome(
                        None,
                        Some(format!("the begun build failed: {error}")),
                        directory.end(),
                    )
                }
            }
        };
        NativeStop::start(settlement, progress, admitted)
    }

    /// Keep a begun build that returned past the drain deadline until the
    /// process ends. It is sealed and nothing else is done with it.
    fn park(
        built: Result<Self>,
        directory: StopDirectory,
        admitted: tokio::time::Instant,
        progress: &StopProgress,
    ) -> NativeStopError {
        progress.report_inventory_unavailable(
            "the begun build was parked without supplying an earlier-survivor inventory to the stop",
        );
        let storage = match &built {
            Ok(runtime) => {
                runtime.seal_stop(admitted);
                "the begun build returned past the drain deadline and is parked".to_owned()
            }
            Err(error) => format!("the begun build failed past the drain deadline: {error}"),
        };
        // Dropping either would release the data directory, or send it back.
        std::mem::forget((built, directory));
        NativeStopError {
            settled: None,
            storage: Some(storage),
            directory_free: false,
        }
    }

    /// The synchronous seal of an admitted stop (T24 6.5), for its owner to
    /// call before it waits for the transport. Repeatable and final. Once it
    /// returns, no claim that has not passed final admission is made, on
    /// either route: the request is not started, answers `shutting_down` and
    /// writes and sends nothing. It also closes outer request admission.
    /// Admitted requests, lifecycle replays, starts and finishes can settle
    /// with the lifecycle open. Queued writes are refused [`STOP_DRAIN`] after
    /// `admitted`. The first
    /// call's time stands, so pass the same one to [`Self::stop_admitted`].
    /// Nothing in production calls it.
    pub fn seal(&self, admitted: tokio::time::Instant) {
        self.inner
            .storage
            .set_write_drain_deadline((admitted + STOP_DRAIN).into_std());
        // Before `seal_admission`, so that the book's T0 is the admission.
        if let Some(switch) = self.inner.switch.get() {
            switch.stop(admitted);
        }
        self.inner.requests.close();
        self.inner
            .lifecycle
            .arm_worker_shutdown(admitted + STOP_DRAIN, || {
                self.inner.held.begin_shutdown_grace_at(admitted.into_std());
            });
        self.inner.seal_admission();
        self.inner.storage.seal_backup_export();
    }

    /// [`Self::seal`], then the spawn tracker: the first step of the stop itself.
    fn seal_stop(&self, admitted: tokio::time::Instant) {
        self.seal(admitted);
        self.inner.work.seal();
    }

    async fn join_stop(
        self,
        admitted: tokio::time::Instant,
        progress: Arc<StopProgress>,
        give_back: Option<oneshot::Sender<Arc<DataDir>>>,
    ) -> std::result::Result<NativeShutdown, NativeStopError> {
        let Self {
            inner,
            retained_drain,
        } = self;
        // Nothing else sets these in a stop.
        let _ = progress.storage.set(Arc::downgrade(&inner.storage));
        let _ = progress.survivors.set(Arc::clone(&inner.earlier_survivors));
        // Keep the directory through every join, then release or return it on
        // this task before reporting success. Reading the strong count cannot
        // prove that no other owner is left.
        let directory = StopDirectory {
            data: inner.directory.upgrade(),
            give_back,
        };
        let drain_by = admitted + STOP_DRAIN;
        let custody_bound = admitted + STOP_CUSTODY_BOUND;
        let retained_drain = retained_drain.into_inner();
        let (workspace_close, workspace_ready) = oneshot::channel();
        let new_drain = retained_drain.is_none();
        // This deadline runs even while earlier requests or transitions join.
        let workspace = new_drain.then(|| {
            let owner = inner.clone();
            tokio::spawn(
                async move {
                    let _ = tokio::time::timeout_at(drain_by, workspace_ready).await;
                    owner.stop_workspace().await;
                    owner.workspace.wait_for_custody().await;
                    owner.workspace_work.wait_idle().await;
                }
                .with_current_subscriber(),
            )
        });
        let to = progress.report.clone();
        let (settled, prune, custody_report) = {
            let owners = async {
                progress.reached("request admission");
                #[cfg(test)]
                inner.report_request_stop(stop_tests::RequestStopStep::Quiescing);
                inner.requests.quiesce().await;
                progress.reached("admitted lifecycle requests");
                #[cfg(test)]
                inner.report_request_stop(stop_tests::RequestStopStep::DrainingTransitions);
                inner.transitions.drain().await;
                // A drain retained from an earlier call tells nobody.
                let drain = retained_drain
                    .unwrap_or_else(|| inner.spawn_drain(to.clone(), Some(workspace_close)));
                progress.reached("the lifecycle and message drain");
                let lifecycle = async {
                    let workspace = async {
                        if let Some(task) = workspace {
                            task.await.ok()?;
                        } else {
                            inner.workspace_work.wait_idle().await;
                        }
                        Some(())
                    };
                    let (report, workspace) = tokio::join!(drain, workspace);
                    workspace?;
                    let report = report.ok()?;
                    if let Some(to) = &to {
                        if !new_drain {
                            stop_report::lifecycle(to, &report);
                        }
                        stop_report::disposals(to, &report);
                    }
                    Some(report)
                };
                let drained = async {
                    let (report, ()) = tokio::join!(lifecycle, inner.outbound.drain());
                    let report = report?;
                    let clean = stop_report::clean(&report);
                    let settled = inner.count_controls(NativeShutdown::from(report));
                    if let Some(to) = &to {
                        stop_report::seats(to, clean, inner.book_lines());
                    }
                    Some(settled)
                };
                // Each of these is told of as soon as it has ended itself.
                let (settled, (), ()) = tokio::join!(
                    drained,
                    inner.report_switch(to.as_ref()),
                    inner.report_maintenance(to.as_ref()),
                );
                if let Some(report) = &settled {
                    let _ = progress.settled.set(report.clone());
                }
                // A failed lifecycle drain must still leave admitted writes settled.
                progress.reached("admitted writes");
                inner.writes.drain().await;
                progress.reached("armed timers");
                inner.timers.settled().await;
                #[cfg(test)]
                inner.writes.report_closing();
                progress.reached("the event prune");
                let prune = inner.storage.drain_event_prune(&inner.caller.project).await;
                (settled, prune)
            };
            tokio::pin!(owners);
            match tokio::time::timeout_at(drain_by, &mut owners).await {
                Ok((settled, prune)) => (settled, prune, None),
                // R139: at the drain deadline the writer gives up what it retries
                // and runs nothing still queued, while these waits go on.
                Err(_) if inner.event_custody => {
                    record_open_collectors(&inner.lifecycle, &progress);
                    let (writer_done_tx, writer_done_rx) = oneshot::channel();
                    let (reads_done_tx, reads_done_rx) = oneshot::channel();
                    let (owners_done_tx, owners_done_rx) = oneshot::channel();
                    // E863: passively observe WriterEnded without closing
                    // admission a second time, so V-4's survivor snapshot starts
                    // as soon as the writer ends independently of publication.
                    let observe_writer = async {
                        let ended = inner
                            .storage
                            .writer_ended_by((admitted + STOP_BOUND).into_std())
                            .await;
                        let _ = writer_done_tx.send(ended);
                        #[cfg(test)]
                        inner.report_request_stop(stop_tests::RequestStopStep::WriterEnded(ended));
                    };
                    // E773/E777/E848: run survivor reporting on WriterEnded and
                    // keep reads open until BOTH survivor reporting AND
                    // (owners done OR +12 s) finish, bounded by STOP_REPORT_BY.
                    let report_and_gate = async {
                        inner
                            .earlier_survivors
                            .report_at_cutoff(
                                inner.storage.as_ref(),
                                &inner.caller,
                                writer_done_rx,
                                admitted + STOP_WRITER_WAIT,
                                admitted + STOP_REPORT_BY,
                            )
                            .await;
                        let _ =
                            tokio::time::timeout_at(admitted + STOP_WRITER_WAIT, owners_done_rx)
                                .await;
                        let _ = reads_done_tx.send(());
                    };
                    let drain_owners = async {
                        let done = (&mut owners).await;
                        progress.reached("storage close");
                        let _ = owners_done_tx.send(());
                        done
                    };
                    let stop_custody = async {
                        let report = match (directory.data.clone(), inner.storage.custody_owner()) {
                            (Some(data), Ok(owner)) => Some(
                                owner
                                    .stop(
                                        data,
                                        &[],
                                        drain_by.into_std(),
                                        custody_bound.into_std(),
                                        Some((
                                            (admitted + STOP_REPORT_BY).into_std(),
                                            reads_done_rx,
                                        )),
                                    )
                                    .await,
                            ),
                            _ => None,
                        };
                        if let Some(report) = &report {
                            log_and_record_custody_report(report, &progress);
                        }
                        report
                    };
                    let ((), (), (settled, prune), report) =
                        tokio::join!(observe_writer, report_and_gate, drain_owners, stop_custody);
                    (settled, prune, report)
                }
                Err(_) => {
                    let (writer_done_tx, writer_done_rx) = oneshot::channel();
                    let end = async {
                        let ended = inner
                            .storage
                            .end_writes_by(drain_by.into_std(), (admitted + STOP_BOUND).into_std())
                            .await;
                        let _ = writer_done_tx.send(ended);
                        #[cfg(test)]
                        inner.report_request_stop(stop_tests::RequestStopStep::WriterEnded(ended));
                        #[cfg(not(test))]
                        let _ = ended;
                    };
                    // E773 option 1 + E777 F1-R: report open and uncertain
                    // earlier survivors strictly before the 19 s stop bound and
                    // before returning, independently of pending reads, a late
                    // writer or a pending process manager.
                    let report = inner.earlier_survivors.report_at_cutoff(
                        inner.storage.as_ref(),
                        &inner.caller,
                        writer_done_rx,
                        admitted + STOP_WRITER_WAIT,
                        admitted + STOP_REPORT_BY,
                    );
                    let (settled, prune) = tokio::join!(end, report, &mut owners).2;
                    (settled, prune, None)
                }
            }
        };
        progress.reached("storage close");
        let close = if inner.event_custody {
            // A collector may have ended by time since the cutoff scan.
            record_open_collectors(&inner.lifecycle, &progress);
            let report = match custody_report {
                Some(report) => Some(report),
                None => match (directory.data.clone(), inner.storage.custody_owner()) {
                    (Some(data), Ok(owner)) => {
                        let report = owner
                            .stop(
                                data,
                                &[],
                                drain_by.into_std(),
                                custody_bound.into_std(),
                                None,
                            )
                            .await;
                        log_and_record_custody_report(&report, &progress);
                        Some(report)
                    }
                    _ => None,
                },
            };
            match report {
                Some(mut report) => match report.close {
                    CloseState::Done => Ok(()),
                    CloseState::Failed(error) => Err(StoreError::Backend(Error::other(error))),
                    CloseState::Pending => report
                        .wait_for_close()
                        .await
                        .map_err(|error| StoreError::Backend(Error::other(error))),
                },
                None => inner.storage.close().await,
            }
        } else {
            inner.storage.close().await
        };
        let closed_at = std::time::Instant::now();
        if let Some(to) = &to {
            stop_report::storage(to, close.is_ok(), closed_at);
        }
        progress.reached("staging");
        let staging = inner.staging.stop();
        let storage = match (prune.err(), progress.format_unrecorded()) {
            (Some(error), Some(output)) => Some(format!("{error}; {output}")),
            (Some(error), None) => Some(error.to_string()),
            (None, output) => output,
        }
        .or_else(|| close.err().map(|error| error.to_string()))
        .or_else(|| staging.err().map(|error| error.to_string()));
        progress.reached("status reads");
        let mut reads = std::mem::take(&mut *inner.reads.lock().expect("native status reads"));
        while reads.join_next().await.is_some() {}
        drop(inner);
        let directory_free = directory.end();
        NativeStopError::outcome(settled, storage, directory_free)
    }
}

async fn time_build<T>(build: impl Future<Output = T>) -> (tokio::time::Instant, bool, T) {
    let built = build.await;
    (tokio::time::Instant::now(), false, built)
}

#[cfg(test)]
pub(crate) use stop_tests::with_stop_test_runtime;

/// The remote projection and controller id the outbound entry reads, injected
/// here so the entry names no concrete store. Liveness is the alias table's:
/// the files' own online flag needs a 1.0 lock that this daemon never holds.
struct PersistedRemote {
    metadata: orch_infra::storage::remote::FileRemoteStore,
    aliases: Arc<AliasTable>,
}

impl PersistedRemote {
    /// Each alias's agents from its ready link, or offline from its last
    /// published record, shaped as `RemoteAgentDirectory` shapes them. `None`
    /// once more than `limit` exist.
    async fn collect(
        &self,
        limit: Option<usize>,
    ) -> Result<Option<Vec<(orch_domain::Agent, Option<String>)>>> {
        let mut observed = Vec::new();
        for config in self.metadata.list().await? {
            let (status, online) = match self.aliases.view(&config) {
                Some(view) => (view, true),
                None => match self.metadata.read_status_snapshot(&config.alias).await? {
                    Some(last) => (last, false),
                    None => continue,
                },
            };
            for agent in status.agents {
                if limit.is_some_and(|limit| observed.len() >= limit) {
                    return Ok(None);
                }
                observed.push((
                    Self::project(agent, &config.alias, online),
                    status.instance_id.clone(),
                ));
            }
        }
        Ok(Some(observed))
    }

    fn project(mut agent: orch_domain::Agent, alias: &str, online: bool) -> orch_domain::Agent {
        agent.id = format!("{}@{alias}", agent.id);
        agent.name = format!("{}@{alias}", agent.name);
        agent.adapter = "remote".into();
        agent.autonomous = Some(false);
        agent.remote = Some(orch_domain::RemoteRef {
            alias: alias.to_owned(),
            online,
        });
        if !online {
            agent.status = orch_domain::AgentStatus::Offline;
        }
        agent
    }

    async fn candidates(&self) -> Result<Vec<crate::scheduler::stored::RemoteCandidate>> {
        let mut candidates = Vec::new();
        for config in self.metadata.list().await? {
            self.aliases
                .ready_for_start(&config.alias, |registered, generation, status| {
                    if registered == &config
                        && let Some(instance) = &status.instance_id
                    {
                        candidates.extend(
                            status
                                .agents
                                .iter()
                                .filter(|agent| {
                                    agent.status == orch_domain::AgentStatus::Idle
                                        && agent.current_task.is_none()
                                })
                                .map(|agent| crate::scheduler::stored::RemoteCandidate {
                                    agent: Self::project(agent.clone(), &config.alias, true),
                                    generation,
                                    instance: instance.clone(),
                                }),
                        );
                    }
                });
        }
        Ok(candidates)
    }

    fn current_candidate(
        &self,
        selected: &crate::scheduler::stored::RemoteCandidate,
        task: &orch_domain::Task,
    ) -> bool {
        let Some(remote) = &selected.agent.remote else {
            return false;
        };
        let Some((worker, _)) = selected.agent.id.rsplit_once('@') else {
            return false;
        };
        self.aliases
            .ready_for_start(&remote.alias, |_, generation, status| {
                if generation != selected.generation
                    || status.instance_id.as_ref() != Some(&selected.instance)
                {
                    return false;
                }
                let mut matching = status.agents.iter().filter(|agent| agent.id == worker);
                matches!((matching.next(), matching.next()), (Some(agent), None)
                if agent.current_task.is_none()
                    && crate::scheduler::agent_eligible(task, agent)
                    && format!("{}@{}", agent.name, remote.alias) == selected.agent.name)
            })
            == Some(true)
    }
}

#[async_trait::async_trait]
impl crate::orchestrator::lifecycle_v2::outbound::RemoteReads for PersistedRemote {
    async fn observe(&self) -> Result<Vec<(orch_domain::Agent, Option<String>)>> {
        Ok(self.collect(None).await?.unwrap_or_default())
    }
    async fn roster(&self, limit: usize) -> Result<Option<Vec<orch_domain::Agent>>> {
        Ok(self
            .collect(Some(limit))
            .await?
            .map(|rows| rows.into_iter().map(|(agent, _)| agent).collect()))
    }
    async fn controller_id(&self) -> Result<String> {
        self.metadata.peer_id().await
    }
    fn numbers(&self) -> std::collections::BTreeMap<String, u64> {
        self.aliases.numbers()
    }
    fn unchanged(&self, alias: &str, number: u64) -> bool {
        self.aliases.unchanged(alias, number)
    }
}

fn store_error(error: orch_core::store::StoreError) -> Error {
    Error::other(error.to_string())
}

/// Why a start with a switch made no runtime (controls rule 3).
#[allow(dead_code, reason = "inactive until the joined composer is admitted")]
enum ServeFailure {
    /// The build failed: the start's own save, or its binding, ended with an
    /// error.
    Failed(orch_core::store::StoreError),
    /// The start's own save was still entered at `cut`: the build has not
    /// returned. Nothing was made ready, and the owner keeps both parts.
    Outstanding {
        runtime: Box<Inactive>,
        save: Box<switch_writer::OutstandingSave>,
    },
}

/// Normal compiled construction, kept separate from FullEngine and its active
/// file orchestrator. The caller already holds the exact exclusive DataDir.
/// An installed absolute bootstrap image is mandatory; no PATH discovery.
pub(crate) async fn build_inactive_sqlite(
    project_root: PathBuf,
    data: Arc<DataDir>,
    caller: Caller,
    image: PathBuf,
    environment: EnvSnapshot,
    seams: super::EngineSeams,
) -> Result<Inactive> {
    build_with(
        project_root,
        data,
        caller,
        image,
        environment,
        seams,
        ElapsedSeam::default(),
    )
    .await
}

/// How the build begins its elapsed observation: always the real guard, except
/// that a test may put a scripted byte source below it.
#[derive(Default)]
pub(crate) struct ElapsedSeam {
    #[cfg(test)]
    pub(crate) source: Option<Box<dyn orch_infra::clock::ElapsedSource>>,
}

/// A scripted elapsed source: every read is answered by `read`, which a test
/// uses to stop, count or hold the writer at a named point of a start.
#[cfg(test)]
type ElapsedRead = Box<dyn FnMut(&str) -> std::io::Result<orch_core::clock::ElapsedSample> + Send>;
#[cfg(test)]
pub(crate) struct ScriptedElapsed(ElapsedRead);
#[cfg(test)]
impl std::fmt::Debug for ScriptedElapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScriptedElapsed")
    }
}
#[cfg(test)]
impl orch_infra::clock::ElapsedSource for ScriptedElapsed {
    fn read(&mut self, session: &str) -> std::io::Result<orch_core::clock::ElapsedSample> {
        (self.0)(session)
    }
}
#[cfg(test)]
impl ElapsedSeam {
    pub(crate) fn scripted(
        read: impl FnMut(&str) -> std::io::Result<orch_core::clock::ElapsedSample> + Send + 'static,
    ) -> Self {
        Self {
            source: Some(Box::new(ScriptedElapsed(Box::new(read)))),
        }
    }
}

pub(crate) async fn build_with(
    project_root: PathBuf,
    data: Arc<DataDir>,
    caller: Caller,
    image: PathBuf,
    environment: EnvSnapshot,
    seams: super::EngineSeams,
    elapsed: ElapsedSeam,
) -> Result<Inactive> {
    build_gated(
        project_root,
        data,
        caller,
        image,
        environment,
        seams,
        Arc::default(),
        elapsed,
        BuildCheck::None,
        None,
        #[cfg(test)]
        TestSeam::default(),
        #[cfg(test)]
        None,
    )
    .await
}

#[cfg(test)]
pub(crate) use orch_infra::sqlite::test_support::{CommitControl, CommitFault};

/// What a service's inline tests open a real database with; their file may not
/// reach `orch-infra`.
#[cfg(test)]
pub(crate) mod test_storage {
    use super::{Arc, Caller, MergeMarkers};
    use orch_core::store::{self, CommitEvidence, WriteWork};
    pub(crate) use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    pub(crate) fn merge_markers_without_settlement(
        storage: Arc<SqliteStorage>,
    ) -> Arc<dyn MergeMarkers> {
        Arc::new(MarkersWithoutSettlement(storage))
    }

    struct MarkersWithoutSettlement(Arc<SqliteStorage>);

    #[async_trait::async_trait]
    impl MergeMarkers for MarkersWithoutSettlement {
        async fn write_synced(
            &self,
            caller: Caller,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> store::Result<()> {
            SqliteStorage::losing_settlement(self.0.write_synced(caller, work, evidence)).await
        }
    }
}

/// What a test adds to the one assembly body: a barrier that holds each
/// launched helper before its start can observe, commit or release it, and the
/// storage's synthetic commit-fault control, handed to the sender.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestSeam {
    pub(crate) gate: Option<Arc<super::held_launch::HoldGate>>,
    pub(crate) faults: Option<std::sync::mpsc::Sender<CommitControl>>,
}

/// As `build_with`, with the test's own seams in the assembly.
#[cfg(test)]
#[allow(
    clippy::too_many_arguments,
    reason = "one cfg(test) seam joins the existing seams of the single assembly body"
)]
pub(crate) async fn build_with_seam(
    project_root: PathBuf,
    data: Arc<DataDir>,
    caller: Caller,
    image: PathBuf,
    environment: EnvSnapshot,
    seams: super::EngineSeams,
    elapsed: ElapsedSeam,
    seam: TestSeam,
) -> Result<Inactive> {
    build_gated(
        project_root,
        data,
        caller,
        image,
        environment,
        seams,
        Arc::default(),
        elapsed,
        BuildCheck::None,
        None,
        seam,
        None,
    )
    .await
}

type DraftCheck = Box<
    dyn FnOnce(
            Arc<SqliteStorage>,
            start_check::RecordedImport,
        ) -> futures::future::BoxFuture<'static, Result<()>>
        + Send,
>;

enum BuildCheck {
    None,
    Legacy(start_check::StartCheck),
    Draft(DraftCheck),
}

/// `build_with`, the caller's start check if it has one, and for a test the
/// seams it supplies.
#[allow(
    clippy::too_many_arguments,
    reason = "one cfg(test) seam joins the existing seams of the single assembly body"
)]
async fn build_gated(
    project_root: PathBuf,
    data: Arc<DataDir>,
    caller: Caller,
    image: PathBuf,
    environment: EnvSnapshot,
    seams: super::EngineSeams,
    events: Arc<EventBus>,
    elapsed: ElapsedSeam,
    check: BuildCheck,
    // This start's peer name, over the stored one and never written.
    peer_name: Option<String>,
    #[cfg(test)] seam: TestSeam,
    #[cfg(test)] process_override: Option<Arc<dyn orch_core::process::HeldProcessManager>>,
) -> Result<Inactive> {
    if !matches!(caller.principal, Principal::Owner { .. }) {
        return Err(Error::invalid_arguments(
            "inactive runtime requires owner authority",
        ));
    }
    let paths = Paths::new(&project_root);
    paths.require_init().await?;
    if matches!(&check, BuildCheck::Draft(_)) {
        // Bounded read-only admission under the held data lock BEFORE database
        // creation, scratch/spool touch, backup, writable open or migration.
        let check_data = data.clone();
        let check_caller = caller.clone();
        tokio::task::spawn_blocking(move || {
            start_check::require_binding_before_open(&check_data, &check_caller)
        })
        .await
        .map_err(|error| Error::other(format!("start binding check failed: {error}")))??;
    }
    let state_root = paths.root();
    let file_settings = if matches!(&check, BuildCheck::Draft(_)) {
        None
    } else {
        let source: Arc<dyn ConfigStore> = Arc::new(FileConfigStore::new(paths.clone()));
        let config = source.read().await?;
        Some((source, config))
    };
    let domain = SpawnDomain::default();
    let work = Arc::new(SpawnWork::default());
    let process: Arc<dyn ProcessManager> =
        Arc::new(SnapshotEnvProcessManager::new(environment.clone()).with_spawn_work(work.clone()));
    // An admitted finish can still need checked Git tools after the launch
    // tracker seals. The stop owns and joins this tracker separately.
    let workspace_work = Arc::new(SpawnWork::default());
    let workspace_process = Arc::new(
        SnapshotEnvProcessManager::new(environment.clone()).with_spawn_work(workspace_work.clone()),
    );
    let held = Arc::new(LinuxHeldProcessManager::new(
        &image,
        Some(environment),
        work.clone(),
        HELD_LAUNCH_PERMITS,
    )?);
    let registries = AdapterRegistryFactory::new(
        seams.clock.clone(),
        domain.clone(),
        seams.claude_prompt_directory,
    );
    let adapters = Arc::new(registries.build(process.clone()));
    let factory = super::held_launch::Factory::new(
        process.clone(),
        registries,
        held.clone(),
        HELD_LAUNCH_PERMITS,
    )?;
    #[cfg(test)]
    let factory = match seam.gate {
        Some(gate) => factory.with_hold_gate(gate),
        None => factory,
    };
    let factory = Arc::new(factory);
    let workspace = Arc::new(
        GitWorkspaceManager::new_checked(project_root, paths.root(), workspace_process)
            .with_spawn_domain(domain.clone()),
    );
    let scratch = super::RetryDiagnosticScratch::new(data.clone())
        .await
        .map_err(|e| Error::other(e.to_string()))?;
    let spool = super::finish_spool::open(data.clone())
        .await
        .map_err(|e| Error::other(format!("finish spool: {e:?}")))?;
    let options = StorageOptions {
        clock: seams.clock.clone(),
        ..Default::default()
    };
    #[cfg(test)]
    let storage = match seam.faults {
        Some(faults) => {
            let (storage, control) = orch_infra::sqlite::test_support::open(data.clone(), options)
                .map_err(|e| Error::other(e.to_string()))?;
            let _ = faults.send(control);
            storage
        }
        None => {
            SqliteStorage::open(data.clone(), options).map_err(|e| Error::other(e.to_string()))?
        }
    };
    #[cfg(not(test))]
    let storage =
        SqliteStorage::open(data.clone(), options).map_err(|e| Error::other(e.to_string()))?;
    let storage = Arc::new(storage);
    // Before this start's restart session, which every recovery follows.
    match check {
        BuildCheck::None => {}
        BuildCheck::Legacy(check) => start_check::run(&storage, caller.clone(), check).await?,
        BuildCheck::Draft(check) => {
            start_check::require_binding(&storage, caller.clone()).await?;
            let checked = storage.clone();
            start_check::run(
                &storage,
                caller.clone(),
                Box::new(move |imported| check(checked, imported)),
            )
            .await?;
        }
    }
    let (source, config) = match file_settings {
        Some(settings) => settings,
        None => {
            let source = settings::source(storage.clone(), caller.clone());
            match source.read().await {
                Ok(config) => (source, config),
                Err(error) => {
                    if let Err(close_error) = storage.close().await {
                        tracing::warn!(%close_error, "could not close storage after a settings refusal");
                    }
                    return Err(error);
                }
            }
        }
    };
    let staging = match orch_infra::data_dir::staging::Staging::recover(&data) {
        Ok(staging) => staging,
        Err(error) => {
            let _ = storage.close().await;
            return Err(Error::other(error.to_string()));
        }
    };
    if let Err(error) = storage.ensure_generation(caller.clone()).await {
        if let Err(close_error) = storage.close().await {
            tracing::warn!(%close_error, "could not close storage after a refused start");
        }
        return Err(store_error(error));
    }
    let (written, removed) = match SqliteStorage::recover_startup_event_gaps(data.clone()).await {
        Ok(counts) => counts,
        Err(error) => {
            if let Err(close_error) = storage.close().await {
                tracing::warn!(%close_error, "could not close storage after a refused start");
            }
            return Err(error);
        }
    };
    if written != 0 || removed != 0 {
        tracing::info!(written, removed, "recovered event gaps at startup");
    }
    #[cfg(test)]
    let begun = match elapsed.source {
        Some(source) => {
            super::restart_authority::Authority::begin_with_source(
                storage.clone(),
                caller.clone(),
                source,
            )
            .await
        }
        None => super::restart_authority::Authority::begin(storage.clone(), caller.clone()).await,
    };
    #[cfg(not(test))]
    let begun = {
        let ElapsedSeam {} = elapsed;
        super::restart_authority::Authority::begin(storage.clone(), caller.clone()).await
    };
    let authority = Arc::new(begun.map_err(store_error)?);
    // The same inbound owner gates mirror dispatch in the lifecycle and serves
    // the transport's inbound operations; neither can admit a mirror alone.
    let inbound = Arc::new(crate::peer_facade::inbound::Inbound::new(
        storage.clone(),
        caller.clone(),
        seams.ids.clone(),
        seams.clock.clone(),
        config.clone(),
        events.clone(),
    ));
    let clock = seams.clock.clone();
    let timers = timers::Timers::new(clock.clone());
    // One flag for both routes: the outbound path sets it when it is sealed.
    let sealed = Arc::new(AtomicBool::new(false));
    #[cfg(test)]
    let lifecycle_process: Arc<dyn orch_core::process::HeldProcessManager> =
        process_override.unwrap_or_else(|| held.clone());
    #[cfg(not(test))]
    let lifecycle_process = held.clone();
    let earlier_survivors = EarlierSurvivors::register(&authority);
    let deletion_exclusion = DeletionExclusion::default();
    let lifecycle = Arc::new(
        Lifecycle::assemble(
            storage.clone(),
            caller.clone(),
            scratch.clone(),
            lifecycle_process,
            factory,
            Arc::new(SealedSpawnAdmission {
                tracked: TrackedSpawnAdmission::new(domain, work.clone()),
                sealed: sealed.clone(),
            }),
            workspace.clone(),
            config.clone(),
            Arc::new(TrustedNormalSource {
                config: source.clone(),
            }),
            seams.clock,
            seams.ids.clone(),
            events.clone(),
            spool,
            authority.clone(),
            Some(Arc::downgrade(&inbound)),
            Some(Arc::new(SqlitePromptStaging {
                storage: storage.clone(),
                deletion_exclusion: deletion_exclusion.clone(),
            })),
        )
        .await?,
    );
    lifecycle.receipts_from(storage.clone());
    lifecycle.mark_merges(storage.clone());
    inbound.bind(lifecycle.clone());
    let registry = orch_infra::storage::remote::FileRemoteStore::new(paths.clone());
    let peer = Arc::new(
        crate::peer_facade::runtime::PeerRuns::new(
            caller.clone(),
            authority.clone(),
            storage.install_peer_authority(&data).map_err(store_error)?,
        )
        .await
        .map_err(|e| Error::other(e.to_string()))?
        .with_registry(Arc::new({
            let registry = registry.clone();
            move || {
                let registry = registry.clone();
                Box::pin(async move { registry.list().await })
            }
        })),
    );
    let aliases = peer.aliases.clone();
    lifecycle.cancel_peers_with(&peer);
    let remote_projection = Arc::new(PersistedRemote {
        metadata: registry,
        aliases: aliases.clone(),
    });
    let outbound = Arc::new(
        crate::orchestrator::lifecycle_v2::outbound::Outbound::new(
            storage.clone(),
            caller.clone(),
            lifecycle.clone(),
            peer.clone(),
            remote_projection.clone(),
            Arc::new(orch_infra::template::LiquidTemplateEngine::new()),
            Arc::new(orch_infra::skills::FileSkillLoader::new()),
            config.clone(),
            clock.clone(),
            seams.ids.clone(),
            events.clone(),
        )
        .sealed_by(sealed)
        .receipts_from(storage.clone()),
    );
    let facade = Arc::new(native_facade::NativeFacade::new(
        storage.clone(),
        caller.clone(),
        peer.clone(),
        orch_infra::storage::remote::FileRemoteStore::new(paths),
        // This start goes by its flag, else the stored setting, else the
        // short host name as in 1.0. Never the project name: an imported one
        // may hold `@`, which is no peer name.
        peer_name
            .or_else(|| config.peer.name.clone())
            .unwrap_or_else(orch_infra::storage::remote::default_peer_name),
        clock.clone(),
        events.clone(),
        inbound,
        aliases,
    ));
    Ok(Inactive {
        facade,
        events,
        last_tick: Default::default(),
        peer,
        outbound,
        remote_projection,
        lifecycle,
        storage,
        adapters,
        caller,
        config,
        source,
        scratch,
        work,
        held,
        workspace,
        workspace_work,
        directory: Arc::downgrade(&data),
        staging,
        reads: Default::default(),
        writes: Default::default(),
        transitions: Default::default(),
        launch_routes: Default::default(),
        launches_ready: Default::default(),
        launch_port: Default::default(),
        automatic: Default::default(),
        requests: Default::default(),
        peer_listener: Default::default(),
        #[cfg(test)]
        cancel_between_units: Default::default(),
        #[cfg(test)]
        request_stop_steps: Default::default(),
        database_walk: Arc::new(tokio::sync::Semaphore::new(1)),
        authority,
        earlier_survivors,
        timers,
        switch: Default::default(),
        outstanding_save: Default::default(),
        switch_book: Default::default(),
        deletion_exclusion,
        clock,
        ids: seams.ids,
        backup_failure: Default::default(),
        export_failure: Default::default(),
        state_root,
        event_custody: false,
    })
}

impl Inactive {
    fn install_event_custody(&mut self) -> Result<()> {
        self.storage
            .custody_owner()
            .map_err(|error| Error::other(format!("event custody owner: {error}")))?;
        self.lifecycle.retain_in((*self.storage).clone());
        self.event_custody = true;
        Ok(())
    }
}

fn record_open_collectors(lifecycle: &Lifecycle, progress: &StopProgress) {
    let open = lifecycle.open_collected_runs();
    if !open.is_empty() {
        for run in progress.note_unrecorded(
            open,
            Some("collector drain left output possibly incomplete"),
        ) {
            tracing::warn!(
                run = %run,
                "ordered stop may have missed output from the collector"
            );
        }
    }
}

#[cfg(test)]
pub(crate) fn collector_stop_answer(
    lifecycle: &Lifecycle,
    report: Report,
) -> std::result::Result<NativeShutdown, NativeStopError> {
    TestStop::default().answer(lifecycle, report)
}

/// One stop's record of open collectors, for a test that drives the lifecycle's
/// shutdown itself: what the drain deadline names stays in the stop's answer, as
/// in `join_stop`.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestStop(StopProgress);

#[cfg(test)]
impl TestStop {
    /// The drain deadline found the lifecycle still joining. Answers the runs
    /// it names as runs whose output may be missing.
    pub(crate) fn drain_deadline(&self, lifecycle: &Lifecycle) -> Option<String> {
        record_open_collectors(lifecycle, &self.0);
        self.0.format_unrecorded()
    }

    /// The stop's answer once the lifecycle's shutdown has returned.
    pub(crate) fn answer(
        &self,
        lifecycle: &Lifecycle,
        report: Report,
    ) -> std::result::Result<NativeShutdown, NativeStopError> {
        record_open_collectors(lifecycle, &self.0);
        NativeStopError::outcome(Some(report.into()), self.0.format_unrecorded(), true)
    }
}

fn log_and_record_custody_report(report: &StopReport, progress: &StopProgress) {
    for range in &report.recorded {
        tracing::info!(
            project = %range.project,
            run = %range.run,
            first = range.first,
            last = range.last,
            "recorded missing run event range at ordered stop"
        );
    }
    if !report.unrecorded.is_empty() {
        let cause = report.cause.as_deref();
        for (project, run) in &report.unrecorded {
            tracing::warn!(
                project = %project,
                run = %run,
                cause,
                "run output was neither confirmed nor recorded at ordered stop"
            );
        }
        progress.note_unrecorded(report.unrecorded.iter().map(|(_, run)| run.clone()), cause);
    }
}

/// Test-only owner of the native file lifecycle and its held data directory.
#[cfg(test)]
pub(crate) struct FileInactive {
    pub(crate) lifecycle: Arc<Lifecycle>,
    pub(crate) storage: Arc<orch_infra::storage::v2::FileStorage>,
    pub(crate) inbound: Arc<crate::peer_facade::inbound::Inbound>,
    pub(crate) scratch: Arc<super::RetryDiagnosticScratch>,
    pub(crate) work: Arc<SpawnWork>,
    pub(crate) workspace: Arc<GitWorkspaceManager>,
}

#[cfg(test)]
impl FileInactive {
    pub(crate) async fn shutdown(self) -> std::result::Result<(), Vec<String>> {
        self.work.seal();
        let errors = self.workspace.shutdown_custody().await;
        self.lifecycle.shutdown().await;
        self.scratch.shutdown();
        self.work.wait_idle().await;
        drop((
            self.inbound,
            self.lifecycle,
            self.storage,
            self.scratch,
            self.work,
            self.workspace,
        ));
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

/// Use the same lifecycle assembly and inbound bind as the inactive SQLite owner.
#[cfg(test)]
#[allow(
    clippy::too_many_arguments,
    reason = "the inactive file fixture supplies the same assembly inputs and hold gate"
)]
pub(crate) async fn build_file_native(
    project_root: PathBuf,
    data: Arc<DataDir>,
    caller: Caller,
    image: PathBuf,
    environment: EnvSnapshot,
    seams: super::EngineSeams,
    elapsed: ElapsedSeam,
    gate: Option<Arc<super::held_launch::HoldGate>>,
) -> Result<FileInactive> {
    // build_gated:465–469 (owner check).
    if !matches!(caller.principal, Principal::Owner { .. }) {
        return Err(Error::invalid_arguments(
            "inactive runtime requires owner authority",
        ));
    }
    // build_gated:470–479 (configuration).
    let paths = Paths::new(&project_root);
    paths.require_init().await?;
    let source: Arc<dyn ConfigStore> = Arc::new(FileConfigStore::new(paths.clone()));
    let config = source.read().await?;
    // build_gated:480–489 (tracked process and held-image managers).
    let domain = SpawnDomain::default();
    let work = Arc::new(SpawnWork::default());
    let process: Arc<dyn ProcessManager> =
        Arc::new(SnapshotEnvProcessManager::new(environment.clone()).with_spawn_work(work.clone()));
    let held = Arc::new(LinuxHeldProcessManager::new(
        &image,
        Some(environment),
        work.clone(),
        HELD_LAUNCH_PERMITS,
    )?);
    // build_gated:490–503 (registries, launch factory and hold gate).
    let registries = AdapterRegistryFactory::new(
        seams.clock.clone(),
        domain.clone(),
        seams.claude_prompt_directory,
    );
    let _adapters = Arc::new(registries.build(process.clone()));
    let factory = super::held_launch::Factory::new(
        process.clone(),
        registries,
        held.clone(),
        HELD_LAUNCH_PERMITS,
    )?;
    let factory = match gate {
        Some(gate) => factory.with_hold_gate(gate),
        None => factory,
    };
    let factory = Arc::new(factory);
    // build_gated:504–513 (workspace and both stores under the held DataDir).
    let workspace = Arc::new(
        GitWorkspaceManager::new_checked(project_root, paths.root(), process)
            .with_spawn_domain(domain.clone()),
    );
    let scratch = super::RetryDiagnosticScratch::new(data.clone())
        .await
        .map_err(|e| Error::other(e.to_string()))?;
    let spool = super::finish_spool::open(data.clone())
        .await
        .map_err(|e| Error::other(format!("finish spool: {e:?}")))?;
    // build_gated:514–551 (file storage and same-store restart authority).
    let storage =
        Arc::new(orch_infra::storage::v2::FileStorage::native(&data).map_err(store_error)?);
    let begun = super::restart_authority::Authority::begin_file(
        storage.clone(),
        caller.clone(),
        elapsed.source,
    )
    .await;
    let authority = Arc::new(begun.map_err(store_error)?);
    // build_gated:552–562 (the inbound owner shared with the lifecycle).
    let events = Arc::new(crate::events::EventBus::new());
    let inbound = Arc::new(crate::peer_facade::inbound::Inbound::new(
        storage.clone(),
        caller.clone(),
        seams.ids.clone(),
        seams.clock.clone(),
        config.clone(),
        events.clone(),
    ));
    // build_gated:564–586 (same bound startup, ending before peer assembly).
    let lifecycle = Arc::new(
        Lifecycle::assemble(
            storage.clone(),
            caller.clone(),
            scratch.clone(),
            held,
            factory,
            Arc::new(TrackedSpawnAdmission::new(domain, work.clone())),
            workspace.clone(),
            config.clone(),
            Arc::new(TrustedNormalSource {
                config: source.clone(),
            }),
            seams.clock,
            seams.ids.clone(),
            events.clone(),
            spool,
            authority.clone(),
            Some(Arc::downgrade(&inbound)),
            None,
        )
        .await?,
    );
    inbound.bind(lifecycle.clone());
    Ok(FileInactive {
        lifecycle,
        storage,
        inbound,
        scratch,
        work,
        workspace,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::process::{
        ExitSignal, GroupSignal, Signal, SpawnOptions, SpawnedChild, StdioMode, WorkspaceTool,
    };
    use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt};
    use orch_domain::{AgentStatus, TaskStatus, WorkspaceMode};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use std::{path::PathBuf, sync::Arc, time::Duration};

    const SHUTDOWN_TASK: &str = "tsk_asm0001";
    const SHUTDOWN_BRANCH: &str = "orchestry/tsk_asm0001/synthetic";

    async fn shutdown_runtime(root: &std::path::Path) -> NativeRuntime {
        std::fs::create_dir(root.join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.join("data"), &holder()).unwrap());
        let runtime = NativeRuntime::build(
            root.to_path_buf(),
            data,
            caller(),
            image(root),
            environment(root),
            seams(root),
        )
        .await
        .expect("an inactive runtime over the invented project");
        // Dispatch on: a new database has no saved state, which is off (R44).
        runtime
            .inner
            .storage
            .saved_dispatch(caller())
            .expect("the owner's switch")
            .save(true)
            .await
            .expect("the state is saved");
        runtime
    }

    #[tokio::test]
    async fn joined_request_reads_the_live_listener_until_the_owner_stops() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).expect("create fixture state root");
        let data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &holder()).expect("hold fixture data"),
        );
        let runtime = NativeRuntime::build(
            root.path().to_path_buf(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .expect("build the inactive fixture runtime");
        let requests = runtime.joined_request_handle();
        assert_eq!(requests.peer_listener(), None);

        let (listener, observation) = tokio::sync::watch::channel(None);
        runtime
            .install_peer_listener(observation)
            .expect("install fixture listener");
        let live = crate::peer_facade::PeerListenerSnapshot {
            bound: "127.0.0.1:37690".parse().expect("fixture address"),
            controller: Some("invented-controller".into()),
        };
        listener.send_replace(Some(live.clone()));
        assert_eq!(requests.peer_listener(), Some(live.clone()));
        listener.send_replace(None);
        assert_eq!(requests.peer_listener(), None);

        listener.send_replace(Some(live));
        let mut stop = runtime.stop();
        assert_eq!(requests.peer_listener(), None);
        stop.wait().await.as_ref().expect("stop fixture runtime");
    }

    #[tokio::test]
    async fn joined_query_reports_a_lost_worker_and_releases_its_walk_slot() {
        use orch_infra::sqlite::{QUERY_MAX_RUN, QueryCell, QueryError, QuerySink};
        use std::convert::Infallible;
        use std::time::Instant;

        struct Sink {
            lose_worker: bool,
            value: Option<i64>,
        }

        impl QuerySink for Sink {
            type Error = Infallible;

            fn columns(&mut self, _: &[&str]) -> std::result::Result<(), Self::Error> {
                assert!(!self.lose_worker, "invented loss of the query worker");
                Ok(())
            }

            fn row(&mut self, values: &[QueryCell<'_>]) -> std::result::Result<(), Self::Error> {
                let [QueryCell::Integer(value)] = values else {
                    panic!("the invented query supplies one integer");
                };
                self.value = Some(*value);
                Ok(())
            }
        }

        let root = fixture_root();
        let path = root.path();
        std::fs::create_dir(path.join(".orchestry")).expect("create the synthetic state directory");
        let data = Arc::new(
            DataDir::acquire(&path.join("data"), &holder()).expect("acquire the synthetic data"),
        );
        let runtime = NativeRuntime::build(
            path.to_path_buf(),
            data,
            caller(),
            image(path),
            environment(path),
            seams(path),
        )
        .await
        .expect("build the inactive synthetic owner");
        let handle = runtime.joined_request_handle();
        let query = |lose_worker| {
            handle.query_database(
                caller(),
                "SELECT 1".into(),
                Some(1),
                Instant::now() + QUERY_MAX_RUN,
                Sink {
                    lose_worker,
                    value: None,
                },
            )
        };
        assert!(matches!(
            query(true).await.expect("the admitted read job settled"),
            Err(QueryError::Storage(_))
        ));
        let rows = query(false)
            .await
            .expect("the query slot was released")
            .expect("the next worker still answers");
        assert_eq!(rows.value, Some(1));
        runtime
            .stop()
            .wait()
            .await
            .as_ref()
            .expect("stop the synthetic owner");
        assert!(matches!(query(false).await, Err(NativeReadError::Stopping)));
    }

    fn file_caller() -> Caller {
        Caller {
            project: "p".into(),
            ..caller()
        }
    }

    async fn file_fixture_root() -> tempfile::TempDir {
        use std::os::unix::fs::PermissionsExt;

        let root = fixture_root();
        tokio::fs::create_dir(root.path().join(".orchestry"))
            .await
            .unwrap();
        // Empty startup fixtures only validate and pin an image.
        let image = root.path().join("file-fixture-image");
        tokio::fs::write(&image, b"#!/bin/sh\nexit 97\n")
            .await
            .unwrap();
        tokio::fs::set_permissions(image, std::fs::Permissions::from_mode(0o700))
            .await
            .unwrap();
        root
    }

    async fn build_file_fixture(
        root: &std::path::Path,
        data: Arc<DataDir>,
    ) -> Result<FileInactive> {
        build_file_native(
            root.to_path_buf(),
            data,
            file_caller(),
            root.join("file-fixture-image"),
            environment(root),
            seams(root),
            ElapsedSeam::default(),
            None,
        )
        .await
    }

    #[tokio::test]
    async fn file_native_build_binds_one_file_session_and_no_sqlite() {
        use orch_infra::storage::v2::FileStorage;

        let root = file_fixture_root().await;
        let path = root.path().join("data");
        let data = Arc::new(DataDir::acquire(&path, &holder()).unwrap());
        let database = data.database_path();
        let expected = database.with_file_name("file-native");
        let document = expected.join("p-70/state.json");
        assert!(!tokio::fs::try_exists(&document).await.unwrap());

        let runtime = build_file_fixture(root.path(), data).await.unwrap();
        assert_eq!(
            runtime.lifecycle.launch_permits(),
            tokio::sync::Semaphore::MAX_PERMITS
        );
        assert!(
            tokio::fs::metadata(&document)
                .await
                .is_ok_and(|metadata| metadata.is_file()),
            "build_file_native did not publish its restart session to the expected root"
        );
        let fresh = FileStorage::new(expected);
        let restart = fresh.restart_readback(file_caller()).await.unwrap();
        assert_eq!(restart.head, Some(1));
        assert_eq!(restart.history.len(), 1);
        assert_eq!(restart.history[0].sequence, 1);
        assert_eq!(restart.history[0].previous, None);
        let identity = &restart.history[0].identity;
        assert_eq!(identity.len(), 32);
        assert!(
            identity
                .bytes()
                .all(|byte| b"0123456789abcdef".contains(&byte))
        );
        assert!(restart.bindings.is_empty());
        assert!(
            !tokio::fs::try_exists(&database).await.unwrap(),
            "file build created orch.db"
        );
        drop(fresh);

        assert!(matches!(
            DataDir::acquire(&path, &holder()),
            Err(orch_infra::data_dir::DataDirError::Held(_))
        ));
        runtime.shutdown().await.unwrap();
        DataDir::acquire(&path, &holder()).expect("file shutdown did not release the held DataDir");
        assert!(
            !tokio::fs::try_exists(&database).await.unwrap(),
            "file shutdown created orch.db"
        );
    }

    #[tokio::test]
    async fn file_native_second_build_on_a_held_data_dir_refuses() {
        use orch_infra::storage::v2::FileStorage;
        use std::os::unix::fs::MetadataExt;

        let root = file_fixture_root().await;
        let path = root.path().join("data");
        let data = Arc::new(DataDir::acquire(&path, &holder()).unwrap());
        let database = data.database_path();
        let expected = database.with_file_name("file-native");
        let document = expected.join("p-70/state.json");
        let first = build_file_fixture(root.path(), data.clone()).await.unwrap();
        let before_inode = tokio::fs::metadata(&document).await.unwrap().ino();
        let before_bytes = tokio::fs::read(&document).await.unwrap();
        let before = FileStorage::new(&expected)
            .restart_readback(file_caller())
            .await
            .unwrap();

        let second = build_file_fixture(root.path(), data.clone()).await;
        let error = match second {
            Ok(second) => {
                second.shutdown().await.unwrap();
                panic!("second file build unexpectedly acquired the held DataDir");
            }
            Err(error) => error,
        };
        assert_eq!(
            error.to_string(),
            store_error(orch_core::store::StoreError::StaleEpoch).to_string(),
            "second file build must be refused by native store authority"
        );
        let after = FileStorage::new(expected)
            .restart_readback(file_caller())
            .await
            .unwrap();
        assert_eq!(after, before, "second file build changed restart state");
        assert_eq!(tokio::fs::read(&document).await.unwrap(), before_bytes);
        assert_eq!(
            tokio::fs::metadata(&document).await.unwrap().ino(),
            before_inode
        );
        assert!(
            !tokio::fs::try_exists(&database).await.unwrap(),
            "file build created orch.db"
        );

        drop(data);
        first.shutdown().await.unwrap();
        DataDir::acquire(&path, &holder()).expect("file shutdown did not release the held DataDir");
    }

    #[tokio::test]
    async fn normal_assembly_keeps_the_checked_construction_refusal() {
        let root = fixture_root();
        let runtime = shutdown_runtime(root.path()).await;
        let workspace = &runtime.inner.workspace;
        let refused = workspace
            .changed_files_for_task(SHUTDOWN_TASK, SHUTDOWN_BRANCH)
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("workspace construction:"), "{refused}");

        // A fresh open could now bind this directory and reach the layout check.
        let git = root.path().join(".git");
        std::fs::create_dir(&git).unwrap();
        std::fs::write(git.join("commondir"), b".\n").unwrap();
        assert_eq!(
            workspace
                .changed_files_for_task(SHUTDOWN_TASK, SHUTDOWN_BRANCH)
                .await
                .unwrap_err()
                .to_string(),
            refused
        );
        assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    }

    #[tokio::test]
    async fn normal_assembly_closes_checked_custody_and_reports_a_clean_stop() {
        let root = fixture_root();
        let git = root.path().join(".git");
        std::fs::create_dir(&git).unwrap();
        // Layout rejects the synthetic redirect before a tool can launch.
        std::fs::write(git.join("commondir"), b".\n").unwrap();
        let runtime = shutdown_runtime(root.path()).await;
        let workspace = &runtime.inner.workspace;
        let before = workspace
            .changed_files_for_task(SHUTDOWN_TASK, SHUTDOWN_BRANCH)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            before.contains("workspace preflight: redirected common repository is unsupported"),
            "{before}"
        );

        let report = runtime.shutdown().await;
        assert_eq!(report.failed, 0);
        assert!(report.workspace_outstanding.is_empty());
        let after = workspace
            .changed_files_for_task(SHUTDOWN_TASK, SHUTDOWN_BRANCH)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            after.contains("workspace custody: project mutation refused; workspace shut down"),
            "{after}"
        );
        let data = root.path().join("data");
        assert!(DataDir::acquire(&data, &holder()).is_err());
        drop(runtime);
        reacquire(&data).await;
    }

    struct ShutdownWorkspaceTool {
        exit: ExitSignal,
        process: SnapshotEnvProcessManager,
        child: std::sync::Mutex<Option<SpawnedChild>>,
    }

    #[async_trait::async_trait]
    impl ProcessManager for ShutdownWorkspaceTool {
        fn is_alive(&self, _: u32) -> bool {
            panic!("synthetic workspace tool has no process to probe")
        }

        fn kill(&self, _: u32, _: Signal) {
            panic!("workspace shutdown must ask the tool owner")
        }

        async fn kill_with_grace(&self, _: u32, _: Duration) {
            panic!("workspace shutdown must ask the tool owner")
        }

        fn spawn(&self, _: &str, _: &[String], _: SpawnOptions) -> Result<SpawnedChild> {
            panic!("fixture admits only the typed workspace tool")
        }

        fn spawn_workspace_tool(
            &self,
            tool: WorkspaceTool,
            args: &[String],
            mut options: SpawnOptions,
        ) -> Result<SpawnedChild> {
            assert!(matches!(tool, WorkspaceTool::Git));
            assert_eq!(
                args,
                ["config", "--local", "--get", "extensions.refStorage"]
            );
            // Keep a harmless typed tool blocked on stdin and use the native
            // reaper and work lease. The fixture owns only the custody signal
            // response, so it can refuse a stop until the caller sees the duty.
            options.stdin = StdioMode::Pipe;
            let child = self.process.spawn_workspace_tool(
                tool,
                &["hash-object".into(), "--stdin".into()],
                options,
            )?;
            let pid = child.pid;
            assert!(self.child.lock().unwrap().replace(child).is_none());
            Ok(SpawnedChild {
                pid,
                stdout: None,
                stderr: None,
                stdin: None,
                exit: self.exit.clone(),
            })
        }
    }

    #[tokio::test]
    async fn normal_assembly_reports_a_tracked_duty_before_drain_and_retains_storage() {
        let root = fixture_root();
        let git = root.path().join(".git");
        std::fs::create_dir(&git).unwrap();
        std::fs::write(git.join("config"), b"").unwrap();
        let runtime = shutdown_runtime(root.path()).await;
        let (mut owner, exit) = ExitSignal::owned_channel();
        let work = runtime.inner.work.clone();
        let tool = Arc::new(ShutdownWorkspaceTool {
            exit,
            process: SnapshotEnvProcessManager::new(environment(root.path()))
                .with_spawn_work(work.clone()),
            child: Default::default(),
        });
        let sibling = GitWorkspaceManager::new_checked(
            root.path().to_path_buf(),
            root.path().join(".orchestry"),
            tool.clone(),
        );
        let operation = sibling.changed_files_for_task(SHUTDOWN_TASK, SHUTDOWN_BRANCH);
        tokio::pin!(operation);
        // Drive the operation through ordinary spawn admission before observing
        // its duty. Admission may yield while another test holds a reservation.
        let expected = tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                assert!(
                    operation.as_mut().poll(cx).is_pending(),
                    "layout probe ended before custody registered its duty"
                );
                let duties = sibling.outstanding_duties();
                if duties.is_empty() {
                    std::task::Poll::Pending
                } else {
                    std::task::Poll::Ready(duties)
                }
            }),
        )
        .await
        .expect("workspace custody must register the synthetic tool");
        let child = tool.child.lock().unwrap().take().unwrap();
        assert_eq!(
            expected,
            [format!(
                "tool process group {} (leader unreaped)",
                child.pid
            )]
        );
        assert!(!work.is_idle(), "native reaper must own a work lease");

        let observe_custody = async {
            let signal = owner.next_request().await?;
            let sealed = runtime.inner.work.is_sealed();
            // A fresh request has no replay or seeded task. It reaches lifecycle
            // admission without spawning and resolves as blocked while custody waits.
            let lifecycle_open = match runtime.dispatch(request("custody-order")).await {
                Ok(job) => job
                    .wait()
                    .await
                    .is_ok_and(|completion| completion.blocked()),
                Err(_) => false,
            };
            let signal_kind = signal.signal();
            signal.answer(GroupSignal::Failed);
            Some((sealed, lifecycle_open, signal_kind))
        };
        let (report, observation) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(15), runtime.shutdown()),
            tokio::time::timeout(Duration::from_secs(5), observe_custody)
        );

        let repeated = if report.is_ok() {
            Some(tokio::time::timeout(Duration::from_secs(2), runtime.shutdown()).await)
        } else {
            None
        };
        let idle_at_report = work.is_idle();
        let exit_at_report = child.exit.state();
        let data = root.path().join("data");
        let retained = Arc::downgrade(&runtime.inner);
        drop(runtime);
        let owner_retained = retained.upgrade().is_some();
        let storage_locked = DataDir::acquire(&data, &holder()).is_err();

        // Release and reap the tool even if the shutdown result was late.
        drop(child.stdin);
        let outcome = tokio::time::timeout(Duration::from_secs(5), child.exit.wait())
            .await
            .expect("tracked tool must reap after EOF");
        assert!(outcome.success(), "{outcome:?}");
        tokio::time::timeout(Duration::from_secs(5), work.wait_idle())
            .await
            .expect("native reaper must release the work lease");
        let locked_without_exit_evidence = DataDir::acquire(&data, &holder()).is_err();
        owner.notify(outcome);
        let finished = tokio::time::timeout(Duration::from_secs(5), &mut operation)
            .await
            .expect("synthetic layout probe must finish")
            .unwrap_err()
            .to_string();

        let (sealed_at_custody, lifecycle_open_at_custody, signal_kind) = observation
            .expect("shutdown must reach custody while lifecycle admission remains open")
            .expect("workspace owner must receive a request");
        let report =
            report.expect("shutdown must deliver the tracked duty before waiting for idle");
        assert!(!idle_at_report);
        assert!(matches!(
            exit_at_report,
            orch_core::process::ExitState::Pending
        ));
        assert!(owner_retained, "the drain must keep the runtime alive");
        assert!(
            storage_locked,
            "storage must remain locked during the drain"
        );
        assert!(
            locked_without_exit_evidence,
            "idle work alone cannot release storage with an outstanding duty"
        );
        assert_eq!(
            repeated.unwrap().expect("repeat must reuse the drain"),
            report
        );
        reacquire(&data).await;
        assert!(retained.upgrade().is_none());
        assert!(sealed_at_custody, "seal must precede the custody request");
        assert!(
            lifecycle_open_at_custody,
            "custody must precede lifecycle shutdown"
        );
        assert!(matches!(signal_kind, Signal::Kill));
        assert_eq!(report.failed, 0);
        assert_eq!(report.workspace_outstanding, expected);
        assert!(
            finished.contains("unsupported reference storage"),
            "{finished}"
        );
        assert!(sibling.outstanding_duties().is_empty());
    }

    /// What the retained drain's join handle says, without taking it: `None` when
    /// the runtime retains no drain, otherwise whether the task has ended.
    async fn retained_drain_finished(runtime: &NativeRuntime) -> Option<bool> {
        runtime
            .retained_drain
            .lock()
            .await
            .as_ref()
            .map(tokio::task::JoinHandle::is_finished)
    }

    /// The later collection `NativeRuntime::shutdown` documents. While a tracked
    /// workspace duty is outstanding the call returns an unpopulated snapshot and an
    /// owned task keeps draining. Once custody settles, a further call on the same
    /// runtime collects what that drain actually saw. The tracked-duty test above
    /// drops the runtime before this can happen; here nothing is dropped until the
    /// collection has returned.
    #[tokio::test]
    async fn normal_assembly_collects_the_actual_drain_once_custody_settles() {
        let root = fixture_root();
        let git = root.path().join(".git");
        std::fs::create_dir(&git).unwrap();
        std::fs::write(git.join("config"), b"").unwrap();
        let runtime = shutdown_runtime(root.path()).await;
        // A transport would hold this handle; the release below must wait for it too.
        let facade = runtime.owner();
        let work = runtime.inner.work.clone();
        let data = root.path().join("data");

        // One finished job gives the real drain a count that the pending snapshot,
        // which is built from defaults, can never carry. Shared mode spawns no
        // workspace tool, so it cannot disturb the synthetic duty below.
        seed(&runtime.inner, "printf recollected-output").await;
        let job = runtime.dispatch(request("recollect")).await.unwrap();
        let completion = tokio::time::timeout(Duration::from_secs(15), job.wait())
            .await
            .expect("the seeded job must finish before shutdown")
            .unwrap();
        assert!(!completion.failed(), "{completion:?}");

        // The same synthetic tracked duty as the test above: a real stdin-blocked
        // tool under the native reaper, with custody's exit evidence held by `owner`.
        let (mut owner, exit) = ExitSignal::owned_channel();
        let tool = Arc::new(ShutdownWorkspaceTool {
            exit,
            process: SnapshotEnvProcessManager::new(environment(root.path()))
                .with_spawn_work(work.clone()),
            child: Default::default(),
        });
        let sibling = GitWorkspaceManager::new_checked(
            root.path().to_path_buf(),
            root.path().join(".orchestry"),
            tool.clone(),
        );
        let operation = sibling.changed_files_for_task(SHUTDOWN_TASK, SHUTDOWN_BRANCH);
        tokio::pin!(operation);
        let expected = tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| {
                assert!(
                    operation.as_mut().poll(cx).is_pending(),
                    "layout probe ended before custody registered its duty"
                );
                let duties = sibling.outstanding_duties();
                if duties.is_empty() {
                    std::task::Poll::Pending
                } else {
                    std::task::Poll::Ready(duties)
                }
            }),
        )
        .await
        .expect("workspace custody must register the synthetic tool");
        let child = tool.child.lock().unwrap().take().unwrap();
        assert_eq!(
            expected,
            [format!(
                "tool process group {} (leader unreaped)",
                child.pid
            )]
        );
        assert!(!work.is_idle(), "native reaper must own a work lease");

        // Pending: custody asks the tool's owner to stop it, the owner refuses, and
        // shutdown reports the duty without the drain's counts. The bound is the
        // production settle bound (10 s) plus slack; there is no seam to shorten it.
        let observe_custody = async {
            let signal = owner.next_request().await?;
            let sealed = work.is_sealed();
            let kind = signal.signal();
            signal.answer(GroupSignal::Failed);
            Some((sealed, kind))
        };
        let (pending, observation) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(15), runtime.shutdown()),
            tokio::time::timeout(Duration::from_secs(5), observe_custody)
        );
        let pending =
            pending.expect("shutdown must deliver the tracked duty before waiting for idle");
        let (sealed_at_custody, signal_kind) = observation
            .expect("custody shutdown must reach the tool's owner")
            .expect("the owner's request channel must stay open");
        assert!(sealed_at_custody, "seal must precede the custody request");
        assert!(matches!(signal_kind, Signal::Kill));
        assert_eq!(pending.workspace_outstanding, expected);
        assert_eq!(
            (pending.completed, pending.failed, pending.restart_remaining),
            (0, 0, 0),
            "the pending snapshot carries no drain counts"
        );
        assert_eq!(
            retained_drain_finished(&runtime).await,
            Some(false),
            "the pending report must leave a live drain with the owner"
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), runtime.shutdown())
                .await
                .expect("a repeat while pending must not wait for the drain"),
            pending
        );

        // Everything the drain waits on by itself is now done: the tool has exited
        // for real and its work lease is released. Custody has no exit evidence yet,
        // so there is still nothing to collect.
        drop(child.stdin);
        let outcome = tokio::time::timeout(Duration::from_secs(5), child.exit.wait())
            .await
            .expect("tracked tool must reap after EOF");
        assert!(outcome.success(), "{outcome:?}");
        tokio::time::timeout(Duration::from_secs(5), work.wait_idle())
            .await
            .expect("native reaper must release the work lease");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), runtime.shutdown())
                .await
                .expect("an unsettled duty must not make the call wait for the drain"),
            pending,
            "idle work alone must not release the collection"
        );
        assert_eq!(retained_drain_finished(&runtime).await, Some(false));
        assert!(
            DataDir::acquire(&data, &holder()).is_err(),
            "storage must stay locked while the drain is retained"
        );

        // Settle: publish the exit evidence and let the layout probe finish.
        owner.notify(outcome);
        let finished = tokio::time::timeout(Duration::from_secs(5), &mut operation)
            .await
            .expect("synthetic layout probe must finish")
            .unwrap_err()
            .to_string();
        assert!(
            finished.contains("unsupported reference storage"),
            "{finished}"
        );
        assert!(sibling.outstanding_duties().is_empty());

        // Collect: the same runtime now returns the drain's own result, which has
        // a completed job and no outstanding duty, so it is neither the pending
        // snapshot nor an unpopulated default. The retained handle is consumed.
        let collected = tokio::time::timeout(Duration::from_secs(15), runtime.shutdown())
            .await
            .expect("collection must await the retained drain, not start another");
        assert_eq!(
            collected,
            NativeShutdown {
                completed: 1,
                failed: 0,
                restart_remaining: 0,
                workspace_outstanding: vec![],
            }
        );
        assert_ne!(collected, pending);
        assert_eq!(retained_drain_finished(&runtime).await, None);

        // Release: collecting settles the work but does not release the storage;
        // dropping every handle does, and nothing keeps the owner alive after it.
        assert!(
            DataDir::acquire(&data, &holder()).is_err(),
            "collection alone must not release the data lock"
        );
        let owner_alive = Arc::downgrade(&runtime.inner);
        drop(runtime);
        drop(facade);
        reacquire(&data).await;
        assert!(owner_alive.upgrade().is_none());
    }

    fn caller() -> Caller {
        Caller {
            project: "synthetic-assembly".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        }
    }
    pub(super) fn holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic".into(),
        }
    }
    /// Let the existing outbound fixture exercise the public composition seam.
    pub(super) fn runtime_over(engine: Inactive) -> NativeRuntime {
        NativeRuntime::over(engine)
    }

    async fn automatic_fixture(enabled: bool) -> (tempfile::TempDir, NativeRuntime) {
        struct NeverSample;
        #[async_trait::async_trait]
        impl DiskProbe for NeverSample {
            async fn space(&self, _: &Path) -> io::Result<FilesystemSpace> {
                panic!("the proof must stop before the disk sample");
            }
        }

        let root = fixture_root();
        orch_core::test_support::assert_hermetic(root.path());
        std::fs::create_dir(root.path().join(".orchestry")).expect("invented project");
        let data_path = root.path().join("data");
        let data = Arc::new(DataDir::acquire(&data_path, &holder()).expect("invented data lock"));
        let runtime = NativeRuntime::build(
            root.path().to_path_buf(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .expect("build inactive runtime");
        let controls = Arc::new(crate::joined_controls::Controls::new(
            std::time::Instant::now,
        ));
        runtime
            .serve_dispatch(controls.clone(), false, Some(enabled), None)
            .await
            .expect("install saved switch writer");
        runtime
            .install_launches(Arc::new(NeverSample))
            .expect("install launch routes");
        controls.step(|book, seen| book.activate(seen));
        (root, runtime)
    }

    #[tokio::test]
    async fn a_lost_automatic_transition_is_counted_after_stop_joins_it() {
        let (root, runtime) = automatic_fixture(false).await;
        let handle = runtime.joined_request_handle();
        handle.start_automatic().expect("start retained loop");
        runtime.inner.transitions.abort_all();
        assert!(
            handle.start_automatic().is_err(),
            "loss does not reopen installation"
        );
        let mut stop = runtime.stop();
        let report = tokio::time::timeout(std::time::Duration::from_secs(30), stop.wait())
            .await
            .expect("stop joins the lost loop")
            .as_ref()
            .expect("storage closed and the directory was released");
        assert_eq!(report.failed, 1);
        let _data = DataDir::acquire(&root.path().join("data"), &holder())
            .expect("stop released the data lock");
    }

    #[tokio::test]
    async fn stop_cuts_the_automatic_planning_wait_and_closes_storage() {
        let (root, runtime) = automatic_fixture(true).await;
        let (enter, entered) = oneshot::channel();
        *runtime
            .inner
            .launch_routes
            .get()
            .expect("installed routes")
            .planning
            .lock()
            .expect("held planning probe") = Some(enter);
        let handle = runtime.joined_request_handle();
        handle.start_automatic().expect("start retained loop");
        handle.wake_automatic();
        tokio::time::timeout(std::time::Duration::from_secs(30), entered)
            .await
            .expect("loop entered planning")
            .expect("planning signal");
        let mut stop = runtime.stop();
        let report = tokio::time::timeout(std::time::Duration::from_secs(30), stop.wait())
            .await
            .expect("Stop cuts planning")
            .as_ref()
            .expect("storage closed");
        assert_eq!((report.completed, report.failed), (0, 0));
        let _data = DataDir::acquire(&root.path().join("data"), &holder())
            .expect("stop released the data lock");
    }
    pub(super) async fn reacquire(path: &std::path::Path) -> Arc<DataDir> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(data) = DataDir::acquire(path, &holder()) {
                    break Arc::new(data);
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("previous storage workers must release their data lock")
    }
    pub(super) fn fixture_root() -> tempfile::TempDir {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        use std::path::Component;

        let parent = std::env::temp_dir();
        assert!(parent.is_absolute(), "fixture TMPDIR must be absolute");
        // Linux reports real, effective, saved and filesystem UIDs in that order.
        let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
        let uid: u32 = status
            .lines()
            .find_map(|line| line.strip_prefix("Uid:"))
            .and_then(|ids| ids.split_whitespace().nth(1))
            .expect("effective UID in procfs")
            .parse()
            .unwrap();
        let mut checked = PathBuf::new();
        for part in parent.components() {
            assert!(matches!(part, Component::RootDir | Component::Normal(_)));
            checked.push(part);
            let meta = std::fs::symlink_metadata(&checked).unwrap();
            assert!(meta.is_dir(), "fixture ancestor must be a real directory");
            assert!(meta.uid() == 0 || meta.uid() == uid, "untrusted owner");
            assert!(
                meta.mode() & 0o022 == 0 || meta.mode() & 0o1000 != 0,
                "writable fixture ancestor requires the sticky bit"
            );
        }
        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(checked)
            .unwrap();
        let meta = std::fs::symlink_metadata(root.path()).unwrap();
        assert!(meta.is_dir());
        assert_eq!(meta.uid(), uid);
        assert_eq!(meta.mode() & 0o7777, 0o700);
        root
    }
    pub(super) fn image(root: &std::path::Path) -> PathBuf {
        let image = root.join("held-image");
        crate::container::held_image::place(&image);
        image
    }
    pub(super) fn seams(root: &std::path::Path) -> super::super::EngineSeams {
        super::super::EngineSeams {
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..Default::default()
        }
    }
    pub(super) fn environment(root: &std::path::Path) -> EnvSnapshot {
        use std::os::unix::fs::PermissionsExt;
        assert!(root.is_absolute(), "fixture PATH requires an absolute root");
        let path = std::env::join_paths([root]).expect("fixture root must be one PATH entry");
        let alias = root.join("bash");
        std::fs::write(&alias, b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").unwrap();
        std::fs::set_permissions(alias, std::fs::Permissions::from_mode(0o700)).unwrap();
        for name in [
            "claude",
            "codex",
            "cursor",
            "cursor-agent",
            "agent",
            "opencode",
            "pi",
            "grok",
            "agy",
        ] {
            let shim = root.join(name);
            std::fs::write(
                &shim,
                b"#!/bin/sh\nprintf '%s\\n' \"$@\" > refused-argv\nexit 97\n",
            )
            .unwrap();
            std::fs::set_permissions(shim, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        EnvSnapshot {
            base: vec![
                ("PATH".into(), path),
                ("HOME".into(), root.as_os_str().into()),
            ],
            forced: vec![],
        }
    }
    async fn seed(engine: &Inactive, command: &str) {
        let command = command.to_owned();
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_asm0001".into();
                task.status = TaskStatus::Todo;
                task.attempts = 0;
                task.assignee = None;
                task.workspace_mode = Some(WorkspaceMode::Shared);
                u.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "assembly-agent".into();
                agent.adapter = "shell".into();
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some(command);
                u.create(Entity::Agent(Box::new(agent)))?;
                Ok(())
            })
            .await
            .unwrap();
    }
    fn request(key: &str) -> crate::orchestrator::lifecycle_v2::assembly::Request {
        crate::orchestrator::lifecycle_v2::assembly::Request {
            task: "tsk_asm0001".into(),
            agent: "assembly-agent".into(),
            key: format!("synthetic-assembly-{key}"),
            explicit: false,
        }
    }

    #[tokio::test]
    async fn r37_native_assembly_cancels_an_unleased_task() {
        use crate::orchestrator::lifecycle_v2::cancel::{Outcome, Request};
        use orch_core::store::{Record, Revision};

        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let engine = build_inactive_sqlite(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        seed(&engine, "printf unexpected > forbidden-marker").await;
        let cancel = Request {
            task: "tsk_asm0001".into(),
            revision: Revision::ONE,
            key: "synthetic-cancel-assembly".into(),
        };
        assert_eq!(
            engine
                .lifecycle
                .cancel_unleased(cancel.clone())
                .await
                .unwrap(),
            Outcome::Cancelled
        );
        assert_eq!(
            engine.lifecycle.cancel_unleased(cancel).await.unwrap(),
            Outcome::Replay
        );
        let view = engine.storage.read(caller()).await.unwrap();
        assert!(matches!(
            view.get(EntityKind::Task, "tsk_asm0001").await.unwrap(),
            Some(Record { entity: Entity::Task(task), .. })
                if task.status == TaskStatus::Cancelled
        ));
        assert!(view.read_pending_intents(0, 10).await.unwrap().is_empty());
        drop(view);
        assert_eq!(engine.shutdown().await.failed(), 0);
        assert!(!root.path().join("forbidden-marker").exists());
    }

    mod cancel_receipt {
        use super::*;
        use crate::orchestrator::lifecycle_v2::cancel::{self, Order, Outcome, Request, Seen};
        use orch_core::store::{
            Record, Revision,
            intents::{Intent, IntentPayload},
            leases::{ClaimOutcome, NewLease},
            retries::Retry,
        };
        use orch_core::test_support::{clock::FixedClock, make_agent, make_run, make_task};
        use orch_domain::RunStatus;
        use orch_infra::sqlite::WriteOutcome;

        const TASK: &str = "tsk_cancel";
        const AGENT: &str = "agt_cancel";
        const RUN: &str = "run_cancel";
        const KEY: &str = "synthetic-assembly-cancel-receipt";
        const NOW: i64 = 1_000;

        async fn fixture() -> (tempfile::TempDir, NativeRuntime, CommitControl) {
            let root = fixture_root();
            std::fs::create_dir(root.path().join(".orchestry")).expect("create the fixture marker");
            let data = Arc::new(
                DataDir::acquire(&root.path().join("data"), &holder()).expect("open fixture data"),
            );
            let (send, faults) = std::sync::mpsc::channel();
            let engine = Box::pin(build_with_seam(
                root.path().into(),
                data,
                caller(),
                image(root.path()),
                environment(root.path()),
                super::super::super::EngineSeams {
                    clock: Arc::new(FixedClock::at(NOW)),
                    ..seams(root.path())
                },
                ElapsedSeam::default(),
                TestSeam {
                    faults: Some(send),
                    ..Default::default()
                },
            ))
            .await
            .expect("assemble an invented owner");
            let control = faults
                .try_recv()
                .expect("assembly supplied a fault control");
            engine
                .storage
                .transaction(caller(), Lane::Entities, |unit| {
                    let mut task = make_task();
                    task.id = TASK.into();
                    task.status = TaskStatus::InProgress;
                    unit.create(Entity::Task(Box::new(task)))?;

                    let mut agent = make_agent();
                    agent.id = AGENT.into();
                    agent.status = AgentStatus::Running;
                    agent.current_task = Some(TASK.into());
                    unit.create(Entity::Agent(Box::new(agent)))?;

                    let mut run = make_run();
                    run.id = RUN.into();
                    run.task_id = TASK.into();
                    run.agent_id = AGENT.into();
                    run.status = RunStatus::Running;
                    // Outside Linux's PID range. The test only inspects the stop intent.
                    run.pid = Some(4_194_305);
                    run.workspace_path = "invented-workspace".into();
                    unit.create(Entity::Run(Box::new(run)))?;
                    let claim = unit.claim_lease(
                        &NewLease {
                            task: TASK.into(),
                            agent: AGENT.into(),
                            run: RUN.into(),
                        },
                        NOW,
                    )?;
                    assert!(matches!(claim, ClaimOutcome::Granted(_)));
                    unit.put_retry(&Retry {
                        task: TASK.into(),
                        attempt: 2,
                        due_at: NOW,
                        error: "invented retry".into(),
                    })?;
                    Ok(())
                })
                .await
                .expect("seed one leased cancellation and its retry");
            (root, NativeRuntime::over(engine), control)
        }

        /// A read-back that finds the row, as it would after an unsynced COMMIT.
        struct ReadBack;

        #[async_trait::async_trait]
        impl orch_core::store::CommitEvidence for ReadBack {
            async fn committed(
                &self,
                _: &dyn orch_core::store::ReadSnapshot,
            ) -> orch_core::store::Result<bool> {
                Ok(true)
            }
        }

        /// The composed warning write is the synced one: a row that is merely
        /// read back admits no merge.
        #[tokio::test]
        async fn an_unknown_commit_of_the_merge_warning_is_refused() {
            let (_root, runtime, faults) = fixture().await;
            faults
                .arm(CommitFault::CommittedUnknown)
                .expect("arm the COMMIT");
            let result = crate::orchestrator::lifecycle_v2::assembly::MergeMarkers::write_synced(
                runtime.inner.storage.as_ref(),
                caller(),
                Box::new(|unit| {
                    let row = unit.get(EntityKind::Run, RUN)?.expect("the run");
                    unit.update(row.entity, row.revision).map(drop)
                }),
                Arc::new(ReadBack),
            )
            .await;
            assert!(
                matches!(result, Err(orch_core::store::StoreError::Backend(_))),
                "{result:?}"
            );
        }

        /// #1591: the refusal is committed under the key, its reply is lost with
        /// the daemon, and the next daemon answers the same key from the row.
        /// The owner dispatches nothing: the cancel is told what it saw.
        #[tokio::test]
        async fn a_committed_merge_refusal_replays_after_daemon_restart() {
            let (root, runtime, _faults) = fixture().await;
            let warning = format!("{}invented", orch_domain::Run::MERGE_STARTED_PREFIX);
            let settled = warning.clone();
            runtime
                .inner
                .storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let mut task = unit.get(EntityKind::Task, TASK)?.expect("the task");
                    let Entity::Task(value) = &mut task.entity else {
                        panic!("a task row");
                    };
                    value.status = TaskStatus::Review;
                    unit.update(task.entity, task.revision)?;

                    let mut agent = unit.get(EntityKind::Agent, AGENT)?.expect("the agent");
                    let Entity::Agent(value) = &mut agent.entity else {
                        panic!("an agent row");
                    };
                    value.status = AgentStatus::Idle;
                    value.current_task = None;
                    unit.update(agent.entity, agent.revision)?;

                    let mut run = unit.get(EntityKind::Run, RUN)?.expect("the run");
                    let Entity::Run(value) = &mut run.entity else {
                        panic!("a run row");
                    };
                    value.status = RunStatus::Failed;
                    value.finished_at = Some(value.started_at.clone());
                    value.error = Some(settled);
                    unit.update(run.entity, run.revision)?;

                    let lease = unit.get_lease(TASK)?.expect("the lease");
                    unit.release_lease(TASK, &lease.lineage, lease.epoch)?;
                    unit.delete_retry(TASK)?;
                    Ok(())
                })
                .await
                .expect("settle the run that kept its merge warning");

            let body =
                serde_json::to_vec(&(TASK, Some(Revision::ONE))).expect("encode the R37 key input");
            let mut order = Order::from(standalone_request());
            order.hash = Some(crate::container::held_launch::request_hash(&body));
            order.caller = Some(caller());
            order.seen.observed(RUN);
            let refusal = Box::pin(runtime.inner.lifecycle.cancel_unleased(order))
                .await
                .expect("the waiting cancel is refused");
            let Outcome::MergeConflict(conflict) = refusal else {
                panic!("the waiting cancel must be refused: {refusal:?}");
            };
            assert_eq!(conflict, format!("Task is review; {warning}"));
            // The reply goes no further than the daemon that committed it.

            let mut stop = runtime.stop();
            assert_eq!(
                stop.wait().await.as_ref().expect("the owner stops").failed,
                0
            );
            let data = Arc::new(
                DataDir::acquire(&root.path().join("data"), &holder())
                    .expect("reopen the stopped fixture"),
            );
            let engine = Box::pin(build_with_seam(
                root.path().into(),
                data,
                caller(),
                image(root.path()),
                environment(root.path()),
                super::super::super::EngineSeams {
                    clock: Arc::new(FixedClock::at(NOW)),
                    ..seams(root.path())
                },
                ElapsedSeam::default(),
                TestSeam::default(),
            ))
            .await
            .expect("assemble the next owner");
            let restarted = NativeRuntime::over(engine);
            let TaskCancelled::MergeConflict(replayed) = Box::pin(joined(&restarted, None)).await
            else {
                panic!("the same key must replay the refusal");
            };
            assert_eq!(replayed, conflict);

            let view = restarted
                .inner
                .storage
                .read(caller())
                .await
                .expect("read after the replay");
            let task = view
                .get(EntityKind::Task, TASK)
                .await
                .expect("read task")
                .expect("task remains");
            assert!(
                matches!(&task.entity, Entity::Task(task) if task.status == TaskStatus::Review)
            );
            drop(view);
            let mut stop = restarted.stop();
            assert_eq!(
                stop.wait()
                    .await
                    .as_ref()
                    .expect("the next owner stops")
                    .failed,
                0
            );
        }

        fn standalone_request() -> Request {
            Request {
                task: TASK.into(),
                revision: Revision::ONE,
                key: KEY.into(),
            }
        }

        async fn standalone(
            runtime: &NativeRuntime,
            fault: CommitControl,
        ) -> std::result::Result<Outcome, cancel::Error> {
            let mut order = Order::from(standalone_request());
            let encode = order.result;
            order.result = Box::new(move |task, revision| {
                fault
                    .arm(CommitFault::CommittedUnknown)
                    .expect("arm the settling COMMIT");
                encode(task, revision)
            });
            runtime.inner.lifecycle.cancel_unleased(order).await
        }

        async fn joined(runtime: &NativeRuntime, fault: Option<CommitControl>) -> TaskCancelled {
            let body =
                serde_json::to_vec(&(TASK, Some(Revision::ONE))).expect("encode the R37 key input");
            runtime
                .cancel_task(
                    caller(),
                    CancelTask {
                        task: TASK.into(),
                        expected: Some(Revision::ONE),
                        key: Some(KEY.into()),
                        hash: crate::container::held_launch::request_hash(&body),
                        encode: Box::new(move |_, _| {
                            if let Some(control) = fault {
                                control
                                    .arm(CommitFault::CommittedUnknown)
                                    .expect("arm the settling COMMIT");
                            }
                            Ok("cancelled".into())
                        }),
                        watch: Box::new(|work| work),
                    },
                )
                .await
                .expect("the owner admits cancellation")
        }

        async fn cancelled(storage: &SqliteStorage) -> (Record, Record, Record, Intent) {
            let view = storage.read(caller()).await.expect("read the fixture");
            let task = view
                .get(EntityKind::Task, TASK)
                .await
                .expect("read task")
                .expect("task remains");
            let agent = view
                .get(EntityKind::Agent, AGENT)
                .await
                .expect("read agent")
                .expect("agent remains");
            let run = view
                .get(EntityKind::Run, RUN)
                .await
                .expect("read run")
                .expect("run remains");
            assert_eq!(task.revision.get(), 2);
            assert_eq!(agent.revision.get(), 2);
            assert_eq!(run.revision.get(), 2);
            assert!(
                matches!(&task.entity, Entity::Task(task) if task.status == TaskStatus::Cancelled)
            );
            assert!(matches!(&agent.entity, Entity::Agent(agent)
                if agent.status == AgentStatus::Idle && agent.current_task.is_none()));
            assert!(matches!(&run.entity, Entity::Run(run)
                if run.status == RunStatus::Cancelled && run.finished_at.is_some()));
            assert!(view.read_retry(TASK).await.expect("read retry").is_none());
            assert!(view.read_leases().await.expect("read leases").is_empty());
            let intents = view
                .read_pending_intents(0, 10)
                .await
                .expect("read stop intents");
            let [intent] = intents.as_slice() else {
                panic!("cancellation must store exactly one pending stop: {intents:?}");
            };
            assert_eq!(
                intent.payload,
                IntentPayload::ProcessStop { run: RUN.into() }
            );
            (task, agent, run, intent.clone())
        }

        #[tokio::test]
        async fn r37_joined_and_standalone_cancel_agree_after_an_uncertain_commit() {
            tokio::time::timeout(
                std::time::Duration::from_secs(60),
                compare_uncertain_cancellation(),
            )
            .await
            .expect("R37 cancellation comparison did not finish within 60 seconds");
        }

        async fn compare_uncertain_cancellation() {
            let (direct_root, direct, direct_fault) = Box::pin(fixture()).await;
            let (joined_root, owner, joined_fault) = Box::pin(fixture()).await;
            let Err(cancel::Error::Store(expected)) =
                Box::pin(standalone(&direct, direct_fault)).await
            else {
                panic!("the standalone R37 writer must lose certainty");
            };
            let TaskCancelled::Failed {
                error,
                outcome: Some(WriteOutcome::Unknown),
            } = Box::pin(joined(&owner, Some(joined_fault))).await
            else {
                panic!("the joined R37 writer must report an unknown commit");
            };
            assert_eq!(format!("{error:?}"), format!("{expected:?}"));
            let committed = Box::pin(cancelled(&direct.inner.storage)).await;
            assert_eq!(Box::pin(cancelled(&owner.inner.storage)).await, committed);

            // The legacy and joined keys both retain the real cancellation's answer.
            let mut replay = Order::from(standalone_request());
            let seen = Arc::new(Seen::default());
            replay.seen = Arc::clone(&seen);
            assert_eq!(
                Box::pin(direct.inner.lifecycle.cancel_unleased(replay))
                    .await
                    .expect("standalone replay settles"),
                Outcome::Replay
            );
            let TaskCancelled::Replayed(reply) = Box::pin(joined(&owner, None)).await else {
                panic!("the joined key must replay");
            };
            assert_eq!(reply.as_deref(), Some("cancelled"));
            assert_eq!(seen.stored.get(), Some(&reply));

            for (root, runtime) in [(direct_root, direct), (joined_root, owner)] {
                let mut stop = runtime.stop();
                assert_eq!(
                    stop.wait().await.as_ref().expect("the owner stops").failed,
                    0
                );
                let data = Arc::new(
                    DataDir::acquire(&root.path().join("data"), &holder())
                        .expect("reopen the stopped fixture"),
                );
                let storage = SqliteStorage::open(data, StorageOptions::default())
                    .expect("open the same SQLite database");
                assert_eq!(Box::pin(cancelled(&storage)).await, committed);
                storage.close().await.expect("close the reopened fixture");
            }
        }
    }

    #[tokio::test]
    async fn normal_assembly_owns_native_finish_replay_and_shutdown() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let path = root.path().join("data");
        let data = Arc::new(DataDir::acquire(&path, &holder()).unwrap());
        let engine = build_inactive_sqlite(
            root.path().into(),
            data.clone(),
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        drop(data);
        assert!(DataDir::acquire(&path, &holder()).is_err());
        seed(&engine, "printf assembled-output").await;
        assert!(engine.probe("missing").await.is_err());
        assert!(engine.probe("assembly-agent").await.unwrap().ok);
        let response = engine
            .lifecycle
            .dispatch(request("native-finish"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(!response.failed(), "{response:?}");
        let report = engine.lifecycle.drain().await;
        assert_eq!(report.failed(), 0, "{report:?}");
        assert_eq!(report.completed(), 1, "{report:?}");
        let view = engine.storage.read(caller()).await.unwrap();
        let row = view
            .get(EntityKind::Task, "tsk_asm0001")
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(row.entity,Entity::Task(t) if t.status==TaskStatus::Review));
        drop(view);
        engine
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Agent, "assembly-agent")?.unwrap();
                let mut entity = row.entity;
                if let Entity::Agent(a) = &mut entity {
                    a.status = AgentStatus::Disabled;
                }
                u.update(entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let replay = engine
            .lifecycle
            .dispatch(request("native-finish"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(replay.replayed(), "{replay:?}");
        let refused = engine
            .lifecycle
            .dispatch(request("new-refused"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(refused.blocked(), "{refused:?}");
        let report = engine.shutdown().await;
        assert_eq!(report.failed(), 0, "{report:?}");
        assert!(
            engine
                .lifecycle
                .dispatch(request("after-shutdown"))
                .await
                .is_err()
        );
        assert!(engine.probe("assembly-agent").await.is_err());
        drop(engine);
        drop(reacquire(&path).await);
        normal_deadlines().await;
    }

    /// Hang guard for one deadline case's settlement and for the cancel case's
    /// start marker. It is not a measurement: every case ends on an observable
    /// event (the job's settlement, the child's start marker) and the assertions
    /// check which outcome the engine recorded, never how long it took.
    const SETTLEMENT_OUTER: std::time::Duration = std::time::Duration::from_secs(120);

    /// Signals and ordering per case: the configured deadline (400 ms) fires while
    /// the child is still silent or still producing output, the engine stops and
    /// reaps that child, and only then settles the job. The child outlives any
    /// plausible scheduling delay, so a loaded host can delay the deadline but
    /// can never let the child finish first and turn the case into a success.
    async fn normal_deadlines() {
        for (case, command, timeout, stall, expected, message) in [
            (
                "timeout",
                "for i in $(/usr/bin/seq 1 20000); do printf 'active\\n'; /usr/bin/sleep 0.03; done",
                400,
                2000,
                orch_domain::RunStatus::TimedOut,
                Some("Agent execution timed out"),
            ),
            (
                "stall",
                "printf started > deadline-started; /usr/bin/sleep 600",
                10000,
                400,
                orch_domain::RunStatus::Failed,
                Some("Agent stalled (no events)"),
            ),
            (
                "activity",
                "for i in 1 2 3 4 5; do printf 'active\\n'; /usr/bin/sleep 0.1; done",
                10000,
                400,
                orch_domain::RunStatus::Succeeded,
                None,
            ),
            (
                "timeout_final",
                "printf started > deadline-started; /usr/bin/sleep 600",
                400,
                2000,
                orch_domain::RunStatus::TimedOut,
                Some("Agent execution timed out"),
            ),
            (
                "override",
                "printf started > deadline-started; /usr/bin/sleep 600",
                10000,
                10000,
                orch_domain::RunStatus::TimedOut,
                Some("Agent execution timed out"),
            ),
            (
                "cancel",
                "printf started > deadline-started; /usr/bin/sleep 600",
                10000,
                10000,
                orch_domain::RunStatus::Cancelled,
                None,
            ),
        ] {
            let root = fixture_root();
            std::fs::create_dir(root.path().join(".orchestry")).unwrap();
            std::fs::write(
                root.path().join(".orchestry/config.yml"),
                format!(
                    "defaults: {{agent: {{timeout_ms: {timeout}, stall_timeout_ms: {stall}}}}}\n"
                ),
            )
            .unwrap();
            let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
            let engine = build_inactive_sqlite(
                root.path().into(),
                data,
                caller(),
                image(root.path()),
                environment(root.path()),
                seams(root.path()),
            )
            .await
            .unwrap();
            seed(&engine, command).await;
            engine
                .storage
                .transaction(caller(), Lane::Entities, move |u| {
                    let row = u.get(EntityKind::Agent, "assembly-agent")?.unwrap();
                    let mut entity = row.entity;
                    if let Entity::Agent(agent) = &mut entity {
                        agent.config.timeout_ms = (case == "override").then_some(400);
                        agent.config.stall_timeout_ms = None;
                    }
                    u.update(entity, row.revision)?;
                    if case == "timeout_final" {
                        let row = u.get(EntityKind::Task, "tsk_asm0001")?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            panic!()
                        };
                        task.attempts = task.max_attempts - 1;
                        u.update(Entity::Task(task), row.revision)?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            let job = engine.lifecycle.dispatch(request(case)).await.unwrap();
            if case == "cancel" {
                // The signal is the child's own start marker; the bound is a hang guard.
                tokio::time::timeout(SETTLEMENT_OUTER, async {
                    while !root.path().join("deadline-started").exists() {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                assert!(engine.lifecycle.cancel("tsk_asm0001").await);
            }
            let response = match tokio::time::timeout(SETTLEMENT_OUTER, job.wait()).await {
                Ok(response) => response.unwrap(),
                Err(_) => {
                    engine.lifecycle.cancel("tsk_asm0001").await;
                    engine.shutdown().await;
                    panic!("{case}: native deadline did not settle");
                }
            };
            assert!(!response.failed(), "{case}: {response:?}");
            let view = engine.storage.read(caller()).await.unwrap();
            let runs = view
                .list(
                    &orch_core::store::Filter::Runs {
                        task: Some("tsk_asm0001".into()),
                        agent: None,
                        finished_since: None,
                    },
                    &Default::default(),
                )
                .await
                .unwrap();
            assert_eq!(runs.items.len(), 1);
            let Entity::Run(run) = &runs.items[0].entity else {
                panic!()
            };
            assert!(run.process_start.is_some());
            assert!(
                orch_infra::clock::observe_local_process(run.pid.unwrap()).is_err(),
                "{case}: original process must be reaped before settlement"
            );
            assert!(view.read_leases().await.unwrap().is_empty(), "{case}");
            assert_eq!(run.status, expected, "{case}: {run:?}");
            assert_eq!(run.error.as_deref(), message, "{case}");
            if expected == orch_domain::RunStatus::TimedOut {
                assert_eq!(run.error_kind, Some(orch_domain::AdapterErrorKind::Timeout));
            }
            let task = view
                .get(EntityKind::Task, "tsk_asm0001")
                .await
                .unwrap()
                .unwrap();
            let Entity::Task(task) = task.entity else {
                panic!()
            };
            let retry = expected == orch_domain::RunStatus::Failed
                || (expected == orch_domain::RunStatus::TimedOut && case != "timeout_final");
            assert_eq!(
                view.read_retry("tsk_asm0001").await.unwrap().is_some(),
                retry,
                "{case}"
            );
            assert_eq!(
                task.status,
                if retry {
                    TaskStatus::Retrying
                } else if case == "timeout_final" {
                    TaskStatus::Failed
                } else if case == "cancel" {
                    TaskStatus::Cancelled
                } else {
                    TaskStatus::Review
                },
                "{case}"
            );
            let before = runs.items[0].clone();
            drop(view);
            assert!(
                engine
                    .lifecycle
                    .dispatch(request(case))
                    .await
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .replayed()
            );
            let view = engine.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.get(EntityKind::Run, before.entity.id()).await.unwrap(),
                Some(before),
                "{case}"
            );
            drop(view);
            assert_eq!(engine.shutdown().await.failed(), 0);
            eprintln!(
                "NATIVE_DEADLINE {case} reaped=true lease_released=true retry_checked=true replay_unchanged=true"
            );
        }
    }

    #[tokio::test]
    async fn normal_assembly_retains_caller_lost_job_through_shutdown() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let engine = build_inactive_sqlite(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        seed(
            &engine,
            "printf owned-output > lost-started; /usr/bin/sleep 30",
        )
        .await;
        let job = engine
            .lifecycle
            .dispatch(request("lost-caller"))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !root.path().join("lost-started").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        drop(job);
        let report = engine.shutdown().await;
        assert_eq!(report.failed(), 0, "{report:?}");
        assert_eq!(report.completed(), 1, "{report:?}");
        assert!(
            engine
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_leases()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn normal_assembly_refuses_non_owner_and_ignores_the_file_agent_limit() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let mut denied = caller();
        denied.principal = Principal::Worker {
            identity: "worker".into(),
        };
        assert!(
            build_inactive_sqlite(
                root.path().into(),
                data.clone(),
                denied,
                image(root.path()),
                environment(root.path()),
                seams(root.path())
            )
            .await
            .is_err()
        );
        drop(data);
        // The file daemon reads 0 as "start nothing" and 2 as its limit. Neither
        // bounds this runtime: each claim reads the project's stored limit, which
        // may be higher and may change after assembly.
        for value in [0, 2] {
            std::fs::write(
                root.path().join(".orchestry/config.yml"),
                format!("scheduling:\n  max_concurrent_agents: {value}\n"),
            )
            .unwrap();
            let data = root.path().join(format!("data-{value}"));
            let runtime = build_inactive_sqlite(
                root.path().into(),
                Arc::new(DataDir::acquire(&data, &holder()).unwrap()),
                caller(),
                image(root.path()),
                environment(root.path()),
                seams(root.path()),
            )
            .await
            .unwrap();
            assert_eq!(
                runtime.lifecycle.launch_permits(),
                tokio::sync::Semaphore::MAX_PERMITS,
                "{value}"
            );
            runtime.shutdown().await;
        }
    }
    #[tokio::test]
    async fn normal_assembly_consumes_trusted_context_goal_mailbox_and_retry() {
        use orch_core::store::{
            events::SequencedEvent,
            leases::{ClaimOutcome, NewLease},
        };
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        std::fs::write(root.path().join(".orchestry/config.yml"), r#"project:
  name: assembled-project
prompt:
  template: '{{ project.name }}|{{ attempt }}|{{ retry.previous_error }}|{{ retry.previous_output }}|{{ feedback }}|{{ goal.title }}|{{ goal.progress }}|{% for m in messages %}{{ m.body }}{% endfor %}|{% for c in shared_context %}{{ c[1] }}{% endfor %}'
defaults:
  agent:
    timeout_ms: 4321
    max_turns: 7
"#).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let engine = build_inactive_sqlite(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        seed(
            &engine,
            r#"printf '%s' "$ORCHESTRY_TASK_PROMPT" > captured-prompt"#,
        )
        .await;
        engine
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Task, "tsk_asm0001")?.unwrap();
                let mut entity = row.entity;
                if let Entity::Task(t) = &mut entity {
                    t.attempts = 1;
                    t.goal_id = Some("goal_assembly".into());
                    t.feedback = Some("trusted-feedback".into());
                }
                u.update(entity, row.revision)?;
                let row = u.get(EntityKind::Agent, "assembly-agent")?.unwrap();
                let mut entity = row.entity;
                if let Entity::Agent(a) = &mut entity {
                    a.config.timeout_ms = None;
                    a.config.max_turns = None;
                }
                u.update(entity, row.revision)?;
                u.create(Entity::Goal(Box::new(orch_domain::Goal {
                    id: "goal_assembly".into(),
                    title: "trusted-goal".into(),
                    description: "goal-detail".into(),
                    status: orch_domain::GoalStatus::Active,
                    assignee: None,
                    created_at: "2025-01-01T00:00:00.000Z".into(),
                    updated_at: None,
                })))?;
                for (key, value, expires) in [
                    ("goal_assembly-progress", "trusted-progress", None),
                    ("all-agents", "trusted-context", None),
                    (
                        "expired",
                        "expired-context",
                        Some("2020-01-01T00:00:00.000Z"),
                    ),
                ] {
                    u.create(Entity::Context(orch_core::storage::ContextEntry {
                        key: key.into(),
                        value: value.into(),
                        created_at: "2025-01-01T00:00:00.000Z".into(),
                        updated_at: "2025-01-01T00:00:00.000Z".into(),
                        ttl_ms: None,
                        expires_at: expires.map(str::to_owned),
                    }))?;
                }
                for (id, to, body, expires) in [
                    ("msg_assembly", "assembly-agent", "trusted-mail", None),
                    ("msg_other", "other-agent", "other-mail", None),
                    (
                        "msg_expired",
                        "assembly-agent",
                        "expired-mail",
                        Some("2020-01-01T00:00:00.000Z"),
                    ),
                ] {
                    u.create(Entity::Message(Box::new(orch_domain::Message {
                        id: id.into(),
                        channel: orch_domain::MessageChannel::Direct,
                        from_agent_id: "sender".into(),
                        to_agent_id: Some(to.into()),
                        subject: "trusted-subject".into(),
                        body: body.into(),
                        created_at: "2025-01-01T00:00:00.000Z".into(),
                        expires_at: expires.map(str::to_owned),
                        status: orch_domain::MessageStatus::Pending,
                        delivered_at: None,
                        team_id: None,
                        reply_to: None,
                    })))?;
                }
                let mut run = orch_core::test_support::make_run();
                run.id = "run_previous".into();
                run.task_id = "tsk_asm0001".into();
                run.agent_id = "assembly-agent".into();
                run.status = orch_domain::RunStatus::Failed;
                run.finished_at = Some("2025-01-01T00:00:01.000Z".into());
                run.error = Some("trusted-retry-error".into());
                u.create(Entity::Run(Box::new(run)))?;
                let ClaimOutcome::Granted(lease) = u.claim_lease(
                    &NewLease {
                        task: "previous-custody".into(),
                        agent: "assembly-agent".into(),
                        run: "run_previous".into(),
                    },
                    0,
                )?
                else {
                    panic!()
                };
                u.append_events(
                    "run_previous",
                    &lease.lineage,
                    lease.epoch,
                    &[SequencedEvent {
                        seq: 1,
                        event: orch_domain::RunEvent {
                            timestamp: "2025-01-01T00:00:00.000Z".into(),
                            event_type: orch_domain::RunEventType::AgentOutput,
                            data: serde_json::json!("trusted-retry-output"),
                        },
                    }],
                )?;
                u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await
            .unwrap();
        let effective = engine.effective_config("assembly-agent").await.unwrap();
        assert_eq!(effective.timeout_ms, Some(4321));
        assert_eq!(effective.max_turns, Some(7));
        let result = engine
            .lifecycle
            .dispatch(request("trusted-context"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(!result.failed(), "{result:?}");
        let view = engine.storage.read(caller()).await.unwrap();
        let runs = view
            .list(
                &orch_core::store::Filter::Runs {
                    task: Some("tsk_asm0001".into()),
                    agent: None,
                    finished_since: None,
                },
                &Default::default(),
            )
            .await
            .unwrap();
        let run = runs
            .items
            .iter()
            .find_map(|r| {
                if let Entity::Run(run) = &r.entity {
                    (run.attempt == 2).then_some(run)
                } else {
                    None
                }
            })
            .unwrap();
        for text in [
            "assembled-project|2|",
            "trusted-retry-error",
            "trusted-retry-output",
            "trusted-feedback",
            "trusted-goal",
            "trusted-progress",
            "trusted-mail",
            "trusted-context",
        ] {
            assert!(run.prompt.contains(text), "missing {text}: {}", run.prompt);
        }
        for text in ["expired-context", "expired-mail", "other-mail"] {
            assert!(!run.prompt.contains(text), "leaked {text}");
        }
        assert_eq!(
            std::fs::read_to_string(root.path().join("captured-prompt")).unwrap(),
            run.prompt,
            "the actual shell adapter must consume the exact trusted prompt"
        );
        let mail = view
            .get(EntityKind::Message, "msg_assembly")
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(mail.entity,Entity::Message(m) if m.status==orch_domain::MessageStatus::Delivered && m.delivered_at.is_some()),
            "only a confirmed launched prompt acknowledges its captured mail"
        );
        for id in ["msg_other", "msg_expired"] {
            let row = view.get(EntityKind::Message, id).await.unwrap().unwrap();
            assert!(
                matches!(row.entity,Entity::Message(m) if m.status==orch_domain::MessageStatus::Pending && m.delivered_at.is_none())
            );
        }
        drop(view);
        assert_eq!(engine.shutdown().await.failed(), 0);
    }

    async fn assembly_with_unresolved_prior_lease() -> (tempfile::TempDir, Inactive) {
        use orch_core::store::leases::{ClaimOutcome, NewLease};
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let engine = build_inactive_sqlite(
            root.path().into(),
            data.clone(),
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        seed(&engine, "printf unexpected > forbidden-marker").await;
        engine
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                assert!(matches!(
                    u.claim_lease(
                        &NewLease {
                            task: "prior-task".into(),
                            agent: "prior-agent".into(),
                            run: "prior-run".into()
                        },
                        0
                    )?,
                    ClaimOutcome::Granted(_)
                ));
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(engine.shutdown().await.failed(), 0);
        drop(engine);
        drop(data);
        let data = reacquire(&root.path().join("data")).await;
        let engine = build_inactive_sqlite(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        assert_eq!(engine.lifecycle.drain().await.restart_remaining(), 1);
        (root, engine)
    }

    #[tokio::test]
    async fn restart_debt_is_read_for_each_request_of_the_serving_owner() {
        let (_root, engine) = assembly_with_unresolved_prior_lease().await;
        assert_eq!(
            engine
                .restart_debt(&caller())
                .await
                .expect("the prior lease is counted"),
            1
        );
        let mut elsewhere = caller();
        elsewhere.project = "another-project".into();
        assert!(engine.restart_debt(&elsewhere).await.is_err());
        let mut worker = caller();
        worker.principal = Principal::Worker {
            identity: "synthetic-worker".into(),
        };
        assert!(engine.restart_debt(&worker).await.is_err());

        // A lease granted after recovery is not debt; the earlier one is until
        // it goes, and its removal shows without a restart.
        engine
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                u.claim_lease(
                    &orch_core::store::leases::NewLease {
                        task: "later-task".into(),
                        agent: "later-agent".into(),
                        run: "later-run".into(),
                    },
                    0,
                )?;
                Ok(())
            })
            .await
            .expect("the later lease is stored");
        assert_eq!(
            engine
                .restart_debt(&caller())
                .await
                .expect("only the prior lease is counted"),
            1
        );
        engine
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let prior = u
                    .get_lease("prior-task")?
                    .expect("the seeded prior lease exists");
                u.release_lease(&prior.task, &prior.lineage, prior.epoch)?;
                Ok(())
            })
            .await
            .expect("the prior lease is released");
        assert_eq!(
            engine
                .restart_debt(&caller())
                .await
                .expect("debt is observed after release"),
            0
        );

        // The last good answer does not stand in for a read that fails.
        let directory = engine.directory.upgrade().expect("a live owner");
        let writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the fixture writer opens");
        writer
            .execute("UPDATE leases SET epoch = -1", [])
            .expect("damage the remaining lease");
        assert!(matches!(
            engine.restart_debt(&caller()).await,
            Err(orch_core::store::StoreError::Backend(_))
        ));
        writer
            .execute("UPDATE leases SET epoch = 1", [])
            .expect("repair the remaining lease");
        assert_eq!(
            engine
                .restart_debt(&caller())
                .await
                .expect("the repaired lease is readable"),
            0
        );
        drop(writer);
        drop(directory);

        // A stopping owner answers nothing, though its storage is still open.
        assert_eq!(engine.shutdown().await.failed(), 0);
        assert!(engine.restart_debt(&caller()).await.is_err());
        engine
            .storage
            .read(caller())
            .await
            .expect("the stopped owner still has open storage");
    }

    #[tokio::test]
    async fn r37_native_assembly_refuses_cancellation_during_prior_lease_recovery() {
        use crate::orchestrator::lifecycle_v2::cancel::{Outcome, Request};
        use orch_core::store::{
            Revision,
            request_keys::{KeyCheck, RequestScope},
            retries::Retry,
        };

        let (root, engine) = assembly_with_unresolved_prior_lease().await;
        let task = "tsk_asm0001";
        let retry = Retry {
            task: task.into(),
            attempt: 1,
            due_at: 0,
            error: "synthetic retry".into(),
        };
        let retry_to_seed = retry.clone();
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.put_retry(&retry_to_seed)
            })
            .await
            .unwrap();

        let before = engine.storage.read(caller()).await.unwrap();
        let task_before = before.get(EntityKind::Task, task).await.unwrap().unwrap();
        assert_eq!(task_before.revision, Revision::ONE);
        let leases = before.read_leases().await.unwrap();
        assert_eq!(leases.len(), 1);
        assert_ne!(leases[0].task, task);
        drop(before);

        let key = "synthetic-cancel-during-recovery";
        let outcome = engine
            .lifecycle
            .cancel_unleased(Request {
                task: task.into(),
                revision: task_before.revision,
                key: key.into(),
            })
            .await
            .unwrap();

        let after = engine.storage.read(caller()).await.unwrap();
        let task_after = after.get(EntityKind::Task, task).await.unwrap();
        let retry_after = after.read_retry(task).await.unwrap();
        let leases_after = after.read_leases().await.unwrap();
        drop(after);
        let scope = RequestScope::of(&caller(), key).unwrap();
        let receipt = engine
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                // A stored key would return replay or mismatch even with this probe hash.
                unit.check_request_key(&scope, "task.cancel", &"0".repeat(64), 0)
            })
            .await
            .unwrap();

        assert_eq!(engine.shutdown().await.failed(), 0);
        assert_eq!(outcome, Outcome::RecoveryPending);
        assert_eq!(task_after, Some(task_before));
        assert_eq!(retry_after, Some(retry));
        assert_eq!(leases_after, leases);
        assert_eq!(receipt, KeyCheck::New);
        assert!(!root.path().join("forbidden-marker").exists());
    }

    #[tokio::test]
    async fn normal_assembly_blocks_prior_lease_without_forged_recovery() {
        let (root, engine) = assembly_with_unresolved_prior_lease().await;
        let result = engine
            .lifecycle
            .dispatch(request("prior-refusal"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(result.blocked(), "{result:?}");
        assert!(!root.path().join("forbidden-marker").exists());
        assert_eq!(
            engine
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_leases()
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(engine.shutdown().await.failed(), 0);
    }

    #[tokio::test]
    async fn normal_assembly_refuses_malformed_current_prompt_configuration_before_child() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let engine = build_inactive_sqlite(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        seed(&engine, "printf unexpected > forbidden-marker").await;
        std::fs::write(
            root.path().join(".orchestry/config.yml"),
            "defaults: {agent: {prompt_mode: invalid}}\n",
        )
        .unwrap();
        let config_error = engine
            .source
            .read()
            .await
            .expect_err("the current prompt configuration is invalid");
        assert!(matches!(config_error, orch_core::Error::Serde { .. }));
        let result = engine
            .lifecycle
            .dispatch(request("config-refusal"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        // The refusal before any child is settled by its finish (E753 O-1): a
        // failed run, not a failed worker.
        assert!(!result.failed() && !result.blocked(), "{result:?}");
        assert!(!root.path().join("forbidden-marker").exists());
        let view = engine
            .storage
            .read(caller())
            .await
            .expect("read settled run");
        assert!(view.read_leases().await.expect("read leases").is_empty());
        let runs = view
            .list(
                &orch_core::store::Filter::Runs {
                    task: Some("tsk_asm0001".into()),
                    agent: None,
                    finished_since: None,
                },
                &Default::default(),
            )
            .await
            .expect("read the failed run");
        let [
            orch_core::store::Record {
                entity: Entity::Run(run),
                ..
            },
        ] = runs.items.as_slice()
        else {
            panic!("expected exactly one run to record the failed start");
        };
        assert_eq!(run.status, orch_domain::RunStatus::Failed);
        assert_eq!(run.error, Some(config_error.to_string()));
        drop(view);
        assert_eq!(engine.shutdown().await.failed(), 0);
    }
    #[tokio::test]
    async fn normal_assembly_passes_default_turn_limit_to_actual_refusing_adapter() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        std::fs::write(
            root.path().join(".orchestry/config.yml"),
            "defaults: {agent: {max_turns: 7, timeout_ms: 4321}}\n",
        )
        .unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let engine = build_inactive_sqlite(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        )
        .await
        .unwrap();
        seed(&engine, "unused").await;
        engine
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Agent, "assembly-agent")?.unwrap();
                let mut entity = row.entity;
                if let Entity::Agent(a) = &mut entity {
                    a.adapter = "claude".into();
                    a.config.max_turns = None;
                    a.config.timeout_ms = None;
                }
                u.update(entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let _observed = engine
            .lifecycle
            .dispatch(request("refusing-claude-defaults"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        let args = std::fs::read_to_string(root.path().join("refused-argv")).unwrap();
        let args = args.lines().collect::<Vec<_>>();
        assert!(
            args.windows(2).any(|a| a == ["--max-turns", "7"]),
            "actual refusing CLI received {args:?}"
        );
        let view = engine.storage.read(caller()).await.unwrap();
        let runs = view
            .list(
                &orch_core::store::Filter::Runs {
                    task: Some("tsk_asm0001".into()),
                    agent: None,
                    finished_since: None,
                },
                &Default::default(),
            )
            .await
            .unwrap();
        assert!(
            matches!(&runs.items[0].entity,Entity::Run(run) if run.status==orch_domain::RunStatus::Failed)
        );
        assert!(view.read_leases().await.unwrap().is_empty());
        drop(view);
        let _report = engine.shutdown().await;
    }

    #[test]
    fn health_maps_every_fatal_name_and_preserves_distinct_pairs_in_order() {
        let causes = [
            (FatalCause::SqliteCorrupt, FatalKind::SqliteCorrupt),
            (
                FatalCause::SqliteNotADatabase,
                FatalKind::SqliteNotADatabase,
            ),
            (
                FatalCause::ConsecutiveIoErrors,
                FatalKind::ConsecutiveIoErrors,
            ),
            (
                FatalCause::RetryWithoutCommit,
                FatalKind::RetryWithoutCommit,
            ),
            (FatalCause::SettlementFailed, FatalKind::SettlementFailed),
            (FatalCause::LogicalCorruption, FatalKind::LogicalCorruption),
            (
                FatalCause::RollbackLeftTransactionOpen,
                FatalKind::RollbackLeftTransactionOpen,
            ),
            (
                FatalCause::SynchronousNotRestored,
                FatalKind::SynchronousNotRestored,
            ),
        ];
        for (source, connection) in [
            (FailureSource::Writer, FailureConnection::Writer),
            (FailureSource::Reader, FailureConnection::Reader),
            (FailureSource::Checkpoint, FailureConnection::Checkpoint),
            (FailureSource::Tool, FailureConnection::Tool),
            (FailureSource::Artifact, FailureConnection::Artifact),
        ] {
            let report = latched_health(Failure {
                source,
                causes: causes
                    .iter()
                    .flat_map(|&(cause, _)| {
                        [
                            (Role::Operation, cause),
                            (Role::Rollback, cause),
                            (Role::Operation, cause),
                        ]
                    })
                    .collect(),
            });
            let expected: Vec<_> = causes
                .iter()
                .flat_map(|&(_, cause)| {
                    [
                        FailureCause {
                            side: FailureSide::Operation,
                            cause,
                        },
                        FailureCause {
                            side: FailureSide::Rollback,
                            cause,
                        },
                    ]
                })
                .collect();
            assert_eq!(
                report,
                LatchedFailure {
                    connection,
                    causes: expected
                }
            );
        }
    }

    #[tokio::test]
    async fn health_answers_from_memory_after_writer_failure_and_reopens_clear() {
        let root = fixture_root();
        let runtime = shutdown_runtime(root.path()).await;
        let clear = runtime.health(&caller()).await.expect("clean sample");
        assert_eq!(
            clear,
            StorageHealth {
                writer: None,
                pooled_read_failures: None,
                checkpoint: None,
                finishes: Some(health::FinishCounts {
                    unspooled: 0,
                    counter_exhausted: false
                }),
                last_tool_failure: ToolFailures::default(),
            }
        );
        runtime.inner.storage.fail_next_read();
        let state = runtime.inner.storage.failure_state();
        state.latch(FailureSource::Writer, FatalCause::LogicalCorruption);
        assert!(state.ensure_available().is_err());

        let degraded = runtime.health(&caller()).await.expect("memory sample");
        assert_eq!(
            degraded.writer,
            Some(LatchedFailure {
                connection: FailureConnection::Writer,
                causes: vec![FailureCause {
                    side: FailureSide::Operation,
                    cause: FatalKind::LogicalCorruption,
                }],
            })
        );
        assert_eq!(degraded.finishes, clear.finishes);
        assert!(
            runtime.inner.storage.read_fault_pending(),
            "health opened a snapshot"
        );

        let _report = runtime.shutdown().await;
        drop(runtime);
        let data = reacquire(&root.path().join("data")).await;
        let reopened = Box::pin(NativeRuntime::build(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        ))
        .await
        .expect("reopen the invented project");
        assert_eq!(
            reopened.health(&caller()).await.expect("reopened sample"),
            clear
        );
        let _report = reopened.shutdown().await;
    }

    #[tokio::test]
    async fn health_reports_each_fatal_latch_and_the_writer_refuses_work() {
        for (cause, kind) in [
            (FatalCause::SqliteCorrupt, FatalKind::SqliteCorrupt),
            (
                FatalCause::SqliteNotADatabase,
                FatalKind::SqliteNotADatabase,
            ),
            (
                FatalCause::ConsecutiveIoErrors,
                FatalKind::ConsecutiveIoErrors,
            ),
            (
                FatalCause::RetryWithoutCommit,
                FatalKind::RetryWithoutCommit,
            ),
            (FatalCause::SettlementFailed, FatalKind::SettlementFailed),
            (FatalCause::LogicalCorruption, FatalKind::LogicalCorruption),
            (
                FatalCause::RollbackLeftTransactionOpen,
                FatalKind::RollbackLeftTransactionOpen,
            ),
            (
                FatalCause::SynchronousNotRestored,
                FatalKind::SynchronousNotRestored,
            ),
        ] {
            // Only the first cause is retained, so each case owns a fresh project.
            let root = fixture_root();
            let runtime = Box::pin(shutdown_runtime(root.path())).await;
            runtime
                .inner
                .storage
                .failure_state()
                .latch(FailureSource::Writer, cause);
            let sample = runtime
                .health(&caller())
                .await
                .expect("health answers after a fatal latch");
            assert_eq!(
                sample.writer,
                Some(LatchedFailure {
                    connection: FailureConnection::Writer,
                    causes: vec![FailureCause {
                        side: FailureSide::Operation,
                        cause: kind
                    }],
                }),
                "{cause:?}",
            );
            let result = runtime
                .write(
                    caller(),
                    Box::new(|_| panic!("a latched writer must not run the write callback")),
                )
                .await;
            let error = match result {
                Ok(attempt) => attempt.result.expect_err("the latched writer refused"),
                Err(NativeReadError::Store(error)) => error,
                Err(error) => panic!("unexpected write refusal: {error:?}"),
            };
            assert!(
                matches!(error, StoreError::Backend(error) if error.to_string().starts_with("storage_unavailable")),
                "{cause:?}",
            );
            let _report = runtime.shutdown().await;
        }
    }

    #[tokio::test]
    async fn health_times_out_on_a_held_finish_lock_and_reports_exhaustion_alone() {
        let root = fixture_root();
        let runtime = shutdown_runtime(root.path()).await;
        let mut exhaustion = runtime.inner.lifecycle.lock_finish_exhaustion().await;
        *exhaustion = true;
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let delayed = runtime.health(&caller()).await.expect("memory sample");
        assert!((250..260).contains(&started.elapsed().as_millis()));
        assert_eq!(delayed.finishes, None);
        drop(exhaustion);
        assert_eq!(
            runtime
                .health(&caller())
                .await
                .expect("finish sample")
                .finishes,
            Some(health::FinishCounts {
                unspooled: 0,
                counter_exhausted: true
            })
        );
        tokio::time::resume();
        let _report = runtime.shutdown().await;
    }

    #[tokio::test]
    async fn health_refuses_a_different_project_and_a_sealed_runtime() {
        let root = fixture_root();
        let runtime = shutdown_runtime(root.path()).await;
        let other = Caller {
            project: "synthetic-other".into(),
            ..caller()
        };
        let held = runtime.inner.lifecycle.lock_finish_exhaustion().await;
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        assert!(matches!(
            runtime.health(&other).await,
            Err(NativeReadError::NotPermitted)
        ));
        assert_eq!(started.elapsed(), Duration::ZERO);
        let owner = caller();
        let (answer, ()) = tokio::join!(biased;
            runtime.health(&owner),
            async { runtime.inner.work.seal() },
        );
        assert!(matches!(answer, Err(NativeReadError::Stopping)));
        let sealed = tokio::time::Instant::now();
        assert!(matches!(
            runtime.health(&caller()).await,
            Err(NativeReadError::Stopping)
        ));
        assert_eq!(sealed.elapsed(), Duration::ZERO);
        drop(held);
        tokio::time::resume();
        let _report = runtime.shutdown().await;
    }

    #[tokio::test]
    async fn health_keeps_a_backup_failure_until_a_backup_succeeds() {
        use orch_infra::sqlite::test_support::seed_backup_generation;

        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).expect("create fixture state root");
        let data = reacquire(&root.path().join("data")).await;
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("initialize fixture database");
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open fixture writer")
            .execute(
                "INSERT INTO projects (project_id, id, name, status, created_at, revision)
                 VALUES (?1, ?1, ?1, 'active', 0, 1)",
                [caller().project.as_str()],
            )
            .expect("create the invented project");
        seed_backup_generation(&root, &data, "Ab_-0Ab_-0Ab_-0Ab_-0z").expect("seed copy identity");
        storage.close().await.expect("close fixture storage");
        drop(storage);
        let runtime = Box::pin(NativeRuntime::build(
            root.path().into(),
            data,
            caller(),
            image(root.path()),
            environment(root.path()),
            seams(root.path()),
        ))
        .await
        .expect("open the invented project");

        let generation = root.path().join("data/generation");
        let aside = root.path().join("data/generation.fixture");
        std::fs::rename(&generation, &aside).expect("temporarily hide the synthetic copy identity");
        let storage = runtime.inner.storage.clone();
        let exclusion = runtime.inner.deletion_exclusion.clone();
        let standalone = tokio::task::spawn_blocking(move || {
            storage.backup_current_generation(caller(), &exclusion)
        })
        .await
        .expect("standalone backup returned")
        .expect_err("standalone backup refuses the missing generation");
        let before = runtime.inner.clock.now_ms();
        let refused = runtime
            .back_up(caller())
            .await
            .expect("admitted backup")
            .expect_err("runtime backup refuses the missing generation");
        assert!(matches!(standalone.why, BackupRefusal::Generation));
        assert!(matches!(refused.why, BackupRefusal::Generation));
        let after = runtime.inner.clock.now_ms();
        let sample = runtime
            .health(&caller())
            .await
            .expect("health after refusal")
            .last_tool_failure;
        let backup = sample.backup.expect("sampled failure");
        assert_eq!(
            backup.code,
            health::ToolCode::Backup(BackupFailureCode::Generation)
        );
        assert!((before..=after).contains(&backup.at_ms));
        assert_eq!((sample.export, sample.query), (None, None));

        std::fs::rename(&aside, &generation).expect("restore the synthetic copy identity");
        runtime
            .back_up(caller())
            .await
            .expect("admitted backup")
            .expect("successful backup");
        assert_eq!(
            runtime
                .health(&caller())
                .await
                .expect("health after success")
                .last_tool_failure,
            ToolFailures::default()
        );
        let _report = runtime.shutdown().await;
    }
}

mod restart_debt;
#[cfg(test)]
mod restart_debt_tests {
    use std::{collections::BTreeSet, path::Path, path::PathBuf, sync::Arc};

    use orch_core::store::{
        Caller, Lane, Principal, Storage, StorageExt, StoreError, leases::NewLease,
    };
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        storage::v2::FileStorage,
    };

    use crate::container::restart_authority::Authority;

    fn owner() -> Caller {
        Caller {
            project: "synthetic-debt".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        }
    }

    /// The one file of the store that holds the leases.
    fn lease_document(dir: &Path) -> Option<PathBuf> {
        std::fs::read_dir(dir)
            .expect("the fixture directory is readable")
            .find_map(|entry| {
                let path = entry.expect("the fixture entry is readable").path();
                if path.is_dir() {
                    lease_document(&path)
                } else {
                    std::fs::read_to_string(&path)
                        .is_ok_and(|text| text.contains("\"leases\""))
                        .then_some(path)
                }
            })
    }

    #[tokio::test]
    async fn debt_counts_earlier_leases_and_is_unknown_without_a_proof_on_file_storage() {
        let root = tempfile::tempdir().expect("a private fixture root");
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic".into(),
                },
            )
            .expect("the fixture data lock is acquired"),
        );
        let storage = Arc::new(FileStorage::native(&data).expect("the native file fixture opens"));
        let authority = Authority::begin_file(storage.clone(), owner(), None)
            .await
            .expect("the restart authority opens");
        // Startup recovery has not reported: unknown, not zero.
        assert!(matches!(
            authority.restart_debt().await,
            Err(StoreError::Backend(_))
        ));
        storage
            .transaction(owner(), Lane::Entities, |unit| {
                for name in ["earlier", "later"] {
                    unit.claim_lease(
                        &NewLease {
                            task: format!("{name}-task"),
                            agent: format!("{name}-agent"),
                            run: format!("{name}-run"),
                        },
                        0,
                    )?;
                }
                Ok(())
            })
            .await
            .expect("the invented leases are stored");
        authority.record_earlier_runs(BTreeSet::from(["earlier-run".to_owned()]));
        assert_eq!(
            authority
                .restart_debt()
                .await
                .expect("the earlier lease is counted"),
            1
        );

        let document = lease_document(root.path()).expect("the lease document");
        let good = std::fs::read(&document).expect("the original lease document is readable");
        std::fs::write(&document, b"{").expect("the fixture document is damaged");
        assert!(authority.restart_debt().await.is_err());
        std::fs::write(&document, good).expect("the fixture document is repaired");

        storage
            .transaction(owner(), Lane::Entities, |unit| {
                let lease = unit
                    .get_lease("earlier-task")?
                    .expect("the earlier lease exists");
                unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await
            .expect("the earlier lease is released");
        assert_eq!(
            authority
                .restart_debt()
                .await
                .expect("debt is observed after release"),
            0
        );
        storage
            .read(owner())
            .await
            .expect("the file fixture is readable");
    }
}

mod retention;
mod saved_dispatch;
pub use saved_dispatch::{StartupReceipt, StartupSaveError};
pub(crate) mod saved_off;
mod start_check;
mod stop_report;
mod stop_seal;
#[allow(dead_code, reason = "no assembly builds the inactive blob sweep")]
mod sweep;
mod timers;

mod switch_writer;

#[cfg(test)]
mod served_switch_tests {
    use super::stop_report::tests::{Told, done_but};
    use super::*;
    use crate::joined_controls::{Cause, Certainty, LineEnd};
    use orch_core::test_support::assert_hermetic;
    use orch_infra::sqlite::{ConnectionRole, StorageOptions, Synchronous, open_connection};
    use std::path::Path;

    fn told(
        result: std::result::Result<switch_writer::Told, SetRefusal>,
    ) -> (Cause, Certainty, bool) {
        let (answer, _) = result.expect("an admitted owner set");
        (answer.cause, answer.certainty, answer.sample.dispatch_on)
    }

    async fn composed(root: &Path) -> (super::Inactive, orch_core::store::Caller, Arc<DataDir>) {
        use super::tests as assembly_tests;

        assert_hermetic(root);
        std::fs::create_dir(root.join(".orchestry")).expect("the invented project");
        let data = Arc::new(
            DataDir::acquire(&root.join("data"), &assembly_tests::holder())
                .expect("the invented data directory"),
        );
        let caller = orch_core::store::Caller {
            project: "switch-writer-proof".into(),
            principal: Principal::Owner {
                identity: "synthetic-owner".into(),
            },
        };
        let inner = super::build_inactive_sqlite(
            root.to_path_buf(),
            data.clone(),
            caller.clone(),
            assembly_tests::image(root),
            assembly_tests::environment(root),
            assembly_tests::seams(root),
        )
        .await
        .expect("an inactive runtime");
        (inner, caller, data)
    }

    async fn serve(
        inner: super::Inactive,
        initial: Setting,
        choice: switch_writer::StartChoice,
        stopped: bool,
    ) -> std::result::Result<super::NativeRuntime, super::ServeFailure> {
        let controls = Arc::new(crate::joined_controls::Controls::new(
            std::time::Instant::now,
        ));
        if stopped {
            controls.fences().publish_stop(std::time::Instant::now());
        }
        super::NativeRuntime::served_with_switch(
            inner,
            controls,
            crate::scheduler::stored::AdmissionPolicy::new(),
            initial,
            choice,
        )
        .await
    }

    async fn served_fixture(
        root: &Path,
    ) -> (super::NativeRuntime, orch_core::store::Caller, Arc<DataDir>) {
        let (inner, caller, data) = composed(root).await;
        let runtime = match serve(
            inner,
            Setting::On,
            switch_writer::StartChoice::Automatic,
            false,
        )
        .await
        {
            Ok(runtime) => runtime,
            Err(_) => panic!("install the switch"),
        };
        (runtime, caller, data)
    }

    /// Rule 3 point 4 on the real row: Stop refuses the unentered `on`, the
    /// build goes on and the row stays as it was.
    #[tokio::test]
    async fn a_start_after_stop_leaves_the_row_and_still_builds() {
        let root = super::tests::fixture_root();
        let (inner, caller, _) = composed(root.path()).await;
        let row = inner.storage.saved_dispatch(caller).expect("owner");
        let served = serve(
            inner,
            Setting::On,
            switch_writer::StartChoice::Automatic,
            true,
        )
        .await;
        let Ok(runtime) = served else {
            panic!("a refusal by Stop fails no build");
        };
        assert_eq!(row.load().await.expect("read the row"), None);
        assert_eq!(runtime.shutdown().await.failed, 0);
    }

    /// A damaged row is a known storage failure of the start's own save.
    #[tokio::test]
    async fn a_damaged_row_fails_the_build() {
        let root = super::tests::fixture_root();
        let (inner, _, data) = composed(root.path()).await;
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("an invented database connection");
        connection
            .execute(
                "INSERT INTO daemon_config(key, value, revision) VALUES('dispatch', 'bad', 1)",
                [],
            )
            .expect("damage the saved row");
        let served = serve(
            inner,
            Setting::Off,
            switch_writer::StartChoice::Automatic,
            false,
        )
        .await;
        assert!(matches!(served, Err(super::ServeFailure::Failed(_))));
        let value: String = connection
            .query_row(
                "SELECT value FROM daemon_config WHERE key = 'dispatch'",
                [],
                |row| row.get(0),
            )
            .expect("read the unchanged row");
        assert_eq!(value, "bad");
    }

    /// The start's value keeps the saved origin unless it was chosen
    /// explicitly.
    #[tokio::test]
    async fn an_automatic_start_keeps_the_saved_origin_and_an_explicit_one_clears_it() {
        for (choice, origin) in [
            (switch_writer::StartChoice::Automatic, Some("import")),
            (switch_writer::StartChoice::Explicit, None),
        ] {
            let root = super::tests::fixture_root();
            let (inner, caller, data) = composed(root.path()).await;
            let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("an invented database connection");
            connection
                .execute_batch(
                    "INSERT INTO daemon_config(key, value, revision) VALUES('dispatch', 'off', 1);
                     INSERT INTO daemon_config(key, value, revision)
                     VALUES('dispatch-reason', 'import', 1)",
                )
                .expect("seed the import reset");
            drop(connection);
            let row = inner.storage.saved_dispatch(caller).expect("owner");
            let Ok(runtime) = serve(inner, Setting::Off, choice, false).await else {
                panic!("install over a saved origin: {choice:?}");
            };
            assert_eq!(
                row.load_with_origin().await.expect("read the pair"),
                Some((false, origin)),
                "{choice:?}"
            );
            assert_eq!(runtime.shutdown().await.failed, 0);
        }
    }

    #[tokio::test]
    async fn served_switch_waits_for_the_real_claim_gate() {
        let root = super::tests::fixture_root();
        let (runtime, caller, _) = served_fixture(root.path()).await;
        let row = runtime
            .inner
            .storage
            .saved_dispatch(caller.clone())
            .expect("owner");
        let held = runtime.inner.lifecycle.hold_claim_gate().await;
        let blocked = runtime
            .set_dispatch(&caller, Setting::Off)
            .await
            .expect("owner");
        assert_eq!(told(blocked), (Cause::TimedOut, Certainty::Unknown, false));
        assert_eq!(
            row.load()
                .await
                .expect("read while the claim holds the gate"),
            Some(true)
        );
        // The disk still reads on, so removing the Book check would grant
        // automatic admission in this interval. This performs no claim.
        assert_eq!(
            runtime
                .inner
                .lifecycle
                .switch_refusal(crate::joined_controls::Origin::Automatic)
                .await,
            Some(crate::joined_controls::Refusal::SwitchedOff),
        );
        drop(held);
        assert_eq!(runtime.shutdown().await.failed, 0);
        assert_eq!(
            row.load()
                .await
                .expect("read after draining the admitted off"),
            Some(false)
        );
    }

    #[tokio::test]
    async fn served_switch_refuses_nonowners_and_durable_off_survives_reopen() {
        let root = super::tests::fixture_root();
        let (runtime, caller, data) = served_fixture(root.path()).await;
        let row = runtime
            .inner
            .storage
            .saved_dispatch(caller.clone())
            .expect("owner");
        let worker = orch_core::store::Caller {
            project: caller.project.clone(),
            principal: Principal::Worker {
                identity: "worker".into(),
            },
        };
        assert!(matches!(
            runtime.set_dispatch(&worker, Setting::Off).await,
            Err(crate::NativeReadError::NotPermitted)
        ));
        assert_eq!(row.load().await.expect("read after refusal"), Some(true));
        let handle = runtime.joined_request_handle();
        assert!(handle.dispatch_sample().dispatch_on);
        let claim = runtime.inner.lifecycle.hold_claim_gate().await;
        let off = handle.set_dispatch(&caller, Setting::Off);
        assert!(
            !handle.dispatch_sample().dispatch_on,
            "admitted before poll"
        );
        assert_eq!(
            row.load().await.expect("the claim still holds the gate"),
            Some(true)
        );
        drop(claim);
        let off = off.await.expect("owner");
        assert_eq!(told(off), (Cause::OwnEnd, Certainty::Done, false));
        assert_eq!(runtime.shutdown().await.failed, 0);
        drop(row);
        runtime.inner.storage.close().await.expect("close storage");
        drop(runtime);
        let reopened =
            SqliteStorage::open(data, StorageOptions::default()).expect("reopen the database");
        let row = reopened.saved_dispatch(caller).expect("owner");
        assert_eq!(row.load().await.expect("read after reopen"), Some(false));
        drop(row);
        reopened.close().await.expect("close reopened storage");
    }

    #[tokio::test]
    async fn served_stop_counts_an_off_whose_revision_is_exhausted() {
        let root = super::tests::fixture_root();
        let (runtime, caller, data) = served_fixture(root.path()).await;
        let row = runtime
            .inner
            .storage
            .saved_dispatch(caller.clone())
            .expect("owner");
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("an invented database connection");
        assert_eq!(
            connection
                .execute(
                    "UPDATE daemon_config SET revision = ?1 WHERE key = 'dispatch'",
                    [i64::MAX],
                )
                .expect("exhaust the saved row"),
            1,
        );
        drop(connection);
        let off = runtime
            .set_dispatch(&caller, Setting::Off)
            .await
            .expect("owner");
        assert!(off.as_ref().expect("an admitted set").0.final_off);
        assert_eq!(told(off), (Cause::OwnEnd, Certainty::NotExecuted, false));
        assert!(runtime.inner.switch.get().expect("one writer").owes_off());
        assert_eq!(runtime.shutdown().await.failed, 1);
        assert_eq!(
            row.load().await.expect("no new revision was saved"),
            Some(true)
        );
    }

    /// The stuck `off` of the case above, as a reporting stop tells of it.
    #[tokio::test]
    async fn a_reporting_stop_fails_the_owed_off_that_is_stuck() {
        let root = super::tests::fixture_root();
        let (runtime, caller, data) = served_fixture(root.path()).await;
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("an invented database connection");
        assert_eq!(
            connection
                .execute(
                    "UPDATE daemon_config SET revision = ?1 WHERE key = 'dispatch'",
                    [i64::MAX],
                )
                .expect("exhaust the saved row"),
            1,
        );
        drop(connection);
        drop(data);
        let off = runtime
            .set_dispatch(&caller, Setting::Off)
            .await
            .expect("owner");
        assert!(off.expect("an admitted set").0.final_off);
        let gate = runtime.inner.lifecycle.switch_gate().await;
        let told = Told::default();
        let (give_back, returned) = tokio::sync::oneshot::channel();
        let mut stop = runtime.stop_admitted_reporting(
            tokio::time::Instant::now(),
            give_back,
            told.reporter(),
        );
        assert_eq!(told.parts().get(&StopPart::OwedOff), Some(&LineEnd::Failed));
        drop(gate);
        let report = stop.wait().await.clone().expect("the stop finishes");
        assert_eq!(report.failed, 1);
        assert_eq!(
            told.parts(),
            done_but(&[(StopPart::OwedOff, Some(LineEnd::Failed))])
        );
        drop(returned.await.expect("the stop sends the directory back"));
    }

    /// Publication of the revision only: no selection reads this provider and
    /// no claim route runs here.
    #[tokio::test]
    async fn durable_on_and_off_refresh_the_provider_at_the_saved_revision() {
        let temp = tempfile::tempdir().expect("a private database folder");
        orch_core::test_support::assert_hermetic(temp.path());
        let data = Arc::new(
            orch_infra::data_dir::DataDir::acquire(
                &temp.path().join("data"),
                &super::tests::holder(),
            )
            .expect("lock an invented database"),
        );
        let storage =
            Arc::new(SqliteStorage::open(data, Default::default()).expect("open storage"));
        let caller = Caller {
            project: "provider-refresh-proof".into(),
            principal: orch_core::store::Principal::Owner {
                identity: "invented".into(),
            },
        };
        let row = storage
            .saved_dispatch(caller.clone())
            .expect("bind the row");
        let port = Arc::new(
            saved_dispatch::SavedRow::bind(
                storage.clone(),
                caller,
                crate::scheduler::stored::AdmissionPolicy::new(),
            )
            .expect("bind the provider"),
        );
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        let writer_gate = gate.clone();
        let controls = Arc::new(crate::joined_controls::Controls::new(
            std::time::Instant::now,
        ));
        let switch_writer::Installed::Serving(writer) = switch_writer::SwitchWriter::install(
            controls,
            port.clone(),
            Arc::new(move || Box::pin(writer_gate.clone().lock_owned())),
            Setting::On,
            switch_writer::StartChoice::Automatic,
            switch_writer::Activation::Standalone,
        )
        .await
        else {
            panic!("save set zero and install the writer");
        };
        assert_eq!(port.provider_revision(), Some((true, 1)));
        let (answer, _) = writer.set(Setting::Off).await.expect("admit off");
        assert_eq!(answer.certainty, Certainty::Done);
        // An off reply can precede refresh. Take its place behind the writer
        // before sampling the provider.
        let held = gate.lock().await;
        assert_eq!(
            row.current()
                .await
                .expect("read the saved row")
                .map(|saved| (saved.enabled, saved.revision)),
            Some((false, 2))
        );
        assert_eq!(port.provider_revision(), Some((false, 2)));
        drop(held);
        writer.join().await;
        storage.close().await.expect("close the invented database");
    }
}

#[cfg(test)]
mod start_check_tests;

/// Exercise startup with an invented project, without constructing a served owner.
#[cfg(test)]
async fn check_inactive_start(
    root: &std::path::Path,
    data: Arc<DataDir>,
    caller: Caller,
    check: start_check::StartCheck,
) -> Result<Inactive> {
    build_gated(
        root.to_path_buf(),
        data,
        caller,
        tests::image(root),
        tests::environment(root),
        tests::seams(root),
        Arc::default(),
        ElapsedSeam::default(),
        BuildCheck::Legacy(check),
        None,
        TestSeam::default(),
        None,
    )
    .await
}

/// The checked start on an invented folder, for `start_check_tests`: the
/// reachability guard keeps the owner's name out of that file.
#[cfg(test)]
async fn start_checked<C, F>(
    root: &std::path::Path,
    data: Arc<DataDir>,
    caller: Caller,
    check: C,
) -> Result<NativeRuntime>
where
    C: FnOnce(start_check::RecordedImport) -> F + Send + 'static,
    F: Future<Output = Result<()>> + Send + 'static,
{
    NativeRuntime::build_checked(
        root.to_path_buf(),
        data,
        caller,
        tests::image(root),
        tests::environment(root),
        tests::seams(root),
        check,
    )
    .await
}

/// The draft's checked start on an invented folder, for `start_check_tests`.
#[cfg(test)]
async fn start_draft_checked<C, F>(
    root: &std::path::Path,
    data: Arc<DataDir>,
    caller: Caller,
    check: C,
) -> Result<NativeRuntime>
where
    C: FnOnce(Arc<SqliteStorage>, start_check::RecordedImport) -> F + Send + 'static,
    F: Future<Output = Result<()>> + Send + 'static,
{
    NativeRuntime::build_draft_checked(
        root.to_path_buf(),
        data,
        caller,
        tests::image(root),
        tests::environment(root),
        tests::seams(root),
        Arc::new(EventBus::new()),
        None,
        check,
    )
    .await
}

/// The draft built over an invented database whose project is named
/// `project` (the default name when `None`), with `stored` as its stored
/// peer name and `given` as this start's. Answers the name the facade goes
/// by and the stored peer name after the start; the runtime is closed.
#[cfg(test)]
async fn draft_start_facade_name(
    project: Option<&str>,
    stored: Option<&str>,
    given: Option<&str>,
) -> (String, Option<String>) {
    use orch_core::store::{Entity, Lane, Principal, StorageExt};
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

    let root = tests::fixture_root();
    std::fs::create_dir(root.path().join(".orchestry"))
        .expect("the invented project is initialized");
    let data = Arc::new(
        DataDir::acquire(&root.path().join("data"), &tests::holder())
            .expect("hold the invented data directory"),
    );
    let caller = Caller {
        project: "named-start".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("initialize invented storage");
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented database")
        .execute(
            "INSERT INTO projects (project_id, id, name, status, created_at, revision)
             VALUES (?1, ?1, 'invented', 'active', 0, 1)",
            [&caller.project],
        )
        .expect("seed the invented project");
    let settings = [("peer.name", stored), ("project.name", project)]
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key, serde_json::json!(value).to_string())))
        .collect::<Vec<_>>();
    storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            for (key, value) in settings {
                unit.create(Entity::Config(orch_core::store::ConfigEntry {
                    key: key.into(),
                    value,
                }))?;
            }
            Ok(())
        })
        .await
        .expect("store the invented settings");
    storage.close().await.expect("close the seeded storage");

    let runtime = Box::pin(NativeRuntime::build_draft_checked(
        root.path().to_path_buf(),
        data,
        caller,
        tests::image(root.path()),
        tests::environment(root.path()),
        tests::seams(root.path()),
        Arc::new(EventBus::new()),
        given.map(str::to_owned),
        |_, _| async { Ok(()) },
    ))
    .await
    .expect("start over the invented database");
    let name = runtime.inner.facade.name().to_owned();
    let stored = runtime
        .settings_source()
        .read()
        .await
        .expect("read the stored settings")
        .peer
        .name;
    runtime
        .stop()
        .wait()
        .await
        .as_ref()
        .expect("close the inactive native runtime");
    (name, stored)
}

#[cfg(test)]
#[tokio::test]
async fn a_draft_start_peer_name_overrides_the_facade_and_no_stored_setting() {
    for (given, expected) in [(Some("flag-name"), "flag-name"), (None, "stored-name")] {
        let (name, stored) = draft_start_facade_name(None, Some("stored-name"), given).await;
        assert_eq!(name, expected);
        assert_eq!(stored.as_deref(), Some("stored-name"));
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_draft_start_without_a_name_takes_the_short_host_name_never_the_project_name() {
    // `team@east` is a valid imported project name and no peer name: the
    // unconfigured start still goes by 1.0's short host name, and nothing
    // is written for it.
    let fallback = orch_infra::storage::remote::default_peer_name();
    assert!(
        !fallback.contains('@'),
        "the fallback is a usable peer name"
    );
    let (name, stored) = draft_start_facade_name(Some("team@east"), None, None).await;
    // Compared without printing: the fallback is the short host name.
    assert!(
        name == fallback,
        "the unconfigured start did not take the short host name"
    );
    assert_ne!(name, "team@east");
    assert_eq!(stored, None);
    // The flag still stands over the fallback.
    let (name, _) = draft_start_facade_name(Some("team@east"), None, Some("flag-name")).await;
    assert_eq!(name, "flag-name");
}

#[cfg(test)]
#[tokio::test]
async fn refused_checked_start_leaves_no_copy_generation() {
    use orch_core::store::Principal;
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

    let root = tests::fixture_root();
    std::fs::create_dir(root.path().join(".orchestry"))
        .expect("the invented project is initialized");
    let path = root.path().join("data");
    let data = Arc::new(
        DataDir::acquire(&path, &tests::holder()).expect("hold the invented data directory"),
    );
    let caller = Caller {
        project: "copy-start".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let refusal = Box::pin(start_checked(
        root.path(),
        data.clone(),
        caller,
        |_| async { Err(Error::other("synthetic start refusal")) },
    ))
    .await
    .err()
    .expect("the start check refuses");
    assert_eq!(refusal.to_string(), "synthetic start refusal");
    assert!(!path.join("generation").exists());
    let count: i64 = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open a synthetic reader")
        .query_row(
            "SELECT count(*) FROM daemon_config WHERE key='generation'",
            [],
            |row| row.get(0),
        )
        .expect("read the count of copy generations");
    assert_eq!(count, 0);
}

/// The bound of the stop over invented settlements and builds. No owner is built.
#[cfg(test)]
mod stop_bound_tests {
    use super::stop_report::tests::Told;
    use super::{
        DataDir, DataDirError, Error, NativeRuntime, NativeShutdown, NativeStopError, STOP_DRAIN,
        StopProgress, bounded_stop,
    };
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tokio::time::Instant;

    const BOUND: Duration = Duration::from_secs(19);

    fn report() -> NativeShutdown {
        NativeShutdown {
            completed: 1,
            failed: 0,
            restart_remaining: 0,
            workspace_outstanding: Vec::new(),
        }
    }

    fn incomplete(waiting: &str) -> NativeStopError {
        NativeStopError {
            settled: None,
            storage: Some(format!(
                "stop incomplete at its bound, still waiting for {waiting}"
            )),
            directory_free: false,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_settlement_held_past_the_bound_is_incomplete_and_runs_on() {
        let progress = Arc::new(StopProgress::default());
        progress.reached("storage close");
        // Stands for the directory: it goes only when the settlement does.
        let custody = Arc::new(());
        let held = Arc::downgrade(&custody);
        let (release, released) = oneshot::channel::<()>();
        let (finished, finish) = oneshot::channel();
        let settlement = async move {
            released.await.expect("released");
            drop(custody);
            finished
                .send(())
                .expect("the test waits for the settlement");
            Ok(report())
        };

        let started = Instant::now();
        let answer = bounded_stop(settlement, progress, started + BOUND).await;

        assert_eq!(answer, Err(incomplete("storage close")));
        assert!((BOUND..BOUND + Duration::from_millis(10)).contains(&started.elapsed()));
        assert_eq!(held.strong_count(), 1, "custody went with the answer");
        release
            .send(())
            .expect("the settlement was dropped at the bound");
        finish.await.expect("the settlement runs on");
        assert_eq!(held.strong_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_settlement_within_the_bound_keeps_its_own_outcome() {
        let bound = Instant::now() + BOUND;
        let slow = async {
            tokio::time::sleep(BOUND - Duration::from_millis(1)).await;
            Ok(report())
        };
        assert_eq!(
            bounded_stop(slow, Arc::default(), bound).await,
            Ok(report())
        );

        let lost = async { panic!("synthetic settlement failure") };
        assert_eq!(
            bounded_stop(lost, Arc::default(), Instant::now() + BOUND).await,
            Err(NativeStopError {
                settled: None,
                storage: Some("stop driver lost".into()),
                directory_free: false,
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_bound_already_passed_is_not_extended() {
        let progress = Arc::new(StopProgress::default());
        progress.reached("the begun build");
        let started = Instant::now();
        let bound = started - Duration::from_secs(1);
        let never = std::future::pending();
        assert_eq!(
            bounded_stop(never, progress, bound).await,
            Err(incomplete("the begun build"))
        );
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    /// E641: the bound counts from the stop's admission, also through a build
    /// that had begun by then.
    #[tokio::test(start_paused = true)]
    async fn a_begun_build_past_the_bound_is_incomplete_and_keeps_the_directory() {
        let root = tempfile::tempdir().expect("an invented project");
        let path = root.path().join("data");
        let holder = super::tests::holder();
        let data = Arc::new(DataDir::acquire(&path, &holder).expect("the invented directory"));
        let (release, released) = oneshot::channel::<()>();
        let (finished, finish) = oneshot::channel();
        let build = async move {
            released.await.expect("released");
            finished.send(()).expect("the test waits for the build");
            Err(Error::other("synthetic build failure"))
        };

        let admitted = Instant::now();
        // Five of the bound's seconds pass before the caller hands the build over.
        tokio::time::advance(Duration::from_secs(5)).await;
        let mut stop = NativeRuntime::stop_begun_build(data, admitted, build);
        assert_eq!(stop.wait().await, &Err(incomplete("the begun build")));
        assert!((BOUND..BOUND + Duration::from_millis(10)).contains(&admitted.elapsed()));
        assert!(DataDir::acquire(&path, &holder).is_err(), "the lock went");

        release.send(()).expect("the build was dropped");
        finish.await.expect("the build runs on");
        // It ended past the drain deadline, so it is parked with its directory.
        assert!(
            matches!(DataDir::acquire(&path, &holder), Err(DataDirError::Held(_))),
            "a parked build released its directory"
        );
    }

    /// A begun build is parked from the drain deadline on, and not before.
    #[tokio::test(start_paused = true)]
    async fn a_begun_build_that_ends_at_the_drain_deadline_is_parked() {
        const EARLY: Duration = Duration::from_millis(5);
        for (ends_after, parked) in [(STOP_DRAIN - EARLY, false), (STOP_DRAIN, true)] {
            let root = tempfile::tempdir().expect("an invented project");
            let path = root.path().join("data");
            let holder = super::tests::holder();
            let data = Arc::new(DataDir::acquire(&path, &holder).expect("the invented directory"));
            let (give_back, mut returned) = oneshot::channel();
            let told = Told::default();
            let admitted = Instant::now();
            let build = async move {
                tokio::time::sleep_until(admitted + ends_after).await;
                Err(Error::other("synthetic build failure"))
            };
            let mut stop = NativeRuntime::stop_begun_build_reporting(
                data,
                admitted,
                build,
                give_back,
                told.reporter(),
            );
            let past = if parked {
                " past the drain deadline"
            } else {
                ""
            };
            assert_eq!(
                stop.wait().await,
                &Err(NativeStopError {
                    settled: None,
                    storage: Some(format!(
                        "the begun build failed{past}: synthetic build failure"
                    )),
                    directory_free: !parked,
                })
            );
            assert!(told.parts().is_empty(), "a build that made no runtime");
            if parked {
                assert!(
                    matches!(
                        returned.try_recv(),
                        Err(oneshot::error::TryRecvError::Empty)
                    ),
                    "a parked build keeps the way back too"
                );
            } else {
                drop(returned.try_recv().expect("the directory is sent back"));
            }
            assert_eq!(
                matches!(DataDir::acquire(&path, &holder), Err(DataDirError::Held(_))),
                parked
            );
        }
    }

    #[tokio::test]
    async fn a_failed_begun_build_releases_the_directory_and_is_reported() {
        let root = tempfile::tempdir().expect("an invented project");
        let path = root.path().join("data");
        let holder = super::tests::holder();
        let data = Arc::new(DataDir::acquire(&path, &holder).expect("the invented directory"));
        let mut stop = NativeRuntime::stop_begun_build(data, Instant::now(), async {
            Err(Error::other("synthetic build failure"))
        });
        assert_eq!(
            stop.wait().await,
            &Err(NativeStopError {
                settled: None,
                storage: Some("the begun build failed: synthetic build failure".into()),
                directory_free: true,
            })
        );
        DataDir::acquire(&path, &holder).expect("the failed build released its directory");
    }
}

/// E773 option 1 proofs over a real `NativeRuntime` with its real T0 + 11 s
/// write cutoff (`STOP_DRAIN`, 11 s) and 19 s bound (`STOP_BOUND`), using a scripted
/// `HeldProcessManager` over an invented SQLite project. No process is
/// launched and nothing is dispatched.
#[cfg(test)]
mod survivor_cutoff_tests {
    use super::stop_report::tests::Told;
    use super::*;
    use crate::joined_controls::LineEnd;
    use async_trait::async_trait;
    use orch_core::{
        process::{
            HeldChild, HeldProcessManager, HeldSpawn, IdentifiedStop, ProcessIdentity, ProcessStart,
        },
        store::{
            Entity, EntityKind, Lane, StorageExt,
            intents::IntentPayload,
            leases::{ClaimOutcome, NewLease},
        },
    };
    use orch_domain::{AgentStatus, RunStatus, TaskStatus};
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tokio::time::Instant;

    const PID: u32 = 5_100_000;
    const START: &str = "linux:synthetic-cutoff-boot:1";

    pub(super) fn owner() -> Caller {
        Caller {
            project: "synthetic-survivor-cutoff".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        }
    }

    type TimestampedEvent = (Instant, BTreeMap<String, String>);

    #[derive(Clone, Default)]
    struct TimestampedLogs(Arc<Mutex<Vec<TimestampedEvent>>>);

    impl TimestampedLogs {
        fn events(&self) -> Vec<TimestampedEvent> {
            self.0.lock().expect("captured log events lock").clone()
        }
    }

    struct FieldMap<'a>(&'a mut BTreeMap<String, String>);

    impl tracing::field::Visit for FieldMap<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.to_owned());
        }

        fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
            self.0.insert(field.name().to_owned(), value.to_string());
        }
    }

    impl tracing::Subscriber for TimestampedLogs {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut FieldMap(&mut fields));
            self.0
                .lock()
                .expect("captured log events lock")
                .push((Instant::now(), fields));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    enum StopPlan {
        Immediate,
        SleepGracePlus(Duration),
        Pending {
            entered: oneshot::Sender<Duration>,
            release: oneshot::Receiver<orch_core::Result<IdentifiedStop>>,
        },
    }

    #[derive(Default)]
    struct ScriptedCutoff {
        seen: Mutex<BTreeMap<u32, ProcessStart>>,
        plans: Mutex<BTreeMap<u32, StopPlan>>,
        stops: Mutex<Vec<(ProcessIdentity, Duration)>>,
        in_flight: AtomicUsize,
        most_in_flight: AtomicUsize,
    }

    impl ScriptedCutoff {
        fn alive(&self, pid: u32, start: &str) {
            self.seen.lock().expect("scripted seen lock").insert(
                pid,
                ProcessStart::from_recorded(start).expect("valid synthetic start identity"),
            );
        }

        fn plan(&self, pid: u32, plan: StopPlan) {
            self.plans
                .lock()
                .expect("scripted plans lock")
                .insert(pid, plan);
        }

        fn stops(&self) -> Vec<(ProcessIdentity, Duration)> {
            self.stops.lock().expect("scripted stops lock").clone()
        }
    }

    #[async_trait]
    impl HeldProcessManager for ScriptedCutoff {
        async fn spawn_held(
            &self,
            _: Box<dyn SpawnReservation>,
            _: HeldSpawn<'_>,
        ) -> orch_core::Result<HeldChild> {
            panic!("native cutoff proof must never launch a process")
        }

        fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
            Ok(self
                .seen
                .lock()
                .expect("scripted seen lock")
                .get(&pid)
                .cloned())
        }

        async fn stop_identified(
            &self,
            identity: &ProcessIdentity,
            grace: Duration,
        ) -> orch_core::Result<IdentifiedStop> {
            self.stops
                .lock()
                .expect("scripted stops lock")
                .push((identity.clone(), grace));
            let active = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_in_flight.fetch_max(active, Ordering::SeqCst);
            let plan = self
                .plans
                .lock()
                .expect("scripted plans lock")
                .remove(&identity.pid)
                .unwrap_or(StopPlan::Immediate);
            let answer = match plan {
                StopPlan::Immediate => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    self.seen
                        .lock()
                        .expect("scripted seen lock")
                        .remove(&identity.pid);
                    Ok(IdentifiedStop::Stopped)
                }
                StopPlan::SleepGracePlus(extra) => {
                    tokio::time::sleep(grace + extra).await;
                    self.seen
                        .lock()
                        .expect("scripted seen lock")
                        .remove(&identity.pid);
                    Ok(IdentifiedStop::Stopped)
                }
                StopPlan::Pending { entered, release } => {
                    let _ = entered.send(grace);
                    release
                        .await
                        .unwrap_or_else(|_| Err(Error::other("scripted pending stop closed")))
                }
            };
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            answer
        }
    }

    fn init_project(root: &Path) -> PathBuf {
        std::fs::create_dir_all(root.join(".orchestry")).expect("create invented .orchestry");
        let image = root.join("unused-held-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 127\n").expect("write inert image");
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
            .expect("chmod inert image");
        image
    }

    async fn seed_earlier(root: &Path, count: u32) {
        let data = Arc::new(
            DataDir::acquire(&root.join("data"), &tests::holder())
                .expect("acquire data dir for seeding"),
        );
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open sqlite for seeding");
        storage
            .ensure_generation(owner())
            .await
            .expect("ensure generation for seeding");
        storage
            .transaction(owner(), Lane::Maintenance, move |unit| {
                for n in 1..=count {
                    let pid = PID + n - 1;
                    let run_id = format!("r{n}");
                    let task_id = format!("t{n}");
                    let agent_id = format!("a{n}");
                    let ClaimOutcome::Granted(_) = unit.claim_lease(
                        &NewLease {
                            task: task_id.clone(),
                            agent: agent_id.clone(),
                            run: run_id.clone(),
                        },
                        0,
                    )?
                    else {
                        panic!("seeded lease {run_id} must be granted");
                    };
                    let mut task = orch_core::test_support::make_task();
                    task.id = task_id.clone();
                    task.status = TaskStatus::InProgress;
                    task.assignee = Some(agent_id.clone());
                    task.attempts = 1;
                    task.max_attempts = 3;
                    unit.create(Entity::Task(Box::new(task)))?;

                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = agent_id.clone();
                    agent.status = AgentStatus::Running;
                    agent.current_task = Some(task_id.clone());
                    unit.create(Entity::Agent(Box::new(agent)))?;

                    let mut run = orch_core::test_support::make_run();
                    run.id = run_id.clone();
                    run.task_id = task_id.clone();
                    run.agent_id = agent_id.clone();
                    run.attempt = 1;
                    run.status = RunStatus::Running;
                    run.pid = Some(pid);
                    run.process_start = Some(START.to_owned());
                    unit.create(Entity::Run(Box::new(run)))?;
                    unit.add_intent(&IntentPayload::ProcessStart { run: run_id }, 0)?;
                }
                Ok(())
            })
            .await
            .expect("seeding transaction must commit");
        storage.close().await.expect("close seeding sqlite");
        drop((storage, data));
    }

    pub(super) async fn open_scripted(
        root: &Path,
        image: &Path,
        process: Arc<dyn HeldProcessManager>,
    ) -> NativeRuntime {
        open_scripted_with_faults(root, image, process, None).await
    }

    pub(super) async fn open_scripted_with_faults(
        root: &Path,
        image: &Path,
        process: Arc<dyn HeldProcessManager>,
        faults: Option<std::sync::mpsc::Sender<orch_infra::sqlite::test_support::CommitControl>>,
    ) -> NativeRuntime {
        let data = Arc::new(
            DataDir::acquire(&root.join("data"), &tests::holder())
                .expect("acquire data dir for scripted native runtime"),
        );
        let inactive = build_gated(
            root.to_path_buf(),
            data,
            owner(),
            image.to_path_buf(),
            EnvSnapshot {
                base: vec![("HOME".into(), root.as_os_str().into())],
                forced: vec![],
            },
            tests::seams(root),
            Arc::default(),
            ElapsedSeam::default(),
            BuildCheck::None,
            None,
            TestSeam {
                faults,
                ..Default::default()
            },
            Some(process),
        )
        .await
        .expect("build scripted native runtime");
        NativeRuntime::over(inactive)
    }

    #[derive(Debug, PartialEq, Eq)]
    struct StoredSurvivor {
        run_status: RunStatus,
        task_status: TaskStatus,
        agent_status: AgentStatus,
        has_lease: bool,
        retry_attempt: Option<u32>,
        pending_start_intents: usize,
    }

    async fn inspect_stored(root: &Path, n: u32) -> StoredSurvivor {
        let data = Arc::new(
            DataDir::acquire(&root.join("data"), &tests::holder())
                .expect("acquire data dir for inspection"),
        );
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open sqlite for inspection");
        let view = storage
            .read(owner())
            .await
            .expect("read snapshot for inspection");
        let run_id = format!("r{n}");
        let task_id = format!("t{n}");
        let agent_id = format!("a{n}");
        let run = view
            .get(EntityKind::Run, &run_id)
            .await
            .expect("read run")
            .expect("seeded run exists");
        let task = view
            .get(EntityKind::Task, &task_id)
            .await
            .expect("read task")
            .expect("seeded task exists");
        let agent = view
            .get(EntityKind::Agent, &agent_id)
            .await
            .expect("read agent")
            .expect("seeded agent exists");
        let has_lease = view
            .read_lease(&task_id)
            .await
            .expect("read lease")
            .is_some();
        let retry_attempt = view
            .read_retry(&task_id)
            .await
            .expect("read retry")
            .map(|retry| retry.attempt);
        let pending_start_intents = view
            .read_pending_intents(0, 64)
            .await
            .expect("read pending intents")
            .into_iter()
            .filter(|intent| {
                matches!(&intent.payload, IntentPayload::ProcessStart { run } if run == &run_id)
            })
            .count();
        let (Entity::Run(run), Entity::Task(task), Entity::Agent(agent)) =
            (&run.entity, &task.entity, &agent.entity)
        else {
            panic!("expected seeded run, task and agent rows");
        };
        let state = StoredSurvivor {
            run_status: run.status,
            task_status: task.status,
            agent_status: agent.status,
            has_lease,
            retry_attempt,
            pending_start_intents,
        };
        drop(view);
        storage.close().await.expect("close inspection sqlite");
        drop((storage, data));
        state
    }

    fn has_open_r41_log_before(
        events: &[TimestampedEvent],
        bound: Instant,
        run_id: &str,
        task_id: &str,
        pid: u32,
    ) -> bool {
        let pid_text = pid.to_string();
        events.iter().any(|(at, fields)| {
            *at < bound
                && fields.get("run").map(String::as_str) == Some(run_id)
                && fields.get("task").map(String::as_str) == Some(task_id)
                && fields.get("pid").map(String::as_str) == Some(pid_text.as_str())
                && fields.get("outcome").map(String::as_str) == Some("open")
                && fields.get("message").is_some_and(|msg| {
                    msg.contains("left an earlier generation's lease in place")
                        && msg.contains("restart rechecks identity under R41")
                        && msg.contains("matching live survivor remains leased")
                        && msg.contains("if the process is gone, R41 closes the run and cancels")
                        && msg.contains("operator retry only")
                        && !msg.contains("will cancel")
                })
                && !fields.contains_key("argv")
                && !fields.contains_key("cmdline")
                && !fields.contains_key("env")
        })
    }

    fn has_uncertain_log_before(
        events: &[TimestampedEvent],
        bound: Instant,
        run_id: &str,
        task_id: &str,
        pid: u32,
    ) -> bool {
        let pid_text = pid.to_string();
        events.iter().any(|(at, fields)| {
            *at < bound
                && fields.get("run").map(String::as_str) == Some(run_id)
                && fields.get("task").map(String::as_str) == Some(task_id)
                && fields.get("pid").map(String::as_str) == Some(pid_text.as_str())
                && fields.get("outcome").map(String::as_str) == Some("uncertain")
                && fields.get("message").is_some_and(|msg| {
                    msg.contains("outcome is uncertain")
                        && msg.contains("neither confirmed open nor confirmed settled")
                        && msg.contains("R41 rechecks identity")
                        && msg.contains("matching live survivor remains leased")
                        && !msg.contains("left an earlier generation's lease in place")
                        && !msg.contains("ended or found gone")
                        && !msg.contains("will cancel")
                })
                && !fields.contains_key("argv")
                && !fields.contains_key("cmdline")
                && !fields.contains_key("env")
        })
    }

    fn count_survivor_notices(events: &[TimestampedEvent], run_id: &str) -> usize {
        events
            .iter()
            .filter(|(_, fields)| {
                fields.get("run").map(String::as_str) == Some(run_id)
                    && matches!(
                        fields.get("outcome").map(String::as_str),
                        Some("open" | "uncertain")
                    )
            })
            .count()
    }

    fn count_inventory_unavailable_logs(events: &[TimestampedEvent]) -> usize {
        events
            .iter()
            .filter(|(_, fields)| {
                fields.get("message").is_some_and(|msg| {
                    msg.contains("inventory unavailable")
                        && msg.contains("without implying all earlier survivors were identified")
                })
            })
            .count()
    }

    /// E773 proof 1: a sibling that exits immediately settles with a retry
    /// before the T0 + 11 s writer cutoff while a slower survivor uses the full
    /// 10 s grace, is confirmed only 1.15 s after it, hits the cutoff, keeps its
    /// lease, is reported before the 19 s bound and is cancelled on the next
    /// start by R41.
    #[tokio::test]
    async fn immediate_sibling_settles_while_full_grace_survivor_hits_native_cutoff() {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 2).await;

        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.alive(PID + 1, START);
        process.plan(PID, StopPlan::Immediate);
        process.plan(
            PID + 1,
            StopPlan::SleepGracePlus(Duration::from_millis(1150)),
        );

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        let admitted = Instant::now();
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        let report = outcome.expect("stop finishes cleanly after full-grace kill");
        assert!(Instant::now() < bound, "stop must answer before 19 s bound");
        assert_eq!(
            (report.restart_remaining, report.failed),
            (1, 0),
            "{report:?}"
        );
        assert!(report.workspace_outstanding.is_empty(), "{report:?}");
        let parts = told.parts();
        assert_eq!(parts.get(&StopPart::Runs), Some(&LineEnd::Failed));
        assert_eq!(parts.get(&StopPart::Collectors), Some(&LineEnd::Failed));
        assert_eq!(parts.get(&StopPart::Seats), Some(&LineEnd::Failed));
        assert_eq!(process.most_in_flight.load(Ordering::SeqCst), 2);
        let mut stops = process.stops();
        stops.sort_by_key(|(id, _)| id.pid);
        assert_eq!(
            stops,
            vec![
                (
                    ProcessIdentity {
                        pid: PID,
                        start: ProcessStart::from_recorded(START).expect("start id"),
                    },
                    Duration::from_secs(10),
                ),
                (
                    ProcessIdentity {
                        pid: PID + 1,
                        start: ProcessStart::from_recorded(START).expect("start id"),
                    },
                    Duration::from_secs(10),
                ),
            ]
        );
        let data = returned.await.expect("stop returns directory");
        drop(data);

        // r1 settled immediately before cutoff; r2 remained untouched.
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Retrying,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: Some(2),
                pending_start_intents: 0,
            }
        );
        assert_eq!(
            inspect_stored(temp.path(), 2).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );

        let events = logs.events();
        assert!(
            events.iter().any(|(at, fields)| {
                *at < bound
                    && fields.get("run").map(String::as_str) == Some("r1")
                    && fields
                        .get("message")
                        .is_some_and(|msg| msg.contains("ended or found gone"))
            }),
            "r1 settled log missing: {events:?}"
        );
        assert!(
            !events.iter().any(|(_, fields)| {
                fields.get("run").map(String::as_str) == Some("r1")
                    && fields
                        .get("message")
                        .is_some_and(|msg| msg.contains("left an earlier generation's lease"))
            }),
            "settled r1 must not be logged as open: {events:?}"
        );
        assert!(
            has_open_r41_log_before(&events, bound, "r2", "t2", PID + 1),
            "r2 open log before bound missing: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r1"),
            0,
            "settled r1 must not receive any open/uncertain notice: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r2"),
            1,
            "W2: r2 must be logged once across cutoff and reconciliation: {events:?}"
        );

        // Next start observes r2 gone (killed after grace) and applies R41:
        // cancels t2 with no automatic retry.
        let next = open_scripted(temp.path(), &image, process.clone()).await;
        let (give_back, returned) = oneshot::channel();
        let next_report = next
            .stop_admitted_giving_back(Instant::now(), give_back)
            .wait()
            .await
            .clone()
            .expect("next stop is clean");
        assert_eq!(
            (next_report.restart_remaining, next_report.failed),
            (0, 0),
            "{next_report:?}"
        );
        drop(returned.await.expect("next stop returns directory"));
        assert_eq!(
            inspect_stored(temp.path(), 2).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Cancelled,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: None,
                pending_start_intents: 0,
            }
        );
    }

    /// E868: the drain ends a second after the kill that ends a survivor's 10 s
    /// grace, so a survivor confirmed gone 150 ms after its kill is settled in
    /// this stop, before the T0 + 11 s writer cutoff, and nothing is left for R41.
    /// Before E868 the same survivor missed the cutoff and kept its lease.
    /// The cutoff is judged at the settlement's log line, written after its
    /// commit. The teardown behind it may end past the cutoff (#1794).
    #[tokio::test]
    async fn a_survivor_killed_at_the_full_grace_is_settled_before_the_drain_deadline() {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 1).await;

        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.plan(PID, StopPlan::SleepGracePlus(Duration::from_millis(150)));

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        let admitted = Instant::now();

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;
        let report =
            outcome.expect("a survivor confirmed before the drain deadline leaves the stop clean");
        let after = admitted.elapsed();
        assert!(
            after >= Duration::from_secs(10),
            "the stop waits out the survivor's full grace: +{after:?}"
        );
        let events = logs.events();
        let settled_at: Vec<Duration> = events
            .iter()
            .filter(|(_, fields)| {
                fields.get("run").map(String::as_str) == Some("r1")
                    && fields
                        .get("message")
                        .is_some_and(|msg| msg.contains("ended or found gone"))
            })
            .map(|(at, _)| at.duration_since(admitted))
            .collect();
        assert!(
            matches!(
                settled_at.as_slice(),
                [at] if *at >= Duration::from_secs(10) && *at < STOP_DRAIN
            ),
            "one settlement, between the kill (10 s) and the drain deadline (11 s): {settled_at:?}"
        );
        assert_eq!(
            (report.restart_remaining, report.failed),
            (0, 0),
            "{report:?}"
        );
        let parts = told.parts();
        assert_eq!(parts.get(&StopPart::Runs), Some(&LineEnd::Done));
        drop(returned.await.expect("stop returns directory"));
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Retrying,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: Some(2),
                pending_start_intents: 0,
            }
        );
    }

    /// E773 proof 2: a survivor killed after the full 10 s grace and confirmed
    /// 1.15 s later misses the T0 + 11 s writer cutoff, retains its lease, logs
    /// run, task and pid
    /// before the 19 s bound, exits 1, and is cancelled by R41 on the next
    /// start with no automatic retry.
    #[tokio::test]
    async fn full_grace_kill_retains_lease_reports_and_cancels_on_next_start() {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 1).await;

        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.plan(PID, StopPlan::SleepGracePlus(Duration::from_millis(1150)));

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        let admitted = Instant::now();
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        let report = outcome.expect("stop answers after full-grace kill");
        assert!(Instant::now() < bound, "stop must answer before 19 s bound");
        assert_eq!(
            (report.restart_remaining, report.failed),
            (1, 0),
            "{report:?}"
        );
        let parts = told.parts();
        assert_eq!(parts.get(&StopPart::Runs), Some(&LineEnd::Failed));
        assert_eq!(parts.get(&StopPart::Collectors), Some(&LineEnd::Failed));
        assert_eq!(parts.get(&StopPart::Seats), Some(&LineEnd::Failed));
        assert_eq!(
            process.stops(),
            vec![(
                ProcessIdentity {
                    pid: PID,
                    start: ProcessStart::from_recorded(START).expect("start id"),
                },
                Duration::from_secs(10),
            )]
        );
        drop(returned.await.expect("stop returns directory"));

        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );
        let events = logs.events();
        assert!(
            has_open_r41_log_before(&events, bound, "r1", "t1", PID),
            "open case log before bound missing: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r1"),
            1,
            "W2: r1 must be logged once across cutoff and reconciliation: {events:?}"
        );

        // Next start applies R41: cancels owned task t1 with no retry row.
        let next = open_scripted(temp.path(), &image, process.clone()).await;
        let (give_back, returned) = oneshot::channel();
        let next_report = next
            .stop_admitted_giving_back(Instant::now(), give_back)
            .wait()
            .await
            .clone()
            .expect("next stop is clean");
        assert_eq!(
            (next_report.restart_remaining, next_report.failed),
            (0, 0),
            "{next_report:?}"
        );
        drop(returned.await.expect("next stop returns directory"));
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Cancelled,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: None,
                pending_start_intents: 0,
            }
        );
    }

    /// E773 proof 3: a survivor whose process manager never confirms still logs
    /// run, task and pid with the R41 next-start cancellation notice strictly
    /// before the 19 s native stop bound, even while the manager is still
    /// pending, leaves the stop incomplete (exit 1) and preserves every row and
    /// lease untouched.
    #[tokio::test]
    async fn unconfirmed_survivor_logs_open_case_before_native_bound_while_manager_is_pending() {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 1).await;

        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.plan(
            PID,
            StopPlan::Pending {
                entered: entered_tx,
                release: release_rx,
            },
        );

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        let admitted = Instant::now();
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            let grace = tokio::time::timeout(Duration::from_secs(5), entered_rx)
                .await
                .expect("stop_identified must start promptly")
                .expect("entered sender alive");
            assert_eq!(grace, Duration::from_secs(10));
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        let err = outcome.expect_err("stalled manager must hit the 19 s stop bound");
        assert!(err.settled.is_none(), "{err:?}");
        assert!(!err.directory_free, "{err:?}");
        assert!(
            err.storage
                .as_deref()
                .is_some_and(|msg| msg.starts_with("stop incomplete at its bound")),
            "{err:?}"
        );
        let parts = told.parts();
        assert_ne!(parts.get(&StopPart::Runs), Some(&LineEnd::Done));
        assert_ne!(parts.get(&StopPart::Collectors), Some(&LineEnd::Done));
        assert_ne!(parts.get(&StopPart::Seats), Some(&LineEnd::Done));

        // Manager is STILL pending here: verify the open survivor was already
        // logged once strictly before the 19 s bound!
        let events = logs.events();
        assert!(
            has_open_r41_log_before(&events, bound, "r1", "t1", PID),
            "open case must be logged before 19 s bound while manager is pending: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r1"),
            1,
            "W2: r1 must be logged once before bound: {events:?}"
        );

        // Release the stalled manager so the detached stop finishes and gives
        // back the directory cleanly before checking stored state.
        let _ = release_tx.send(Err(Error::other("exit never confirmed")));
        let data = tokio::time::timeout(Duration::from_secs(5), returned)
            .await
            .expect("detached stop returns directory once manager releases")
            .expect("directory sender alive");
        drop(data);
        assert_eq!(
            count_survivor_notices(&logs.events(), "r1"),
            1,
            "W2: detached reconciliation must not duplicate r1's cutoff notice"
        );
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );
    }

    /// E773 proof 4 (own-work delay): when earlier work holds the stop past the
    /// T0 + 11 s writer cutoff before survivor reconciliation even begins, the
    /// stop logs run, task and pid before the 19 s bound while that earlier
    /// work is still pending, never signals after the cutoff, retains the lease
    /// and exits 1, and the next start cancels the owned task under R41.
    #[tokio::test]
    async fn own_work_delay_past_cutoff_retains_lease_and_logs_open_case_before_bound() {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 1).await;

        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let weak = runtime.request_owner();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder_thread = tokio::task::spawn_blocking(move || {
            weak.admit(|_| {
                entered_tx
                    .send(())
                    .expect("request handout entered notification");
                release_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("release held request handout");
            })
        });
        entered_rx.await.expect("request handout upgraded");

        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        // Start with 150 ms left before the real T0 + 11 s writer cutoff so the
        // held earlier work crosses the cutoff cleanly while 8.15 s remain
        // before the 19 s bound.
        let admitted = Instant::now() - STOP_DRAIN + Duration::from_millis(150);
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            // Wait until cutoff reporting fires WHILE earlier work still blocks
            // survivor reconciliation from even starting.
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if has_open_r41_log_before(&logs.events(), bound, "r1", "t1", PID) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("cutoff report must fire while earlier work holds stop past cutoff");
            release_tx.send(()).expect("release held earlier work");
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        holder_thread
            .await
            .expect("holder thread joined")
            .expect("request handout returned ok");

        let report = outcome.expect("stop completes after held earlier work finishes");
        assert_eq!(
            (report.restart_remaining, report.failed),
            (1, 0),
            "{report:?}"
        );
        let parts = told.parts();
        assert_eq!(parts.get(&StopPart::Runs), Some(&LineEnd::Failed));
        assert_eq!(parts.get(&StopPart::Collectors), Some(&LineEnd::Failed));
        assert_eq!(parts.get(&StopPart::Seats), Some(&LineEnd::Failed));
        assert!(
            process.stops().is_empty(),
            "past writer cutoff, eligible() fails inspection without signalling"
        );
        drop(returned.await.expect("stop returns directory"));
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );

        // Once the process is gone, the next start cancels t1 under R41 with no retry.
        process
            .seen
            .lock()
            .expect("scripted seen lock")
            .remove(&PID);
        let next = open_scripted(temp.path(), &image, process.clone()).await;
        let (give_back, returned) = oneshot::channel();
        let next_report = next
            .stop_admitted_giving_back(Instant::now(), give_back)
            .wait()
            .await
            .clone()
            .expect("next stop is clean");
        assert_eq!(
            (next_report.restart_remaining, next_report.failed),
            (0, 0),
            "{next_report:?}"
        );
        drop(returned.await.expect("next stop returns directory"));
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Cancelled,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: None,
                pending_start_intents: 0,
            }
        );
        assert_eq!(
            count_survivor_notices(&logs.events(), "r1"),
            1,
            "W2: r1 must be logged once across cutoff and reconciliation"
        );
    }

    /// E777 F1-R + W2: when a cutoff read opens a snapshot and remains pending
    /// past the reporting deadline (before the 19 s stop bound), the stop does
    /// not suppress the report: it emits the open survivor once strictly before
    /// the 19 s bound and before returning, while excluding a sibling that
    /// already settled.
    #[tokio::test]
    async fn blocked_cutoff_read_still_reports_open_survivor_before_bound_excluding_settled_sibling()
     {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 2).await;

        let (r2_entered_tx, r2_entered_rx) = oneshot::channel();
        let (r2_release_tx, r2_release_rx) = oneshot::channel();
        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.alive(PID + 1, START);
        process.plan(PID, StopPlan::Immediate);
        process.plan(
            PID + 1,
            StopPlan::Pending {
                entered: r2_entered_tx,
                release: r2_release_rx,
            },
        );

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let (refresh_release_tx, refresh_release_rx) = oneshot::channel();
        runtime
            .inner
            .earlier_survivors
            .set_refresh_pause(refresh_release_rx);

        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        // 1 s until STOP_DRAIN (11 s), 5 s until STOP_REPORT_BY (15 s),
        // 9 s until STOP_BOUND (19 s).
        let admitted = Instant::now() - (STOP_DRAIN - Duration::from_secs(1));
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            let grace = tokio::time::timeout(Duration::from_secs(5), r2_entered_rx)
                .await
                .expect("r2 stop_identified must start")
                .expect("r2 entered channel open");
            assert_eq!(grace, Duration::from_secs(10));
            // Wait for r2's open notice to arrive strictly before the 19 s bound
            // while BOTH the cutoff read AND r2's process manager remain pending.
            tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    if has_open_r41_log_before(&logs.events(), bound, "r2", "t2", PID + 1) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("open notice must fire before 19 s bound while cutoff read is pending");
            assert!(
                Instant::now() < bound,
                "open notice must fire strictly before 19 s stop bound"
            );
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        let err = outcome.expect_err("pending manager must hit 19 s stop bound");
        assert!(err.settled.is_none(), "{err:?}");
        assert!(!err.directory_free, "{err:?}");
        assert!(
            err.storage
                .as_deref()
                .is_some_and(|msg| msg.starts_with("stop incomplete at its bound")),
            "{err:?}"
        );

        let events = logs.events();
        assert!(
            has_open_r41_log_before(&events, bound, "r2", "t2", PID + 1),
            "r2 open log missing: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r1"),
            0,
            "settled sibling r1 must be excluded when cutoff read blocks: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r2"),
            1,
            "W2: r2 must be logged once: {events:?}"
        );

        let _ = refresh_release_tx.send(());
        let _ = r2_release_tx.send(Err(Error::other("exit never confirmed")));
        let data = tokio::time::timeout(Duration::from_secs(5), returned)
            .await
            .expect("detached stop returns directory")
            .expect("directory sender alive");
        drop(data);
        assert_eq!(
            count_survivor_notices(&logs.events(), "r2"),
            1,
            "W2: detached finish must not duplicate r2 notice"
        );
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Retrying,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: Some(2),
                pending_start_intents: 0,
            }
        );
        assert_eq!(
            inspect_stored(temp.path(), 2).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );
    }

    /// E777 F1-R + W2: when a cutoff refresh read fails in SQLite after one
    /// sibling has already settled, fallback reporting names ONLY the still-open
    /// sibling before 19 s and never misreports the settled sibling.
    #[tokio::test]
    async fn failed_cutoff_refresh_after_settled_sibling_names_only_open_survivor() {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 2).await;

        let (r2_entered_tx, r2_entered_rx) = oneshot::channel();
        let (r2_release_tx, r2_release_rx) = oneshot::channel();
        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.alive(PID + 1, START);
        process.plan(PID, StopPlan::Immediate);
        process.plan(
            PID + 1,
            StopPlan::Pending {
                entered: r2_entered_tx,
                release: r2_release_rx,
            },
        );

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let storage = runtime.inner.storage.clone();
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        // 1 s until STOP_DRAIN (11 s) so r1 settles first and then the armed
        // real SQLite read fault fires on the cutoff refresh read.
        let admitted = Instant::now() - (STOP_DRAIN - Duration::from_secs(1));
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            tokio::time::timeout(Duration::from_secs(5), r2_entered_rx)
                .await
                .expect("r2 stop_identified must start")
                .expect("r2 entered channel open");
            // Wait until r1 has committed its settlement and been removed from
            // the live inventory before arming the real SQLite read fault.
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let settled = logs.events().iter().any(|(_, fields)| {
                        fields.get("run").map(String::as_str) == Some("r1")
                            && fields
                                .get("message")
                                .is_some_and(|msg| msg.contains("ended or found gone"))
                    });
                    if settled {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("r1 must settle before cutoff");
            storage.fail_next_read();

            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if has_open_r41_log_before(&logs.events(), bound, "r2", "t2", PID + 1) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("r2 must be reported before 19 s bound when cutoff refresh fails");
            assert!(
                !storage.read_fault_pending(),
                "cutoff refresh must have consumed the real SQLite read fault"
            );
            let _ = r2_release_tx.send(Err(Error::other("exit never confirmed")));
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        let report = outcome.expect("stop finishes once r2 manager answers");
        assert_eq!(
            (report.restart_remaining, report.failed),
            (1, 0),
            "{report:?}"
        );
        drop(returned.await.expect("stop returns directory"));

        let events = logs.events();
        assert!(
            events.iter().any(|(_, fields)| {
                fields.get("message").is_some_and(|msg| {
                    msg.contains("could not refresh the earlier-lease inventory")
                })
            }),
            "cutoff refresh failure warning missing: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r1"),
            0,
            "settled sibling r1 must never be misreported on failed refresh: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r2"),
            1,
            "W2: only open sibling r2 is reported, once: {events:?}"
        );
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Retrying,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: Some(2),
                pending_start_intents: 0,
            }
        );
        assert_eq!(
            inspect_stored(temp.path(), 2).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );
    }

    #[test]
    fn competing_fallbacks_report_current_survivor_state_once() {
        let tracker = EarlierSurvivors::default();
        tracker.replace_inventory((0..3).map(|index| EarlierCase {
            run: format!("r{}", index + 1),
            task: format!("t{}", index + 1),
            pid: EarlierPid::Recorded(PID + index),
        }));
        tracker.mark_write_entered("r1");

        let pause_reporter = || {
            let (collected_tx, collected_rx) = std::sync::mpsc::channel();
            let (resume_tx, resume_rx) = std::sync::mpsc::channel();
            let hook = Box::new(move || {
                collected_tx
                    .send(())
                    .expect("reporter collected candidates");
                resume_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("resume reporter");
            });
            tracker
                .hooks
                .lock()
                .expect("hooks lock")
                .after_collecting_report_candidates = Some(hook);
            (collected_rx, resume_tx)
        };

        let logs = TimestampedLogs::default();
        let bound = Instant::now() + STOP_BOUND;
        std::thread::scope(|scope| {
            let (cutoff_collected, resume_cutoff) = pause_reporter();
            let cutoff = scope.spawn(|| {
                tracing::subscriber::with_default(logs.clone(), || {
                    tracker.report_current_inventory("cutoff open", "cutoff uncertain", false);
                });
            });
            cutoff_collected
                .recv_timeout(Duration::from_secs(5))
                .expect("cutoff reporter collected the original inventory");

            let (bound_collected, resume_bound) = pause_reporter();
            let fallback = scope.spawn(|| {
                tracing::subscriber::with_default(logs.clone(), || tracker.report_at_bound());
            });
            bound_collected
                .recv_timeout(Duration::from_secs(5))
                .expect("bound reporter collected the original inventory");

            tracker.mark_settled("r1");
            tracker.mark_write_entered("r2");
            resume_cutoff.send(()).expect("cutoff reporter waiting");
            cutoff.join().expect("cutoff reporter joined");
            resume_bound.send(()).expect("bound reporter waiting");
            fallback.join().expect("bound reporter joined");
        });

        let events = logs.events();
        assert_eq!(count_survivor_notices(&events, "r1"), 0, "{events:?}");
        assert_eq!(count_survivor_notices(&events, "r2"), 1, "{events:?}");
        assert!(
            has_uncertain_log_before(&events, bound, "r2", "t2", PID + 1),
            "{events:?}"
        );
        assert_eq!(count_survivor_notices(&events, "r3"), 1, "{events:?}");
        assert!(
            has_open_r41_log_before(&events, bound, "r3", "t3", PID + 2),
            "{events:?}"
        );
    }

    /// E777 F1-R + point 2 + W2: when the real SQLite writer is still in an
    /// entered survivor settlement transaction past the reporting deadline (and
    /// past the 19 s bound), the stop does not wait for the writer before
    /// reporting: strictly before 19 s and before returning, it excludes an
    /// already-settled sibling (r1), reports the entered write with unknown
    /// outcome (r2) as UNCERTAIN (neither open nor settled), and reports a
    /// never-entered survivor (r3) as OPEN once each.
    #[tokio::test]
    async fn late_writer_preserves_entered_write_uncertainty_and_reports_before_bound() {
        held_writer_reports_uncertainty_before_bound(SettlementWritePhase::AfterChanges).await;
    }

    #[tokio::test]
    async fn writer_held_before_checks_reports_uncertainty_and_later_commits() {
        held_writer_reports_uncertainty_before_bound(SettlementWritePhase::BeforeChecks).await;
    }

    async fn held_writer_reports_uncertainty_before_bound(hold_at: SettlementWritePhase) {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 3).await;

        let (r2_entered_tx, r2_entered_rx) = oneshot::channel();
        let (r2_release_tx, r2_release_rx) = oneshot::channel();
        let (r3_entered_tx, r3_entered_rx) = oneshot::channel();
        let (r3_release_tx, r3_release_rx) = oneshot::channel();
        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.alive(PID + 1, START);
        process.alive(PID + 2, START);
        process.plan(PID, StopPlan::Immediate);
        process.plan(
            PID + 1,
            StopPlan::Pending {
                entered: r2_entered_tx,
                release: r2_release_rx,
            },
        );
        process.plan(
            PID + 2,
            StopPlan::Pending {
                entered: r3_entered_tx,
                release: r3_release_rx,
            },
        );

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let (write_entered_tx, write_entered_rx) = std::sync::mpsc::channel::<String>();
        let (write_release_tx, write_release_rx) = std::sync::mpsc::channel::<()>();
        let write_release_rx = Mutex::new(write_release_rx);
        runtime
            .inner
            .earlier_survivors
            .set_on_settlement_write(move |run, phase| {
                if run == "r2" && phase == hold_at {
                    let _ = write_entered_tx.send(run.to_owned());
                    let _ = write_release_rx
                        .lock()
                        .expect("write release lock")
                        .recv_timeout(Duration::from_secs(15));
                }
            });

        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        // 1 s until STOP_DRAIN (11 s), 2 s until STOP_WRITER_WAIT (12 s),
        // 9 s until STOP_BOUND (19 s).
        let admitted = Instant::now() - (STOP_DRAIN - Duration::from_secs(1));
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            tokio::time::timeout(Duration::from_secs(5), r2_entered_rx)
                .await
                .expect("r2 stop_identified must start")
                .expect("r2 entered channel open");
            tokio::time::timeout(Duration::from_secs(5), r3_entered_rx)
                .await
                .expect("r3 stop_identified must start")
                .expect("r3 entered channel open");
            // Wait until r1 commits its settlement cleanly before letting r2
            // enter and hold the single SQLite writer thread.
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let settled = logs.events().iter().any(|(_, fields)| {
                        fields.get("run").map(String::as_str) == Some("r1")
                            && fields
                                .get("message")
                                .is_some_and(|msg| msg.contains("ended or found gone"))
                    });
                    if settled {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("r1 must settle before r2 holds writer");

            // Confirm r2 exit so r2 enters its settlement write on the real
            // SQLite writer thread and blocks inside that transaction past
            // STOP_DRAIN, STOP_WRITER_WAIT and STOP_BOUND.
            let _ = r2_release_tx.send(Ok(IdentifiedStop::Stopped));
            let entered_run = tokio::task::spawn_blocking(move || {
                write_entered_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("r2 must enter real SQLite writer transaction")
            })
            .await
            .expect("spawn_blocking joined");
            assert_eq!(entered_run, "r2");

            // While the writer is STILL held in r2's transaction (and r3's
            // manager is STILL pending), BOTH r2 (uncertain) and r3 (open) must
            // be reported strictly before the 19 s bound!
            tokio::time::timeout(Duration::from_secs(6), async {
                loop {
                    let events = logs.events();
                    if has_uncertain_log_before(&events, bound, "r2", "t2", PID + 1)
                        && has_open_r41_log_before(&events, bound, "r3", "t3", PID + 2)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("late writer must emit uncertain r2 and open r3 before 19 s bound");
            assert!(
                Instant::now() < bound,
                "late-writer reporting must complete strictly before 19 s stop bound"
            );

            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        let err = outcome.expect_err("held writer and manager must hit 19 s stop bound");
        assert!(err.settled.is_none(), "{err:?}");
        assert!(!err.directory_free, "{err:?}");

        let events = logs.events();
        assert_eq!(
            count_survivor_notices(&events, "r1"),
            0,
            "settled sibling r1 must be excluded: {events:?}"
        );
        assert!(
            has_uncertain_log_before(&events, bound, "r2", "t2", PID + 1),
            "entered write r2 must be logged as uncertain (neither open nor settled): {events:?}"
        );
        assert!(
            !has_open_r41_log_before(&events, bound, "r2", "t2", PID + 1),
            "entered write r2 must never be reported as open: {events:?}"
        );
        assert!(
            has_open_r41_log_before(&events, bound, "r3", "t3", PID + 2),
            "never-entered r3 must be logged as open: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r2"),
            1,
            "W2: r2 must be reported once: {events:?}"
        );
        assert_eq!(
            count_survivor_notices(&events, "r3"),
            1,
            "W2: r3 must be reported once: {events:?}"
        );

        // Release r2's held writer transaction and r3's pending manager: r2
        // actually commits once released (proving its outcome really was
        // unknown at the reporting deadline), r3 stays untouched, and neither
        // is double-logged.
        let _ = write_release_tx.send(());
        let _ = r3_release_tx.send(Err(Error::other("exit never confirmed")));
        let data = tokio::time::timeout(Duration::from_secs(5), returned)
            .await
            .expect("detached stop returns directory once writer and manager release")
            .expect("directory sender alive");
        drop(data);

        assert_eq!(
            count_survivor_notices(&logs.events(), "r2"),
            1,
            "W2: detached finish must not duplicate r2 notice"
        );
        assert_eq!(
            count_survivor_notices(&logs.events(), "r3"),
            1,
            "W2: detached finish must not duplicate r3 notice"
        );
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Retrying,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: Some(2),
                pending_start_intents: 0,
            }
        );
        assert_eq!(
            inspect_stored(temp.path(), 2).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Retrying,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: Some(2),
                pending_start_intents: 0,
            }
        );
        assert_eq!(
            inspect_stored(temp.path(), 3).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );
    }

    /// E777 W1 (both restart identities under unchanged R41): after an unclean
    /// stop retains a survivor's lease and logs the conditional R41 notice,
    /// a restart that still observes the matching live identity RETAINS the
    /// lease without cancelling the task; a later restart once the process is
    /// gone closes the run and cancels the still-owned task with no retry.
    #[tokio::test]
    async fn restart_recheck_retains_matching_live_survivor_and_cancels_when_gone() {
        let temp = tempfile::tempdir().expect("invented project tempdir");
        let image = init_project(temp.path());
        seed_earlier(temp.path(), 1).await;

        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let process = Arc::new(ScriptedCutoff::default());
        process.alive(PID, START);
        process.plan(
            PID,
            StopPlan::Pending {
                entered: entered_tx,
                release: release_rx,
            },
        );

        let runtime = open_scripted(temp.path(), &image, process.clone()).await;
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let logs = TimestampedLogs::default();
        let admitted = Instant::now() - (STOP_DRAIN - Duration::from_secs(1));
        let bound = admitted + STOP_BOUND;

        let outcome = async {
            let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
            tokio::time::timeout(Duration::from_secs(5), entered_rx)
                .await
                .expect("r1 stop_identified must start")
                .expect("entered channel open");
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if has_open_r41_log_before(&logs.events(), bound, "r1", "t1", PID) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("conditional R41 open notice must fire before bound");
            let _ = release_tx.send(Err(Error::other("still alive")));
            stop.wait().await.clone()
        }
        .with_subscriber(logs.clone())
        .await;

        let report = outcome.expect("stop answers after unconfirmed exit");
        assert_eq!(
            (report.restart_remaining, report.failed),
            (1, 0),
            "{report:?}"
        );
        drop(returned.await.expect("stop returns directory"));
        assert_eq!(
            count_survivor_notices(&logs.events(), "r1"),
            1,
            "W2: r1 must be logged once"
        );

        // Restart 1: original (PID, START) is STILL alive. Unchanged R41 must
        // retain the lease and keep run/task/agent running (no cancellation!).
        let (r1_again_tx, r1_again_rx) = oneshot::channel();
        let (r1_again_rel_tx, r1_again_rel_rx) = oneshot::channel();
        process.plan(
            PID,
            StopPlan::Pending {
                entered: r1_again_tx,
                release: r1_again_rel_rx,
            },
        );
        let live_restart = open_scripted(temp.path(), &image, process.clone()).await;
        let (give_back, returned) = oneshot::channel();
        let mut live_stop = live_restart.stop_admitted_giving_back(Instant::now(), give_back);
        tokio::time::timeout(Duration::from_secs(5), r1_again_rx)
            .await
            .expect("live survivor must still be retained on restart and seen by stop")
            .expect("entered channel open");
        let _ = r1_again_rel_tx.send(Err(Error::other("still alive on second stop")));
        let live_report = live_stop
            .wait()
            .await
            .clone()
            .expect("second stop finishes with retained survivor");
        assert_eq!(
            (live_report.restart_remaining, live_report.failed),
            (1, 0),
            "matching live survivor must remain leased across restart: {live_report:?}"
        );
        drop(returned.await.expect("second stop returns directory"));
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Running,
                task_status: TaskStatus::InProgress,
                agent_status: AgentStatus::Running,
                has_lease: true,
                retry_attempt: None,
                pending_start_intents: 1,
            }
        );

        // Restart 2: original process is now gone. Unchanged R41 closes the
        // run and cancels the still-owned task with no automatic retry.
        process
            .seen
            .lock()
            .expect("scripted seen lock")
            .remove(&PID);
        let gone_restart = open_scripted(temp.path(), &image, process.clone()).await;
        let (give_back, returned) = oneshot::channel();
        let gone_report = gone_restart
            .stop_admitted_giving_back(Instant::now(), give_back)
            .wait()
            .await
            .clone()
            .expect("restart after process exit is clean");
        assert_eq!(
            (gone_report.restart_remaining, gone_report.failed),
            (0, 0),
            "{gone_report:?}"
        );
        drop(returned.await.expect("clean stop returns directory"));
        assert_eq!(
            inspect_stored(temp.path(), 1).await,
            StoredSurvivor {
                run_status: RunStatus::Cancelled,
                task_status: TaskStatus::Cancelled,
                agent_status: AgentStatus::Idle,
                has_lease: false,
                retry_attempt: None,
                pending_start_intents: 0,
            }
        );
    }

    /// E777 W3 (parked startup scope): when startup has supplied no earlier
    /// survivor inventory — either because the begun build returned at or past
    /// the drain deadline and was parked, or because the 19 s bound fired while
    /// startup was still pending — shutdown explicitly reports
    /// `inventory unavailable` once without implying all cases were identified,
    /// returns an unclean stop error (exit 1 path) and keeps the directory held.
    #[tokio::test]
    async fn parked_startup_without_inventory_reports_inventory_unavailable_and_unclean_stop() {
        // Case 1: begun build returns past STOP_DRAIN and is parked.
        {
            let root = tempfile::tempdir().expect("invented tempdir for parked build");
            let path = root.path().join("data");
            let holder = tests::holder();
            let data = Arc::new(
                DataDir::acquire(&path, &holder).expect("acquire data dir for parked build"),
            );
            let (give_back, mut returned) = oneshot::channel();
            let told = Told::default();
            let logs = TimestampedLogs::default();
            let admitted = Instant::now() - STOP_DRAIN + Duration::from_millis(40);
            let build = async move {
                tokio::time::sleep(Duration::from_millis(80)).await;
                Err(Error::other("synthetic parked startup"))
            };

            let outcome = async {
                let mut stop = NativeRuntime::stop_begun_build_reporting(
                    data,
                    admitted,
                    build,
                    give_back,
                    told.reporter(),
                );
                stop.wait().await.clone()
            }
            .with_subscriber(logs.clone())
            .await;

            let err = outcome.expect_err("parked build must return unclean stop error");
            assert!(err.settled.is_none(), "{err:?}");
            assert!(!err.directory_free, "{err:?}");
            assert!(
                err.storage
                    .as_deref()
                    .is_some_and(|msg| msg.contains("past the drain deadline")),
                "{err:?}"
            );
            assert!(told.parts().is_empty());
            assert!(matches!(
                returned.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert!(matches!(
                DataDir::acquire(&path, &holder),
                Err(DataDirError::Held(_))
            ));
            let events = logs.events();
            assert_eq!(
                count_inventory_unavailable_logs(&events),
                1,
                "W3: parked startup must report inventory unavailable once: {events:?}"
            );
        }

        // Case 2: begun build stays pending past STOP_BOUND (hits incomplete()
        // first, then parks later when build finishes) — must log inventory
        // unavailable once before returning the unclean stop error.
        {
            let root = tempfile::tempdir().expect("invented tempdir for bound parked build");
            let path = root.path().join("data");
            let holder = tests::holder();
            let data = Arc::new(
                DataDir::acquire(&path, &holder).expect("acquire data dir for bound parked build"),
            );
            let (release_tx, release_rx) = oneshot::channel::<()>();
            let (done_tx, done_rx) = oneshot::channel::<()>();
            let (give_back, mut returned) = oneshot::channel();
            let told = Told::default();
            let logs = TimestampedLogs::default();
            let admitted = Instant::now() - STOP_BOUND + Duration::from_millis(80);
            let build = async move {
                let _ = release_rx.await;
                let _ = done_tx.send(());
                Err(Error::other("synthetic build ended past bound"))
            };

            let outcome = async {
                let mut stop = NativeRuntime::stop_begun_build_reporting(
                    data,
                    admitted,
                    build,
                    give_back,
                    told.reporter(),
                );
                stop.wait().await.clone()
            }
            .with_subscriber(logs.clone())
            .await;

            let err = outcome.expect_err("pending build at bound must return unclean stop error");
            assert!(err.settled.is_none(), "{err:?}");
            assert!(!err.directory_free, "{err:?}");
            assert!(
                err.storage
                    .as_deref()
                    .is_some_and(|msg| msg.starts_with("stop incomplete at its bound")),
                "{err:?}"
            );
            assert_eq!(
                count_inventory_unavailable_logs(&logs.events()),
                1,
                "W3: bound without inventory must report inventory unavailable once before returning"
            );

            let _ = release_tx.send(());
            tokio::time::timeout(Duration::from_secs(5), done_rx)
                .await
                .expect("detached build finishes")
                .expect("done sender alive");
            tokio::time::sleep(Duration::from_millis(40)).await;
            assert!(matches!(
                returned.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert_eq!(
                count_inventory_unavailable_logs(&logs.events()),
                1,
                "W3: subsequent park() must not duplicate inventory unavailable notice"
            );
        }
    }
}

/// The seal on a real inactive owner over an invented project. No dispatch:
/// each route's own refusal is proved at its check.
#[cfg(test)]
mod seal_tests {
    use super::*;
    use orch_core::store::{Entity, Lane, StorageExt};

    fn owner() -> Caller {
        Caller {
            project: "synthetic-seal".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        }
    }

    async fn open(root: &std::path::Path) -> NativeRuntime {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir(root.join(".orchestry")).expect("the invented project");
        // No start is made here, so the held image is never run.
        let image = root.join("unused-held-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 127\n").expect("an unused image");
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
            .expect("a private image");
        let data = DataDir::acquire(&root.join("data"), &tests::holder())
            .expect("the invented data directory");
        NativeRuntime::build(
            root.to_path_buf(),
            Arc::new(data),
            owner(),
            image,
            EnvSnapshot {
                base: vec![("HOME".into(), root.as_os_str().into())],
                forced: vec![],
            },
            tests::seams(root),
        )
        .await
        .expect("an inactive owner")
    }

    /// A queued write, as entered work makes while it settles.
    async fn write(runtime: &NativeRuntime, id: &'static str) -> orch_core::store::Result<()> {
        runtime
            .inner
            .storage
            .transaction(owner(), Lane::Entities, move |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = id.into();
                unit.create(Entity::Task(Box::new(task))).map(|_| ())
            })
            .await
    }

    #[test]
    fn a_seal_closes_new_claims_and_leaves_admitted_work_its_tracker_and_writes() {
        with_stop_test_runtime(|| async {
            let root = tempfile::tempdir().expect("an invented project");
            let runtime = open(root.path()).await;
            let outbound = runtime.inner.outbound.clone();
            let work = runtime.inner.work.clone();
            assert!(!outbound.is_sealed());

            let admitted = tokio::time::Instant::now();
            runtime.seal(admitted);
            runtime.seal(admitted);

            assert!(outbound.is_sealed());
            assert!(!work.is_sealed(), "an admitted start lost its child");
            write(&runtime, "tsk_admitted")
                .await
                .expect("entered work settles inside the drain");
            drop(outbound);
            runtime
                .stop_admitted(admitted)
                .wait()
                .await
                .as_ref()
                .expect("a clean stop after the seal");
            assert!(work.is_sealed(), "the stop left the tracker open");
        });
    }

    /// E868: the seal counts the kill from admission, 10 s, and the workers'
    /// cutoff, which the writer's drain shares, 11 s from it. Neither counts
    /// from the moment of the call, and the first admission stands.
    #[test]
    fn the_seal_counts_the_kill_from_admission_and_the_workers_cutoff_from_the_drain() {
        with_stop_test_runtime(|| async {
            let root = tempfile::tempdir().expect("an invented project");
            let runtime = open(root.path()).await;
            let admitted = tokio::time::Instant::now();
            assert_eq!(runtime.inner.lifecycle.worker_cutoff(), None);

            runtime.seal(admitted);
            runtime.seal(admitted + std::time::Duration::from_secs(3));

            assert_eq!(
                runtime
                    .inner
                    .held
                    .begin_shutdown_grace_at(std::time::Instant::now()),
                (admitted + orch_core::process::DEFAULT_KILL_GRACE).into_std(),
                "the reapers kill 10 s after admission"
            );
            assert_eq!(
                runtime.inner.lifecycle.worker_cutoff(),
                Some(admitted + STOP_DRAIN),
                "the workers end 11 s after admission, with the writer's drain"
            );
            assert!(STOP_DRAIN > orch_core::process::DEFAULT_KILL_GRACE);
            let _ = runtime.stop_admitted(admitted).wait().await;
        });
    }

    #[test]
    fn the_seal_sets_the_write_cutoff_from_the_admission_and_the_first_one_stands() {
        with_stop_test_runtime(|| async {
            let root = tempfile::tempdir().expect("an invented project");
            let runtime = open(root.path()).await;
            let now = tokio::time::Instant::now();
            let spent = now
                .checked_sub(STOP_DRAIN)
                .expect("the clock is past one drain");

            runtime.seal(spent);
            runtime.seal(now);

            assert!(
                write(&runtime, "tsk_late").await.is_err(),
                "a write was accepted after the first cutoff"
            );
            // The outcome of a stop with its drain already spent is not at issue.
            let _ = runtime.stop_admitted(spent).wait().await;
        });
    }

    #[tokio::test]
    async fn a_sealed_provider_closes_to_new_starts_and_still_serves_reservations() {
        let work = Arc::new(SpawnWork::default());
        let sealed = Arc::new(AtomicBool::new(false));
        let provider = SealedSpawnAdmission {
            tracked: TrackedSpawnAdmission::new(SpawnDomain::default(), work.clone()),
            sealed: sealed.clone(),
        };
        assert!(!provider.is_closed());

        sealed.store(true, Ordering::Release);

        assert!(provider.is_closed());
        // The criterion of a finishing run takes one of these.
        assert!(provider.reserve().await.try_admit());
        work.seal();
        assert!(!provider.reserve().await.try_admit());
    }
}

/// The served remote entry under the saved dispatch state (R44): a real
/// inactive owner over an invented project, the real directory files and a
/// scripted link in place of a socket. The automatic cases use in-process
/// launch routes without starting a daemon.
#[cfg(test)]
mod remote_entry {
    use super::*;
    use crate::{
        joined_controls::{Acceptance, Accepted, Book, Controls, Launch, Origin, Row},
        orchestrator::lifecycle_v2::outbound::{
            Dispatched, Request,
            tests::{ALIAS, Link, REMOTE, full},
        },
        peer_facade::PeerFacade as _,
    };
    use orch_core::{
        remote::RemoteSubmit,
        store::{Entity, EntityKind, Lane, StorageExt},
    };
    use orch_domain::{RemoteConfig, RemoteStatus, TaskStatus, WorkspaceMode};
    use orch_infra::storage::remote::FileRemoteStore;
    use std::time::Duration;

    const TASK: &str = "tsk_remote";

    fn owner() -> Caller {
        Caller {
            project: "synthetic-remote-entry".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        }
    }

    /// The scripted link as the transport's ordered acceptance.
    struct Accepts(Arc<Link>);
    impl Acceptance for Accepts {
        fn accept_original(&self, request: RemoteSubmit, permit: &dyn Fn() -> bool) -> Accepted {
            let reason = if !permit() {
                "not permitted".into()
            } else {
                match self.0.submit_original(request.clone()) {
                    Ok(handle) => return Accepted::Accepted(handle),
                    Err(error) => error.to_string(),
                }
            };
            Accepted::Returned {
                request: Box::new(request),
                reason,
            }
        }
        fn discard_unsent(&self, _: &str, _: &str) -> bool {
            false
        }
    }

    struct Served {
        _root: tempfile::TempDir,
        runtime: NativeRuntime,
        link: Arc<Link>,
    }

    async fn prepared(
        seam: TestSeam,
    ) -> (
        tempfile::TempDir,
        Inactive,
        Arc<Link>,
        RemoteConfig,
        RemoteStatus,
    ) {
        let root = tempfile::tempdir().expect("an invented project");
        let path = root.path();
        std::fs::create_dir(path.join(".orchestry")).expect("the invented project");
        let data = DataDir::acquire(&path.join("data"), &tests::holder())
            .expect("the invented data directory");
        let engine = build_with_seam(
            path.into(),
            Arc::new(data),
            owner(),
            tests::image(path),
            tests::environment(path),
            tests::seams(path),
            ElapsedSeam::default(),
            seam,
        )
        .await
        .expect("an inactive owner");
        let link = Link::new(
            engine.storage.clone(),
            engine.peer.take_issuer().expect("the one issuer"),
        );
        let controller = engine
            .remote_projection
            .metadata
            .peer_id()
            .await
            .expect("the native controller identity");
        *link.controller.lock().expect("scripted controller") = controller;
        engine.peer.prepare().await.expect("no earlier original");
        let paths = Paths::new(path);
        let directory = FileRemoteStore::new(paths.clone());
        let remote = RemoteConfig {
            alias: ALIAS.into(),
            addr: "127.0.0.1:7690".into(),
            added_at: "2026-12-28T00:00:00Z".into(),
        };
        directory
            .add(remote.clone())
            .await
            .expect("the remote is configured");
        let mut agent = orch_core::test_support::make_agent();
        agent.id = "w-agent".into();
        agent.name = "WAgent".into();
        agent.capabilities = vec!["linux".into()];
        let status = RemoteStatus {
            alias: ALIAS.into(),
            addr: "127.0.0.1:7690".into(),
            online: true,
            last_seen: None,
            last_error: None,
            peer_name: Some("worker".into()),
            instance_id: Some("worker-instance-1".into()),
            os: Some("linux".into()),
            agents: vec![agent],
            peer_version: None,
            link_state: orch_domain::LinkState::Online,
            next_retry_at: None,
            attempts: 0,
        };
        directory
            .write_status(&status)
            .await
            .expect("the remote is advertised");
        engine.facade.remotes().await.expect("the registry");
        (root, engine, link, remote, status)
    }

    fn advertise(
        engine: &Inactive,
        remote: &RemoteConfig,
        status: &RemoteStatus,
    ) -> crate::peer_facade::LinkTicket {
        let number = engine.remote_projection.aliases.numbers()[&remote.alias];
        let ticket = engine
            .facade
            .link_begin(remote, number)
            .expect("the registered alias");
        engine.facade.link_ready(&ticket, status);
        ticket
    }

    async fn served() -> Served {
        let (root, engine, link, remote, status) = prepared(TestSeam::default()).await;
        engine
            .peer
            .install(link.clone(), link.clone(), Vec::new())
            .expect("the scripted link");
        advertise(&engine, &remote, &status);
        Served {
            runtime: NativeRuntime::served(engine).expect("the served form"),
            link,
            _root: root,
        }
    }

    #[derive(Clone, Copy)]
    enum Installation {
        Absent,
        Incomplete,
        DialOnly,
        StopsAtEnqueue,
    }

    struct StopAtEnqueue {
        controls: Arc<Controls>,
        link: Arc<Link>,
        at_cutoff: Arc<AtomicBool>,
    }

    impl Acceptance for StopAtEnqueue {
        fn accept_original(&self, request: RemoteSubmit, permit: &dyn Fn() -> bool) -> Accepted {
            assert!(permit(), "the start passed its second permission");
            assert!(
                self.controls
                    .fences()
                    .publish_stop(std::time::Instant::now())
            );
            // A start admitted before Stop may enqueue through the drain.
            // Advance the controls' clock to the cutoff before the link asks.
            self.at_cutoff.store(true, Ordering::SeqCst);
            Accepts(self.link.clone()).accept_original(request, permit)
        }

        fn discard_unsent(&self, _: &str, _: &str) -> bool {
            false
        }
    }

    struct Room;
    #[async_trait::async_trait]
    impl DiskProbe for Room {
        async fn space(&self, _: &Path) -> io::Result<FilesystemSpace> {
            Ok(FilesystemSpace {
                available_bytes: 20 << 30,
                total_bytes: 40 << 30,
            })
        }
    }

    async fn automatic_fixture(
        installation: Installation,
        on: bool,
    ) -> (Served, Arc<Controls>, RemoteConfig, RemoteStatus) {
        automatic_fixture_with_seam(installation, on, TestSeam::default()).await
    }

    async fn automatic_fixture_with_seam(
        installation: Installation,
        on: bool,
        seam: TestSeam,
    ) -> (Served, Arc<Controls>, RemoteConfig, RemoteStatus) {
        let (root, engine, link, remote, status) = prepared(seam).await;
        let at_cutoff = Arc::new(AtomicBool::new(false));
        let clock_cutoff = at_cutoff.clone();
        let controls = Arc::new(Controls::new(move || {
            let now = std::time::Instant::now();
            if clock_cutoff.load(Ordering::SeqCst) {
                now + crate::joined_controls::DRAIN_BOUND
            } else {
                now
            }
        }));
        let runtime = NativeRuntime::over(engine);
        match installation {
            Installation::Absent => {}
            Installation::Incomplete => runtime
                .install_transport(link.clone(), link.clone(), vec![])
                .expect("the old install entry"),
            Installation::DialOnly | Installation::StopsAtEnqueue => {
                let acceptance: Arc<dyn Acceptance> =
                    if matches!(installation, Installation::StopsAtEnqueue) {
                        Arc::new(StopAtEnqueue {
                            controls: controls.clone(),
                            link: link.clone(),
                            at_cutoff,
                        })
                    } else {
                        Arc::new(Accepts(link.clone()))
                    };
                runtime
                    .install_transport_with_acceptance(
                        link.clone(),
                        link.clone(),
                        vec![],
                        acceptance,
                    )
                    .expect("the transport without a listener");
            }
        }
        runtime
            .serve_dispatch(controls.clone(), false, Some(on), None)
            .await
            .expect("install saved switch writer");
        runtime
            .inner
            .install_launches(Arc::new(Room))
            .expect("install launch routes");
        assert!(runtime.inner.peer_listener.get().is_none());
        controls.step(Book::activate);
        (
            Served {
                runtime,
                link,
                _root: root,
            },
            controls,
            remote,
            status,
        )
    }

    async fn round(served: &Served, controls: &Arc<Controls>) {
        planned_round(served, controls)
            .await
            .expect("a planned round");
    }

    async fn planned_round(
        served: &Served,
        controls: &Arc<Controls>,
    ) -> std::result::Result<Vec<Launched>, LaunchError> {
        let launch = Arc::new(
            Launch::open(controls.clone(), Origin::Automatic, Row::On)
                .expect("an automatic launch"),
        );
        let routes = served
            .runtime
            .inner
            .launch_routes
            .get()
            .expect("staged launch routes");
        let row = routes.read_row().await.expect("read the saved switch");
        let mut launched = Vec::new();
        let result = routes
            .plan_round(&launch, row, Round::Tick, &mut launched)
            .await;
        launch.release();
        result.map(|_| launched)
    }

    #[tokio::test]
    async fn automatic_remote_already_finished_closes_the_controller_run_once() {
        use orch_core::remote::{RemoteOutcome, RemotePhaseUpdate, RemoteRunEvent};
        use orch_domain::RemotePhase;

        let (served, controls, remote, status) =
            automatic_fixture(Installation::DialOnly, true).await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        served
            .runtime
            .inner
            .storage
            .transaction(owner(), Lane::Entities, |unit| {
                unit.create(Entity::Config(orch_core::store::ConfigEntry {
                    key: "preapproval".into(),
                    value: "true".into(),
                }))?;
                Ok(())
            })
            .await
            .expect("the synthetic owner enables preapproval");
        served
            .link
            .terminal_at_submit
            .store(true, Ordering::Release);
        *served
            .link
            .terminal
            .lock()
            .expect("scripted terminal outcome") = Some(RemoteOutcome::Succeeded {
            summary: "synthetic success".into(),
            files_changed: vec![],
            branch: None,
            review_results: None,
            tokens: None,
        });
        // The reader sees a single hint. The first confirmation becomes stale
        // before the SQLite writer consumes it, so settlement needs fresh proof.
        served.link.terminal_turnover.store(true, Ordering::Release);
        *served.link.submit_events.lock().expect("scripted events") = vec![
            RemoteRunEvent::Phase(RemotePhaseUpdate {
                phase: RemotePhase::Queued,
                worker_task_id: Some("mirror".into()),
                reason: None,
            }),
            RemoteRunEvent::terminal_hint("2027-01-01T00:00:00.000Z".into()),
        ];
        round(&served, &controls).await;
        let settled = tokio::time::timeout(Duration::from_secs(3), async {
            while !matches!(served.task().await.entity, Entity::Task(task) if task.status == TaskStatus::Done)
                || served.link.count("closed-ack:") == 0
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        let submits = served.link.count("submit:");
        let acknowledgements = served.link.count("closed-ack:");
        settled.expect("automatic controller settles the already finished mirror");
        assert_eq!((submits, acknowledgements), (1, 1));
        assert_eq!(served.link.count("terminal-observation"), 2);
        assert_eq!(served.link.count("terminal-link-disconnected"), 1);
        let storage = &served.runtime.inner.storage;
        let view = storage.read(owner()).await.expect("settled snapshot");
        assert!(view.read_lease(TASK).await.expect("lease lookup").is_none());
        let key = served.link.sent.lock().expect("one original Submit")[0]
            .exec_key
            .clone();
        let row = view
            .read_peer_reservation(ALIAS, &key)
            .await
            .expect("reservation lookup")
            .expect("closed reservation");
        assert_eq!(
            row.state,
            orch_core::store::leases::restart::PeerReservationState::Closed
        );
        drop(view);
        assert!(
            storage
                .transaction(owner(), Lane::Entities, |unit| unit
                    .get_restart_binding(TASK))
                .await
                .expect("binding lookup")
                .is_none()
        );
        assert_eq!(served.runtime.shutdown().await.failed, 0);
    }

    #[tokio::test]
    async fn manual_remote_publishes_running_and_settles_on_the_same_consumer() {
        use orch_core::remote::{RemoteOutcome, RemotePhaseUpdate, RemoteRunEvent};
        use orch_domain::{RemotePhase, RunStatus};
        let served = served().await;
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        let answer = served.launched("controller-manual", Origin::Owner).await;
        let Dispatched::Submitted { run, .. } = answer else {
            panic!("manual Submit: {answer:?}");
        };
        for (phase, mirror) in [
            (RemotePhase::Queued, "mirror"),
            (RemotePhase::Running, "different-mirror"),
        ] {
            served.link.send(
                &run,
                RemoteRunEvent::Phase(RemotePhaseUpdate {
                    phase,
                    worker_task_id: Some(mirror.into()),
                    reason: None,
                }),
            );
        }
        served.link.send(
            &run,
            RemoteRunEvent::Numbered {
                seq: 1,
                event: orch_core::adapter::AgentEvent::new(
                    orch_core::adapter::AgentEventKind::Output,
                    "2027-01-01T00:00:00.000Z",
                    serde_json::json!({"text": "authorized progress"}),
                ),
            },
        );
        let snapshot = |status: RunStatus| {
            let storage = served.runtime.inner.storage.clone();
            let run = run.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        let view = storage.read(owner()).await.expect("snapshot");
                        let events = view.read_events_tail(&run, 2).await.expect("read events");
                        let row = view
                            .get(EntityKind::Run, &run)
                            .await
                            .expect("read run")
                            .expect("claimed run");
                        if !events.is_empty()
                            && matches!(row.entity, Entity::Run(run) if run.status == status)
                        {
                            return events;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("event and exact controller run status")
            }
        };
        let preparing = snapshot(RunStatus::Preparing).await;
        assert_eq!(preparing.len(), 1);
        assert_eq!(preparing[0].seq, 1);
        assert_eq!(preparing[0].event.data["text"], "authorized progress");
        served.link.send(
            &run,
            RemoteRunEvent::Phase(RemotePhaseUpdate {
                phase: RemotePhase::Running,
                worker_task_id: Some("mirror".into()),
                reason: None,
            }),
        );
        assert_eq!(snapshot(RunStatus::Running).await, preparing);
        assert_eq!(served.link.count("closed-ack:"), 0);
        *served.link.terminal.lock().expect("scripted outcome") =
            Some(RemoteOutcome::ReviewFailed {
                summary: "needs synthetic review".into(),
                review_results: vec![],
            });
        served.link.send(
            &run,
            RemoteRunEvent::terminal_hint("2027-01-01T00:00:00.000Z".into()),
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while served.link.count("closed-ack:") == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("acknowledgement after settlement");
        assert!(
            matches!(served.task().await.entity, Entity::Task(task) if task.status == TaskStatus::Review)
        );
        assert_eq!(served.link.count("submit:"), 1);
        assert_eq!(served.link.count("closed-ack:"), 1);
        assert_eq!(served.runtime.shutdown().await.failed, 0);
    }

    #[tokio::test]
    async fn automatic_remote_failed_terminal_save_keeps_custody_without_acknowledging() {
        use orch_core::remote::{RemoteOutcome, RemoteRunEvent};
        use orch_core::store::leases::restart::PeerReservationState;
        use orch_domain::RunStatus;
        let (served, controls, remote, status) =
            automatic_fixture(Installation::DialOnly, true).await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        let data = served
            .runtime
            .inner
            .directory
            .upgrade()
            .expect("held directory");
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("synthetic writer for the failure trigger");
        connection
            .execute(
                "CREATE TRIGGER refuse_close BEFORE UPDATE OF state ON peer_reservations
             WHEN NEW.state = 'closed' BEGIN SELECT RAISE(ABORT, 'synthetic close refusal'); END",
                [],
            )
            .expect("inject a close write failure");
        drop(connection);
        drop(data);
        served
            .link
            .terminal_at_submit
            .store(true, Ordering::Release);
        *served.link.terminal.lock().expect("scripted outcome") = Some(RemoteOutcome::Cancelled {
            reason: "scripted worker settled".into(),
        });
        *served.link.submit_events.lock().expect("scripted events") =
            vec![RemoteRunEvent::terminal_hint(
                "2027-01-01T00:00:00.000Z".into(),
            )];
        round(&served, &controls).await;
        tokio::time::timeout(Duration::from_secs(3), async {
            while served.link.count("terminal-observation") == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the controller observes the scripted worker");
        let phases = served.runtime.inner.peer.shutdown().await;
        assert!(
            phases
                .iter()
                .any(|result| matches!(result, Ok(phase) if phase.is_err()))
        );
        assert_eq!(
            (
                served.link.count("submit:"),
                served.link.count("closed-ack:")
            ),
            (1, 0)
        );
        let view = served
            .runtime
            .inner
            .storage
            .read(owner())
            .await
            .expect("snapshot after rollback");
        let lease = view
            .read_lease(TASK)
            .await
            .expect("lease lookup")
            .expect("retained lease");
        let reservation = view
            .read_peer_reservation(ALIAS, &lease.run)
            .await
            .expect("reservation lookup")
            .expect("retained reservation");
        assert_eq!(reservation.state, PeerReservationState::Uncertain);
        let row = view
            .get(EntityKind::Run, &lease.run)
            .await
            .expect("run lookup")
            .expect("retained run");
        assert!(matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Preparing));
        assert!(
            matches!(served.task().await.entity, Entity::Task(task) if task.status == TaskStatus::InProgress)
        );
        drop(view);
        served.runtime.shutdown().await;
    }

    #[tokio::test]
    async fn automatic_tick_selects_online_assigned_or_capable_workers_once() {
        for assigned in [true, false] {
            let (served, controls, remote, status) =
                automatic_fixture(Installation::DialOnly, true).await;
            served
                .seed(move |task| {
                    task.labels.push("cap:linux".into());
                    if assigned {
                        task.assignee = Some(REMOTE.into());
                    }
                })
                .await;
            let before = served.task().await;
            round(&served, &controls).await;
            served.assert_nothing_given_out(&before).await;

            advertise(&served.runtime.inner, &remote, &status);
            let second = "tsk_second_remote";
            served
                .runtime
                .inner
                .storage
                .transaction(owner(), Lane::Entities, move |unit| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = second.into();
                    task.assignee = Some(REMOTE.into());
                    task.priority = 4;
                    unit.create(Entity::Task(Box::new(task))).map(|_| ())
                })
                .await
                .expect("a second task for the same worker agent");

            served
                .runtime
                .inner
                .start_automatic()
                .expect("start the in-process automatic loop");
            served.runtime.inner.wake_automatic();
            tokio::time::timeout(Duration::from_secs(5), async {
                while served.link.count("submit") == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the projected agent receives its original submit");
            round(&served, &controls).await;
            let view = served
                .runtime
                .inner
                .storage
                .read(owner())
                .await
                .expect("read claims");
            let lease = view
                .read_lease(TASK)
                .await
                .expect("read the first lease")
                .expect("one lease");
            assert_eq!(lease.agent, REMOTE);
            assert!(
                view.read_lease(second)
                    .await
                    .expect("read the second lease")
                    .is_none()
            );
            assert_eq!(served.link.count("submit"), 1);
            drop(view);
            served.runtime.shutdown().await;
        }
    }

    #[tokio::test]
    async fn automatic_tick_requires_acceptance_and_the_saved_on_switch() {
        for installation in [Installation::Absent, Installation::Incomplete] {
            let (served, controls, remote, status) = automatic_fixture(installation, true).await;
            advertise(&served.runtime.inner, &remote, &status);
            served
                .seed(|task| task.assignee = Some(REMOTE.into()))
                .await;
            let before = served.task().await;
            round(&served, &controls).await;
            served.assert_nothing_given_out(&before).await;
            served.runtime.shutdown().await;
        }

        let (served, controls, remote, status) =
            automatic_fixture(Installation::DialOnly, true).await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        let before = served.task().await;
        // A saved Off refuses the round even with the last live Book state On.
        served.save(false).await;
        round(&served, &controls).await;
        served.assert_nothing_given_out(&before).await;
        served.runtime.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn automatic_start_rechecks_the_link_generation_on_the_writer() {
        let (served, controls, remote, status) =
            automatic_fixture(Installation::DialOnly, true).await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        let before = served.task().await;
        let (entered, wait) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        *served
            .link
            .preflight_gate
            .lock()
            .expect("the scripted preflight probe") = Some((entered, released));
        let replace = async {
            tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(5)))
                .await
                .expect("the observation task")
                .expect("the preflight began");
            // Same alias registration, worker and advertisement, new link.
            advertise(&served.runtime.inner, &remote, &status);
            release.send(()).expect("preflight still owns its wait");
        };
        tokio::join!(round(&served, &controls), replace);
        assert_eq!(served.link.count("pin"), 1);
        assert_eq!(served.link.count("submit"), 0);
        assert_eq!(served.task().await, before);
        let view = served
            .runtime
            .inner
            .storage
            .read(owner())
            .await
            .expect("read claims");
        assert!(
            view.read_lease(TASK)
                .await
                .expect("read the lease")
                .is_none()
        );
        drop(view);
        served.runtime.shutdown().await;
    }

    #[tokio::test]
    async fn automatic_start_stop_at_enqueue_leaves_one_fenced_reservation() {
        let (served, controls, remote, status) =
            automatic_fixture(Installation::StopsAtEnqueue, true).await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        round(&served, &controls).await;
        let view = served
            .runtime
            .inner
            .storage
            .read(owner())
            .await
            .expect("read claims");
        let lease = view
            .read_lease(TASK)
            .await
            .expect("read lease")
            .expect("the held reservation");
        assert!(
            view.read_peer_reservation(ALIAS, &lease.run)
                .await
                .expect("read reservation")
                .is_some()
        );
        assert_eq!(served.link.count("pin"), 1);
        assert_eq!(served.link.count("submit"), 0);
        drop(view);
        served.runtime.shutdown().await;
    }

    #[tokio::test]
    async fn automatic_remote_preclaim_failure_leaves_independent_local_work_eligible() {
        let (served, controls, remote, status) =
            automatic_fixture(Installation::DialOnly, true).await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| {
                task.assignee = Some(REMOTE.into());
                task.priority = 1;
            })
            .await;
        let before = served.task().await;
        std::fs::write(
            Paths::new(served._root.path()).peer_id_path(),
            "invalid test peer id",
        )
        .expect("make the controller identity read fail before claiming");
        served
            .runtime
            .inner
            .storage
            .transaction(owner(), Lane::Entities, |unit| {
                let mut agent = orch_core::test_support::make_agent();
                agent.config.command = Some("printf local-output".into());
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_independent_local".into();
                task.assignee = Some(agent.id.clone());
                task.workspace_mode = Some(WorkspaceMode::Shared);
                unit.create(Entity::Agent(Box::new(agent)))?;
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .expect("seed unrelated local work");

        let launched = planned_round(&served, &controls)
            .await
            .expect("round survives");
        assert_eq!(launched.len(), 1);
        assert_eq!(launched[0].task, "tsk_independent_local");
        assert_eq!(served.link.preflights.load(Ordering::SeqCst), 0);
        served.assert_nothing_given_out(&before).await;
        assert_eq!(served.runtime.shutdown().await.failed, 0);
    }

    #[tokio::test]
    async fn automatic_remote_stale_projection_falls_back_in_the_same_round() {
        let (served, controls, remote, mut status) =
            automatic_fixture(Installation::DialOnly, true).await;
        let mut alternate = status.agents[0].clone();
        alternate.id = "alternate".into();
        alternate.name = "Alternate".into();
        status.agents.push(alternate);
        let ticket = advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.labels.push("cap:linux".into()))
            .await;

        let gate = served.runtime.inner.lifecycle.hold_claim_gate().await;
        let (pending, waiting) = tokio::sync::oneshot::channel();
        let mut answer = Box::pin(Lifecycle::observing_gate_wait(
            pending,
            round(&served, &controls),
        ));
        tokio::select! {
            () = &mut answer => panic!("the start must wait at the claim gate"),
            seen = waiting => seen.expect("the planner selected a projected agent"),
        }
        // Both agents were offered; only the second is still available.
        status.agents.remove(0);
        served.runtime.inner.facade.link_ready(&ticket, &status);
        drop(gate);
        answer.await;

        let view = served
            .runtime
            .inner
            .storage
            .read(owner())
            .await
            .expect("read claims");
        let lease = view
            .read_lease(TASK)
            .await
            .expect("read lease")
            .expect("same task claimed");
        assert_eq!(lease.agent, format!("alternate@{ALIAS}"));
        assert_eq!(served.link.preflights.load(Ordering::SeqCst), 1);
        assert_eq!(served.link.count("pin"), 1);
        assert_eq!(served.link.count("submit"), 1);
        drop(view);
        served.runtime.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn automatic_remote_unknown_commit_stops_the_round_without_sending() {
        let (send, recv) = std::sync::mpsc::channel();
        let (served, controls, remote, status) = automatic_fixture_with_seam(
            Installation::DialOnly,
            true,
            TestSeam {
                faults: Some(send),
                ..TestSeam::default()
            },
        )
        .await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        let faults = recv.try_recv().expect("storage fault control");
        let (entered, wait) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        *served
            .link
            .preflight_gate
            .lock()
            .expect("the scripted preflight probe") = Some((entered, released));
        let arm = async {
            tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(5)))
                .await
                .expect("the observation task")
                .expect("preparation is complete and the claim is about to begin");
            faults
                .arm(CommitFault::CommittedUnknown)
                .expect("the claim commits without a confirmed answer");
            release.send(()).expect("preflight still owns its wait");
        };

        let (answer, ()) = tokio::join!(planned_round(&served, &controls), arm);
        assert!(matches!(answer, Err(LaunchError::Lost)), "{answer:?}");
        let view = served
            .runtime
            .inner
            .storage
            .read(owner())
            .await
            .expect("read claims");
        let lease = view
            .read_lease(TASK)
            .await
            .expect("read lease")
            .expect("committed claim");
        assert!(
            view.read_peer_reservation(ALIAS, &lease.run)
                .await
                .expect("read reservation")
                .is_some()
        );
        assert_eq!(served.link.count("pin"), 1);
        assert_eq!(served.link.count("submit"), 0);
        drop(view);
        served.runtime.shutdown().await;
    }

    impl Served {
        async fn save(&self, on: bool) {
            self.runtime
                .inner
                .storage
                .saved_dispatch(owner())
                .expect("the owner's switch")
                .save(on)
                .await
                .expect("the state is saved");
        }

        async fn seed(&self, edit: impl FnOnce(&mut orch_domain::Task) + Send + 'static) {
            self.runtime
                .inner
                .storage
                .transaction(owner(), Lane::Entities, move |unit| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = TASK.into();
                    task.workspace_mode = Some(WorkspaceMode::Shared);
                    edit(&mut task);
                    unit.create(Entity::Task(Box::new(task))).map(|_| ())
                })
                .await
                .expect("the task is seeded");
        }

        fn request(key: &str) -> Request {
            Request {
                task: TASK.into(),
                agent: REMOTE.into(),
                key: full(key),
                explicit: false,
            }
        }

        /// A request of the public entry, which carries no origin.
        async fn automatic(&self, key: &str, explicit: bool) -> Dispatched {
            let mut request = Self::request(key);
            request.explicit = explicit;
            self.runtime
                .dispatch_remote(request)
                .await
                .expect("a decided request")
        }

        /// A request under launch controls that name `origin` and that read
        /// the saved row as on, so only the route's own read can refuse it.
        async fn launched(&self, key: &str, origin: Origin) -> Dispatched {
            let started = std::time::Instant::now();
            let controls = Arc::new(Controls::new(move || started));
            controls.step(Book::activate);
            let launch = Launch::open(controls, origin, Row::On).expect("a request id");
            self.runtime
                .inner
                .outbound
                .dispatch_controlled(
                    Self::request(key),
                    Some((Arc::new(launch), Arc::new(Accepts(self.link.clone())))),
                )
                .await
                .expect("a decided request")
        }

        async fn task(&self) -> orch_core::store::Record {
            self.runtime
                .inner
                .storage
                .read(owner())
                .await
                .expect("a read")
                .get(EntityKind::Task, TASK)
                .await
                .expect("a read")
                .expect("the seeded task")
        }

        /// Nothing was given out: no pin or Submit, no lease, and the task row
        /// stands as `before` had it.
        async fn assert_nothing_given_out(&self, before: &orch_core::store::Record) {
            assert_eq!(self.link.calls(), Vec::<String>::new());
            assert_eq!(&self.task().await, before);
            let view = self
                .runtime
                .inner
                .storage
                .read(owner())
                .await
                .expect("a read");
            assert!(view.read_lease(TASK).await.expect("a read").is_none());
        }

        /// The public entry's answer to a request seen waiting for the claim
        /// gate, with `meanwhile` done before the gate is given back. By then
        /// the request has missed the stored receipt once.
        async fn request_behind_gate(
            &self,
            key: &str,
            meanwhile: impl std::future::Future<Output = ()>,
        ) -> std::result::Result<Dispatched, NativeRemoteError> {
            let gate = self.runtime.inner.lifecycle.hold_claim_gate().await;
            let (pending, waiting) = tokio::sync::oneshot::channel();
            let mut answer = Box::pin(Lifecycle::observing_gate_wait(
                pending,
                self.runtime.dispatch_remote(Self::request(key)),
            ));
            tokio::select! {
                early = &mut answer => panic!("the request did not wait: {early:?}"),
                seen = waiting => seen.expect("the request waits at the claim gate"),
            }
            meanwhile.await;
            drop(gate);
            answer.await
        }
    }

    #[tokio::test]
    async fn while_dispatch_is_off_only_the_owners_origin_sends() {
        let served = served().await;
        served.seed(|_| {}).await;
        served.save(false).await;
        let before = served.task().await;
        // `explicit` selects task statuses and is no override. The second body
        // is no conflict, so the first refusal stored no receipt.
        for explicit in [false, true] {
            let refused = served.automatic("off", explicit).await;
            assert_eq!(refused, Dispatched::Blocked("switched_off"), "{explicit}");
        }
        // Controls that say nothing of an owner are no override either.
        let refused = served.launched("off", Origin::Automatic).await;
        assert_eq!(refused, Dispatched::Blocked("switched_off"));
        served.assert_nothing_given_out(&before).await;

        let owned = served.launched("off", Origin::Owner).await;
        let Dispatched::Submitted { run, .. } = owned else {
            panic!("{owned:?}")
        };
        assert_eq!(served.link.count("submit"), 1);
        // Its receipt replays while dispatch is off, and past the seal, which
        // otherwise refuses before the switch is asked.
        let replayed = Dispatched::Replay(Some(run));
        assert_eq!(served.automatic("off", false).await, replayed);
        served.runtime.seal(tokio::time::Instant::now());
        assert_eq!(served.automatic("off", false).await, replayed);
        assert_eq!(
            served.automatic("after-seal", false).await,
            Dispatched::Blocked("shutting_down")
        );
        assert_eq!(served.link.count("submit"), 1);
        served.runtime.shutdown().await;
    }

    #[tokio::test]
    async fn outbound_entry_submits_ordinary_work_with_an_admitted_inbound_controller() {
        use crate::peer_facade::{PeerController, PeerWorker, PeerWorkerAdmission};

        let served = served().await;
        served.seed(|_| {}).await;
        served.save(false).await;
        let facade = &served.runtime.inner.facade;
        PeerWorker::prepare(facade.as_ref())
            .await
            .expect("prepare the inbound owner");
        let controller = PeerController {
            instance_id: "inbound-controller".into(),
            name: "controller".into(),
            admission: PeerWorkerAdmission::default(),
        };
        facade
            .connected(&controller)
            .await
            .expect("admit the inbound controller");
        assert!(facade.inbound().dispatchable(&controller.instance_id));

        let started = served.launched("with-inbound", Origin::Owner).await;
        assert!(
            matches!(started, Dispatched::Submitted { .. }),
            "{started:?}"
        );
        assert_eq!(served.link.count("submit"), 1);
        assert_eq!(served.runtime.shutdown().await.failed, 0);
    }

    /// The automatic round, not an owner's request: one owner holds an admitted
    /// inbound controller while it plans for a remote worker. That controller's
    /// mirror ranks first and names the same agent; only the ordinary task is
    /// claimed and submitted. A revoked or departed session cannot come back
    /// without a new `connected`, so admission seen on both sides of the round
    /// held through the start.
    #[tokio::test]
    async fn automatic_round_submits_only_ordinary_work_while_an_inbound_controller_stays_admitted()
    {
        use crate::peer_facade::{PeerController, PeerWorker, PeerWorkerAdmission};

        const MIRROR: &str = "tsk_inbound_mirror";
        let (served, controls, remote, status) =
            automatic_fixture(Installation::DialOnly, true).await;
        advertise(&served.runtime.inner, &remote, &status);
        served
            .seed(|task| task.assignee = Some(REMOTE.into()))
            .await;
        served
            .runtime
            .inner
            .storage
            .transaction(owner(), Lane::Entities, |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = MIRROR.into();
                task.workspace_mode = Some(WorkspaceMode::Shared);
                task.assignee = Some(REMOTE.into());
                task.priority = 1;
                task.labels.push("remote-ctl:inbound-controller".into());
                unit.create(Entity::Task(Box::new(task))).map(|_| ())
            })
            .await
            .expect("the inbound mirror is seeded");
        let facade = &served.runtime.inner.facade;
        PeerWorker::prepare(facade.as_ref())
            .await
            .expect("prepare the inbound owner");
        let controller = PeerController {
            instance_id: "inbound-controller".into(),
            name: "controller".into(),
            admission: PeerWorkerAdmission::default(),
        };
        facade
            .connected(&controller)
            .await
            .expect("admit the inbound controller");
        assert!(facade.inbound().dispatchable(&controller.instance_id));

        round(&served, &controls).await;

        let view = served
            .runtime
            .inner
            .storage
            .read(owner())
            .await
            .expect("read claims");
        assert!(
            view.read_lease(MIRROR)
                .await
                .expect("read the mirror's lease")
                .is_none(),
            "the inbound mirror is never relayed"
        );
        let lease = view
            .read_lease(TASK)
            .await
            .expect("read the lease")
            .expect("the ordinary task is claimed");
        assert_eq!(lease.agent, REMOTE);
        let submitted: Vec<String> = served
            .link
            .sent
            .lock()
            .expect("the scripted send log")
            .iter()
            .map(|request| request.exec_key.clone())
            .collect();
        assert_eq!(submitted, [lease.run]);
        assert!(facade.inbound().dispatchable(&controller.instance_id));
        drop(view);
        let shutdown = served.runtime.shutdown().await;
        assert_eq!((shutdown.failed, shutdown.restart_remaining), (0, 0));
        assert_eq!(shutdown.workspace_outstanding, Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_damaged_state_refuses_every_origin_and_a_missing_one_is_off() {
        let served = served().await;
        served.seed(|_| {}).await;
        // A new database holds no row yet; there has to be one to damage.
        served.save(true).await;
        let data = served
            .runtime
            .inner
            .directory
            .upgrade()
            .expect("the held data");
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a second writer connection");
        let before = served.task().await;

        let damaged = connection
            .execute(
                "UPDATE daemon_config SET value = 'bad' WHERE key = 'dispatch'",
                [],
            )
            .expect("the row is damaged");
        assert_eq!(damaged, 1);
        let unreadable = Dispatched::Blocked("switch_unreadable");
        assert_eq!(served.automatic("damaged", false).await, unreadable);
        for origin in [Origin::Automatic, Origin::Owner] {
            let refused = served.launched("damaged", origin).await;
            assert_eq!(refused, unreadable, "{origin:?}");
        }
        served.assert_nothing_given_out(&before).await;

        let removed = connection
            .execute("DELETE FROM daemon_config WHERE key = 'dispatch'", [])
            .expect("the row is removed");
        assert_eq!(removed, 1);
        let refused = served.automatic("never-saved", false).await;
        assert_eq!(refused, Dispatched::Blocked("switched_off"));
        served.assert_nothing_given_out(&before).await;
        let owned = served.launched("never-saved", Origin::Owner).await;
        assert!(matches!(owned, Dispatched::Submitted { .. }), "{owned:?}");
        assert_eq!(served.link.count("submit"), 1);
        drop(connection);
        drop(data);
        served.runtime.shutdown().await;
    }

    #[tokio::test]
    async fn off_saved_while_a_request_waits_at_the_claim_gate_refuses_it() {
        let served = served().await;
        served.seed(|_| {}).await;
        served.save(true).await;
        let before = served.task().await;
        let refused = served
            .request_behind_gate("raced", served.save(false))
            .await
            .expect("a decided request");
        assert_eq!(refused, Dispatched::Blocked("switched_off"));
        served.assert_nothing_given_out(&before).await;

        // The control: the same wait with dispatch left on sends the same key.
        served.save(true).await;
        let sent = served
            .request_behind_gate("raced", async {})
            .await
            .expect("a decided request");
        assert!(matches!(sent, Dispatched::Submitted { .. }), "{sent:?}");
        assert_eq!(served.link.count("submit"), 1);
        served.runtime.shutdown().await;
    }

    #[tokio::test]
    async fn a_spent_retry_is_not_exhausted_while_dispatch_is_off() {
        let served = served().await;
        served
            .seed(|task| {
                task.status = TaskStatus::Retrying;
                task.attempts = 3;
                task.max_attempts = 3;
            })
            .await;
        served
            .runtime
            .inner
            .storage
            .transaction(owner(), Lane::Entities, |unit| {
                unit.put_retry(&orch_core::store::retries::Retry {
                    task: TASK.into(),
                    attempt: 3,
                    due_at: 0,
                    error: "earlier failure".into(),
                })
            })
            .await
            .expect("the spent retry is seeded");
        served.save(false).await;
        let before = served.task().await;
        let refused = served.automatic("spent", false).await;
        assert_eq!(refused, Dispatched::Blocked("switched_off"));
        served.assert_nothing_given_out(&before).await;

        // The control: with dispatch on, the same request records the failure.
        served.save(true).await;
        assert_eq!(
            served.automatic("spent", false).await,
            Dispatched::Exhausted(1)
        );
        let after = served.task().await;
        assert!(
            matches!(&after.entity, Entity::Task(task) if task.status == TaskStatus::Failed),
            "{after:?}"
        );
        assert_eq!(served.link.count("submit"), 0);
        served.runtime.shutdown().await;
    }

    /// SR-1 and R44 across a wait for the claim gate that is seen to be
    /// pending, on the local and the remote public entry.
    mod gate_wait {
        use super::*;
        use crate::orchestrator::lifecycle_v2::assembly::typed::{
            Core, Failure, Finish, Settled, Start, Store,
        };
        use orch_core::store::request_keys::{KEY_TTL_MS, RequestScope};

        const LOCAL: &str = "local-agent";
        const RUN: &str = "run_committed";

        /// What is stored under the request key while the start waits.
        #[derive(Clone, Copy, Debug)]
        enum Stored {
            Same,
            Changed,
            Absent,
            Expired,
            Foreign,
        }

        /// What stands in the start's way once it has the gate: claims held as
        /// by an unproven child, the writer past its drain cutoff, or both.
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Obstacle {
            Held,
            Cut,
            Both,
        }

        #[derive(Clone, Copy, Debug)]
        enum Answer {
            Replay,
            Conflict,
            /// The refusal the held claims give.
            Refused,
            /// No answer about the key, and no leave to run it again.
            Unknown,
        }

        const CASES: [(Stored, Obstacle, Answer); 10] = [
            (Stored::Same, Obstacle::Held, Answer::Replay),
            (Stored::Changed, Obstacle::Held, Answer::Conflict),
            (Stored::Absent, Obstacle::Held, Answer::Refused),
            (Stored::Expired, Obstacle::Held, Answer::Refused),
            (Stored::Foreign, Obstacle::Held, Answer::Refused),
            (Stored::Same, Obstacle::Both, Answer::Replay),
            (Stored::Changed, Obstacle::Both, Answer::Conflict),
            (Stored::Absent, Obstacle::Both, Answer::Refused),
            (Stored::Same, Obstacle::Cut, Answer::Replay),
            (Stored::Absent, Obstacle::Cut, Answer::Unknown),
        ];

        impl Served {
            async fn seed_local(&self) {
                self.runtime
                    .inner
                    .storage
                    .transaction(owner(), Lane::Entities, |unit| {
                        let mut agent = orch_core::test_support::make_agent();
                        agent.id = LOCAL.into();
                        agent.adapter = "shell".into();
                        agent.status = orch_domain::AgentStatus::Idle;
                        agent.current_task = None;
                        agent.config.command = Some("exit 0".into());
                        unit.create(Entity::Agent(Box::new(agent))).map(|_| ())
                    })
                    .await
                    .expect("the local agent is seeded");
            }

            async fn local_agent(&self) -> orch_core::store::Record {
                self.runtime
                    .inner
                    .storage
                    .read(owner())
                    .await
                    .expect("a read")
                    .get(EntityKind::Agent, LOCAL)
                    .await
                    .expect("a read")
                    .expect("the seeded agent")
            }

            /// Commits what another request of this key would have left, with no
            /// claim of its own here.
            async fn commit(&self, stored: Stored, agent: &str, key: &str) {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("a clock past the epoch");
                let mut at = i64::try_from(now.as_millis()).expect("a clock in range");
                let mut caller = owner();
                let mut explicit = false;
                match stored {
                    Stored::Absent => return,
                    Stored::Same => {}
                    Stored::Changed => explicit = true,
                    Stored::Expired => at -= KEY_TTL_MS + 60_000,
                    Stored::Foreign => {
                        caller.principal = Principal::Owner {
                            identity: "another-owner".into(),
                        }
                    }
                }
                let body = serde_json::to_vec(&("run.start", TASK, agent, explicit))
                    .expect("the request body");
                let hash = crate::container::held_launch::request_hash(&body);
                let scope = RequestScope::of(&caller, &full(key)).expect("the key's scope");
                self.runtime
                    .inner
                    .storage
                    .transaction(caller, Lane::Entities, move |unit| {
                        unit.store_request_key(&scope, "run.start", &hash, RUN, at)
                    })
                    .await
                    .expect("the receipt is committed");
            }

            /// Commits `stored` and puts `obstacle` in the waiting start's way.
            async fn obstruct(&self, stored: Stored, obstacle: Obstacle, agent: &str) {
                self.commit(stored, agent, "waited").await;
                if obstacle != Obstacle::Held {
                    self.runtime
                        .inner
                        .storage
                        .set_write_drain_deadline(std::time::Instant::now());
                }
                if obstacle != Obstacle::Cut {
                    self.runtime.inner.lifecycle.hold_claims(true);
                }
            }

            /// [`Self::request_behind_gate`] for the local public entry.
            async fn start_behind_gate(
                &self,
                key: &str,
                meanwhile: impl std::future::Future<Output = ()>,
            ) -> NativeCompletion {
                let gate = self.runtime.inner.lifecycle.hold_claim_gate().await;
                // An ended job frees its task only once it is joined, so a
                // busy task is asked again.
                let admitted = async {
                    loop {
                        let (pending, waiting) = tokio::sync::oneshot::channel();
                        let request = NativeDispatch {
                            task: TASK.into(),
                            agent: LOCAL.into(),
                            key: full(key),
                            explicit: false,
                        };
                        let start = self.runtime.dispatch(request);
                        match Lifecycle::observing_gate_wait(pending, start).await {
                            Ok(job) => break (job, waiting),
                            Err(error) if format!("{error:?}").contains("Stopped") => {
                                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                            }
                            Err(error) => panic!("not admitted: {error:?}"),
                        }
                    }
                };
                let (job, waiting) =
                    tokio::time::timeout(std::time::Duration::from_secs(30), admitted)
                        .await
                        .expect("the task becomes free");
                waiting.await.expect("the start waits at the claim gate");
                meanwhile.await;
                drop(gate);
                job.wait().await.expect("a joined job")
            }
        }

        #[tokio::test]
        async fn off_saved_while_a_local_start_is_seen_waiting_refuses_it() {
            let served = served().await;
            served.seed(|_| {}).await;
            served.seed_local().await;
            served.save(true).await;
            let before = served.task().await;
            let refused = served.start_behind_gate("raced", served.save(false)).await;
            assert_eq!(refused.block_kind(), Some("switched_off"));
            served.assert_nothing_given_out(&before).await;

            // The control: the same wait with dispatch left on runs it through
            // to a committed finish.
            served.save(true).await;
            let started = served.start_behind_gate("raced", async {}).await;
            assert_eq!(
                started.typed(),
                Settled::Finished(Finish::Committed),
                "{started:?}"
            );
            served.runtime.shutdown().await;
        }

        /// The absence of a launch is read from the rows, the lease and the link:
        /// a replay or a refusal returns ahead of preparation, and no spawn is
        /// counted here. Retry rows are not compared apart from the task row.
        #[tokio::test]
        async fn a_receipt_committed_during_a_local_wait_outranks_the_refusals() {
            for case @ (stored, obstacle, answer) in CASES {
                let served = served().await;
                served.seed(|_| {}).await;
                served.seed_local().await;
                served.save(true).await;
                let (task, agent) = (served.task().await, served.local_agent().await);
                let meanwhile = served.obstruct(stored, obstacle, LOCAL);
                let got = served.start_behind_gate("waited", meanwhile).await;
                match answer {
                    Answer::Replay => {
                        assert_eq!(got.replay_receipt(), Some(Some(RUN)), "{case:?}: {got:?}")
                    }
                    Answer::Conflict => assert_eq!(
                        got.typed(),
                        Settled::Failed(Failure::Start(Start::RequestKeyConflict)),
                        "{case:?}"
                    ),
                    Answer::Refused => {
                        assert_eq!(got.block_kind(), Some("recovery"), "{case:?}: {got:?}")
                    }
                    Answer::Unknown => assert_eq!(
                        got.typed(),
                        Settled::Failed(Failure::Start(Start::Store(Store::Backend(
                            Core::DomainOther("SQLite writer is closed".into())
                        )))),
                        "{case:?}"
                    ),
                }
                // Nothing claimed or given out.
                served.assert_nothing_given_out(&task).await;
                assert_eq!(served.local_agent().await, agent, "{case:?}");
                if obstacle != Obstacle::Cut {
                    served.runtime.inner.lifecycle.hold_claims(false);
                }
                // A cut writer may leave the shutdown something to report.
                let _ = served.runtime.shutdown().await;
            }
        }

        #[tokio::test]
        async fn a_receipt_committed_during_a_remote_wait_outranks_the_refusals() {
            for case @ (stored, obstacle, answer) in CASES {
                let served = served().await;
                served.seed(|_| {}).await;
                served.save(true).await;
                let task = served.task().await;
                let meanwhile = served.obstruct(stored, obstacle, REMOTE);
                let got = served.request_behind_gate("waited", meanwhile).await;
                let failed_with = |text: &str| {
                    let error = got.as_ref().expect_err("a refusal or a conflict");
                    assert!(error.to_string().contains(text), "{case:?}: {error}");
                };
                match answer {
                    Answer::Replay => assert_eq!(
                        got.as_ref().expect("a replay"),
                        &Dispatched::Replay(Some(RUN.into())),
                        "{case:?}"
                    ),
                    Answer::Conflict => failed_with("start request key conflicts"),
                    Answer::Refused => failed_with("lifecycle stopped or full"),
                    Answer::Unknown => failed_with("SQLite writer is closed"),
                }
                // No pin, claim or send.
                served.assert_nothing_given_out(&task).await;
                if obstacle != Obstacle::Cut {
                    served.runtime.inner.lifecycle.hold_claims(false);
                }
                let _ = served.runtime.shutdown().await;
            }
        }
    }
}

#[cfg(test)]
mod joined_dispatch_tests;

#[cfg(test)]
mod outbound_tests;

#[cfg(test)]
mod workspace_tests;

#[cfg(test)]
mod joined_sqlite_tests;

#[cfg(test)]
mod stop_tests;

#[cfg(test)]
mod peer_runtime_tests {
    use crate::{
        container::finish_spool::port::{DecisionContext, FinishPolicy, FinishRecord},
        peer_facade::runtime::*,
    };
    use async_trait::async_trait;
    use orch_core::store::{EntityKind, leases::restart::*};
    use orch_core::{
        remote::{
            RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteOutcome,
            RemoteRunEvent, RemoteSubmit,
        },
        store::{Caller, Entity, Lane, Principal, Storage, StorageExt, leases::ClaimedRunOutcome},
    };
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{
            StorageOptions,
            test_support::{self, CommitFault},
        },
    };
    use std::sync::{Arc, Mutex};

    struct Transport {
        terminal: Mutex<RemoteOutcome>,
        missing_original: std::sync::atomic::AtomicBool,
        /// Lose the original once a refused challenge offers a terminal hint.
        lose_original_on_hint: std::sync::atomic::AtomicBool,
        lost_lookups: std::sync::atomic::AtomicUsize,
        ack_unavailable: std::sync::atomic::AtomicBool,
        calls: Mutex<Vec<&'static str>>,
        events: Mutex<Option<tokio::sync::mpsc::UnboundedSender<RemoteRunEvent>>>,
        replay: Mutex<Vec<RemoteRunEvent>>,
        /// Terminal challenges refused in order, each after offering its chunk.
        refused: Mutex<std::collections::VecDeque<Vec<RemoteRunEvent>>>,
        challenges: std::sync::atomic::AtomicUsize,
        storage: Arc<orch_infra::sqlite::SqliteStorage>,
        issuer: Box<dyn PeerAuthority>,
        link: Mutex<Option<Box<dyn PeerLink>>>,
        gate: std::sync::atomic::AtomicBool,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        refuse_pin: std::sync::atomic::AtomicBool,
    }
    #[async_trait]
    impl RemoteExecutionAuthority for Transport {
        fn pin_original(&self, _: &str, _: &str) -> orch_core::Result<()> {
            self.calls.lock().unwrap().push("pin");
            if self.refuse_pin.load(std::sync::atomic::Ordering::Acquire) {
                return Err(orch_core::Error::other("link unavailable"));
            }
            Ok(())
        }
        fn submit_original(&self, _: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
            self.calls.lock().unwrap().push("submit");
            let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
            *self.events.lock().unwrap() = Some(sender);
            Ok(RemoteExecuteHandle {
                pid: 0,
                events: Box::pin(futures::stream::unfold(
                    receiver,
                    |mut receiver| async move { receiver.recv().await.map(|event| (event, receiver)) },
                )),
            })
        }
        fn original_binding(&self, _: &str, _: &str) -> orch_core::Result<ExecutionIdentity> {
            if self
                .missing_original
                .load(std::sync::atomic::Ordering::Acquire)
            {
                self.lost_lookups
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                return Err(orch_core::Error::other("synthetic missing original"));
            }
            Ok(ExecutionIdentity::PeerV2 {
                controller_id: "controller".into(),
                alias: "worker".into(),
                execution_key: "original".into(),
                worker_task_id: "mirror".into(),
                session: format!("worker:{}", "n".repeat(32)),
            })
        }
        fn acknowledge_closed(&self, closure: &KnownPeerClosure) -> orch_core::Result<()> {
            assert_eq!(closure.reservation().execution_key, "original");
            self.events.lock().unwrap().take();
            if self
                .ack_unavailable
                .load(std::sync::atomic::Ordering::Acquire)
            {
                self.calls.lock().unwrap().push("ack-unavailable");
                return Err(orch_core::Error::other("synthetic delivery refusal"));
            }
            self.calls.lock().unwrap().push("ack");
            Ok(())
        }
        async fn observe_terminal(
            &self,
            request: PeerTransition,
        ) -> orch_core::Result<Arc<RemoteOutcome>> {
            self.challenges
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let refused = self.refused.lock().expect("refusal script").pop_front();
            if let Some(chunk) = refused {
                if self.gate.load(std::sync::atomic::Ordering::Acquire) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                let sender = self.events.lock().expect("stream sender");
                let sender = sender.as_ref().expect("the recovered stream");
                for event in chunk {
                    if event.is_terminal_hint()
                        && self
                            .lose_original_on_hint
                            .load(std::sync::atomic::Ordering::Acquire)
                    {
                        self.missing_original
                            .store(true, std::sync::atomic::Ordering::Release);
                    }
                    sender.send(event).expect("offer the refused chunk");
                }
                return Err(orch_core::Error::other("synthetic output remains queued"));
            }
            let replay = std::mem::take(&mut *self.replay.lock().expect("replay script"));
            if !replay.is_empty() {
                let sender = self.events.lock().expect("stream sender");
                let sender = sender.as_ref().expect("the recovered stream");
                for event in replay {
                    sender.send(event).expect("offer replay before proof");
                }
            }
            let outcome = self.terminal.lock().unwrap().clone();
            let mut link = self.link.lock().unwrap();
            if link.is_none() {
                *link = Some(self.issuer.link("worker").unwrap());
            }
            Ok(link
                .as_ref()
                .unwrap()
                .challenge(request)
                .unwrap()
                .confirm_terminal(outcome)
                .unwrap())
        }
        async fn observe(&self, request: PeerTransition) -> orch_core::Result<()> {
            if self.gate.load(std::sync::atomic::Ordering::Acquire) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            let mut link = self.link.lock().unwrap();
            if link.is_none() {
                *link = Some(self.issuer.link("worker").unwrap());
            }
            link.as_ref()
                .unwrap()
                .challenge(request)
                .unwrap()
                .confirm()
                .unwrap();
            Ok(())
        }
    }
    #[async_trait]
    impl RemoteBridge for Transport {
        fn submit(&self, _: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
            unreachable!()
        }
        async fn cancel(&self, _: &str, _: &str) -> orch_core::Result<()> {
            Ok(())
        }
        async fn send_msg(&self, _: &str, _: &orch_domain::Message) -> orch_core::Result<()> {
            unreachable!()
        }
    }
    fn caller() -> Caller {
        Caller {
            project: "runtime-peer".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }
    fn request() -> RemoteSubmit {
        RemoteSubmit {
            alias: "worker".into(),
            exec_key: "original".into(),
            agent_id: "agent".into(),
            from: "controller".into(),
            prompt: "synthetic".into(),
            title: "test".into(),
            priority: 1,
            review_criteria: vec![],
            goal_id: None,
        }
    }
    fn scripted_transport(
        storage: Arc<orch_infra::sqlite::SqliteStorage>,
        issuer: Box<dyn PeerAuthority>,
    ) -> Arc<Transport> {
        Arc::new(Transport {
            terminal: Mutex::new(RemoteOutcome::Cancelled {
                reason: "challenged response".into(),
            }),
            missing_original: Default::default(),
            lose_original_on_hint: Default::default(),
            lost_lookups: Default::default(),
            ack_unavailable: Default::default(),
            calls: Mutex::new(vec![]),
            events: Mutex::new(None),
            replay: Mutex::new(vec![]),
            refused: Default::default(),
            challenges: Default::default(),
            storage: storage.clone(),
            issuer,
            link: Mutex::new(None),
            gate: Default::default(),
            entered: Default::default(),
            release: Default::default(),
            refuse_pin: Default::default(),
        })
    }

    async fn fixture() -> (
        tempfile::TempDir,
        Arc<PeerRuns>,
        Arc<Transport>,
        test_support::CommitControl,
        PeerReservation,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let data = Arc::new(
            DataDir::acquire(
                &temp.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "synthetic".into(),
                },
            )
            .unwrap(),
        );
        let (storage, faults) =
            test_support::open(data.clone(), StorageOptions::default()).unwrap();
        let storage = Arc::new(storage);
        let authority = Arc::new(
            crate::container::restart_authority::Authority::begin(storage.clone(), caller())
                .await
                .unwrap(),
        );
        let runs = Arc::new(
            PeerRuns::new(
                caller(),
                authority,
                storage.install_peer_authority(&data).unwrap(),
            )
            .await
            .unwrap(),
        );
        let issuer = runs.take_issuer().unwrap();
        assert!(runs.take_issuer().is_err());
        let transport = scripted_transport(storage.clone(), issuer);
        runs.prepare().await.unwrap();
        runs.install(transport.clone(), transport.clone(), vec![])
            .unwrap();
        let lease = storage
            .transaction(caller(), Lane::Entities, |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = "task".into();
                task.status = orch_domain::TaskStatus::InProgress;
                task.assignee = Some("agent".into());
                task.attempts = 1;
                u.create(Entity::Task(Box::new(task)))?;
                let mut run = orch_core::test_support::make_run();
                run.id = "run".into();
                run.task_id = "task".into();
                run.agent_id = "agent".into();
                run.attempt = 1;
                let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(run, 0)?
                else {
                    panic!("held")
                };
                Ok(lease)
            })
            .await
            .unwrap();
        let reservation = runs.reservation(lease, &request(), "controller").unwrap();
        (temp, runs, transport, faults, reservation)
    }
    #[tokio::test]
    async fn reserve_unknown_never_submits_even_when_readback_is_committed() {
        let (_temp, runs, transport, faults, reservation) = fixture().await;
        faults.arm(CommitFault::CommittedUnknown).unwrap();
        assert!(
            runs.submit(reservation.clone(), 0, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .is_err()
        );
        assert_eq!(*transport.calls.lock().unwrap(), ["pin"]);
        assert!(
            matches!(transport.storage.read(caller()).await.unwrap().read_peer_discovery().await.unwrap().as_slice(), [PeerDiscovery::Uncertain(r)] if r == &reservation)
        );
        assert!(matches!(
            runs.submit(reservation, 0, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Existing)
        ));
        assert_eq!(*transport.calls.lock().unwrap(), ["pin"]);
        runs.shutdown().await;
    }
    #[tokio::test]
    async fn an_unavailable_link_refuses_before_any_reservation_commits() {
        let (_temp, runs, transport, _faults, reservation) = fixture().await;
        transport
            .refuse_pin
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(
            runs.submit(reservation.clone(), 0, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .is_err()
        );
        // The link was pinned first and refused, so no durable association
        // exists to hold the lease, and nothing was enqueued.
        assert_eq!(*transport.calls.lock().unwrap(), ["pin"]);
        assert!(
            transport
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_peer_reservation(&reservation.alias, &reservation.execution_key)
                .await
                .unwrap()
                .is_none()
        );
        runs.shutdown().await;
    }

    fn finish(r: &PeerReservation) -> FinishRecord {
        FinishRecord {
            project: caller().project,
            run: r.lease.run.clone(),
            task: r.lease.task.clone(),
            agent: r.lease.agent.clone(),
            lineage: r.lease.lineage.clone(),
            epoch: r.lease.epoch,
            outcome: orch_core::store::finish::RunOutcome {
                status: orch_domain::RunStatus::Succeeded,
                finished_at: "2026-11-30T00:00:00Z".into(),
                error: None,
                error_kind: None,
                tokens: None,
            },
            result: Some("unverified result".into()),
            usage: Default::default(),
            last_event_number: None,
            event_gaps: vec![],
            policy: FinishPolicy {
                decision: Some(DecisionContext::Ordinary),
                attempt: 1,
                max_attempts: 1,
                task_autonomous: false,
                remote_controlled: false,
                approval_policy: None,
                completion_override: None,
                local_accounting: false,
                runtime_ms: 0,
                remove_workspace: false,
                now_ms: 1_796_000_000_000,
                retry: None,
            },
        }
    }

    /// A worker's result closes only a bound row.
    async fn bind(runs: &Arc<PeerRuns>, reservation: &PeerReservation) {
        let bound = runs
            .bind(reservation.clone())
            .expect("admit the bind")
            .wait()
            .await
            .expect("join the bind");
        assert!(matches!(bound.as_ref(), Ok(Phase::Bound)), "{bound:?}");
    }

    async fn signal_finished(runs: &PeerRuns, transport: &Transport) {
        transport
            .events
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send(RemoteRunEvent::terminal_hint("2026-11-30T00:00:00Z".into()))
            .unwrap();
        assert!(
            runs.next("worker", "original")
                .await
                .unwrap()
                .unwrap()
                .is_terminal_hint()
        );
    }

    #[tokio::test]
    async fn caller_loss_retains_original_stream_and_unknown_keeps_reservation() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        drop(runs.submit(r.clone(), 0, request()).unwrap());
        let results = runs.shutdown().await;
        assert_eq!(results.len(), 1);
        assert!(matches!(
            results[0].as_ref().unwrap().as_ref(),
            Ok(Phase::Submitted)
        ));
        transport
            .events
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send(RemoteRunEvent::Unknown)
            .unwrap();
        assert!(matches!(
            runs.next("worker", "original").await.unwrap(),
            Some(RemoteRunEvent::Unknown)
        ));
        assert_eq!(*transport.calls.lock().unwrap(), ["pin", "submit"]);
        assert_eq!(
            transport
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_leases()
                .await
                .unwrap(),
            vec![r.lease.clone()]
        );
        assert!(runs.submit(r, 0, request()).is_err());
    }
    #[tokio::test]
    async fn unknown_never_finishes_and_known_close_precedes_idempotent_ack() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        assert!(matches!(
            runs.submit(r.clone(), 0, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Submitted)
        ));
        bind(&runs, &r).await;
        let f = finish(&r);
        transport
            .events
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send(RemoteRunEvent::Unknown)
            .unwrap();
        runs.next("worker", "original").await.unwrap();
        assert!(matches!(
            runs.settle(
                r.clone(),
                f.clone(),
                &orch_domain::OrchestratorConfig::default().scheduling
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref(),
            Err(Error::Unknown)
        ));
        assert_eq!(*transport.calls.lock().unwrap(), ["pin", "submit"]);
        transport
            .events
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send(RemoteRunEvent::Finished(RemoteOutcome::Succeeded {
                summary: "unsolicited outcome".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: None,
            }))
            .unwrap();
        runs.next("worker", "original").await.unwrap();
        let bare = runs
            .settle(
                r.clone(),
                f.clone(),
                &orch_domain::OrchestratorConfig::default().scheduling,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(matches!(bare.as_ref(), Err(Error::Unknown)), "{bare:?}");
        assert_eq!(*transport.calls.lock().unwrap(), ["pin", "submit"]);
        signal_finished(&runs, &transport).await;
        assert!(matches!(
            runs.settle(
                r.clone(),
                f.clone(),
                &orch_domain::OrchestratorConfig::default().scheduling
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref(),
            Ok(Phase::Settled)
        ));
        assert!(matches!(
            runs.settle(r, f, &orch_domain::OrchestratorConfig::default().scheduling)
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::AlreadyClosed)
        ));
        assert!(matches!(
            runs.next("worker", "original").await,
            Err(Error::Association)
        ));
        let view = transport.storage.read(caller()).await.unwrap();
        let run = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
        assert!(
            matches!(run.entity, Entity::Run(run) if run.status == orch_domain::RunStatus::Cancelled)
        );
        let task = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
        assert!(
            matches!(task.entity, Entity::Task(task) if task.status == orch_domain::TaskStatus::Cancelled)
        );
        drop(view);
        assert_eq!(
            *transport.calls.lock().unwrap(),
            ["pin", "submit", "ack", "ack"]
        );
        assert_eq!(
            transport
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_totals()
                .await
                .unwrap()
                .runs,
            1
        );
        runs.shutdown().await;
    }
    #[tokio::test]
    async fn challenged_review_and_integration_failures_use_ordinary_writer() {
        for outcome in [
            RemoteOutcome::ReviewFailed {
                summary: "review required".into(),
                review_results: vec![],
            },
            RemoteOutcome::IntegrationFailed {
                summary: "review required".into(),
                info: "integration pending".into(),
            },
        ] {
            let (_temp, runs, transport, _faults, r) = fixture().await;
            *transport.terminal.lock().unwrap() = outcome;
            assert!(matches!(
                runs.submit(r.clone(), 0, request())
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .as_ref(),
                Ok(Phase::Submitted)
            ));
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;
            let settled = runs
                .settle(
                    r.clone(),
                    finish(&r),
                    &orch_domain::OrchestratorConfig::default().scheduling,
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(settled.as_ref(), Ok(Phase::Settled)),
                "{settled:?}"
            );
            let view = transport.storage.read(caller()).await.unwrap();
            let row = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
            assert!(
                matches!(row.entity, Entity::Task(task) if task.status == orch_domain::TaskStatus::Review)
            );
            let row = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
            assert!(
                matches!(row.entity, Entity::Run(run) if run.status == orch_domain::RunStatus::Succeeded)
            );
            drop(view);
            runs.shutdown().await;
        }
    }

    #[tokio::test]
    async fn challenged_policy_retains_workspace_and_recomputes_retry() {
        use crate::container::finish_spool::port::{CriteriaObservation, CriteriaState};
        use orch_domain::{ApprovalPolicy, RunStatus, TaskStatus};

        for (outcome, task_status, run_status, auto) in [
            (
                RemoteOutcome::ReviewFailed {
                    summary: "review required".into(),
                    review_results: vec![],
                },
                TaskStatus::Review,
                RunStatus::Succeeded,
                true,
            ),
            (
                RemoteOutcome::IntegrationFailed {
                    summary: "integration pending".into(),
                    info: "integration pending".into(),
                },
                TaskStatus::Review,
                RunStatus::Succeeded,
                false,
            ),
            (
                RemoteOutcome::Failed {
                    error: "confirmed error".into(),
                    error_kind: None,
                },
                TaskStatus::Retrying,
                RunStatus::Failed,
                true,
            ),
            (
                RemoteOutcome::Cancelled {
                    reason: "confirmed cancellation".into(),
                },
                TaskStatus::Cancelled,
                RunStatus::Cancelled,
                false,
            ),
        ] {
            let (_temp, runs, transport, _faults, r) = fixture().await;
            transport
                .storage
                .transaction(caller(), Lane::Entities, |u| {
                    let row = u.get(EntityKind::Task, "task")?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!("task")
                    };
                    task.review_criteria = Some(vec![orch_domain::ReviewCriterion::TestPass]);
                    u.update(Entity::Task(task), row.revision)?;
                    u.create(Entity::Config(orch_core::store::ConfigEntry {
                        key: "preapproval".into(),
                        value: "true".into(),
                    }))?;
                    Ok(())
                })
                .await
                .unwrap();
            *transport.terminal.lock().unwrap() = outcome;
            assert!(matches!(
                runs.submit(r.clone(), 0, request())
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .as_ref(),
                Ok(Phase::Submitted)
            ));
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;
            let mut record = finish(&r);
            let configuration = vec![orch_domain::ReviewCriterion::TestPass];
            let observation = CriteriaObservation {
                state: CriteriaState::Observed,
                results: vec![crate::container::finish_spool::port::CriterionOutcome {
                    criterion: orch_domain::ReviewCriterion::TestPass,
                    passed: true,
                }],
            };
            record.policy.decision = Some(if auto {
                record.policy.approval_policy = Some(ApprovalPolicy::Auto);
                DecisionContext::Auto {
                    configuration,
                    observation,
                }
            } else {
                record.policy.completion_override = Some(TaskStatus::Done);
                DecisionContext::Criteria {
                    configuration,
                    observation,
                }
            });
            record.policy.remove_workspace = true;
            record.policy.max_attempts = 3;
            assert!(record.valid_decision());
            let mut scheduling = orch_domain::OrchestratorConfig::default().scheduling;
            scheduling.retry_base_delay_ms = 114;
            scheduling.retry_max_delay_ms = 123;
            let now = record.policy.now_ms;
            let settled = runs
                .settle(r, record, &scheduling)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(settled.as_ref(), Ok(Phase::Settled)),
                "{settled:?}"
            );
            let view = transport.storage.read(caller()).await.unwrap();
            let row = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
            assert!(matches!(row.entity, Entity::Task(task) if task.status == task_status));
            let row = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
            assert!(matches!(row.entity, Entity::Run(run) if run.status == run_status));
            assert!(view.read_pending_intents(0, 64).await.unwrap().is_empty());
            let retry = view.read_retry("task").await.unwrap();
            if task_status == TaskStatus::Retrying {
                let retry = retry.unwrap();
                assert_eq!(retry.attempt, 2);
                assert_eq!(retry.due_at, now + 114);
                assert_eq!(retry.error, "confirmed error");
            } else {
                assert!(retry.is_none());
            }
            drop(view);
            runs.shutdown().await;
        }
    }

    #[tokio::test]
    async fn missing_original_stays_held_and_ack_failure_does_not_undo_known_close() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        assert!(matches!(
            runs.submit(r.clone(), 0, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Submitted)
        ));
        bind(&runs, &r).await;
        signal_finished(&runs, &transport).await;
        let config = orch_domain::OrchestratorConfig::default();
        transport
            .missing_original
            .store(true, std::sync::atomic::Ordering::Release);
        let held = runs
            .settle(r.clone(), finish(&r), &config.scheduling)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(matches!(held.as_ref(), Err(Error::Transport(_))));
        let view = transport.storage.read(caller()).await.unwrap();
        assert_eq!(view.read_leases().await.unwrap(), vec![r.lease.clone()]);
        assert_eq!(*transport.calls.lock().unwrap(), ["pin", "submit"]);
        drop(view);

        // A Task cancellation known to the controller survives later worker
        // review/integration disposition for its still unfinished Run.
        transport
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Task, "task")?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    panic!("task")
                };
                task.status = orch_domain::TaskStatus::Cancelled;
                u.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        *transport.terminal.lock().unwrap() = RemoteOutcome::IntegrationFailed {
            summary: "confirmed integration outcome".into(),
            info: "integration pending".into(),
        };
        transport
            .missing_original
            .store(false, std::sync::atomic::Ordering::Release);
        transport
            .ack_unavailable
            .store(true, std::sync::atomic::Ordering::Release);
        let settled = runs
            .settle(r.clone(), finish(&r), &config.scheduling)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(
            matches!(settled.as_ref(), Ok(Phase::Settled)),
            "{settled:?}"
        );
        assert!(matches!(
            runs.next("worker", "original").await,
            Err(Error::Association)
        ));
        assert!(transport.events.lock().unwrap().is_none());
        assert_eq!(
            *transport.calls.lock().unwrap(),
            ["pin", "submit", "ack-unavailable"]
        );
        let view = transport.storage.read(caller()).await.unwrap();
        let task = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
        assert!(
            matches!(task.entity, Entity::Task(task) if task.status == orch_domain::TaskStatus::Cancelled)
        );
        assert!(view.read_pending_intents(0, 64).await.unwrap().is_empty());
        assert!(view.read_leases().await.unwrap().is_empty());
        assert!(matches!(
            view.read_peer_reservation("worker", "original").await.unwrap(),
            Some(row) if row.reservation == r && row.state == PeerReservationState::Closed
        ));
        drop(view);
        runs.shutdown().await;
    }

    #[tokio::test]
    async fn unknown_close_commit_suppresses_ack_until_authoritative_duplicate() {
        let (_temp, runs, transport, faults, r) = fixture().await;
        runs.submit(r.clone(), 0, request())
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref()
            .as_ref()
            .unwrap();
        bind(&runs, &r).await;
        signal_finished(&runs, &transport).await;
        let f = finish(&r);
        faults.arm(CommitFault::CommittedUnknown).unwrap();
        assert!(matches!(
            runs.settle(
                r.clone(),
                f.clone(),
                &orch_domain::OrchestratorConfig::default().scheduling
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref(),
            Err(Error::Store(_))
        ));
        assert_eq!(*transport.calls.lock().unwrap(), ["pin", "submit"]);
        assert!(
            transport
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_leases()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            runs.settle(r, f, &orch_domain::OrchestratorConfig::default().scheduling)
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::AlreadyClosed)
        ));
        assert_eq!(*transport.calls.lock().unwrap(), ["pin", "submit", "ack"]);
        runs.shutdown().await;
    }
    #[tokio::test]
    async fn original_binding_is_consumed_by_the_native_fenced_writer() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        runs.submit(r.clone(), 0, request())
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref()
            .as_ref()
            .unwrap();
        let bound = runs.bind(r.clone()).unwrap().wait().await.unwrap();
        assert!(matches!(bound.as_ref(), Ok(Phase::Bound)), "{bound:?}");
        assert!(
            matches!(transport.storage.read(caller()).await.unwrap().read_peer_discovery().await.unwrap().as_slice(),[PeerDiscovery::Bound(binding)] if binding.evidence==transport.original_binding("worker","original").unwrap())
        );
        runs.shutdown().await;
    }

    #[tokio::test]
    async fn recovered_bound_reader_keeps_the_original_claim_and_settles_once() {
        recovered_bound_replay(ReplayCase::Restart).await;
    }

    #[tokio::test]
    async fn remote_equal_content_at_distinct_worker_numbers_is_kept() {
        recovered_bound_replay(ReplayCase::EqualContent).await;
    }

    #[tokio::test]
    async fn remote_overflow_records_one_gap_and_keeps_the_next_worker_number() {
        recovered_bound_replay(ReplayCase::Overflow).await;
    }

    #[tokio::test]
    async fn remote_replay_at_or_below_the_restart_boundary_stores_nothing() {
        recovered_bound_replay(ReplayCase::OldReplay).await;
    }

    #[tokio::test]
    async fn remote_conflicting_repeat_keeps_the_original_event() {
        let warnings = PeerUsageWarnings::default();
        let _subscriber = tracing::subscriber::set_default(warnings.clone());
        recovered_bound_replay(ReplayCase::Conflict).await;
        let conflicts: Vec<_> = warnings
            .taken()
            .into_iter()
            .filter(|warning| warning.contains_key("conflicts"))
            .collect();
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0]["seq"], "2");
        assert_eq!(conflicts[0]["conflicts"], "1");
    }

    #[tokio::test]
    async fn recovered_bound_replay_append_failure_keeps_the_claim_unacknowledged() {
        recovered_bound_replay(ReplayCase::AppendFailure).await;
    }

    #[tokio::test]
    async fn remote_replay_over_several_refusals_settles_once_in_sequence() {
        recovered_bound_replay(ReplayCase::Chunks).await;
    }

    #[tokio::test]
    async fn remote_refusals_without_progress_are_bounded_and_keep_the_claim() {
        recovered_bound_replay(ReplayCase::Stalled).await;
    }

    #[tokio::test]
    async fn remote_replay_refusals_end_at_stop_and_keep_the_claim() {
        recovered_bound_replay(ReplayCase::Stopped).await;
    }

    #[tokio::test]
    async fn remote_hint_during_the_last_stalled_refusal_settles_once() {
        recovered_bound_replay(ReplayCase::FreshHint).await;
    }

    #[tokio::test]
    async fn remote_hint_during_a_stalled_refusal_grants_one_more_bounded_budget() {
        recovered_bound_replay(ReplayCase::FreshHintStalled).await;
    }

    #[tokio::test]
    async fn remote_hint_during_the_first_stalled_refusal_keeps_its_full_budget() {
        recovered_bound_replay(ReplayCase::EarlyFreshHint).await;
    }

    #[tokio::test]
    async fn drained_remote_hint_does_not_outlive_a_failure_before_the_next_drain() {
        recovered_bound_replay(ReplayCase::FreshHintLostOriginal).await;
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ReplayCase {
        Restart,
        EqualContent,
        Overflow,
        OldReplay,
        Conflict,
        AppendFailure,
        Chunks,
        Stalled,
        Stopped,
        FreshHint,
        FreshHintStalled,
        EarlyFreshHint,
        FreshHintLostOriginal,
    }

    async fn recovered_bound_replay(case: ReplayCase) {
        use orch_core::{
            adapter::{AgentEvent, AgentEventKind},
            store::events::{EventGap, SequencedEvent},
            test_support::FixedClock,
        };
        use orch_domain::RunEvent;
        use orch_domain::{RemotePhase, RunStatus};
        use std::time::Duration;

        let (temp, first, transport, faults, original) = fixture().await;
        first
            .submit(original.clone(), 0, request())
            .expect("admit original claim")
            .wait()
            .await
            .expect("join original claim")
            .as_ref()
            .as_ref()
            .expect("submit the original");
        let bound = first
            .bind(original.clone())
            .expect("admit binding")
            .wait()
            .await
            .expect("join binding");
        assert!(matches!(bound.as_ref(), Ok(Phase::Bound)), "{bound:?}");
        let output = |text| {
            AgentEvent::new(
                AgentEventKind::Output,
                "2027-01-01T00:00:00.000Z",
                serde_json::json!({"text": text}),
            )
        };
        let saved = output("identical worker output");
        let row = RunEvent {
            timestamp: saved.timestamp.clone(),
            event_type: saved.kind.to_run_event_type(),
            data: saved.data.clone(),
        };
        let lease = original.lease.clone();
        transport
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.append_events(
                    &lease.run,
                    &lease.lineage,
                    lease.epoch,
                    &[
                        SequencedEvent {
                            seq: 1,
                            event: row.clone(),
                        },
                        SequencedEvent { seq: 2, event: row },
                    ],
                )?;
                unit.record_event_gap(&lease.run, 2, 2)?;
                Ok(())
            })
            .await
            .expect("persist identical pre-restart events and a gap");
        first.shutdown().await;
        transport
            .storage
            .close()
            .await
            .expect("close before restart");
        drop(first);
        drop(transport);
        drop(faults);

        let data = Arc::new(
            DataDir::acquire(
                &temp.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic restart".into(),
                    binary_version: "test".into(),
                    executable: "synthetic".into(),
                },
            )
            .expect("reacquire the invented data directory"),
        );
        let (storage, faults) =
            test_support::open(data.clone(), StorageOptions::default()).expect("reopen storage");
        let storage = Arc::new(storage);
        orch_infra::data_dir::stop_record::publish(
            data.root(),
            &original.lease.lineage,
            vec![orch_infra::data_dir::stop_record::StopRange {
                project: caller().project,
                run: original.lease.run.clone(),
                first: 5,
                last: 6,
            }],
        )
        .expect("publish a Stop record above the stored event and gap");
        orch_infra::sqlite::SqliteStorage::recover_startup_event_gaps(data.clone())
            .await
            .expect("recover Stop record before discovery");
        let authority = Arc::new(
            crate::container::restart_authority::Authority::begin(storage.clone(), caller())
                .await
                .expect("start replacement session"),
        );
        assert_ne!(authority.session.sequence, original.session);
        let owner = Arc::new(
            PeerRuns::new(
                caller(),
                authority,
                storage
                    .install_peer_authority(&data)
                    .expect("install replacement issuer"),
            )
            .await
            .expect("assemble replacement peer owner"),
        );
        let transport = scripted_transport(storage.clone(), owner.take_issuer().expect("issuer"));
        let policy = RecoveryPolicy::new(
            Arc::new(FixedClock::at(1_700_000_000_000)),
            orch_domain::OrchestratorConfig::default().scheduling,
            Arc::new(super::PersistedRemote {
                metadata: orch_infra::storage::remote::FileRemoteStore::new(
                    orch_infra::storage::Paths::new(temp.path()),
                ),
                aliases: owner.aliases.clone(),
            }),
        );
        let inventory = owner.prepare().await.expect("discover original binding");
        assert!(matches!(
            inventory.as_slice(),
            [orch_core::remote::RemoteRecovery::Bound(_, 6)]
        ));
        assert!(
            owner
                .install_with_acceptance(
                    transport.clone(),
                    transport.clone(),
                    vec![],
                    None,
                    Some(policy.clone()),
                    super::same_peer_event,
                )
                .is_err()
        );

        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        *transport.events.lock().expect("stream sender") = Some(send.clone());
        let handle = RemoteExecuteHandle {
            pid: 0,
            events: Box::pin(futures::stream::unfold(receive, |mut receive| async move {
                receive.recv().await.map(|event| (event, receive))
            })),
        };
        owner
            .install_with_acceptance(
                transport.clone(),
                transport.clone(),
                vec![handle],
                None,
                Some(policy.clone()),
                super::same_peer_event,
            )
            .expect("install one recovered reader");
        let duplicate = RemoteExecuteHandle {
            pid: 0,
            events: Box::pin(futures::stream::iter([RemoteRunEvent::terminal_hint(
                "duplicate".into(),
            )])),
        };
        assert!(
            owner
                .install_with_acceptance(
                    transport.clone(),
                    transport.clone(),
                    vec![duplicate],
                    None,
                    Some(policy),
                    super::same_peer_event,
                )
                .is_err()
        );

        send.send(RemoteRunEvent::Phase(
            orch_core::remote::RemotePhaseUpdate {
                phase: RemotePhase::Running,
                worker_task_id: Some("mirror".into()),
                reason: None,
            },
        ))
        .expect("send matching restarted phase");
        let (replay, afterwards, new_gap) = match case {
            ReplayCase::Restart => (
                vec![(7, saved.clone()), (8, saved.clone())],
                &[7, 8][..],
                None,
            ),
            ReplayCase::EqualContent => (vec![(7, saved.clone())], &[7][..], None),
            ReplayCase::Overflow | ReplayCase::AppendFailure => (
                vec![(9, saved.clone())],
                &[9][..],
                Some(EventGap {
                    after_seq: 6,
                    dropped: 2,
                }),
            ),
            ReplayCase::OldReplay => (vec![(2, saved.clone()), (5, saved.clone())], &[][..], None),
            ReplayCase::Conflict => (vec![(2, output("conflicting content"))], &[][..], None),
            ReplayCase::Chunks => (vec![], &[7, 8, 9][..], None),
            ReplayCase::Stalled | ReplayCase::Stopped => (vec![], &[7][..], None),
            ReplayCase::FreshHint
            | ReplayCase::FreshHintStalled
            | ReplayCase::EarlyFreshHint
            | ReplayCase::FreshHintLostOriginal => (vec![], &[][..], None),
        };
        let numbered = |seqs: &[u64]| {
            seqs.iter()
                .map(|&seq| RemoteRunEvent::Numbered {
                    seq,
                    event: saved.clone(),
                })
                .collect::<Vec<_>>()
        };
        let chunks: Vec<&[u64]> = match case {
            // Three refusals carry new events. A repeated chunk and an empty
            // one between them each use the single retry without progress.
            ReplayCase::Chunks => vec![&[7], &[7], &[8], &[], &[9]],
            ReplayCase::Stalled => [&[7][..]].into_iter().chain([&[][..]; 8]).collect(),
            ReplayCase::Stopped => vec![&[7], &[8], &[9]],
            ReplayCase::FreshHint | ReplayCase::FreshHintLostOriginal => vec![&[], &[]],
            ReplayCase::FreshHintStalled | ReplayCase::EarlyFreshHint => vec![&[]; 8],
            _ => vec![],
        };
        let mut script = chunks.into_iter().map(numbered).collect::<Vec<_>>();
        // The worker reconnects while a refusal without progress is still in
        // flight, the first or the second, and offers its only further hint there.
        let reconnect = match case {
            ReplayCase::EarlyFreshHint => Some(0),
            ReplayCase::FreshHint
            | ReplayCase::FreshHintStalled
            | ReplayCase::FreshHintLostOriginal => Some(1),
            _ => None,
        };
        if let Some(refusal) = reconnect {
            script[refusal].push(RemoteRunEvent::terminal_hint("reconnected".into()));
        }
        transport.lose_original_on_hint.store(
            case == ReplayCase::FreshHintLostOriginal,
            std::sync::atomic::Ordering::Release,
        );
        *transport.refused.lock().expect("refusal script") = script.into();
        transport.gate.store(
            case == ReplayCase::Stopped,
            std::sync::atomic::Ordering::Release,
        );
        *transport.replay.lock().expect("terminal replay") = replay
            .into_iter()
            .map(|(seq, event)| RemoteRunEvent::Numbered { seq, event })
            .collect();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let view = storage.read(caller()).await.expect("running snapshot");
                if matches!(view.get(EntityKind::Run, "run").await.expect("read run"),
                    Some(orch_core::store::Record { entity: Entity::Run(run), .. })
                    if run.status == RunStatus::Running)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recover and publish the original run as running");
        if case == ReplayCase::AppendFailure {
            faults.fail_next_sync();
        }
        // One hint for the refusal cases: a second would start a fresh budget.
        let hints = match case {
            ReplayCase::Chunks
            | ReplayCase::Stalled
            | ReplayCase::Stopped
            | ReplayCase::FreshHint
            | ReplayCase::FreshHintStalled
            | ReplayCase::EarlyFreshHint
            | ReplayCase::FreshHintLostOriginal => 1,
            _ => 2,
        };
        for _ in 0..hints {
            send.send(RemoteRunEvent::terminal_hint("finished".into()))
                .expect("send terminal hint");
        }
        let challenges = || {
            transport
                .challenges
                .load(std::sync::atomic::Ordering::Acquire)
        };
        if matches!(
            case,
            ReplayCase::Stalled
                | ReplayCase::Stopped
                | ReplayCase::FreshHintStalled
                | ReplayCase::EarlyFreshHint
                | ReplayCase::FreshHintLostOriginal
        ) {
            if case == ReplayCase::Stopped {
                tokio::time::timeout(Duration::from_secs(5), transport.entered.notified())
                    .await
                    .expect("the first challenge is in flight");
                // Stop cancels the reader on its first poll, before release.
                let (joined, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                    tokio::join!(owner.shutdown(), async { transport.release.notify_one() })
                })
                .await
                .expect("stop ends the replay loop");
                assert!(joined.is_empty(), "{joined:?}");
                assert_eq!(challenges(), 1);
            } else if case == ReplayCase::FreshHintLostOriginal {
                let lost = || {
                    transport
                        .lost_lookups
                        .load(std::sync::atomic::Ordering::Acquire)
                };
                tokio::time::timeout(Duration::from_secs(5), async {
                    while lost() < 2 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the allowed attempts");
                // A hint that stayed noted would retry for as long as this waits.
                tokio::time::sleep(Duration::from_millis(250)).await;
                assert_eq!(lost(), 2);
                assert_eq!(challenges(), 2);
                assert!(owner.shutdown().await.is_empty());
            } else {
                // The second hint buys two more challenges and no others.
                let allowed = match case {
                    ReplayCase::FreshHintStalled => 4,
                    _ => 3,
                };
                tokio::time::timeout(Duration::from_secs(5), async {
                    while challenges() < allowed {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the allowed challenges");
                // An unbounded loop would use up the script in this window.
                tokio::time::sleep(Duration::from_millis(250)).await;
                assert_eq!(challenges(), allowed);
                assert!(owner.shutdown().await.is_empty());
            }
            let view = storage.read(caller()).await.expect("held attempt snapshot");
            let held = view
                .read_peer_reservation("worker", "original")
                .await
                .expect("read held reservation")
                .expect("original remains");
            assert_eq!(held.state, PeerReservationState::Bound);
            assert!(view.read_lease("task").await.expect("read lease").is_some());
            assert!(
                transport
                    .calls
                    .lock()
                    .expect("no acknowledgement")
                    .is_empty()
            );
            return;
        }
        if case == ReplayCase::AppendFailure {
            tokio::time::timeout(Duration::from_secs(5), owner.consumer_failed.notified())
                .await
                .expect("the replay append reports the writer fault");
            let joined = owner.shutdown().await;
            assert!(
                joined.iter().any(|result| matches!(result,
                Ok(phase) if matches!(phase.as_ref(), Err(Error::ReplayAppend(_))))),
                "{joined:?}"
            );
            let view = storage.read(caller()).await.expect("held attempt snapshot");
            let held = view
                .read_peer_reservation("worker", "original")
                .await
                .expect("read held reservation")
                .expect("original remains");
            assert_eq!(held.state, PeerReservationState::Bound);
            assert_eq!(held.reservation, original);
            assert!(view.read_lease("task").await.expect("read lease").is_some());
            assert_eq!(
                view.read_event_gaps("run").await.expect("durable gaps"),
                [
                    EventGap {
                        after_seq: 2,
                        dropped: 2
                    },
                    EventGap {
                        after_seq: 4,
                        dropped: 2
                    },
                ]
            );
            assert_eq!(
                view.read_events("run", 0, 10)
                    .await
                    .expect("original events")
                    .len(),
                2
            );
            assert!(
                transport
                    .calls
                    .lock()
                    .expect("no acknowledgement")
                    .is_empty()
            );
            return;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if transport.calls.lock().expect("call log").as_slice() == ["ack"] {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recovered reader settled without reserving or submitting");
        assert!(owner.shutdown().await.is_empty());
        if case == ReplayCase::Chunks {
            assert_eq!(challenges(), 6);
        }
        if case == ReplayCase::FreshHint {
            assert_eq!(challenges(), 3);
            assert_eq!(*transport.calls.lock().expect("one close"), ["ack"]);
        }

        let view = storage
            .read(caller())
            .await
            .expect("read the closed attempt");
        let closed = view
            .read_peer_reservation("worker", "original")
            .await
            .expect("read original reservation")
            .expect("retain close record");
        assert_eq!(closed.reservation, original);
        assert_eq!(closed.state, PeerReservationState::Closed);
        assert!(view.read_lease("task").await.expect("read lease").is_none());
        let run = view
            .get(EntityKind::Run, "run")
            .await
            .expect("read run")
            .expect("original run");
        assert!(matches!(run.entity, Entity::Run(run) if run.status == RunStatus::Cancelled));
        let events = view
            .read_events("run", 0, 10)
            .await
            .expect("read restarted progress");
        let expected = [1, 2]
            .into_iter()
            .chain(afterwards.iter().copied())
            .collect::<Vec<_>>();
        assert_eq!(
            events.iter().map(|row| row.seq).collect::<Vec<_>>(),
            expected
        );
        assert!(events.iter().all(|row| row.event.data == saved.data));
        let expected = [
            EventGap {
                after_seq: 2,
                dropped: 2,
            },
            EventGap {
                after_seq: 4,
                dropped: 2,
            },
        ]
        .into_iter()
        .chain(new_gap)
        .collect::<Vec<_>>();
        assert_eq!(
            view.read_event_gaps("run").await.expect("durable gaps"),
            expected
        );
        assert_eq!(
            *transport.calls.lock().expect("call log after Stop"),
            ["ack"]
        );
    }

    #[test]
    fn remote_retry_delays_use_the_failed_attempt_at_the_default_base() {
        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;
        assert_eq!(scheduling.retry_base_delay_ms, 10_000);
        for (attempt, delay, next_attempt) in [(1, 10_000, 2), (2, 20_000, 3)] {
            let mut record = FinishRecord {
                project: "synthetic".into(),
                run: "run".into(),
                task: "task".into(),
                agent: "agent".into(),
                lineage: "lineage".into(),
                epoch: 1,
                outcome: orch_core::store::finish::RunOutcome {
                    status: orch_domain::RunStatus::Succeeded,
                    finished_at: "2027-01-01T00:00:00Z".into(),
                    error: None,
                    error_kind: None,
                    tokens: None,
                },
                result: None,
                usage: Default::default(),
                last_event_number: None,
                event_gaps: vec![],
                policy: FinishPolicy {
                    decision: Some(DecisionContext::Ordinary),
                    attempt,
                    max_attempts: 3,
                    task_autonomous: false,
                    remote_controlled: false,
                    approval_policy: None,
                    completion_override: None,
                    local_accounting: false,
                    runtime_ms: 0,
                    remove_workspace: false,
                    now_ms: 123_456,
                    retry: None,
                },
            };
            crate::peer_facade::runtime::test_support::apply_terminal_outcome(
                "worker",
                &mut record,
                &RemoteOutcome::Failed {
                    error: "failure".into(),
                    error_kind: None,
                },
                &scheduling,
            )
            .expect("project the failed remote attempt");
            assert_eq!(record.policy.attempt, attempt);
            let retry = record
                .policy
                .retry
                .expect("retry below the attempt ceiling");
            assert_eq!(retry.next_attempt, next_attempt);
            assert_eq!(retry.sampled_delay_ms, delay);
            assert_eq!(
                retry.due_at_ms,
                123_456 + i64::try_from(delay).expect("delay in range")
            );
        }
    }

    #[tokio::test]
    async fn dropped_shutdown_keeps_admitted_binding_work_joinable() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        runs.submit(r.clone(), 0, request())
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref()
            .as_ref()
            .unwrap();
        transport
            .gate
            .store(true, std::sync::atomic::Ordering::Release);
        drop(runs.bind(r).unwrap());
        transport.entered.notified().await;
        {
            let first = runs.shutdown();
            tokio::pin!(first);
            // The writer phase is gated, so draining must remain pending. Dropping
            // this shutdown future must leave that admitted phase with the owner.
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(10), &mut first)
                    .await
                    .is_err()
            );
        }
        transport.release.notify_one();
        let results = runs.shutdown().await;
        assert_eq!(results.len(), 2, "Submitted and Bound must both survive");
        assert!(
            results
                .iter()
                .any(|r| matches!(r.as_ref().unwrap().as_ref(), Ok(Phase::Bound))),
            "{results:?}"
        );
    }
    #[tokio::test]
    async fn cancelled_shutdown_retains_typed_failures_for_concurrent_and_repeated_callers() {
        use crate::peer_facade::runtime::{Error, test_support::*};
        let (_temp, runs, _transport, _faults, _r) = fixture().await;
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        drop(admit(&runs, async move {
            ready_tx.send(()).unwrap();
            Err(Error::Store(orch_core::store::StoreError::StaleEpoch))
        }));
        ready_rx.await.unwrap();
        let transport_failure = admit(&runs, async {
            Err(Error::Transport(orch_core::Error::other(
                "retained transport",
            )))
        })
        .wait()
        .await
        .unwrap();
        let (panic_tx, panic_rx) = tokio::sync::oneshot::channel();
        drop(admit(&runs, async move {
            panic_tx.send(()).unwrap();
            panic!("retained join failure");
        }));
        panic_rx.await.unwrap();
        // Finish scheduling the completed tasks before polling the drain. The
        // remaining phase has its own release channel, with no timing deadline.
        tokio::task::yield_now().await;
        let (release, blocked) = tokio::sync::oneshot::channel();
        drop(admit(&runs, async move {
            blocked.await.unwrap();
            Ok(Phase::Bound)
        }));
        {
            let first = runs.shutdown();
            tokio::pin!(first);
            assert!(futures::poll!(&mut first).is_pending());
            assert_eq!(
                pending(&runs),
                1,
                "completed outcomes consumed before cancellation"
            );
        }
        release.send(()).unwrap();
        let (a, b) = tokio::join!(runs.shutdown(), runs.shutdown());
        for results in [&a, &b] {
            assert_eq!(results.len(), 4, "{results:?}");
            assert_eq!(
                results
                    .iter()
                    .filter(|r| r.as_ref().is_ok_and(|p| p.is_err()) || r.is_err())
                    .count(),
                3
            );
            assert!(results.iter().any(|r| matches!(r, Ok(p) if matches!(p.as_ref(), Err(Error::Store(orch_core::store::StoreError::StaleEpoch))))));
            assert!(
                results
                    .iter()
                    .any(|r| matches!(r, Ok(p) if Arc::ptr_eq(p, &transport_failure)))
            );
            let join = results.iter().find_map(|r| r.as_ref().err()).unwrap();
            assert!(join.is_panic());
            assert!(
                results
                    .iter()
                    .any(|r| matches!(r, Ok(p) if matches!(p.as_ref(), Ok(Phase::Bound))))
            );
        }
        let repeated = runs.shutdown().await;
        assert_eq!(repeated.len(), 4);
        // Snapshot the retained original JoinError, rather than reconstructing
        // a string or making another panic appear to be the original task.
        assert_eq!(
            a.iter().find_map(|r| r.as_ref().err()).unwrap().id(),
            repeated.iter().find_map(|r| r.as_ref().err()).unwrap().id()
        );
    }

    #[tokio::test]
    async fn normal_assembly_cancelled_local_drain_retains_peer_failure() {
        use crate::peer_facade::runtime::{Error, test_support::*};
        use orch_core::process::SpawnAdmission;
        use orch_infra::process::gate::{SpawnDomain, TrackedSpawnAdmission};
        let root = super::tests::fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data =
            Arc::new(DataDir::acquire(&root.path().join("data"), &super::tests::holder()).unwrap());
        let engine = super::build_inactive_sqlite(
            root.path().into(),
            data,
            caller(),
            super::tests::image(root.path()),
            super::tests::environment(root.path()),
            super::tests::seams(root.path()),
        )
        .await
        .unwrap();
        let issuer = engine.peer.take_issuer().unwrap();
        let transport = scripted_transport(engine.storage.clone(), issuer);
        engine.peer.prepare().await.unwrap();
        engine
            .peer
            .install(transport.clone(), transport, vec![])
            .unwrap();
        let failure = admit(&engine.peer, async {
            Err(Error::Store(orch_core::store::StoreError::StaleEpoch))
        })
        .wait()
        .await
        .unwrap();
        tokio::task::yield_now().await;
        // Retain actual tracked local work without creating a process. The
        // reservation lease is the same inventory wait_idle must drain.
        let admission = TrackedSpawnAdmission::new(SpawnDomain::default(), engine.work.clone());
        let mut local = admission.reserve().await;
        assert!(local.try_admit());
        engine.lifecycle.shutdown().await;
        {
            let first = engine.shutdown();
            tokio::pin!(first);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(20), &mut first)
                    .await
                    .is_err()
            );
            assert_eq!(
                pending(&engine.peer),
                0,
                "peer drain finished before local wait"
            );
            assert!(!engine.work.is_idle());
        }
        drop(local);
        let (a, b) = tokio::join!(engine.shutdown(), engine.shutdown());
        assert_eq!(a.failed(), 1);
        assert_eq!(b.failed(), 1);
        assert_eq!(engine.shutdown().await.failed(), 1);
        let peer = engine.peer.shutdown().await;
        assert_eq!(peer.len(), 1);
        assert!(Arc::ptr_eq(peer[0].as_ref().unwrap(), &failure));
    }

    #[tokio::test]
    async fn rolled_back_unknown_reserve_also_refuses_resubmission() {
        let (_temp, runs, transport, faults, r) = fixture().await;
        faults.arm(CommitFault::RolledBackUnknown).unwrap();
        assert!(
            runs.submit(r.clone(), 0, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .is_err()
        );
        let _discovery = transport.storage.read(caller()).await;
        // Backend may fail closed after rollback-unknown; neither a refusal
        // nor any later read grants original Submit permission.
        assert!(matches!(
            runs.submit(r, 0, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Existing)
        ));
        assert_eq!(*transport.calls.lock().unwrap(), ["pin"]);
        runs.shutdown().await;
    }

    async fn reopen_sqlite_usage_and_totals(
        root: &std::path::Path,
        run_id: &str,
    ) -> (
        Option<orch_core::RunUsage>,
        orch_core::store::finish::ProjectTotals,
    ) {
        let data = Arc::new(
            DataDir::acquire(
                &root.join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic-reopen".into(),
                    binary_version: "test".into(),
                    executable: "synthetic".into(),
                },
            )
            .expect("reacquire private data directory"),
        );
        let reopened = orch_infra::sqlite::SqliteStorage::open(data, StorageOptions::default())
            .expect("reopen sqlite storage");
        let view = reopened
            .read(caller())
            .await
            .expect("read reopened sqlite snapshot");
        let usage = view
            .read_run_usage(run_id)
            .await
            .expect("read reopened run usage");
        let totals = view.read_totals().await.expect("read reopened totals");
        drop(view);
        reopened
            .close()
            .await
            .expect("close reopened sqlite storage");
        (usage, totals)
    }

    #[tokio::test]
    async fn a_remote_success_stores_reported_usage_and_unknown_stays_null() {
        use orch_core::{RunUsage, store::finish::ProjectTotals};
        use orch_domain::{RunStatus, TokenUsage};

        let (temp, runs, transport, faults, r) = fixture().await;
        orch_core::test_support::assert_hermetic(temp.path());
        let reported = TokenUsage {
            input: 42,
            output: 19,
            reasoning: 0,
            total: 999,
            cache_read: 7,
            cache_write: 0,
        };
        *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
            summary: "remote completed".into(),
            files_changed: vec!["src/example.rs".into()],
            branch: None,
            review_results: None,
            tokens: Some(reported),
        };
        let submitted = runs
            .submit(r.clone(), 0, request())
            .expect("admit submit")
            .wait()
            .await
            .expect("join submit");
        assert!(matches!(submitted.as_ref(), Ok(Phase::Submitted)));
        bind(&runs, &r).await;
        signal_finished(&runs, &transport).await;

        let record = finish(&r);
        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;

        let settled = runs
            .settle(r.clone(), record.clone(), &scheduling)
            .expect("admit settle")
            .wait()
            .await
            .expect("join settle");
        assert!(
            matches!(settled.as_ref(), Ok(Phase::Settled)),
            "{settled:?}"
        );

        let expected_usage = RunUsage {
            tokens_input: Some(42),
            tokens_output: Some(19),
            tokens_reasoning: None,
            tokens_cache_read: Some(7),
            tokens_cache_write: None,
            model: None,
            adapter_version: None,
        };
        let expected_totals = ProjectTotals {
            runs: 1,
            tasks_completed: 1,
            tasks_failed: 0,
            runtime_ms: 0,
            tokens_input: Some(42),
            tokens_output: Some(19),
            tokens_reasoning: None,
            tokens_cache_read: Some(7),
            tokens_cache_write: None,
        };

        let view = transport
            .storage
            .read(caller())
            .await
            .expect("read snapshot");
        assert_eq!(
            view.read_run_usage("run").await.expect("read stored usage"),
            Some(expected_usage.clone())
        );
        assert_eq!(
            view.read_totals().await.expect("read stored totals"),
            expected_totals
        );
        let run_row = view
            .get(EntityKind::Run, "run")
            .await
            .expect("read run")
            .expect("run exists");
        assert!(matches!(
            run_row.entity,
            Entity::Run(ref run) if run.status == RunStatus::Succeeded && run.tokens == Some(reported)
        ));
        drop(view);

        // Replaying settlement must acknowledge as already closed with no duplicate accounting.
        let replayed = runs
            .settle(r, record, &scheduling)
            .expect("admit replay settle")
            .wait()
            .await
            .expect("join replay settle");
        assert!(
            matches!(replayed.as_ref(), Ok(Phase::AlreadyClosed)),
            "{replayed:?}"
        );
        let view = transport
            .storage
            .read(caller())
            .await
            .expect("read snapshot after replay");
        assert_eq!(
            view.read_run_usage("run")
                .await
                .expect("read usage after replay"),
            Some(expected_usage.clone())
        );
        assert_eq!(
            view.read_totals().await.expect("read totals after replay"),
            expected_totals
        );
        drop(view);

        runs.shutdown().await;
        transport
            .storage
            .close()
            .await
            .expect("close sqlite storage before reopen");
        drop(runs);
        drop(transport);
        drop(faults);

        let (reopened_usage, reopened_totals) =
            reopen_sqlite_usage_and_totals(temp.path(), "run").await;
        assert_eq!(reopened_usage, Some(expected_usage));
        assert_eq!(reopened_totals, expected_totals);
    }

    #[tokio::test]
    async fn a_remote_success_with_absent_or_zero_tokens_leaves_usage_and_totals_unknown() {
        use orch_core::{RunUsage, store::finish::ProjectTotals};
        use orch_domain::{RunStatus, TokenUsage};

        let zero_only = TokenUsage {
            input: 0,
            output: 0,
            reasoning: 0,
            total: 123,
            cache_read: 0,
            cache_write: 0,
        };
        for (label, tokens) in [("absent", None), ("all-zero", Some(zero_only))] {
            let (temp, runs, transport, faults, r) = fixture().await;
            orch_core::test_support::assert_hermetic(temp.path());
            *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
                summary: format!("remote {label}"),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens,
            };
            let submitted = runs
                .submit(r.clone(), 0, request())
                .expect("admit submit")
                .wait()
                .await
                .expect("join submit");
            assert!(matches!(submitted.as_ref(), Ok(Phase::Submitted)));
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;

            let record = finish(&r);
            let scheduling = orch_domain::OrchestratorConfig::default().scheduling;

            let settled = runs
                .settle(r.clone(), record.clone(), &scheduling)
                .expect("admit settle")
                .wait()
                .await
                .expect("join settle");
            assert!(
                matches!(settled.as_ref(), Ok(Phase::Settled)),
                "{label}: {settled:?}"
            );

            let expected_totals = ProjectTotals {
                runs: 1,
                tasks_completed: 1,
                tasks_failed: 0,
                runtime_ms: 0,
                tokens_input: None,
                tokens_output: None,
                tokens_reasoning: None,
                tokens_cache_read: None,
                tokens_cache_write: None,
            };

            let view = transport
                .storage
                .read(caller())
                .await
                .expect("read snapshot");
            assert_eq!(
                view.read_run_usage("run").await.expect("read usage"),
                Some(RunUsage::default()),
                "{label}: usage must stay unknown"
            );
            assert_eq!(
                view.read_totals().await.expect("read totals"),
                expected_totals,
                "{label}: no phantom zero totals"
            );
            let run_row = view
                .get(EntityKind::Run, "run")
                .await
                .expect("read run")
                .expect("run exists");
            assert!(matches!(
                run_row.entity,
                Entity::Run(ref run) if run.status == RunStatus::Succeeded && run.tokens == tokens
            ));
            drop(view);

            let replayed = runs
                .settle(r, record, &scheduling)
                .expect("admit replay settle")
                .wait()
                .await
                .expect("join replay settle");
            assert!(
                matches!(replayed.as_ref(), Ok(Phase::AlreadyClosed)),
                "{label}: {replayed:?}"
            );
            runs.shutdown().await;
            transport
                .storage
                .close()
                .await
                .expect("close sqlite storage before reopen");
            drop(runs);
            drop(transport);
            drop(faults);

            let (reopened_usage, reopened_totals) =
                reopen_sqlite_usage_and_totals(temp.path(), "run").await;
            assert_eq!(reopened_usage, Some(RunUsage::default()), "{label}");
            assert_eq!(reopened_totals, expected_totals, "{label}");
        }
    }

    #[tokio::test]
    async fn a_remote_success_handles_all_five_counts_overflow_and_unknown_commit_replay() {
        use orch_core::{RunUsage, store::finish::ProjectTotals};
        use orch_domain::{AdapterErrorKind, TokenUsage};

        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;

        // 1. All five positive counts across a CommittedUnknown first settle and replay.
        {
            let (temp, runs, transport, faults, r) = fixture().await;
            orch_core::test_support::assert_hermetic(temp.path());
            let all_five = TokenUsage {
                input: 11,
                output: 22,
                reasoning: 33,
                total: 66,
                cache_read: 44,
                cache_write: 55,
            };
            *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
                summary: "all five".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: Some(all_five),
            };
            runs.submit(r.clone(), 0, request())
                .expect("admit submit")
                .wait()
                .await
                .expect("join submit")
                .as_ref()
                .as_ref()
                .expect("submitted");
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;

            let record = finish(&r);
            faults
                .arm(CommitFault::CommittedUnknown)
                .expect("arm committed-unknown fault");
            let first = runs
                .settle(r.clone(), record.clone(), &scheduling)
                .expect("admit first settle")
                .wait()
                .await
                .expect("join first settle");
            assert!(matches!(first.as_ref(), Err(Error::Store(_))), "{first:?}");

            let replay = runs
                .settle(r, record, &scheduling)
                .expect("admit replay settle")
                .wait()
                .await
                .expect("join replay settle");
            assert!(
                matches!(replay.as_ref(), Ok(Phase::AlreadyClosed)),
                "{replay:?}"
            );
            runs.shutdown().await;
            transport
                .storage
                .close()
                .await
                .expect("close sqlite storage before reopen");
            drop(runs);
            drop(transport);
            drop(faults);

            let expected_usage = RunUsage {
                tokens_input: Some(11),
                tokens_output: Some(22),
                tokens_reasoning: Some(33),
                tokens_cache_read: Some(44),
                tokens_cache_write: Some(55),
                model: None,
                adapter_version: None,
            };
            let expected_totals = ProjectTotals {
                runs: 1,
                tasks_completed: 1,
                tasks_failed: 0,
                runtime_ms: 0,
                tokens_input: Some(11),
                tokens_output: Some(22),
                tokens_reasoning: Some(33),
                tokens_cache_read: Some(44),
                tokens_cache_write: Some(55),
            };
            let (reopened_usage, reopened_totals) =
                reopen_sqlite_usage_and_totals(temp.path(), "run").await;
            assert_eq!(reopened_usage, Some(expected_usage));
            assert_eq!(reopened_totals, expected_totals);
        }

        // 2. Overflowing u64 counts degrade per field to unknown without failing settlement.
        {
            let (temp, runs, transport, faults, r) = fixture().await;
            orch_core::test_support::assert_hermetic(temp.path());
            *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
                summary: "overflow".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: Some(TokenUsage {
                    input: (i64::MAX as u64) + 1,
                    output: u64::MAX,
                    reasoning: 5,
                    total: u64::MAX,
                    cache_read: 0,
                    cache_write: 9,
                }),
            };
            runs.submit(r.clone(), 0, request())
                .expect("admit submit")
                .wait()
                .await
                .expect("join submit")
                .as_ref()
                .as_ref()
                .expect("submitted");
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;

            let record = finish(&r);
            let settled = runs
                .settle(r, record, &scheduling)
                .expect("admit settle")
                .wait()
                .await
                .expect("join settle");
            assert!(
                matches!(settled.as_ref(), Ok(Phase::Settled)),
                "{settled:?}"
            );
            runs.shutdown().await;
            transport
                .storage
                .close()
                .await
                .expect("close sqlite storage before reopen");
            drop(runs);
            drop(transport);
            drop(faults);

            let (reopened_usage, reopened_totals) =
                reopen_sqlite_usage_and_totals(temp.path(), "run").await;
            assert_eq!(
                reopened_usage,
                Some(RunUsage {
                    tokens_input: None,
                    tokens_output: None,
                    tokens_reasoning: Some(5),
                    tokens_cache_read: None,
                    tokens_cache_write: Some(9),
                    model: None,
                    adapter_version: None,
                })
            );
            assert_eq!(
                reopened_totals,
                ProjectTotals {
                    runs: 1,
                    tasks_completed: 1,
                    tasks_failed: 0,
                    runtime_ms: 0,
                    tokens_input: None,
                    tokens_output: None,
                    tokens_reasoning: Some(5),
                    tokens_cache_read: None,
                    tokens_cache_write: Some(9),
                }
            );
        }

        // 3. Non-success outcomes never persist stale caller counts or invent token totals.
        for outcome in [
            RemoteOutcome::ReviewFailed {
                summary: "review required".into(),
                review_results: vec![],
            },
            RemoteOutcome::IntegrationFailed {
                summary: "integration required".into(),
                info: "conflict".into(),
            },
            RemoteOutcome::Failed {
                error: "remote error".into(),
                error_kind: Some(AdapterErrorKind::Unknown),
            },
            RemoteOutcome::Cancelled {
                reason: "remote cancelled".into(),
            },
        ] {
            let (temp, runs, transport, faults, r) = fixture().await;
            orch_core::test_support::assert_hermetic(temp.path());
            *transport.terminal.lock().expect("lock terminal outcome") = outcome.clone();
            runs.submit(r.clone(), 0, request())
                .expect("admit submit")
                .wait()
                .await
                .expect("join submit")
                .as_ref()
                .as_ref()
                .expect("submitted");
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;

            let record = finish(&r);
            let settled = runs
                .settle(r, record, &scheduling)
                .expect("admit settle")
                .wait()
                .await
                .expect("join settle");
            assert!(
                matches!(settled.as_ref(), Ok(Phase::Settled)),
                "{outcome:?}: {settled:?}"
            );
            runs.shutdown().await;
            transport
                .storage
                .close()
                .await
                .expect("close sqlite storage before reopen");
            drop(runs);
            drop(transport);
            drop(faults);

            let (reopened_usage, reopened_totals) =
                reopen_sqlite_usage_and_totals(temp.path(), "run").await;
            assert_eq!(reopened_usage, Some(RunUsage::default()), "{outcome:?}");
            assert_eq!(reopened_totals.tokens_input, None, "{outcome:?}");
            assert_eq!(reopened_totals.tokens_output, None, "{outcome:?}");
            assert_eq!(reopened_totals.tokens_reasoning, None, "{outcome:?}");
            assert_eq!(reopened_totals.tokens_cache_read, None, "{outcome:?}");
            assert_eq!(reopened_totals.tokens_cache_write, None, "{outcome:?}");
        }
    }

    #[tokio::test]
    async fn remote_usage_persists_on_file_store_finish_and_file_store_refuses_peer_reservations() {
        use orch_core::{
            RunUsage,
            store::{
                StoreError,
                finish::{FinishOutcome, ProjectTotals, RunOnlyWrite},
            },
        };
        use orch_domain::{TaskStatus, TokenUsage};
        use orch_infra::storage::v2::FileStorage;

        let temp = tempfile::tempdir().expect("tempdir for file store");
        orch_core::test_support::assert_hermetic(temp.path());
        let storage = FileStorage::new(temp.path());

        // FileStorage does not implement restart sessions or peer reservations.
        let session_refusal = storage
            .transaction(caller(), Lane::Entities, |u| u.begin_restart_session())
            .await;
        assert!(matches!(session_refusal, Err(StoreError::StaleEpoch)));

        let lease = storage
            .transaction(caller(), Lane::Entities, |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_file_remote".into();
                task.status = TaskStatus::InProgress;
                task.assignee = Some("agent@worker".into());
                task.attempts = 1;
                u.create(Entity::Task(Box::new(task)))?;
                let mut run = orch_core::test_support::make_run();
                run.id = "run_file_remote".into();
                run.task_id = "tsk_file_remote".into();
                run.agent_id = "agent@worker".into();
                run.attempt = 1;
                let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(run, 0)?
                else {
                    panic!("synthetic file claim must be granted")
                };
                Ok(lease)
            })
            .await
            .expect("allocate file-store run");

        let reservation = PeerReservation {
            lease: lease.clone(),
            session: 1,
            controller_id: "controller".into(),
            alias: "worker".into(),
            execution_key: "original".into(),
        };
        let dummy_session = RestartSession {
            sequence: 1,
            identity: "synthetic".into(),
            lineage: lease.lineage.clone(),
            previous: None,
        };
        let reserve_refusal = storage
            .transaction(caller(), Lane::Entities, {
                let dummy_session = dummy_session.clone();
                let reservation = reservation.clone();
                move |u| u.reserve_peer(&dummy_session, &reservation)
            })
            .await;
        assert!(matches!(reserve_refusal, Err(StoreError::StaleEpoch)));

        // The finish projection produced by apply_terminal_outcome persists identically
        // on FileStorage through evaluate_finish + finish_run, with no phantom totals
        // and no duplicate accounting on replay.
        let mut record = finish(&reservation);
        let outcome = RemoteOutcome::Succeeded {
            summary: "file remote done".into(),
            files_changed: vec![],
            branch: None,
            review_results: None,
            tokens: Some(TokenUsage {
                input: 30,
                output: 0,
                reasoning: 1_000_000_000_001,
                total: 500,
                cache_read: 4,
                cache_write: 12,
            }),
        };
        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;
        let warnings = PeerUsageWarnings::default();
        let _other = tracing::Dispatch::new(PeerUsageWarnings::default());
        {
            let _logs = tracing::subscriber::set_default(warnings.clone());
            crate::peer_facade::runtime::test_support::apply_terminal_outcome(
                &reservation.alias,
                &mut record,
                &outcome,
                &scheduling,
            )
            .expect("apply terminal outcome");
        }
        let emitted = warnings.taken();
        assert_eq!(emitted.len(), 1, "{emitted:?}");
        assert_eq!(emitted[0].get("peer").map(String::as_str), Some("worker"));
        assert_eq!(
            emitted[0].get("run").map(String::as_str),
            Some("run_file_remote")
        );
        assert_eq!(
            emitted[0].get("field").map(String::as_str),
            Some("tokens_reasoning")
        );

        let first = storage
            .transaction(caller(), Lane::Entities, {
                let record = record.clone();
                move |u| {
                    let evaluated = crate::orchestrator::lifecycle_v2::evaluate_finish(u, &record)?;
                    u.finish_run(&evaluated, record.policy.now_ms)
                }
            })
            .await
            .expect("finish on file storage");
        assert!(matches!(first, FinishOutcome::Finished(_)));

        let replay = storage
            .transaction(caller(), Lane::Entities, move |u| {
                let evaluated = crate::orchestrator::lifecycle_v2::evaluate_finish(u, &record)?;
                u.finish_run(&evaluated, record.policy.now_ms)
            })
            .await
            .expect("replay finish on file storage");
        assert!(matches!(
            replay,
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Nothing,
                ..
            }
        ));

        let reopened = FileStorage::new(temp.path());
        let view = reopened
            .read(caller())
            .await
            .expect("read reopened file store");
        assert_eq!(
            view.read_run_usage("run_file_remote")
                .await
                .expect("read file-store usage"),
            Some(RunUsage {
                tokens_input: Some(30),
                tokens_output: None,
                tokens_reasoning: None,
                tokens_cache_read: Some(4),
                tokens_cache_write: Some(12),
                model: None,
                adapter_version: None,
            })
        );
        assert_eq!(
            view.read_totals().await.expect("read file-store totals"),
            ProjectTotals {
                runs: 1,
                tasks_completed: 1,
                tasks_failed: 0,
                runtime_ms: 0,
                tokens_input: Some(30),
                tokens_output: None,
                tokens_reasoning: None,
                tokens_cache_read: Some(4),
                tokens_cache_write: Some(12),
            }
        );
    }

    #[derive(Clone, Default)]
    struct PeerUsageWarnings(
        Arc<std::sync::Mutex<Vec<std::collections::BTreeMap<&'static str, String>>>>,
    );

    impl PeerUsageWarnings {
        fn taken(&self) -> Vec<std::collections::BTreeMap<&'static str, String>> {
            std::mem::take(&mut *self.0.lock().expect("read peer usage warnings"))
        }
    }

    impl tracing::Subscriber for PeerUsageWarnings {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(std::collections::BTreeMap<&'static str, String>);
            impl tracing::field::Visit for Fields {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.insert(field.name(), value.to_owned());
                }
                fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                    self.0.insert(field.name(), value.to_string());
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name(), format!("{value:?}"));
                }
            }
            let mut fields = Fields(std::collections::BTreeMap::new());
            event.record(&mut fields);
            self.0
                .lock()
                .expect("record peer usage warning")
                .push(fields.0);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    async fn seed_prior_totals(
        storage: &orch_infra::sqlite::SqliteStorage,
        totals: orch_core::store::finish::TotalsDelta,
    ) {
        use orch_core::store::finish::{FinishOutcome, RunFinish, RunOutcome, TaskFinish};
        use orch_domain::{RunStatus, TaskStatus};

        storage
            .transaction(caller(), Lane::Entities, move |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = "task_seed".into();
                task.status = TaskStatus::InProgress;
                task.assignee = Some("agent_seed".into());
                task.attempts = 1;
                let task_rev = u.create(Entity::Task(Box::new(task.clone())))?.revision;

                let mut run = orch_core::test_support::make_run();
                run.id = "run_seed".into();
                run.task_id = "task_seed".into();
                run.agent_id = "agent_seed".into();
                run.attempt = 1;
                let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(run, 0)?
                else {
                    panic!("seed claim must be granted")
                };

                let mut done_task = task;
                done_task.status = TaskStatus::Done;
                let outcome = u.finish_run(
                    &RunFinish {
                        run: lease.run,
                        lineage: lease.lineage,
                        epoch: lease.epoch,
                        outcome: RunOutcome {
                            status: RunStatus::Succeeded,
                            finished_at: "2026-11-30T00:00:00Z".into(),
                            error: None,
                            error_kind: None,
                            tokens: None,
                        },
                        usage: orch_core::RunUsage::default(),
                        result: None,
                        task: Some(TaskFinish {
                            next: done_task,
                            expected: task_rev,
                        }),
                        agent: None,
                        retry: None,
                        totals,
                        remove_workspace: false,
                    },
                    1_795_999_999_000,
                )?;
                assert!(
                    matches!(outcome, FinishOutcome::Finished(_)),
                    "seed finish must commit: {outcome:?}"
                );
                Ok(())
            })
            .await
            .expect("seed prior project totals");
    }

    #[tokio::test]
    async fn a_remote_success_at_the_per_field_limit_settles_over_a_near_1e18_total_and_replays_once()
     {
        use crate::peer_facade::runtime::test_support::retained;
        use orch_core::{
            RunUsage,
            store::finish::{ProjectTotals, TotalsDelta},
        };
        use orch_domain::TokenUsage;

        const LIMIT: u64 = 1_000_000_000_000;
        const PRIOR: u64 = 999_999_999_999_999_999;

        let (temp, runs, transport, faults, r) = fixture().await;
        orch_core::test_support::assert_hermetic(temp.path());
        seed_prior_totals(
            &transport.storage,
            TotalsDelta {
                runs: 1,
                tasks_completed: 1,
                tasks_failed: 0,
                runtime_ms: 0,
                tokens_input: Some(PRIOR),
                tokens_output: Some(PRIOR),
                tokens_reasoning: Some(PRIOR),
                tokens_cache_read: Some(PRIOR),
                tokens_cache_write: Some(PRIOR),
            },
        )
        .await;

        let at_limit = TokenUsage {
            input: LIMIT,
            output: LIMIT,
            reasoning: LIMIT,
            total: LIMIT * 5,
            cache_read: LIMIT,
            cache_write: LIMIT,
        };
        *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
            summary: "at per-field limit".into(),
            files_changed: vec![],
            branch: None,
            review_results: None,
            tokens: Some(at_limit),
        };
        runs.submit(r.clone(), 0, request())
            .expect("admit submit")
            .wait()
            .await
            .expect("join submit")
            .as_ref()
            .as_ref()
            .expect("submitted");
        bind(&runs, &r).await;
        signal_finished(&runs, &transport).await;

        let record = finish(&r);
        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;
        let warnings = PeerUsageWarnings::default();
        let _other = tracing::Dispatch::new(PeerUsageWarnings::default());
        let settled = {
            let _logs = tracing::subscriber::set_default(warnings.clone());
            runs.settle(r.clone(), record.clone(), &scheduling)
                .expect("admit settle")
                .wait()
                .await
                .expect("join settle")
        };
        assert!(
            matches!(settled.as_ref(), Ok(Phase::Settled)),
            "{settled:?}"
        );
        assert!(
            warnings.taken().is_empty(),
            "exact limit must not emit plausibility warnings"
        );
        assert_eq!(
            *transport.calls.lock().expect("lock transport calls"),
            ["pin", "submit", "ack"]
        );
        assert_eq!(retained(&runs, "worker", "original"), (false, false, false));

        let expected_usage = RunUsage {
            tokens_input: Some(LIMIT as i64),
            tokens_output: Some(LIMIT as i64),
            tokens_reasoning: Some(LIMIT as i64),
            tokens_cache_read: Some(LIMIT as i64),
            tokens_cache_write: Some(LIMIT as i64),
            model: None,
            adapter_version: None,
        };
        let expected_totals = ProjectTotals {
            runs: 2,
            tasks_completed: 2,
            tasks_failed: 0,
            runtime_ms: 0,
            tokens_input: Some(PRIOR + LIMIT),
            tokens_output: Some(PRIOR + LIMIT),
            tokens_reasoning: Some(PRIOR + LIMIT),
            tokens_cache_read: Some(PRIOR + LIMIT),
            tokens_cache_write: Some(PRIOR + LIMIT),
        };

        let view = transport
            .storage
            .read(caller())
            .await
            .expect("read snapshot after settle");
        assert!(
            view.read_leases().await.expect("read leases").is_empty(),
            "settlement must free the lease"
        );
        let closed_row = view
            .read_peer_reservation("worker", "original")
            .await
            .expect("read reservation")
            .expect("reservation exists");
        assert_eq!(closed_row.state, PeerReservationState::Closed);
        assert_eq!(
            view.read_run_usage("run").await.expect("read usage"),
            Some(expected_usage.clone())
        );
        assert_eq!(
            view.read_totals().await.expect("read totals"),
            expected_totals
        );
        drop(view);

        // Replay must report AlreadyClosed without adding to totals again or warning.
        let replayed = {
            let _logs = tracing::subscriber::set_default(warnings.clone());
            runs.settle(r, record, &scheduling)
                .expect("admit replay settle")
                .wait()
                .await
                .expect("join replay settle")
        };
        assert!(
            matches!(replayed.as_ref(), Ok(Phase::AlreadyClosed)),
            "{replayed:?}"
        );
        assert!(warnings.taken().is_empty());
        let view = transport
            .storage
            .read(caller())
            .await
            .expect("read snapshot after replay");
        assert!(view.read_leases().await.expect("read leases").is_empty());
        assert_eq!(
            view.read_run_usage("run")
                .await
                .expect("read usage after replay"),
            Some(expected_usage.clone())
        );
        assert_eq!(
            view.read_totals().await.expect("read totals after replay"),
            expected_totals
        );
        drop(view);

        runs.shutdown().await;
        transport
            .storage
            .close()
            .await
            .expect("close sqlite storage before reopen");
        drop(runs);
        drop(transport);
        drop(faults);

        let (reopened_usage, reopened_totals) =
            reopen_sqlite_usage_and_totals(temp.path(), "run").await;
        assert_eq!(reopened_usage, Some(expected_usage));
        assert_eq!(reopened_totals, expected_totals);
    }

    #[tokio::test]
    async fn a_remote_success_above_the_per_field_limit_settles_absent_with_warning_and_replays_once()
     {
        use crate::peer_facade::runtime::test_support::retained;
        use orch_core::{
            RunUsage,
            store::finish::{ProjectTotals, TotalsDelta},
        };
        use orch_domain::TokenUsage;

        const LIMIT: u64 = 1_000_000_000_000;
        const PRIOR: u64 = 999_999_999_999_999_999;

        let (temp, runs, transport, faults, r) = fixture().await;
        orch_core::test_support::assert_hermetic(temp.path());
        seed_prior_totals(
            &transport.storage,
            TotalsDelta {
                runs: 1,
                tasks_completed: 1,
                tasks_failed: 0,
                runtime_ms: 0,
                tokens_input: Some(PRIOR),
                tokens_output: Some(100),
                tokens_reasoning: None,
                tokens_cache_read: Some(100),
                tokens_cache_write: None,
            },
        )
        .await;

        let over_limit = TokenUsage {
            input: LIMIT + 1,
            output: LIMIT,
            reasoning: 0,
            total: LIMIT * 2 + 1,
            cache_read: 7,
            cache_write: 0,
        };
        *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
            summary: "limit plus one".into(),
            files_changed: vec![],
            branch: None,
            review_results: None,
            tokens: Some(over_limit),
        };
        runs.submit(r.clone(), 0, request())
            .expect("admit submit")
            .wait()
            .await
            .expect("join submit")
            .as_ref()
            .as_ref()
            .expect("submitted");
        bind(&runs, &r).await;
        signal_finished(&runs, &transport).await;

        let record = finish(&r);
        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;
        let warnings = PeerUsageWarnings::default();
        let _other = tracing::Dispatch::new(PeerUsageWarnings::default());
        let settled = {
            let _logs = tracing::subscriber::set_default(warnings.clone());
            runs.settle(r.clone(), record.clone(), &scheduling)
                .expect("admit settle")
                .wait()
                .await
                .expect("join settle")
        };
        assert!(
            matches!(settled.as_ref(), Ok(Phase::Settled)),
            "{settled:?}"
        );
        assert_eq!(
            *transport.calls.lock().expect("lock transport calls"),
            ["pin", "submit", "ack"]
        );
        assert_eq!(retained(&runs, "worker", "original"), (false, false, false));

        let emitted = warnings.taken();
        assert_eq!(
            emitted.len(),
            1,
            "limit + 1 must emit one warning for the over-limit field: {emitted:?}"
        );
        assert_eq!(emitted[0].get("peer").map(String::as_str), Some("worker"));
        assert_eq!(emitted[0].get("run").map(String::as_str), Some("run"));
        assert_eq!(
            emitted[0].get("field").map(String::as_str),
            Some("tokens_input")
        );
        assert_eq!(
            emitted[0].get("reported").map(String::as_str),
            Some("1000000000001")
        );
        assert_eq!(
            emitted[0].get("limit").map(String::as_str),
            Some("1000000000000")
        );

        let expected_usage = RunUsage {
            tokens_input: None,
            tokens_output: Some(LIMIT as i64),
            tokens_reasoning: None,
            tokens_cache_read: Some(7),
            tokens_cache_write: None,
            model: None,
            adapter_version: None,
        };
        let expected_totals = ProjectTotals {
            runs: 2,
            tasks_completed: 2,
            tasks_failed: 0,
            runtime_ms: 0,
            tokens_input: Some(PRIOR),
            tokens_output: Some(100 + LIMIT),
            tokens_reasoning: None,
            tokens_cache_read: Some(107),
            tokens_cache_write: None,
        };

        let view = transport
            .storage
            .read(caller())
            .await
            .expect("read snapshot after settle");
        assert!(view.read_leases().await.expect("read leases").is_empty());
        let closed_row = view
            .read_peer_reservation("worker", "original")
            .await
            .expect("read reservation")
            .expect("reservation exists");
        assert_eq!(closed_row.state, PeerReservationState::Closed);
        assert_eq!(
            view.read_run_usage("run").await.expect("read usage"),
            Some(expected_usage.clone())
        );
        assert_eq!(
            view.read_totals().await.expect("read totals"),
            expected_totals
        );
        drop(view);

        // Replay must add nothing twice and emit no second warning.
        let replayed = {
            let _logs = tracing::subscriber::set_default(warnings.clone());
            runs.settle(r, record, &scheduling)
                .expect("admit replay settle")
                .wait()
                .await
                .expect("join replay settle")
        };
        assert!(
            matches!(replayed.as_ref(), Ok(Phase::AlreadyClosed)),
            "{replayed:?}"
        );
        assert!(warnings.taken().is_empty(), "replay must not re-warn");
        let view = transport
            .storage
            .read(caller())
            .await
            .expect("read snapshot after replay");
        assert_eq!(
            view.read_run_usage("run")
                .await
                .expect("read usage after replay"),
            Some(expected_usage.clone())
        );
        assert_eq!(
            view.read_totals().await.expect("read totals after replay"),
            expected_totals
        );
        drop(view);

        runs.shutdown().await;
        transport
            .storage
            .close()
            .await
            .expect("close sqlite storage before reopen");
        drop(runs);
        drop(transport);
        drop(faults);

        let (reopened_usage, reopened_totals) =
            reopen_sqlite_usage_and_totals(temp.path(), "run").await;
        assert_eq!(reopened_usage, Some(expected_usage));
        assert_eq!(reopened_totals, expected_totals);
    }

    #[tokio::test]
    async fn a_remote_success_at_i64_max_with_nonempty_total_settles_absent_with_warning_and_preserves_counter_exhausted()
     {
        use crate::peer_facade::runtime::test_support::retained;
        use orch_core::{
            RunUsage,
            store::{
                StoreError,
                finish::{ProjectTotals, TotalsDelta},
            },
        };
        use orch_domain::TokenUsage;

        let scheduling = orch_domain::OrchestratorConfig::default().scheduling;

        // 1. i64::MAX with a non-empty project total settles (old code failed with
        // CounterExhausted and rolled back settlement), keeps valid sibling fields,
        // frees lease and reservation, warns once, and replays cleanly.
        {
            let (temp, runs, transport, faults, r) = fixture().await;
            orch_core::test_support::assert_hermetic(temp.path());
            seed_prior_totals(
                &transport.storage,
                TotalsDelta {
                    runs: 1,
                    tasks_completed: 1,
                    tasks_failed: 0,
                    runtime_ms: 0,
                    tokens_input: Some(1),
                    tokens_output: None,
                    tokens_reasoning: None,
                    tokens_cache_read: None,
                    tokens_cache_write: None,
                },
            )
            .await;

            *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
                summary: "i64 max over non-empty total".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: Some(TokenUsage {
                    input: i64::MAX as u64,
                    output: 19,
                    reasoning: 0,
                    total: i64::MAX as u64,
                    cache_read: 7,
                    cache_write: 0,
                }),
            };
            runs.submit(r.clone(), 0, request())
                .expect("admit submit")
                .wait()
                .await
                .expect("join submit")
                .as_ref()
                .as_ref()
                .expect("submitted");
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;

            let record = finish(&r);
            let warnings = PeerUsageWarnings::default();
            let _other = tracing::Dispatch::new(PeerUsageWarnings::default());
            let settled = {
                let _logs = tracing::subscriber::set_default(warnings.clone());
                runs.settle(r.clone(), record.clone(), &scheduling)
                    .expect("admit settle")
                    .wait()
                    .await
                    .expect("join settle")
            };
            assert!(
                matches!(settled.as_ref(), Ok(Phase::Settled)),
                "i64::MAX with non-empty total must settle: {settled:?}"
            );
            assert_eq!(
                *transport.calls.lock().expect("lock transport calls"),
                ["pin", "submit", "ack"]
            );
            assert_eq!(retained(&runs, "worker", "original"), (false, false, false));

            let emitted = warnings.taken();
            assert_eq!(emitted.len(), 1, "{emitted:?}");
            assert_eq!(emitted[0].get("peer").map(String::as_str), Some("worker"));
            assert_eq!(emitted[0].get("run").map(String::as_str), Some("run"));
            assert_eq!(
                emitted[0].get("field").map(String::as_str),
                Some("tokens_input")
            );

            let expected_usage = RunUsage {
                tokens_input: None,
                tokens_output: Some(19),
                tokens_reasoning: None,
                tokens_cache_read: Some(7),
                tokens_cache_write: None,
                model: None,
                adapter_version: None,
            };
            let expected_totals = ProjectTotals {
                runs: 2,
                tasks_completed: 2,
                tasks_failed: 0,
                runtime_ms: 0,
                tokens_input: Some(1),
                tokens_output: Some(19),
                tokens_reasoning: None,
                tokens_cache_read: Some(7),
                tokens_cache_write: None,
            };

            let view = transport
                .storage
                .read(caller())
                .await
                .expect("read snapshot after settle");
            assert!(view.read_leases().await.expect("read leases").is_empty());
            assert_eq!(
                view.read_peer_reservation("worker", "original")
                    .await
                    .expect("read reservation")
                    .expect("reservation exists")
                    .state,
                PeerReservationState::Closed
            );
            assert_eq!(
                view.read_run_usage("run").await.expect("read usage"),
                Some(expected_usage.clone())
            );
            assert_eq!(
                view.read_totals().await.expect("read totals"),
                expected_totals
            );
            drop(view);

            let replayed = {
                let _logs = tracing::subscriber::set_default(warnings.clone());
                runs.settle(r, record, &scheduling)
                    .expect("admit replay settle")
                    .wait()
                    .await
                    .expect("join replay settle")
            };
            assert!(
                matches!(replayed.as_ref(), Ok(Phase::AlreadyClosed)),
                "{replayed:?}"
            );
            assert!(warnings.taken().is_empty());

            runs.shutdown().await;
            transport
                .storage
                .close()
                .await
                .expect("close sqlite storage before reopen");
            drop(runs);
            drop(transport);
            drop(faults);

            let (reopened_usage, reopened_totals) =
                reopen_sqlite_usage_and_totals(temp.path(), "run").await;
            assert_eq!(reopened_usage, Some(expected_usage));
            assert_eq!(reopened_totals, expected_totals);
        }

        // 2. Checked project-total exhaustion (spec 4803) stays CounterExhausted
        // when a valid in-limit count actually overflows i64::MAX (no saturation).
        {
            let (temp, runs, transport, faults, r) = fixture().await;
            orch_core::test_support::assert_hermetic(temp.path());
            let near_max = (i64::MAX as u64) - 5;
            seed_prior_totals(
                &transport.storage,
                TotalsDelta {
                    runs: 1,
                    tasks_completed: 1,
                    tasks_failed: 0,
                    runtime_ms: 0,
                    tokens_input: Some(near_max),
                    tokens_output: None,
                    tokens_reasoning: None,
                    tokens_cache_read: None,
                    tokens_cache_write: None,
                },
            )
            .await;

            *transport.terminal.lock().expect("lock terminal outcome") = RemoteOutcome::Succeeded {
                summary: "valid count overflows near-max total".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: Some(TokenUsage {
                    input: 10,
                    output: 3,
                    reasoning: 0,
                    total: 13,
                    cache_read: 0,
                    cache_write: 0,
                }),
            };
            runs.submit(r.clone(), 0, request())
                .expect("admit submit")
                .wait()
                .await
                .expect("join submit")
                .as_ref()
                .as_ref()
                .expect("submitted");
            bind(&runs, &r).await;
            signal_finished(&runs, &transport).await;

            let record = finish(&r);
            let warnings = PeerUsageWarnings::default();
            let _other = tracing::Dispatch::new(PeerUsageWarnings::default());
            let settled = {
                let _logs = tracing::subscriber::set_default(warnings.clone());
                runs.settle(r, record, &scheduling)
                    .expect("admit settle")
                    .wait()
                    .await
                    .expect("join settle")
            };
            assert!(
                matches!(
                    settled.as_ref(),
                    Err(Error::Store(StoreError::CounterExhausted))
                ),
                "valid in-limit count overflowing i64::MAX total must stay CounterExhausted: {settled:?}"
            );
            assert!(warnings.taken().is_empty());
            assert_eq!(
                *transport.calls.lock().expect("lock transport calls"),
                ["pin", "submit"]
            );
            let view = transport
                .storage
                .read(caller())
                .await
                .expect("read snapshot after CounterExhausted");
            assert_eq!(view.read_leases().await.expect("read leases").len(), 1);
            assert_eq!(
                view.read_peer_reservation("worker", "original")
                    .await
                    .expect("read reservation")
                    .expect("reservation exists")
                    .state,
                PeerReservationState::Bound
            );
            assert_eq!(
                view.read_totals().await.expect("read totals").tokens_input,
                Some(near_max)
            );
            drop(view);

            runs.shutdown().await;
            transport
                .storage
                .close()
                .await
                .expect("close sqlite storage");
            drop(runs);
            drop(transport);
            drop(faults);
        }
    }
}

#[cfg(test)]
mod inbound_tests {
    use super::*;
    use crate::orchestrator::lifecycle_v2::assembly::Completion;
    use crate::peer_facade::inbound::MAX_REPORTED as REPORT_BOUND;
    use crate::peer_facade::{
        PeerController, PeerFacade, PeerObservation, PeerWorker, PeerWorkerAdmission,
        PeerWorkerCleanup, PeerWorkerCleanupFailure, PeerWorkerReply as Reply,
        PeerWorkerRequest as Request,
    };
    use orch_core::{
        remote::{NoopRemoteBridge, RemoteExecutionAuthority, RemoteOutcome},
        store::{
            Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StorageExt,
            events::SequencedEvent,
            leases::{ClaimOutcome, NewLease},
        },
    };
    use orch_domain::{
        Agent, AgentStatus, ApprovalPolicy, RemoteRef, ReviewCriterion, ReviewResult, RunEvent,
        RunEventType, RunStatus, Task, TaskStatus,
    };
    use orch_infra::data_dir::DataDir;

    fn caller() -> Caller {
        Caller {
            project: "native-inbound-assembly".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn controller() -> PeerController {
        controller_id("controller-1")
    }

    /// A controller object with its own, still open, capability.
    fn controller_id(instance: &str) -> PeerController {
        PeerController {
            instance_id: instance.into(),
            name: "controller".into(),
            admission: PeerWorkerAdmission::default(),
        }
    }

    fn submit_with(key: &str, agent: &str, from: &str, title: &str, goal: Option<&str>) -> Request {
        Request::Submit {
            exec_key: key.into(),
            agent_id: agent.into(),
            from: from.into(),
            prompt: "  do the thing  ".into(),
            title: title.into(),
            priority: 2,
            review_criteria: vec![],
            goal_id: goal.map(str::to_owned),
            execution_authority: true,
        }
    }

    fn submit(key: &str) -> Request {
        submit_with(key, "inbound-agent", "owner", " Inbound title ", None)
    }

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    async fn seed_agent(engine: &Inactive, id: &str, policy: ApprovalPolicy) {
        let id = id.to_owned();
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let mut agent = orch_core::test_support::make_agent();
                agent.name = id.clone();
                agent.id = id;
                agent.adapter = "shell".into();
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some("printf inbound-output".into());
                agent.config.approval_policy = Some(policy);
                u.create(Entity::Agent(Box::new(agent)))?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn change_agent(
        engine: &Inactive,
        id: &str,
        change: impl FnOnce(&mut Agent) + Send + 'static,
    ) {
        let id = id.to_owned();
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let row = u.get(EntityKind::Agent, &id)?.unwrap();
                let Entity::Agent(mut agent) = row.entity else {
                    unreachable!()
                };
                change(&mut agent);
                u.update(Entity::Agent(agent), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// One inbound mirror, labelled as this owner's worker writes it.
    fn mirror(id: &str, controller: &str, key: &str) -> Task {
        let mut task = orch_core::test_support::make_task();
        task.id = id.into();
        task.status = TaskStatus::Todo;
        task.attempts = 0;
        task.assignee = Some("inbound-agent".into());
        task.labels = vec![
            format!("remote:{controller}"),
            format!("remote-ctl:{controller}"),
            format!("exec:{key}"),
        ];
        task
    }

    async fn create(engine: &Inactive, task: Task) {
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// A mirror with one run and two durable events. `lease_from` leaves its
    /// lease in place, claimed at that instant, instead of releasing it.
    #[allow(
        clippy::too_many_arguments,
        reason = "one seeded execution names every stored field"
    )]
    async fn seed_executed(
        engine: &Inactive,
        agent: &str,
        id: &str,
        key: &str,
        status: TaskStatus,
        run: RunStatus,
        session: Option<&str>,
        lease_from: Option<i64>,
    ) {
        let mut task = mirror(id, "controller-1", key);
        task.status = status;
        task.attempts = 1;
        if let Some(session) = session {
            task.labels.push(format!("remote-session:{session}"));
        }
        let run_id = format!("run_{key}");
        let mut record = orch_core::test_support::make_run();
        record.id = run_id.clone();
        record.task_id = id.into();
        record.agent_id = agent.into();
        record.status = run;
        let claimed_at = lease_from.unwrap_or_else(now_ms);
        let id = id.to_owned();
        let agent = agent.to_owned();
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.create(Entity::Task(Box::new(task)))?;
                u.create(Entity::Run(Box::new(record)))?;
                let ClaimOutcome::Granted(held) = u.claim_lease(
                    &NewLease {
                        task: id,
                        agent,
                        run: run_id.clone(),
                    },
                    claimed_at,
                )?
                else {
                    panic!("synthetic lease")
                };
                let line = |seq, text| SequencedEvent {
                    seq,
                    event: RunEvent {
                        timestamp: "2026-12-09T00:00:00.000Z".into(),
                        event_type: RunEventType::AgentOutput,
                        data: serde_json::json!(text),
                    },
                };
                u.append_events(
                    &run_id,
                    &held.lineage,
                    held.epoch,
                    &[line(1, "line one"), line(2, "line two")],
                )?;
                if lease_from.is_none() {
                    u.release_lease(&held.task, &held.lineage, held.epoch)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn dispatch(engine: &Inactive, task: &str, key: &str) -> Completion {
        engine
            .lifecycle
            .dispatch(crate::orchestrator::lifecycle_v2::assembly::Request {
                task: task.into(),
                agent: "inbound-agent".into(),
                key: format!("synthetic-inbound-{key}"),
                explicit: false,
            })
            .await
            .unwrap()
            .wait()
            .await
            .unwrap()
    }

    /// A normal assembly with one local agent, serving one admitted controller.
    struct Fixture {
        _root: tempfile::TempDir,
        engine: Inactive,
        current: std::sync::Mutex<PeerController>,
    }

    impl Fixture {
        /// A project directory and its acquired data directory, before any
        /// owner exists: rows written through them are what a restart inherits.
        fn project() -> (tempfile::TempDir, Arc<DataDir>) {
            let root = super::tests::fixture_root();
            std::fs::create_dir(root.path().join(".orchestry")).unwrap();
            // A synthetic project is no git repository, so it states the shared
            // workspace its agents use, as a real project does.
            std::fs::write(
                root.path().join(".orchestry/config.yml"),
                "defaults:\n  agent:\n    workspace_mode: shared\n",
            )
            .unwrap();
            let data = Arc::new(
                DataDir::acquire(&root.path().join("data"), &super::tests::holder()).unwrap(),
            );
            (root, data)
        }

        async fn new(policy: ApprovalPolicy) -> Self {
            let (root, data) = Self::project();
            Self::over(root, data, policy).await
        }

        /// The normal assembly over a data directory that may already hold
        /// rows, serving one admitted controller.
        async fn over(root: tempfile::TempDir, data: Arc<DataDir>, policy: ApprovalPolicy) -> Self {
            let engine = build_inactive_sqlite(
                root.path().into(),
                data,
                caller(),
                super::tests::image(root.path()),
                super::tests::environment(root.path()),
                super::tests::seams(root.path()),
            )
            .await
            .unwrap();
            seed_agent(&engine, "inbound-agent", policy).await;
            let fixture = Self {
                _root: root,
                engine,
                current: std::sync::Mutex::new(controller()),
            };
            // The owner has two `prepare` phases; the worker's is the one that
            // must precede any session.
            PeerWorker::prepare(fixture.engine.facade.as_ref())
                .await
                .unwrap();
            fixture
                .engine
                .facade
                .connected(&fixture.current())
                .await
                .unwrap();
            fixture
        }

        /// The session the listener currently serves.
        fn current(&self) -> PeerController {
            self.current.lock().unwrap().clone()
        }

        /// Admit a new session of the same controller, as the listener does on
        /// reconnect. The previous session's capability is revoked.
        async fn reconnect(&self) -> PeerController {
            let next = controller();
            self.engine.facade.connected(&next).await.unwrap();
            *self.current.lock().unwrap() = next.clone();
            next
        }

        async fn handle(&self, request: Request) -> Vec<Reply> {
            self.engine
                .facade
                .handle(&self.current(), request)
                .await
                .unwrap()
        }

        async fn updates(&self) -> Vec<Reply> {
            self.engine.facade.updates(&self.current()).await.unwrap()
        }

        async fn handle_from(&self, who: &PeerController, request: Request) -> Result<Vec<Reply>> {
            self.engine.facade.handle(who, request).await
        }

        async fn updates_from(&self, who: &PeerController) -> Result<Vec<Reply>> {
            self.engine.facade.updates(who).await
        }

        async fn task(&self, id: &str) -> Option<Task> {
            let view = self.engine.storage.read(caller()).await.unwrap();
            let row = view.get(EntityKind::Task, id).await.unwrap()?;
            match row.entity {
                Entity::Task(task) => Some(*task),
                _ => panic!("not a task"),
            }
        }

        async fn tasks(&self) -> Vec<Task> {
            let view = self.engine.storage.read(caller()).await.unwrap();
            let mut request = PageRequest::default();
            let mut tasks = Vec::new();
            loop {
                let page = view
                    .list(
                        &Filter::Tasks {
                            status: None,
                            goal: None,
                        },
                        &request,
                    )
                    .await
                    .unwrap();
                tasks.extend(page.items.into_iter().filter_map(|row| match row.entity {
                    Entity::Task(task) => Some(*task),
                    _ => None,
                }));
                let Some(next) = page.next_cursor else {
                    return tasks;
                };
                request.cursor = Some(next);
            }
        }

        async fn runs(&self, task: &str) -> usize {
            let view = self.engine.storage.read(caller()).await.unwrap();
            view.list(
                &Filter::Runs {
                    task: Some(task.into()),
                    agent: None,
                    finished_since: None,
                },
                &PageRequest::default(),
            )
            .await
            .unwrap()
            .items
            .len()
        }

        async fn submitted(&self, key: &str) -> (String, Option<String>) {
            match self.handle(submit(key)).await.as_slice() {
                [
                    Reply::Submitted {
                        worker_task_id,
                        execution_session,
                        ..
                    },
                ] => (worker_task_id.clone(), execution_session.clone()),
                replies => panic!("{replies:?}"),
            }
        }

        async fn finished(&self) -> (String, RemoteOutcome) {
            match self.updates().await.as_slice() {
                [Reply::Finished { exec_key, outcome }] => (exec_key.clone(), outcome.clone()),
                replies => panic!("{replies:?}"),
            }
        }
    }

    #[tokio::test]
    async fn launch_round_starts_admitted_mirror_and_local_task_only() {
        struct Ample;
        #[async_trait::async_trait]
        impl DiskProbe for Ample {
            async fn space(&self, _: &Path) -> io::Result<FilesystemSpace> {
                Ok(FilesystemSpace {
                    available_bytes: 8 * 1024 * 1024 * 1024,
                    total_bytes: 16 * 1024 * 1024 * 1024,
                })
            }
        }

        let fixture = Fixture::new(ApprovalPolicy::Auto).await;
        let (departed, _) = fixture.submitted("departed").await;
        let previous = fixture.current();
        let active = controller_id("controller-2");
        fixture
            .engine
            .facade
            .connected(&active)
            .await
            .expect("admit the active controller");
        fixture
            .engine
            .facade
            .disconnected(&previous)
            .await
            .expect("the old controller disconnects after takeover");
        let replies = fixture
            .handle_from(&active, submit("active"))
            .await
            .expect("active controller submits");
        let [Reply::Submitted { worker_task_id, .. }] = replies.as_slice() else {
            panic!("expected the active mirror: {replies:?}");
        };
        create(
            &fixture.engine,
            mirror("tsk_foreign", "never-admitted", "foreign"),
        )
        .await;
        seed_agent(&fixture.engine, "local-agent", ApprovalPolicy::Auto).await;
        let mut local = orch_core::test_support::make_task();
        local.id = "tsk_ordinary".into();
        local.assignee = Some("local-agent".into());
        create(&fixture.engine, local).await;

        let Fixture { _root, engine, .. } = fixture;
        let runtime = NativeRuntime::over(engine);
        let controls = Arc::new(crate::joined_controls::Controls::new(
            std::time::Instant::now,
        ));
        runtime
            .serve_dispatch(controls.clone(), false, Some(true), None)
            .await
            .expect("serve the launch switch");
        runtime
            .install_launches(Arc::new(Ample))
            .expect("install the planner");
        controls.step(|book, seen| book.activate(seen));
        let handle = runtime.joined_request_handle();
        let ticket = handle
            .open_launch(caller(), LaunchKind::Owner)
            .await
            .expect("open a round");
        let round = handle
            .launch_round(&ticket, Round::Tick)
            .await
            .expect("plan a round while the controller is admitted");
        assert_eq!(round.ended_by, None);
        let mut launched: Vec<_> = round
            .launched
            .iter()
            .map(|entry| entry.task.as_str())
            .collect();
        launched.sort();
        let mut expected = [worker_task_id.as_str(), "tsk_ordinary"];
        expected.sort();
        assert_eq!(launched, expected);

        let view = runtime
            .inner
            .storage
            .read(caller())
            .await
            .expect("read tasks");
        for id in [departed.as_str(), "tsk_foreign"] {
            let record = view
                .get(EntityKind::Task, id)
                .await
                .expect("read the unstarted mirror")
                .expect("the mirror remains in storage");
            let Entity::Task(task) = record.entity else {
                panic!("expected a task");
            };
            assert_eq!(task.status, TaskStatus::Todo, "{id}");
            assert_eq!(task.attempts, 0, "{id}");
        }
        drop((ticket, view));
        assert_eq!(runtime.shutdown().await.failed, 0);
    }

    #[tokio::test]
    async fn inbound_submit_binds_one_durable_mirror_per_execution_key() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (id, session) = f.submitted("exec-1").await;
        // The session is the one shape the listener admits back as a challenge:
        // this owner's identity, then a nonce the listener admits back: 32..=128
        // bytes of the URL-safe alphabet.
        let session = session.expect("execution authority was negotiated");
        let (instance, nonce) = session.split_once(':').expect("instance:nonce");
        assert!(!instance.is_empty() && instance.len() <= 128);
        assert!(
            (32..=128).contains(&nonce.len())
                && nonce
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        );
        let stored = f.task(&id).await.expect("the mirror is durable");
        assert_eq!(stored.status, TaskStatus::Todo);
        assert_eq!(stored.assignee.as_deref(), Some("inbound-agent"));
        assert_eq!(stored.max_attempts, 1);
        assert_eq!(stored.priority, 2);
        assert_eq!(stored.title, "Inbound title");
        // A mirror's prompt is the controller's own text.
        assert_eq!(stored.description, "  do the thing  ");
        for label in [
            "remote-ctl:controller-1",
            "exec:exec-1",
            "remote-from:owner",
            "remote:controller",
        ] {
            assert!(stored.labels.iter().any(|l| l == label), "{label}");
        }
        assert!(
            stored
                .labels
                .iter()
                .any(|l| l == &format!("remote-session:{session}"))
        );
        assert!(!stored.awaits_approval());
        // The same key replays the same mirror and session; nothing is created
        // twice and no authority is minted for it again.
        let (again, same) = f.submitted("exec-1").await;
        assert_eq!(again, id);
        assert_eq!(same.as_deref(), Some(session.as_str()));
        assert_eq!(f.tasks().await.len(), 1);
    }

    #[tokio::test]
    async fn inbound_execution_keys_are_scoped_to_their_controller() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        // A mirror another controller left on this worker.
        create(&f.engine, mirror("tsk_other01", "controller-2", "shared")).await;
        assert!(matches!(
            f.handle(submit("shared")).await.as_slice(),
            [Reply::Refused { exec_key, reason }] if exec_key == "shared"
                && reason == "execution key belongs to a different controller"
        ));
        // It is not this controller's to observe or replay.
        assert!(matches!(
            f.handle(Request::Sync {
                active: vec!["shared".into()]
            })
            .await
            .as_slice(),
            [Reply::State { exec_key, state, worker_task_id: None, reason: None, .. }]
                if exec_key == "shared" && state == "unknown"
        ));
        assert!(matches!(
            f.handle(Request::Attach {
                exec_key: "shared".into(),
                after_seq: 0,
                challenge: None
            })
            .await
            .as_slice(),
            [Reply::Gap { exec_key }] if exec_key == "shared"
        ));
        // A key this controller does not own is cancelled as far as it is
        // concerned, and the other controller's mirror is left alone.
        assert!(matches!(
            f.handle(Request::Cancel {
                exec_key: "shared".into()
            })
            .await
            .as_slice(),
            [Reply::CancelAck { exec_key }] if exec_key == "shared"
        ));
        assert_eq!(
            f.task("tsk_other01").await.unwrap().status,
            TaskStatus::Todo
        );
        assert_eq!(f.tasks().await.len(), 1);
    }

    #[tokio::test]
    async fn inbound_submit_refuses_what_cannot_run_here_without_writing() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        seed_agent(&f.engine, "disabled-agent", ApprovalPolicy::Auto).await;
        seed_agent(&f.engine, "remote-agent", ApprovalPolicy::Auto).await;
        change_agent(&f.engine, "disabled-agent", |agent| {
            agent.status = AgentStatus::Disabled;
        })
        .await;
        change_agent(&f.engine, "remote-agent", |agent| {
            agent.remote = Some(RemoteRef {
                alias: "elsewhere".into(),
                online: true,
            });
        })
        .await;
        let refused = "invalid submit or unknown/disabled local agent";
        for (index, request) in [
            submit_with("key-0", "missing", "owner", "title", None),
            submit_with("key-1", "disabled-agent", "owner", "title", None),
            submit_with("key-2", "remote-agent", "owner", "title", None),
            submit_with("key-3", "agent@worker", "owner", "title", None),
            submit_with("key-4", "inbound-agent", "", "title", None),
            submit_with("key-5", "inbound-agent", "a@b", "title", None),
            submit_with("key-6", "inbound-agent", "owner", "   ", None),
            submit_with(
                "key-7",
                "inbound-agent",
                "owner",
                "title",
                Some("goal-missing"),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let expected = format!("key-{index}");
            assert!(
                matches!(
                    f.handle(request).await.as_slice(),
                    [Reply::Refused { exec_key, reason }] if *exec_key == expected && reason == refused
                ),
                "case {index}"
            );
        }
        assert!(f.tasks().await.is_empty());
    }

    #[tokio::test]
    async fn inbound_mirror_of_a_non_auto_agent_waits_for_the_owner() {
        let f = Fixture::new(ApprovalPolicy::Suggest).await;
        let (id, _) = f.submitted("held-1").await;
        assert!(f.task(&id).await.unwrap().awaits_approval());
        // No child and no execution record: the lifecycle refuses it too.
        let completion = dispatch(&f.engine, &id, "held").await;
        assert_eq!(completion.block_kind(), Some("unavailable"));
        assert_eq!(f.runs(&id).await, 0);
        // The controller is told why, by the name of the command to run.
        assert!(matches!(
            f.updates().await.as_slice(),
            [Reply::State { state, reason: Some(reason), .. }]
                if state == "queued"
                    && reason.starts_with("awaiting approval:")
                    && reason.contains(&format!("orch task approve {id}"))
        ));
    }

    #[tokio::test]
    async fn inbound_mirror_dispatches_only_while_its_controller_is_admitted() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        // A mirror waiting on an unfinished dependency: a dispatch that passes
        // every gate stops there, before any child can exist.
        let mut unfinished = orch_core::test_support::make_task();
        unfinished.id = "tsk_unfin01".into();
        create(&f.engine, unfinished).await;
        let mut gate = mirror("tsk_gate01", "controller-1", "gate-1");
        gate.depends_on = vec!["tsk_unfin01".into()];
        create(&f.engine, gate).await;
        assert_eq!(
            dispatch(&f.engine, "tsk_gate01", "admitted")
                .await
                .block_kind(),
            Some("dependency")
        );
        let first = f.current();
        // A revoked session loses eligibility at once.
        first.admission.revoke();
        assert_eq!(
            dispatch(&f.engine, "tsk_gate01", "revoked")
                .await
                .block_kind(),
            Some("remote")
        );
        assert!(f.updates_from(&first).await.is_err());
        // So does a disconnected one, and nothing more of it is served.
        f.engine.facade.disconnected(&first).await.unwrap();
        assert_eq!(
            dispatch(&f.engine, "tsk_gate01", "disconnected")
                .await
                .block_kind(),
            Some("remote")
        );
        assert!(f.handle_from(&first, submit("too-late")).await.is_err());
        // A capability that was never admitted is open, and still refuses.
        let stranger = controller_id("controller-2");
        assert!(f.handle_from(&stranger, submit("stranger")).await.is_err());
        assert_eq!(
            dispatch(&f.engine, "tsk_gate01", "unadmitted")
                .await
                .block_kind(),
            Some("remote")
        );
        assert!(f.tasks().await.len() == 2);
        // A later session of the same controller regains it.
        f.reconnect().await;
        assert_eq!(
            dispatch(&f.engine, "tsk_gate01", "readmitted")
                .await
                .block_kind(),
            Some("dependency")
        );
        // The earlier object has the same identity, and is no longer served.
        assert!(!first.admission.is_open());
        assert!(f.handle_from(&first, submit("stale")).await.is_err());
        assert!(f.updates_from(&first).await.is_err());
        assert!(f.handle_from(&stranger, submit("stranger")).await.is_err());
        assert_eq!(f.tasks().await.len(), 2);
        assert_eq!(f.runs("tsk_gate01").await, 0);
        // A fresh capability with the admitted identity is open, and is still
        // not that session.
        let fresh = controller_id("controller-1");
        assert!(fresh.admission.is_open());
        assert!(f.handle_from(&fresh, submit("fresh")).await.is_err());
        assert_eq!(
            dispatch(&f.engine, "tsk_gate01", "fresh")
                .await
                .block_kind(),
            Some("dependency")
        );
        // Neither it nor the earlier object departs the admitted session: only
        // the session's own capability does.
        for stale in [&fresh, &first] {
            f.engine.facade.disconnected(stale).await.unwrap();
            assert_eq!(
                dispatch(&f.engine, "tsk_gate01", "departed")
                    .await
                    .block_kind(),
                Some("dependency")
            );
            assert!(f.updates_from(&f.current()).await.is_ok());
        }
        assert_eq!(f.tasks().await.len(), 2);
    }

    #[tokio::test]
    async fn inbound_mirror_runs_natively_and_reports_its_outcome_until_acknowledged() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (id, _) = f.submitted("run-1").await;
        let completion = dispatch(&f.engine, &id, "run").await;
        assert!(!completion.failed(), "{completion:?}");
        assert!(!completion.blocked(), "{completion:?}");
        assert_eq!(f.engine.lifecycle.drain().await.failed(), 0);
        assert!(matches!(
            f.task(&id).await.unwrap().status,
            TaskStatus::Done | TaskStatus::Review
        ));
        // The outcome is delivered until the controller acknowledges it.
        let (exec_key, outcome) = f.finished().await;
        assert_eq!(exec_key, "run-1");
        assert!(
            matches!(outcome, RemoteOutcome::Succeeded { .. }),
            "{outcome:?}"
        );
        assert!(f.updates().await.is_empty());
        // A new session of the same controller has not been told, so it is.
        f.reconnect().await;
        assert!(matches!(
            f.updates().await.as_slice(),
            [Reply::Finished { .. }]
        ));
        f.handle(Request::FinishedAck {
            exec_key: "run-1".into(),
        })
        .await;
        assert!(
            f.task(&id)
                .await
                .unwrap()
                .labels
                .iter()
                .any(|l| l == "remote-finished-ack")
        );
        f.reconnect().await;
        assert!(f.updates().await.is_empty());
        // The final events are durable and replay from the requested sequence.
        let replies = f
            .handle(Request::Attach {
                exec_key: "run-1".into(),
                after_seq: 0,
                challenge: None,
            })
            .await;
        assert!(
            replies
                .iter()
                .any(|reply| matches!(reply, Reply::Event { seq: 1, .. }))
        );
        assert!(matches!(replies.last(), Some(Reply::Gap { .. })));
        // A terminal mirror is cancelled as far as the controller is concerned.
        assert!(matches!(
            f.handle(Request::Cancel {
                exec_key: "run-1".into()
            })
            .await
            .as_slice(),
            [Reply::CancelAck { .. }]
        ));
    }

    #[tokio::test]
    async fn inbound_sync_cancels_the_mirrors_a_controller_stopped_tracking() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (kept, _) = f.submitted("keep-1").await;
        let (dropped, _) = f.submitted("drop-1").await;
        // The reply is one view; the swept mirror's outcome follows it, as it
        // would on any later tick. A repeated key is answered once.
        let replies = f
            .handle(Request::Sync {
                active: vec!["keep-1".into(), "keep-1".into()],
            })
            .await;
        let [queued, again, finished] = replies.as_slice() else {
            panic!("{replies:?}")
        };
        for reply in [queued, again] {
            assert!(
                matches!(reply, Reply::State { exec_key, state, .. } if exec_key == "keep-1" && state == "queued"),
                "{reply:?}"
            );
        }
        assert!(
            matches!(
                finished,
                Reply::Finished {
                    exec_key,
                    outcome: RemoteOutcome::Cancelled { reason },
                } if exec_key == "drop-1" && reason.starts_with("orphaned remote mirror:")
            ),
            "{finished:?}"
        );
        assert_eq!(f.task(&kept).await.unwrap().status, TaskStatus::Todo);
        let cancelled = f.task(&dropped).await.unwrap();
        assert_eq!(cancelled.status, TaskStatus::Cancelled);
        assert_eq!(
            cancelled.feedback.as_deref(),
            Some(
                "orphaned remote mirror: controller controller-1 no longer tracks execution drop-1"
            )
        );
        // It was never asked to be acknowledged, so nothing is sent again.
        assert!(f.updates().await.is_empty());
    }

    #[tokio::test]
    async fn inbound_cancel_is_acknowledged_once_applied_and_repeats_harmlessly() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (id, _) = f.submitted("cancel-1").await;
        for key in ["cancel-1", "cancel-1", "never-submitted"] {
            assert!(matches!(
                f.handle(Request::Cancel {
                    exec_key: key.into()
                })
                .await
                .as_slice(),
                [Reply::CancelAck { exec_key }] if exec_key == key
            ));
        }
        let cancelled = f.task(&id).await.unwrap();
        assert_eq!(cancelled.status, TaskStatus::Cancelled);
        assert_eq!(
            cancelled.feedback.as_deref(),
            Some("cancelled by controller controller")
        );
        let (exec_key, outcome) = f.finished().await;
        assert_eq!(exec_key, "cancel-1");
        assert!(matches!(
            outcome,
            RemoteOutcome::Cancelled { reason } if reason == "cancelled by controller controller"
        ));
    }

    #[tokio::test]
    async fn inbound_cancel_of_a_finished_mirror_takes_its_ordinary_transition() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        seed_executed(
            &f.engine,
            "inbound-agent",
            "tsk_done01",
            "done-1",
            TaskStatus::Done,
            RunStatus::Succeeded,
            None,
            None,
        )
        .await;
        seed_executed(
            &f.engine,
            "stale-agent",
            "tsk_review1",
            "review-1",
            TaskStatus::Review,
            RunStatus::Succeeded,
            None,
            None,
        )
        .await;
        // A terminal mirror is cancelled as far as the controller is concerned,
        // and is not touched.
        assert!(matches!(
            f.handle(Request::Cancel {
                exec_key: "done-1".into()
            })
            .await
            .as_slice(),
            [Reply::CancelAck { .. }]
        ));
        let done = f.task("tsk_done01").await.unwrap();
        assert_eq!(done.status, TaskStatus::Done);
        assert_eq!(done.feedback, None);
        // One still awaiting the owner's review takes the transition the domain
        // allows, with the reason on the task.
        assert!(matches!(
            f.handle(Request::Cancel {
                exec_key: "review-1".into()
            })
            .await
            .as_slice(),
            [Reply::CancelAck { .. }]
        ));
        let review = f.task("tsk_review1").await.unwrap();
        assert_eq!(review.status, TaskStatus::Cancelled);
        assert_eq!(
            review.feedback.as_deref(),
            Some("cancelled by controller controller")
        );
        // Neither leaves the controller a key to retry: both outcomes are
        // delivered once and no acknowledgement is repeated.
        let replies = f.updates().await;
        for (exec_key, cancelled) in [("done-1", false), ("review-1", true)] {
            assert!(
                replies.iter().any(|reply| matches!(
                    reply,
                    Reply::Finished { exec_key: key, outcome }
                        if key == exec_key
                            && matches!(outcome, RemoteOutcome::Cancelled { .. }) == cancelled
                )),
                "{replies:?}"
            );
        }
        assert!(
            !replies
                .iter()
                .any(|reply| matches!(reply, Reply::CancelAck { .. }))
        );
    }

    #[tokio::test]
    async fn inbound_attach_replays_durable_events_after_the_requested_sequence() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        seed_executed(
            &f.engine,
            "inbound-agent",
            "tsk_repla01",
            "replay-1",
            TaskStatus::Done,
            RunStatus::Succeeded,
            None,
            None,
        )
        .await;
        for (after, expected) in [
            (0, vec![(1, "line one"), (2, "line two")]),
            (1, vec![(2, "line two")]),
            (2, vec![]),
            (9, vec![]),
        ] {
            let replies = f
                .handle(Request::Attach {
                    exec_key: "replay-1".into(),
                    after_seq: after,
                    challenge: None,
                })
                .await;
            let replayed: Vec<(u64, &str)> = replies
                .iter()
                .filter_map(|reply| match reply {
                    Reply::Event { seq, event, .. } => Some((*seq, event.data.as_str()?)),
                    _ => None,
                })
                .collect();
            assert_eq!(replayed, expected, "after {after}");
            assert!(
                matches!(replies.last(), Some(Reply::Gap { exec_key }) if exec_key == "replay-1")
            );
        }
        // A finished execution confirms no observation, whatever is offered.
        let challenge = PeerObservation {
            session: "worker:obs_aaaaaaaaaobs_bbbbbbbbbobs_cccccccccobs_dddddddddobs_eeeeeeeeobs_ffffffff".into(),
            nonce: "obs_nonce".into(),
        };
        let replies = f
            .handle(Request::Attach {
                exec_key: "replay-1".into(),
                after_seq: 0,
                challenge: Some(challenge),
            })
            .await;
        // It is told as its outcome, with no state that claims to be finished.
        assert!(matches!(
            replies.as_slice(),
            [
                _,
                _,
                Reply::Gap { .. },
                Reply::Finished {
                    exec_key,
                    outcome: RemoteOutcome::Succeeded { .. },
                }
            ] if exec_key == "replay-1"
        ));
    }

    #[tokio::test]
    async fn inbound_terminal_attach_waits_for_the_first_replay_to_drain() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let key = "proof-1";
        let mirror = "tsk_proof01";
        let session = format!("worker:{}", "s".repeat(32));
        seed_executed(
            &f.engine,
            "inbound-agent",
            mirror,
            key,
            TaskStatus::Done,
            RunStatus::Succeeded,
            None,
            None,
        )
        .await;
        let session_label = format!("remote-session:{session}");
        change_task(&f.engine, mirror, move |task| {
            task.labels.push(session_label);
        })
        .await;
        f.engine
            .facade
            .set_replay_budget(crate::peer_facade::inbound::ReplayBudget::for_test(
                1,
                1 << 20,
                1 << 20,
            ));
        let challenge = PeerObservation {
            session,
            nonce: "n".repeat(32),
        };
        let attach = |after_seq| Request::Attach {
            exec_key: key.into(),
            after_seq,
            challenge: Some(challenge.clone()),
        };
        let first = f.handle(attach(0)).await;
        assert!(
            matches!(first.as_slice(), [
            Reply::Event { seq: 1, .. }, Reply::Gap { .. },
            Reply::State { state, observation: None, .. }
        ] if state == "unknown"),
            "{first:?}"
        );
        let second = f.handle(attach(1)).await;
        assert!(
            matches!(second.as_slice(), [
            Reply::Event { seq: 2, .. }, Reply::Gap { .. },
            Reply::ObservedFinished {
                observation: echo, worker_task_id, outcome: RemoteOutcome::Succeeded { .. }, ..
            }
        ] if echo.session == challenge.session
            && echo.nonce == challenge.nonce && worker_task_id == mirror),
            "{second:?}"
        );
    }

    #[tokio::test]
    async fn inbound_finished_is_only_ever_told_as_its_outcome() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        seed_executed(
            &f.engine,
            "inbound-agent",
            "tsk_told01",
            "told-1",
            TaskStatus::Done,
            RunStatus::Succeeded,
            None,
            None,
        )
        .await;
        // The listener renders a state as a sync item that has no outcome, and
        // a controller refuses a finished item without one. So a finished
        // mirror is told as its outcome, in every kind of answer.
        let challenge = PeerObservation {
            session: "worker:obs_nonce".into(),
            nonce: "obs_nonce".into(),
        };
        let sync = f
            .handle(Request::Sync {
                active: vec!["told-1".into()],
            })
            .await;
        // A sync says it once: the outcome, and not then again as an update.
        assert_eq!(
            sync.iter()
                .filter(|reply| matches!(reply, Reply::Finished { .. }))
                .count(),
            1,
            "{sync:?}"
        );
        let told = [
            sync,
            f.updates().await,
            f.handle(Request::Attach {
                exec_key: "told-1".into(),
                after_seq: 0,
                challenge: Some(challenge),
            })
            .await,
        ]
        .concat();
        let bare = told
            .iter()
            .filter(|reply| matches!(reply, Reply::State { state, .. } if state == "finished"))
            .count();
        assert_eq!(bare, 0, "{told:?}");
        assert!(
            told.iter().any(|reply| matches!(
                reply,
                Reply::Finished {
                    exec_key,
                    outcome: RemoteOutcome::Succeeded { .. }
                } if exec_key == "told-1"
            )),
            "{told:?}"
        );
    }

    /// A finished mirror with `count` durable events, each `bytes` of payload.
    async fn seed_history(engine: &Inactive, key: &str, count: u64, bytes: usize) {
        let mut task = mirror(&format!("tsk_{key}"), "controller-1", key);
        task.status = TaskStatus::Done;
        task.attempts = 1;
        let mut record = orch_core::test_support::make_run();
        record.id = format!("run_{key}");
        record.task_id = task.id.clone();
        record.agent_id = "history-agent".into();
        record.status = RunStatus::Succeeded;
        let run = record.id.clone();
        let id = task.id.clone();
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.create(Entity::Task(Box::new(task)))?;
                u.create(Entity::Run(Box::new(record)))?;
                let ClaimOutcome::Granted(held) = u.claim_lease(
                    &NewLease {
                        task: id,
                        agent: "history-agent".into(),
                        run: run.clone(),
                    },
                    now_ms(),
                )?
                else {
                    panic!("synthetic lease")
                };
                for first in (1..=count).step_by(100) {
                    let rows: Vec<_> = (first..=(first + 99).min(count))
                        .map(|seq| SequencedEvent {
                            seq,
                            event: RunEvent {
                                timestamp: "synthetic".into(),
                                event_type: RunEventType::AgentOutput,
                                data: serde_json::json!("x".repeat(bytes)),
                            },
                        })
                        .collect();
                    u.append_events(&run, &held.lineage, held.epoch, &rows)?;
                }
                u.release_lease(&held.task, &held.lineage, held.epoch)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// The sequences of one attach's events, after checking it ended with its
    /// gap and carried nothing else.
    fn replayed(replies: &[Reply]) -> (Vec<u64>, usize) {
        assert!(
            matches!(replies.last(), Some(Reply::Gap { .. })),
            "{replies:?}"
        );
        replies
            .iter()
            .filter_map(|reply| match reply {
                Reply::Event { seq, event, .. } => {
                    Some((*seq, event.data.as_str().map_or(0, str::len)))
                }
                _ => None,
            })
            .fold((Vec::new(), 0), |(mut seqs, bytes), (seq, size)| {
                seqs.push(seq);
                (seqs, bytes + size)
            })
    }

    async fn attach_after(f: &Fixture, key: &str, after_seq: u64) -> Vec<Reply> {
        f.handle(Request::Attach {
            exec_key: key.into(),
            after_seq,
            challenge: None,
        })
        .await
    }

    #[tokio::test]
    async fn inbound_attach_replays_a_long_history_one_budget_at_a_time() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        seed_history(&f.engine, "history-1", 2_500, 100).await;
        let mut after = 0;
        let mut seen = Vec::new();
        // The reference ring's event count per attach, in order, and then
        // nothing: each answer ends with its gap and continues from the last
        // sequence it gave.
        for expected in [1_000, 1_000, 500] {
            let (seqs, _) = replayed(&attach_after(&f, "history-1", after).await);
            assert_eq!(seqs.len(), expected);
            assert_eq!(seqs.first(), Some(&(after + 1)));
            assert_eq!(seqs.last(), Some(&(after + expected as u64)));
            after += expected as u64;
            seen.extend(seqs);
        }
        assert_eq!(seen, (1..=2_500).collect::<Vec<_>>());
        assert_eq!(
            attach_after(&f, "history-1", after).await.len(),
            1,
            "a gap alone"
        );
    }

    #[tokio::test]
    async fn inbound_attach_replays_a_heavy_history_within_its_byte_budget() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        seed_history(&f.engine, "heavy-1", 300, 8_192).await;
        let mut after = 0;
        let mut attaches = 0;
        loop {
            let (seqs, bytes) = replayed(&attach_after(&f, "heavy-1", after).await);
            let Some(last) = seqs.last() else {
                break;
            };
            // One mebibyte of payload, and the single event that crossed it.
            assert!(
                bytes <= 1024 * 1024 + 8_192 + 2,
                "{bytes} payload bytes in one attach"
            );
            assert_eq!(seqs.first(), Some(&(after + 1)));
            after = *last;
            attaches += 1;
        }
        assert_eq!(after, 300, "the whole history, in order, nothing dropped");
        assert!(attaches >= 3, "{attaches} attaches");
    }

    /// The state a challenged `Attach` answers for this controller's
    /// execution `key`, without its gap and events.
    async fn state_of(f: &Fixture, key: &str, offered: &str) -> Reply {
        let challenge = PeerObservation {
            session: offered.into(),
            nonce: "obs_nonce".into(),
        };
        let replies = f
            .handle(Request::Attach {
                exec_key: key.into(),
                after_seq: 0,
                challenge: Some(challenge),
            })
            .await;
        replies
            .into_iter()
            .rfind(|reply| !matches!(reply, Reply::Gap { .. } | Reply::Event { .. }))
            .expect("a challenged attach answers with the execution's state")
    }

    /// A running execution the lifecycle does not supervise: running, and
    /// observed by nobody.
    fn unobserved(reply: &Reply) -> bool {
        matches!(
            reply,
            Reply::State {
                state,
                observation: None,
                ..
            } if state == "running"
        )
    }

    /// Whether a challenged `Attach` offering `offered` confirmed live
    /// supervision of this controller's execution `key`.
    async fn observed(f: &Fixture, key: &str, offered: &str) -> bool {
        matches!(
            state_of(f, key, offered).await,
            Reply::State {
                state,
                observation: Some(_),
                ..
            } if state == "running"
        )
    }

    #[tokio::test]
    async fn inbound_prior_lease_and_session_never_confirm_supervision() {
        let (root, data) = Fixture::project();
        // What a previous daemon left behind: a running mirror with its run,
        // the authority session on the task and a lease that has not expired,
        // all written before this owner exists. No child is launched.
        let session = "prior-worker:obs_aaaaaaaaaobs_bbbbbbbbbobs_cccccccccobs_dddddddddobs_eeeeeeeeobs_ffffffff";
        {
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            let mut task = mirror("tsk_prior01", "controller-1", "prior-1");
            task.status = TaskStatus::InProgress;
            task.attempts = 1;
            task.labels.push(format!("remote-session:{session}"));
            let mut record = orch_core::test_support::make_run();
            record.id = "run_prior-1".into();
            record.task_id = "tsk_prior01".into();
            record.agent_id = "prior-agent".into();
            record.status = RunStatus::Running;
            let now = now_ms();
            storage
                .transaction(caller(), Lane::Entities, move |u| {
                    u.create(Entity::Task(Box::new(task)))?;
                    u.create(Entity::Run(Box::new(record)))?;
                    assert!(matches!(
                        u.claim_lease(
                            &NewLease {
                                task: "tsk_prior01".into(),
                                agent: "prior-agent".into(),
                                run: "run_prior-1".into(),
                            },
                            now,
                        )?,
                        ClaimOutcome::Granted(_)
                    ));
                    Ok(())
                })
                .await
                .unwrap();
        }
        let f = Fixture::over(root, data, ApprovalPolicy::Auto).await;
        // The rows still read as a live execution. That is all they are.
        assert!(unobserved(&state_of(&f, "prior-1", session).await));
        assert!(!observed(&f, "prior-1", session).await);
    }

    #[tokio::test]
    async fn inbound_observation_needs_the_supervision_this_lifecycle_holds() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let session = "controller-worker:obs_aaaaaaaaaobs_bbbbbbbbbobs_cccccccccobs_dddddddddobs_eeeeeeeeobs_ffffffff";
        // Stored rows with no child behind them: an unexpired lease with the
        // session on the task, and an expired one.
        seed_executed(
            &f.engine,
            "live-agent",
            "tsk_live01",
            "live-1",
            TaskStatus::InProgress,
            RunStatus::Running,
            Some(session),
            Some(now_ms()),
        )
        .await;
        seed_executed(
            &f.engine,
            "stale-agent",
            "tsk_stale1",
            "stale-1",
            TaskStatus::InProgress,
            RunStatus::Running,
            Some(session),
            Some(now_ms() - 86_400_000),
        )
        .await;
        for key in ["live-1", "stale-1"] {
            assert!(
                unobserved(&state_of(&f, key, session).await),
                "{key}: a lease and a session label are rows, not a child"
            );
        }
        // The real thing, through the lifecycle's own dispatch: a mirror whose
        // child this lifecycle launches and supervises.
        change_agent(&f.engine, "inbound-agent", |agent| {
            agent.config.command = Some("printf inbound-output; exec /bin/sleep 30".into());
        })
        .await;
        let (id, execution) = f.submitted("own-1").await;
        let execution = execution.expect("execution authority was negotiated");
        assert!(
            !observed(&f, "own-1", &execution).await,
            "queued: nothing is supervised"
        );
        let job = f
            .engine
            .lifecycle
            .dispatch(crate::orchestrator::lifecycle_v2::assembly::Request {
                task: id.clone(),
                agent: "inbound-agent".into(),
                key: "synthetic-inbound-own".into(),
                explicit: false,
            })
            .await
            .unwrap();
        // While the child is live, the supervision this lifecycle holds is
        // what confirms the observation.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !observed(&f, "own-1", &execution).await {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the dispatched mirror is supervised while its child is live");
        // A saved string from another session proves nothing, even now.
        assert!(
            !observed(
                &f,
                "own-1",
                "controller-worker:someone_elses_nonce_0000000000000000000000"
            )
            .await
        );
        // A later run record on the same task is not the child being
        // supervised, even while that child is live.
        let mut decoy = orch_core::test_support::make_run();
        decoy.id = "run_decoy01".into();
        decoy.task_id = id.clone();
        decoy.agent_id = "inbound-agent".into();
        decoy.attempt = 2;
        decoy.status = RunStatus::Running;
        f.engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.create(Entity::Run(Box::new(decoy)))?;
                Ok(())
            })
            .await
            .unwrap();
        assert!(
            !observed(&f, "own-1", &execution).await,
            "the task's latest run is not the supervised child"
        );
        f.engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let row = u.get(EntityKind::Run, "run_decoy01")?.unwrap();
                u.delete(EntityKind::Run, "run_decoy01", row.revision)
            })
            .await
            .unwrap();
        assert!(
            observed(&f, "own-1", &execution).await,
            "and the live child is again"
        );
        // A cancel asked of the lifecycle ends the custody before the reaper
        // runs: the lease is still there and the child still alive.
        assert!(f.engine.lifecycle.cancel(&id).await);
        assert!(unobserved(&state_of(&f, "own-1", &execution).await));
        let completion = job.wait().await.unwrap();
        assert!(!completion.failed(), "{completion:?}");
        assert_eq!(f.engine.lifecycle.drain().await.failed(), 0);
        // The reaped child cannot confirm liveness. The settled mirror can
        // answer a challenge for its exact execution session.
        assert!(!observed(&f, "own-1", &execution).await);
        assert!(matches!(
            state_of(&f, "own-1", &execution).await,
            Reply::ObservedFinished {
                observation,
                worker_task_id,
                outcome: RemoteOutcome::Cancelled { .. },
                ..
            } if observation.session == execution && worker_task_id == id
        ));
        assert!(matches!(
            state_of(&f, "own-1", session).await,
            Reply::Finished {
                outcome: RemoteOutcome::Cancelled { .. },
                ..
            }
        ));
    }

    #[tokio::test]
    async fn inbound_shutdown_stops_admission_and_leaves_every_mirror_as_it_was() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (id, _) = f.submitted("kept-1").await;
        // The trait's phase, not the facade's message drain.
        PeerWorker::shutdown(f.engine.facade.as_ref())
            .await
            .unwrap();
        PeerWorker::shutdown(f.engine.facade.as_ref())
            .await
            .unwrap();
        let session = f.current();
        assert!(f.engine.facade.connected(&controller()).await.is_err());
        assert!(f.handle_from(&session, submit("too-late")).await.is_err());
        assert!(f.updates_from(&session).await.is_err());
        assert_eq!(
            dispatch(&f.engine, &id, "stopped").await.block_kind(),
            Some("remote")
        );
        let kept = f.task(&id).await.unwrap();
        assert_eq!(kept.status, TaskStatus::Todo);
        assert!(kept.labels.iter().all(|l| l != "remote-finished-ack"));
    }

    #[tokio::test]
    async fn dropping_the_owner_releases_its_data_lock() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        f.submitted("unreleased-1").await;
        // The project directory outlives the owner, as it does for a daemon.
        let Fixture {
            _root: root,
            engine,
            current,
        } = f;
        let path = root.path().join("data");
        // The lifecycle must not keep the inbound owner alive. If it did,
        // neither would ever be released, and with them the data lock.
        drop((engine, current));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(data) = DataDir::acquire(&path, &super::tests::holder()) {
                    break data;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("dropping the owner must release its data lock");
    }

    #[tokio::test]
    async fn inbound_shutdown_drains_a_retained_transport_cleanup_and_reports_it_again() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let failure = Error::other("the listener ended with a failure");
        let retained = Arc::new(PeerWorkerCleanup::new(tokio::spawn(async move {
            vec![PeerWorkerCleanupFailure::Operation(failure)]
        })));
        f.engine.facade.retain_transport(retained);
        // The owner's shutdown drains what it retained, without a transport.
        assert_eq!(f.engine.shutdown().await.failed(), 1);
        // A repeated shutdown reports the same typed failure.
        assert_eq!(f.engine.shutdown().await.failed(), 1);
    }

    async fn change_task(
        engine: &Inactive,
        id: &str,
        change: impl FnOnce(&mut Task) + Send + 'static,
    ) {
        let id = id.to_owned();
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let row = u.get(EntityKind::Task, &id)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    unreachable!()
                };
                change(&mut task);
                u.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// Whether the controller durably acknowledged the mirror's outcome.
    fn acknowledged(task: &Task) -> bool {
        task.labels.iter().any(|l| l == "remote-finished-ack")
    }

    /// The execution keys a list of replies tells as finished.
    fn finished_keys(replies: &[Reply]) -> Vec<String> {
        replies
            .iter()
            .filter_map(|reply| match reply {
                Reply::Finished { exec_key, .. } => Some(exec_key.clone()),
                _ => None,
            })
            .collect()
    }

    /// The execution keys a list of replies tells a bare state for.
    fn stated_keys(replies: &[Reply]) -> Vec<String> {
        replies
            .iter()
            .filter_map(|reply| match reply {
                Reply::State { exec_key, .. } => Some(exec_key.clone()),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn inbound_acknowledges_a_settled_outcome_with_or_without_a_run_and_nothing_unsettled() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        // Cancelled before it was ever dispatched: settled, and no run exists.
        let (cancelled, _) = f.submitted("cancel-1").await;
        f.handle(Request::Cancel {
            exec_key: "cancel-1".into(),
        })
        .await;
        assert_eq!(f.runs(&cancelled).await, 0);
        // Failed before an execution record was created: settled, no run.
        let mut failed = mirror("tsk_fail01", "controller-1", "failed-1");
        failed.status = TaskStatus::Failed;
        create(&f.engine, failed).await;
        // Still held by a lease, and awaiting a review result: not settled.
        seed_executed(
            &f.engine,
            "held-agent",
            "tsk_held01",
            "held-1",
            TaskStatus::InProgress,
            RunStatus::Running,
            None,
            Some(now_ms()),
        )
        .await;
        seed_executed(
            &f.engine,
            "pending-agent",
            "tsk_pend01",
            "pending-1",
            TaskStatus::Review,
            RunStatus::Succeeded,
            None,
            None,
        )
        .await;
        change_task(&f.engine, "tsk_pend01", |task| {
            task.review_criteria = Some(vec![ReviewCriterion::TestPass]);
            task.review_results = Some(vec![]);
        })
        .await;
        // Exactly what the reference worker acknowledges: an outcome it was told.
        let replies = f.updates().await;
        let mut settled = finished_keys(&replies);
        settled.sort();
        assert_eq!(settled, ["cancel-1", "failed-1"]);
        assert!(replies.iter().any(|reply| matches!(
            reply,
            Reply::Finished { exec_key, outcome: RemoteOutcome::Cancelled { .. } } if exec_key == "cancel-1"
        )));
        assert!(replies.iter().any(|reply| matches!(
            reply,
            Reply::Finished { exec_key, outcome: RemoteOutcome::Failed { error, .. } }
                if exec_key == "failed-1"
                    && error.as_str() == "Worker task failed before an execution record was created"
        )));
        let mut unsettled = stated_keys(&replies);
        unsettled.sort();
        assert_eq!(unsettled, ["held-1", "pending-1"]);
        for key in [
            "cancel-1",
            "failed-1",
            "held-1",
            "pending-1",
            "never-submitted",
        ] {
            f.handle(Request::FinishedAck {
                exec_key: key.into(),
            })
            .await;
        }
        // Only the two settled outcomes are recorded, durably.
        assert!(acknowledged(&f.task(&cancelled).await.unwrap()));
        assert!(acknowledged(&f.task("tsk_fail01").await.unwrap()));
        assert!(!acknowledged(&f.task("tsk_held01").await.unwrap()));
        assert!(!acknowledged(&f.task("tsk_pend01").await.unwrap()));
        // A new session of the same controller is not told the two settled
        // outcomes again, and is still told the two unsettled ones.
        f.reconnect().await;
        let replies = f.updates().await;
        assert!(finished_keys(&replies).is_empty(), "{replies:?}");
        let mut unsettled = stated_keys(&replies);
        unsettled.sort();
        assert_eq!(unsettled, ["held-1", "pending-1"]);
    }

    /// A retained cleanup that fails with `message` once the test releases it.
    fn retained_cleanup(
        message: &'static str,
    ) -> (
        Arc<PeerWorkerCleanup>,
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        let (release, receive) = tokio::sync::oneshot::channel();
        let (done, completed) = tokio::sync::oneshot::channel();
        (
            Arc::new(PeerWorkerCleanup::new(tokio::spawn(async move {
                receive.await.unwrap();
                let _ = done.send(());
                vec![PeerWorkerCleanupFailure::Operation(Error::other(message))]
            }))),
            release,
            completed,
        )
    }

    #[tokio::test]
    async fn inbound_shutdown_keeps_cleanup_custody_through_cancellation() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        // An early cleanup fails at once; a later one waits for the test.
        let (early_done, early) = tokio::sync::oneshot::channel();
        f.engine
            .facade
            .retain_transport(Arc::new(PeerWorkerCleanup::new(tokio::spawn(async move {
                let _ = early_done.send(());
                vec![PeerWorkerCleanupFailure::Operation(Error::other(
                    "the early failure",
                ))]
            }))));
        let (later, release, completed) = retained_cleanup("the later failure");
        f.engine.facade.retain_transport(later);
        // The first shutdown is cancelled midway, once the early cleanup has
        // been accounted and while the later one still runs.
        let cancelled = tokio::time::timeout(std::time::Duration::from_millis(30), async {
            let shutdown = f.engine.shutdown();
            tokio::pin!(shutdown);
            tokio::select! {
                biased;
                _ = &mut shutdown => panic!("the later cleanup has not run"),
                _ = early => {}
            }
            std::future::pending::<()>().await;
            unreachable!("the timeout drops this, and with it the shutdown")
        })
        .await;
        assert!(cancelled.is_err());
        release.send(()).unwrap();
        completed.await.unwrap();
        // Nothing left with it: a later shutdown accounts both, once each, and
        // says so again.
        assert_eq!(f.engine.shutdown().await.failed(), 2);
        assert_eq!(f.engine.shutdown().await.failed(), 2);
    }

    #[tokio::test]
    async fn inbound_concurrent_shutdowns_wait_for_the_same_cleanup() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (retained, release, completed) = retained_cleanup("the only failure");
        f.engine.facade.retain_transport(retained);
        let first = f.engine.shutdown();
        tokio::pin!(first);
        tokio::select! {
            biased;
            _ = &mut first => panic!("a shutdown must await the retained cleanup"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
        }
        // A second shutdown does not answer before the first one's cleanup
        // completes, and takes no share of it.
        let second = f.engine.shutdown();
        tokio::pin!(second);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), &mut second)
                .await
                .is_err(),
            "a concurrent shutdown answered early"
        );
        release.send(()).unwrap();
        completed.await.unwrap();
        // Every waiter observes the completion and the same single failure.
        assert_eq!(first.await.failed(), 1);
        assert_eq!(second.await.failed(), 1);
        assert_eq!(f.engine.shutdown().await.failed(), 1);
    }

    #[tokio::test]
    async fn inbound_fresh_capability_with_the_admitted_identity_writes_nothing() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        // The admitted session is one object with its own capability. Another
        // object of the same identity, with a capability that never was
        // admitted, is open and is still not that session.
        let stranger = controller_id("controller-1");
        assert!(stranger.admission.is_open());
        let result = f.handle_from(&stranger, submit("never-connected")).await;
        assert!(
            result.is_err(),
            "never-connected capability wrote a mirror: {result:?}"
        );
        assert!(f.updates_from(&stranger).await.is_err());
        assert!(f.tasks().await.is_empty());
        // Revoking the stranger's capability changes nothing for the admitted
        // session, which is served as before.
        stranger.admission.revoke();
        assert!(matches!(
            f.handle(submit("kept-1")).await.as_slice(),
            [Reply::Submitted { .. }]
        ));
        assert_eq!(f.tasks().await.len(), 1);
    }

    #[tokio::test]
    async fn inbound_report_cache_is_bounded_through_churn() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        // More mirrors than the owner retains reports for, written as one
        // transaction, as a controller's own submissions would accumulate.
        let churn = REPORT_BOUND + 64;
        let key = |index: usize| format!("churn-{index:05}");
        f.engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                for index in 0..churn {
                    u.create(Entity::Task(Box::new(mirror(
                        &format!("tsk_churn{index:05}"),
                        "controller-1",
                        &key(index),
                    ))))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        // Every mirror is told once; the bound holds while it happens.
        let first = f.updates().await;
        assert_eq!(stated_keys(&first).len(), churn);
        assert_eq!(f.engine.facade.reports_retained(), REPORT_BOUND);
        // The reports beyond the bound made way, so exactly those keys are
        // told again on the next tick, and a different group the tick after.
        let second = f.updates().await;
        assert_eq!(second.len(), churn - REPORT_BOUND);
        let again = stated_keys(&second);
        assert!(again.iter().all(|key| stated_keys(&first).contains(key)));
        assert_eq!(f.engine.facade.reports_retained(), REPORT_BOUND);
        let third = stated_keys(&f.updates().await);
        assert_eq!(third.len(), churn - REPORT_BOUND);
        assert!(third.iter().all(|key| !again.contains(key)));
        // A sync that still tracks every mirror starts the cache again from
        // its own answer and those mirrors: it neither grows nor forgets what
        // is suppressed.
        let replies = f
            .handle(Request::Sync {
                active: (0..churn).map(&key).collect(),
            })
            .await;
        assert!(replies.iter().any(|reply| matches!(
            reply,
            Reply::State { exec_key, state, .. } if exec_key == &key(0) && state == "queued"
        )));
        assert_eq!(f.engine.facade.reports_retained(), REPORT_BOUND);
        assert_eq!(stated_keys(&f.updates().await).len(), churn - REPORT_BOUND);
    }

    #[tokio::test]
    async fn inbound_acknowledged_and_gone_mirrors_keep_no_report() {
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (cancelled, _) = f.submitted("cancel-1").await;
        f.submitted("keep-1").await;
        let (gone, _) = f.submitted("gone-1").await;
        assert_eq!(stated_keys(&f.updates().await).len(), 3);
        assert_eq!(f.engine.facade.reports_retained(), 3);
        // An acknowledged outcome needs no report left to suppress.
        f.handle(Request::Cancel {
            exec_key: "cancel-1".into(),
        })
        .await;
        assert_eq!(finished_keys(&f.updates().await), ["cancel-1"]);
        assert!(!acknowledged(&f.task(&cancelled).await.unwrap()));
        assert_eq!(f.engine.facade.reports_retained(), 3);
        f.handle(Request::FinishedAck {
            exec_key: "cancel-1".into(),
        })
        .await;
        assert_eq!(f.engine.facade.reports_retained(), 2);
        // A mirror deleted behind the owner is forgotten by the next tick,
        // which keeps the mirrors still live and nothing else.
        f.engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let row = u.get(EntityKind::Task, &gone)?.unwrap();
                u.delete(EntityKind::Task, &gone, row.revision)
            })
            .await
            .unwrap();
        assert_eq!(f.engine.facade.reports_retained(), 2);
        assert!(f.updates().await.is_empty());
        assert_eq!(f.engine.facade.reports_retained(), 1);
        // A sync ends with the same update, so it forgets a deleted mirror
        // without a tick of its own.
        let (late, _) = f.submitted("late-1").await;
        assert_eq!(stated_keys(&f.updates().await), ["late-1"]);
        assert_eq!(f.engine.facade.reports_retained(), 2);
        f.engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let row = u.get(EntityKind::Task, &late)?.unwrap();
                u.delete(EntityKind::Task, &late, row.revision)
            })
            .await
            .unwrap();
        f.handle(Request::Sync {
            active: vec!["keep-1".into(), "missing-1".into()],
        })
        .await;
        assert_eq!(f.engine.facade.reports_retained(), 1);
        assert!(f.updates().await.is_empty());
    }

    /// The reference worker's behaviour the owner keeps: the controller's
    /// typed review criteria are carried on its mirror, the local approval
    /// policy still governs whether that mirror runs, and a local
    /// `Review` -> `Cancelled` transition after an acknowledged outcome
    /// stands, with a later sync deriving the changed outcome. Whether an
    /// acknowledged protocol result should instead be frozen is the owner's
    /// decision (E117); nothing here changes the reference behaviour.
    #[tokio::test]
    async fn inbound_mirror_carries_the_controllers_criteria_under_local_authority() {
        let criteria = vec![ReviewCriterion::TestPass, ReviewCriterion::Lint];
        let delegated = Request::Submit {
            exec_key: "criteria-1".into(),
            agent_id: "inbound-agent".into(),
            from: "owner".into(),
            prompt: "do the thing".into(),
            title: "Delegated".into(),
            priority: 2,
            review_criteria: criteria.clone(),
            goal_id: None,
            execution_authority: false,
        };
        // On an agent that needs approval, the criteria are carried and the
        // mirror still waits for this instance's owner.
        let held = Fixture::new(ApprovalPolicy::Suggest).await;
        let (id, _) = match held.handle(delegated.clone()).await.as_slice() {
            [Reply::Submitted { worker_task_id, .. }] => (worker_task_id.clone(), ()),
            replies => panic!("{replies:?}"),
        };
        let mirror = held.task(&id).await.unwrap();
        assert_eq!(mirror.review_criteria, Some(criteria.clone()));
        assert!(mirror.awaits_approval());
        assert_eq!(held.runs(&id).await, 0);
        // On an auto agent they are carried the same way.
        let f = Fixture::new(ApprovalPolicy::Auto).await;
        let (id, _) = match f.handle(delegated).await.as_slice() {
            [Reply::Submitted { worker_task_id, .. }] => (worker_task_id.clone(), ()),
            replies => panic!("{replies:?}"),
        };
        assert_eq!(f.task(&id).await.unwrap().review_criteria, Some(criteria));
        // An acknowledged outcome is acknowledged; a later local cancel of a
        // mirror awaiting review takes the domain's transition, as the
        // reference's non-strict cancel does, and no update reports it.
        seed_executed(
            &f.engine,
            "reviewed-agent",
            "tsk_rev01",
            "acked-1",
            TaskStatus::Review,
            RunStatus::Succeeded,
            None,
            None,
        )
        .await;
        let replies = f.updates().await;
        assert_eq!(finished_keys(&replies), ["acked-1"]);
        f.handle(Request::FinishedAck {
            exec_key: "acked-1".into(),
        })
        .await;
        assert!(matches!(
            f.handle(Request::Cancel {
                exec_key: "acked-1".into()
            })
            .await
            .as_slice(),
            [Reply::CancelAck { .. }]
        ));
        let review = f.task("tsk_rev01").await.unwrap();
        assert_eq!(review.status, TaskStatus::Cancelled);
        assert_eq!(
            review.feedback.as_deref(),
            Some("cancelled by controller controller")
        );
        assert!(acknowledged(&review));
        assert!(f.updates().await.is_empty());
        // A later sync derives what the mirror is now, as the reference does.
        let replies = f
            .handle(Request::Sync {
                active: vec!["criteria-1".into(), "acked-1".into()],
            })
            .await;
        assert!(replies.iter().any(|reply| matches!(
            reply,
            Reply::Finished {
                exec_key,
                outcome: RemoteOutcome::Cancelled { reason }
            } if exec_key == "acked-1" && reason.as_str() == "cancelled by controller controller"
        )));
        assert_eq!(finished_keys(&replies), ["acked-1"]);
    }

    /// One fixed check: the command a criterion is, and its arguments.
    fn check(criterion: ReviewCriterion) -> (&'static str, &'static [&'static str]) {
        match criterion {
            ReviewCriterion::TestPass => ("npm", &["test"]),
            ReviewCriterion::Typecheck => ("npx", &["tsc", "--noEmit"]),
            ReviewCriterion::Lint => ("npm", &["run", "lint"]),
        }
    }

    /// A check as its command asks for it.
    fn check_text(criterion: ReviewCriterion) -> String {
        let (command, args) = check(criterion);
        std::iter::once(command)
            .chain(args.iter().copied())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// A check's result as the fake checks give it. A failed check's output
    /// also ends with the shell adapter's exit error, where the reference
    /// worker keeps the child's own text alone.
    fn result(criterion: ReviewCriterion, passed: bool) -> ReviewResult {
        let mut output = format!(
            "fake {} {}",
            check_text(criterion),
            if passed { "ok" } else { "failed" }
        );
        if !passed {
            output.push_str("\nShell command exited with code 1");
        }
        ReviewResult {
            criterion,
            passed,
            output,
        }
    }

    /// The outcome a controller is told, reduced to what the criteria decide.
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Told {
        Succeeded(Option<Vec<ReviewResult>>),
        ReviewFailed(Vec<ReviewResult>),
        Other(String),
    }

    fn told(outcome: &RemoteOutcome) -> Told {
        match outcome {
            RemoteOutcome::Succeeded { review_results, .. } => {
                Told::Succeeded(review_results.clone())
            }
            RemoteOutcome::ReviewFailed { review_results, .. } => {
                Told::ReviewFailed(review_results.clone())
            }
            other => Told::Other(format!("{other:?}")),
        }
    }

    /// What the owner did with one controller-selected list, from the submit
    /// to the outcome. The same record as the reference worker's tests.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Observed {
        /// The criteria the mirror carries, in the order they were sent.
        carried: Option<Vec<ReviewCriterion>>,
        /// Whether the mirror waited for the owner's approval before it ran.
        held: bool,
        /// Agent runs and checks while it waited.
        while_held: (usize, usize),
        /// Agent runs of the mirror once it may run.
        launches: usize,
        /// The checks that ran, as their text and whether each ran in the
        /// owner's own project.
        checks: Vec<(String, bool)>,
        /// How the mirror completed.
        status: TaskStatus,
        /// The results kept on the mirror.
        review_results: Option<Vec<ReviewResult>>,
        /// The outcome the controller is told.
        told: Told,
    }

    impl Observed {
        /// A mirror that ran `checks` for `criteria` in the owner's project,
        /// all passed, and completed.
        fn ran(list: &[ReviewCriterion], checks: &[&str], criteria: &[ReviewCriterion]) -> Self {
            let results = criteria
                .iter()
                .map(|criterion| result(*criterion, true))
                .collect::<Vec<_>>();
            let kept = (!results.is_empty()).then(|| results.clone());
            Self {
                carried: Some(list.to_vec()),
                held: false,
                while_held: (0, 0),
                launches: 1,
                checks: checks
                    .iter()
                    .map(|text| ((*text).to_owned(), true))
                    .collect(),
                status: TaskStatus::Done,
                review_results: kept.clone(),
                told: Told::Succeeded(kept),
            }
        }

        /// The same row, held until the owner approves it and completing in
        /// `status`.
        fn row(&self, held: bool, status: TaskStatus) -> Self {
            Self {
                held,
                status,
                ..self.clone()
            }
        }
    }

    /// Fake `npm` and `npx` in the project, which is first on the children's
    /// PATH. Each appends its arguments and working directory to the
    /// project's `criteria-calls.log`, then prints a marker and fails when its
    /// command and arguments match the project's `criteria-fail` pattern. The
    /// host's own `npm` and `npx` are behind them on that PATH and are never
    /// reached.
    fn fake_checks(root: &std::path::Path) {
        use std::os::unix::fs::PermissionsExt;
        let log = root.join("criteria-calls.log").display().to_string();
        let fail = root.join("criteria-fail").display().to_string();
        for name in ["npm", "npx"] {
            let script = format!(
                "#!/bin/sh\n\
                 printf '%s %s | %s\\n' {name} \"$*\" \"$(/bin/pwd)\" >> \"{log}\"\n\
                 fail=$(/bin/cat \"{fail}\" 2>/dev/null)\n\
                 case \"{name} $*\" in $fail) printf 'fake {name} %s failed\\n' \"$*\" >&2; exit 1;; esac\n\
                 printf 'fake {name} %s ok\\n' \"$*\"\n",
            );
            let path = root.join(name);
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
    }

    /// The checks the fakes ran, as their text and whether each ran in the
    /// project.
    fn checks_ran(project: &std::path::Path) -> Vec<(String, bool)> {
        std::fs::read_to_string(project.join("criteria-calls.log"))
            .unwrap_or_default()
            .lines()
            .map(|line| {
                let (text, directory) = line.split_once(" | ").expect("a logged check");
                (text.to_owned(), std::path::Path::new(directory) == project)
            })
            .collect()
    }

    /// A controller's submission, with its own review criteria.
    fn delegated(key: &str, criteria: &[ReviewCriterion]) -> Request {
        Request::Submit {
            exec_key: key.into(),
            agent_id: "inbound-agent".into(),
            from: "owner".into(),
            prompt: "do the thing".into(),
            title: "Delegated".into(),
            priority: 2,
            review_criteria: criteria.to_vec(),
            goal_id: None,
            execution_authority: true,
        }
    }

    /// The project's pre-approval policy, as only its owner sets it.
    async fn set_preapproval(engine: &Inactive, on: bool) {
        engine
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let entry = orch_core::store::ConfigEntry {
                    key: "preapproval".into(),
                    value: on.to_string(),
                };
                match u.get(EntityKind::Config, "preapproval")? {
                    Some(row) => {
                        u.update(Entity::Config(entry), row.revision)?;
                    }
                    None => {
                        u.create(Entity::Config(entry))?;
                    }
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    /// E117 item 1, one row: the controller's `list`, with `failing` the check
    /// that fails, submitted to an agent under `policy` in a project whose
    /// pre-approval is `preapproval`. A mirror held for approval is approved,
    /// as `orch task approve` changes it, once what it did while held is
    /// recorded.
    async fn observe_list(
        list: &[ReviewCriterion],
        failing: Option<ReviewCriterion>,
        policy: ApprovalPolicy,
        preapproval: bool,
    ) -> Observed {
        let (root, data) = Fixture::project();
        fake_checks(root.path());
        // Fail closed before any dispatch: a missing fake would let a check
        // reach the host's own npm or npx.
        for name in ["npm", "npx"] {
            assert!(
                root.path().join(name).is_file(),
                "the fake {name} is not in the project"
            );
        }
        if let Some(failing) = failing {
            std::fs::write(root.path().join("criteria-fail"), check_text(failing)).unwrap();
        }
        let project = root.path().canonicalize().unwrap();
        let f = Fixture::over(root, data, policy).await;
        set_preapproval(&f.engine, preapproval).await;
        let (id, _) = match f.handle(delegated("criteria-1", list)).await.as_slice() {
            [Reply::Submitted { worker_task_id, .. }] => (worker_task_id.clone(), ()),
            replies => panic!("{replies:?}"),
        };
        let submitted = f.task(&id).await.unwrap();
        let carried = submitted.review_criteria.clone();
        let held = submitted.awaits_approval();
        let mut while_held = (0, 0);
        if held {
            // Security F4: a controller's criteria do not exempt a suggest or
            // manual agent from the owner's approval. Nothing launches.
            assert_eq!(
                dispatch(&f.engine, &id, "held").await.block_kind(),
                Some("unavailable")
            );
            assert_eq!(f.task(&id).await.unwrap().status, TaskStatus::Todo);
            let reason = format!(
                "{} run `orch task approve {id}` on this worker",
                orch_domain::AWAITING_APPROVAL_REASON
            );
            assert!(matches!(
                f.updates().await.as_slice(),
                [Reply::State { state, reason: told, .. }]
                    if state == "queued" && told.as_deref() == Some(reason.as_str())
            ));
            while_held = (f.runs(&id).await, checks_ran(&project).len());
            change_task(&f.engine, &id, |task| {
                task.labels
                    .retain(|label| label != orch_domain::AWAITING_APPROVAL_LABEL);
            })
            .await;
            let approved = f.task(&id).await.unwrap();
            assert!(!approved.awaits_approval());
            assert_eq!(approved.review_criteria, carried);
        }
        let completion = dispatch(&f.engine, &id, "ran").await;
        assert!(!completion.failed(), "{completion:?}");
        assert!(!completion.blocked(), "{completion:?}");
        assert_eq!(f.engine.lifecycle.drain().await.failed(), 0);
        let mirror = f.task(&id).await.unwrap();
        let outcome = f.updates().await.into_iter().find_map(|reply| match reply {
            Reply::Finished {
                exec_key, outcome, ..
            } if exec_key == "criteria-1" => Some(outcome),
            _ => None,
        });
        Observed {
            carried,
            held,
            while_held,
            launches: f.runs(&id).await,
            checks: checks_ran(&project),
            status: mirror.status,
            review_results: mirror.review_results,
            told: outcome
                .as_ref()
                .map(told)
                .unwrap_or(Told::Other("no Finished reply".into())),
        }
    }

    /// E117 item 1, paired with the reference worker's
    /// `mirror_for_auto_agent_runs_the_selected_criteria_subset`.
    ///
    /// A selected subset is carried as it was sent. Only those checks run,
    /// each once, in the owner's own project, and the controller is told their
    /// results. The receiver's rules decide the rest: a `suggest` or `manual`
    /// agent holds the list until its owner approves, an `auto` agent runs it
    /// at once, and a mirror whose checks pass completes whatever the
    /// project's pre-approval is.
    #[tokio::test]
    async fn inbound_mirror_for_auto_agent_runs_the_selected_criteria_subset() {
        let selected = [ReviewCriterion::TestPass, ReviewCriterion::Typecheck];
        let ran = Observed::ran(
            &selected,
            &["npx tsc --noEmit", "npm test"],
            &[ReviewCriterion::Typecheck, ReviewCriterion::TestPass],
        );
        for (policy, preapproval, held, status) in [
            (ApprovalPolicy::Auto, false, false, TaskStatus::Done),
            (ApprovalPolicy::Auto, true, false, TaskStatus::Done),
            (ApprovalPolicy::Suggest, false, true, TaskStatus::Done),
            (ApprovalPolicy::Suggest, true, true, TaskStatus::Done),
            (ApprovalPolicy::Manual, false, true, TaskStatus::Done),
            (ApprovalPolicy::Manual, true, true, TaskStatus::Done),
        ] {
            assert_eq!(
                observe_list(&selected, None, policy, preapproval).await,
                ran.row(held, status),
                "{policy:?}, preapproval {preapproval}"
            );
        }
    }

    /// E117 item 1, paired with the reference worker's
    /// `mirror_for_auto_agent_with_omitted_criteria_runs_no_check`.
    ///
    /// An omitted list is carried as the empty list it is. The owner invents
    /// no minimum check: nothing runs, no result is kept, and the controller
    /// is told the same success without results in every row. How the mirror
    /// then completes is the receiver's rule, not anything the controller
    /// selected: an `auto` agent's mirror completes only while the project's
    /// pre-approval is on, and everywhere else it stops for the owner's review.
    /// (The reference worker has no project pre-approval, and completes it.)
    #[tokio::test]
    async fn inbound_mirror_for_auto_agent_with_omitted_criteria_runs_no_check() {
        let omitted: [ReviewCriterion; 0] = [];
        let ran = Observed::ran(&omitted, &[], &[]);
        for (policy, preapproval, held, status) in [
            (ApprovalPolicy::Auto, false, false, TaskStatus::Review),
            (ApprovalPolicy::Auto, true, false, TaskStatus::Done),
            (ApprovalPolicy::Suggest, false, true, TaskStatus::Review),
            (ApprovalPolicy::Suggest, true, true, TaskStatus::Review),
            (ApprovalPolicy::Manual, false, true, TaskStatus::Review),
            (ApprovalPolicy::Manual, true, true, TaskStatus::Review),
        ] {
            assert_eq!(
                observe_list(&omitted, None, policy, preapproval).await,
                ran.row(held, status),
                "{policy:?}, preapproval {preapproval}"
            );
        }
    }

    /// E117 item 1, paired with the reference worker's
    /// `mirror_for_auto_agent_runs_each_repeated_criterion`.
    ///
    /// A repeated criterion is carried as it was sent and runs once per
    /// occurrence: nothing is deduplicated and no check is added. The staged
    /// order (typecheck, lint, tests) decides when each runs, not the order
    /// the controller listed them in.
    #[tokio::test]
    async fn inbound_mirror_for_auto_agent_runs_each_repeated_criterion() {
        let repeated = [
            ReviewCriterion::Lint,
            ReviewCriterion::TestPass,
            ReviewCriterion::Lint,
        ];
        let ran = Observed::ran(
            &repeated,
            &["npm run lint", "npm run lint", "npm test"],
            &[
                ReviewCriterion::Lint,
                ReviewCriterion::Lint,
                ReviewCriterion::TestPass,
            ],
        );
        for (policy, preapproval, held, status) in [
            (ApprovalPolicy::Auto, false, false, TaskStatus::Done),
            (ApprovalPolicy::Auto, true, false, TaskStatus::Done),
            (ApprovalPolicy::Suggest, false, true, TaskStatus::Done),
            (ApprovalPolicy::Suggest, true, true, TaskStatus::Done),
            (ApprovalPolicy::Manual, false, true, TaskStatus::Done),
            (ApprovalPolicy::Manual, true, true, TaskStatus::Done),
        ] {
            assert_eq!(
                observe_list(&repeated, None, policy, preapproval).await,
                ran.row(held, status),
                "{policy:?}, preapproval {preapproval}"
            );
        }
    }

    /// E117 item 1, paired with the reference worker's
    /// `mirror_reports_a_failed_selected_check_and_runs_no_later_check`.
    ///
    /// The outcome reports what the checks did. A selected check that fails is
    /// kept as failed, ends the list there, and is told as a review failure.
    /// Under the 2026-12-12 amendment to E117, a remote-submitted mirror
    /// with a failing check waits for the owner's review even when the
    /// agent is `auto` and the project pre-approves.
    #[tokio::test]
    async fn inbound_mirror_reports_a_failed_selected_check_and_runs_no_later_check() {
        let selected = [ReviewCriterion::TestPass, ReviewCriterion::Typecheck];
        let failed = result(ReviewCriterion::Typecheck, false);
        let failed_row = Observed {
            carried: Some(selected.to_vec()),
            held: false,
            while_held: (0, 0),
            launches: 1,
            checks: vec![("npx tsc --noEmit".into(), true)],
            status: TaskStatus::Review,
            review_results: Some(vec![failed.clone()]),
            told: Told::ReviewFailed(vec![failed]),
        };
        for (policy, preapproval, held, status) in [
            (ApprovalPolicy::Auto, false, false, TaskStatus::Review),
            (ApprovalPolicy::Auto, true, false, TaskStatus::Review),
            (ApprovalPolicy::Suggest, false, true, TaskStatus::Review),
            (ApprovalPolicy::Suggest, true, true, TaskStatus::Review),
            (ApprovalPolicy::Manual, false, true, TaskStatus::Review),
            (ApprovalPolicy::Manual, true, true, TaskStatus::Review),
        ] {
            assert_eq!(
                observe_list(
                    &selected,
                    Some(ReviewCriterion::Typecheck),
                    policy,
                    preapproval
                )
                .await,
                failed_row.row(held, status),
                "{policy:?}, preapproval {preapproval}"
            );
        }
    }

    struct NoAuthority;
    impl RemoteExecutionAuthority for NoAuthority {}

    #[tokio::test]
    async fn native_runtime_hands_a_transport_one_owner_and_hands_its_issuer_over_once() {
        let root = super::tests::fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data =
            Arc::new(DataDir::acquire(&root.path().join("data"), &super::tests::holder()).unwrap());
        let runtime = NativeRuntime::build(
            root.path().into(),
            data,
            caller(),
            super::tests::image(root.path()),
            super::tests::environment(root.path()),
            super::tests::seams(root.path()),
        )
        .await
        .unwrap();
        let owner = runtime.owner();
        assert!(Arc::ptr_eq(&owner, &runtime.owner()));
        // No stream is retained before complete discovery.
        assert!(
            runtime
                .install_transport(Arc::new(NoopRemoteBridge), Arc::new(NoAuthority), vec![],)
                .is_err()
        );
        PeerFacade::prepare(owner.as_ref()).await.unwrap();
        runtime
            .install_transport(Arc::new(NoopRemoteBridge), Arc::new(NoAuthority), vec![])
            .unwrap();
        // The transport is installed once, with the whole discovered set.
        assert!(
            runtime
                .install_transport(Arc::new(NoopRemoteBridge), Arc::new(NoAuthority), vec![],)
                .is_err()
        );
        assert!(runtime.take_issuer().is_ok());
        assert!(runtime.take_issuer().is_err());
        let shutdown = runtime.shutdown().await;
        assert_eq!(
            shutdown,
            NativeShutdown {
                completed: 0,
                failed: 0,
                restart_remaining: 0,
                workspace_outstanding: vec![],
            }
        );
    }
}

#[cfg(test)]
mod persisted_remote_tests {
    use super::*;
    use crate::orchestrator::lifecycle_v2::outbound::RemoteReads as _;
    use orch_domain::{AgentStatus, LinkState, RemoteConfig, RemoteStatus};
    use orch_infra::storage::{Paths, remote::FileRemoteStore};

    /// V2: the 1.0 lock is absent, as it always is for a joined daemon.
    #[tokio::test]
    async fn a_ready_link_is_online_without_a_project_lock() {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("state directory");
        let paths = Paths::new(root.path());
        let store = FileRemoteStore::new(paths.clone());
        let config = RemoteConfig {
            alias: "w1".into(),
            addr: "127.0.0.1:7690".into(),
            added_at: "2026-10-15T00:00:00Z".into(),
        };
        store.add(config.clone()).await.expect("register");
        let status = RemoteStatus {
            alias: "w1".into(),
            addr: config.addr.clone(),
            online: true,
            last_seen: None,
            last_error: None,
            peer_name: None,
            instance_id: Some("orch_synthetic".into()),
            os: None,
            agents: vec![orch_core::test_support::make_agent()],
            peer_version: None,
            link_state: LinkState::Online,
            next_retry_at: None,
            attempts: 0,
        };
        store.write_status(&status).await.expect("publish");
        let aliases = Arc::new(AliasTable::default());
        let reads = PersistedRemote {
            metadata: FileRemoteStore::new(paths),
            aliases: aliases.clone(),
        };
        let online = |rows: &[(orch_domain::Agent, Option<String>)]| {
            let [(agent, instance)] = rows else {
                panic!("one projected agent: {rows:?}");
            };
            assert_eq!(agent.id, "agt_test1@w1");
            assert_eq!(instance.as_deref(), Some("orch_synthetic"));
            let online = agent.remote.as_ref().expect("remote").online;
            assert_eq!(agent.status == AgentStatus::Offline, !online);
            online
        };

        // The published record alone is the offline roster.
        assert!(!online(&reads.observe().await.expect("observe")));

        let numbers = aliases.numbers();
        aliases.observe(&numbers, std::slice::from_ref(&config));
        let ticket = aliases.link_begin(&config, 0).expect("registered");
        aliases.link_ready(&ticket, &status);
        assert!(online(&reads.observe().await.expect("observe")));
        assert_eq!(
            reads.roster(1).await.expect("roster").map(|r| r.len()),
            Some(1)
        );
        assert_eq!(reads.roster(0).await.expect("roster"), None);

        aliases.link_gone(&ticket);
        assert!(!online(&reads.observe().await.expect("observe")));

        // A claim that selected this link before its status save failed is
        // refused at its last fence, and admitted again after the next save.
        let number = reads.numbers().get("w1").copied().unwrap_or(0);
        let ticket = aliases.link_begin(&config, number).expect("registered");
        aliases.link_ready(&ticket, &status);
        aliases.link_unsaved(&ticket);
        assert!(!reads.unchanged("w1", number));
        assert!(!online(&reads.observe().await.expect("observe")));
        aliases.link_ready(&ticket, &status);
        assert!(reads.unchanged("w1", number));
        assert!(online(&reads.observe().await.expect("observe")));
    }
}

/// V4 at selection: an alias removed and registered again, equal in every
/// byte, while one attempt is under way. Only its number tells.
#[cfg(test)]
mod reregistered_during_an_attempt {
    use super::{ElapsedSeam, build_with};
    use crate::{
        container::EngineSeams,
        orchestrator::lifecycle_v2::outbound::{
            Dispatched, Outbound, RemoteReads, Request,
            tests::{ALIAS, CONTROLLER, INSTANCE, Link, REMOTE, caller, full, projection},
        },
    };
    use orch_core::store::{Entity, Lane, StorageExt};
    use orch_domain::Agent;
    use std::{
        collections::BTreeMap,
        os::unix::fs::PermissionsExt,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    /// The directory never changes; the number moves at one scripted look.
    #[derive(Clone, Default)]
    struct Reads {
        /// Move before this directory read answers; 0 is never.
        at_observe: usize,
        /// Move after this many calls of `unchanged`; 0 is never.
        after_checks: usize,
        observed: Arc<AtomicUsize>,
        checked: Arc<AtomicUsize>,
        number: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl RemoteReads for Reads {
        async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>> {
            if self.observed.fetch_add(1, Ordering::SeqCst) + 1 == self.at_observe {
                self.number.fetch_add(1, Ordering::SeqCst);
            }
            Ok(vec![(projection(), Some(INSTANCE.into()))])
        }
        async fn roster(&self, _: usize) -> orch_core::Result<Option<Vec<Agent>>> {
            Ok(Some(vec![projection()]))
        }
        async fn controller_id(&self) -> orch_core::Result<String> {
            Ok(CONTROLLER.into())
        }
        fn numbers(&self) -> BTreeMap<String, u64> {
            let number = self.number.load(Ordering::SeqCst) as u64;
            BTreeMap::from([(ALIAS.into(), number)])
        }
        fn unchanged(&self, _: &str, number: u64) -> bool {
            let same = number == self.number.load(Ordering::SeqCst) as u64;
            if self.checked.fetch_add(1, Ordering::SeqCst) + 1 == self.after_checks {
                self.number.fetch_add(1, Ordering::SeqCst);
            }
            same
        }
    }

    async fn attempt(reads: Reads) -> (Dispatched, Vec<String>) {
        let root = tempfile::tempdir().expect("an invented project");
        let path = root.path();
        std::fs::create_dir(path.join(".orchestry")).expect("state directory");
        let image = path.join("unused-held-image");
        std::fs::write(&image, "#!/bin/sh\nexit 127\n").expect("image");
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).expect("mode");
        let data = orch_infra::data_dir::DataDir::acquire(
            &path.join("data"),
            &orch_infra::data_dir::Holder {
                kind: orch_infra::data_dir::LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            },
        )
        .expect("data directory");
        let owner = build_with(
            path.into(),
            Arc::new(data),
            caller(),
            image,
            orch_infra::process::EnvSnapshot {
                base: vec![("HOME".into(), path.as_os_str().into())],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(path.join("global.yml")),
                claude_prompt_directory: Some(path.join("prompts")),
                ..Default::default()
            },
            ElapsedSeam::default(),
        )
        .await
        .expect("an inactive owner");
        let link = Link::new(
            owner.storage.clone(),
            owner.peer.take_issuer().expect("the one issuer"),
        );
        owner.peer.prepare().await.expect("no earlier original");
        owner
            .peer
            .install(link.clone(), link.clone(), Vec::new())
            .expect("the scripted link");
        owner
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_a".into();
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(task))).map(|_| ())
            })
            .await
            .expect("the task");
        let outbound = Outbound::new(
            owner.storage.clone(),
            caller(),
            owner.lifecycle.clone(),
            owner.peer.clone(),
            Arc::new(reads),
            Arc::new(orch_infra::template::LiquidTemplateEngine::new()),
            Arc::new(orch_infra::skills::FileSkillLoader::new()),
            orch_domain::default_config(),
            Arc::new(orch_core::test_support::FixedClock::at(1_700_000_000_000)),
            Arc::new(orch_core::test_support::SeqIdGenerator::new()),
            Arc::new(crate::events::EventBus::new()),
        );
        let answer = outbound
            .dispatch(Request {
                task: "tsk_a".into(),
                agent: REMOTE.into(),
                key: full("reregistered"),
                explicit: false,
            })
            .await
            .expect("a decided request");
        let calls = link.calls();
        owner.shutdown().await;
        (answer, calls)
    }

    #[tokio::test]
    async fn the_old_attempt_is_refused_at_each_later_look() {
        // The passing twin: nothing moves, so the claim is made and sent.
        let (answer, calls) = attempt(Reads::default()).await;
        assert!(matches!(answer, Dispatched::Submitted { .. }), "{answer:?}");
        assert_eq!(calls.len(), 2, "a pin and a Submit: {calls:?}");

        // Moved while the prompt rendered, and after the last recheck.
        let during_render = Reads {
            at_observe: 2,
            ..Reads::default()
        };
        let before_claim = Reads {
            after_checks: 1,
            ..Reads::default()
        };
        for reads in [during_render, before_claim] {
            let (answer, calls) = attempt(reads).await;
            assert_eq!(answer, Dispatched::Blocked("unavailable"));
            assert_eq!(calls, Vec::<String>::new(), "no pin or Submit");
        }
    }
}

#[cfg(test)]
mod request_handle_peer_online {
    use super::*;
    use crate::peer_facade::PeerFacade;

    #[tokio::test]
    async fn the_handle_answers_from_the_live_links_without_a_project_lock() {
        let root = super::tests::fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).expect("state directory");
        let paths = orch_infra::storage::Paths::new(root.path());
        let files = orch_infra::storage::remote::FileRemoteStore::new(paths.clone());
        let config = orch_domain::RemoteConfig {
            alias: "invented".into(),
            addr: "127.0.0.1:7690".into(),
            added_at: "2026-01-01T00:00:00Z".into(),
        };
        files.add(config.clone()).await.expect("register a peer");
        let data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &super::tests::holder())
                .expect("data directory"),
        );
        let inner = super::build_inactive_sqlite(
            root.path().into(),
            data,
            Caller {
                project: "handle-peer-online".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            },
            super::tests::image(root.path()),
            super::tests::environment(root.path()),
            super::tests::seams(root.path()),
        )
        .await
        .expect("the joined owner builds");
        let runtime = NativeRuntime::over(inner);
        let handle = runtime.joined_request_handle();
        // The calls a link manager makes. Nothing dials and nothing is given out.
        let links = runtime.owner();
        let status = orch_domain::RemoteStatus {
            alias: config.alias.clone(),
            addr: config.addr.clone(),
            online: true,
            last_seen: None,
            last_error: None,
            peer_name: None,
            instance_id: None,
            os: None,
            agents: vec![],
            peer_version: None,
            link_state: orch_domain::LinkState::Online,
            next_retry_at: None,
            attempts: 0,
        };
        let ready = async || {
            let numbers = links.link_numbers();
            links.remotes().await.expect("read the registry");
            let number = numbers.get(&config.alias).copied().unwrap_or(0);
            let ticket = links
                .link_begin(&config, number)
                .expect("the registration is current");
            links.link_ready(&ticket, &status);
            ticket
        };

        assert!(!handle.peer_online(&config.alias), "no link yet");
        let ticket = ready().await;
        assert!(handle.peer_online(&config.alias));
        assert_eq!(handle.peer_link(&config.alias), (true, None));
        links.link_unsaved(&ticket);
        assert!(!handle.peer_online(&config.alias), "unsaved status");
        assert_eq!(
            handle.peer_link(&config.alias),
            (
                false,
                Some("Peer status could not be saved; no new work is dispatched until it is saved")
            )
        );
        links.link_ready(&ticket, &status);
        assert!(handle.peer_online(&config.alias), "saved again");
        assert_eq!(handle.peer_link(&config.alias), (true, None));
        assert!(!paths.lock_path().exists(), "no 1.0 lock stands in");
        links.link_gone(&ticket);
        assert!(!handle.peer_online(&config.alias), "the link ended");

        // Removed and added again, equal in every byte, while its link is up.
        let old = ready().await;
        files.remove(&config.alias).await.expect("remove the peer");
        links.remotes().await.expect("see the removal");
        assert!(!handle.peer_online(&config.alias), "removed");
        files.add(config.clone()).await.expect("add the peer again");
        links.remotes().await.expect("see the new entry");
        links.link_ready(&old, &status);
        assert!(!handle.peer_online(&config.alias), "an old link");

        ready().await;
        assert!(handle.peer_online(&config.alias));
        runtime.shutdown().await;
        assert!(
            !handle.peer_online(&config.alias),
            "a stopped owner has no live link"
        );
    }
}

#[cfg(test)]
mod native_facade_tests {
    use super::*;
    use crate::peer_facade::PeerFacade;
    use orch_domain::{Message, MessageChannel, MessageStatus};

    #[tokio::test]
    async fn normal_assembly_retains_message_failure_across_repeated_shutdown() {
        let root = super::tests::fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data =
            Arc::new(DataDir::acquire(&root.path().join("data"), &super::tests::holder()).unwrap());
        let engine = super::build_inactive_sqlite(
            root.path().into(),
            data,
            Caller {
                project: "native-facade-assembly".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            },
            super::tests::image(root.path()),
            super::tests::environment(root.path()),
            super::tests::seams(root.path()),
        )
        .await
        .unwrap();
        let message = Message {
            id: "msg_0000001".into(),
            channel: MessageChannel::Direct,
            from_agent_id: "cli".into(),
            to_agent_id: Some("agent@worker".into()),
            subject: "test".into(),
            body: "original".into(),
            created_at: "2025-01-01T00:00:00.000Z".into(),
            expires_at: None,
            status: MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
            reply_to: None,
        };
        engine.facade.enqueue_message(&message).await.unwrap();
        let mut conflict = message;
        conflict.body = "changed".into();
        assert!(engine.facade.enqueue_message(&conflict).await.is_err());
        let (a, b) = tokio::join!(engine.shutdown(), engine.shutdown());
        assert_eq!(a.failed(), 1);
        assert_eq!(b.failed(), 1);
        assert_eq!(engine.shutdown().await.failed(), 1);
        assert!(engine.facade.prepare().await.is_err());
    }
}

pub(crate) mod native_facade {
    //! Same-owner metadata and SQLite message phases for inactive native peers.
    //! Metadata routes links; only the held storage owner can acknowledge a write.
    #![allow(
        dead_code,
        reason = "private inactive runtime; FULL acceptance remains held"
    )]
    use crate::agent_service::project_local_capability;
    use crate::peer_facade::{
        LinkTicket, PeerController, PeerFacade, PeerStartup, PeerWorker, PeerWorkerCleanup,
        PeerWorkerCleanupFailure, PeerWorkerReply, PeerWorkerRequest, alias::AliasTable,
        runtime::PeerRuns,
    };
    use async_trait::async_trait;
    use orch_core::{
        clock::Clock,
        error::{Error, Result},
        store::{
            Caller, Entity, EntityKind, Filter, Lane, PageRequest, ReadSnapshot, Record, Storage,
            StorageExt, StoreError,
        },
    };
    use orch_domain::{Agent, Message, MessageChannel, MessageStatus, RemoteConfig, RemoteStatus};
    use orch_infra::storage::remote::{FileRemoteStore, public_snapshot, validate_snapshot};
    use std::{
        future::Future,
        sync::{Arc, Mutex},
    };

    #[derive(Debug, Clone)]
    pub(crate) enum MessagePhase {
        Done,
        AckRefused,
        Ingest(Option<String>),
    }
    pub(crate) type MessageCompletion = Arc<std::result::Result<MessagePhase, StoreError>>;
    pub(crate) type JoinedMessage =
        std::result::Result<MessageCompletion, Arc<tokio::task::JoinError>>;
    #[derive(Default)]
    struct Work {
        stopped: bool,
        tasks: tokio::task::JoinSet<MessageCompletion>,
        completed: Vec<JoinedMessage>,
    }
    /// The native owner as the peer transport sees it. One shared arc supplies
    /// both the outbound [`PeerFacade`] and the inbound [`PeerWorker`]; no
    /// constructor is public, so only the native runtime can create one.
    pub struct NativeFacade {
        storage: Arc<dyn Storage>,
        caller: Caller,
        peer: Arc<PeerRuns>,
        metadata: FileRemoteStore,
        name: String,
        clock: Arc<dyn Clock>,
        events: Arc<crate::events::EventBus>,
        inbound: Arc<crate::peer_facade::inbound::Inbound>,
        /// Which aliases have a live link; the outbound reads share it.
        aliases: Arc<AliasTable>,
        work: Mutex<Work>,
        drain: tokio::sync::Mutex<()>,
    }
    impl NativeFacade {
        pub(super) fn inbound(&self) -> &Arc<crate::peer_facade::inbound::Inbound> {
            &self.inbound
        }

        /// Whether `alias` has a live link. For display only; it authorizes nothing.
        pub(super) fn link_online(&self, alias: &str) -> bool {
            self.aliases.online(alias)
        }

        #[cfg(test)]
        pub(super) fn name(&self) -> &str {
            &self.name
        }

        /// One sample of [`Self::link_online`] and, for a connected link that
        /// is not ready, the reason. For display only.
        pub(super) fn link_shown(&self, alias: &str) -> (bool, Option<&'static str>) {
            self.aliases.shown(alias)
        }

        /// The typed failures of every transport cleanup this owner retained.
        pub(super) async fn drain_cleanup(&self) -> Vec<Arc<PeerWorkerCleanupFailure>> {
            self.inbound.drain_cleanup().await
        }

        /// A smaller replay budget, for a test that spans pages with few events.
        #[cfg(test)]
        pub(super) fn set_replay_budget(&self, budget: crate::peer_facade::inbound::ReplayBudget) {
            self.inbound.set_replay_budget(budget);
        }

        /// How many reports the admitted session retains, for a test of the bound.
        #[cfg(test)]
        pub(super) fn reports_retained(&self) -> usize {
            self.inbound.reports_retained()
        }

        #[allow(
            clippy::too_many_arguments,
            reason = "same-owner assembly injects existing services"
        )]
        pub(crate) fn new(
            storage: Arc<dyn Storage>,
            caller: Caller,
            peer: Arc<PeerRuns>,
            metadata: FileRemoteStore,
            name: String,
            clock: Arc<dyn Clock>,
            events: Arc<crate::events::EventBus>,
            inbound: Arc<crate::peer_facade::inbound::Inbound>,
            aliases: Arc<AliasTable>,
        ) -> Self {
            Self {
                storage,
                caller,
                peer,
                metadata,
                name,
                clock,
                events,
                inbound,
                aliases,
                work: Mutex::default(),
                drain: tokio::sync::Mutex::new(()),
            }
        }
        async fn phase(
            &self,
            future: impl Future<Output = std::result::Result<MessagePhase, StoreError>> + Send + 'static,
        ) -> Result<MessagePhase> {
            let (send, receive) = tokio::sync::oneshot::channel();
            {
                let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
                if work.stopped {
                    return Err(Error::other("native peer messages are stopping"));
                }
                work.tasks.spawn(async move {
                    let result = Arc::new(future.await);
                    let _ = send.send(result.clone());
                    result
                });
            }
            let result = receive
                .await
                .map_err(|_| Error::other("native peer message phase lost"))?;
            // Keep the original typed error in Work; the transport receives a safe
            // failure and cannot fabricate an acknowledgement from it.
            result
                .as_ref()
                .as_ref()
                .cloned()
                .map_err(|error| Error::other(error.to_string()))
        }
        pub(crate) async fn shutdown(&self) -> Vec<JoinedMessage> {
            let _drain = self.drain.lock().await;
            self.work.lock().unwrap_or_else(|e| e.into_inner()).stopped = true;
            std::future::poll_fn(|cx| {
                let mut work = self.work.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    match work.tasks.poll_join_next(cx) {
                        std::task::Poll::Ready(Some(result)) => {
                            work.completed.push(result.map_err(Arc::new))
                        }
                        std::task::Poll::Ready(None) => {
                            return std::task::Poll::Ready(work.completed.clone());
                        }
                        std::task::Poll::Pending => return std::task::Poll::Pending,
                    }
                }
            })
            .await
        }
    }
    // Inbound operations belong to the same-owner inbound state, which shares
    // this facade's storage, caller, clock and lifecycle.
    #[async_trait]
    impl PeerWorker for NativeFacade {
        fn retain_transport(&self, cleanup: Arc<PeerWorkerCleanup>) {
            self.inbound.retain_transport(cleanup);
        }
        async fn prepare(&self) -> Result<()> {
            // The facade owns the metadata identity; the inbound half needs it
            // before it may mint an authority session.
            self.inbound.set_instance(self.metadata.peer_id().await?);
            self.inbound.prepare().await
        }
        async fn connected(&self, controller: &PeerController) -> Result<()> {
            self.inbound.connected(controller).await
        }
        async fn disconnected(&self, controller: &PeerController) -> Result<()> {
            self.inbound.disconnected(controller).await
        }
        async fn handle(
            &self,
            controller: &PeerController,
            request: PeerWorkerRequest,
        ) -> Result<Vec<PeerWorkerReply>> {
            self.inbound.handle(controller, request).await
        }
        async fn updates(&self, controller: &PeerController) -> Result<Vec<PeerWorkerReply>> {
            self.inbound.updates(controller).await
        }
        async fn shutdown(&self) -> Result<()> {
            self.inbound.shutdown().await
        }
    }
    // A connection-selected controller name is a routing label, not a remotes/
    // filename. Preserve the existing message service's display-name contract.
    fn message_peer(peer: &str) -> Result<()> {
        if peer.is_empty() || peer.contains('@') {
            Err(Error::invalid_arguments("invalid message peer"))
        } else {
            Ok(())
        }
    }
    fn store_error(error: StoreError) -> Error {
        Error::other(error.to_string())
    }
    async fn rows(
        view: &dyn ReadSnapshot,
        filter: Filter,
    ) -> std::result::Result<Vec<Record>, StoreError> {
        let mut request = PageRequest::default();
        let mut result = vec![];
        loop {
            let page = view.list(&filter, &request).await?;
            result.extend(page.items);
            match page.next_cursor {
                Some(cursor) => request.cursor = Some(cursor),
                None => return Ok(result),
            }
        }
    }
    fn truncated(text: &str, max: usize) -> String {
        let mut units = 0;
        text.chars()
            .take_while(|ch| {
                units += ch.len_utf16();
                units <= max
            })
            .collect()
    }
    fn same_body(left: &Message, right: &Message) -> bool {
        left.id == right.id
            && left.channel == right.channel
            && left.from_agent_id == right.from_agent_id
            && left.to_agent_id == right.to_agent_id
            && left.subject == right.subject
            && left.body == right.body
            && left.team_id == right.team_id
            && left.reply_to == right.reply_to
    }
    #[async_trait]
    impl PeerFacade for NativeFacade {
        async fn prepare(&self) -> Result<PeerStartup> {
            if self.work.lock().unwrap_or_else(|e| e.into_inner()).stopped {
                return Err(Error::other("native peer messages are stopping"));
            }
            // Full recovery precedes dialing. Reading old metadata grants no process
            // authority, and a fresh store has no inherited live-health lease.
            let recovered = self
                .peer
                .prepare()
                .await
                .map_err(|e| Error::other(e.to_string()))?;
            self.metadata.list().await?;
            Ok(PeerStartup {
                instance_id: self.metadata.peer_id().await?,
                name: self.name.clone(),
                recovered,
            })
        }
        async fn lookup_reservation(
            &self,
            controller_id: &str,
            alias: &str,
            key: &str,
        ) -> Result<Option<orch_core::store::leases::restart::PeerReservationRecord>> {
            let view = self
                .storage
                .read(self.caller.clone())
                .await
                .map_err(store_error)?;
            let record = view
                .read_peer_reservation(alias, key)
                .await
                .map_err(store_error)?;
            use orch_core::store::leases::restart::{
                ExecutionIdentity, PeerDiscovery, PeerReservationState,
            };
            let run = match &record {
                Some(row) if row.reservation.controller_id != controller_id => {
                    return Err(Error::other("Peer reservation controller differs"));
                }
                Some(row) if row.state != PeerReservationState::Closed => return Ok(record),
                Some(row) => row.reservation.lease.run.as_str(),
                None => key,
            };
            if view
                .read_leases()
                .await
                .map_err(store_error)?
                .iter()
                .any(|lease| lease.run == run)
            {
                return Err(Error::other("Peer outcome still has a stored lease"));
            }
            if record.is_none()
                && view
                    .read_peer_discovery()
                    .await
                    .map_err(store_error)?
                    .iter()
                    .any(|entry| {
                        matches!(entry, PeerDiscovery::Bound(binding) if
                    matches!(&binding.evidence,
                        ExecutionIdentity::PeerV2 { alias: bound_alias, execution_key, .. }
                        | ExecutionIdentity::Peer { alias: bound_alias, execution_key, .. }
                            if bound_alias == alias && execution_key == key))
                    })
            {
                return Err(Error::other("Peer outcome still has a live binding"));
            }
            Ok(record)
        }
        fn retire_closed_reservation(
            &self,
            record: &orch_core::store::leases::restart::PeerReservationRecord,
        ) {
            if record.state == orch_core::store::leases::restart::PeerReservationState::Closed {
                self.peer.evict(&record.reservation);
            }
        }
        async fn remotes(&self) -> Result<Vec<RemoteConfig>> {
            let captured = self.aliases.numbers();
            let registry = self.metadata.list().await?;
            self.aliases.observe(&captured, &registry);
            Ok(registry)
        }
        fn link_numbers(&self) -> std::collections::BTreeMap<String, u64> {
            self.aliases.numbers()
        }
        fn link_begin(&self, expected: &RemoteConfig, number: u64) -> Option<LinkTicket> {
            self.aliases.link_begin(expected, number)
        }
        fn link_ready(&self, ticket: &LinkTicket, status: &RemoteStatus) {
            self.aliases.link_ready(ticket, status);
        }
        fn link_unsaved(&self, ticket: &LinkTicket) {
            self.aliases.link_unsaved(ticket);
        }
        fn link_gone(&self, ticket: &LinkTicket) {
            self.aliases.link_gone(ticket);
        }
        // No stop is owed yet, so no mark waits for this acknowledgement.
        fn stop_acknowledged(&self, _alias: &str, _key: &str) {}
        async fn local_agents(&self) -> Result<Vec<Agent>> {
            let view = self
                .storage
                .read(self.caller.clone())
                .await
                .map_err(store_error)?;
            let mut agents = rows(view.as_ref(), Filter::Agents)
                .await
                .map_err(store_error)?
                .into_iter()
                .filter_map(|row| {
                    if let Entity::Agent(agent) = row.entity {
                        agent.remote.is_none().then_some(*agent)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            // Derived on read, as the file store does; the rows keep what was saved.
            agents.iter_mut().for_each(project_local_capability);
            validate_snapshot(&agents)?;
            Ok(public_snapshot::project(&agents))
        }
        async fn read_status(&self, alias: &str) -> Result<Option<RemoteStatus>> {
            self.metadata.read_status(alias).await
        }
        async fn publish_status(
            &self,
            expected: &RemoteConfig,
            status: &RemoteStatus,
        ) -> Result<bool> {
            self.metadata
                .publish_registered_status(expected, status)
                .await
                .map(|outcome| outcome == orch_infra::storage::remote::Publication::Published)
        }
        fn offline(&self, alias: &str) {
            self.metadata.mark_link_offline(alias);
        }
        fn now_ms(&self) -> i64 {
            self.clock.now_ms()
        }
        fn report_error(&self, error: &str, context: &str) {
            self.events
                .emit(orch_domain::OrchestratorEvent::OrchestratorError {
                    error: error.into(),
                    context: context.into(),
                    fatal: false,
                });
        }
        async fn outbox(&self, alias: &str) -> Result<Vec<Message>> {
            message_peer(alias)?;
            let now = self.clock.now_iso();
            let snapshot = self
                .storage
                .read(self.caller.clone())
                .await
                .map_err(store_error)?;
            let pending = rows(
                snapshot.as_ref(),
                Filter::Messages {
                    recipient: None,
                    participant: None,
                },
            )
            .await
            .map_err(store_error)?;
            drop(snapshot);

            let mut expired = Vec::new();
            let mut messages = Vec::new();
            for row in pending {
                let Entity::Message(message) = row.entity else {
                    return Err(store_error(StoreError::Unrepresentable));
                };
                // Other links can poll while this link holds received Acks.
                // Only the recipient link may expire its own outbox rows.
                if message.status != MessageStatus::Pending
                    || !message
                        .to_agent_id
                        .as_deref()
                        .and_then(|to| to.rsplit_once('@'))
                        .is_some_and(|(_, dest)| dest == alias)
                {
                    continue;
                }
                if message.expires_at.as_ref().is_some_and(|at| at <= &now) {
                    expired.push(message.id.clone());
                } else {
                    messages.push(*message);
                }
            }
            if !expired.is_empty() {
                // Expiry is a write. Recheck each row after releasing the
                // snapshot and keep its errors distinct from read overload.
                let storage = self.storage.clone();
                let caller = self.caller.clone();
                self.phase(async move {
                    storage
                        .transaction(caller, Lane::Entities, move |unit| {
                            for id in expired {
                                if let Some(row) = unit.get(EntityKind::Message, &id)?
                                    && let Entity::Message(mut message) = row.entity
                                    && message.status == MessageStatus::Pending
                                    && message.expires_at.as_ref().is_some_and(|at| at <= &now)
                                {
                                    message.status = MessageStatus::Expired;
                                    unit.update(Entity::Message(message), row.revision)?;
                                }
                            }
                            Ok(MessagePhase::Done)
                        })
                        .await
                })
                .await
                .map_err(|error| Error::other(format!("expire peer outbox: {error}")))?;
            }
            Ok(messages)
        }
        async fn ingest(
            &self,
            alias: &str,
            mut message: Message,
        ) -> Result<Option<Option<String>>> {
            message_peer(alias)?;
            if message.from_agent_id.is_empty()
                || message.from_agent_id.contains('@')
                || message
                    .to_agent_id
                    .as_deref()
                    .is_none_or(|to| to.is_empty() || to.contains('@'))
            {
                return Ok(Some(Some("invalid incoming message".into())));
            }
            message.from_agent_id = format!("{}@{alias}", message.from_agent_id);
            message.channel = MessageChannel::Direct;
            message.status = MessageStatus::Pending;
            message.delivered_at = None;
            message.team_id = None;
            message.subject = truncated(&message.subject, 200);
            message.body = truncated(&message.body, 4000);
            message.created_at = self.clock.now_iso();
            message.expires_at = Some(orch_core::clock::iso_from_epoch_ms(
                self.clock.now_ms() + orch_domain::DEFAULT_MESSAGE_TTL_MS as i64,
            ));
            let storage = self.storage.clone();
            let caller = self.caller.clone();
            let events = self.events.clone();
            let phase = self.phase(async move {
            let sent = message.clone();
            let (result, inserted) = storage.transaction(caller, Lane::Entities, move |unit| {
                if let Some(existing) = unit.get(EntityKind::Message, &message.id)? {
                    return Ok((MessagePhase::Ingest(match existing.entity { Entity::Message(prior) if same_body(&prior, &message) => None, _ => Some("conflicting message id".into()) }), false));
                }
                let to = message.to_agent_id.as_deref().ok_or(StoreError::Unrepresentable)?;
                if to != "cli" && !matches!(unit.get(EntityKind::Agent, to)?, Some(Record { entity: Entity::Agent(agent), .. }) if agent.remote.is_none()) {
                    return Ok((MessagePhase::Ingest(Some("unknown recipient: recipient must be a local agent".into())), false));
                }
                unit.create(Entity::Message(Box::new(message)))?;
                Ok((MessagePhase::Ingest(None), true))
            }).await?;
            if inserted { events.emit(orch_domain::OrchestratorEvent::MessageSent { message_id: sent.id, from_agent_id: sent.from_agent_id, to_agent_id: sent.to_agent_id, channel: sent.channel }); }
            Ok(result)
        }).await;
            // Only successful known commit yields an ack. All other outcomes remain
            // with the owner and the sender retains its durable outbox.
            match phase {
                Ok(MessagePhase::Ingest(reason)) => Ok(Some(reason)),
                Ok(_) => unreachable!(),
                Err(_) => Ok(None),
            }
        }
        async fn acknowledge_message(
            &self,
            alias: &str,
            id: &str,
            reason: Option<&str>,
        ) -> Result<()> {
            message_peer(alias)?;
            let alias = alias.to_owned();
            let id = id.to_owned();
            let rejected =
                reason.map(|reason| orch_infra::storage::remote::metadata_text(reason, 256));
            let now = self.clock.now_iso();
            let storage = self.storage.clone();
            let caller = self.caller.clone();
            let phase = self
                .phase(async move {
                    let ack = storage.transaction(caller, Lane::Entities, move |unit| {
                        if let Some(row) = unit.get(EntityKind::Message, &id)? {
                            let Entity::Message(mut message) = row.entity else {
                                return Err(StoreError::Unrepresentable);
                            };
                            if !message
                                .to_agent_id
                                .as_deref()
                                .and_then(|to| to.rsplit_once('@'))
                                .is_some_and(|(_, dest)| dest == alias)
                            {
                                return Err(StoreError::Unrepresentable);
                            }
                            if message.status == MessageStatus::Pending {
                                message.status = MessageStatus::Delivered;
                                message.delivered_at = Some(now);
                                if let Some(reason) = rejected {
                                    if !message.subject.starts_with("[rejected] ") {
                                        message.subject.insert_str(0, "[rejected] ");
                                    }
                                    if !message.body.starts_with(&format!("[rejected by {alias}: "))
                                    {
                                        message.body = format!(
                                            "[rejected by {alias}: {reason}]\n\n{}",
                                            message.body
                                        );
                                    }
                                }
                                unit.update(Entity::Message(message), row.revision)?;
                            }
                        }
                        Ok(MessagePhase::Done)
                    });
                    let (result, not_started) =
                        orch_infra::sqlite::SqliteStorage::observe_not_started(ack).await;
                    // Carry the admission proof across the retained owner task.
                    // A refused write has no failure to report during owner drain.
                    if not_started && result.is_err() {
                        Ok(MessagePhase::AckRefused)
                    } else {
                        result
                    }
                })
                .await?;
            match phase {
                MessagePhase::Done => Ok(()),
                MessagePhase::AckRefused => Err(Error::Io {
                    context: "peer acknowledgement refused before start".into(),
                    path: None,
                    source: std::io::ErrorKind::WouldBlock.into(),
                }),
                MessagePhase::Ingest(_) => unreachable!(),
            }
        }
        async fn enqueue_message(&self, message: &Message) -> Result<()> {
            let message = message.clone();
            let storage = self.storage.clone();
            let caller = self.caller.clone();
            let Some((recipient, alias)) = message
                .to_agent_id
                .as_deref()
                .and_then(|to| to.rsplit_once('@'))
            else {
                return Err(Error::invalid_arguments(
                    "remote message requires a destination",
                ));
            };
            message_peer(alias)?;
            if recipient.is_empty() || recipient.contains('@') {
                return Err(Error::invalid_arguments("invalid remote recipient"));
            }
            self.phase(async move {
                storage
                    .transaction(caller, Lane::Entities, move |unit| {
                        // The durable original identity, never the stored text, decides a retry:
                        // a rejection decorates the visible subject and body, and legal input can
                        // already look decorated. A genuine retry returns the existing row without
                        // renewing delivery state, order, revision or TTL. A different request, or
                        // a row with no authoritative identity, refuses without writing.
                        unit.enqueue_outbound(message)?;
                        Ok(MessagePhase::Done)
                    })
                    .await
            })
            .await
            .map(|_| ())
        }
        async fn message_delivered(&self, id: &str) -> Result<bool> {
            Ok(
                matches!(self.storage.read(self.caller.clone()).await.map_err(store_error)?.get(EntityKind::Message, id).await.map_err(store_error)?, Some(Record { entity: Entity::Message(message), .. }) if message.status == MessageStatus::Delivered),
            )
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::peer_facade::PeerFacade;
        use orch_core::store::{Caller, Entity, EntityKind, Lane, StorageExt, StoreError};
        use orch_core::{store::Principal, test_support::FixedClock};
        use orch_domain::{Message, MessageChannel, MessageStatus};
        use orch_infra::storage::remote::FileRemoteStore;
        use orch_infra::{
            data_dir::{DataDir, Holder, LockKind},
            sqlite::StorageOptions,
            storage::Paths,
        };
        use std::sync::Arc;

        async fn fixture_control() -> (
            tempfile::TempDir,
            Arc<NativeFacade>,
            orch_infra::sqlite::test_support::CommitControl,
        ) {
            let temp = tempfile::tempdir().unwrap();
            let (facade, faults) = open_facade(temp.path()).await;
            (temp, facade, faults)
        }
        /// Open the synthetic owner over `root`; reopening waits for the previous
        /// storage workers to release the data lock.
        async fn open_facade(
            root: &std::path::Path,
        ) -> (
            Arc<NativeFacade>,
            orch_infra::sqlite::test_support::CommitControl,
        ) {
            open_facade_with(root, StorageOptions::default()).await
        }

        async fn open_facade_with(
            root: &std::path::Path,
            options: StorageOptions,
        ) -> (
            Arc<NativeFacade>,
            orch_infra::sqlite::test_support::CommitControl,
        ) {
            let data = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    if let Ok(data) = DataDir::acquire(
                        &root.join("data"),
                        &Holder {
                            kind: LockKind::Daemon,
                            pid: std::process::id(),
                            started_at: "synthetic".into(),
                            binary_version: "test".into(),
                            executable: "synthetic".into(),
                        },
                    ) {
                        break Arc::new(data);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("previous storage workers must release their data lock");
            let caller = Caller {
                project: "facade".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            };
            let (storage, faults) =
                orch_infra::sqlite::test_support::open(data.clone(), options).unwrap();
            let storage = Arc::new(storage);
            let authority = Arc::new(
                crate::container::restart_authority::Authority::begin(
                    storage.clone(),
                    caller.clone(),
                )
                .await
                .unwrap(),
            );
            let peer = Arc::new(
                crate::peer_facade::runtime::PeerRuns::new(
                    caller.clone(),
                    authority,
                    storage.install_peer_authority(&data).unwrap(),
                )
                .await
                .unwrap(),
            );
            let events = Arc::new(crate::events::EventBus::new());
            let clock = Arc::new(FixedClock::at(1_700_000_000_000));
            // Message phases alone are under test here. The inbound half is
            // present but is never bound to a lifecycle nor prepared.
            let inbound = Arc::new(crate::peer_facade::inbound::Inbound::new(
                storage.clone(),
                caller.clone(),
                Arc::new(orch_core::test_support::SeqIdGenerator::new()),
                clock.clone(),
                orch_domain::default_config(),
                events.clone(),
            ));
            let facade = Arc::new(NativeFacade::new(
                storage,
                caller,
                peer,
                FileRemoteStore::new(Paths::new(root)),
                "synthetic".into(),
                clock,
                events,
                inbound,
                Arc::default(),
            ));
            (facade, faults)
        }
        async fn fixture() -> (tempfile::TempDir, Arc<NativeFacade>) {
            let (temp, facade, _) = fixture_control().await;
            (temp, facade)
        }
        fn message(id: &str, to: &str) -> Message {
            Message {
                id: id.into(),
                channel: MessageChannel::Direct,
                from_agent_id: "cli".into(),
                to_agent_id: Some(to.into()),
                subject: "hello".into(),
                body: "original".into(),
                created_at: "2023-11-14T22:13:20.000Z".into(),
                expires_at: None,
                status: MessageStatus::Pending,
                delivered_at: None,
                team_id: None,
                reply_to: None,
            }
        }
        #[tokio::test]
        async fn native_facade_ack_admission_refusal_preserves_the_row_for_exactly_one_retry() {
            use std::{future::poll_fn, task::Poll, time::Duration};

            let temp = tempfile::tempdir().unwrap();
            let (facade, _) = open_facade_with(
                temp.path(),
                StorageOptions {
                    writer_capacity: 1,
                    ..StorageOptions::default()
                },
            )
            .await;
            let pending = message("msg_refused1", "agent@worker");
            facade.enqueue_message(&pending).await.unwrap();
            let before = stored(&facade, &pending.id).await;

            let (entered, active) = tokio::sync::oneshot::channel();
            let (release, parked) = std::sync::mpsc::channel();
            let storage = facade.storage.clone();
            let caller = facade.caller.clone();
            let writer = tokio::spawn(async move {
                storage
                    .transaction(caller, Lane::Entities, move |_| {
                        entered.send(()).unwrap();
                        parked.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(())
                    })
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), active)
                .await
                .unwrap()
                .unwrap();
            let mut queued = Box::pin(facade.storage.transaction(
                facade.caller.clone(),
                Lane::Entities,
                |_| Ok(()),
            ));
            poll_fn(|cx| {
                assert!(
                    queued.as_mut().poll(cx).is_pending(),
                    "the queue slot must be occupied"
                );
                Poll::Ready(())
            })
            .await;

            let refused = facade
                .acknowledge_message("worker", &pending.id, Some("first"))
                .await;
            let outbox = facade.outbox("worker").await;
            let untouched = stored(&facade, &pending.id).await;
            release.send(()).unwrap();
            writer.await.unwrap().unwrap();
            // The filler may expire on a loaded host and has no rows to mutate.
            let _ = queued.await;
            assert!(
                matches!(refused, Err(Error::Io { context, path: None, source })
                if context == "peer acknowledgement refused before start" && source.kind() == std::io::ErrorKind::WouldBlock)
            );
            assert_eq!(untouched, before);
            assert_eq!(outbox.unwrap(), vec![pending.clone()]);

            facade
                .acknowledge_message("worker", &pending.id, Some("first"))
                .await
                .unwrap();
            let delivered = stored(&facade, &pending.id).await;
            assert_eq!(delivered.revision, before.revision.next().unwrap());
            assert!(facade.message_delivered(&pending.id).await.unwrap());
            facade
                .acknowledge_message("worker", &pending.id, Some("again"))
                .await
                .unwrap();
            assert_eq!(stored(&facade, &pending.id).await, delivered);
            let settled = facade.shutdown().await;
            assert!(
                settled
                    .iter()
                    .all(|join| join.as_ref().is_ok_and(|phase| phase.is_ok()))
            );
        }

        #[tokio::test]
        async fn native_facade_incoming_duplicate_conflict_and_local_recipient() {
            let (_temp, facade) = fixture().await;
            let original = message("msg_0000001", "cli");
            assert_eq!(
                facade.ingest("controller", original.clone()).await.unwrap(),
                Some(None)
            );
            assert_eq!(
                facade.ingest("controller", original.clone()).await.unwrap(),
                Some(None)
            );
            let mut conflict = original.clone();
            conflict.body = "changed".into();
            assert!(matches!(
                facade.ingest("controller", conflict).await.unwrap(),
                Some(Some(_))
            ));
            let row = facade
                .storage
                .read(facade.caller.clone())
                .await
                .unwrap()
                .get(EntityKind::Message, &original.id)
                .await
                .unwrap()
                .unwrap();
            let Entity::Message(stored) = row.entity else {
                panic!("message")
            };
            assert_eq!(stored.body, "original");
            assert_eq!(stored.from_agent_id, "cli@controller");
            assert!(matches!(
                facade.ingest("other", original).await.unwrap(),
                Some(Some(_))
            ));
            assert!(matches!(
                facade
                    .ingest("controller", message("msg_0000002", "agent@other"))
                    .await
                    .unwrap(),
                Some(Some(_))
            ));
            assert!(matches!(
                facade
                    .ingest("controller", message("msg_0000003", "missing"))
                    .await
                    .unwrap(),
                Some(Some(_))
            ));
        }
        #[tokio::test]
        async fn native_facade_outbox_ack_checks_alias_and_never_overwrites_conflicts() {
            let (_temp, facade) = fixture().await;
            let original = message("msg_0000001", "agent@worker");
            facade.enqueue_message(&original).await.unwrap();
            facade.enqueue_message(&original).await.unwrap();
            let mut conflict = original.clone();
            conflict.body = "changed".into();
            assert!(facade.enqueue_message(&conflict).await.is_err());
            assert_eq!(
                facade.outbox("worker").await.unwrap(),
                vec![original.clone()]
            );
            assert!(facade.outbox("other").await.unwrap().is_empty());
            assert!(
                facade
                    .acknowledge_message("other", &original.id, None)
                    .await
                    .is_err()
            );
            assert!(!facade.message_delivered(&original.id).await.unwrap());
            facade
                .acknowledge_message("worker", &original.id, None)
                .await
                .unwrap();
            facade
                .acknowledge_message("worker", &original.id, None)
                .await
                .unwrap();
            assert!(facade.message_delivered(&original.id).await.unwrap());
            assert!(facade.outbox("worker").await.unwrap().is_empty());
        }
        #[tokio::test]
        async fn native_facade_projects_only_local_public_agents_and_preserves_identity() {
            let (_temp, facade) = fixture().await;
            facade
                .storage
                .transaction(facade.caller.clone(), Lane::Entities, |unit| {
                    let mut agent = orch_core::test_support::make_agent();
                    agent.config.command = Some("secret command".into());
                    agent.config.env = Some([("SECRET".into(), "private".into())].into());
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    Ok(())
                })
                .await
                .unwrap();
            let agents = facade.local_agents().await.unwrap();
            assert_eq!(agents.len(), 1);
            assert!(agents[0].config.command.is_none());
            assert!(agents[0].config.env.is_none());
            // The owner now has two `prepare` phases; this test is the facade's.
            let first = PeerFacade::prepare(facade.as_ref()).await.unwrap();
            let second = PeerFacade::prepare(facade.as_ref()).await.unwrap();
            assert_eq!(first.instance_id, second.instance_id);
            assert_eq!(first.name, "synthetic");
            assert!(first.recovered.is_empty());
        }
        #[tokio::test]
        async fn native_facade_advertises_host_capability_without_rewriting_rows() {
            let (_temp, facade) = fixture().await;
            facade
                .storage
                .transaction(facade.caller.clone(), Lane::Entities, |unit| {
                    for (id, capabilities, remote) in [
                        ("agt_empty", vec![], None),
                        ("agt_stale", vec!["stale-os", "gpu"], None),
                        (
                            "agt_remote",
                            vec!["remote-os"],
                            Some(orch_domain::RemoteRef {
                                alias: "worker".into(),
                                online: true,
                            }),
                        ),
                    ] {
                        let mut agent = orch_core::test_support::make_agent();
                        agent.id = id.into();
                        agent.capabilities = capabilities.into_iter().map(Into::into).collect();
                        agent.remote = remote;
                        agent.config.command = Some("secret command".into());
                        agent.config.env = Some([("SECRET".into(), "private".into())].into());
                        unit.create(Entity::Agent(Box::new(agent)))?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            let before = stored_agents(&facade).await;

            let advertised = facade.local_agents().await.unwrap();

            let mut ids: Vec<&str> = advertised.iter().map(|agent| agent.id.as_str()).collect();
            ids.sort();
            assert_eq!(ids, ["agt_empty", "agt_stale"]);
            for agent in &advertised {
                assert_eq!(agent.capabilities, [std::env::consts::OS], "{}", agent.id);
                assert!(agent.config.command.is_none());
                assert!(agent.config.env.is_none());
            }
            assert_eq!(stored_agents(&facade).await, before);
        }
        async fn stored_agents(facade: &NativeFacade) -> Vec<Record> {
            let view = facade.storage.read(facade.caller.clone()).await.unwrap();
            rows(view.as_ref(), Filter::Agents).await.unwrap()
        }
        #[tokio::test]
        async fn native_facade_retains_admitted_phase_after_waiter_loss_and_repeated_drain() {
            let (_temp, facade) = fixture().await;
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let wait = tokio::spawn({
                let facade = facade.clone();
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    facade
                        .phase(async move {
                            entered.notify_one();
                            release.notified().await;
                            Err(StoreError::StaleEpoch)
                        })
                        .await
                }
            });
            entered.notified().await;
            wait.abort();
            assert!(wait.await.unwrap_err().is_cancelled());
            release.notify_one();
            let first = facade.shutdown().await;
            let second = facade.shutdown().await;
            assert_eq!(first.len(), 1);
            assert_eq!(second.len(), 1);
            assert!(Arc::ptr_eq(
                first[0].as_ref().unwrap(),
                second[0].as_ref().unwrap()
            ));
            assert!(matches!(
                first[0].as_ref().unwrap().as_ref(),
                Err(StoreError::StaleEpoch)
            ));
            assert!(
                facade
                    .enqueue_message(&message("msg_0000004", "agent@worker"))
                    .await
                    .is_err()
            );
        }

        #[tokio::test]
        async fn native_facade_committed_unknown_suppresses_ack_then_exact_retry_is_inert() {
            let (_temp, facade, faults) = fixture_control().await;
            faults
                .arm(orch_infra::sqlite::test_support::CommitFault::CommittedUnknown)
                .unwrap();
            let original = message("msg_0000001", "cli");
            assert_eq!(
                facade.ingest("controller", original.clone()).await.unwrap(),
                None
            );
            let view = facade.storage.read(facade.caller.clone()).await.unwrap();
            let row = view
                .get(EntityKind::Message, &original.id)
                .await
                .unwrap()
                .unwrap();
            drop(view);
            assert_eq!(
                facade.ingest("controller", original.clone()).await.unwrap(),
                Some(None)
            );
            let after = facade
                .storage
                .read(facade.caller.clone())
                .await
                .unwrap()
                .get(EntityKind::Message, &original.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                after, row,
                "retry cannot renew TTL, reorder or rewrite the original"
            );
            assert_eq!(
                facade
                    .shutdown()
                    .await
                    .iter()
                    .filter(|result| result.as_ref().is_ok_and(|phase| phase.is_err()))
                    .count(),
                1
            );
        }

        #[tokio::test]
        async fn native_facade_expiry_paginates_before_updates_and_keeps_other_aliases() {
            let (_temp, facade) = fixture().await;
            facade
                .storage
                .transaction(facade.caller.clone(), Lane::Entities, |unit| {
                    for i in 0..205 {
                        let mut expired = message(&format!("msg_exp{i:04}"), "agent@worker");
                        expired.expires_at = Some("2020-01-01T00:00:00.000Z".into());
                        unit.create(Entity::Message(Box::new(expired)))?;
                    }
                    unit.create(Entity::Message(Box::new(message(
                        "msg_live001",
                        "agent@worker",
                    ))))?;
                    unit.create(Entity::Message(Box::new(message(
                        "msg_other01",
                        "agent@other",
                    ))))?;
                    Ok(())
                })
                .await
                .unwrap();
            assert_eq!(
                facade.outbox("worker").await.unwrap(),
                vec![message("msg_live001", "agent@worker")]
            );
            let view = facade.storage.read(facade.caller.clone()).await.unwrap();
            let all = rows(
                view.as_ref(),
                Filter::Messages {
                    recipient: None,
                    participant: None,
                },
            )
            .await
            .unwrap();
            assert_eq!(
        all.iter()
            .filter(
                |row| matches!(&row.entity, Entity::Message(m) if m.status==MessageStatus::Expired)
            )
            .count(),
        205
    );
            assert_eq!(
                facade.outbox("other").await.unwrap(),
                vec![message("msg_other01", "agent@other")]
            );
        }

        #[tokio::test]
        async fn native_facade_cancelled_drain_retains_prior_error_and_panicked_phase() {
            let (_temp, facade) = fixture().await;
            assert!(
                facade
                    .phase(async { Err(StoreError::StaleEpoch) })
                    .await
                    .is_err()
            );
            assert!(
                facade
                    .phase(async { panic!("synthetic message phase panic") })
                    .await
                    .is_err()
            );
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let waiter = tokio::spawn({
                let facade = facade.clone();
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    facade
                        .phase(async move {
                            entered.notify_one();
                            release.notified().await;
                            Ok(MessagePhase::Done)
                        })
                        .await
                }
            });
            entered.notified().await;
            {
                let shutdown = facade.shutdown();
                tokio::pin!(shutdown);
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(20), &mut shutdown)
                        .await
                        .is_err()
                );
                assert_eq!(facade.work.lock().unwrap().completed.len(), 2);
            }
            release.notify_one();
            waiter.await.unwrap().unwrap();
            let (a, b) = tokio::join!(facade.shutdown(), facade.shutdown());
            assert_eq!(a.len(), 3);
            assert_eq!(b.len(), 3);
            assert_eq!(a.iter().filter(|r| r.is_err()).count(), 1);
            assert_eq!(
                a.iter()
                    .filter(|r| r.as_ref().is_ok_and(|p| p.is_err()))
                    .count(),
                1
            );
            for (a, b) in a.iter().zip(&b) {
                match (a, b) {
                    (Ok(a), Ok(b)) => assert!(Arc::ptr_eq(a, b)),
                    (Err(a), Err(b)) => assert!(Arc::ptr_eq(a, b)),
                    _ => panic!("changed typed result"),
                }
            }
        }

        #[tokio::test]
        async fn native_facade_rollback_unknown_never_acknowledges_or_infers_delivery() {
            let (_temp, facade, faults) = fixture_control().await;
            faults
                .arm(orch_infra::sqlite::test_support::CommitFault::RolledBackUnknown)
                .unwrap();
            assert_eq!(
                facade
                    .ingest("controller", message("msg_0000001", "cli"))
                    .await
                    .unwrap(),
                None
            );
            let results = facade.shutdown().await;
            assert_eq!(results.len(), 1);
            assert!(results[0].as_ref().unwrap().is_err());
            // Backend read refusal is not proof of rollback or authority to retry.
        }

        #[tokio::test]
        async fn native_facade_status_replacement_and_offline_remain_metadata_only() {
            let (_temp, facade) = fixture().await;
            let first = RemoteConfig {
                alias: "worker".into(),
                addr: "127.0.0.1:1".into(),
                added_at: "2020-01-01T00:00:00.000Z".into(),
            };
            facade.metadata.add(first.clone()).await.unwrap();
            let status = RemoteStatus {
                alias: first.alias.clone(),
                addr: first.addr.clone(),
                online: true,
                last_seen: None,
                last_error: None,
                peer_name: None,
                instance_id: None,
                os: None,
                agents: vec![],
                peer_version: None,
                link_state: Default::default(),
                next_retry_at: None,
                attempts: 0,
            };
            facade.publish_status(&first, &status).await.unwrap();
            assert!(
                !facade.read_status("worker").await.unwrap().unwrap().online,
                "data ownership alone does not manufacture legacy metadata liveness"
            );
            assert!(
                orch_infra::storage::lock::acquire_lock(&Paths::new(_temp.path()).lock_path())
                    .await
                    .unwrap()
                    .acquired
            );
            facade.publish_status(&first, &status).await.unwrap();
            assert!(facade.read_status("worker").await.unwrap().unwrap().online);
            facade.offline("worker");
            assert!(!facade.read_status("worker").await.unwrap().unwrap().online);
            facade.metadata.remove("worker").await.unwrap();
            let mut replacement = first.clone();
            replacement.addr = "127.0.0.1:2".into();
            facade.metadata.add(replacement.clone()).await.unwrap();
            facade.publish_status(&first, &status).await.unwrap();
            assert!(
                !facade
                    .read_status("worker")
                    .await
                    .unwrap()
                    .is_some_and(|s| s.online)
            );
            assert_eq!(facade.remotes().await.unwrap(), vec![replacement]);
            assert!(
                facade.peer.prepare().await.unwrap().is_empty(),
                "metadata cannot invent native execution authority"
            );
        }

        #[tokio::test]
        async fn native_facade_reports_a_revoked_publication_under_a_current_ticket() {
            let (_temp, facade) = fixture().await;
            let first = RemoteConfig {
                alias: "worker".into(),
                addr: "127.0.0.1:1".into(),
                added_at: "2020-01-01T00:00:00.000Z".into(),
            };
            facade.metadata.add(first.clone()).await.unwrap();
            let status = RemoteStatus {
                alias: first.alias.clone(),
                addr: first.addr.clone(),
                online: true,
                last_seen: None,
                last_error: None,
                peer_name: None,
                instance_id: None,
                os: None,
                agents: vec![],
                peer_version: None,
                link_state: Default::default(),
                next_retry_at: None,
                attempts: 0,
            };
            let number = facade.link_numbers().get("worker").copied().unwrap_or(0);
            facade.remotes().await.expect("observed registry");
            let ticket = facade
                .link_begin(&first, number)
                .expect("a registration under its own number");
            assert!(
                facade
                    .publish_status(&first, &status)
                    .await
                    .expect("publication")
            );

            // The registry changes before the link manager reads it again.
            facade.metadata.remove("worker").await.expect("remove");
            let mut replacement = first.clone();
            replacement.addr = "127.0.0.1:2".into();
            facade.metadata.add(replacement).await.expect("add");
            assert!(
                !facade
                    .publish_status(&first, &status)
                    .await
                    .expect("a revoked publication is not an error")
            );

            // The alias table has not seen the change and would still take
            // this ticket, so only the answer above keeps the link unready.
            facade.link_ready(&ticket, &status);
            assert!(facade.link_online("worker"));
        }

        #[tokio::test]
        async fn native_facade_rejection_preserves_existing_delivered_diagnostic_contract() {
            let (_temp, facade) = fixture().await;
            let original = message("msg_reject01", "agent@worker");
            facade.enqueue_message(&original).await.unwrap();
            facade
                .acknowledge_message("worker", &original.id, Some("unknown\nrecipient"))
                .await
                .unwrap();
            let before = facade
                .storage
                .read(facade.caller.clone())
                .await
                .unwrap()
                .get(EntityKind::Message, &original.id)
                .await
                .unwrap()
                .unwrap();
            let Entity::Message(stored) = &before.entity else {
                panic!("message")
            };
            assert_eq!(stored.status, MessageStatus::Delivered);
            assert_eq!(stored.subject, "[rejected] hello");
            assert_eq!(
                stored.body,
                "[rejected by worker: unknownrecipient]\n\noriginal"
            );
            assert!(facade.message_delivered(&original.id).await.unwrap());
            // Retrying the immutable logical request must observe the committed
            // rejection without changing its diagnostic, revision, TTL or order.
            facade.enqueue_message(&original).await.unwrap();
            let mut conflict = original.clone();
            conflict.body.push_str(" changed");
            assert!(facade.enqueue_message(&conflict).await.is_err());
            facade
                .acknowledge_message("worker", &original.id, Some("different"))
                .await
                .unwrap();
            let after = facade
                .storage
                .read(facade.caller.clone())
                .await
                .unwrap()
                .get(EntityKind::Message, &original.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after, before);
            let mut expired = message("msg_expired1", "agent@worker");
            expired.expires_at = Some("2020-01-01T00:00:00.000Z".into());
            facade.enqueue_message(&expired).await.unwrap();
            facade.outbox("worker").await.unwrap();
            assert!(
                !facade.message_delivered(&expired.id).await.unwrap(),
                "expiry is not delivery"
            );
        }

        async fn stored(facade: &NativeFacade, id: &str) -> Record {
            facade
                .storage
                .read(facade.caller.clone())
                .await
                .unwrap()
                .get(EntityKind::Message, id)
                .await
                .unwrap()
                .unwrap()
        }
        async fn identity(
            facade: &NativeFacade,
            message: &Message,
        ) -> orch_core::store::outbound::OutboundIdentityMatch {
            facade
                .storage
                .read(facade.caller.clone())
                .await
                .unwrap()
                .outbound_identity(message)
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn native_facade_same_id_retry_after_rejection_is_inert_and_conflicts_refuse() {
            use orch_core::store::outbound::OutboundIdentityMatch::{Conflict, Match};
            let (_temp, facade) = fixture().await;
            let mut original = message("msg_retry001", "agent@worker");
            original.expires_at = Some("2030-01-01T00:00:00.000Z".into());
            original.team_id = Some("team".into());
            original.reply_to = Some("msg_parent01".into());
            facade.enqueue_message(&original).await.unwrap();
            // The caller's waiter is lost before the acknowledgement arrives.
            let pending = stored(&facade, &original.id).await;
            facade.enqueue_message(&original).await.unwrap();
            assert_eq!(stored(&facade, &original.id).await, pending);
            facade
                .acknowledge_message("worker", &original.id, Some("no such agent"))
                .await
                .unwrap();
            let rejected = stored(&facade, &original.id).await;
            let Entity::Message(shown) = &rejected.entity else {
                panic!("message")
            };
            assert_eq!(shown.status, MessageStatus::Delivered);
            assert_eq!(shown.subject, "[rejected] hello");
            assert_eq!(
                shown.body,
                "[rejected by worker: no such agent]\n\noriginal"
            );
            // The immutable original request observes the committed rejection and
            // changes neither diagnostics, delivery state, revision, order nor TTL.
            facade.enqueue_message(&original).await.unwrap();
            facade.enqueue_message(&original).await.unwrap();
            assert_eq!(stored(&facade, &original.id).await, rejected);
            assert!(facade.message_delivered(&original.id).await.unwrap());
            assert_eq!(identity(&facade, &original).await, Match);
            let mut changes: Vec<Message> = vec![];
            for edit in 0..7 {
                let mut changed = original.clone();
                match edit {
                    0 => changed.channel = MessageChannel::Lead,
                    1 => changed.from_agent_id = "other".into(),
                    2 => changed.to_agent_id = Some("agent@elsewhere".into()),
                    3 => changed.subject.push('!'),
                    4 => changed.body.push('!'),
                    5 => changed.team_id = None,
                    _ => changed.reply_to = Some("msg_parent02".into()),
                }
                changes.push(changed);
            }
            for changed in changes {
                assert!(
                    facade.enqueue_message(&changed).await.is_err(),
                    "{changed:?}"
                );
                assert_eq!(stored(&facade, &original.id).await, rejected);
            }
            // Scheduling metadata is not a logical retry input.
            let mut later = original.clone();
            later.created_at = "2031-01-01T00:00:00.000Z".into();
            later.expires_at = None;
            facade.enqueue_message(&later).await.unwrap();
            assert_eq!(stored(&facade, &original.id).await, rejected);
            let mut other = original.clone();
            other.body.push('!');
            assert_eq!(identity(&facade, &other).await, Conflict);
        }

        #[tokio::test]
        async fn native_facade_decorated_text_is_never_stripped_or_matched_as_identity() {
            let (_temp, facade) = fixture().await;
            // A plain original and a request equal to its rejected display.
            let plain = message("msg_plain001", "agent@worker");
            facade.enqueue_message(&plain).await.unwrap();
            facade
                .acknowledge_message("worker", &plain.id, Some("r"))
                .await
                .unwrap();
            let rejected = stored(&facade, &plain.id).await;
            let mut display = plain.clone();
            display.subject = "[rejected] hello".into();
            display.body = "[rejected by worker: r]\n\noriginal".into();
            assert!(facade.enqueue_message(&display).await.is_err());
            assert_eq!(stored(&facade, &plain.id).await, rejected);
            // Legal input that already looks decorated keeps its own identity and
            // is not collapsed onto the plain request with the same display.
            for (id, subject, body) in [
                (
                    "msg_decor001",
                    "[rejected] hello",
                    "[rejected by worker: r]\n\noriginal",
                ),
                ("msg_decor002", "[rejected] hello", "original"),
                (
                    "msg_decor003",
                    "hello",
                    "[rejected by worker: r]\n\noriginal",
                ),
            ] {
                let mut decorated = message(id, "agent@worker");
                decorated.subject = subject.into();
                decorated.body = body.into();
                facade.enqueue_message(&decorated).await.unwrap();
                facade
                    .acknowledge_message("worker", id, Some("r"))
                    .await
                    .unwrap();
                let settled = stored(&facade, id).await;
                let Entity::Message(shown) = &settled.entity else {
                    panic!("message")
                };
                assert_eq!(shown.status, MessageStatus::Delivered);
                assert_eq!(shown.subject, "[rejected] hello");
                assert_eq!(shown.body, "[rejected by worker: r]\n\noriginal");
                facade.enqueue_message(&decorated).await.unwrap();
                assert_eq!(stored(&facade, id).await, settled);
                for (subject, body) in [
                    ("hello", "original"),
                    ("[rejected] hello", "original"),
                    ("hello", "[rejected by worker: r]\n\noriginal"),
                    ("[rejected] [rejected] hello", "original"),
                ] {
                    let mut request = decorated.clone();
                    request.subject = subject.into();
                    request.body = body.into();
                    if (subject, body) == (decorated.subject.as_str(), decorated.body.as_str()) {
                        continue;
                    }
                    assert!(
                        facade.enqueue_message(&request).await.is_err(),
                        "{id}: {subject:?} {body:?}"
                    );
                    assert_eq!(stored(&facade, id).await, settled);
                }
            }
        }

        #[tokio::test]
        async fn native_facade_rows_without_authoritative_identity_refuse_retry_unchanged() {
            use orch_core::store::outbound::OutboundIdentityMatch::LegacyAmbiguous;
            let (_temp, facade) = fixture().await;
            let plain = message("msg_legacy01", "agent@worker");
            let mut decorated = message("msg_legacy02", "agent@worker");
            decorated.subject = "[rejected] hello".into();
            decorated.body = "[rejected by worker: r]\n\noriginal".into();
            decorated.status = MessageStatus::Delivered;
            decorated.delivered_at = Some("2023-11-14T22:13:21.000Z".into());
            let seeded = [plain.clone(), decorated.clone()];
            facade
                .storage
                .transaction(facade.caller.clone(), Lane::Entities, move |unit| {
                    for row in seeded {
                        unit.create(Entity::Message(Box::new(row)))?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            let before = [
                stored(&facade, &plain.id).await,
                stored(&facade, &decorated.id).await,
            ];
            // Literally equal text proves nothing: neither row has original provenance.
            let mut display_request = decorated.clone();
            display_request.status = MessageStatus::Pending;
            display_request.delivered_at = None;
            let mut stripped = display_request.clone();
            stripped.subject = "hello".into();
            stripped.body = "original".into();
            for request in [plain.clone(), display_request, stripped] {
                assert_eq!(identity(&facade, &request).await, LegacyAmbiguous);
                assert!(facade.enqueue_message(&request).await.is_err());
            }
            assert_eq!(stored(&facade, &plain.id).await, before[0]);
            assert_eq!(stored(&facade, &decorated.id).await, before[1]);
        }

        #[tokio::test]
        async fn native_facade_retries_stay_inert_for_expiry_large_text_and_reopen() {
            let (temp, facade) = fixture().await;
            let mut expiring = message("msg_expiry01", "agent@worker");
            expiring.expires_at = Some("2020-01-01T00:00:00.000Z".into());
            facade.enqueue_message(&expiring).await.unwrap();
            assert!(facade.outbox("worker").await.unwrap().is_empty());
            let expired = stored(&facade, &expiring.id).await;
            facade.enqueue_message(&expiring).await.unwrap();
            assert_eq!(stored(&facade, &expiring.id).await, expired);
            assert!(!facade.message_delivered(&expiring.id).await.unwrap());
            let acknowledged = message("msg_acked001", "agent@worker");
            facade.enqueue_message(&acknowledged).await.unwrap();
            facade
                .acknowledge_message("worker", &acknowledged.id, None)
                .await
                .unwrap();
            let delivered = stored(&facade, &acknowledged.id).await;
            facade.enqueue_message(&acknowledged).await.unwrap();
            assert_eq!(stored(&facade, &acknowledged.id).await, delivered);
            // Above the 65,536-byte inline boundary the commitment still identifies
            // the original UTF-8 rather than the decorated, blob-backed display.
            let mut large = message("msg_large001", "agent@worker");
            large.body = "é".repeat(40_000);
            facade.enqueue_message(&large).await.unwrap();
            facade
                .acknowledge_message("worker", &large.id, Some("too big"))
                .await
                .unwrap();
            let large_rejected = stored(&facade, &large.id).await;
            facade.enqueue_message(&large).await.unwrap();
            assert_eq!(stored(&facade, &large.id).await, large_rejected);
            let mut large_changed = large.clone();
            large_changed.body.push('x');
            assert!(facade.enqueue_message(&large_changed).await.is_err());
            // Durable reopen: a new owner over the same data directory.
            let rejected = message("msg_reopen001", "agent@worker");
            facade.enqueue_message(&rejected).await.unwrap();
            facade
                .acknowledge_message("worker", &rejected.id, Some("gone"))
                .await
                .unwrap();
            let rejected_row = stored(&facade, &rejected.id).await;
            assert_eq!(
                facade
                    .shutdown()
                    .await
                    .iter()
                    .filter(|r| r.is_err())
                    .count(),
                0
            );
            drop(facade);
            let (reopened, _) = open_facade(temp.path()).await;
            for (message, row) in [
                (&expiring, &expired),
                (&acknowledged, &delivered),
                (&large, &large_rejected),
                (&rejected, &rejected_row),
            ] {
                reopened.enqueue_message(message).await.unwrap();
                assert_eq!(stored(&reopened, &message.id).await, *row);
            }
            let mut changed = rejected.clone();
            changed.subject.push('!');
            assert!(reopened.enqueue_message(&changed).await.is_err());
            assert_eq!(stored(&reopened, &rejected.id).await, rejected_row);
            assert!(reopened.message_delivered(&rejected.id).await.unwrap());
        }

        #[tokio::test]
        async fn native_facade_enqueue_unknown_commit_then_exact_retry_is_once_only() {
            use orch_core::store::outbound::OutboundIdentityMatch::{Match, Missing};
            use orch_infra::sqlite::test_support::CommitFault;
            let (_temp, facade, faults) = fixture_control().await;
            // Committed but unclassified: identity and message committed together.
            faults.arm(CommitFault::CommittedUnknown).unwrap();
            let committed = message("msg_unknown01", "agent@worker");
            assert!(facade.enqueue_message(&committed).await.is_err());
            assert_eq!(identity(&facade, &committed).await, Match);
            let row = stored(&facade, &committed.id).await;
            facade
                .acknowledge_message("worker", &committed.id, Some("refused"))
                .await
                .unwrap();
            let rejected = stored(&facade, &committed.id).await;
            facade.enqueue_message(&committed).await.unwrap();
            assert_eq!(stored(&facade, &committed.id).await, rejected);
            assert_ne!(row, rejected);
            // Rolled back but unclassified: neither identity nor message exists, and
            // the exact retry creates both once.
            faults.arm(CommitFault::RolledBackUnknown).unwrap();
            let lost = message("msg_unknown02", "agent@worker");
            assert!(facade.enqueue_message(&lost).await.is_err());
            assert_eq!(identity(&facade, &lost).await, Missing);
            assert!(
                facade
                    .storage
                    .read(facade.caller.clone())
                    .await
                    .unwrap()
                    .get(EntityKind::Message, &lost.id)
                    .await
                    .unwrap()
                    .is_none()
            );
            facade.enqueue_message(&lost).await.unwrap();
            let created = stored(&facade, &lost.id).await;
            assert_eq!(identity(&facade, &lost).await, Match);
            facade.enqueue_message(&lost).await.unwrap();
            assert_eq!(stored(&facade, &lost.id).await, created);
        }

        #[tokio::test]
        async fn native_facade_message_routing_accepts_existing_controller_display_names() {
            let (_temp, facade) = fixture().await;
            let peer = "Controller Name";
            assert_eq!(
                facade
                    .ingest(peer, message("msg_inbound1", "cli"))
                    .await
                    .unwrap(),
                Some(None)
            );
            let reply = message("msg_outbound1", "cli@Controller Name");
            facade.enqueue_message(&reply).await.unwrap();
            assert_eq!(facade.outbox(peer).await.unwrap(), vec![reply.clone()]);
            facade
                .acknowledge_message(peer, &reply.id, None)
                .await
                .unwrap();
            assert!(facade.message_delivered(&reply.id).await.unwrap());
            assert!(
                facade
                    .ingest("bad@nested", message("msg_inbound2", "cli"))
                    .await
                    .is_err()
            );
        }
    }
}

#[cfg(test)]
mod s3_ordered_stop_tests {
    use super::stop_report::tests::Told;
    use super::*;
    use crate::joined_controls::LineEnd;
    use orch_core::store::{Lane, StorageExt, leases::ClaimedRunOutcome};
    use orch_domain::RunStatus;
    use orch_infra::sqlite::test_support::{StorageCloseEvent, hook_next_storage_close};
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;
    use tokio::time::Instant;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ordered_stop_does_not_name_durable_eof_while_finish_waits_at_cutoff() {
        use crate::orchestrator::lifecycle_v2::assembly::typed::{Finish, Settled};

        assert_eq!(
            stop_with_durable_eof(None).await,
            Settled::Finished(Finish::Committed)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ordered_stop_does_not_name_durable_eof_after_completion_capture_fails() {
        use crate::orchestrator::lifecycle_v2::assembly::typed::{
            Core, Failure, Finish, Settled, Store,
        };

        let capture_error = "synthetic completion capture refusal";
        assert_eq!(
            stop_with_durable_eof(Some(capture_error)).await,
            Settled::Failed(Failure::Completion {
                primary: Box::new(Failure::Store(Store::Backend(Core::DomainOther(
                    capture_error.into(),
                )))),
                finish: Finish::Committed,
                cleanup: None,
            })
        );
    }

    async fn stop_with_durable_eof(
        capture_error: Option<&'static str>,
    ) -> crate::orchestrator::lifecycle_v2::assembly::typed::Settled {
        use crate::orchestrator::lifecycle_v2::assembly::held_durable_eof;

        let (_root, owner, job, resume) = held_durable_eof(capture_error, |owner| {
            owner.install_event_custody().expect("install custody");
        })
        .await;
        let storage = owner.storage.clone();
        let runtime = NativeRuntime {
            inner: Arc::new(owner),
            retained_drain: Default::default(),
        };
        let admitted = Instant::now();
        let mut stop = runtime.stop_admitted(admitted);
        assert!(
            storage
                .writer_ended_by((admitted + STOP_CUSTODY_BOUND).into_std())
                .await
        );
        drop(storage);
        resume
            .send(())
            .expect("release finish after the stop cutoff");
        stop.wait()
            .await
            .as_ref()
            .expect("durable EOF leaves the ordered stop complete");
        job.wait().await.expect("joined worker").typed()
    }

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn init_project(root: &Path) -> PathBuf {
        std::fs::create_dir_all(root.join(".orchestry")).expect("create invented .orchestry");
        let image = root.join("held-image");
        crate::container::held_image::place(&image);
        image
    }

    async fn open_served(root: &Path) -> NativeRuntime {
        let image = init_project(root);
        let data = Arc::new(
            DataDir::acquire(&root.join("data"), &tests::holder())
                .expect("acquire invented data directory"),
        );
        NativeRuntime::build(
            root.to_path_buf(),
            data,
            caller(),
            image,
            tests::environment(root),
            tests::seams(root),
        )
        .await
        .expect("build served native runtime")
    }

    /// V-9: a storage worker panic during ordered stop reports all four storage
    /// parts as Failed and returns the worker panic error, never masking it as
    /// Done through a second `storage.close()`.
    #[tokio::test]
    async fn v9_storage_worker_panic_in_close_reports_failed_parts_and_error() {
        let storage_parts = [
            StopPart::Reads,
            StopPart::Checkpoint,
            StopPart::WriterLanes,
            StopPart::StorageClose,
        ];
        let root = tests::fixture_root();
        let data_path = root.path().join("data");
        ConfinedDir::create(&data_path).expect("create private data directory for hook");
        let fault_fired = Arc::new(AtomicBool::new(false));
        let fired = fault_fired.clone();
        hook_next_storage_close(&data_path, true, move |event| {
            if matches!(event, StorageCloseEvent::WorkerFault) {
                fired.store(true, Ordering::SeqCst);
            }
        })
        .expect("install close worker panic hook");

        let runtime = open_served(root.path()).await;
        assert!(
            runtime.inner.event_custody,
            "served runtime installs custody"
        );
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let mut stop = runtime.stop_admitted_reporting(Instant::now(), give_back, told.reporter());
        let failure = stop
            .wait()
            .await
            .clone()
            .expect_err("panicked storage close must fail the stop");

        assert!(fault_fired.load(Ordering::SeqCst), "worker fault fired");
        assert!(failure.settled.is_some(), "{failure:?}");
        assert!(failure.directory_free, "{failure:?}");
        assert!(
            failure
                .storage
                .as_deref()
                .is_some_and(|msg| msg.contains("SQLite worker panicked")),
            "expected worker panic message, got {failure:?}"
        );
        let parts = told.parts();
        for part in storage_parts {
            assert_eq!(
                parts.get(&part),
                Some(&LineEnd::Failed),
                "storage part {part:?} must be Failed, not Done: {parts:?}"
            );
        }
        drop(returned.await.expect("stop returned data directory"));
        drop(
            DataDir::acquire(&data_path, &tests::holder())
                .expect("data directory is released after failed close"),
        );
    }

    /// V-4: on the late branch with a stuck drain and an unreported earlier
    /// survivor, the survivor snapshot starts passively on WriterEnded while
    /// reads stay open via E848's gate until both survivor reporting and the
    /// owners-done / +12 s gate finish.
    #[tokio::test]
    async fn v4_stuck_drain_survivor_snapshot_reads_after_writer_end_before_close() {
        let root = tests::fixture_root();
        let data_path = root.path().join("data");
        ConfinedDir::create(&data_path).expect("create private data directory for hook");
        let (close_tx, mut close_rx) = tokio::sync::mpsc::unbounded_channel();
        hook_next_storage_close(&data_path, false, move |event| {
            if matches!(event, StorageCloseEvent::Entered) {
                let _ = close_tx.send(Instant::now());
            }
        })
        .expect("observe storage close entry");

        let runtime = open_served(root.path()).await;
        // Claim an unstored event so custody actually publishes a stop record on the late branch.
        let mut run = orch_core::test_support::make_run();
        run.id = "run_v4_custody".into();
        run.task_id = "tsk_v4_custody".into();
        run.agent_id = "agt_v4_custody".into();
        run.status = RunStatus::Running;
        run.finished_at = None;
        let lease = runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
                else {
                    panic!("claim granted");
                };
                Ok(lease)
            })
            .await
            .expect("grant custody claim");
        let mut claim = runtime
            .inner
            .storage
            .custody_owner()
            .expect("custody owner")
            .claim(&caller(), &lease, 0)
            .expect("take custody claim");
        assert_eq!(claim.number(), Some(1));

        let survivors = runtime.inner.earlier_survivors.clone();
        // Register an unreported earlier survivor that is already settled in storage
        // (no lease row for it), and hold refresh_snapshot past STOP_WRITER_WAIT (+12 s)
        // so only a live, unclosed read pool lets it reconcile cleanly.
        survivors.replace_inventory([EarlierCase {
            run: "run_v4_settled_survivor".into(),
            task: "tsk_v4_settled_survivor".into(),
            pid: EarlierPid::Missing,
        }]);
        let (release_refresh_tx, release_refresh_rx) = oneshot::channel();
        survivors
            .hooks
            .lock()
            .expect("lock earlier survivor hooks")
            .refresh_pause = Some(release_refresh_rx);

        // Hold an admitted request upgrade past drain_by so we enter the late branch
        // and keep owners pending past STOP_WRITER_WAIT (+12 s).
        let weak = runtime.request_owner();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let parked = tokio::task::spawn_blocking(move || {
            weak.admit(|_| {
                entered_tx.send(()).expect("report parked request");
                let _ = release_rx.recv_timeout(Duration::from_secs(20));
            })
        });
        entered_rx.await.expect("request upgrade is parked");

        // Admitted 10 s ago: drain_by is +1 s, STOP_WRITER_WAIT (+12 s) is +2 s,
        // STOP_REPORT_BY (+15 s) is +5 s, STOP_BOUND (+19 s) is +9 s.
        let admitted = Instant::now() - (STOP_DRAIN - Duration::from_secs(1));
        let (give_back, returned) = oneshot::channel();
        let mut stop = runtime.stop_admitted_giving_back(admitted, give_back);

        // Wait past STOP_WRITER_WAIT (+12 s) while refresh_snapshot is still paused:
        // E848 must keep reads open until survivor reporting finishes too.
        tokio::time::sleep_until(admitted + STOP_WRITER_WAIT + Duration::from_millis(200)).await;
        assert!(
            close_rx.try_recv().is_err(),
            "storage closed while survivor snapshot was still running inside +15 s"
        );
        let released_refresh_at = Instant::now();
        release_refresh_tx
            .send(())
            .expect("release paused survivor refresh_snapshot");

        // Now survivor reporting completes and E848 releases reads to close.
        let close_entered = tokio::time::timeout(Duration::from_secs(4), close_rx.recv())
            .await
            .expect("storage close enters once survivor reporting finishes")
            .expect("observe close entry");
        assert!(
            close_entered >= released_refresh_at,
            "storage closed before survivor snapshot finished"
        );
        assert!(
            !stop.driver.is_finished(),
            "stop is still waiting on the parked owner"
        );
        {
            let state = survivors
                .state
                .lock()
                .expect("inspect earlier survivor reconciliation");
            assert!(
                state.cases.is_empty() && state.reported.is_empty(),
                "post-writer snapshot must reconcile the settled survivor cleanly without fallback: cases={:?}, reported={:?}",
                state.cases.keys().collect::<Vec<_>>(),
                state.reported
            );
        }

        // Release the parked owner so stop finishes cleanly inside STOP_BOUND.
        release_tx.send(()).expect("release parked request");
        parked
            .await
            .expect("join parked task")
            .expect("parked admit returns");
        drop(claim);
        let outcome = stop.wait().await.clone();
        outcome.expect("stop finishes cleanly once parked owner exits");
        drop(returned.await.expect("stop returns directory"));

        // Verify the stop record was published and recovers gap 1 for run_v4_custody.
        let reopened_data = Arc::new(
            DataDir::acquire(&data_path, &tests::holder()).expect("reacquire data directory"),
        );
        let (written, _) = SqliteStorage::recover_startup_event_gaps(reopened_data.clone())
            .await
            .expect("recover stop record");
        assert_eq!(written, 1);
    }

    /// Multiple affected runs with a writer stuck past STOP_CUSTODY_BOUND (+18 s)
    /// are all named in NativeStopError.storage before STOP_BOUND (+19 s).
    #[tokio::test]
    async fn stuck_writer_names_multiple_affected_runs_before_outer_bound() {
        let root = tempfile::tempdir().expect("create invented tempdir");
        let runtime = open_served(root.path()).await;
        let owner = runtime
            .inner
            .storage
            .custody_owner()
            .expect("custody owner");
        let mut claims = Vec::new();
        for suffix in ["alpha", "beta"] {
            let mut run = orch_core::test_support::make_run();
            run.id = format!("run_stuck_{suffix}");
            run.task_id = format!("tsk_stuck_{suffix}");
            run.agent_id = format!("agt_stuck_{suffix}");
            run.status = RunStatus::Running;
            run.finished_at = None;
            let lease = runtime
                .inner
                .storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        unit.allocate_claimed_run(run, 0)?
                    else {
                        panic!("claim granted");
                    };
                    Ok(lease)
                })
                .await
                .expect("grant stuck-writer claim");
            let mut claim = owner
                .claim(&caller(), &lease, 0)
                .expect("take custody claim");
            assert_eq!(claim.number(), Some(1));
            claims.push(claim);
        }

        // Hold the writer past STOP_CUSTODY_BOUND (+18 s) and STOP_BOUND (+19 s).
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        {
            let held = runtime.write(
                caller(),
                Box::new(move |_| {
                    entered_tx.send(()).expect("report writer entered");
                    let _ = release_rx.recv_timeout(Duration::from_secs(20));
                    Ok(())
                }),
            );
            tokio::pin!(held);
            assert!(futures::poll!(held.as_mut()).is_pending());
        }
        entered_rx.await.expect("writer entered hold");

        let admitted = Instant::now() - Duration::from_secs(16);
        let (give_back, returned) = oneshot::channel();
        let mut stop = runtime.stop_admitted_giving_back(admitted, give_back);
        let failure = stop
            .wait()
            .await
            .clone()
            .expect_err("stuck writer leaves stop incomplete");
        assert!(!failure.directory_free);
        assert!(
            !root.path().join("data/spool/events-at-stop").exists(),
            "no stop record published while writer may still commit"
        );
        let text = failure
            .storage
            .as_deref()
            .expect("incomplete stop includes storage text");
        assert!(
            text.contains("run_stuck_alpha") && text.contains("run_stuck_beta"),
            "both affected runs must be named: {text}"
        );

        release_tx.send(()).expect("release held writer");
        drop(claims);
        drop(returned.await.expect("settled stop returns directory"));
        drop(
            DataDir::acquire(&root.path().join("data"), &tests::holder())
                .expect("directory free after writer released"),
        );
    }
}
