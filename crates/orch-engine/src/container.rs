//! Dependency wiring.
//!
//! Two tiers: [`Engine`] (stores + services) for the read-only
//! commands and [`FullEngine`] (+ orchestrator, adapters, process manager,
//! template engine, skill loader, workspace manager, doctor) for `run`, `tui`,
//! `doctor` and `serve`.
//!
//! The split is kept for structural fidelity and because it documents which
//! commands may mutate state. **No lazy-initialization machinery is added**:
//! in Rust there are no dynamic imports to avoid, so each tier simply
//! constructs what it needs (ARCHITECTURE §7).

#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "inactive T12 assembly awaits full acceptance")]
pub(crate) mod assembly;
pub mod commit;
pub(crate) mod finish_spool;
/// The one held-launch image every engine unit-test fixture launches from.
#[cfg(test)]
#[path = "../tests/common/held_image.rs"]
pub(crate) mod held_image;
pub mod operation;
mod tracked;
#[cfg(target_os = "linux")]
pub use assembly::{
    AttachmentCustody, CancelTask, JoinedRequestHandle, LaunchError, LaunchKind, LaunchTicket,
    Launched, NativeCompletion, NativeDispatch, NativeDispatchError, NativeEvents,
    NativeFacade as NativePeerOwner, NativeJob, NativeReadError, NativeRemoteDispatch,
    NativeRemoteError, NativeRemoteOutcome, NativeRuntime, NativeShutdown, NativeStop,
    NativeStopError, PrunePreview, PrunePreviewError, PruneSession, Round, RoundResult,
    SnapshotWork, StartupReceipt, StartupSaveError, StatusSuppliers, StopPart, StopReporter,
    TaskCancelled, preview_event_prune,
};
pub use operation::{OperationBoundary, OperationOutcome};

#[cfg(test)]
pub(crate) fn tracked_test_runs(
    store: std::sync::Arc<dyn orch_core::storage::RunStore>,
    boundary: std::sync::Arc<OperationBoundary>,
) -> std::sync::Arc<dyn orch_core::storage::RunStore> {
    tracked::Tracked::wrap(store, boundary)
}

use std::path::PathBuf;
use std::sync::Arc;

use orch_core::adapter::AdapterRegistry;
use orch_core::clock::Clock;
use orch_core::error::{Error, Result};
use orch_core::ids::IdGenerator;
use orch_core::process::ProcessManager;
use orch_core::skills::SkillLoader;
use orch_core::storage::{
    AgentStore, ConfigStore, ContextStore, GlobalConfigStore, GoalStore, MessageStore, RunStore,
    StateStore, TaskStore, TeamStore,
};
use orch_core::template::TemplateEngine;
use orch_core::workspace::WorkspaceManager;
use orch_domain::{GlobalConfig, OrchestratorConfig, OrchestratorEvent};
use orch_infra::adapters::registry::build_registry_with_clock_spawn_domain_and_prompt_directory;
use orch_infra::blob::BlobHash as finish_spool_blob_hash;
use orch_infra::data_dir as finish_spool_infra;
use orch_infra::process::gate::SpawnDomain;
use orch_infra::sqlite::{SqliteStorage, SqliteTickSnapshot};
use orch_infra::storage::{
    FileAgentStore, FileConfigStore, FileContextStore, FileGlobalConfigStore, FileGoalStore,
    FileMessageStore, FileRunStore, FileStateStore, FileTaskStore, FileTeamStore, Paths,
};
use orch_infra::template::LiquidTemplateEngine;
use orch_infra::workspace::GitWorkspaceManager;
use orch_infra::{NanoIdGenerator, SystemClock};

use crate::agent_service::AgentService;
use crate::doctor_service::DoctorService;
use crate::events::EventBus;
use crate::goal_service::GoalService;
use crate::lock::{FileLock, ProjectLock};
use crate::message_service::MessageService;
use crate::orchestrator::{Orchestrator, OrchestratorDeps};
use crate::review_runner::{CommandRunner, ProcessCommandRunner};
use crate::run_service::RunService;
use crate::scheduler::stored::{RetryDeadline, RetryDeadlinePage, TickSnapshot, TickStore};
use crate::task_service::TaskService;
use crate::team_service::TeamService;

/// Explicit context maintenance over the same store used by engine readers.
/// Keeping the concrete handle here leaves the existing core store trait intact.
pub struct ContextService {
    store: Arc<FileContextStore>,
    boundary: Arc<OperationBoundary>,
}

impl ContextService {
    async fn ensure_index(&self) -> Result<()> {
        self.store.ensure_index().await
    }

    /// Remove expired entries. Reads only filter them; daemon maintenance calls this.
    pub async fn expire_now(&self) -> Result<Vec<String>> {
        self.boundary
            .with_source(
                commit::CommitSource::Expiry,
                self.boundary.store_write(async {
                    let added = self.boundary.note_store(commit::CommitStore::Context);
                    let keys = self.store.expire_now().await?;
                    if added && keys.is_empty() {
                        self.boundary
                            .discard_noop_store(commit::CommitStore::Context);
                    }
                    for key in &keys {
                        self.boundary.record_change(commit::CommitChange {
                            store: commit::CommitStore::Context,
                            id: Some(key.clone()),
                            action: commit::CommitAction::Deleted,
                            old: Some(commit::Membership::default()),
                            new: None,
                        });
                    }
                    Ok(keys)
                }),
            )
            .await
            .value
    }
}

/// Everything a read-only command needs.
pub struct Engine {
    pub paths: Paths,
    pub config: OrchestratorConfig,
    pub global_config: GlobalConfig,

    pub tasks: Arc<dyn TaskStore>,
    pub agents: Arc<dyn AgentStore>,
    pub runs: Arc<dyn RunStore>,
    pub state: Arc<dyn StateStore>,
    pub config_store: Arc<dyn ConfigStore>,
    pub global_config_store: Arc<dyn GlobalConfigStore>,
    pub context: Arc<dyn ContextStore>,
    pub context_service: Arc<ContextService>,
    pub messages: Arc<dyn MessageStore>,
    pub goals: Arc<dyn GoalStore>,
    pub teams: Arc<dyn TeamStore>,

    pub events: Arc<EventBus>,
    pub clock: Arc<dyn Clock>,
    pub ids: Arc<dyn IdGenerator>,

    pub task_service: Arc<TaskService>,
    pub agent_service: Arc<AgentService>,
    pub run_service: Arc<RunService>,
    pub message_service: Arc<MessageService>,
    pub goal_service: Arc<GoalService>,
    pub team_service: Arc<TeamService>,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("paths", &self.paths)
            .field("project", &self.config.project.name)
            .finish_non_exhaustive()
    }
}

/// The full tier: everything in [`Engine`] plus the machinery that runs agents.
pub struct FullEngine {
    pub engine: Engine,
    pub processes: Arc<dyn ProcessManager>,
    pub adapters: Arc<AdapterRegistry>,
    pub workspace: Arc<dyn WorkspaceManager>,
    pub templates: Arc<dyn TemplateEngine>,
    pub skills: Arc<dyn SkillLoader>,
    pub lock: Arc<dyn ProjectLock>,
    pub doctor_service: Arc<DoctorService<Arc<dyn CommandRunner>>>,
    pub orchestrator: Arc<Orchestrator>,
}

impl FullEngine {
    /// Recover execution state and rebuild missing/corrupt store indexes
    /// before the listener admits a session. Invalid context entities are reported
    /// without blocking recovery (R11).
    pub async fn daemon_initialize(&self) -> Result<()> {
        self.operation_boundary().enable_store_operations();
        self.orchestrator.daemon_initialize().await?;
        self.operation_boundary()
            .run(false, async {
                self.tasks.list(&Default::default()).await?;
                self.agents.list().await?;
                self.orchestrator.execution_history().await?;
                self.goals.list(&Default::default()).await?;
                self.teams.list().await?;
                self.messages.list().await?;
                if let Err(error) = self.context_service.ensure_index().await {
                    // R11 keeps malformed context entities nonfatal. The scan
                    // publishes nothing on parse failure; I/O errors still gate READY.
                    if matches!(error, Error::Serde { .. }) {
                        self.events.emit(OrchestratorEvent::OrchestratorError {
                            error: "Context index rebuild skipped: invalid context entity".into(),
                            context: "context index rebuild".into(),
                            fatal: false,
                        });
                    } else {
                        return Err(error);
                    }
                }

                Ok(())
            })
            .await
            .value
    }

    pub fn operation_boundary(&self) -> Arc<OperationBoundary> {
        self.events.operation_boundary()
    }

    /// Refresh future launches without replacing process ownership or collectors.
    pub async fn refresh_config(&self) -> Result<OrchestratorConfig> {
        let config = self.config_store.read().await?;
        self.task_service.refresh_config(config.clone());
        self.agent_service.refresh_config(config.clone());
        self.orchestrator.refresh_config(config.clone());
        Ok(config)
    }
}

impl std::fmt::Debug for FullEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullEngine")
            .field("engine", &self.engine)
            .field("adapters", &self.adapters.kinds())
            .finish_non_exhaustive()
    }
}

impl std::ops::Deref for FullEngine {
    type Target = Engine;

    fn deref(&self) -> &Engine {
        &self.engine
    }
}

/// Seams a caller may replace. Production passes [`Default`]; tests pin the clock and the id
/// generator so output is exactly predictable (ARCHITECTURE §5.6).
pub struct EngineSeams {
    pub clock: Arc<dyn Clock>,
    pub ids: Arc<dyn IdGenerator>,
    /// Where `global.yml` lives, for a test that must not touch the real one.
    ///
    /// `None` keeps the production resolution: `ORCHESTRY_GLOBAL_CONFIG_PATH`,
    /// else `~/.orchestry/global.yml`. That default is machine-global, so a
    /// test using it writes the developer's own preferences — which is not
    /// hypothetical. Two tests in `orch-cli` did exactly that, and the user's
    /// `~/.orchestry/global.yml` was found holding `activity_filter:
    /// nonsense`, a literal from one of them.
    ///
    /// An env var is **not** a sufficient fix: it was first set through
    /// `[env]` in `.cargo/config.toml`, which cargo only loads when the
    /// working directory is inside the workspace — so the writer came straight
    /// back for any invocation from elsewhere. Verified by running the suite
    /// with a cwd outside the repo, which reproduced the file byte for byte.
    /// A seam the test passes explicitly cannot be bypassed that way.
    pub global_config_path: Option<PathBuf>,
    /// Private Claude prompt directory for full-tier adapters. `None` keeps
    /// production runtime/temp resolution; the light tier does not use it.
    pub claude_prompt_directory: Option<PathBuf>,
}

impl Default for EngineSeams {
    fn default() -> Self {
        EngineSeams {
            clock: Arc::new(SystemClock::new()),
            ids: Arc::new(NanoIdGenerator::new()),
            global_config_path: None,
            claude_prompt_directory: None,
        }
    }
}

/// Build the light tier. Fails with `NotInitializedError` (exit 3) when
/// `.orchestry/` is absent, which is why the check happens before anything
/// else is constructed.
pub async fn build_light(project_root: impl Into<PathBuf>) -> Result<Engine> {
    build_light_with(project_root, EngineSeams::default()).await
}

pub async fn build_light_with(
    project_root: impl Into<PathBuf>,
    seams: EngineSeams,
) -> Result<Engine> {
    let paths = Paths::new(project_root);
    let events = Arc::new(EventBus::new());
    let boundary = events.operation_boundary();
    paths.require_init().await?;

    let config_store: Arc<dyn ConfigStore> = Arc::new(FileConfigStore::new(paths.clone()));
    let global_config_store: Arc<dyn GlobalConfigStore> = match &seams.global_config_path {
        Some(path) => Arc::new(FileGlobalConfigStore::at(path.clone())),
        None => Arc::new(FileGlobalConfigStore::new()),
    };
    let mut config = config_store.read().await?;
    if config.peer.name.is_none() {
        let reservation = orch_infra::process::gate::reserve_spawn(
            orch_infra::process::gate::SpawnSite::Hostname,
        )
        .await;
        config.peer.name = Some(reservation.run(orch_infra::storage::remote::default_peer_name));
    }
    // The light tier does not read `global.yml`: `globalConfig` stays at its
    // default until the full tier loads it, and no read-only command
    // consults it.
    let global_config = orch_domain::default_global_config();

    let tasks: Arc<dyn TaskStore> = Arc::new(FileTaskStore::new(paths.clone()));
    let agents: Arc<dyn AgentStore> = Arc::new(FileAgentStore::new(paths.clone()));
    let runs: Arc<dyn RunStore> = Arc::new(FileRunStore::new(paths.clone()));
    let state: Arc<dyn StateStore> = Arc::new(FileStateStore::new(paths.clone()));
    let context_store = Arc::new(FileContextStore::new(
        paths.clone(),
        Arc::clone(&seams.clock),
    ));
    let context_service = Arc::new(ContextService {
        store: Arc::clone(&context_store),
        boundary: Arc::clone(&boundary),
    });
    let context: Arc<dyn ContextStore> = context_store;
    let messages: Arc<dyn MessageStore> = Arc::new(FileMessageStore::new(
        paths.clone(),
        Arc::clone(&seams.clock),
    ));
    let goals: Arc<dyn GoalStore> = Arc::new(FileGoalStore::new(paths.clone()));
    let teams: Arc<dyn TeamStore> = Arc::new(FileTeamStore::new(paths.clone()));
    let tasks: Arc<dyn TaskStore> = tracked::Tracked::wrap(tasks, boundary.clone());
    let agents: Arc<dyn AgentStore> = tracked::Tracked::wrap(agents, boundary.clone());
    let runs: Arc<dyn RunStore> = tracked::Tracked::wrap(runs, boundary.clone());
    let state: Arc<dyn StateStore> = tracked::Tracked::wrap(state, boundary.clone());
    let context: Arc<dyn ContextStore> = tracked::Tracked::wrap(context, boundary.clone());
    let messages: Arc<dyn MessageStore> = tracked::Tracked::wrap(messages, boundary.clone());
    let goals: Arc<dyn GoalStore> = tracked::Tracked::wrap(goals, boundary.clone());
    let teams: Arc<dyn TeamStore> = tracked::Tracked::wrap(teams, boundary.clone());
    let config_store: Arc<dyn ConfigStore> = tracked::Tracked::wrap(config_store, boundary.clone());
    let global_config_store: Arc<dyn GlobalConfigStore> =
        tracked::Tracked::wrap(global_config_store, boundary);

    let task_service = Arc::new(
        TaskService::new(
            Arc::clone(&tasks),
            Arc::clone(&agents),
            Arc::clone(&events),
            config.clone(),
            Arc::clone(&seams.clock),
            Arc::clone(&seams.ids),
            Some(paths.clone()),
        )
        .with_remote_directory(orch_infra::storage::remote::RemoteAgentDirectory::new(
            paths.clone(),
        )),
    );
    let agent_service = Arc::new(AgentService::new(
        Arc::clone(&agents),
        Arc::clone(&state),
        Arc::clone(&events),
        config.clone(),
        Arc::clone(&seams.ids),
    ));
    let run_service = Arc::new(RunService::new(
        Arc::clone(&runs),
        Arc::clone(&events),
        Arc::clone(&seams.clock),
        Arc::clone(&seams.ids),
    ));
    let message_service = Arc::new(
        MessageService::new(
            Arc::clone(&messages),
            Arc::clone(&agents),
            Arc::clone(&teams),
            Arc::clone(&events),
            Arc::clone(&seams.clock),
            Arc::clone(&seams.ids),
        )
        .with_remote_directory(orch_infra::storage::remote::RemoteAgentDirectory::new(
            paths.clone(),
        )),
    );
    let goal_service = Arc::new(GoalService::new(
        Arc::clone(&goals),
        Arc::clone(&events),
        Arc::clone(&seams.clock),
        Arc::clone(&seams.ids),
        Some(Arc::clone(&agent_service)),
        Some(Arc::clone(&task_service)),
        Some(Arc::clone(&context)),
    ));
    let team_service = Arc::new(TeamService::new(
        Arc::clone(&teams),
        Arc::clone(&agents),
        Arc::clone(&tasks),
        Arc::clone(&events),
        Arc::clone(&seams.clock),
        Arc::clone(&seams.ids),
    ));

    Ok(Engine {
        paths,
        config,
        global_config,
        tasks,
        agents,
        runs,
        state,
        config_store,
        global_config_store,
        context,
        context_service,
        messages,
        goals,
        teams,
        events,
        clock: seams.clock,
        ids: seams.ids,
        task_service,
        agent_service,
        run_service,
        message_service,
        goal_service,
        team_service,
    })
}

/// Build the full tier. Reads `~/.orchestry/global.yml`, which the light tier
/// deliberately skips.
pub async fn build_full(project_root: impl Into<PathBuf>) -> Result<FullEngine> {
    build_full_with(project_root, EngineSeams::default()).await
}

pub async fn build_full_with(
    project_root: impl Into<PathBuf>,
    seams: EngineSeams,
) -> Result<FullEngine> {
    build_full_internal(
        project_root.into(),
        seams,
        orch_domain::PeerConfig::default(),
        None,
        None,
        SpawnDomain::default(),
    )
    .await
}

pub async fn build_full_with_peer(
    project_root: impl Into<PathBuf>,
    peer: orch_domain::PeerConfig,
) -> Result<FullEngine> {
    build_full_internal(
        project_root.into(),
        EngineSeams::default(),
        peer,
        None,
        None,
        SpawnDomain::default(),
    )
    .await
}

/// Build with an injected process manager for agents, workspace git and
/// adapters. The caller passes a manager that
/// spawns from its start-time environment snapshot; its test harness passes a
/// scripted one.
pub async fn build_full_with_processes(
    project_root: impl Into<PathBuf>,
    seams: EngineSeams,
    peer: orch_domain::PeerConfig,
    processes: Arc<dyn ProcessManager>,
) -> Result<FullEngine> {
    build_full_internal(
        project_root.into(),
        seams,
        peer,
        Some(processes),
        None,
        SpawnDomain::default(),
    )
    .await
}

/// The daemon also supplies its command runner for doctor and automatic
/// review, so these children use the same startup snapshot as agent children.
pub async fn build_full_with_children(
    project_root: impl Into<PathBuf>,
    seams: EngineSeams,
    peer: orch_domain::PeerConfig,
    processes: Arc<dyn ProcessManager>,
    command_runner: Arc<dyn CommandRunner>,
) -> Result<FullEngine> {
    build_full_with_children_and_spawn_domain(
        project_root,
        seams,
        peer,
        processes,
        command_runner,
        SpawnDomain::default(),
    )
    .await
}

/// Assemble synthetic admission only with a ProcessManager that never forks.
/// Crate-internal real builders fail closed; external direct Command builders must never opt in.
/// Launch, GitWorkspaceManager git/rsync (preparation, cleanup, changed-files listing)
/// and OpenCode effort-wire probes share this domain; other real builders, including merge, stay global.
pub async fn build_full_with_children_and_spawn_domain(
    project_root: impl Into<PathBuf>,
    seams: EngineSeams,
    peer: orch_domain::PeerConfig,
    processes: Arc<dyn ProcessManager>,
    command_runner: Arc<dyn CommandRunner>,
    spawn_domain: SpawnDomain,
) -> Result<FullEngine> {
    build_full_internal(
        project_root.into(),
        seams,
        peer,
        Some(processes),
        Some(command_runner),
        spawn_domain,
    )
    .await
}

async fn build_full_internal(
    project_root: PathBuf,
    seams: EngineSeams,
    peer: orch_domain::PeerConfig,
    processes: Option<Arc<dyn ProcessManager>>,
    command_runner: Option<Arc<dyn CommandRunner>>,
    spawn_domain: SpawnDomain,
) -> Result<FullEngine> {
    let claude_prompt_directory = seams.claude_prompt_directory.clone();
    let mut engine = build_light_with(project_root.clone(), seams).await?;
    if peer.name.is_some() {
        engine.config.peer.name = peer.name;
    }
    if peer.listen.is_some() {
        engine.config.peer.listen = peer.listen;
    }
    engine.global_config = engine.global_config_store.read().await?;

    let processes: Arc<dyn ProcessManager> =
        processes.unwrap_or_else(|| Arc::new(orch_infra::process::SystemProcessManager));
    // Adapters stamp the events they parse out of a child's stdout, so they
    // get the injected clock too — otherwise the seam would reach every
    // timestamp except the ones the adapters actually read.
    let adapters = Arc::new(build_registry_with_clock_spawn_domain_and_prompt_directory(
        Arc::clone(&processes),
        Arc::clone(&engine.clock),
        spawn_domain.clone(),
        claude_prompt_directory,
    ));
    let workspace: Arc<dyn WorkspaceManager> = Arc::new(
        GitWorkspaceManager::new(
            project_root.clone(),
            engine.paths.root(),
            Arc::clone(&processes),
        )
        .with_spawn_domain(spawn_domain.clone()),
    );
    let templates: Arc<dyn TemplateEngine> = Arc::new(LiquidTemplateEngine::new());
    let skills: Arc<dyn SkillLoader> = Arc::new(orch_infra::skills::FileSkillLoader::new());
    let lock: Arc<dyn ProjectLock> = Arc::new(FileLock::new(engine.paths.lock_path()));
    let command_runner: Arc<dyn CommandRunner> =
        command_runner.unwrap_or_else(|| Arc::new(ProcessCommandRunner));
    let doctor_service = Arc::new(DoctorService::with_runner(
        Arc::clone(&adapters),
        project_root.clone(),
        Arc::clone(&command_runner),
    ));

    let orchestrator = Arc::new(Orchestrator::new(OrchestratorDeps {
        task_store: Arc::clone(&engine.tasks),
        agent_store: Arc::clone(&engine.agents),
        run_store: Arc::clone(&engine.runs),
        state_store: Arc::clone(&engine.state),
        adapters: Arc::clone(&adapters),
        workspace: Arc::clone(&workspace),
        templates: Arc::clone(&templates),
        processes: Arc::clone(&processes),
        events: Arc::clone(&engine.events),
        task_service: Arc::clone(&engine.task_service),
        agent_service: Arc::clone(&engine.agent_service),
        run_service: Arc::clone(&engine.run_service),
        clock: Arc::clone(&engine.clock),
        lock: Arc::clone(&lock),
        command_runner,
        config: engine.config.clone(),
        project_root,
        context_store: Some(Arc::clone(&engine.context)),
        message_service: Some(Arc::clone(&engine.message_service)),
        goal_store: Some(Arc::clone(&engine.goals)),
        skill_loader: Some(Arc::clone(&skills)),
    }));
    if spawn_domain.is_process() {
        orchestrator
            .set_spawn_admission(Arc::new(orch_infra::process::gate::ProcessSpawnAdmission));
    } else {
        orchestrator.set_spawn_admission(Arc::new(spawn_domain));
    }
    orchestrator.set_config_store(Arc::clone(&engine.config_store));
    orchestrator.set_context_service(Arc::clone(&engine.context_service));

    Ok(FullEngine {
        engine,
        processes,
        adapters,
        workspace,
        templates,
        skills,
        lock,
        doctor_service,
        orchestrator,
    })
}

/// Both tiers, and the orchestrator, must be movable and shareable across
/// threads.
///
/// This is load-bearing rather than hygiene: the TUI's facade is
/// **synchronous** while every service here is `async`, and `orch-cli` already
/// runs `dispatch` inside `Runtime::block_on`. So the draw loop has to live on
/// a thread that is *not* driving the runtime — `Handle::block_on` panics on
/// one that is — which means the engine gets moved onto a plain
/// `std::thread`. A stray `Rc` or `RefCell` anywhere in the container would
/// make that impossible, and the error would land on whoever wires the TUI
/// rather than on whoever introduced it. Hence a static assertion here.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync + 'static>() {}
    assert_send_sync::<Engine>();
    assert_send_sync::<FullEngine>();
    assert_send_sync::<Orchestrator>();
    assert_send_sync::<EngineSeams>();
};

/// SQLite's side of the scheduler's tick seam: its own deadline page on the
/// snapshot that answers the tick's other reads.
#[async_trait::async_trait]
impl TickSnapshot for SqliteTickSnapshot {
    fn rows(&self) -> &dyn orch_core::store::ReadSnapshot {
        SqliteTickSnapshot::rows(self)
    }

    async fn retry_deadlines(
        &self,
        after: Option<&orch_core::store::retries::RetryCursor>,
        limit: usize,
    ) -> std::result::Result<RetryDeadlinePage, orch_core::store::StoreError> {
        let page = SqliteTickSnapshot::retry_deadlines(self, after, limit).await?;
        Ok(RetryDeadlinePage {
            rows: page
                .rows
                .into_iter()
                .map(|row| RetryDeadline {
                    task: row.task,
                    due_at: row.due_at,
                })
                .collect(),
            next: page.next,
        })
    }
}

#[async_trait::async_trait]
impl TickStore for SqliteStorage {
    async fn tick_snapshot(
        &self,
        caller: orch_core::store::Caller,
    ) -> std::result::Result<Box<dyn TickSnapshot>, orch_core::store::StoreError> {
        Ok(Box::new(self.read_tick(caller).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::storage::{GoalFilter, TaskFilter};
    use orch_domain::{CreateAgentInput, CreateGoalInput, CreateTaskInput, CreateTeamInput};

    /// An initialized project: just the `.orchestry/` directory, which is
    /// what `require_init` checks for.
    fn initialized() -> tempfile::TempDir {
        let temp = tempfile::tempdir().expect("tempdir");
        orch_infra::storage::fs_utils::clear_ensured_dirs();
        std::fs::create_dir_all(Paths::new(temp.path()).root()).expect("create .orchestry");
        temp
    }

    fn deterministic_seams() -> EngineSeams {
        EngineSeams {
            clock: Arc::new(orch_core::test_support::FixedClock::at(0)),
            ids: Arc::new(orch_core::test_support::SeqIdGenerator::new()),
            // Left at the default here because these cases only build the
            // light tier, which does not construct the global-config store.
            // Anything reading or writing `global.yml` must set it.
            global_config_path: None,
            claude_prompt_directory: None,
        }
    }

    #[tokio::test]
    async fn build_light_fails_with_exit_3_in_an_uninitialized_directory() {
        let temp = tempfile::tempdir().unwrap();
        let err = build_light(temp.path()).await.expect_err("not initialized");
        assert_eq!(err.exit_code(), 3);
        assert_eq!(err.to_string(), "Not initialized");
    }

    #[tokio::test]
    async fn build_full_fails_the_same_way() {
        let temp = tempfile::tempdir().unwrap();
        let err = build_full(temp.path()).await.expect_err("not initialized");
        assert_eq!(err.exit_code(), 3);
    }

    #[tokio::test]
    async fn build_light_wires_services_against_the_real_stores() {
        let temp = initialized();

        let engine = build_light(temp.path()).await.unwrap();
        // Defaults came from the (absent) config file.
        assert_eq!(engine.config.project.name, "my-project");

        let task = engine
            .task_service
            .create(CreateTaskInput {
                title: "Do it".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(task.id.starts_with("tsk_"));

        // It went through the file store, so a fresh engine sees it.
        let engine = build_light(temp.path()).await.unwrap();
        let tasks = engine
            .task_service
            .list(&TaskFilter::default())
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].title, "Do it");
    }

    #[tokio::test]
    async fn every_light_service_shares_one_set_of_stores() {
        let temp = initialized();
        let engine = build_light(temp.path()).await.unwrap();

        let agent = engine
            .agent_service
            .create(CreateAgentInput {
                name: "shelly".into(),
                adapter: "shell".into(),
                command: Some("echo hi".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let task = engine
            .task_service
            .create(CreateTaskInput {
                title: "Do it".into(),
                assignee: Some(agent.name.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        // The task service resolved the name through the agent store the
        // agent service had just written.
        assert_eq!(task.assignee.as_deref(), Some(agent.id.as_str()));

        let team = engine
            .team_service
            .create(CreateTeamInput {
                name: "core".into(),
                lead_agent_id: agent.id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(team.lead_agent_id, agent.id);
        engine
            .team_service
            .add_task(&team.id, &task.id)
            .await
            .unwrap();

        let goal = engine
            .goal_service
            .create(CreateGoalInput {
                title: "Ship".into(),
                assignee: Some(agent.id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        // The goal's autonomous side effect reached the agent store.
        assert_eq!(
            engine
                .agents
                .get(&agent.id)
                .await
                .unwrap()
                .unwrap()
                .autonomous,
            Some(true)
        );

        let messages = engine
            .message_service
            .send(orch_domain::CreateMessageInput {
                channel: orch_domain::MessageChannel::Direct,
                from_agent_id: "cli".into(),
                to_agent_id: Some(agent.id.clone()),
                subject: "hi".into(),
                body: "there".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);

        // And a fresh engine reads all of it back off disk.
        let reopened = build_light(temp.path()).await.unwrap();
        assert_eq!(reopened.team_service.list().await.unwrap().len(), 1);
        assert_eq!(
            reopened.goal_service.get(&goal.id).await.unwrap().title,
            "Ship"
        );
        assert_eq!(reopened.message_service.list_all().await.unwrap().len(), 1);
        assert_eq!(
            reopened
                .goal_service
                .list(&GoalFilter::default())
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn seams_are_injectable_so_ids_and_timestamps_are_predictable() {
        let temp = initialized();
        let engine = build_light_with(temp.path(), deterministic_seams())
            .await
            .unwrap();

        let task = engine
            .task_service
            .create(CreateTaskInput {
                title: "t".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(task.id, "tsk_0000001");
        assert_eq!(task.created_at, "1970-01-01T00:00:00.000Z");
    }

    #[tokio::test]
    async fn build_full_registers_the_eight_adapters_in_contract_order() {
        let temp = initialized();
        let full = build_full(temp.path()).await.unwrap();

        assert_eq!(
            full.adapters.kinds(),
            orch_infra::adapters::REGISTRATION_ORDER.to_vec()
        );
    }

    #[tokio::test]
    async fn build_full_shares_one_event_bus_with_the_light_tier() {
        let temp = initialized();
        let full = build_full(temp.path()).await.unwrap();

        let mut sub = full.events.subscribe();
        full.task_service
            .create(CreateTaskInput {
                title: "Do it".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(sub.try_drain().len(), 1);
    }

    #[tokio::test]
    async fn build_full_locks_over_the_projects_own_lock_file() {
        let temp = initialized();
        let full = build_full(temp.path()).await.unwrap();

        assert!(!full.orchestrator.is_owner());
        assert!(full.lock.acquire().await.acquired);
        assert!(full.paths.lock_path().exists());
        full.lock.release().await;
        assert!(!full.paths.lock_path().exists());
    }

    #[tokio::test]
    async fn the_full_tier_derefs_to_the_light_one() {
        let temp = initialized();
        let full = build_full(temp.path()).await.unwrap();
        // `full.config` reaches `full.engine.config`, so a caller that only
        // needs the light tier does not have to know about the split.
        assert_eq!(full.config.project.name, "my-project");
        assert_eq!(full.paths.root(), Paths::new(temp.path()).root());
    }

    #[tokio::test]
    async fn service_cancel_stops_a_live_child_owned_by_the_full_engine() {
        use orch_core::process::{Signal, SpawnOptions};
        use orch_core::test_support::{make_agent, make_run, make_task};
        use orch_domain::{AgentStatus, RunStatus, TaskStatus};

        struct Cleanup(Arc<dyn ProcessManager>, u32);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                self.0.kill(self.1, Signal::Kill);
            }
        }

        let temp = initialized();
        let full = build_full_with(
            temp.path(),
            EngineSeams {
                global_config_path: Some(temp.path().join("global.yml")),
                ..deterministic_seams()
            },
        )
        .await
        .unwrap();
        let task = orch_domain::Task {
            status: TaskStatus::InProgress,
            ..make_task()
        };
        let agent = orch_domain::Agent {
            status: AgentStatus::Running,
            ..make_agent()
        };
        let run = orch_domain::Run {
            task_id: task.id.clone(),
            status: RunStatus::Running,
            ..make_run()
        };
        full.tasks.save(&task).await.unwrap();
        full.agents.save(&agent).await.unwrap();
        full.runs.save(&run).await.unwrap();
        let child = full
            .processes
            .spawn(
                "sleep",
                &["60".into()],
                SpawnOptions {
                    cwd: temp.path().to_path_buf(),
                    ..Default::default()
                },
            )
            .unwrap();
        let cleanup = Cleanup(Arc::clone(&full.processes), child.pid);
        let mut state = orch_domain::OrchestratorState::default();
        state.running.insert(
            task.id.clone(),
            orch_domain::RunningEntry {
                run_id: run.id.clone(),
                agent_id: agent.id.clone(),
                pid: child.pid,
                started_at: full.clock.now_iso(),
                last_event_at: full.clock.now_iso(),
                task_id: task.id.clone(),
                remote: None,
            },
        );
        full.state.write(&state).await.unwrap();
        assert!(full.processes.is_alive(child.pid));
        let cancelled = full.task_service.cancel(&task.id).await.unwrap();
        assert_eq!(cancelled.status, TaskStatus::Cancelled);
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), child.exit.wait())
            .await
            .expect("child should exit after service cancellation");
        assert!(!outcome.success());
        assert!(!full.processes.is_alive(child.pid));
        assert!(full.state.read().await.unwrap().running.is_empty());
        assert_eq!(
            full.runs.get(&run.id).await.unwrap().unwrap().status,
            RunStatus::Cancelled
        );
        assert_eq!(
            full.agents.get(&agent.id).await.unwrap().unwrap().status,
            AgentStatus::Idle
        );
        drop(cleanup);
    }

    #[tokio::test]
    async fn context_reads_leave_expiry_to_the_explicit_engine_step() {
        let temp = initialized();
        let clock = Arc::new(orch_core::test_support::FixedClock::at(1_760_000_000_000));
        let engine = build_light_with(
            temp.path(),
            EngineSeams {
                clock: Arc::clone(&clock) as Arc<dyn Clock>,
                ..deterministic_seams()
            },
        )
        .await
        .unwrap();
        engine
            .context
            .set("expired", "value", Some(1000))
            .await
            .unwrap();
        engine.context.set("kept", "value", None).await.unwrap();
        let path = engine.paths.context_path("expired").unwrap();
        let before = tokio::fs::read(&path).await.unwrap();
        clock.advance_ms(1001);
        assert!(engine.context.get("expired").await.unwrap().is_none());
        assert_eq!(engine.context.list().await.unwrap().len(), 1);
        assert_eq!(tokio::fs::read(&path).await.unwrap(), before);
        assert_eq!(
            engine.context_service.expire_now().await.unwrap(),
            vec!["expired"]
        );
        assert!(!path.exists());
        assert!(
            engine
                .context_service
                .expire_now()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn an_empty_context_read_creates_no_files_or_directories() {
        let temp = initialized();
        let engine = build_light(temp.path()).await.unwrap();
        assert!(engine.context.get("missing").await.unwrap().is_none());
        assert!(engine.context.list().await.unwrap().is_empty());
        assert!(engine.context.get_all().await.unwrap().is_empty());
        assert!(!engine.paths.context_dir().exists());
    }

    #[tokio::test]
    async fn watch_starts_with_malformed_context_and_missing_index() {
        for corrupt_index in [false, true] {
            let temp = initialized();
            let paths = Paths::new(temp.path());
            std::fs::create_dir_all(paths.context_dir()).unwrap();
            let bad = paths.context_dir().join("bad.json");
            std::fs::write(&bad, "malformed json").unwrap();
            let index = paths.context_dir().join("_index.json");
            if corrupt_index {
                std::fs::write(&index, "malformed index").unwrap();
            }
            let full = build_full_with(
                temp.path(),
                EngineSeams {
                    global_config_path: Some(temp.path().join("global.yml")),
                    ..deterministic_seams()
                },
            )
            .await
            .unwrap();
            let mut agent = orch_core::test_support::make_agent();
            agent.status = orch_domain::AgentStatus::Running;
            full.agents.save(&agent).await.unwrap();
            let mut events = full.events.subscribe();

            let started = full
                .orchestrator
                .start_watch(crate::WatchOptions {
                    skip_autonomous_seeding: true,
                    handle_signals: false,
                })
                .await;
            let status = full.agents.get(&agent.id).await.unwrap().unwrap().status;
            let observed = events.try_drain();
            full.orchestrator.stop().await.unwrap();

            started.expect("corrupt context must not prevent an idle watch from starting");
            assert_eq!(status, orch_domain::AgentStatus::Idle, "reconcile ran");
            assert!(observed.iter().any(|event| matches!(
                event.as_ref(),
                orch_domain::OrchestratorEvent::OrchestratorError {
                    error, context, fatal: false,
                } if context == "context expiry" && error.contains("bad.json")
            )));
            assert_eq!(std::fs::read_to_string(&bad).unwrap(), "malformed json");
            assert_eq!(index.exists(), corrupt_index);
        }
    }

    #[tokio::test]
    async fn the_full_engine_expires_context_on_an_explicit_tick() {
        let temp = initialized();
        let clock = Arc::new(orch_core::test_support::FixedClock::at(1_760_000_000_000));
        let full = build_full_with(
            temp.path(),
            EngineSeams {
                clock: Arc::clone(&clock) as Arc<dyn Clock>,
                global_config_path: Some(temp.path().join("global.yml")),
                ..deterministic_seams()
            },
        )
        .await
        .unwrap();
        full.context
            .set("expired", "value", Some(1000))
            .await
            .unwrap();
        clock.advance_ms(1001);
        let path = full.paths.context_path("expired").unwrap();
        assert!(full.context.list().await.unwrap().is_empty());
        assert!(path.exists());
        full.orchestrator
            .start_watch(crate::WatchOptions {
                skip_autonomous_seeding: true,
                handle_signals: false,
            })
            .await
            .unwrap();
        let removed = !path.exists();
        full.orchestrator.stop().await.unwrap();
        assert!(
            removed,
            "initial tick should run explicit context maintenance"
        );
    }
}

#[cfg(test)]
mod commit_store_tests {
    use super::commit::*;
    use super::*;
    use std::sync::Mutex;

    #[tokio::test]
    async fn store_writers_capture_create_reassign_delete_and_singleton() {
        let temp = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(temp.path().join(".orchestry"))
            .await
            .unwrap();
        let engine = build_light_with(
            temp.path(),
            EngineSeams {
                global_config_path: Some(temp.path().join("global.yml")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let sink = records.clone();
        engine
            .events
            .operation_boundary()
            .set_publisher(Some(Arc::new(move |p| {
                if let Publication::Commit(record) = p {
                    sink.lock().unwrap().push(record.clone());
                }
            })));
        let mut task = engine
            .task_service
            .create(orch_domain::CreateTaskInput {
                title: "metadata".into(),
                goal_id: Some("goal_old".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        task.goal_id = Some("goal_new".into());
        task.assignee = Some("agent_new".into());
        engine.tasks.save(&task).await.unwrap();
        engine.tasks.delete(&task.id).await.unwrap();
        engine
            .state
            .write(&orch_domain::OrchestratorState::default())
            .await
            .unwrap();
        let records = records.lock().unwrap();
        assert_eq!(
            records.len(),
            4,
            "every store write must be observable without an RPC"
        );
        let change = &records[0].changes[0];
        assert_eq!(change.id.as_deref(), Some(task.id.as_str()));
        assert_eq!(change.action, CommitAction::Created);
        assert_eq!(records[1].changes[0].action, CommitAction::Updated);
        assert_eq!(
            records[1].changes[0]
                .old
                .as_ref()
                .unwrap()
                .goal_id
                .as_deref(),
            Some("goal_old")
        );
        assert_eq!(
            records[1].changes[0]
                .new
                .as_ref()
                .unwrap()
                .goal_id
                .as_deref(),
            Some("goal_new")
        );
        assert_eq!(records[2].changes[0].action, CommitAction::Deleted);
        assert_eq!(
            records[2].changes[0]
                .old
                .as_ref()
                .unwrap()
                .agent_id
                .as_deref(),
            Some("agent_new")
        );
        assert_eq!(
            records[3].changes,
            vec![CommitChange::store_wide(CommitStore::State)]
        );
    }
    /// Exercise every mutation offered by the core store traits. Runs have
    /// no delete method; config/state/global are singleton updates.
    #[tokio::test]
    async fn all_core_store_mutations_publish_identity_only_changes() {
        use orch_domain::*;
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join(".orchestry")).unwrap();
        let engine = build_light_with(
            temp.path(),
            EngineSeams {
                global_config_path: Some(temp.path().join("global.yml")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut task = engine
            .task_service
            .create(CreateTaskInput {
                title: "matrix".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut agent = engine
            .agent_service
            .create(CreateAgentInput {
                name: "matrix".into(),
                adapter: "shell".into(),
                command: Some("exit 0".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut goal = engine
            .goal_service
            .create(CreateGoalInput {
                title: "matrix".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut team = engine
            .team_service
            .create(CreateTeamInput {
                name: "matrix".into(),
                lead_agent_id: agent.id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        task.id = "task_matrix".into();
        agent.id = "agent_matrix".into();
        goal.id = "goal_matrix".into();
        team.id = "team_matrix".into();
        engine
            .messages
            .save(&orch_domain::Message {
                id: "message_expired".into(),
                channel: MessageChannel::Direct,
                from_agent_id: "sender".into(),
                to_agent_id: Some("recipient".into()),
                subject: String::new(),
                body: String::new(),
                reply_to: None,
                created_at: engine.clock.now_iso(),
                expires_at: Some("2000-01-01T00:00:00.000Z".into()),
                status: MessageStatus::Pending,
                delivered_at: None,
                team_id: None,
            })
            .await
            .unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let sink = records.clone();
        engine
            .events
            .operation_boundary()
            .set_publisher(Some(Arc::new(move |p| {
                if let Publication::Commit(record) = p {
                    sink.lock().unwrap().push(record.clone());
                }
            })));
        let mut expected = Vec::new();
        macro_rules! mutation {
            ($write:expr, $store:ident, $id:expr, $action:ident) => {{
                $write.await.unwrap();
                expected.push((CommitStore::$store, $id, CommitAction::$action));
            }};
        }
        mutation!(
            engine.tasks.save(&task),
            Tasks,
            Some("task_matrix"),
            Created
        );
        task.title = "updated".into();
        mutation!(
            engine.tasks.save(&task),
            Tasks,
            Some("task_matrix"),
            Updated
        );
        mutation!(
            engine.tasks.delete(&task.id),
            Tasks,
            Some("task_matrix"),
            Deleted
        );
        mutation!(
            engine.agents.save(&agent),
            Agents,
            Some("agent_matrix"),
            Created
        );
        agent.name = "updated".into();
        mutation!(
            engine.agents.save(&agent),
            Agents,
            Some("agent_matrix"),
            Updated
        );
        mutation!(
            engine.agents.delete(&agent.id),
            Agents,
            Some("agent_matrix"),
            Deleted
        );
        mutation!(
            engine.goals.save(&goal),
            Goals,
            Some("goal_matrix"),
            Created
        );
        goal.title = "updated".into();
        mutation!(
            engine.goals.save(&goal),
            Goals,
            Some("goal_matrix"),
            Updated
        );
        mutation!(
            engine.goals.delete(&goal.id),
            Goals,
            Some("goal_matrix"),
            Deleted
        );
        mutation!(
            engine.teams.save(&team),
            Teams,
            Some("team_matrix"),
            Created
        );
        team.name = "updated".into();
        mutation!(
            engine.teams.save(&team),
            Teams,
            Some("team_matrix"),
            Updated
        );
        mutation!(
            engine.teams.delete(&team.id),
            Teams,
            Some("team_matrix"),
            Deleted
        );
        let mut message = Message {
            id: "message_matrix".into(),
            channel: MessageChannel::Direct,
            from_agent_id: "sender_old".into(),
            to_agent_id: Some("recipient_old".into()),
            subject: "private-canary".into(),
            body: "private-canary".into(),
            created_at: engine.clock.now_iso(),
            expires_at: None,
            status: MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
            reply_to: None,
        };
        mutation!(
            engine.messages.save(&message),
            Messages,
            Some("message_matrix"),
            Created
        );
        message.to_agent_id = Some("recipient_new".into());
        mutation!(
            engine.messages.save(&message),
            Messages,
            Some("message_matrix"),
            Updated
        );
        mutation!(
            engine.messages.mark_delivered(&message.id),
            Messages,
            Some("message_matrix"),
            Updated
        );
        mutation!(
            engine.messages.delete(&message.id),
            Messages,
            Some("message_matrix"),
            Deleted
        );
        mutation!(engine.messages.purge_expired(), Messages, None, Updated);
        assert!(
            engine
                .messages
                .get("message_expired")
                .await
                .unwrap()
                .is_none()
        );
        mutation!(
            engine.context.set("matrix", "private-canary", None),
            Context,
            Some("matrix"),
            Created
        );
        mutation!(
            engine.context.set("matrix", "changed", None),
            Context,
            Some("matrix"),
            Updated
        );
        mutation!(
            engine.context.delete("matrix"),
            Context,
            Some("matrix"),
            Deleted
        );
        let mut run = Run {
            id: "run_matrix".into(),
            task_id: "task_matrix".into(),
            agent_id: "agent_old".into(),
            attempt: 1,
            status: RunStatus::Running,
            started_at: engine.clock.now_iso(),
            workspace_path: String::new(),
            prompt: "private-canary".into(),
            finished_at: None,
            pid: None,
            process_start: None,
            error: None,
            error_kind: None,
            tokens: None,
        };
        mutation!(engine.runs.save(&run), Runs, Some("run_matrix"), Created);
        run.agent_id = "agent_new".into();
        mutation!(engine.runs.save(&run), Runs, Some("run_matrix"), Updated);
        mutation!(
            engine.runs.append_event(
                &run.id,
                &RunEvent {
                    timestamp: engine.clock.now_iso(),
                    event_type: RunEventType::Done,
                    data: serde_json::json!({}),
                }
            ),
            Runs,
            None,
            Updated
        );
        mutation!(
            engine.state.write(&OrchestratorState::default()),
            State,
            None,
            Updated
        );
        mutation!(
            engine.state.write(&OrchestratorState::default()),
            State,
            None,
            Updated
        );
        mutation!(
            engine.config_store.write(&OrchestratorConfig::default()),
            Config,
            None,
            Updated
        );
        mutation!(
            engine.config_store.set("concurrency", serde_json::json!(2)),
            Config,
            None,
            Updated
        );
        mutation!(
            engine.global_config_store.write(&GlobalConfig::default()),
            Config,
            None,
            Updated
        );
        let records = records.lock().unwrap();
        assert_eq!(
            records.len(),
            expected.len(),
            "one commit per actual store mutation"
        );
        for (index, (record, (store, id, action))) in records.iter().zip(expected).enumerate() {
            assert_eq!(record.commit_seq, records[0].commit_seq + index as u64);
            assert!(!record.store_set_uncertain);
            assert_eq!(record.source, CommitSource::Internal);
            assert_eq!(record.changes.len(), 1);
            let change = &record.changes[0];
            assert_eq!(
                (change.store, change.id.as_deref(), change.action),
                (store, id, action)
            );
        }
        assert_eq!(
            records[13].changes[0]
                .old
                .as_ref()
                .unwrap()
                .recipient_id
                .as_deref(),
            Some("recipient_old")
        );
        assert_eq!(
            records[13].changes[0]
                .new
                .as_ref()
                .unwrap()
                .recipient_id
                .as_deref(),
            Some("recipient_new")
        );
        assert_eq!(
            records[21].changes[0]
                .old
                .as_ref()
                .unwrap()
                .agent_id
                .as_deref(),
            Some("agent_old")
        );
        assert_eq!(
            records[21].changes[0]
                .new
                .as_ref()
                .unwrap()
                .agent_id
                .as_deref(),
            Some("agent_new")
        );
        assert!(!format!("{records:?}").contains("private-canary"));
    }

    #[tokio::test]
    async fn partial_entity_write_still_publishes_its_known_store() {
        let temp = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(temp.path().join(".orchestry"))
            .await
            .unwrap();
        let engine = build_light_with(
            temp.path(),
            EngineSeams {
                global_config_path: Some(temp.path().join("global.yml")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut task = engine
            .task_service
            .create(orch_domain::CreateTaskInput {
                title: "before".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let index = temp.path().join(".orchestry/tasks/_index.json");
        tokio::fs::remove_file(&index).await.unwrap();
        tokio::fs::create_dir(&index).await.unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let sink = records.clone();
        engine
            .events
            .operation_boundary()
            .set_publisher(Some(Arc::new(move |p| {
                if let Publication::Commit(record) = p {
                    sink.lock().unwrap().push(record.clone());
                }
            })));
        task.title = "partially committed".into();
        assert!(engine.tasks.save(&task).await.is_err());
        assert_eq!(
            engine.tasks.get(&task.id).await.unwrap().unwrap().title,
            "partially committed"
        );
        let records = records.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert!(
            !records[0].store_set_uncertain,
            "the failed index write has a known store"
        );
        assert_eq!(records[0].changes[0].store, CommitStore::Tasks);
    }

    #[tokio::test]
    async fn context_expiry_is_a_typed_internal_delete() {
        let temp = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(temp.path().join(".orchestry"))
            .await
            .unwrap();
        let clock = Arc::new(orch_core::test_support::FixedClock::new());
        let engine = build_light_with(
            temp.path(),
            EngineSeams {
                clock: clock.clone(),
                global_config_path: Some(temp.path().join("global.yml")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        engine
            .context
            .set("expires", "secret-canary", Some(1))
            .await
            .unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let sink = records.clone();
        engine
            .events
            .operation_boundary()
            .set_publisher(Some(Arc::new(move |p| {
                if let Publication::Commit(record) = p {
                    sink.lock().unwrap().push(record.clone());
                }
            })));
        clock.advance_ms(2);
        assert_eq!(
            engine.context_service.expire_now().await.unwrap(),
            vec!["expires"]
        );
        let records = records.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].source, CommitSource::Expiry);
        assert_eq!(records[0].changes[0].id.as_deref(), Some("expires"));
        assert_eq!(records[0].changes[0].action, CommitAction::Deleted);
        assert!(!format!("{:?}", records[0]).contains("secret-canary"));
    }
    #[tokio::test]
    async fn idle_expiry_does_not_publish_a_periodic_invalidation() {
        let temp = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(temp.path().join(".orchestry"))
            .await
            .unwrap();
        let engine = build_light_with(
            temp.path(),
            EngineSeams {
                global_config_path: Some(temp.path().join("global.yml")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let sink = records.clone();
        engine
            .events
            .operation_boundary()
            .set_publisher(Some(Arc::new(move |p| {
                if let Publication::Commit(record) = p {
                    sink.lock().unwrap().push(record.clone());
                }
            })));
        assert!(
            engine
                .context_service
                .expire_now()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            records.lock().unwrap().is_empty(),
            "idle maintenance must not make subscribers poll"
        );
    }
    #[tokio::test]
    async fn zero_maintenance_retracts_only_its_own_declaration() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join(".orchestry")).unwrap();
        let engine = build_light_with(
            temp.path(),
            EngineSeams {
                global_config_path: Some(temp.path().join("global.yml")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let boundary = engine.events.operation_boundary();
        let records = Arc::new(Mutex::new(Vec::new()));
        let sink = records.clone();
        boundary.set_publisher(Some(Arc::new(move |p| {
            if let Publication::Commit(record) = p {
                sink.lock().unwrap().push(record.clone());
            }
        })));
        let before = boundary.current_commit_seq();
        assert_eq!(engine.messages.purge_expired().await.unwrap(), 0);
        assert_eq!(
            boundary.current_commit_seq(),
            before,
            "zero purge is not a write"
        );
        for store in [CommitStore::Messages, CommitStore::Context] {
            for recorded in [false, true] {
                boundary
                    .run(false, async {
                        if recorded {
                            boundary.record_change(CommitChange::store_wide(store));
                        } else {
                            boundary.note_store(store);
                        }
                        if store == CommitStore::Messages {
                            assert_eq!(engine.messages.purge_expired().await.unwrap(), 0);
                        } else {
                            assert!(
                                engine
                                    .context_service
                                    .expire_now()
                                    .await
                                    .unwrap()
                                    .is_empty()
                            );
                        }
                    })
                    .await;
                let record = records
                    .lock()
                    .unwrap()
                    .last()
                    .cloned()
                    .expect("earlier declaration survives");
                assert_eq!(record.changes, vec![CommitChange::store_wide(store)]);
                assert!(!record.store_set_uncertain);
            }
        }
        assert_eq!(records.lock().unwrap().len(), 4);
    }
}

/// Inactive T12 composition. Construct once per daemon and share every session's
/// instance; the file-backed daemon deliberately does not construct this yet.
#[allow(dead_code, reason = "T12 first-use and T24 activation remain held")]
pub(crate) struct RetryDiagnosticScratch {
    directory: orch_infra::data_dir::confined::ConfinedDir,
    admission: Arc<tokio::sync::Semaphore>,
    // Keep the trusted root and exclusive daemon lock alive with the factory.
    _data: Arc<orch_infra::data_dir::DataDir>,
    shutdown: tokio_util::sync::CancellationToken,
}

#[allow(dead_code, reason = "T12 first-use and T24 activation remain held")]
impl RetryDiagnosticScratch {
    // Includes remove_file's transient verification descriptor, but not the
    // daemon's fixed directory/root handles. No payload limit or public setting.
    const CAPACITY: usize = 64;

    pub(crate) async fn new(
        data: Arc<orch_infra::data_dir::DataDir>,
    ) -> orch_core::store::retries::stream::Result<Arc<Self>> {
        tokio::task::spawn_blocking(move || {
            // DataDir acquires and checks these private directories. Descendants
            // use descriptors exclusively; no task or stored path selects them.
            let directory = data
                .root()
                .open_dir("blobs")
                .and_then(|d| d.open_dir("tmp"))
                .map_err(Self::backend)?;
            Ok(Arc::new(Self {
                directory,
                admission: {
                    // A second composition cannot create a second budget.
                    static ADMISSION: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> =
                        std::sync::OnceLock::new();
                    ADMISSION
                        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(Self::CAPACITY)))
                        .clone()
                },
                _data: data,
                shutdown: tokio_util::sync::CancellationToken::new(),
            }))
        })
        .await
        .map_err(Self::backend)?
    }

    fn backend(
        error: impl std::fmt::Display,
    ) -> orch_core::store::retries::stream::RetryStreamError {
        orch_core::store::StoreError::Backend(Error::other(format!(
            "retry diagnostic scratch: {error}"
        )))
        .into()
    }

    pub(crate) async fn reserve(
        &self,
        limit: usize,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> orch_core::store::retries::stream::Result<Arc<tokio::sync::OwnedSemaphorePermit>> {
        use orch_core::store::retries::{check_limit, stream::RetryStreamError};
        check_limit(limit)?;
        let attempts = usize::BITS - limit.leading_zeros();
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(RetryStreamError::Cancelled),
            _ = self.shutdown.cancelled() => Err(RetryStreamError::Cancelled),
            permit = self.admission.clone().acquire_many_owned(attempts + 1) => {
                Ok(Arc::new(permit.map_err(|_| RetryStreamError::Cancelled)?))
            }
        }
    }

    pub(crate) fn files(
        &self,
        attempts: usize,
    ) -> orch_core::store::retries::stream::Result<[Option<std::fs::File>; 10]> {
        use orch_core::store::retries::stream::RetryStreamError;
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        if !(1..=10).contains(&attempts) {
            return Err(RetryStreamError::Corrupt);
        }
        let mut files = std::array::from_fn(|_| None);
        for slot in files.iter_mut().take(attempts) {
            let next = NEXT
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .map_err(|_| RetryStreamError::Resource)?;
            let name = format!("retry-read-{}-{next}", std::process::id());
            let file = self.directory.create_file(&name).map_err(Self::backend)?;
            // Even a partial failure leaves at worst an empty scratch name;
            // no callback can run before all files have been unlinked.
            self.directory.remove_file(&name).map_err(Self::backend)?;
            *slot = Some(file);
        }
        Ok(files)
    }

    pub(crate) fn shutdown(&self) {
        // A later daemon generation still shares the bound. Stop only this
        // factory's waiters; never poison the process-wide semaphore.
        self.shutdown.cancel();
    }
}

#[cfg(test)]
pub(crate) mod diagnostic_fixture {
    use super::*;
    use orch_core::store::Storage;
    use orch_infra::data_dir::{DataDir, Holder, LockKind, confined::ConfinedDir};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};

    #[cfg(target_os = "linux")]
    pub(crate) struct NativeRuntimePorts {
        pub(crate) process: Arc<dyn ProcessManager>,
        pub(crate) workspace: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
        pub(crate) spool: Arc<dyn finish_spool::port::FinishSpool>,
        pub(crate) templates: Arc<dyn orch_core::template::TemplateEngine>,
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn native_runtime_ports(root: &std::path::Path) -> NativeRuntimePorts {
        let process = Arc::new(orch_infra::process::SystemProcessManager);
        // The checked constructor: the legacy `new` binds no project, so every
        // task-directory operation of a manager built by it refuses.
        let workspace = Arc::new(orch_infra::workspace::GitWorkspaceManager::new_checked(
            root.into(),
            root.join(".orchestry"),
            process.clone(),
        ));
        let data = Arc::new(
            DataDir::acquire(
                &root.join("finish-data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic".into(),
                },
            )
            .unwrap(),
        );
        NativeRuntimePorts {
            process,
            workspace,
            spool: finish_spool::open(data).await.unwrap(),
            templates: Arc::new(orch_infra::template::LiquidTemplateEngine::new()),
        }
    }

    pub(crate) struct Fixture {
        pub(crate) root: tempfile::TempDir,
        pub(crate) scratch: Arc<RetryDiagnosticScratch>,
        pub(crate) storage: Arc<dyn Storage>,
        pub(crate) objects: PathBuf,
        pub(crate) sqlite: Option<SqliteStorage>,
    }

    impl Fixture {
        pub(crate) async fn new(kind: &str) -> Self {
            Self::open(kind, StorageOptions::default()).await
        }

        /// For a proof of what a busy SQLite writer or reader refuses.
        pub(crate) async fn with_production_admission(kind: &str) -> Self {
            Self::open(kind, StorageOptions::default().with_production_admission()).await
        }

        async fn open(kind: &str, options: StorageOptions) -> Self {
            let root = tempfile::tempdir().unwrap();
            let data = Arc::new(
                DataDir::acquire(
                    &root.path().join("data"),
                    &Holder {
                        kind: LockKind::Daemon,
                        pid: std::process::id(),
                        started_at: "synthetic".into(),
                        binary_version: "test".into(),
                        executable: "/synthetic/orch".into(),
                    },
                )
                .unwrap(),
            );
            let mut scratch = RetryDiagnosticScratch::new(data.clone()).await.unwrap();
            // Each synthetic daemon has its own budget. The separate constructor
            // test pins process-wide sharing without coupling parallel fixtures.
            Arc::get_mut(&mut scratch).unwrap().admission = Arc::new(tokio::sync::Semaphore::new(
                RetryDiagnosticScratch::CAPACITY,
            ));
            let mut sqlite = None;
            let objects;
            let storage: Arc<dyn Storage> = match kind {
                "memory" => {
                    objects = root.path().join("unused");
                    Arc::new(orch_core::store::fake::FakeStorage::default())
                }
                "backed" => {
                    objects = root.path().join("backed");
                    let dir = ConfinedDir::create(&objects).unwrap();
                    Arc::new(orch_core::store::fake::FakeStorage::with_retry_blob_store(
                        orch_infra::blob::DiskBlobStore::open(&dir).unwrap(),
                        orch_infra::blob::BlobHash::of,
                        orch_infra::blob::MAX_BLOB_BYTES as usize,
                    ))
                }
                "file" => {
                    objects = root.path().join("file/p-70");
                    Arc::new(orch_infra::storage::v2::FileStorage::new(
                        root.path().join("file"),
                    ))
                }
                "sqlite" => {
                    objects = root.path().join("data");
                    let sql = SqliteStorage::open(data, options).unwrap();
                    sqlite = Some(sql.clone());
                    Arc::new(sql)
                }
                _ => panic!("unknown fixture"),
            };
            Self {
                root,
                scratch,
                storage,
                objects,
                sqlite,
            }
        }

        pub(crate) fn object(&self, bytes: &[u8]) -> PathBuf {
            let hash = orch_infra::blob::BlobHash::of(bytes).to_string();
            self.objects
                .join("blobs/sha256")
                .join(&hash[..2])
                .join(&hash[2..4])
                .join(hash)
        }
    }

    pub(crate) fn available(scratch: &RetryDiagnosticScratch) -> usize {
        scratch.admission.available_permits()
    }

    #[tokio::test]
    async fn independently_constructed_factories_share_the_daemon_bound() {
        let fixture = Fixture::new("memory").await;
        let first = RetryDiagnosticScratch::new(fixture.scratch._data.clone())
            .await
            .unwrap();
        let second = RetryDiagnosticScratch::new(fixture.scratch._data.clone())
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&first.admission, &second.admission),
            "a second factory bypassed daemon admission"
        );
    }

    #[tokio::test]
    async fn shutdown_is_local_and_a_later_factory_keeps_the_global_bound() {
        let fixture = Fixture::new("memory").await;
        let first = RetryDiagnosticScratch::new(fixture.scratch._data.clone())
            .await
            .unwrap();
        let second = RetryDiagnosticScratch::new(fixture.scratch._data.clone())
            .await
            .unwrap();
        first.shutdown();
        assert!(matches!(
            first
                .reserve(1, &tokio_util::sync::CancellationToken::new())
                .await,
            Err(orch_core::store::retries::stream::RetryStreamError::Cancelled)
        ));
        let second_permit = second
            .reserve(1, &tokio_util::sync::CancellationToken::new())
            .await;
        assert!(
            second_permit.is_ok(),
            "shutdown poisoned the daemon-wide bound"
        );
        drop(second_permit);
        let later = RetryDiagnosticScratch::new(fixture.scratch._data.clone())
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&second.admission, &later.admission));
        assert!(
            later
                .reserve(1, &tokio_util::sync::CancellationToken::new())
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn production_factory_pins_exclusive_anonymous_empty_readwrite_files() {
        use std::io::{Read, Seek, Write};
        use std::os::unix::fs::MetadataExt;
        let fixture = Fixture::new("memory").await;
        for count in [1, 2, 3, 10] {
            let mut files = fixture.scratch.files(count).unwrap();
            let mut identities = std::collections::HashSet::new();
            for (index, slot) in files.iter_mut().enumerate() {
                if index >= count {
                    assert!(slot.is_none());
                    continue;
                }
                let file = slot.as_mut().unwrap();
                let stat = file.metadata().unwrap();
                assert!(identities.insert((stat.dev(), stat.ino())));
                assert_eq!(stat.len(), 0);
                assert_eq!(stat.nlink(), 0);
                assert_eq!(stat.mode() & 0o777, 0o600);
                assert_eq!(file.stream_position().unwrap(), 0);
                file.write_all(&[index as u8]).unwrap();
                file.rewind().unwrap();
                let mut value = [255];
                file.read_exact(&mut value).unwrap();
                assert_eq!(value, [index as u8]);
            }
            assert!(fixture.scratch.directory.list().unwrap().is_empty());
            drop(files);
        }
        for count in [0, 11, usize::MAX] {
            assert!(fixture.scratch.files(count).is_err());
        }
    }
}

/// Concrete restart observations stay at the infrastructure assembly boundary.
/// A session is usable only after the original startup writer returned success.
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "inactive T12 assembly awaits full executable acceptance"
)]
pub(crate) mod restart_authority {
    use async_trait::async_trait;
    use orch_core::{
        process::{HeldChild, HeldProcessManager, ProcessIdentity, SpawnedChild},
        store::{
            Caller, CommitEvidence, Lane, ReadSnapshot, Storage, StorageExt, StoreError,
            UnitOfWork, WriteWork,
            leases::{Lease, restart::*},
        },
    };
    #[cfg(test)]
    use orch_infra::storage::v2::FileStorage;
    use std::{
        collections::BTreeSet,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };

    /// The elapsed observation and its sticky stop. Shared with the writer
    /// closures that must sample on the writer thread.
    struct Guard {
        #[cfg(test)]
        file: bool,
        elapsed: Mutex<orch_infra::clock::RestartElapsed>,
        /// Sticky: set by the first failed sample, never cleared. The elapsed
        /// guard is permanent for this lifetime, and this is the engine's
        /// readable record of that, since `StoreError` carries no such cause.
        /// Stored only while holding `publish`.
        stopped: Arc<AtomicBool>,
        stop_notification: tokio_util::sync::CancellationToken,
        /// Serializes the publication of `stopped` with the COMMIT of every
        /// request that armed the writer's commit fence: such a COMMIT either
        /// sees the latch and is refused, or finishes before it is published.
        publish: Arc<Mutex<()>>,
    }
    impl Guard {
        fn sample(&self) -> Result<(), Stopped> {
            // Nextest captures this journal separately for each selected trace.
            // Record the guard's decision even when no source read took place.
            #[cfg(test)]
            let journal = |accepted: Option<(u64, u64)>| {
                if std::env::var_os("ORCH_TEST_GUARD_SAMPLE_JOURNAL").as_deref()
                    != Some(std::ffi::OsStr::new("1"))
                {
                    return;
                }
                let thread = std::thread::current();
                let guard = std::ptr::from_ref(self);
                let thread_id = thread.id();
                let name = thread.name().unwrap_or_default();
                match accepted {
                    Some((millis, delta)) => eprintln!(
                        "guard-sample {guard:p} {thread_id:?} {name:?} accepted {millis} {delta}"
                    ),
                    None => eprintln!("guard-sample {guard:p} {thread_id:?} {name:?} stopped"),
                }
            };
            let sampled = match self.elapsed.lock() {
                Ok(mut elapsed) => {
                    let sampled = elapsed.sample();
                    #[cfg(test)]
                    journal(
                        sampled
                            .as_ref()
                            .ok()
                            .map(|(sample, delta)| (sample.millis, *delta)),
                    );
                    sampled.map(|_| ()).map_err(|_| ())
                }
                Err(_) => {
                    #[cfg(test)]
                    journal(None);
                    Err(())
                }
            };
            if sampled.is_err() {
                // Published under the commit fence, so no armed COMMIT is
                // between its latch read and its return when this stores.
                let first = {
                    let _publishing = self.publish.lock().unwrap_or_else(|e| e.into_inner());
                    !self.stopped.swap(true, Ordering::AcqRel)
                };
                if first {
                    self.stop_notification.cancel();
                    tracing::error!(
                        "elapsed observation stopped: no run is renewed, confirmed, published or acknowledged until restart; only a write that committed before the stop stands"
                    );
                }
                return Err(Stopped);
            }
            Ok(())
        }
    }

    /// The elapsed observation stopped. Never a storage or custody failure.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct Stopped;

    /// Observe a refusal before the callback on one fenced supervision write. The
    /// file reference has no admission deadline or bounded write queue.
    pub(crate) async fn observe_not_started<T>(write: impl Future<Output = T>) -> (T, bool) {
        orch_infra::sqlite::SqliteStorage::observe_not_started(write).await
    }

    /// Why a renewal or confirmation did not settle. The origin is decided by
    /// the failing call itself, never by reading the latch afterwards, so a
    /// sibling's stop cannot relabel an independent storage or custody error.
    #[derive(Debug)]
    pub(crate) enum RenewError {
        Stopped,
        Store(StoreError),
    }
    impl From<StoreError> for RenewError {
        fn from(error: StoreError) -> Self {
            Self::Store(error)
        }
    }
    impl RenewError {
        /// For a step whose caller tells a stop from a lost claim by the latch:
        /// refused by the stop reads as `StaleEpoch`, as it does from `Fenced`.
        pub(crate) fn into_store(self) -> StoreError {
            match self {
                Self::Stopped => StoreError::StaleEpoch,
                Self::Store(error) => error,
            }
        }
    }

    /// A barrier writes nothing, so nothing of it can be shown durable: an
    /// unknown commit of one is never a reason to go on.
    struct BarrierEvidence {
        caller: Caller,
    }
    #[async_trait]
    impl CommitEvidence for BarrierEvidence {
        async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
            if view.caller() != &self.caller {
                return Err(StoreError::StaleEpoch);
            }
            Ok(false)
        }
    }

    /// The outcome of `Authority::release`.
    pub(crate) enum Release {
        /// No stop was latched when the release transition ran: whatever it
        /// returned stands.
        Done(orch_core::Result<SpawnedChild>),
        /// The stop was latched first. Nothing was released and the child is
        /// handed back, still held, to be aborted and reaped by its owner.
        Refused(HeldChild),
    }

    /// One writer step ordered with the stop. The sample is taken on the
    /// writer, so a step queued behind a latch cannot settle; `work` runs; and
    /// the latch is read once more before the closure returns, so a stop that
    /// arrived meanwhile rolls the write back. `refused` is set only by this
    /// step's own sample or recheck, never by a failure of `work`: it is the
    /// origin of a refusal, which a later read of the latch cannot be.
    fn ordered<T, F>(
        guard: Arc<Guard>,
        refused: Arc<AtomicBool>,
        work: F,
    ) -> impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static
    where
        T: Send + 'static,
        F: FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static,
    {
        move |unit| {
            if guard.sample().is_err() {
                refused.store(true, Ordering::Release);
                return Err(StoreError::StaleEpoch);
            }
            let value = work(unit)?;
            if guard.stopped.load(Ordering::Acquire) {
                refused.store(true, Ordering::Release);
                return Err(StoreError::StaleEpoch);
            }
            // Last act: order this request's COMMIT, every attempt of it, with
            // the publication of a latch. A COMMIT that the latch refuses sets
            // `refused` and rolls the request back.
            #[cfg(test)]
            if guard.file {
                FileStorage::arm_commit_fence(
                    guard.publish.clone(),
                    guard.stopped.clone(),
                    refused,
                );
                return Ok(value);
            }
            orch_infra::sqlite::SqliteStorage::arm_commit_fence(
                guard.publish.clone(),
                guard.stopped.clone(),
                refused,
            );
            Ok(value)
        }
    }

    /// The storage handed to one operation that must not publish after a stop:
    /// a start's claim, and the Running publication and release readback of a
    /// request that owns its own wait. Every `write` is one `ordered` step and
    /// is refused as `StaleEpoch`; `refused()` tells such a refusal from an
    /// independent failure. Reads and daemon-owned writes pass through: one
    /// that must be ordered goes through `Authority::fenced_owned`. The finish
    /// owner and the ordinary Failed finish of a start never go through it
    /// (C-1). Build one per operation: its marker names that operation alone.
    pub(crate) struct Fenced {
        inner: Arc<dyn Storage>,
        guard: Arc<Guard>,
        refused: Arc<AtomicBool>,
    }
    impl Fenced {
        /// Whether this operation was refused by the stop itself.
        pub(crate) fn refused(&self) -> bool {
            self.refused.load(Ordering::Acquire)
        }
    }
    #[async_trait]
    impl Storage for Fenced {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.inner.read(caller).await
        }
        async fn write(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            let step = ordered(self.guard.clone(), self.refused.clone(), work);
            match self.inner.write(caller, lane, Box::new(step)).await {
                // Refused by the stop, in the closure or at COMMIT: known not
                // committed, whatever the writer called it. Never an unknown
                // commit for the caller to reconcile.
                Err(_) if self.refused() => Err(StoreError::StaleEpoch),
                other => other,
            }
        }
        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            // Passed through unordered. The start's boundary write that settles
            // an unknown commit changes no row, and ordering it would turn an
            // unknown commit into an unsettled one. A daemon-owned write that
            // must be ordered goes through `Authority::fenced_owned`.
            self.inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }

    pub(crate) use orch_infra::sqlite::ExpirySubmitError;

    /// Inactive expiry writer bound to the authority that owns its storage.
    pub(crate) struct ExpiryWriter {
        inner: orch_infra::sqlite::ExpiryWriter,
        guard: Arc<Guard>,
        pub(crate) roster: Option<std::collections::VecDeque<Lease>>,
    }
    impl ExpiryWriter {
        pub(crate) fn due_at(&self) -> Option<i64> {
            self.inner.due_at()
        }
    }

    /// An ordinary storage failure: a list that cannot prove its debt fails.
    pub(crate) fn unknown_restart_debt() -> StoreError {
        StoreError::Backend(orch_core::Error::other("restart debt is unknown"))
    }

    pub(crate) struct Authority {
        storage: Arc<dyn Storage>,
        caller: Caller,
        pub(crate) session: RestartSession,
        guard: Arc<Guard>,
        expiry_open: tokio::sync::Mutex<bool>,
        /// The runs that held a lease when startup recovery finished. Absent
        /// until then, which a reader takes as unknown and never as none.
        earlier_runs: Mutex<Option<BTreeSet<String>>>,
    }
    impl Authority {
        pub(crate) async fn begin(
            storage: Arc<orch_infra::sqlite::SqliteStorage>,
            caller: Caller,
        ) -> orch_core::store::Result<Self> {
            // No retry or reconciliation can turn unknown startup into authority.
            let session = Self::start(&storage, &caller).await?;
            let elapsed = storage.restart_elapsed(caller.clone(), &session).await?;
            Ok(Self::bound(storage, caller, session, elapsed))
        }
        /// As `begin`, over a scripted byte source below the real guard.
        #[cfg(test)]
        pub(crate) async fn begin_with_source(
            storage: Arc<orch_infra::sqlite::SqliteStorage>,
            caller: Caller,
            source: Box<dyn orch_infra::clock::ElapsedSource>,
        ) -> orch_core::store::Result<Self> {
            let session = Self::start(&storage, &caller).await?;
            let elapsed = storage
                .restart_elapsed_with_source(caller.clone(), &session, source)
                .await?;
            Ok(Self::bound(storage, caller, session, elapsed))
        }
        #[cfg(test)]
        pub(crate) async fn begin_file(
            storage: Arc<FileStorage>,
            caller: Caller,
            source: Option<Box<dyn orch_infra::clock::ElapsedSource>>,
        ) -> orch_core::store::Result<Self> {
            let session = storage
                .transaction(caller.clone(), Lane::Entities, |unit| {
                    unit.begin_restart_session()
                })
                .await?;
            let elapsed = match source {
                Some(source) => {
                    storage
                        .restart_elapsed_with_source(caller.clone(), &session, source)
                        .await?
                }
                None => storage.restart_elapsed(caller.clone(), &session).await?,
            };
            Ok(Self {
                storage,
                caller,
                session,
                expiry_open: tokio::sync::Mutex::new(false),
                earlier_runs: Default::default(),
                guard: Arc::new(Guard {
                    file: true,
                    elapsed: Mutex::new(elapsed),
                    stopped: Arc::new(AtomicBool::new(false)),
                    stop_notification: tokio_util::sync::CancellationToken::new(),
                    publish: Arc::new(Mutex::new(())),
                }),
            })
        }
        async fn start(
            storage: &orch_infra::sqlite::SqliteStorage,
            caller: &Caller,
        ) -> orch_core::store::Result<RestartSession> {
            storage
                .transaction(caller.clone(), Lane::Entities, |unit| {
                    unit.begin_restart_session()
                })
                .await
        }
        fn bound(
            storage: Arc<orch_infra::sqlite::SqliteStorage>,
            caller: Caller,
            session: RestartSession,
            elapsed: orch_infra::clock::RestartElapsed,
        ) -> Self {
            Self {
                storage,
                caller,
                session,
                expiry_open: tokio::sync::Mutex::new(false),
                earlier_runs: Default::default(),
                guard: Arc::new(Guard {
                    #[cfg(test)]
                    file: false,
                    elapsed: Mutex::new(elapsed),
                    stopped: Arc::new(AtomicBool::new(false)),
                    stop_notification: tokio_util::sync::CancellationToken::new(),
                    publish: Arc::new(Mutex::new(())),
                }),
            }
        }
        pub(crate) fn storage(
            &self,
            caller: &Caller,
        ) -> orch_core::store::Result<Arc<dyn Storage>> {
            if caller != &self.caller {
                return Err(StoreError::StaleEpoch);
            }
            Ok(self.storage.clone())
        }
        pub(crate) fn record_earlier_runs(&self, runs: BTreeSet<String>) {
            *self.earlier_runs.lock().unwrap_or_else(|e| e.into_inner()) = Some(runs);
        }
        /// The restart debt as of this call: the earlier runs that still hold
        /// a lease. The lifecycle's last count is not used, because it stands
        /// through a failed read.
        pub(crate) async fn restart_debt(&self) -> orch_core::store::Result<u64> {
            let view = self.storage.read(self.caller.clone()).await?;
            let leases = view.read_leases().await?;
            let earlier = self.earlier_runs.lock().unwrap_or_else(|e| e.into_inner());
            let earlier = earlier.as_ref().ok_or_else(unknown_restart_debt)?;
            Ok(leases
                .iter()
                .filter(|lease| earlier.contains(&lease.run))
                .count() as u64)
        }
        pub(crate) async fn open_expiry(
            &self,
            storage: Arc<orch_infra::sqlite::SqliteStorage>,
        ) -> orch_core::store::Result<ExpiryWriter> {
            let same: Arc<dyn Storage> = storage.clone();
            if !Arc::ptr_eq(&self.storage, &same) {
                return Err(StoreError::StaleEpoch);
            }
            let mut opened = self.expiry_open.lock().await;
            if *opened {
                return Err(StoreError::StaleEpoch);
            }
            self.sample()?;
            let inner =
                orch_infra::sqlite::ExpiryWriter::open((*storage).clone(), self.caller.clone())
                    .await?;
            *opened = true;
            Ok(ExpiryWriter {
                inner,
                guard: self.guard.clone(),
                roster: None,
            })
        }

        pub(crate) fn owns_expiry(&self, writer: &ExpiryWriter) -> bool {
            Arc::ptr_eq(&self.guard, &writer.guard)
        }

        pub(crate) fn local_boot_matches(&self, expected: &str) -> orch_core::store::Result<bool> {
            self.sample()?;
            let local = orch_infra::clock::observe_local_process(std::process::id())
                .map_err(|error| StoreError::Backend(orch_core::Error::other(error.to_string())))?;
            Ok(matches!(local, ExecutionIdentity::Local { boot_id, .. } if boot_id == expected))
        }

        pub(crate) async fn expire_row<F>(
            &self,
            writer: &mut ExpiryWriter,
            work: F,
        ) -> Result<bool, ExpirySubmitError>
        where
            F: FnOnce(
                    &mut dyn UnitOfWork,
                    i64,
                )
                    -> orch_core::store::Result<Option<orch_core::store::expiry::ExpiryStepKind>>
                + Send
                + 'static,
        {
            if !self.owns_expiry(writer) || self.stopped() {
                return Err(ExpirySubmitError::Stopped);
            }
            let guard = self.guard.clone();
            writer
                .inner
                .row(move |unit, at| {
                    ordered(guard, Arc::new(AtomicBool::new(false)), move |unit| {
                        work(unit, at)
                    })(unit)
                })
                .await
        }

        pub(crate) async fn expire_complete(
            &self,
            writer: &mut ExpiryWriter,
        ) -> Result<(), ExpirySubmitError> {
            if !self.owns_expiry(writer) || self.stopped() {
                return Err(ExpirySubmitError::Stopped);
            }
            let session = self.session.clone();
            writer
                .inner
                .complete_checked(ordered(
                    self.guard.clone(),
                    Arc::new(AtomicBool::new(false)),
                    move |unit| {
                        if unit.get_restart_session()?.as_ref() != Some(&session) {
                            return Err(StoreError::StaleEpoch);
                        }
                        Ok(())
                    },
                ))
                .await
        }

        /// Take one elapsed observation. Any failure (a regression, an origin
        /// change, a read error or a poisoned lock) stops this lifetime for
        /// good: it is recorded in `stopped()` and every later call fails.
        pub(crate) fn sample(&self) -> orch_core::store::Result<()> {
            self.sample_stop().map_err(|_| StoreError::StaleEpoch)
        }
        /// As `sample`, with the stop as its own cause.
        pub(crate) fn sample_stop(&self) -> Result<(), Stopped> {
            self.guard.sample()
        }
        /// The lock a latch is published under, for tests that stand in for an
        /// armed COMMIT in flight.
        #[cfg(test)]
        pub(crate) fn publication(&self) -> Arc<Mutex<()>> {
            self.guard.publish.clone()
        }
        /// True once any sample has failed. Expiry and takeover must consult it.
        pub(crate) fn stopped(&self) -> bool {
            self.guard.stopped.load(Ordering::Acquire)
        }
        pub(crate) async fn wait_stopped(&self) {
            self.guard.stop_notification.cancelled().await;
        }
        pub(crate) fn observe(
            &self,
            process: &dyn HeldProcessManager,
            held: &ProcessIdentity,
        ) -> orch_core::store::Result<ExecutionIdentity> {
            self.sample()?;
            if process
                .observe(held.pid)
                .map_err(StoreError::Backend)?
                .as_ref()
                != Some(&held.start)
            {
                return Err(StoreError::StaleEpoch);
            }
            let evidence = orch_infra::clock::observe_local_process(held.pid)
                .map_err(|error| StoreError::Backend(orch_core::Error::other(error.to_string())))?;
            let ExecutionIdentity::Local {
                boot_id,
                start_ticks,
                ..
            } = &evidence
            else {
                return Err(StoreError::StaleEpoch);
            };
            if held.start.as_str() != format!("linux:{boot_id}:{start_ticks}") {
                return Err(StoreError::StaleEpoch);
            }
            Ok(evidence)
        }
        /// Run `work` as one writer step ordered with the stop (`ordered`). A
        /// latched stop refuses the operation before it is queued. One that
        /// arrives later is read again inside the writer's transaction, under
        /// the publication lock and on every COMMIT attempt, and rolls the step
        /// back; a stop that arrives once COMMIT has returned follows the step
        /// and leaves it standing.
        pub(crate) async fn fenced<T, F>(
            &self,
            storage: &dyn Storage,
            caller: Caller,
            work: F,
        ) -> Result<T, RenewError>
        where
            T: Send + 'static,
            F: FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static,
        {
            self.fenced_on(storage, caller, Lane::Entities, work).await
        }
        /// Standalone lease renewals use the Claims lane with the same stop
        /// guard as fenced entity writes.
        pub(crate) async fn fenced_renewal<T, F>(
            &self,
            storage: &dyn Storage,
            caller: Caller,
            work: F,
        ) -> Result<T, RenewError>
        where
            T: Send + 'static,
            F: FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static,
        {
            self.fenced_on(storage, caller, Lane::Claims, work).await
        }
        async fn fenced_on<T, F>(
            &self,
            storage: &dyn Storage,
            caller: Caller,
            lane: Lane,
            work: F,
        ) -> Result<T, RenewError>
        where
            T: Send + 'static,
            F: FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static,
        {
            if self.stopped() {
                return Err(RenewError::Stopped);
            }
            let refused = Arc::new(AtomicBool::new(false));
            let settled = storage
                .transaction(
                    caller,
                    lane,
                    ordered(self.guard.clone(), refused.clone(), work),
                )
                .await;
            match settled {
                Ok(value) => Ok(value),
                // The request's own marker, set by its sample, its recheck or
                // its refused COMMIT: the stop is the primary cause even if
                // the rollback that followed failed too.
                Err(_) if refused.load(Ordering::Acquire) => Err(RenewError::Stopped),
                Err(error) => Err(RenewError::Store(error)),
            }
        }
        /// One daemon-owned write ordered with the stop (#935). It has no
        /// admission deadline and is not withdrawn when its caller stops
        /// waiting; a full writer queue still refuses it at once.
        pub(crate) async fn fenced_owned(
            &self,
            storage: &dyn Storage,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> Result<(), RenewError> {
            if self.stopped() {
                return Err(RenewError::Stopped);
            }
            let refused = Arc::new(AtomicBool::new(false));
            let step = ordered(self.guard.clone(), refused.clone(), work);
            let settled = storage
                .write_daemon_owned(caller, lane, Box::new(step), evidence)
                .await;
            if refused.load(Ordering::Acquire) {
                return Err(RenewError::Stopped);
            }
            settled.map_err(RenewError::Store)
        }
        /// A daemon-owned step that changes nothing, ordered with the stop and
        /// after every write the writer already holds. `check` reads only.
        pub(crate) async fn fenced_barrier(
            &self,
            storage: &dyn Storage,
            caller: Caller,
            check: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
        ) -> Result<(), RenewError> {
            let evidence = Arc::new(BarrierEvidence {
                caller: caller.clone(),
            });
            self.fenced_owned(storage, caller, Lane::Entities, Box::new(check), evidence)
                .await
        }
        /// Release the held child unless the stop is latched. The latch is read
        /// and the synchronous release transition performed under the lock a
        /// latch is published under, so the two are ordered: a latch published
        /// first refuses the release, and one published after it follows a
        /// release that already happened (the ordinary later path applies). On
        /// refusal the lock is already free when this returns, so the caller
        /// can abort and reap the original child through its own owner without
        /// holding it. No PID is ever consulted.
        pub(crate) fn release(&self, child: HeldChild) -> Release {
            let _publishing = self.guard.publish.lock().unwrap_or_else(|e| e.into_inner());
            if self.guard.stopped.load(Ordering::Acquire) {
                return Release::Refused(child);
            }
            Release::Done(child.release())
        }
        /// Run one synchronous `decide` under the lock a latch is published
        /// under, given whether the stop is latched at that moment. A stop that
        /// publishes first is seen by `decide`; one that publishes later follows
        /// everything `decide` did and changes none of it. The guard is gone
        /// when this returns, so the caller can submit its result without
        /// holding a lock across an await.
        pub(crate) fn ordered_with_stop<T>(&self, decide: impl FnOnce(bool) -> T) -> T {
            let _publishing = self.guard.publish.lock().unwrap_or_else(|e| e.into_inner());
            decide(self.guard.stopped.load(Ordering::Acquire))
        }
        /// `inner` with every write ordered with this authority's stop.
        pub(crate) fn fence(&self, inner: Arc<dyn Storage>) -> Arc<Fenced> {
            Arc::new(Fenced {
                inner,
                guard: self.guard.clone(),
                refused: Arc::new(AtomicBool::new(false)),
            })
        }
        pub(crate) async fn renew_with_time(
            &self,
            lease: Lease,
            evidence: ExecutionIdentity,
            now_ms: impl FnOnce() -> i64 + Send + 'static,
        ) -> Result<Lease, RenewError> {
            let session = self.session.clone();
            #[cfg(test)]
            let attempt = renewal_witness::Attempt::begin();
            self.fenced_renewal(self.storage.as_ref(), self.caller.clone(), move |unit| {
                #[cfg(test)]
                if let Some(attempt) = &attempt {
                    attempt.callback_entered();
                }
                // The current exact expiry is selected inside this writer: wake
                // may follow a previous renewal, but never a new lease or run.
                let current = unit.get_lease(&lease.task)?.ok_or(StoreError::StaleEpoch)?;
                if current.task != lease.task
                    || current.agent != lease.agent
                    || current.run != lease.run
                    || current.lineage != lease.lineage
                    || current.epoch != lease.epoch
                {
                    return Err(StoreError::StaleEpoch);
                }
                // Sample after admission, at the serialized renewal decision.
                unit.renew_restart_binding(&session, &current, &evidence, now_ms())
            })
            .await
        }
        #[cfg(test)]
        pub(crate) async fn renew_checked(
            &self,
            lease: Lease,
            evidence: ExecutionIdentity,
            now_ms: i64,
        ) -> Result<Lease, RenewError> {
            self.renew_with_time(lease, evidence, move || now_ms).await
        }
        /// `renew_checked` with the stop folded into `StaleEpoch`.
        #[cfg(test)]
        pub(crate) async fn renew(
            &self,
            lease: Lease,
            evidence: ExecutionIdentity,
            now_ms: i64,
        ) -> orch_core::store::Result<Lease> {
            self.renew_checked(lease, evidence, now_ms)
                .await
                .map_err(|error| match error {
                    RenewError::Stopped => StoreError::StaleEpoch,
                    RenewError::Store(error) => error,
                })
        }
    }

    /// Test-only witness of one lifetime's live renewals, filled by the writer
    /// callback of `renew_checked`, by its settled result and by the
    /// coordinator when it starts the original's reap. It changes no behaviour:
    /// it exists so a test can bind a refused renewal, the refused writer
    /// callback and the reap that followed to the same lease and original.
    #[cfg(test)]
    pub(crate) mod renewal_witness {
        use super::{ExecutionIdentity, Lease, RenewError, StoreError};
        use orch_core::process::ProcessIdentity;
        use orch_infra::process::held::Completion;
        use std::sync::{Arc, Mutex};

        tokio::task_local! {
            static LIVE: Arc<RenewalWitness>;
        }

        /// How a renewal failed, decided by the failing call's own typed error.
        /// `Overloaded` is the port's typed storage refusal, matched exactly as
        /// the engine's start admission matches it, never a substring.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum Cause {
            Stopped,
            Overloaded,
            OtherStore,
        }

        impl Cause {
            pub(crate) fn of(error: &RenewError) -> Self {
                match error {
                    RenewError::Stopped => Self::Stopped,
                    RenewError::Store(StoreError::Backend(orch_core::Error::Domain(
                        orch_domain::DomainError::Other(message),
                    ))) if message == "overloaded" => Self::Overloaded,
                    RenewError::Store(_) => Self::OtherStore,
                }
            }
        }

        /// One renewal the writer or the fence refused.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub(crate) struct Refusal {
            pub(crate) at: u64,
            pub(crate) lease: Lease,
            pub(crate) evidence: ExecutionIdentity,
            pub(crate) cause: Cause,
            /// Whether the writer ever entered the renewal callback for this
            /// attempt. A refusal without entry cannot have written anything.
            pub(crate) callback_entered: bool,
        }

        /// The state of the original when the coordinator began its reap.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub(crate) struct Reap {
            pub(crate) at: u64,
            pub(crate) child: ProcessIdentity,
            pub(crate) state: Completion,
            pub(crate) renewal: Option<Cause>,
            pub(crate) cancelled: bool,
            pub(crate) deadline: bool,
            pub(crate) adapter_error: bool,
            pub(crate) unconfirmed_exit: bool,
        }

        #[derive(Debug, Clone, Default, PartialEq, Eq)]
        pub(crate) struct Snapshot {
            pub(crate) attempts: u64,
            pub(crate) entered: u64,
            pub(crate) refusals: Vec<Refusal>,
            pub(crate) reaps: Vec<Reap>,
        }

        #[derive(Default)]
        struct State {
            clock: u64,
            entered_attempts: Vec<u64>,
            snapshot: Snapshot,
        }

        #[derive(Default)]
        pub(crate) struct RenewalWitness {
            state: Mutex<State>,
            entered: tokio::sync::Notify,
            writer_gate: Mutex<Option<WriterGate>>,
        }

        struct WriterGate {
            entered: tokio::sync::oneshot::Sender<()>,
            release: std::sync::mpsc::Receiver<()>,
        }

        impl RenewalWitness {
            /// Run `future` so that every `renew_checked` it polls reports here.
            pub(crate) fn scope<F: std::future::Future>(
                self: &Arc<Self>,
                future: F,
            ) -> impl std::future::Future<Output = F::Output> {
                LIVE.scope(self.clone(), future)
            }

            fn locked(&self) -> std::sync::MutexGuard<'_, State> {
                self.state.lock().unwrap_or_else(|e| e.into_inner())
            }

            pub(crate) fn snapshot(&self) -> Snapshot {
                self.locked().snapshot.clone()
            }

            /// Hold the next renewal inside the writer, before it reads custody.
            pub(crate) fn hold_writer(
                &self,
            ) -> (
                tokio::sync::oneshot::Receiver<()>,
                std::sync::mpsc::Sender<()>,
            ) {
                let (entered, at_writer) = tokio::sync::oneshot::channel();
                let (release, wait) = std::sync::mpsc::channel();
                assert!(
                    self.writer_gate
                        .lock()
                        .unwrap()
                        .replace(WriterGate {
                            entered,
                            release: wait
                        })
                        .is_none()
                );
                (at_writer, release)
            }

            /// Resolve once the writer has entered a renewal callback.
            pub(crate) async fn entered(&self) {
                loop {
                    let notified = self.entered.notified();
                    if self.locked().snapshot.entered > 0 {
                        return;
                    }
                    notified.await;
                }
            }

            /// The coordinator is about to reap the original.
            #[allow(clippy::too_many_arguments, reason = "one record of the reap's inputs")]
            pub(crate) fn reap_started(
                &self,
                child: &ProcessIdentity,
                state: Completion,
                renewal: Option<&RenewError>,
                cancelled: bool,
                deadline: bool,
                adapter_error: bool,
                unconfirmed_exit: bool,
            ) {
                let mut state_guard = self.locked();
                state_guard.clock += 1;
                let at = state_guard.clock;
                state_guard.snapshot.reaps.push(Reap {
                    at,
                    child: child.clone(),
                    state,
                    renewal: renewal.map(Cause::of),
                    cancelled,
                    deadline,
                    adapter_error,
                    unconfirmed_exit,
                });
            }
        }

        /// One `renew_checked` call that ran inside a witnessed scope.
        #[derive(Clone)]
        pub(crate) struct Attempt {
            witness: Arc<RenewalWitness>,
            number: u64,
        }

        impl Attempt {
            pub(crate) fn begin() -> Option<Self> {
                let witness = LIVE.try_with(Arc::clone).ok()?;
                let mut state = witness.locked();
                state.snapshot.attempts += 1;
                let number = state.snapshot.attempts;
                drop(state);
                Some(Self { witness, number })
            }

            /// Called on the writer thread when the renewal callback starts.
            pub(crate) fn callback_entered(&self) {
                let mut state = self.witness.locked();
                state.entered_attempts.push(self.number);
                state.snapshot.entered += 1;
                drop(state);
                self.witness.entered.notify_waiters();
                let gate = self.witness.writer_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    let _ = gate.entered.send(());
                    let _ = gate.release.recv();
                }
            }
        }

        /// The coordinator's live renewal was refused with `error`. Renewals of
        /// one lifetime run one at a time, so the attempt in flight is the last
        /// one begun.
        pub(crate) fn refused(lease: &Lease, evidence: &ExecutionIdentity, error: &RenewError) {
            let Ok(witness) = LIVE.try_with(Arc::clone) else {
                return;
            };
            let mut state = witness.locked();
            state.clock += 1;
            let at = state.clock;
            let callback_entered = state.entered_attempts.contains(&state.snapshot.attempts);
            state.snapshot.refusals.push(Refusal {
                at,
                lease: lease.clone(),
                evidence: evidence.clone(),
                cause: Cause::of(error),
                callback_entered,
            });
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use orch_core::{
            clock::{ElapsedOrigin, ElapsedSample},
            store::{
                Principal,
                leases::{ClaimOutcome, ClaimedRunOutcome, LEASE_MS, NewLease},
            },
        };
        use orch_infra::{
            clock::ElapsedSource,
            data_dir::{DataDir, Holder, LockKind},
            storage::v2::{DiskRestart, PublishPoint},
        };
        use std::{
            os::unix::fs::MetadataExt,
            path::PathBuf,
            sync::{TryLockError, mpsc},
            thread,
        };

        #[derive(Debug)]
        struct Scripted(std::vec::IntoIter<u64>);

        impl ElapsedSource for Scripted {
            fn read(&mut self, session: &str) -> std::io::Result<ElapsedSample> {
                Ok(ElapsedSample {
                    origin: ElapsedOrigin {
                        boot_id: "test-boot".into(),
                        session: session.into(),
                    },
                    millis: self.0.next().expect("unexpected elapsed sample"),
                })
            }
        }

        struct FileFixture {
            storage: Arc<FileStorage>,
            root: PathBuf,
            _directory: tempfile::TempDir,
        }

        impl FileFixture {
            fn new(probe: impl Fn(PublishPoint) + Send + Sync + 'static) -> Self {
                let directory = tempfile::tempdir().unwrap();
                let holder = Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "restart-authority-test".into(),
                    executable: "restart-authority-test".into(),
                };
                let data = Arc::new(
                    DataDir::acquire_with_probe(&directory.path().join("data"), &holder, |_| {
                        Ok(true)
                    })
                    .unwrap(),
                );
                let root = data.database_path().with_file_name("file-native");
                let storage = Arc::new(FileStorage::native_with_probe(&data, probe).unwrap());
                Self {
                    storage,
                    root,
                    _directory: directory,
                }
            }

            async fn scripted(&self, samples: Vec<u64>) -> Authority {
                Authority::begin_file(
                    self.storage.clone(),
                    owner(),
                    Some(Box::new(Scripted(samples.into_iter()))),
                )
                .await
                .unwrap()
            }

            fn fresh(&self) -> FileStorage {
                FileStorage::new(&self.root)
            }

            async fn restart(&self) -> DiskRestart {
                self.fresh().restart_readback(owner()).await.unwrap()
            }

            async fn lease(&self) -> Option<Lease> {
                self.fresh()
                    .read(owner())
                    .await
                    .unwrap()
                    .read_lease("task")
                    .await
                    .unwrap()
            }

            fn document(&self) -> (String, u64) {
                let path = self.root.join("p-70/state.json");
                let digest = std::process::Command::new("/usr/bin/sha256sum")
                    .arg(&path)
                    .output()
                    .unwrap();
                assert!(digest.status.success(), "{digest:?}");
                let digest = String::from_utf8(digest.stdout).unwrap();
                (
                    digest.split_whitespace().next().unwrap().into(),
                    std::fs::metadata(path).unwrap().ino(),
                )
            }
        }

        fn owner() -> Caller {
            Caller {
                project: "p".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            }
        }

        fn claim(unit: &mut dyn UnitOfWork) -> orch_core::store::Result<Lease> {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "task".into(),
                    agent: "agent".into(),
                    run: "run".into(),
                },
                0,
            )?
            else {
                panic!("the fixture lease must be new");
            };
            Ok(lease)
        }

        #[tokio::test]
        async fn file_authority_storage_is_the_constructed_store() {
            let fixture = FileFixture::new(|_| {});
            let authority = Authority::begin_file(fixture.storage.clone(), owner(), None)
                .await
                .unwrap();
            let constructed: Arc<dyn Storage> = fixture.storage.clone();
            assert!(Arc::ptr_eq(
                &authority.storage(&owner()).unwrap(),
                &constructed
            ));
            let restart = fixture.restart().await;
            assert_eq!(restart.head, Some(1));
            assert_eq!(restart.history.len(), 1);
            assert_eq!(restart.history[0].session(), authority.session);
            for wrong in [
                Caller {
                    project: "other".into(),
                    ..owner()
                },
                Caller {
                    principal: Principal::Owner {
                        identity: "another owner".into(),
                    },
                    ..owner()
                },
            ] {
                assert!(matches!(
                    authority.storage(&wrong),
                    Err(StoreError::StaleEpoch)
                ));
            }
        }

        #[tokio::test]
        async fn file_fence_refuses_a_latch_published_after_the_engine_recheck() {
            let armed = Arc::new(Mutex::new(None::<Arc<Guard>>));
            let fixture = FileFixture::new({
                let armed = armed.clone();
                move |point| {
                    if point == PublishPoint::AfterWork
                        && let Some(guard) = armed.lock().unwrap().take()
                    {
                        assert_eq!(guard.sample(), Err(Stopped));
                    }
                }
            });
            // Baseline, ordered's writer sample, then the regression at AfterWork.
            let authority = fixture.scripted(vec![1000, 1000, 999]).await;
            let before = fixture.document();
            let restart = fixture.restart().await;
            let fenced = authority.fence(authority.storage(&owner()).unwrap());
            *armed.lock().unwrap() = Some(authority.guard.clone());

            let result = fenced.transaction(owner(), Lane::Claims, claim).await;

            assert!(fenced.refused(), "refused()");
            assert!(matches!(result, Err(StoreError::StaleEpoch)));
            assert!(authority.stopped());
            assert_eq!(fixture.document(), before);
            assert_eq!(fixture.restart().await, restart);
            assert_eq!(fixture.lease().await, None);
            fixture
                .storage
                .restart_elapsed(owner(), &authority.session)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn file_fence_holds_publish_through_rename() {
            let armed = Arc::new(Mutex::new(None::<Arc<Guard>>));
            let publication = Arc::new(Mutex::new(None));
            let fixture = FileFixture::new({
                let armed = armed.clone();
                let publication = publication.clone();
                move |point| {
                    if point != PublishPoint::Renamed {
                        return;
                    }
                    let Some(guard) = armed.lock().unwrap().take() else {
                        return;
                    };
                    assert!(
                        matches!(guard.publish.try_lock(), Err(TryLockError::WouldBlock)),
                        "try_lock"
                    );
                    let (starting, started) = mpsc::sync_channel(0);
                    let publisher = thread::spawn({
                        let guard = guard.clone();
                        move || {
                            let contended =
                                matches!(guard.publish.try_lock(), Err(TryLockError::WouldBlock));
                            starting.send(contended).unwrap();
                            assert_eq!(guard.sample(), Err(Stopped));
                        }
                    });
                    assert!(started.recv().unwrap(), "publisher found the lock held");
                    let stopped_at_return = guard.stopped.load(Ordering::Acquire);
                    *publication.lock().unwrap() = Some((publisher, stopped_at_return));
                }
            });
            let authority = fixture.scripted(vec![1000, 1000, 999]).await;
            let fenced = authority.fence(authority.storage(&owner()).unwrap());
            *armed.lock().unwrap() = Some(authority.guard.clone());

            let lease = fenced
                .transaction(owner(), Lane::Claims, claim)
                .await
                .unwrap();

            let (publisher, stopped_at_return) = publication.lock().unwrap().take().unwrap();
            publisher.join().unwrap();
            assert!(!stopped_at_return);
            assert!(authority.stopped());
            assert!(!fenced.refused());
            assert_eq!(fixture.lease().await, Some(lease));
        }

        #[tokio::test]
        async fn file_fenced_write_stands_after_persist() {
            let fixture = FileFixture::new(|_| {});
            let authority = fixture.scripted(vec![1000, 1000, 999]).await;
            let before = fixture.document();
            let fenced = authority.fence(authority.storage(&owner()).unwrap());

            let lease = fenced
                .transaction(owner(), Lane::Claims, claim)
                .await
                .unwrap();
            let published = fixture.document();
            assert_ne!(published.0, before.0);
            assert_ne!(published.1, before.1);
            assert_eq!(fixture.lease().await, Some(lease.clone()));

            assert_eq!(authority.sample_stop(), Err(Stopped));
            assert!(!fenced.refused());
            assert_eq!(fixture.document(), published);
            assert_eq!(fixture.lease().await, Some(lease));
        }

        #[tokio::test]
        async fn file_renew_checked_after_stop_is_stopped_and_unchanged() {
            let fixture = FileFixture::new(|_| {});
            let authority = fixture.scripted(vec![1000, 1000, 999]).await;
            let evidence = orch_infra::clock::observe_local_process(std::process::id()).unwrap();
            let session = authority.session.clone();
            let lease = fixture
                .storage
                .transaction(owner(), Lane::Claims, {
                    let evidence = evidence.clone();
                    move |unit| {
                        let run = serde_json::from_value(serde_json::json!({
                            "id": "run", "task_id": "task", "agent_id": "agent",
                            "attempt": 1, "status": "running", "started_at": "synthetic",
                            "workspace_path": "synthetic", "prompt": ""
                        }))
                        .unwrap();
                        let ClaimedRunOutcome::Granted { lease, .. } =
                            unit.allocate_claimed_run(run, 0)?
                        else {
                            panic!("the fixture run must be new");
                        };
                        unit.reserve_restart_binding(&session, &lease, &evidence)?;
                        Ok(lease)
                    }
                })
                .await
                .unwrap();
            let renewed = authority
                .renew_checked(lease, evidence.clone(), 1)
                .await
                .unwrap();
            assert_eq!(renewed.expires_at, 1 + LEASE_MS);
            let before = fixture.document();
            let restart = fixture.restart().await;
            assert_eq!(
                restart.bindings["task"].lease.expires_at,
                renewed.expires_at
            );

            assert_eq!(authority.sample_stop(), Err(Stopped));
            let result = authority.renew_checked(renewed.clone(), evidence, 2).await;
            assert!(matches!(result, Err(RenewError::Stopped)));
            assert_eq!(fixture.document(), before);
            assert_eq!(fixture.restart().await, restart);
            assert_eq!(fixture.lease().await, Some(renewed));
        }
    }
}

/// Inactive local T12 assembly. The normal registry and daemon stay unchanged.
///
/// Before production wiring, the held stop path must bound grace and compute
/// its deadline with checked arithmetic before signaling. Supervision must own
/// the child through reap. Production must bind the manager to the trusted
/// installed image and the entry to the configured shared root, validating
/// opened object types and retaining their descriptor identities.
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "Private T12 producer; lifecycle integration has separate input gates"
)]
pub(crate) mod held_launch {
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use futures::StreamExt as _;
    use orch_core::adapter::{Adapter, AgentEvent, ExecuteHandle, ExecuteParams};
    use orch_core::error::{Error, Result};
    #[cfg(test)]
    use orch_core::process::HeldProcessManager;
    use orch_core::process::{
        HeldChild, HeldEntry, HeldSpawn, ProcessManager, Signal, SpawnOptions, SpawnReservation,
        SpawnedChild, StdioMode,
    };
    use orch_core::usage::{RunUsage, UsageFeed};
    pub(crate) use orch_infra::adapters::shell::exit_failure as classify_shell_exit;
    use orch_infra::adapters::{registry::AdapterRegistryFactory, shell::ShellAdapter};
    use orch_infra::process::held::{
        LaunchEvidence, LinuxHeldProcessManager, OriginalCompletion, ReleasedChildGuard,
    };
    // The two typed probes the lifecycle callers classify with. They are re-exported
    // here because the crate graph keeps `orch_infra` out of the lifecycle modules;
    // the one classifier stays with the lifecycle owner.
    pub(crate) use orch_infra::process::held::{
        LaunchRecord, LaunchRefused, LaunchSettlement, ReapUnresolved, with_release_deadline,
    };
    use tokio::sync::{Semaphore, oneshot};
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    /// A failure before any child was created.
    fn never_launched(error: Error) -> Error {
        LaunchRefused::mark(LaunchEvidence::NeverLaunched, error)
    }

    /// A refusal after the held child exists. Its native abort is bounded and
    /// typed: the refusal marked as reaped only when the original reaper
    /// proved the reap (an affirmed advisory beside a lost proof is not that),
    /// otherwise the original capability
    /// ([`orch_infra::process::held::ReapUnresolved`]) together with the
    /// refusal that made the caller abort.
    async fn refuse_after_launch(held: HeldChild, error: Error) -> Error {
        match held.abort().await {
            Ok(()) => LaunchRefused::mark(LaunchEvidence::LaunchedAndReaped, error),
            Err(unresolved) => match ReapUnresolved::of(&unresolved) {
                Some(typed) => typed.clone().after(&error),
                None => unresolved,
            },
        }
    }

    /// What a launch reports about its run beside its events: the usage its
    /// adapter reads from records it emits no event for (ADR 0033), and the
    /// model it pairs with one event (ADR 0040). Only the run's collector
    /// reads it, and nothing here is an event or activity.
    #[derive(Clone)]
    pub(crate) struct LaunchUsage {
        kind: &'static str,
        feed: UsageFeed,
        /// The model paired with the event last yielded.
        beside: Arc<Mutex<Option<String>>>,
    }
    impl LaunchUsage {
        fn new(kind: &'static str) -> Self {
            Self {
                kind,
                feed: UsageFeed::new(kind),
                beside: Arc::default(),
            }
        }

        /// Launch through [`Adapter::execute_observing_items`]. The paired
        /// model is set aside as its event is yielded, never read ahead, so a
        /// discarded event takes its model with it.
        fn execute(&self, adapter: &dyn Adapter, params: ExecuteParams) -> Result<ExecuteHandle> {
            let (pid, items) = adapter.execute_observing_items(params, self.feed.clone())?;
            let beside = self.beside.clone();
            let events = items
                .map(move |item| {
                    item.map(|(event, model)| {
                        *beside.lock().unwrap_or_else(|e| e.into_inner()) = model;
                        event
                    })
                })
                .boxed();
            Ok(ExecuteHandle { pid, events })
        }

        /// Fold what the adapter supplied up to and including `event`, in
        /// stream order. Call once for each event as it is consumed.
        pub(crate) fn observe(&self, event: &AgentEvent, usage: &mut RunUsage) {
            self.drain(usage);
            usage.observe_event(self.kind, event);
            let beside = self.beside.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(model) = beside {
                usage.model = Some(model);
            }
        }

        /// Take what was read from dropped records, also the last time, after
        /// the last consumed event. Codex's stay unread: counts and a model it
        /// reports only on its start records are left out of a run (#887).
        pub(crate) fn drain(&self, usage: &mut RunUsage) {
            if self.kind != "codex" {
                self.feed.drain_into(usage);
            }
        }
    }

    struct CommandRequest {
        command: String,
        args: Vec<String>,
        options: SpawnOptions,
        reply: oneshot::Sender<Result<SpawnedChild>>,
    }

    struct Rendezvous {
        ordinary: Mutex<Arc<dyn ProcessManager>>,
        expected: PathBuf,
        request: Mutex<Option<oneshot::Sender<CommandRequest>>>,
        #[cfg(test)]
        probe: Option<Arc<AdapterProbe>>,
    }
    #[async_trait]
    impl ProcessManager for Rendezvous {
        fn is_alive(&self, pid: u32) -> bool {
            self.ordinary
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .is_alive(pid)
        }
        fn kill(&self, pid: u32, signal: Signal) {
            let manager = self
                .ordinary
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            manager.kill(pid, signal);
        }
        async fn kill_with_grace(&self, pid: u32, grace: Duration) {
            let manager = self
                .ordinary
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            manager.kill_with_grace(pid, grace).await;
        }
        fn spawn(
            &self,
            command: &str,
            args: &[String],
            options: SpawnOptions,
        ) -> Result<SpawnedChild> {
            #[cfg(test)]
            if let Some(probe) = &self.probe {
                probe.before_spawn();
            }
            let Some(sender) = self
                .request
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            else {
                #[cfg(test)]
                if let Some(probe) = &self.probe {
                    probe.after_refusal();
                }
                return Err(Error::other("held adapter requested a second spawn"));
            };
            if options.cwd != self.expected {
                #[cfg(test)]
                {
                    drop(sender);
                    if let Some(probe) = &self.probe {
                        probe.after_refusal();
                    }
                }
                return Err(Error::other("held adapter changed workspace"));
            }
            let (reply, response) = oneshot::channel();
            sender
                .send(CommandRequest {
                    command: command.into(),
                    args: args.to_vec(),
                    options,
                    reply,
                })
                .map_err(|_| Error::other("held coordinator gone"))?;
            #[allow(unused_mut, reason = "the probe may replace the answer in tests")]
            let mut answer = response.blocking_recv();
            #[cfg(test)]
            if let Some(probe) = &self.probe {
                probe.after_receipt(&mut answer);
            }
            answer.map_err(|_| Error::other("held coordinator gone"))?
        }
    }

    /// One bounded execute worker per launch. No storage callback or coordinator
    /// needs a worker permit, and every adapter still constructs its own command.
    /// Supply the same registry factory used for ordinary preparation and probes;
    /// only execute receives the private rendezvous manager.
    pub(crate) fn request_hash(body: &[u8]) -> String {
        orch_infra::blob::BlobHash::of(body).to_string()
    }

    /// Test-only observation and parking of the adapter's execute worker, the
    /// blocking side of a launch. It sees exactly what the worker sees: the
    /// delivery it received, or its reply closed, and the instant the worker
    /// is gone. It can hold the worker where it stands, so a witness measures
    /// while the adapter is genuinely parked and not merely idle.
    #[cfg(test)]
    pub(crate) struct AdapterProbe {
        state: Mutex<ProbeState>,
        changed: std::sync::Condvar,
    }
    #[cfg(test)]
    #[derive(Default)]
    struct ProbeState {
        hold_after_receipt: bool,
        hold_after_refusal: bool,
        hold_before_spawn: bool,
        fault: Option<WorkerFault>,
        released: bool,
        received: Option<Received>,
        reply_closed: bool,
        refused: bool,
        join_pending: bool,
        worker_exited: bool,
        refusal_worker_exited: Option<bool>,
    }
    /// What the worker does with a child it received, instead of using it.
    #[cfg(test)]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum WorkerFault {
        /// Fail, as an adapter whose own execution failed does.
        Error,
        /// Panic.
        Panic,
        /// Hand back a handle for another number.
        WrongHandle,
    }
    /// The child the worker received through the reply: its number and which
    /// pipes it owns.
    #[cfg(test)]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct Received {
        pub(crate) pid: u32,
        pub(crate) stdout: bool,
        pub(crate) stderr: bool,
        pub(crate) stdin: bool,
    }
    /// How long a parked worker waits for its release before it gives up and
    /// goes on. It is longer than any fixture budget, so reaching it is the
    /// failure of a harness that never released the worker.
    #[cfg(test)]
    const PARK_WATCHDOG: Duration = Duration::from_secs(120);
    #[cfg(test)]
    impl AdapterProbe {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::default(),
                changed: std::sync::Condvar::new(),
            })
        }
        fn update(&self, change: impl FnOnce(&mut ProbeState)) {
            change(&mut self.state.lock().unwrap_or_else(|e| e.into_inner()));
            self.changed.notify_all();
        }
        fn read<T>(&self, look: impl FnOnce(&ProbeState) -> T) -> T {
            look(&self.state.lock().unwrap_or_else(|e| e.into_inner()))
        }
        /// Park the worker once it holds the received child, until
        /// [`Self::release`]. Arm it before the launch.
        pub(crate) fn hold_after_receipt(&self) {
            self.update(|state| state.hold_after_receipt = true);
        }
        /// Park the worker after its spawn was refused, with the request sender
        /// already gone, until [`Self::release`].
        pub(crate) fn hold_after_refusal(&self) {
            self.update(|state| state.hold_after_refusal = true);
        }
        /// Park the worker as it is about to ask for its spawn, before the
        /// request exists, until [`Self::release`].
        pub(crate) fn hold_before_spawn(&self) {
            self.update(|state| state.hold_before_spawn = true);
        }
        /// Let a worker parked before its spawn go on, leaving the other
        /// parks as they are.
        pub(crate) fn resume_spawn(&self) {
            self.update(|state| state.hold_before_spawn = false);
        }
        /// Have the worker fail as `fault` says once it has received a child.
        pub(crate) fn fail_after_receipt(&self, fault: WorkerFault) {
            self.update(|state| state.fault = Some(fault));
        }
        /// Let a parked worker go on.
        pub(crate) fn release(&self) {
            self.update(|state| state.released = true);
        }
        /// A guard that releases the worker when it drops, so a failing
        /// witness cannot strand a parked worker.
        pub(crate) fn release_on_drop(self: &Arc<Self>) -> ReleaseProbe {
            ReleaseProbe(self.clone())
        }
        /// The child the worker received, once it has: a genuine delivery, not
        /// a reply that was merely sent.
        pub(crate) fn received(&self) -> Option<Received> {
            self.read(|state| state.received)
        }
        /// Whether the worker's receive ended because the reply was closed.
        pub(crate) fn reply_closed(&self) -> bool {
            self.read(|state| state.reply_closed)
        }
        /// Whether the worker's own spawn was refused (a changed workspace).
        pub(crate) fn spawn_refused(&self) -> bool {
            self.read(|state| state.refused)
        }
        /// Whether delivery is parked on the worker's join: the join handle is
        /// in the pending worker branch of the select.
        pub(crate) fn join_pending(&self) -> bool {
            self.read(|state| state.join_pending)
        }
        /// Whether the worker has ended, its permit already returned.
        pub(crate) fn worker_exited(&self) -> bool {
            self.read(|state| state.worker_exited)
        }
        /// Whether the worker had actually exited when native refusal
        /// finished its bounded join, before any later caller work.
        pub(crate) fn refusal_worker_exited(&self) -> Option<bool> {
            self.read(|state| state.refusal_worker_exited)
        }
        fn record_refusal_join(&self) {
            self.update(|state| state.refusal_worker_exited = Some(state.worker_exited));
        }
        fn park(&self, held: impl Fn(&ProbeState) -> bool) {
            let end = std::time::Instant::now() + PARK_WATCHDOG;
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            while held(&state) && !state.released {
                let left = end.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    return;
                }
                state = self
                    .changed
                    .wait_timeout(state, left)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
        }
        fn before_spawn(&self) {
            self.park(|state| state.hold_before_spawn);
        }
        fn after_receipt(
            &self,
            answer: &mut std::result::Result<Result<SpawnedChild>, oneshot::error::RecvError>,
        ) {
            match &*answer {
                Ok(Ok(child)) => self.update(|state| {
                    state.received = Some(Received {
                        pid: child.pid,
                        stdout: child.stdout.is_some(),
                        stderr: child.stderr.is_some(),
                        stdin: child.stdin.is_some(),
                    });
                }),
                Err(_) => self.update(|state| state.reply_closed = true),
                Ok(Err(_)) => {}
            }
            self.park(|state| state.hold_after_receipt);
            let fault = self.read(|state| state.fault);
            match (fault, answer) {
                (Some(WorkerFault::Error), answer) => {
                    *answer = Ok(Err(Error::other("injected adapter failure")));
                }
                (Some(WorkerFault::Panic), _) => panic!("injected adapter panic"),
                (Some(WorkerFault::WrongHandle), Ok(Ok(child))) => {
                    child.pid = child.pid.wrapping_add(1);
                }
                _ => {}
            }
        }
        fn after_refusal(&self) {
            self.update(|state| state.refused = true);
            self.park(|state| state.hold_after_refusal);
        }
    }
    #[cfg(test)]
    pub(crate) struct ReleaseProbe(Arc<AdapterProbe>);
    #[cfg(test)]
    impl Drop for ReleaseProbe {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    /// Marks the worker as ended when its closure ends, however it ends.
    #[cfg(test)]
    struct WorkerExit(Arc<AdapterProbe>);
    #[cfg(test)]
    impl Drop for WorkerExit {
        fn drop(&mut self) {
            self.0.update(|state| state.worker_exited = true);
        }
    }
    /// The delivery's join of the worker, acknowledged on its first poll: from
    /// then on the join handle is the pending branch of the select.
    #[cfg(test)]
    struct JoinAck {
        worker: JoinHandle<Result<ExecuteHandle>>,
        probe: Option<Arc<AdapterProbe>>,
    }
    #[cfg(test)]
    impl std::future::Future for JoinAck {
        type Output = std::result::Result<Result<ExecuteHandle>, tokio::task::JoinError>;
        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            if let Some(probe) = &self.probe {
                probe.update(|state| state.join_pending = true);
            }
            std::pin::Pin::new(&mut self.worker).poll(cx)
        }
    }

    /// What a test controller receives while a held helper exists but nothing
    /// has been committed or released: the identity of that exact helper and
    /// the only way to let its start go on. Dropping it lets the start go on
    /// too, so an abandoned controller cannot strand a start.
    #[cfg(test)]
    pub(crate) struct HoldAck {
        pub(crate) identity: orch_core::process::ProcessIdentity,
        /// The held helper's own supervisor, which owns its reap.
        manager: Arc<LinuxHeldProcessManager>,
        proceed: oneshot::Sender<bool>,
    }
    #[cfg(test)]
    impl HoldAck {
        pub(crate) fn reap_faults(&self) -> std::sync::Arc<orch_infra::process::held::ReapFaults> {
            self.manager.reap_faults()
        }

        pub(crate) fn proceed(self) {
            let _ = self.proceed.send(true);
        }

        /// Refuse the hold after a real helper exists and owns its supervisor.
        pub(crate) fn refuse(self) {
            let _ = self.proceed.send(false);
        }

        /// Stops this exact helper through the supervisor that owns it: the
        /// stop is bound to its identity, never to a number, and returns once
        /// the supervisor has confirmed the exit and reaped it.
        pub(crate) async fn stop_helper(
            &self,
        ) -> orch_core::Result<orch_core::process::IdentifiedStop> {
            self.manager
                .stop_identified(&self.identity, std::time::Duration::from_secs(5))
                .await
        }
    }
    /// A test-only barrier in `Pending::hold`, after the helper is created and
    /// bound to its supervisor and before the start can observe, commit or
    /// release it. Each helper this gate sees is announced once, in order.
    #[cfg(test)]
    pub(crate) struct HoldGate {
        acks: tokio::sync::mpsc::UnboundedSender<HoldAck>,
    }
    #[cfg(test)]
    impl HoldGate {
        pub(crate) fn new() -> (Arc<Self>, tokio::sync::mpsc::UnboundedReceiver<HoldAck>) {
            let (acks, receiver) = tokio::sync::mpsc::unbounded_channel();
            (Arc::new(Self { acks }), receiver)
        }
        async fn pass(
            &self,
            identity: &orch_core::process::ProcessIdentity,
            manager: &Arc<LinuxHeldProcessManager>,
        ) -> bool {
            let (proceed, wait) = oneshot::channel();
            let ack = HoldAck {
                identity: identity.clone(),
                manager: manager.clone(),
                proceed,
            };
            self.acks.send(ack).is_err() || wait.await.unwrap_or(true)
        }
    }

    pub(crate) struct Factory {
        ordinary: Arc<dyn ProcessManager>,
        registries: AdapterRegistryFactory,
        workers: Arc<Semaphore>,
        manager: Arc<LinuxHeldProcessManager>,
        #[cfg(test)]
        gate: Option<Arc<HoldGate>>,
        #[cfg(test)]
        probe: Option<Arc<AdapterProbe>>,
        /// An attempt-specific probe for the next launch only.
        #[cfg(test)]
        next_probe: Mutex<Option<Arc<AdapterProbe>>>,
    }
    impl Factory {
        pub(crate) fn reap_return_bound(&self) -> Duration {
            self.manager.return_bound()
        }

        pub(crate) fn new(
            ordinary: Arc<dyn ProcessManager>,
            registries: AdapterRegistryFactory,
            manager: Arc<LinuxHeldProcessManager>,
            capacity: usize,
        ) -> Result<Self> {
            if capacity == 0 || capacity > manager.capacity() {
                return Err(Error::invalid_arguments("invalid held execute capacity"));
            }
            Ok(Self {
                ordinary,
                registries,
                manager,
                workers: Arc::new(Semaphore::new(capacity)),
                #[cfg(test)]
                gate: None,
                #[cfg(test)]
                probe: None,
                #[cfg(test)]
                next_probe: Mutex::new(None),
            })
        }
        #[cfg(test)]
        pub(crate) fn with_hold_gate(mut self, gate: Arc<HoldGate>) -> Self {
            self.gate = Some(gate);
            self
        }
        /// Observe, and where armed park, every execute worker this factory
        /// starts.
        #[cfg(test)]
        pub(crate) fn with_adapter_probe(mut self, probe: Arc<AdapterProbe>) -> Self {
            self.probe = Some(probe);
            self
        }
        /// Observe, and where armed park, the execute worker of the next launch
        /// only, instead of every launch: the probe is taken by that launch's
        /// `start` and later launches are observed by the all-attempt probe, if
        /// any. A later call before that launch replaces the probe.
        #[cfg(test)]
        pub(crate) fn observe_next_adapter(&self, probe: Arc<AdapterProbe>) {
            *self.next_probe.lock().unwrap_or_else(|e| e.into_inner()) = Some(probe);
        }
        /// How many execute-worker permits are free. A worker returns its
        /// permit when it ends.
        #[cfg(test)]
        pub(crate) fn worker_permits_available(&self) -> usize {
            self.workers.available_permits()
        }
        pub(crate) fn start(
            &self,
            kind: &str,
            params: ExecuteParams,
            admission: Box<dyn SpawnReservation>,
        ) -> Result<Pending> {
            self.start_command(kind, params, admission, None)
        }

        pub(crate) fn start_criterion(
            &self,
            criterion: orch_domain::ReviewCriterion,
            params: ExecuteParams,
            admission: Box<dyn SpawnReservation>,
        ) -> Result<Pending> {
            self.start_command(
                "shell",
                params,
                admission,
                Some(crate::review_runner::criterion_command(criterion)),
            )
        }

        fn start_command(
            &self,
            kind: &str,
            params: ExecuteParams,
            mut admission: Box<dyn SpawnReservation>,
            argv: Option<(&'static str, &'static [&'static str])>,
        ) -> Result<Pending> {
            if self.manager.is_closed() || !admission.try_admit() {
                return Err(Error::other("held execute admission closed"));
            }
            let permit = self
                .workers
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::other("held execute capacity exhausted"))?;
            let (sender, request) = oneshot::channel();
            #[cfg(test)]
            let attempt_probe = self
                .next_probe
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .or_else(|| self.probe.clone());
            let manager = Arc::new(Rendezvous {
                ordinary: Mutex::new(self.ordinary.clone()),
                expected: params.workspace.clone(),
                request: Mutex::new(Some(sender)),
                #[cfg(test)]
                probe: attempt_probe.clone(),
            });
            let registry = self.registries.build(manager.clone());
            let adapter = registry.require(kind)?.clone();
            let usage = LaunchUsage::new(adapter.kind());
            let launched = usage.clone();
            let cancel = params.cancel.clone();
            let context = tokio::runtime::Handle::current();
            #[cfg(test)]
            let probe = attempt_probe.clone();
            let launch_manager = manager.clone();
            let worker = tokio::task::spawn_blocking(move || {
                // Declared first, so it ends last: the permit is back before
                // the worker is seen to have ended.
                #[cfg(test)]
                let _ended = probe.map(WorkerExit);
                let _permit = permit;
                let _context = context.enter();
                // Keep the complete registry alive through execute, including
                // adapter-owned prompt files and the one-shot request sender.
                let _registry = registry;
                if let Some((program, args)) = argv {
                    // Use the same rendezvous and stream as an agent launch, but
                    // send the fixed program and argv to the held bootstrap.
                    Ok(ShellAdapter::new(launch_manager).execute_argv(
                        program,
                        &args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>(),
                        SpawnOptions {
                            cwd: params.workspace,
                            env: params.env,
                            stdin: StdioMode::Ignore,
                            inherit_env: params.inherit_env,
                        },
                        params.cancel,
                    )?)
                } else {
                    launched.execute(adapter.as_ref(), params)
                }
            });
            Ok(Pending {
                request,
                worker: Some(worker),
                admission: Some(admission),
                cancel,
                manager: self.manager.clone(),
                rendezvous: manager,
                record: LaunchRecord::new(),
                usage,
                #[cfg(test)]
                gate: self.gate.clone(),
                #[cfg(test)]
                probe: attempt_probe,
            })
        }
    }

    pub(crate) struct Pending {
        request: oneshot::Receiver<CommandRequest>,
        worker: Option<JoinHandle<Result<ExecuteHandle>>>,
        admission: Option<Box<dyn SpawnReservation>>,
        cancel: CancellationToken,
        manager: Arc<LinuxHeldProcessManager>,
        rendezvous: Arc<Rendezvous>,
        /// What the native launch learns, kept outside the launch future.
        record: LaunchRecord,
        usage: LaunchUsage,
        #[cfg(test)]
        gate: Option<Arc<HoldGate>>,
        #[cfg(test)]
        probe: Option<Arc<AdapterProbe>>,
    }
    impl Pending {
        /// What the adapter of this launch reports beside its events. Take it
        /// before holding the child, like [`Self::launch_record`].
        pub(crate) fn launch_usage(&self) -> LaunchUsage {
            self.usage.clone()
        }

        /// The record of this launch, armed by the first poll of the native
        /// launch and resolved by the native launch thread. Take it before
        /// [`Self::hold_evidenced`]: it outlives the future, so a launch that is
        /// cancelled, dropped or never answered still says whether a child may
        /// exist ([`LaunchRecord::settle_within`]).
        pub(crate) fn launch_record(&self) -> LaunchRecord {
            self.record.clone()
        }

        async fn request(&mut self) -> Result<CommandRequest> {
            let worker = self
                .worker
                .as_mut()
                .ok_or_else(|| Error::other("execute worker unavailable"))?;
            tokio::select! {
                biased;
                _=self.cancel.cancelled()=>Err(Error::other("held execute cancelled")),
                request=&mut self.request=>match request {
                    Ok(request)=>Ok(request),
                    Err(_)=>{
                        // The adapter's side of the request is gone without a
                        // command. It normally ends by itself; one that does
                        // not is left running, detached, and never holds the
                        // caller past the return bound.
                        let worker = self.worker.take().ok_or_else(||Error::other("execute worker unavailable"))?;
                        match tokio::time::timeout(self.manager.return_bound(), worker).await {
                            Err(_)=>Err(Error::other("held command request closed; execute worker still running")),
                            Ok(joined)=>match joined.map_err(|_|Error::other("execute worker panicked"))? {
                                Err(error)=>Err(error),
                                Ok(_)=>Err(Error::other("adapter finished without a launch request")),
                            },
                        }
                    }
                },
                result=worker=>{
                    self.worker.take();
                    match result.map_err(|_|Error::other("execute worker panicked"))? {
                        Err(error)=>Err(error),
                        Ok(_)=>Err(Error::other("adapter finished without a launch request")),
                    }
                }
            }
        }
        /// Create the held child. A failure is marked [`LaunchRefused`] only
        /// when no child can exist ([`LaunchEvidence::NeverLaunched`]: the
        /// adapter's request, admission, the workspace entry or the spawn
        /// itself failed) or the child was created and proved reaped before
        /// the failure returned ([`LaunchEvidence::LaunchedAndReaped`]). Any
        /// other failure carries no marker, and the caller must assume a child
        /// may exist: a cancellation while the launch is in flight, or a
        /// launch that ended without an answer.
        pub(crate) async fn hold_evidenced(mut self, entry: HeldEntry<'_>) -> Result<Prepared> {
            let manager = self.manager.clone();
            let request = self.request().await.map_err(never_launched)?;
            let options = request.options;
            let admission = self
                .admission
                .take()
                .ok_or_else(|| never_launched(Error::other("held admission unavailable")))?;
            // Checked before the launch is first polled, so that a cancelled
            // execute is told from a cancellation that overtook a launch.
            if self.cancel.is_cancelled() {
                return Err(never_launched(Error::other("held execute cancelled")));
            }
            let record = self.record.clone();
            let held = tokio::select! {
                biased;
                _=self.cancel.cancelled()=>{
                    // The launch future is dropped, which cancels the native
                    // launch; what it learns reaches the record. Mark only what
                    // that proves, within the return bound.
                    let cancelled = Error::other("held execute cancelled");
                    return Err(match record.settle_within(manager.return_bound()).await {
                        LaunchSettlement::NoLaunch => never_launched(cancelled),
                        LaunchSettlement::Reaped(_) => LaunchRefused::mark(LaunchEvidence::LaunchedAndReaped, cancelled),
                        LaunchSettlement::Uncertain { .. } => cancelled,
                    });
                }
                held=manager.spawn_held_recorded(admission,HeldSpawn { command:&request.command,args:&request.args,entry,env:options.env,stdin:options.stdin,inherit_env:options.inherit_env },&record)=>match held {
                    Ok(held)=>held,
                    Err(failure)=>{
                        // A native refusal is the primary cause. Close the
                        // adapter's reply first, so its worker sees the
                        // closure as a consequence of it, then join that
                        // worker for at most the return bound: it ends by
                        // itself, and one that does not is detached. Neither
                        // waits on the refused child's reap, which stays with
                        // its own reaper and record.
                        let error = failure.into_error();
                        drop(request.reply);
                        if let Some(worker) = self.worker.take() {
                            join_worker(worker, manager.return_bound()).await;
                            #[cfg(test)]
                            if let Some(probe) = &self.probe {
                                probe.record_refusal_join();
                            }
                        }
                        return Err(error);
                    }
                },
            };
            let supervisor = match manager.supervisor_for(held.identity()) {
                Ok(supervisor) => supervisor,
                Err(error) => return Err(refuse_after_launch(held, error).await),
            };
            *self
                .rendezvous
                .ordinary
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = supervisor;
            #[cfg(test)]
            if let Some(gate) = &self.gate
                && !gate.pass(held.identity(), &self.manager).await
            {
                return Err(refuse_after_launch(held, Error::other("test hold refused")).await);
            }
            Ok(Prepared {
                held: Some(held),
                reply: Some(request.reply),
                worker: self.worker.take(),
                cancel: self.cancel.clone(),
                manager,
                #[cfg(test)]
                probe: self.probe.clone(),
            })
        }

        /// [`Self::hold_evidenced`] with the port's own error, in its original
        /// variant, for a caller that has no use for the launch evidence. A
        /// refusal after the child exists is still the typed capability.
        pub(crate) async fn hold(self, entry: HeldEntry<'_>) -> Result<Prepared> {
            self.hold_evidenced(entry)
                .await
                .map_err(LaunchRefused::into_cause)
        }
    }

    pub(crate) struct Prepared {
        held: Option<HeldChild>,
        reply: Option<oneshot::Sender<Result<SpawnedChild>>>,
        worker: Option<JoinHandle<Result<ExecuteHandle>>>,
        cancel: CancellationToken,
        manager: Arc<LinuxHeldProcessManager>,
        #[cfg(test)]
        probe: Option<Arc<AdapterProbe>>,
    }
    impl Prepared {
        /// Keep delivery and native cleanup owned while the lifecycle consumes
        /// the sole child in its fenced start transaction.
        pub(crate) fn into_parts(mut self) -> Result<(HeldChild, Continuation)> {
            let held = self
                .held
                .take()
                .ok_or_else(|| Error::other("held child unavailable"))?;
            let identity = held.identity().clone();
            let cleanup = self.manager.retain_child(&identity)?;
            Ok((
                held,
                Continuation {
                    prepared: Some(self),
                    cleanup: Some(cleanup),
                    identity,
                },
            ))
        }

        pub(crate) fn child(&self) -> &HeldChild {
            self.held
                .as_ref()
                .expect("prepared child is owned until consuming release/abort")
        }
        pub(crate) async fn abort(mut self) -> Result<()> {
            let result = self
                .held
                .take()
                .ok_or_else(|| Error::other("held child unavailable"))?
                .abort()
                .await;
            self.reply.take();
            if let Some(worker) = self.worker.take() {
                join_worker(worker, self.manager.return_bound()).await;
            }
            result
        }
        /// Caller supplies the exact durable receipt before invoking this method.
        /// Return a cleanup-owning delivery, so loss of the caller still reaps.
        pub(crate) async fn release(mut self) -> Result<Delivery> {
            if self.cancel.is_cancelled() {
                self.abort().await?;
                return Err(Error::other("held execute cancelled"));
            }
            let held = self
                .held
                .take()
                .ok_or_else(|| Error::other("held child unavailable"))?;
            let identity = held.identity().clone();
            let cleanup = self.manager.retain_child(&identity)?;
            let child = match held.release() {
                Ok(child) => child,
                Err(error) => {
                    cleanup.abort().await?;
                    return Err(error);
                }
            };
            self.finish_delivery(child, cleanup, identity.pid)
                .await
                .map_err(|failure| failure.cleanup.unwrap_or(failure.cause))
        }

        async fn finish_delivery(
            mut self,
            child: SpawnedChild,
            cleanup: ReleasedChildGuard,
            expected_pid: u32,
        ) -> std::result::Result<Delivery, Box<DeliveryFailure>> {
            if child.pid != expected_pid {
                return Err(DeliveryFailure::after_reap(
                    Error::other("released child differs from held launch"),
                    cleanup,
                )
                .await);
            }
            let Some(reply) = self.reply.take() else {
                return Err(DeliveryFailure::after_reap(
                    Error::other("held response unavailable"),
                    cleanup,
                )
                .await);
            };
            let exit = child.exit.clone();
            if let Err(result) = reply.send(Ok(child)) {
                let cleanup_error = if let Ok(mut child) = result {
                    // Drain both real read ends through definitive reap even
                    // when the waiter disappeared, including exec diagnostics.
                    // The return is bounded like the abort: a child whose reap
                    // is unresolved may hold its pipes open, and the reaper
                    // keeps the child either way.
                    let bound = cleanup.return_bound();
                    let stopped = cleanup.abort();
                    let stdout = async {
                        if let Some(mut reader) = child.stdout.take() {
                            let _ = tokio::time::timeout(
                                bound,
                                tokio::io::copy(&mut reader, &mut tokio::io::sink()),
                            )
                            .await;
                        }
                    };
                    let stderr = async {
                        if let Some(mut reader) = child.stderr.take() {
                            let _ = tokio::time::timeout(
                                bound,
                                tokio::io::copy(&mut reader, &mut tokio::io::sink()),
                            )
                            .await;
                        }
                    };
                    let (result, _, _) = tokio::join!(stopped, stdout, stderr);
                    result.err()
                } else {
                    cleanup.abort().await.err()
                };
                return Err(Box::new(DeliveryFailure {
                    cause: Error::other("held execute waiter gone"),
                    cleanup: cleanup_error,
                }));
            }
            let Some(worker) = self.worker.take() else {
                return Err(DeliveryFailure::after_reap(
                    Error::other("execute worker unavailable"),
                    cleanup,
                )
                .await);
            };
            #[cfg(test)]
            let worker = JoinAck {
                worker,
                probe: self.probe.clone(),
            };
            let result = tokio::select! {
                biased;
                _=self.cancel.cancelled()=>Err(Error::other("held execute cancelled")),
                result=worker=>result.unwrap_or_else(|_|Err(Error::other("execute worker panicked"))),
            };
            match result {
                Ok(handle) if handle.pid == expected_pid => Ok(Delivery {
                    exit,
                    handle: Some(handle),
                    cleanup: Some(cleanup),
                }),
                Ok(_) => Err(DeliveryFailure::after_reap(
                    Error::other("adapter returned another child"),
                    cleanup,
                )
                .await),
                Err(error) => Err(DeliveryFailure::after_reap(error, cleanup).await),
            }
        }
    }

    /// Join the execute worker for at most `bound`. Its reply is closed and its
    /// cancellation requested before this, so it ends by itself; a worker that
    /// does not is left running, detached, and never holds the caller.
    async fn join_worker(worker: JoinHandle<Result<ExecuteHandle>>, bound: Duration) {
        let _ = tokio::time::timeout(bound, worker).await;
    }

    #[derive(Debug)]
    pub(crate) struct DeliveryFailure {
        pub(crate) cause: Error,
        pub(crate) cleanup: Option<Error>,
    }
    impl DeliveryFailure {
        async fn after_reap(cause: Error, cleanup: ReleasedChildGuard) -> Box<Self> {
            Box::new(Self {
                cause,
                cleanup: cleanup.abort().await.err(),
            })
        }
    }

    /// The reply and parked execute worker never separate from their native
    /// cleanup owner, including while a start write outlives its request wait.
    pub(crate) struct Continuation {
        prepared: Option<Prepared>,
        cleanup: Option<ReleasedChildGuard>,
        identity: orch_core::process::ProcessIdentity,
    }
    impl Drop for Continuation {
        fn drop(&mut self) {
            if let Some(prepared) = &self.prepared {
                prepared.cancel.cancel();
            }
            // Prepared closes the reply, and the native guard wakes its reaper.
            // Their independent workers retain admission until they exit.
        }
    }
    impl Continuation {
        pub(crate) async fn abort(mut self) -> Result<()> {
            let mut prepared = self.prepared.take().expect("continuation owns delivery");
            prepared.cancel.cancel();
            prepared.reply.take();
            let result = self
                .cleanup
                .take()
                .expect("continuation owns cleanup")
                .abort()
                .await;
            if let Some(worker) = prepared.worker.take() {
                join_worker(worker, prepared.manager.return_bound()).await;
            }
            result
        }

        pub(crate) async fn deliver(
            mut self,
            child: SpawnedChild,
        ) -> std::result::Result<Delivery, Box<DeliveryFailure>> {
            if child.pid != self.identity.pid {
                return Err(Box::new(DeliveryFailure {
                    cause: Error::other("released child differs from held launch"),
                    cleanup: self.abort().await.err(),
                }));
            }
            let prepared = self.prepared.take().expect("continuation owns delivery");
            let cleanup = self.cleanup.take().expect("continuation owns cleanup");
            prepared
                .finish_delivery(child, cleanup, self.identity.pid)
                .await
        }
    }

    pub(crate) struct Delivery {
        exit: orch_core::process::ExitSignal,
        handle: Option<ExecuteHandle>,
        cleanup: Option<ReleasedChildGuard>,
    }
    impl Delivery {
        /// Transfer the real handle and native cleanup together. Unlike the
        /// legacy acceptance seam, this does not disarm cleanup on handoff.
        pub(crate) fn supervise(mut self) -> Supervised {
            Supervised {
                exit: self.exit.clone(),
                handle: self.handle.take().expect("delivery owns adapter handle"),
                cleanup: self.cleanup.take().expect("delivery owns cleanup"),
            }
        }

        /// Synchronous transfer only after ordinary supervision has accepted the
        /// same identity. Dropping a pending delivery retains cleanup ownership.
        pub(crate) fn accept(mut self) -> ExecuteHandle {
            self.cleanup.take().expect("delivery owns cleanup").disarm();
            self.handle.take().expect("delivery owns adapter handle")
        }
    }
    pub(crate) struct Supervised {
        exit: orch_core::process::ExitSignal,
        pub(crate) handle: ExecuteHandle,
        cleanup: ReleasedChildGuard,
    }
    impl Supervised {
        /// Evidence from this exact child's original reaper, never a PID reread.
        /// It is advisory: it keeps its first outcome, so an inconclusive wait
        /// leaves it empty for good, and a dropped notifier reads as empty. An
        /// empty answer is not evidence that the child is still running or gone.
        pub(crate) fn original_exit(&self) -> Option<orch_core::process::ExitOutcome> {
            self.exit.try_get()
        }
        /// Waits for the advisory for at most the manager's return bound and
        /// then answers empty, which is no evidence either way.
        pub(crate) async fn wait_original_exit(&self) -> orch_core::process::ExitOutcome {
            tokio::time::timeout(self.cleanup.return_bound(), self.exit.wait())
                .await
                .unwrap_or_default()
        }
        /// The definitive evidence of this exact child's reap, separate from the
        /// advisory exit above, bound to the identity this delivery was made for.
        pub(crate) fn original_completion(&self) -> Result<OriginalCompletion> {
            self.cleanup.completion()
        }
        /// Wait passively for the original reaper's definitive exit evidence.
        pub(crate) fn wait_for_original_completion(
            &self,
            bound: Duration,
        ) -> impl std::future::Future<Output = Option<orch_core::process::ExitOutcome>> + use<>
        {
            use orch_infra::process::held::Completion;
            let proof = self.original_completion().ok();
            async move {
                match proof?.wait_within(bound).await {
                    Completion::Reaped(outcome) => Some(outcome),
                    Completion::Pending | Completion::Lost => None,
                }
            }
        }
        /// Stop the child and wait for the original reaper's definitive proof,
        /// through any number of failed reap observations, for at most the
        /// manager's return bound; then [`ReapUnresolved`]. It never reads
        /// absence, a replacement child or a silent notifier as proof. The
        /// caller keeps this custody and may ask again; the lease and the
        /// terminal write stay with it until the proof arrives.
        pub(crate) async fn prove_reap(&self) -> Result<orch_core::process::ExitOutcome> {
            self.cleanup
                .prove_reap_within(self.cleanup.return_bound())
                .await
        }
        /// [`Self::prove_reap`] for at most `bound`, then `ReapUnresolved`
        /// with the custody still here, the reaper still owning the child and
        /// its admission, and no further signal sent.
        pub(crate) async fn prove_reap_within(
            &self,
            bound: Duration,
        ) -> Result<orch_core::process::ExitOutcome> {
            self.cleanup.prove_reap_within(bound).await
        }
        /// EOF of an adapter stream alone is not proof of process exit. Stop the
        /// child and wait for the original reaper's proof. The wait is bounded
        /// for the caller: with no proof by then this returns
        /// `ReapUnresolved` (and the caller must not settle, write a terminal
        /// state or release the lease), the native reaper keeps the exact child
        /// and its admission, and the same attempt is asked again through
        /// [`LinuxHeldProcessManager::unresolved_reaps`] and `retain_child`.
        /// Dropping the future never gives up the child.
        pub(crate) async fn reap(self) -> Result<()> {
            self.reap_outcome().await.map(drop)
        }

        /// Like [`Self::reap`], returning the definitive same-child exit for
        /// callers whose advisory stream did not confirm the exit.
        pub(crate) async fn reap_outcome(self) -> Result<orch_core::process::ExitOutcome> {
            let bound = self.cleanup.return_bound();
            self.reap_outcome_within(bound).await
        }

        /// Consume the adapter and keep its original cleanup until the
        /// ordered stop's remaining reap window ends.
        pub(crate) async fn reap_outcome_within(
            self,
            bound: Duration,
        ) -> Result<orch_core::process::ExitOutcome> {
            self.cleanup.prove_reap_within(bound).await
        }
    }
    #[cfg(test)]
    pub(crate) mod tests {
        use super::*;
        use futures::StreamExt;
        use orch_core::process::{NoopSpawnAdmission, SpawnAdmission};
        use orch_core::test_support::{FakeProcessManager, FixedClock};
        use orch_infra::adapters::registry::build_registry_with_clock_spawn_domain_and_prompt_directory;
        use orch_infra::process::gate::SpawnDomain;
        use orch_infra::process::held::{Completion, LaunchFailure, LaunchState, ReapUnresolved};

        struct Capture {
            fake: FakeProcessManager,
            calls: Mutex<Vec<(String, Vec<String>, SpawnOptions)>>,
        }
        #[async_trait]
        impl ProcessManager for Capture {
            fn is_alive(&self, pid: u32) -> bool {
                self.fake.is_alive(pid)
            }
            fn kill(&self, pid: u32, signal: Signal) {
                self.fake.kill(pid, signal);
            }
            async fn kill_with_grace(&self, pid: u32, grace: Duration) {
                self.fake.kill_with_grace(pid, grace).await;
            }
            fn spawn(
                &self,
                command: &str,
                args: &[String],
                options: SpawnOptions,
            ) -> Result<SpawnedChild> {
                self.calls
                    .lock()
                    .unwrap()
                    .push((command.into(), args.to_vec(), options.clone()));
                self.fake.spawn(command, args, options)
            }
        }
        fn capture() -> Arc<Capture> {
            Arc::new(Capture {
                fake: FakeProcessManager::new(),
                calls: Mutex::new(Vec::new()),
            })
        }
        pub(crate) fn params(path: &std::path::Path) -> ExecuteParams {
            ExecuteParams {
                prompt: "synthetic request".into(),
                system_prompt: None,
                workspace: path.into(),
                env: std::collections::BTreeMap::from([("PARITY".into(), "one".into())]),
                inherit_env: Default::default(),
                config: orch_domain::AgentConfig {
                    command: Some("printf synthetic".into()),
                    ..Default::default()
                },
                cancel: CancellationToken::new(),
            }
        }
        fn factory(ordinary: Arc<dyn ProcessManager>, capacity: usize) -> Factory {
            let manager = Arc::new(
                LinuxHeldProcessManager::new(
                    &crate::container::held_image::shared(),
                    None,
                    Arc::new(orch_infra::process::gate::SpawnWork::default()),
                    capacity,
                )
                .unwrap(),
            );
            factory_for(ordinary, manager, capacity)
        }

        pub(crate) fn factory_for(
            ordinary: Arc<dyn ProcessManager>,
            manager: Arc<LinuxHeldProcessManager>,
            capacity: usize,
        ) -> Factory {
            Factory::new(
                ordinary,
                AdapterRegistryFactory::new(
                    Arc::new(FixedClock::new()),
                    SpawnDomain::default(),
                    None,
                ),
                manager,
                capacity,
            )
            .unwrap()
        }

        #[tokio::test]
        async fn split_handoff_preserves_the_sole_held_child_without_running_the_agent() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut input = params(root.path());
            input.config.command = Some("printf unauthorized > marker".into());
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            let (child, continuation) = prepared.into_parts().unwrap();
            assert_eq!(child.identity(), &identity);
            assert!(!root.path().join("marker").exists());
            child.abort().await.unwrap();
            drop(continuation);
            assert!(manager.observe(identity.pid).unwrap().is_none());
            assert!(work.is_idle());
        }

        #[tokio::test]
        async fn dropping_real_adapter_supervision_stops_and_reaps_the_same_released_child() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut input = params(root.path());
            input.config.command = Some("exec /bin/sleep 30".into());
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            let (child, continuation) = prepared.into_parts().unwrap();
            let delivery = continuation
                .deliver(child.release().unwrap())
                .await
                .unwrap();
            drop(delivery.supervise());
            tokio::time::timeout(Duration::from_secs(5), async {
                while manager.observe(identity.pid).unwrap().is_some() || !work.is_idle() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(work.is_idle());
        }

        #[tokio::test]
        async fn split_handoff_keeps_cleanup_until_real_adapter_supervision_reaps() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let ordinary: Arc<dyn ProcessManager> =
                Arc::new(orch_infra::process::SystemProcessManager);
            let factory = factory_for(ordinary, manager.clone(), 1);
            let mut input = params(root.path());
            input.config.command = Some("printf x >> marker; printf actual-output".into());
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            let (child, continuation) = prepared.into_parts().unwrap();
            assert_eq!(child.identity(), &identity);
            assert!(!root.path().join("marker").exists());
            let delivery = continuation
                .deliver(child.release().unwrap())
                .await
                .unwrap();
            let mut supervised = delivery.supervise();
            assert_eq!(supervised.handle.pid, identity.pid);
            let events = supervised.handle.events.by_ref().collect::<Vec<_>>().await;
            assert!(events.iter().all(|event| event.is_ok()));
            supervised.reap().await.unwrap();
            assert_eq!(std::fs::read(root.path().join("marker")).unwrap(), b"x");
            assert!(manager.observe(identity.pid).unwrap().is_none());
            assert!(work.is_idle());
        }

        /// A released, disposable original child under the real native
        /// supervision: its command runs in the task-local `root`, and the
        /// returned identity is the one the held launch reported.
        async fn supervise_original(
            factory: &Factory,
            root: &std::path::Path,
            command: &str,
        ) -> (Supervised, orch_core::process::ProcessIdentity) {
            let mut input = params(root);
            input.config.command = Some(command.into());
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            let (child, continuation) = prepared.into_parts().unwrap();
            let delivery = continuation
                .deliver(child.release().unwrap())
                .await
                .unwrap();
            (delivery.supervise(), identity)
        }

        /// Await `what` for at most ten seconds and name it when it does not return.
        async fn bounded<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
            match tokio::time::timeout(Duration::from_secs(10), future).await {
                Ok(value) => value,
                Err(_) => panic!("bounded wait for {what} elapsed"),
            }
        }

        async fn until(what: &str, mut done: impl FnMut() -> bool) {
            let end = std::time::Instant::now() + Duration::from_secs(10);
            while !done() {
                assert!(std::time::Instant::now() < end, "bounded wait for {what}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        /// An assertion that names its label first, so that the first failing
        /// assertion of a witness, and of every control that must fail it, is
        /// read from the panic text rather than from a line number.
        macro_rules! check {
            ($label:literal, $cond:expr $(,)?) => {
                assert!($cond, "[{}] {}", $label, stringify!($cond))
            };
            ($label:literal, $cond:expr, $($arg:tt)+) => {
                assert!($cond, "[{}] {}", $label, format_args!($($arg)+))
            };
        }

        /// The file a fixture writes in its root before any launch, and reads
        /// back strictly at the reported path after its last owner.
        const SENTINEL: &str = "sentinel";

        /// Whether the lookup itself says the path is not found: an
        /// existence test, which reads an error as absence, is not enough.
        fn strictly_absent(path: &std::path::Path) -> bool {
            matches!(
                std::fs::symlink_metadata(path),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound
            )
        }

        fn is_directory(path: &std::path::Path) -> bool {
            std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_dir())
        }

        fn is_regular_file(path: &std::path::Path) -> bool {
            std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_file())
        }

        /// The sentinel's bytes read back from `dir`, strictly.
        fn sentinel_is(dir: &std::path::Path, bytes: &[u8]) -> bool {
            std::fs::read(dir.join(SENTINEL)).is_ok_and(|read| read == bytes)
        }

        /// The native launch threads of this process: one per launch whose
        /// thread has not ended. Each test runs in a process of its own, so a
        /// count taken before a launch is the baseline its departure returns to.
        fn held_launch_threads() -> usize {
            std::fs::read_dir("/proc/self/task")
                .expect("this process's tasks")
                .filter_map(std::result::Result::ok)
                .filter(|task| {
                    std::fs::read(task.path().join("comm"))
                        .is_ok_and(|comm| comm.trim_ascii_end() == b"held-launch")
                })
                .count()
        }

        /// Run every case to its end, so that one failing case does not hide
        /// the others, then fail with the first failure's own message.
        async fn each_case<C, F, Fut>(cases: &[C], mut run: F)
        where
            C: std::fmt::Debug + Copy,
            F: FnMut(C) -> Fut,
            Fut: std::future::Future<Output = ()>,
        {
            use futures::FutureExt;
            let mut first = None;
            for case in cases {
                match std::panic::AssertUnwindSafe(run(*case))
                    .catch_unwind()
                    .await
                {
                    Ok(()) => eprintln!("CASE {case:?}: pass"),
                    Err(payload) => {
                        let message = payload
                            .downcast_ref::<String>()
                            .cloned()
                            .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).into()))
                            .unwrap_or_default();
                        eprintln!("CASE {case:?}: FAIL {message}");
                        first.get_or_insert(message);
                    }
                }
            }
            if let Some(message) = first {
                panic!("{message}");
            }
        }

        #[tokio::test]
        async fn a_normal_exit_is_proved_for_the_original_child_and_agrees_with_the_advisory_exit()
        {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let (mut supervised, identity) =
                supervise_original(&factory, root.path(), "printf x >> marker; exit 5").await;
            let proof = supervised.original_completion().unwrap();
            assert_eq!(proof.identity(), &identity);
            // The adapter reports a nonzero exit as an error event; the stream
            // ending is not the proof, the reaper's evidence is.
            let _ = bounded(
                "the adapter stream",
                supervised.handle.events.by_ref().collect::<Vec<_>>(),
            )
            .await;
            let reaped = bounded("the proof", proof.wait_within(Duration::from_secs(30))).await;
            let Completion::Reaped(outcome) = reaped else {
                panic!("expected proof, got {reaped:?}")
            };
            assert_eq!(outcome.code, Some(5));
            assert_eq!(
                bounded("the advisory exit", supervised.wait_original_exit()).await,
                outcome
            );
            assert_eq!(supervised.original_exit(), Some(outcome));
            assert!(work.is_idle());
            assert!(manager.observe(identity.pid).unwrap().is_none());
            bounded("the reap", supervised.reap()).await.unwrap();
            assert_eq!(std::fs::read(root.path().join("marker")).unwrap(), b"x");
        }

        #[tokio::test]
        async fn an_inconclusive_wait_keeps_custody_and_the_original_proof_settles_the_same_child()
        {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let faults = manager.reap_faults();
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let (supervised, identity) =
                supervise_original(&factory, root.path(), "exec /bin/sleep 30").await;
            let proof = supervised.original_completion().unwrap();
            faults.inject_inconclusive_wait();
            let first =
                tokio::time::timeout(Duration::from_millis(400), supervised.prove_reap()).await;
            assert!(first.is_err(), "the proof is withheld, not refused");
            until("the inconclusive observation", || {
                faults.inconclusive_wait_seen()
            })
            .await;
            // The advisory exit keeps its first outcome, empty for good: ADR
            // 0030. Nothing may settle on it, and nothing was lost by it.
            assert_eq!(
                supervised.original_exit(),
                Some(orch_core::process::ExitOutcome::default())
            );
            assert_eq!(proof.state(), Completion::Pending);
            assert!(!work.is_idle(), "admission stays with the unproven child");
            faults.resume_reap();
            // The custody is still here: the same supervision, asked again,
            // gets the proof of the child it was delivered for.
            let outcome = tokio::time::timeout(Duration::from_secs(10), supervised.prove_reap())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(outcome.signal, Some(9));
            assert_eq!(proof.state(), Completion::Reaped(outcome));
            assert_eq!(proof.identity(), &identity);
            assert_eq!(
                supervised.original_exit(),
                Some(orch_core::process::ExitOutcome::default())
            );
            // Reaping through the consuming path now succeeds on the same proof,
            // where the advisory exit alone would have refused it for good.
            bounded("the reap on the same proof", supervised.reap())
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), work.wait_idle())
                .await
                .unwrap();
            assert!(manager.observe(identity.pid).unwrap().is_none());
        }

        #[tokio::test]
        async fn a_dropped_advisory_notifier_leaves_the_original_proof_to_settle_the_child() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            manager.reap_faults().drop_advisory_notifier();
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let (supervised, identity) =
                supervise_original(&factory, root.path(), "exec /bin/sleep 30").await;
            let proof = supervised.original_completion().unwrap();
            let outcome = tokio::time::timeout(Duration::from_secs(10), supervised.prove_reap())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(outcome.signal, Some(9));
            assert_eq!(proof.state(), Completion::Reaped(outcome));
            // The proof is published before the notifier is dropped, so wait
            // for the advisory's empty answer first. A nonempty answer would be
            // an outcome nobody injected.
            assert_eq!(
                bounded(
                    "the advisory notifier to drop",
                    supervised.wait_original_exit()
                )
                .await,
                orch_core::process::ExitOutcome::default()
            );
            // The notifier is gone without an outcome: no evidence either way,
            // and an empty wait is not an exit.
            assert_eq!(supervised.original_exit(), None);
            bounded("the reap", supervised.reap()).await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), work.wait_idle())
                .await
                .unwrap();
            assert!(manager.observe(identity.pid).unwrap().is_none());
        }

        #[tokio::test]
        async fn withheld_proof_is_not_replaced_by_absence_a_timeout_or_another_child() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let faults = manager.reap_faults();
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                2,
            );
            let (first, first_identity) =
                supervise_original(&factory, root.path(), "exec /bin/sleep 30").await;
            let proof = first.original_completion().unwrap();
            faults.inject_inconclusive_wait();
            let _ = tokio::time::timeout(Duration::from_millis(100), first.prove_reap()).await;
            until("the inconclusive observation", || {
                faults.inconclusive_wait_seen()
            })
            .await;
            // The number is absent and the wait timed out: neither is proof.
            assert!(manager.observe(first_identity.pid).unwrap().is_none());
            assert_eq!(
                proof.wait_within(Duration::from_millis(300)).await,
                Completion::Pending
            );
            assert_eq!(proof.state(), Completion::Pending);
            // Another child settles normally. It proves itself and returns its
            // own admission only.
            let (second, second_identity) =
                supervise_original(&factory, root.path(), "exit 0").await;
            assert_ne!(second_identity, first_identity);
            let other = second.original_completion().unwrap();
            assert!(matches!(
                other.wait_within(Duration::from_secs(10)).await,
                Completion::Reaped(_)
            ));
            assert_eq!(proof.state(), Completion::Pending);
            assert!(!work.is_idle(), "the withheld child keeps its admission");
            faults.resume_reap();
            assert!(matches!(
                proof.wait_within(Duration::from_secs(10)).await,
                Completion::Reaped(_)
            ));
            bounded("the second reap", second.reap()).await.unwrap();
            bounded("the first reap", first.reap()).await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), work.wait_idle())
                .await
                .unwrap();
        }

        /// How the original child's reap stays without proof.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Withheld {
            /// The reaper's own `wait` keeps failing; it keeps the child.
            Inconclusive,
            /// The reaper ends without publishing the proof.
            Lost,
        }
        const BOTH: [Withheld; 2] = [Withheld::Inconclusive, Withheld::Lost];

        fn withhold(faults: &orch_infra::process::held::ReapFaults, how: Withheld) {
            match how {
                Withheld::Inconclusive => faults.inject_inconclusive_wait(),
                Withheld::Lost => faults.lose_proof(),
            }
        }

        async fn supervise_original_with(
            factory: &Factory,
            root: &std::path::Path,
            command: &str,
            cancel: CancellationToken,
        ) -> (Supervised, orch_core::process::ProcessIdentity) {
            let mut input = params(root);
            input.config.command = Some(command.into());
            input.cancel = cancel;
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            let (child, continuation) = prepared.into_parts().unwrap();
            let delivery = continuation
                .deliver(child.release().unwrap())
                .await
                .unwrap();
            (delivery.supervise(), identity)
        }

        /// What every caller path must show once it was returned `error`
        /// instead of the proof, and what a retry on the same attempt does.
        /// Nothing settled: the exact child and its admission stay with the
        /// reaper (or, for a lost reaper, nothing is left to ask), no terminal
        /// state or lease is released by the unresolved return, no signal is
        /// repeated, and a later ask for the same attempt gets its own proof.
        async fn then_the_same_child_is_proved(
            manager: &Arc<LinuxHeldProcessManager>,
            work: &Arc<orch_infra::process::gate::SpawnWork>,
            identity: &orch_core::process::ProcessIdentity,
            error: &Error,
            how: Withheld,
        ) {
            let faults = manager.reap_faults();
            let unresolved =
                ReapUnresolved::of(error).unwrap_or_else(|| panic!("an untyped return: {error}"));
            assert_eq!(&unresolved.identity, identity);
            match how {
                Withheld::Lost => {
                    // Nothing is left to ask, and nothing was inferred: the
                    // refusal names the lost reaper, which says nothing of the
                    // child, and the child was never reported gone by absence.
                    assert_eq!(unresolved.state, Completion::Lost);
                    assert!(manager.unresolved_reaps().is_empty());
                    assert!(manager.retain_child(identity).is_err());
                    // The capability the error carries stays a definitive
                    // refusal for the same child, never a reap.
                    let again = bounded("the retained refusal", {
                        unresolved.prove_within(Duration::from_secs(5))
                    })
                    .await
                    .unwrap_err();
                    let again = ReapUnresolved::of(&again).expect("typed refusal");
                    assert_eq!(again.state, Completion::Lost);
                    assert_eq!(&again.identity, identity);
                }
                Withheld::Inconclusive => {
                    assert_eq!(unresolved.state, Completion::Pending);
                    until("the inconclusive observation", || {
                        faults.inconclusive_wait_seen()
                    })
                    .await;
                    assert_eq!(manager.unresolved_reaps(), vec![identity.clone()]);
                    assert!(!work.is_idle(), "admission stays with the unproven child");
                    let sent = faults.signals_sent();
                    // Persistent: the capability the error carries asks again for
                    // the same attempt and stays unresolved, with no further signal.
                    for _ in 0..2 {
                        let again = bounded("the retry's bounded return", {
                            unresolved.prove_within(Duration::from_millis(150))
                        })
                        .await
                        .unwrap_err();
                        assert_eq!(
                            ReapUnresolved::of(&again).unwrap().state,
                            Completion::Pending
                        );
                        assert_eq!(faults.signals_sent(), sent, "no repeated signal");
                    }
                    // The reaper then finishes before anybody asks again. Each
                    // step is observed from outside, none through the capability
                    // under test: admission is back, every proof is published
                    // and the native registry no longer knows the child.
                    faults.resume_reap();
                    bounded("admission to return", work.wait_idle()).await;
                    until("the proof to be published", || faults.unproved().is_empty()).await;
                    until("the registry to drop the child", || {
                        manager.unresolved_reaps().is_empty()
                    })
                    .await;
                    assert!(
                        manager.retain_child(identity).is_err(),
                        "a lookup can no longer find the child"
                    );
                    // The first ask after publication gets that child's proof.
                    let outcome = bounded("the retained proof of the same child", {
                        unresolved.prove_within(Duration::from_secs(5))
                    })
                    .await
                    .unwrap();
                    assert_eq!(unresolved.identity, *identity);
                    assert_eq!(unresolved.completion().state(), Completion::Reaped(outcome));
                    assert_eq!(faults.signals_sent(), sent, "no repeated signal");
                }
            }
            bounded("admission to return", work.wait_idle()).await;
            assert!(manager.observe(identity.pid).unwrap().is_none());
        }

        #[tokio::test]
        async fn regular_supervision_reaps_with_a_bound_and_unrelated_lifecycle_work_proceeds() {
            for how in BOTH {
                let root = tempfile::tempdir().unwrap();
                let (manager, work, _seal) =
                    real_returning(root.path(), Some(Duration::from_millis(300)));
                withhold(&manager.reap_faults(), how);
                let factory = factory_for(
                    Arc::new(orch_infra::process::SystemProcessManager),
                    manager.clone(),
                    1,
                );
                let (supervised, identity) =
                    supervise_original(&factory, root.path(), "exec /bin/sleep 30").await;
                // The coordinator keeps its serial mutex across this call. Other
                // lifecycle work that needs it must run once the call returns,
                // while the original child is still unproven.
                let serial = Arc::new(tokio::sync::Mutex::new(()));
                let held = serial.clone().lock_owned().await;
                let other = tokio::spawn({
                    let serial = serial.clone();
                    async move {
                        let _turn = serial.lock().await;
                    }
                });
                let error = bounded("the coordinator's reap", supervised.reap())
                    .await
                    .unwrap_err();
                drop(held);
                bounded("independent lifecycle work", other).await.unwrap();
                then_the_same_child_is_proved(&manager, &work, &identity, &error, how).await;
            }
        }

        /// The criterion loop's shape: its token or its deadline ends the select,
        /// the adapter is cancelled, and the loop reaps the supervised child.
        async fn criterion_ends_by(deadline: bool, how: Withheld) {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) =
                real_returning(root.path(), Some(Duration::from_millis(300)));
            withhold(&manager.reap_faults(), how);
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let cancel = CancellationToken::new();
            let (mut supervised, identity) = supervise_original_with(
                &factory,
                root.path(),
                "exec /bin/sleep 30",
                cancel.clone(),
            )
            .await;
            let token = CancellationToken::new();
            if !deadline {
                token.cancel();
            }
            let timer =
                tokio::time::sleep(Duration::from_millis(if deadline { 50 } else { 600_000 }));
            tokio::pin!(timer);
            tokio::select! {
                biased;
                _ = token.cancelled() => cancel.cancel(),
                _ = &mut timer => cancel.cancel(),
                _ = supervised.handle.events.next() => {}
            }
            let error = bounded("the criterion's reap", supervised.reap())
                .await
                .unwrap_err();
            then_the_same_child_is_proved(&manager, &work, &identity, &error, how).await;
        }

        #[tokio::test]
        async fn a_cancelled_criterion_reaps_with_a_bound_and_keeps_the_original_child() {
            for how in BOTH {
                criterion_ends_by(false, how).await;
            }
        }

        #[tokio::test]
        async fn a_criterion_deadline_reaps_with_a_bound_and_keeps_the_original_child() {
            for how in BOTH {
                criterion_ends_by(true, how).await;
            }
        }

        #[tokio::test]
        async fn a_failed_release_returns_a_bounded_unresolved_and_keeps_the_original_child() {
            for how in BOTH {
                let root = tempfile::tempdir().unwrap();
                let (manager, work, _seal) =
                    real_returning(root.path(), Some(Duration::from_millis(300)));
                withhold(&manager.reap_faults(), how);
                let factory = factory_for(
                    Arc::new(orch_infra::process::SystemProcessManager),
                    manager.clone(),
                    1,
                );
                let mut input = params(root.path());
                input.config.command = Some("printf unauthorized > marker".into());
                let prepared = factory
                    .start("shell", input, NoopSpawnAdmission.reserve().await)
                    .unwrap()
                    .hold(HeldEntry::SharedRoot(root.path()))
                    .await
                    .unwrap();
                let identity = prepared.child().identity().clone();
                // A sealed launch budget refuses the release, so the release
                // aborts the child and reaps it.
                work.seal();
                let Err(error) = bounded("the failed release", prepared.release()).await else {
                    panic!("a sealed budget must refuse the release")
                };
                assert!(!root.path().join("marker").exists());
                then_the_same_child_is_proved(&manager, &work, &identity, &error, how).await;
            }
        }

        #[tokio::test]
        async fn a_failed_delivery_returns_a_bounded_unresolved_and_keeps_the_original_child() {
            for how in BOTH {
                let root = tempfile::tempdir().unwrap();
                let (manager, work, _seal) =
                    real_returning(root.path(), Some(Duration::from_millis(300)));
                withhold(&manager.reap_faults(), how);
                let factory = factory_for(
                    Arc::new(orch_infra::process::SystemProcessManager),
                    manager.clone(),
                    1,
                );
                let cancel = CancellationToken::new();
                let mut input = params(root.path());
                input.config.command = Some("exec /bin/sleep 30".into());
                input.cancel = cancel.clone();
                let prepared = factory
                    .start("shell", input, NoopSpawnAdmission.reserve().await)
                    .unwrap()
                    .hold(HeldEntry::SharedRoot(root.path()))
                    .await
                    .unwrap();
                let identity = prepared.child().identity().clone();
                let (child, continuation) = prepared.into_parts().unwrap();
                // The execute is cancelled while the delivery is in flight.
                cancel.cancel();
                let Err(failure) = bounded("the failed delivery", {
                    continuation.deliver(child.release().unwrap())
                })
                .await
                else {
                    panic!("a cancelled execute must not deliver")
                };
                let error = failure.cleanup.expect("the reap is the unresolved part");
                then_the_same_child_is_proved(&manager, &work, &identity, &error, how).await;
            }
        }

        /// An original child that starts a descendant outside its session and
        /// process group, so a stop of the child does not reach it, and that
        /// holds the child's pipes open. The descendant ends by itself once the
        /// fixture's `stop` marker exists in the root, or after 30 s. Returns
        /// the released child, its cleanup guard and the descendant's pid once
        /// it is running. The caller's [`Seal`] is armed before the child that
        /// makes the launch exists, so it owns the descendant from before it can
        /// escape the group, and registers its identity once that is known.
        async fn spawn_with_detached_descendant(
            manager: &Arc<LinuxHeldProcessManager>,
            seal: &Seal,
            root: &std::path::Path,
        ) -> (
            orch_core::process::ProcessIdentity,
            ReleasedChildGuard,
            SpawnedChild,
            u32,
        ) {
            spawn_with_detached_descendant_then(manager, seal, root, |_| {}).await
        }

        /// The original child's script. The launch is made only when its marker
        /// was written: a failed write ends the child with 97 and launches
        /// nothing, so the fixture never owes a descendant it did not mark.
        const DETACHED_SCRIPT: &str = "echo > launching || exit 97; \
                          /usr/bin/setsid /bin/sh -c 'echo $$ > descendant.pid; \
                          i=0; while [ ! -e stop ] && [ $i -lt 300 ]; \
                          do /bin/sleep 0.1; i=$((i+1)); done' & \
                          echo $! > descendant; exec /bin/sleep 30";

        /// [`spawn_with_detached_descendant`], calling `launched` with the
        /// descendant's pid once it is running and before its identity is
        /// registered with the seal. A failure raised there is a failure
        /// before registration.
        async fn spawn_with_detached_descendant_then(
            manager: &Arc<LinuxHeldProcessManager>,
            seal: &Seal,
            root: &std::path::Path,
            launched: impl FnOnce(u32),
        ) -> (
            orch_core::process::ProcessIdentity,
            ReleasedChildGuard,
            SpawnedChild,
            u32,
        ) {
            spawn_detached_then(
                manager,
                seal,
                root,
                Detached {
                    arm: true,
                    register: true,
                },
                launched,
            )
            .await
        }

        /// How a detached descendant's fixture is owed: whether the Seal is
        /// armed for it before the launch, and whether its identity is
        /// registered once it runs.
        #[derive(Clone, Copy)]
        struct Detached {
            arm: bool,
            register: bool,
        }

        async fn spawn_detached(
            manager: &Arc<LinuxHeldProcessManager>,
            seal: &Seal,
            root: &std::path::Path,
            how: Detached,
        ) -> (
            orch_core::process::ProcessIdentity,
            ReleasedChildGuard,
            SpawnedChild,
            u32,
        ) {
            spawn_detached_then(manager, seal, root, how, |_| {}).await
        }

        async fn spawn_detached_then(
            manager: &Arc<LinuxHeldProcessManager>,
            seal: &Seal,
            root: &std::path::Path,
            how: Detached,
            launched: impl FnOnce(u32),
        ) -> (
            orch_core::process::ProcessIdentity,
            ReleasedChildGuard,
            SpawnedChild,
            u32,
        ) {
            if how.arm {
                seal.arm_descendants();
            }
            // The original notes the launch before it makes it. The descendant
            // writes its own number first thing.
            let script = DETACHED_SCRIPT;
            // The attempt's record is installed in the fixture's cleanup state
            // before the launch is first polled, and kept through every exit.
            let record = seal.attempt();
            let held = manager
                .spawn_held_recorded(
                    NoopSpawnAdmission.reserve().await,
                    HeldSpawn {
                        command: "/bin/sh",
                        args: &["-c".into(), script.into()],
                        entry: HeldEntry::SharedRoot(root),
                        env: Default::default(),
                        stdin: orch_core::process::StdioMode::Ignore,
                        inherit_env: orch_core::process::EnvInheritance::Full,
                    },
                    &record,
                )
                .await
                .map_err(LaunchFailure::into_error)
                .unwrap();
            let identity = held.identity().clone();
            let cleanup = manager.retain_child(&identity).unwrap();
            let child = held.release().unwrap();
            // Wait for the descendant to exist and hold the pipes.
            let descendant = root.join("descendant");
            until("the descendant to start", || {
                std::fs::read_to_string(&descendant).is_ok_and(|pid| pid.ends_with('\n'))
            })
            .await;
            let pid: u32 = std::fs::read_to_string(&descendant)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            launched(pid);
            if how.register {
                seal.own_descendant(pid);
            }
            (identity, cleanup, child, pid)
        }

        /// The adapter's side of the reply is gone, so the delivery drains the
        /// child's pipes while it stops the child. A descendant that outlives
        /// the stop and keeps the pipes open must not hold the caller: the
        /// drain is bounded like the abort, and the original child's reap stays
        /// with its reaper. The descendant belongs to the fixture's [`Seal`],
        /// so it is stopped and gone before the root is removed whatever fails.
        #[tokio::test]
        async fn a_gone_waiter_delivery_returns_a_bounded_unresolved_past_a_descendant_holding_the_pipes()
         {
            for how in BOTH {
                let tmp = Arc::new(Mutex::new(FixtureDir::new()));
                let root = tmp.lock().unwrap().path().to_owned();
                let (manager, work, mut seal) =
                    real_returning(&root, Some(Duration::from_millis(300)));
                seal.owned_root = Some(tmp.clone());
                if matches!(how, Withheld::Lost) {
                    // A reaper that ended without proof is retention for an
                    // armed attempt, whatever happens to the child afterwards.
                    seal.expect_retention();
                    seal.bound = Duration::from_millis(500);
                }
                withhold(&manager.reap_faults(), how);
                let (identity, cleanup, child, _pid) =
                    spawn_with_detached_descendant(&manager, &seal, &root).await;
                // The receiver is dropped at once: nobody waits for the child.
                let (reply, gone) = oneshot::channel();
                drop(gone);
                let prepared = Prepared {
                    held: None,
                    reply: Some(reply),
                    worker: None,
                    cancel: CancellationToken::new(),
                    manager: manager.clone(),
                    probe: None,
                };
                let Err(failure) = bounded("the gone-waiter delivery", {
                    prepared.finish_delivery(child, cleanup, identity.pid)
                })
                .await
                else {
                    panic!("a delivery nobody waits for must not succeed")
                };
                assert_eq!(failure.cause.to_string(), "held execute waiter gone");
                let error = failure.cleanup.expect("the reap is the unresolved part");
                then_the_same_child_is_proved(&manager, &work, &identity, &error, how).await;
            }
        }

        #[tokio::test]
        async fn a_continuation_abort_returns_a_bounded_unresolved_and_keeps_the_original_child() {
            for how in BOTH {
                let root = tempfile::tempdir().unwrap();
                let (manager, work, _seal) =
                    real_returning(root.path(), Some(Duration::from_millis(300)));
                withhold(&manager.reap_faults(), how);
                let factory = factory_for(
                    Arc::new(orch_infra::process::SystemProcessManager),
                    manager.clone(),
                    1,
                );
                let mut input = params(root.path());
                input.config.command = Some("exec /bin/sleep 30".into());
                let prepared = factory
                    .start("shell", input, NoopSpawnAdmission.reserve().await)
                    .unwrap()
                    .hold(HeldEntry::SharedRoot(root.path()))
                    .await
                    .unwrap();
                let identity = prepared.child().identity().clone();
                let (child, continuation) = prepared.into_parts().unwrap();
                drop(child);
                let error = bounded("the continuation abort", continuation.abort())
                    .await
                    .unwrap_err();
                then_the_same_child_is_proved(&manager, &work, &identity, &error, how).await;
            }
        }

        /// Everything a failing fixture's unwind leaves behind, read where its
        /// scratch root would be removed.
        #[derive(Default)]
        struct AtRootRemoval {
            live_at_the_barrier: bool,
            idle: bool,
            unproved: Option<Vec<orch_core::process::ProcessIdentity>>,
            descendant_gone: Option<bool>,
            root_present: bool,
        }

        /// The fixture's manager and work, shared with its unwind observer.
        type FixtureSlot = Arc<
            Mutex<
                Option<(
                    Arc<LinuxHeldProcessManager>,
                    Arc<orch_infra::process::gate::SpawnWork>,
                )>,
            >,
        >;

        /// Dropped where the scratch root is removed: after the [`Seal`].
        struct RootRemoval {
            root: PathBuf,
            fixture: FixtureSlot,
            descendant: Arc<Mutex<Option<(u32, orch_core::process::ProcessStart)>>>,
            seen: Arc<Mutex<AtRootRemoval>>,
        }
        impl Drop for RootRemoval {
            fn drop(&mut self) {
                let fixture = self
                    .fixture
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
                if let Some((manager, work)) = fixture {
                    seen.idle = work.is_idle();
                    seen.unproved = Some(manager.reap_faults().unproved());
                    if let Some((pid, start)) = &*self.descendant.lock().unwrap() {
                        seen.descendant_gone = Some(descendant_gone(&manager, *pid, start));
                    }
                }
                seen.root_present = self.root.exists();
            }
        }

        /// The forced failures' markers.
        const FORCED_LIVE: &str =
            "forced fixture failure with the original child live at the pause";
        const FORCED_DESCENDANT: &str =
            "forced fixture failure before the detached descendant's stop marker";

        /// Run a failing fixture as its own task, so that its unwind is observed
        /// from outside, under a bound that names the stuck fixture.
        async fn forced_failure(
            what: &str,
            body: impl std::future::Future<Output = ()> + 'static,
        ) -> String {
            let local = tokio::task::LocalSet::new();
            let body = local.spawn_local(body);
            let joined = tokio::time::timeout(Duration::from_secs(60), local.run_until(body)).await;
            let failure = match joined {
                Ok(joined) => joined
                    .unwrap_err()
                    .try_into_panic()
                    .unwrap_or_else(|_| panic!("{what} must fail by panicking")),
                Err(_) => panic!("bounded wait for {what} to unwind elapsed"),
            };
            *failure
                .downcast::<String>()
                .unwrap_or_else(|_| panic!("{what} panicked without a message"))
        }

        /// A fixture whose assertion fails with the original child live at the
        /// armed barrier, supervised and not yet stopped. The failure must be
        /// the forced one, never a barrier wait or a teardown failure; the
        /// barrier must have been reached with the child live; and where the
        /// root would be removed the barrier is released, the live child
        /// stopped and affirmatively proved reaped, its admission returned and
        /// its number gone from the kernel.
        #[tokio::test]
        async fn a_failed_fixture_with_the_child_live_at_the_pause_is_torn_down_before_its_root_goes()
         {
            let seen = Arc::new(Mutex::new(AtRootRemoval::default()));
            let identity = Arc::new(Mutex::new(None));
            let fixture = Arc::new(Mutex::new(None));
            let failure = forced_failure("the live-child fixture", {
                let (seen, identity, fixture) = (seen.clone(), identity.clone(), fixture.clone());
                async move {
                    let root = tempfile::tempdir().unwrap();
                    // Declared before the `Seal`, so it drops after it, where the
                    // scratch root would be removed.
                    let _removal = RootRemoval {
                        root: root.path().to_owned(),
                        fixture: fixture.clone(),
                        descendant: Arc::new(Mutex::new(None)),
                        seen: seen.clone(),
                    };
                    let (manager, work, _seal) = real(root.path());
                    *fixture.lock().unwrap() = Some((manager.clone(), work.clone()));
                    let faults = manager.reap_faults();
                    let factory = factory_for(
                        Arc::new(orch_infra::process::SystemProcessManager),
                        manager.clone(),
                        1,
                    );
                    let (supervised, original) =
                        supervise_original(&factory, root.path(), "exec /bin/sleep 30").await;
                    *identity.lock().unwrap() = Some(original.clone());
                    // The barrier is in the supervising loop: the child is live
                    // and nothing asked of it is acted on until it is released.
                    faults.pause_settle(orch_infra::process::held::SettleStage::WhileLive);
                    until("the reaper to stop at the barrier", || {
                        faults.settle_paused_at()
                            == Some(orch_infra::process::held::SettleStage::WhileLive)
                    })
                    .await;
                    seen.lock().unwrap().live_at_the_barrier = !work.is_idle()
                        && supervised.original_completion().unwrap().state() == Completion::Pending
                        && manager.observe(original.pid).unwrap().as_ref() == Some(&original.start);
                    panic!("{}", FORCED_LIVE);
                }
            })
            .await;
            assert_eq!(
                failure, FORCED_LIVE,
                "the failure is the forced one, not a barrier wait or a teardown failure"
            );
            let seen = seen.lock().unwrap();
            assert!(
                seen.live_at_the_barrier,
                "the armed barrier held a live child"
            );
            assert!(seen.root_present, "the root outlives the teardown");
            assert!(seen.idle, "admission was returned before the root went");
            assert_eq!(
                seen.unproved,
                Some(Vec::new()),
                "the original child's proof was published before the root went"
            );
            let original = identity.lock().unwrap().clone().unwrap();
            let (manager, _work) = fixture.lock().unwrap().clone().unwrap();
            assert!(
                manager.observe(original.pid).unwrap().is_none(),
                "no survivor of the original child"
            );
        }

        /// A fixture that fails while its detached descendant (outside the
        /// original child's session and group, so outside what the original
        /// child's teardown reaches) is running, before anything writes its
        /// stop marker. The unwind must stop it and show it gone before the
        /// root is removed.
        #[tokio::test]
        async fn a_failed_fixture_with_a_detached_descendant_stops_it_before_its_root_goes() {
            let seen = Arc::new(Mutex::new(AtRootRemoval::default()));
            let descendant = Arc::new(Mutex::new(None));
            let fixture = Arc::new(Mutex::new(None));
            let root_path = Arc::new(Mutex::new(None));
            let failure = forced_failure("the descendant fixture", {
                let (seen, descendant, fixture, root_path) = (
                    seen.clone(),
                    descendant.clone(),
                    fixture.clone(),
                    root_path.clone(),
                );
                async move {
                    let tmp = Arc::new(Mutex::new(FixtureDir::new()));
                    let root = tmp.lock().unwrap().path().to_owned();
                    *root_path.lock().unwrap() = Some(root.clone());
                    let _removal = RootRemoval {
                        root: root.clone(),
                        fixture: fixture.clone(),
                        descendant: descendant.clone(),
                        seen: seen.clone(),
                    };
                    let (manager, work, mut seal) =
                        real_returning(&root, Some(Duration::from_millis(300)));
                    seal.owned_root = Some(tmp.clone());
                    *fixture.lock().unwrap() = Some((manager.clone(), work));
                    let (_identity, _cleanup, _child, pid) =
                        spawn_with_detached_descendant(&manager, &seal, &root).await;
                    let start = manager.observe(pid).unwrap().expect("running");
                    *descendant.lock().unwrap() = Some((pid, start.clone()));
                    seen.lock().unwrap().live_at_the_barrier =
                        !descendant_gone(&manager, pid, &start)
                            && !root.join(DESCENDANT_STOP).exists();
                    panic!("{}", FORCED_DESCENDANT);
                }
            })
            .await;
            assert_eq!(failure, FORCED_DESCENDANT);
            let seen = seen.lock().unwrap();
            assert!(
                seen.live_at_the_barrier,
                "the descendant was running with no stop marker when the fixture failed"
            );
            assert!(seen.root_present, "the root outlives the teardown");
            assert!(seen.idle, "admission was returned before the root went");
            assert_eq!(seen.unproved, Some(Vec::new()));
            assert_eq!(
                seen.descendant_gone,
                Some(true),
                "the descendant was stopped and gone before the root was removed"
            );
            let (manager, work) = fixture.lock().unwrap().clone().unwrap();
            assert!(work.is_idle());
            let (pid, start) = descendant.lock().unwrap().clone().unwrap();
            assert!(descendant_gone(&manager, pid, &start));
        }

        /// The first, pre-release abort with the reaper's advisory withheld,
        /// through the same split the lifecycle uses: the child is live and
        /// supervised, nothing is ever published, and the first abort returns at
        /// its bound with the typed result for the original child instead of
        /// holding its caller. The continuation is still driven, joins the
        /// adapter's worker and returns its own bounded result. The reaper keeps
        /// the child and its admission and nothing is signalled. After
        /// publication, the capability the first return carried gets the proof.
        #[tokio::test]
        async fn a_first_abort_with_the_advisory_withheld_is_bounded_and_the_continuation_still_gets_its_own_bound()
         {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) =
                real_returning(root.path(), Some(Duration::from_millis(300)));
            let faults = manager.reap_faults();
            faults.pause_settle(orch_infra::process::held::SettleStage::WhileLive);
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut input = params(root.path());
            input.config.command = Some("exec /bin/sleep 30".into());
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            until("the reaper to stop at the barrier", || {
                faults.settle_paused_at() == Some(orch_infra::process::held::SettleStage::WhileLive)
            })
            .await;
            let (child, continuation) = prepared.into_parts().unwrap();
            let started = std::time::Instant::now();
            let first = bounded("the first abort", child.abort()).await.unwrap_err();
            let elapsed = started.elapsed();
            assert!(
                elapsed >= Duration::from_millis(250) && elapsed < Duration::from_secs(5),
                "the first abort is bounded: {elapsed:?}"
            );
            let first = ReapUnresolved::of(&first).expect("a typed first abort");
            assert_eq!(first.state, Completion::Pending);
            assert_eq!(first.identity, identity);
            // The continuation is driven whatever the first abort returned: it
            // joins the worker and returns its own bounded result.
            let second = bounded("the continuation abort", continuation.abort())
                .await
                .unwrap_err();
            let second = ReapUnresolved::of(&second).expect("a typed continuation abort");
            assert_eq!(second.state, Completion::Pending);
            assert_eq!(second.identity, identity);
            assert_eq!(faults.signals_sent(), 0, "nothing was signalled");
            assert!(!work.is_idle(), "the reaper still owns the admission");
            assert_eq!(manager.unresolved_reaps(), vec![identity.clone()]);
            faults.resume_reap();
            let outcome = bounded("the retry after publication", {
                first.prove_within(Duration::from_secs(5))
            })
            .await
            .expect("the first return's capability gets the original proof");
            assert_eq!(first.completion().state(), Completion::Reaped(outcome));
            bounded("admission to return", work.wait_idle()).await;
            assert!(manager.observe(identity.pid).unwrap().is_none());
        }

        /// What a failed hold proves about its child, on both sides of the line.
        #[tokio::test]
        async fn a_failed_hold_is_marked_only_when_no_child_can_exist_or_it_was_reaped() {
            use orch_infra::process::held::{LaunchEvidence, LaunchRefused};
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                2,
            );
            let start = |cancel: CancellationToken, command: &str| {
                let mut input = params(root.path());
                input.config.command = Some(command.into());
                input.cancel = cancel;
                input
            };
            // An execute cancelled before the launch: nothing was created.
            let cancel = CancellationToken::new();
            cancel.cancel();
            let Err(error) = factory
                .start(
                    "shell",
                    start(cancel, "exec /bin/sleep 30"),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap()
                .hold_evidenced(HeldEntry::SharedRoot(root.path()))
                .await
            else {
                panic!("a cancelled execute must not hold")
            };
            assert_eq!(error.to_string(), "held execute cancelled");
            assert_eq!(
                LaunchRefused::of(&error).expect("marked").evidence,
                LaunchEvidence::NeverLaunched
            );
            // A refused workspace entry: the launch is refused before the spawn,
            // and the original variant is still there to be read.
            let missing = root.path().join("missing");
            let Err(error) = factory
                .start(
                    "shell",
                    start(CancellationToken::new(), "exec /bin/sleep 30"),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap()
                .hold_evidenced(HeldEntry::SharedRoot(&missing))
                .await
            else {
                panic!("a missing entry must not hold")
            };
            let marker = LaunchRefused::of(&error).expect("marked");
            assert_eq!(marker.evidence, LaunchEvidence::NeverLaunched);
            assert!(matches!(
                marker.cause(),
                Error::Domain(orch_domain::DomainError::Workspace { .. })
            ));
            assert!(matches!(
                LaunchRefused::into_cause(error),
                Error::Domain(orch_domain::DomainError::Workspace { .. })
            ));
            // The plain hold carries the port's own error, never the marker.
            let Err(error) = factory
                .start(
                    "shell",
                    start(CancellationToken::new(), "exec /bin/sleep 30"),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap()
                .hold(HeldEntry::SharedRoot(&missing))
                .await
            else {
                panic!("a missing entry must not hold")
            };
            assert!(LaunchRefused::of(&error).is_none());
            assert!(matches!(
                error,
                Error::Domain(orch_domain::DomainError::Workspace { .. })
            ));
            assert!(manager.unresolved_reaps().is_empty());
            bounded("admission", work.wait_idle()).await;
            until("the failed starts' workers to end", || {
                factory.workers.available_permits() == 2
            })
            .await;
            // A cancellation that overtakes a launch in flight proves nothing:
            // the launch may have created a child that nobody was told about.
            let cancel = CancellationToken::new();
            let pending = factory
                .start(
                    "shell",
                    start(cancel.clone(), "exec /bin/sleep 30"),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap();
            let record = pending.launch_record();
            // The cancel comes once the launch is in flight: its work is
            // tracked from the moment it begins, well before a child is ready.
            let overtaking = tokio::spawn({
                let work = work.clone();
                async move {
                    while work.is_idle() {
                        tokio::task::yield_now().await;
                    }
                    cancel.cancel()
                }
            });
            let Err(error) = pending
                .hold_evidenced(HeldEntry::SharedRoot(root.path()))
                .await
            else {
                panic!("a cancelled launch must not hold")
            };
            overtaking.await.unwrap();
            assert_eq!(error.to_string(), "held execute cancelled");
            // Whatever the native launch learned reaches the marker, and only
            // that: a cancel before the spawn is no launch, one after it was
            // reaped; never a claim the record does not make.
            let settled = record.settle_within(Duration::from_secs(5)).await;
            match LaunchRefused::of(&error).map(|marker| marker.evidence) {
                Some(LaunchEvidence::NeverLaunched) => {
                    assert_eq!(settled, LaunchSettlement::NoLaunch)
                }
                Some(LaunchEvidence::LaunchedAndReaped) => {
                    assert!(
                        matches!(settled, LaunchSettlement::Reaped(_)),
                        "{settled:?}"
                    )
                }
                None => assert!(
                    matches!(settled, LaunchSettlement::Uncertain { .. }),
                    "an unmarked cancellation is uncertain: {settled:?}"
                ),
            }
            // The native reaper still returns its admission.
            bounded("admission after the in-flight cancel", work.wait_idle()).await;
        }

        /// A refusal after the held child exists is never read as no launch: it
        /// aborts that child, bounded, and returns the original capability when
        /// the reap is unresolved or the reaped marker when it was affirmed.
        #[tokio::test]
        async fn a_refusal_after_the_launch_returns_the_child_capability_or_the_reaped_marker() {
            use orch_infra::process::held::{LaunchEvidence, LaunchRefused};
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) =
                real_returning(root.path(), Some(Duration::from_millis(300)));
            let faults = manager.reap_faults();
            let spawn_one = || async {
                manager
                    .spawn_held(
                        NoopSpawnAdmission.reserve().await,
                        HeldSpawn {
                            command: "/bin/sh",
                            args: &["-c".into(), "exec /bin/sleep 30".into()],
                            entry: HeldEntry::SharedRoot(root.path()),
                            env: Default::default(),
                            stdin: orch_core::process::StdioMode::Ignore,
                            inherit_env: orch_core::process::EnvInheritance::Full,
                        },
                    )
                    .await
                    .unwrap()
            };
            let held = spawn_one().await;
            let identity = held.identity().clone();
            let refused = bounded(
                "the refusal",
                refuse_after_launch(held, Error::other("supervision refused")),
            )
            .await;
            assert_eq!(refused.to_string(), "supervision refused");
            assert_eq!(
                LaunchRefused::of(&refused).expect("marked").evidence,
                LaunchEvidence::LaunchedAndReaped
            );
            bounded("admission", work.wait_idle()).await;
            assert!(manager.observe(identity.pid).unwrap().is_none());
            // The reap is unresolved: the capability, not the marker.
            let held = spawn_one().await;
            let identity = held.identity().clone();
            faults.inject_inconclusive_wait();
            let refused = bounded(
                "the unresolved refusal",
                refuse_after_launch(held, Error::other("supervision refused")),
            )
            .await;
            assert!(LaunchRefused::of(&refused).is_none());
            let unresolved = ReapUnresolved::of(&refused).expect("the original capability");
            assert_eq!(unresolved.identity, identity);
            assert_eq!(unresolved.state, Completion::Pending);
            assert_eq!(
                unresolved.refusal(),
                Some("supervision refused"),
                "the refusal is kept beside the capability"
            );
            assert!(refused.to_string().contains("supervision refused"));
            until("the inconclusive observation", || {
                faults.inconclusive_wait_seen()
            })
            .await;
            faults.resume_reap();
            bounded("the proof", unresolved.prove_within(Duration::from_secs(5)))
                .await
                .unwrap();
            bounded("admission", work.wait_idle()).await;
        }

        /// The failure raised by the fixture before it registers the detached
        /// descendant it has just launched.
        const FORCED_BEFORE_REGISTRATION: &str =
            "forced fixture failure after the detached launch and before its registration";

        /// A fixture that fails after its original child made the detached
        /// launch and before it registered the descendant's identity. The seal
        /// was armed before the launch, so its unwind stops the descendant and
        /// shows it gone, with the original child proved reaped and its
        /// admission returned, before the root is removed.
        #[tokio::test]
        async fn a_fixture_failing_before_the_descendant_is_registered_stops_it_before_its_root_goes()
         {
            let seen = Arc::new(Mutex::new(AtRootRemoval::default()));
            let descendant = Arc::new(Mutex::new(None));
            let fixture = Arc::new(Mutex::new(None));
            let registered = Arc::new(Mutex::new(None));
            let failure = forced_failure("the unregistered-descendant fixture", {
                let (seen, descendant, fixture, registered) = (
                    seen.clone(),
                    descendant.clone(),
                    fixture.clone(),
                    registered.clone(),
                );
                async move {
                    let tmp = Arc::new(Mutex::new(FixtureDir::new()));
                    let root = tmp.lock().unwrap().path().to_owned();
                    let _removal = RootRemoval {
                        root: root.clone(),
                        fixture: fixture.clone(),
                        descendant: descendant.clone(),
                        seen: seen.clone(),
                    };
                    let (manager, work, mut seal) =
                        real_returning(&root, Some(Duration::from_millis(300)));
                    seal.owned_root = Some(tmp.clone());
                    *fixture.lock().unwrap() = Some((manager.clone(), work));
                    let root_path = root.clone();
                    let observer = manager.clone();
                    let _ = spawn_with_detached_descendant_then(&manager, &seal, &root, {
                        let (seen, descendant) = (seen.clone(), descendant.clone());
                        move |pid| {
                            let start = observer.observe(pid).unwrap().expect("running");
                            *descendant.lock().unwrap() = Some((pid, start.clone()));
                            seen.lock().unwrap().live_at_the_barrier =
                                !descendant_gone(&observer, pid, &start)
                                    && !root_path.join(DESCENDANT_STOP).exists();
                            panic!("{}", FORCED_BEFORE_REGISTRATION);
                        }
                    })
                    .await;
                    *registered.lock().unwrap() = Some(seal.descendants.lock().unwrap().len());
                }
            })
            .await;
            assert_eq!(failure, FORCED_BEFORE_REGISTRATION);
            assert_eq!(
                *registered.lock().unwrap(),
                None,
                "the failure came before the descendant was registered"
            );
            let seen = seen.lock().unwrap();
            assert!(
                seen.live_at_the_barrier,
                "the descendant was running, unregistered, with no stop marker"
            );
            assert!(seen.root_present, "the root outlives the teardown");
            assert!(seen.idle, "admission was returned before the root went");
            assert_eq!(
                seen.unproved,
                Some(Vec::new()),
                "the original child's proof was published before the root went"
            );
            assert_eq!(
                seen.descendant_gone,
                Some(true),
                "the unregistered descendant was stopped and gone before the root went"
            );
        }

        /// A detached launch that cannot be accounted for keeps the root, named,
        /// even after the TempDir drops and regardless of the rename result.
        #[tokio::test]
        async fn an_unaccounted_detached_launch_keeps_and_names_the_root_even_when_its_rename_fails()
         {
            for rename_works in [false, true] {
                let parent = FixtureDir::new();
                let tmp = Arc::new(Mutex::new(FixtureDir::nested(&parent)));
                let root = tmp.lock().unwrap().path().to_owned();
                let (_manager, _work, mut seal) = real_returning(&root, None);
                seal.owned_root = Some(tmp.clone());
                seal.arm_descendants();
                std::fs::write(root.join(DESCENDANT_LAUNCHING), b"").unwrap();
                assert!(seal.launch_unaccounted().is_some());
                assert!(!seal.confirmed());
                let message = seal
                    .teardown(Duration::from_millis(200), || {
                        seal.persist_root(|from, to| {
                            if rename_works {
                                std::fs::rename(from, to)
                            } else {
                                Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                            }
                        })
                    })
                    .unwrap_err();
                assert!(
                    message
                        .contains("detached launch Some(\"a detached launch of unknown identity"),
                    "{message}"
                );
                let kept = if rename_works {
                    assert!(message.contains("persisted at"), "{message}");
                    assert!(!root.exists());
                    PathBuf::from(format!("{}.retained-unresolved", root.display()))
                } else {
                    assert!(message.contains("retained in place"), "{message}");
                    assert!(message.contains(&format!("{root:?}")), "{message}");
                    root.clone()
                };
                if !rename_works {
                    std::fs::write(
                        root.join(DESCENDANT_PID),
                        format!("{}\n", std::process::id()),
                    )
                    .unwrap();
                    assert!(
                        seal.launch_unaccounted()
                            .is_some_and(|why| why.contains("may still be running"))
                    );
                    assert!(!seal.confirmed());
                    std::fs::write(root.join(DESCENDANT_PID), b"2147483647\n").unwrap();
                    assert!(seal.launch_unaccounted().is_none());
                    assert!(seal.confirmed());
                    seal.teardown(Duration::from_millis(200), || unreachable!())
                        .unwrap();
                }
                // The retained directory stays while the cleanup is unconfirmed,
                // and goes with its last owner only once it is confirmed.
                assert!(kept.is_dir());
                drop(seal);
                drop(tmp);
                drop(parent);
                assert!(
                    !kept.exists(),
                    "a confirmed cleanup is removed by its last owner"
                );
            }
        }

        /// A cancellation that overtakes a launch whose child already exists,
        /// with the native launch thread not yet answering. Whether the caller
        /// awaits the cancelled hold or drops it, nothing is proved: the hold's
        /// error is unmarked, the record names the child and is uncertain,
        /// nothing is signalled, the admission stays, and once the native
        /// thread goes on it is the same child's own reap that settles the
        /// record.
        #[tokio::test]
        async fn a_cancellation_after_the_child_exists_is_unmarked_and_its_record_proves_the_reap_later()
         {
            use orch_infra::process::held::{LaunchState, SettleStage};
            for dropped in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let (manager, work, _seal) =
                    real_returning(root.path(), Some(Duration::from_millis(300)));
                let faults = manager.reap_faults();
                faults.pause_settle(SettleStage::AfterSpawn);
                let factory = factory_for(
                    Arc::new(orch_infra::process::SystemProcessManager),
                    manager.clone(),
                    1,
                );
                let cancel = CancellationToken::new();
                let mut input = params(root.path());
                input.config.command = Some("exec /bin/sleep 30".into());
                input.cancel = cancel.clone();
                let pending = factory
                    .start("shell", input, NoopSpawnAdmission.reserve().await)
                    .unwrap();
                let record = pending.launch_record();
                assert_eq!(record.state(), LaunchState::Unpolled);
                let mut hold = Box::pin(pending.hold_evidenced(HeldEntry::SharedRoot(root.path())));
                tokio::select! {
                    _ = &mut hold => panic!("a paused launch must not answer"),
                    _ = until("the child to exist", || {
                        faults.settle_paused_at() == Some(SettleStage::AfterSpawn)
                    }) => {}
                }
                assert!(matches!(
                    record.state(),
                    LaunchState::Launched {
                        proof: Completion::Pending,
                        ..
                    }
                ));
                cancel.cancel();
                if dropped {
                    drop(hold);
                } else {
                    let Err(error) = bounded("the cancelled hold", hold).await else {
                        panic!("a cancelled launch must not hold")
                    };
                    assert_eq!(error.to_string(), "held execute cancelled");
                    assert!(
                        LaunchRefused::of(&error).is_none(),
                        "a child may exist: the cancellation proves nothing"
                    );
                }
                let settled = record.settle_within(Duration::from_millis(300)).await;
                assert!(
                    matches!(
                        settled,
                        LaunchSettlement::Uncertain {
                            pid: Some(_),
                            state: Completion::Pending
                        }
                    ),
                    "{settled:?}"
                );
                assert!(
                    !work.is_idle(),
                    "the native thread still owns the admission"
                );
                assert_eq!(faults.signals_sent(), 0, "nothing was signalled");
                faults.resume_reap();
                let settled =
                    bounded("the record", record.settle_within(Duration::from_secs(8))).await;
                assert!(
                    matches!(settled, LaunchSettlement::Reaped(_)),
                    "{settled:?}"
                );
                bounded("admission", work.wait_idle()).await;
            }
        }

        /// The native launch loses its answer after the child exists and is
        /// held: the hold fails with no evidence (a launch may have happened),
        /// and the record, kept outside the failed hold, names that child and
        /// is settled by its own reaper's proof.
        #[tokio::test]
        async fn a_lost_native_reply_after_the_child_exists_is_unmarked_and_its_record_proves_the_reap()
         {
            use orch_infra::process::held::LaunchState;
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let faults = manager.reap_faults();
            faults.lose_reply();
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut input = params(root.path());
            input.config.command = Some("exec /bin/sleep 30".into());
            let pending = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            let record = pending.launch_record();
            let Err(error) = bounded(
                "the hold with a lost reply",
                pending.hold_evidenced(HeldEntry::SharedRoot(root.path())),
            )
            .await
            else {
                panic!("a lost reply must not hold")
            };
            assert!(
                LaunchRefused::of(&error).is_none(),
                "no answer, no evidence: {error}"
            );
            let LaunchState::Launched { pid, .. } = record.state() else {
                panic!("the child exists and the record says so")
            };
            let settled = bounded("the record", record.settle_within(Duration::from_secs(8))).await;
            assert!(
                matches!(settled, LaunchSettlement::Reaped(_)),
                "{settled:?}"
            );
            assert!(manager.observe(pid).unwrap().is_none());
            bounded("admission", work.wait_idle()).await;
        }

        /// The caller's join of the execute worker is bounded: a worker that
        /// does not end after its reply is closed and its cancellation
        /// requested is left running and never holds the continuation abort.
        #[tokio::test]
        async fn a_continuation_abort_does_not_wait_past_the_bound_for_a_stuck_worker() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) =
                real_returning(root.path(), Some(Duration::from_millis(300)));
            let args = ["-c".to_string(), "exec /bin/sleep 30".to_string()];
            let held = manager
                .spawn_held(
                    NoopSpawnAdmission.reserve().await,
                    HeldSpawn {
                        command: "/bin/sh",
                        args: &args,
                        entry: HeldEntry::SharedRoot(root.path()),
                        env: Default::default(),
                        stdin: orch_core::process::StdioMode::Ignore,
                        inherit_env: orch_core::process::EnvInheritance::Full,
                    },
                )
                .await
                .unwrap();
            let identity = held.identity().clone();
            let cleanup = manager.retain_child(&identity).unwrap();
            drop(held);
            let (stuck, release) = std::sync::mpsc::channel::<()>();
            let worker = tokio::task::spawn_blocking(move || {
                let _ = release.recv_timeout(Duration::from_secs(20));
                Err(Error::other("late"))
            });
            let continuation = Continuation {
                prepared: Some(Prepared {
                    held: None,
                    reply: None,
                    worker: Some(worker),
                    cancel: CancellationToken::new(),
                    manager: manager.clone(),
                    probe: None,
                }),
                cleanup: Some(cleanup),
                identity,
            };
            let started = std::time::Instant::now();
            let result = bounded("the continuation abort", continuation.abort()).await;
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_secs(5),
                "the stuck worker's join is bounded: {elapsed:?}"
            );
            assert!(
                result.is_ok(),
                "the child's own proof still settles: {result:?}"
            );
            drop(stuck);
            bounded("admission", work.wait_idle()).await;
        }

        /// The post-launch refusal with an affirmed advisory and a lost proof
        /// (the admitted `lose_proof` fault) is never the reaped marker: the
        /// original refusal and the typed unresolved result come back
        /// together, the evidence read is the definitive refusal, and the
        /// withheld case keeps the refusal too.
        #[tokio::test]
        async fn a_post_launch_refusal_with_an_affirmed_advisory_and_a_lost_proof_is_never_reaped()
        {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) =
                real_returning(root.path(), Some(Duration::from_millis(300)));
            let faults = manager.reap_faults();
            let args = ["-c".to_string(), "exec /bin/sleep 30".to_string()];
            let spawn_one = || async {
                manager
                    .spawn_held(
                        NoopSpawnAdmission.reserve().await,
                        HeldSpawn {
                            command: "/bin/sh",
                            args: &args,
                            entry: HeldEntry::SharedRoot(root.path()),
                            env: Default::default(),
                            stdin: orch_core::process::StdioMode::Ignore,
                            inherit_env: orch_core::process::EnvInheritance::Full,
                        },
                    )
                    .await
                    .unwrap()
            };
            faults.lose_proof();
            let held = spawn_one().await;
            let identity = held.identity().clone();
            let refused = bounded(
                "the refusal with a lost proof",
                refuse_after_launch(held, Error::other("release refused")),
            )
            .await;
            assert!(
                LaunchRefused::of(&refused).is_none(),
                "an affirmed advisory beside a lost proof is not a reap"
            );
            let unresolved = ReapUnresolved::of(&refused).expect("typed, with the capability");
            assert_eq!(unresolved.state, Completion::Lost);
            assert_eq!(unresolved.identity, identity);
            assert_eq!(unresolved.completion().state(), Completion::Lost);
            assert_eq!(unresolved.refusal(), Some("release refused"));
            assert!(refused.to_string().contains("release refused"), "{refused}");
            bounded("admission", work.wait_idle()).await;
            // Asking again is still the definitive refusal, still with its cause.
            let again = bounded(
                "the retry",
                unresolved.prove_within(Duration::from_millis(50)),
            )
            .await
            .unwrap_err();
            let again = ReapUnresolved::of(&again).unwrap();
            assert_eq!(again.state, Completion::Lost);
            assert_eq!(again.refusal(), Some("release refused"));
        }

        /// What a caller of a supervised child waits for is bounded: the
        /// advisory answers empty (no evidence) at the bound and the proof is
        /// `ReapUnresolved` at the bound, with nothing signalled and the same
        /// child proved once the reaper publishes.
        #[tokio::test]
        async fn the_advisory_and_proof_waits_of_a_supervised_child_return_at_the_bound() {
            use orch_infra::process::held::SettleStage;
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) =
                real_returning(root.path(), Some(Duration::from_millis(300)));
            let faults = manager.reap_faults();
            faults.pause_settle(SettleStage::WhileLive);
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let (supervised, identity) =
                supervise_original(&factory, root.path(), "exec /bin/sleep 30").await;
            until("the reaper to stop at the barrier", || {
                faults.settle_paused_at() == Some(SettleStage::WhileLive)
            })
            .await;
            let started = std::time::Instant::now();
            let advisory = bounded("the advisory", supervised.wait_original_exit()).await;
            assert_eq!(advisory, orch_core::process::ExitOutcome::default());
            assert!(started.elapsed() >= Duration::from_millis(250));
            let started = std::time::Instant::now();
            let error = bounded("the proof", supervised.prove_reap())
                .await
                .unwrap_err();
            let elapsed = started.elapsed();
            assert!(
                elapsed >= Duration::from_millis(250) && elapsed < Duration::from_secs(5),
                "{elapsed:?}"
            );
            let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
            assert_eq!(unresolved.state, Completion::Pending);
            assert_eq!(unresolved.identity, identity);
            assert_eq!(faults.signals_sent(), 0);
            assert!(!work.is_idle());
            faults.resume_reap();
            bounded("the proof", unresolved.prove_within(Duration::from_secs(8)))
                .await
                .expect("the same child is proved once the reaper publishes");
            bounded("admission", work.wait_idle()).await;
        }

        /// The kernel's own process stat decides, and an unreadable or
        /// malformed one is never absence.
        #[test]
        fn a_fixture_reads_only_a_confirmed_absence_as_gone() {
            assert_eq!(
                seen_from_error::<()>(std::io::Error::from(std::io::ErrorKind::NotFound)),
                Seen::Gone
            );
            assert_eq!(
                seen_from_error::<()>(std::io::Error::from_raw_os_error(3)),
                Seen::Gone
            );
            for denied in [
                std::io::Error::from(std::io::ErrorKind::PermissionDenied),
                std::io::Error::from_raw_os_error(5),
            ] {
                assert!(matches!(seen_from_error::<()>(denied), Seen::Unknown(_)));
            }
            assert_eq!(
                stat_state(b"42 (sh) Z 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19"),
                Seen::Gone
            );
            assert_eq!(
                stat_state(b"42 (sh) X 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19"),
                Seen::Gone
            );
            assert_eq!(
                stat_state(b"42 (a) b) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19"),
                Seen::Present(())
            );
            assert!(matches!(stat_state(b"42 (sh) Z 1 2 3"), Seen::Unknown(_)));
            assert!(matches!(
                stat_state(b"42 (sh) X 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 invalid"),
                Seen::Unknown(_)
            ));
            assert!(matches!(stat_state(b"no comm here"), Seen::Unknown(_)));
            assert!(matches!(stat_state(b"42 (sh) "), Seen::Unknown(_)));
            assert!(matches!(stat_state(b""), Seen::Unknown(_)));
        }

        /// The detached launch is gated on its marker: with the marker
        /// unwritable the original child ends with 97 and launches nothing.
        #[tokio::test]
        async fn the_detached_launch_is_made_only_after_its_marker_was_written() {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().to_owned();
            let (manager, _work, _seal) = real_returning(&root, None);
            // A directory sits where the marker file goes: the write fails.
            std::fs::create_dir(root.join(DESCENDANT_LAUNCHING)).unwrap();
            let args = ["-c".to_string(), DETACHED_SCRIPT.to_string()];
            let held = manager
                .spawn_held(
                    NoopSpawnAdmission.reserve().await,
                    HeldSpawn {
                        command: "/bin/sh",
                        args: &args,
                        entry: HeldEntry::SharedRoot(&root),
                        env: Default::default(),
                        stdin: orch_core::process::StdioMode::Ignore,
                        inherit_env: orch_core::process::EnvInheritance::Full,
                    },
                )
                .await
                .unwrap();
            let cleanup = manager.retain_child(held.identity()).unwrap();
            let child = held.release().unwrap();
            let exit = bounded("the original's exit", child.exit.wait()).await;
            assert_eq!(exit.code, Some(97), "{exit:?}");
            assert!(!root.join("descendant").exists());
            assert!(!root.join("descendant.pid").exists());
            bounded(
                "the proof",
                cleanup.prove_reap_within(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        }

        /// A rename that works and one that fails: the retention is the same.
        fn rename_or_refuse(
            works: bool,
        ) -> impl Fn(&std::path::Path, &std::path::Path) -> std::io::Result<()> {
            move |from, to| {
                if works {
                    std::fs::rename(from, to)
                } else {
                    Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                }
            }
        }

        /// A launch that is armed and marked but cannot be accounted for from
        /// what can be read: an unreadable marker, an unreadable or malformed
        /// number, a number whose process cannot be observed. None of them is
        /// an absence, so the root stays, named, whatever its rename does.
        #[tokio::test]
        async fn an_unobservable_unregistered_launch_keeps_and_names_the_root() {
            use std::sync::atomic::Ordering::SeqCst;
            for rename_works in [true, false] {
                let parent = FixtureDir::new();
                let tmp = Arc::new(Mutex::new(FixtureDir::nested(&parent)));
                let root = tmp.lock().unwrap().path().to_owned();
                let (_manager, _work, mut seal) = real_returning(&root, None);
                seal.owned_root = Some(tmp.clone());
                seal.arm_descendants();
                std::fs::write(root.join(DESCENDANT_LAUNCHING), b"").unwrap();
                let live = std::process::id();
                // The marker itself cannot be observed.
                seal.observation_fails.store(true, SeqCst);
                let why = seal.launch_unaccounted().expect("an unreadable marker");
                assert!(why.contains("marker cannot be observed"), "{why}");
                assert!(!seal.confirmed());
                // A number that cannot be read, however present the process is.
                seal.observation_fails.store(false, SeqCst);
                std::fs::create_dir(root.join(DESCENDANT_PID)).unwrap();
                let why = seal.launch_unaccounted().expect("an unreadable number");
                assert!(why.contains("number cannot be read"), "{why}");
                std::fs::remove_dir(root.join(DESCENDANT_PID)).unwrap();
                // A malformed number.
                for text in [
                    &b"garbage\n"[..],
                    b"",
                    b"0",
                    b"-3",
                    b"4294967295",
                    b"\xff\xfe",
                ] {
                    std::fs::write(root.join(DESCENDANT_PID), text).unwrap();
                    let why = seal.launch_unaccounted().expect("a malformed number");
                    assert!(why.contains("number is malformed"), "{why}");
                }
                // A good number whose process cannot be observed.
                std::fs::write(root.join(DESCENDANT_PID), format!("{live}\n")).unwrap();
                assert!(
                    seal.launch_unaccounted()
                        .is_some_and(|why| why.contains("may still be running"))
                );
                seal.observation_fails.store(true, SeqCst);
                let why = seal.launch_unaccounted().expect("an unobservable process");
                assert!(
                    why.contains("cannot be observed") || why.contains("cannot be read"),
                    "{why}"
                );
                assert!(!seal.confirmed());
                // The teardown keeps the root, named, and does not panic.
                let message = seal
                    .teardown(Duration::from_millis(300), || {
                        seal.persist_root(rename_or_refuse(rename_works))
                    })
                    .unwrap_err();
                assert!(message.contains("detached launch Some("), "{message}");
                let kept = if rename_works {
                    assert!(message.contains("persisted at"), "{message}");
                    PathBuf::from(format!("{}.retained-unresolved", root.display()))
                } else {
                    assert!(message.contains("retained in place"), "{message}");
                    root.clone()
                };
                // Only a confirmed absence settles it.
                seal.observation_fails.store(false, SeqCst);
                let confirmed = kept.join(DESCENDANT_PID);
                std::fs::write(&confirmed, b"2147483647\n").unwrap();
                seal.root = kept.clone();
                assert!(seal.launch_unaccounted().is_none());
                assert!(seal.confirmed());
                assert!(kept.is_dir(), "the retained root stays while unconfirmed");
                drop(seal);
                drop(tmp);
                drop(parent);
                assert!(
                    !kept.exists(),
                    "a confirmed cleanup is removed by its last owner"
                );
            }
        }

        /// A registered descendant whose process cannot be observed at
        /// teardown is not gone: the unwind neither panics nor removes the
        /// root, and names what it could not confirm, whatever the rename does.
        #[tokio::test]
        async fn an_unobservable_registered_descendant_keeps_and_names_the_root() {
            use std::sync::atomic::Ordering::SeqCst;
            for rename_works in [true, false] {
                let parent = FixtureDir::new();
                let tmp = Arc::new(Mutex::new(FixtureDir::nested(&parent)));
                let root = tmp.lock().unwrap().path().to_owned();
                let (manager, _work, mut seal) =
                    real_returning(&root, Some(Duration::from_millis(300)));
                seal.owned_root = Some(tmp.clone());
                let (_identity, cleanup, child, pid) =
                    spawn_with_detached_descendant(&manager, &seal, &root).await;
                // The original goes; the descendant is outside what that reaches.
                drop(child);
                drop(cleanup);
                seal.observation_fails.store(true, SeqCst);
                assert_eq!(seal.descendants_alive(), vec![pid]);
                assert!(!seal.confirmed());
                let message = seal
                    .teardown(Duration::from_millis(400), || {
                        seal.persist_root(rename_or_refuse(rename_works))
                    })
                    .unwrap_err();
                assert!(
                    message.contains(&format!("detached descendants alive [{pid}]")),
                    "{message}"
                );
                let kept = if rename_works {
                    assert!(message.contains("persisted at"), "{message}");
                    PathBuf::from(format!("{}.retained-unresolved", root.display()))
                } else {
                    assert!(message.contains("retained in place"), "{message}");
                    root.clone()
                };
                assert!(kept.join("descendant.pid").is_file());
                // Observation back: the descendant, told to stop, is confirmed gone.
                seal.observation_fails.store(false, SeqCst);
                seal.root = kept.clone();
                until("the descendant to be confirmed gone", || seal.confirmed()).await;
                assert!(kept.is_dir());
                drop(seal);
                drop(tmp);
                drop(parent);
                assert!(
                    !kept.exists(),
                    "a confirmed cleanup is removed by its last owner"
                );
            }
        }

        /// A factory over `manager` whose execute workers the probe observes.
        fn probed(manager: &Arc<LinuxHeldProcessManager>) -> (Factory, Arc<AdapterProbe>) {
            let probe = AdapterProbe::new();
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            )
            .with_adapter_probe(probe.clone());
            (factory, probe)
        }

        /// A one-shot probe observes the execute worker of the next launch
        /// only: the launch after it is not observed.
        #[tokio::test]
        async fn observe_next_adapter_probes_the_next_launch_only() {
            let root = tempfile::tempdir().unwrap();
            let (manager, _work, _seal) =
                real_returning(root.path(), Some(Duration::from_millis(300)));
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let probe = AdapterProbe::new();
            factory.observe_next_adapter(probe.clone());
            let mut input = params(root.path());
            input.config.command = Some("sleep 30".into());
            let first = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            check!(
                "obs-first",
                first
                    .probe
                    .as_ref()
                    .is_some_and(|seen| Arc::ptr_eq(seen, &probe)),
                "the next launch carries the probe"
            );
            let prepared = first
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            bounded("the first abort", prepared.abort()).await.unwrap();
            until("the observed worker to end", || probe.worker_exited()).await;
            let mut input = params(root.path());
            input.config.command = Some("sleep 30".into());
            let second = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            check!(
                "obs-second",
                second.probe.is_none(),
                "the launch after it is not observed"
            );
            let prepared = second
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            bounded("the second abort", prepared.abort()).await.unwrap();
        }

        /// A held launch of `command`, with the identity of its child.
        async fn held_child(
            factory: &Factory,
            root: &std::path::Path,
            command: &str,
            cancel: CancellationToken,
        ) -> (Prepared, orch_core::process::ProcessIdentity) {
            let mut input = params(root);
            input.config.command = Some(command.into());
            input.cancel = cancel;
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            (prepared, identity)
        }

        /// What `Prepared::release` holds between releasing the child and
        /// delivering it: the launch, the released child and its exact guard.
        fn released(
            mut prepared: Prepared,
            manager: &Arc<LinuxHeldProcessManager>,
        ) -> (Prepared, SpawnedChild, ReleasedChildGuard) {
            let held = prepared.held.take().unwrap();
            let identity = held.identity().clone();
            let cleanup = manager.retain_child(&identity).unwrap();
            let child = held.release().unwrap();
            (prepared, child, cleanup)
        }

        /// The fixtures every delivery row shares: a real native manager, an
        /// observed factory, and a release of every parked worker on unwind.
        struct Rig {
            _release: ReleaseProbe,
            _seal: Seal,
            root: tempfile::TempDir,
            manager: Arc<LinuxHeldProcessManager>,
            work: Arc<orch_infra::process::gate::SpawnWork>,
            factory: Factory,
            probe: Arc<AdapterProbe>,
        }
        fn rig(reap_return: Duration) -> Rig {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, seal) = real_returning(root.path(), Some(reap_return));
            let (factory, probe) = probed(&manager);
            Rig {
                _release: probe.release_on_drop(),
                _seal: seal,
                root,
                manager,
                work,
                factory,
                probe,
            }
        }

        /// A cooperative worker held for a moment after the closure it sees ends
        /// before the join returns: the continuation's refusal closes the reply
        /// and then joins its worker.
        #[tokio::test]
        async fn continuation_pid_mismatch_closes_reply_and_joins_worker() {
            let rig = rig(Duration::from_secs(3));
            rig.probe.hold_after_receipt();
            let (prepared, identity) = held_child(
                &rig.factory,
                rig.root.path(),
                "exec /bin/sleep 30",
                CancellationToken::new(),
            )
            .await;
            let (child, continuation) = prepared.into_parts().unwrap();
            let mut child = child.release().unwrap();
            child.pid = child.pid.wrapping_add(1);
            let later = tokio::spawn({
                let probe = rig.probe.clone();
                async move {
                    tokio::time::sleep(Duration::from_millis(600)).await;
                    probe.release();
                }
            });
            let Err(failure) =
                bounded("the mismatched delivery", continuation.deliver(child)).await
            else {
                panic!("a mismatched child must not be delivered")
            };
            assert!(
                failure
                    .cause
                    .to_string()
                    .contains("differs from held launch"),
                "{}",
                failure.cause
            );
            assert!(failure.cleanup.is_none(), "{:?}", failure.cleanup);
            assert!(
                rig.probe.received().is_none(),
                "nothing was sent to the worker"
            );
            assert!(rig.probe.reply_closed());
            assert!(
                rig.probe.worker_exited(),
                "the abort joined the worker before it returned"
            );
            assert_eq!(rig.factory.worker_permits_available(), 1);
            later.await.unwrap();
            assert!(rig.manager.observe(identity.pid).unwrap().is_none());
            bounded("admission", rig.work.wait_idle()).await;
        }

        /// The same refusal with the original proof withheld: no worker is
        /// handed the wrong child, the cleanup is the unresolved original, and
        /// the same child is proved later.
        #[tokio::test]
        async fn continuation_pid_mismatch_with_a_stalled_proof_keeps_the_original() {
            let rig = rig(Duration::from_millis(300));
            rig.manager.reap_faults().inject_inconclusive_wait();
            let (prepared, identity) = held_child(
                &rig.factory,
                rig.root.path(),
                "exec /bin/sleep 30",
                CancellationToken::new(),
            )
            .await;
            let (child, continuation) = prepared.into_parts().unwrap();
            let mut child = child.release().unwrap();
            child.pid = child.pid.wrapping_add(1);
            let Err(failure) =
                bounded("the mismatched delivery", continuation.deliver(child)).await
            else {
                panic!("a mismatched child must not be delivered")
            };
            assert!(rig.probe.received().is_none());
            assert!(rig.probe.reply_closed());
            assert!(rig.probe.worker_exited());
            let error = failure.cleanup.expect("the original reap is unresolved");
            then_the_same_child_is_proved(
                &rig.manager,
                &rig.work,
                &identity,
                &error,
                Withheld::Inconclusive,
            )
            .await;
        }

        /// The prepared launch holds the reply until its exact abort returns
        /// and then only drops it: it never joins the worker it detaches.
        #[tokio::test]
        async fn prepared_pid_mismatch_closes_reply_on_return_without_join() {
            let rig = rig(Duration::from_secs(2));
            let faults = rig.manager.reap_faults();
            faults.inject_inconclusive_wait();
            rig.probe.hold_after_receipt();
            let (prepared, identity) = held_child(
                &rig.factory,
                rig.root.path(),
                "exec /bin/sleep 30",
                CancellationToken::new(),
            )
            .await;
            let (prepared, child, cleanup) = released(prepared, &rig.manager);
            let started = std::time::Instant::now();
            let mut delivery =
                Box::pin(prepared.finish_delivery(child, cleanup, identity.pid.wrapping_add(1)));
            tokio::select! {
                _ = &mut delivery => panic!("the exact abort waits for the withheld proof"),
                _ = until("the proof to be withheld", || faults.inconclusive_wait_seen()) => {}
            }
            assert!(
                !rig.probe.reply_closed(),
                "the reply is held until the exact abort returns"
            );
            let Err(failure) = bounded("the mismatched delivery", delivery).await else {
                panic!("a mismatched child must not be delivered")
            };
            assert!(
                started.elapsed() < Duration::from_millis(3200),
                "the abort returned at its bound and no join followed: {:?}",
                started.elapsed()
            );
            assert!(
                failure
                    .cause
                    .to_string()
                    .contains("differs from held launch")
            );
            until("the reply to close on return", || rig.probe.reply_closed()).await;
            assert!(
                !rig.probe.worker_exited(),
                "the worker was left running, detached and unjoined"
            );
            let error = failure.cleanup.expect("unresolved");
            then_the_same_child_is_proved(
                &rig.manager,
                &rig.work,
                &identity,
                &error,
                Withheld::Inconclusive,
            )
            .await;
            rig.probe.release();
            until("the worker to end", || rig.probe.worker_exited()).await;
            assert_eq!(rig.factory.worker_permits_available(), 1);
        }

        /// Where a delivery has no worker it could join: the reply was already
        /// gone, the receiver was withdrawn, or no join handle was kept. Each
        /// returns with the real worker still parked, its exact original reaped.
        #[derive(Debug, Clone, Copy)]
        enum Shape {
            ReplyUnavailable,
            ReceiverWithdrawn,
            WorkerUnavailable,
        }
        async fn delivery_returns_with_the_worker_unjoined(shape: Shape) {
            let rig = rig(Duration::from_secs(2));
            rig.probe.hold_after_receipt();
            let (mut prepared, identity) = held_child(
                &rig.factory,
                rig.root.path(),
                "exec /bin/sleep 30",
                CancellationToken::new(),
            )
            .await;
            let mut delivered = None;
            match shape {
                Shape::ReplyUnavailable => drop(prepared.reply.take()),
                Shape::ReceiverWithdrawn => {
                    let (reply, gone) = oneshot::channel();
                    drop(gone);
                    prepared.reply = Some(reply);
                }
                Shape::WorkerUnavailable => {
                    let (reply, receiver) = oneshot::channel();
                    prepared.reply = Some(reply);
                    delivered = Some(receiver);
                    drop(prepared.worker.take());
                }
            }
            let (prepared, child, cleanup) = released(prepared, &rig.manager);
            if !matches!(shape, Shape::WorkerUnavailable) {
                // The adapter's own reply was dropped above: its worker is
                // now parked after seeing the closure.
                until("the worker to see its reply closed", || {
                    rig.probe.reply_closed()
                })
                .await;
            }
            let started = std::time::Instant::now();
            let Err(failure) = bounded("the delivery", {
                prepared.finish_delivery(child, cleanup, identity.pid)
            })
            .await
            else {
                panic!("{shape:?} must not deliver")
            };
            assert!(
                started.elapsed() < Duration::from_millis(1500),
                "{shape:?}: no join of the parked worker: {:?}",
                started.elapsed()
            );
            let expected = match shape {
                Shape::ReplyUnavailable => "held response unavailable",
                Shape::ReceiverWithdrawn => "held execute waiter gone",
                Shape::WorkerUnavailable => "execute worker unavailable",
            };
            assert!(
                failure.cause.to_string().contains(expected),
                "{shape:?}: {}",
                failure.cause
            );
            assert!(
                failure.cleanup.is_none(),
                "{shape:?}: {:?}",
                failure.cleanup
            );
            if let Some(receiver) = delivered {
                // The only send went to a real receiver before the missing
                // handle was seen: it holds the original child.
                let child = receiver.await.unwrap().unwrap();
                assert_eq!(child.pid, identity.pid);
                assert!(child.stdout.is_some() && child.stderr.is_some());
            }
            assert!(
                !rig.probe.worker_exited(),
                "{shape:?}: the worker is still parked"
            );
            rig.probe.release();
            until("the worker to end", || rig.probe.worker_exited()).await;
            assert_eq!(rig.factory.worker_permits_available(), 1);
            bounded("admission", rig.work.wait_idle()).await;
        }

        #[tokio::test]
        async fn delivery_unavailable_reply_leaves_worker_unjoined() {
            delivery_returns_with_the_worker_unjoined(Shape::ReplyUnavailable).await;
        }

        #[tokio::test]
        async fn delivery_gone_receiver_returns_with_worker_unjoined() {
            delivery_returns_with_the_worker_unjoined(Shape::ReceiverWithdrawn).await;
        }

        #[tokio::test]
        async fn delivery_unavailable_worker_aborts_after_sending_original() {
            delivery_returns_with_the_worker_unjoined(Shape::WorkerUnavailable).await;
        }

        /// The cancellation wins the select after the send: the worker has the
        /// child and is not joined, the cleanup is the unresolved original.
        #[tokio::test]
        async fn delivery_post_send_cancellation_returns_with_worker_unjoined() {
            let rig = rig(Duration::from_millis(300));
            let faults = rig.manager.reap_faults();
            faults.inject_inconclusive_wait();
            rig.probe.hold_after_receipt();
            let cancel = CancellationToken::new();
            let (prepared, identity) = held_child(
                &rig.factory,
                rig.root.path(),
                "exec /bin/sleep 30",
                cancel.clone(),
            )
            .await;
            let (child, continuation) = prepared.into_parts().unwrap();
            let mut delivery = Box::pin(continuation.deliver(child.release().unwrap()));
            tokio::select! {
                _ = &mut delivery => panic!("a parked worker does not return"),
                _ = until("the receipt and the pending join", || {
                    rig.probe.received().is_some() && rig.probe.join_pending()
                }) => {}
            }
            let received = rig.probe.received().unwrap();
            assert_eq!(received.pid, identity.pid);
            assert!(received.stdout && received.stderr);
            assert!(!cancel.is_cancelled());
            cancel.cancel();
            let Err(failure) = bounded("the cancelled delivery", delivery).await else {
                panic!("a cancelled execute must not deliver")
            };
            assert!(failure.cause.to_string().contains("held execute cancelled"));
            assert!(
                !rig.probe.worker_exited(),
                "the cancelled select dropped the join, it did not await it"
            );
            let error = failure.cleanup.expect("the original reap is unresolved");
            then_the_same_child_is_proved(
                &rig.manager,
                &rig.work,
                &identity,
                &error,
                Withheld::Inconclusive,
            )
            .await;
            rig.probe.release();
            until("the worker to end", || rig.probe.worker_exited()).await;
            assert_eq!(rig.factory.worker_permits_available(), 1);
        }

        /// The worker fails after the receipt: its error, its panic and a handle
        /// for another child are each a join that completed before the original
        /// cleanup, with the cause the worker gave and the original retained.
        async fn delivery_worker_failure_joins_before_original_cleanup(
            fault: WorkerFault,
            cause: &str,
        ) {
            let rig = rig(Duration::from_millis(300));
            rig.manager.reap_faults().inject_inconclusive_wait();
            rig.probe.fail_after_receipt(fault);
            let (prepared, identity) = held_child(
                &rig.factory,
                rig.root.path(),
                "exec /bin/sleep 30",
                CancellationToken::new(),
            )
            .await;
            let (child, continuation) = prepared.into_parts().unwrap();
            let Err(failure) = bounded("the failed delivery", {
                continuation.deliver(child.release().unwrap())
            })
            .await
            else {
                panic!("{fault:?} must not deliver")
            };
            assert!(
                failure.cause.to_string().contains(cause),
                "{fault:?}: {}",
                failure.cause
            );
            assert!(rig.probe.received().is_some(), "{fault:?}");
            assert!(
                rig.probe.worker_exited(),
                "{fault:?}: the select returned because the worker had joined"
            );
            assert_eq!(rig.factory.worker_permits_available(), 1);
            let error = failure.cleanup.expect("the original reap is unresolved");
            then_the_same_child_is_proved(
                &rig.manager,
                &rig.work,
                &identity,
                &error,
                Withheld::Inconclusive,
            )
            .await;
        }

        #[tokio::test]
        async fn delivery_worker_error_joins_before_original_cleanup() {
            delivery_worker_failure_joins_before_original_cleanup(
                WorkerFault::Error,
                "injected adapter failure",
            )
            .await;
        }

        #[tokio::test]
        async fn delivery_worker_panic_joins_before_original_cleanup() {
            delivery_worker_failure_joins_before_original_cleanup(
                WorkerFault::Panic,
                "execute worker panicked",
            )
            .await;
        }

        #[tokio::test]
        async fn delivery_wrong_handle_joins_and_retains_the_original() {
            delivery_worker_failure_joins_before_original_cleanup(
                WorkerFault::WrongHandle,
                "adapter returned another child",
            )
            .await;
        }

        /// A delivery returned before supervision is dropped: the join and the
        /// reply are long done, and its exact guard still asks the original
        /// reaper, whose proof the retained watch reads from outside the drop.
        #[tokio::test]
        async fn dropped_delivery_after_worker_join_keeps_exact_original_cleanup() {
            let rig = rig(Duration::from_secs(2));
            let (prepared, identity) = held_child(
                &rig.factory,
                rig.root.path(),
                "exec /bin/sleep 30",
                CancellationToken::new(),
            )
            .await;
            let (child, continuation) = prepared.into_parts().unwrap();
            let delivery = bounded(
                "the delivery",
                continuation.deliver(child.release().unwrap()),
            )
            .await
            .unwrap_or_else(|failure| panic!("{failure:?}"));
            assert!(rig.probe.worker_exited(), "the worker was joined");
            assert_eq!(rig.factory.worker_permits_available(), 1);
            let proof = delivery.cleanup.as_ref().unwrap().completion().unwrap();
            assert_eq!(proof.identity(), &identity);
            assert_eq!(proof.state(), Completion::Pending);
            drop(delivery);
            let Completion::Reaped(outcome) =
                bounded("the proof", proof.wait_within(Duration::from_secs(5))).await
            else {
                panic!("the dropped guard asked the original reaper to stop its own child")
            };
            assert!(outcome.is_affirmed());
            bounded("admission", rig.work.wait_idle()).await;
        }

        /// The adapter's side of the command request is gone without a command,
        /// and its worker does not end: the caller is returned at the bound, with
        /// the worker left running and the failure marked as a launch that never
        /// happened.
        #[tokio::test]
        async fn closed_command_request_bounds_execute_worker_join() {
            let rig = rig(Duration::from_millis(300));
            rig.probe.hold_before_spawn();
            rig.probe.hold_after_refusal();
            let mut input = params(rig.root.path());
            input.config.command = Some("exec /bin/sleep 30".into());
            let pending = rig
                .factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            drop(
                pending
                    .rendezvous
                    .request
                    .lock()
                    .unwrap()
                    .take()
                    .expect("the request is still unsent"),
            );
            rig.probe.resume_spawn();
            until("the worker's own spawn to be refused", || {
                rig.probe.spawn_refused()
            })
            .await;
            let started = std::time::Instant::now();
            let error = bounded(
                "the closed request",
                pending.hold_evidenced(HeldEntry::SharedRoot(rig.root.path())),
            )
            .await
            .err()
            .expect("no command ever arrived");
            assert!(
                started.elapsed() >= Duration::from_millis(250)
                    && started.elapsed() < Duration::from_secs(5),
                "{:?}",
                started.elapsed()
            );
            assert!(error.to_string().contains("still running"), "{error}");
            assert_eq!(
                LaunchRefused::of(&error).map(|marker| marker.evidence),
                Some(LaunchEvidence::NeverLaunched)
            );
            assert!(!rig.probe.worker_exited(), "the worker is left detached");
            rig.probe.release();
            until("the worker to end", || rig.probe.worker_exited()).await;
            assert_eq!(rig.factory.worker_permits_available(), 1);
        }

        /// A native setup refusal with the token open and the original proof
        /// pending is the primary cause. The reply is closed before the worker
        /// is joined, so the worker ends as a consequence and the join returns
        /// at once; neither waits on the refused child's reap.
        #[tokio::test]
        async fn hold_setup_refusal_closes_reply_and_joins_worker_while_proof_pending() {
            let rig = rig(Duration::from_secs(1));
            let faults = rig.manager.reap_faults();
            faults.refuse_setup_once();
            faults.inject_inconclusive_wait();
            let cancel = CancellationToken::new();
            let mut input = params(rig.root.path());
            input.config.command = Some("exec /bin/sleep 30".into());
            input.cancel = cancel.clone();
            let pending = rig
                .factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            let record = pending.launch_record();
            let started = std::time::Instant::now();
            let error = bounded(
                "the refused hold",
                pending.hold_evidenced(HeldEntry::SharedRoot(rig.root.path())),
            )
            .await
            .err()
            .expect("the setup was refused");
            assert!(
                started.elapsed() < Duration::from_millis(1800),
                "one bound for the proof and none for the join: {:?}",
                started.elapsed()
            );
            assert!(
                !cancel.is_cancelled(),
                "nothing cancelled the caller's token"
            );
            assert!(
                error.to_string().contains("injected setup refusal"),
                "{error}"
            );
            assert!(LaunchRefused::of(&error).is_none(), "the reap is unproven");
            assert!(matches!(
                LaunchRefused::into_cause(error),
                Error::Domain(orch_domain::DomainError::Workspace { .. })
            ));
            assert!(rig.probe.reply_closed(), "the reply was closed first");
            assert_eq!(rig.probe.refusal_worker_exited(), Some(true));
            assert!(rig.probe.worker_exited(), "and the worker joined");
            assert_eq!(rig.factory.worker_permits_available(), 1);
            // The refused child's own reaper still holds it and its admission.
            let LaunchSettlement::Uncertain {
                pid: Some(_),
                state: Completion::Pending,
            } = record.settlement()
            else {
                panic!("{:?}", record.settlement())
            };
            until("the inconclusive wait", || faults.inconclusive_wait_seen()).await;
            assert!(!rig.work.is_idle());
            assert_eq!(faults.signals_sent(), 1);
            faults.resume_reap();
            let LaunchSettlement::Reaped(_) =
                bounded("the record", record.settle_within(Duration::from_secs(20))).await
            else {
                panic!("the original reaper proves the original child")
            };
            bounded("admission", rig.work.wait_idle()).await;
            assert_eq!(faults.signals_sent(), 1, "no repeated signal");
        }

        /// A launch queued at its work admission with the token open: the
        /// admission deadline is a marked no-launch with no thread, the worker
        /// joined after its reply closed; a cancellation at the same point is
        /// the same evidence, and the worker still ends.
        #[tokio::test]
        async fn hold_work_admission_deadline_and_cancellation_prove_no_launch() {
            for cancelled in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let (manager, work, _seal) =
                    real_bounded(root.path(), None, Some(Duration::from_millis(500)));
                let (factory, probe) = probed(&manager);
                let _release = probe.release_on_drop();
                let faults = manager.reap_faults();
                let saturation = manager.saturate_work().await;
                let cancel = CancellationToken::new();
                let mut input = params(root.path());
                input.config.command = Some("exec /bin/sleep 30".into());
                input.cancel = cancel.clone();
                let pending = factory
                    .start("shell", input, NoopSpawnAdmission.reserve().await)
                    .unwrap();
                let record = pending.launch_record();
                let mut hold = Box::pin(pending.hold_evidenced(HeldEntry::SharedRoot(root.path())));
                let result = if cancelled {
                    tokio::select! {
                        _ = &mut hold => panic!("a saturated launch must not answer"),
                        _ = until("the launch to queue at its work admission", || {
                            faults.launches_awaiting_work() == 1
                        }) => {}
                    }
                    assert_eq!(record.state(), LaunchState::Possible);
                    assert_eq!(faults.launch_threads_started(), 0);
                    cancel.cancel();
                    bounded("the cancelled hold", hold).await
                } else {
                    bounded("the deadline", hold).await
                };
                let error = result.err().expect("never admitted");
                assert_eq!(
                    LaunchRefused::of(&error).map(|marker| marker.evidence),
                    Some(LaunchEvidence::NeverLaunched),
                    "{error}"
                );
                if cancelled {
                    assert!(error.to_string().contains("cancelled"), "{error}");
                } else {
                    assert!(!cancel.is_cancelled());
                    assert!(error.to_string().contains("admission deadline"), "{error}");
                    assert_eq!(probe.refusal_worker_exited(), Some(true));
                    assert!(probe.worker_exited(), "the join followed the closed reply");
                }
                assert_eq!(record.state(), LaunchState::NeverLaunched);
                assert_eq!(faults.launch_threads_started(), 0);
                until("the worker to end", || probe.worker_exited()).await;
                assert_eq!(factory.worker_permits_available(), 1);
                drop(saturation);
                bounded("admission", work.wait_idle()).await;
            }
        }

        /// The failure raised after the detached launch was registered.
        const FORCED_AFTER_REGISTRATION: &str =
            "forced fixture failure after the detached descendant was registered";

        /// A fixture that fails around the registration of its detached
        /// descendant while its observations fail keeps its root and names
        /// what it could not confirm: before the identity is registered (the
        /// armed launch is unknown) and after (the registered process is).
        #[tokio::test]
        async fn a_forced_failure_with_unobservable_state_keeps_the_root_before_and_after_registration()
         {
            for after in [false, true] {
                let parent = Arc::new(FixtureDir::new());
                let report = Arc::new(Mutex::new(None::<String>));
                let kept_root = Arc::new(Mutex::new(None::<PathBuf>));
                let failure = forced_failure("the unobservable fixture", {
                    let (report, kept_root, parent) =
                        (report.clone(), kept_root.clone(), parent.clone());
                    async move {
                        let tmp = Arc::new(Mutex::new(FixtureDir::nested(&parent)));
                        let root = tmp.lock().unwrap().path().to_owned();
                        *kept_root.lock().unwrap() = Some(root.clone());
                        let (manager, _work, mut seal) =
                            real_returning(&root, Some(Duration::from_millis(300)));
                        seal.owned_root = Some(tmp.clone());
                        seal.bound = Duration::from_millis(500);
                        seal.report = Some(report.clone());
                        let fails = |seal: &Seal| {
                            seal.observation_fails
                                .store(true, std::sync::atomic::Ordering::SeqCst)
                        };
                        if after {
                            let _held =
                                spawn_with_detached_descendant(&manager, &seal, &root).await;
                            fails(&seal);
                            panic!("{}", FORCED_AFTER_REGISTRATION);
                        } else {
                            let _held =
                                spawn_with_detached_descendant_then(&manager, &seal, &root, |_| {
                                    fails(&seal);
                                    panic!("{}", FORCED_BEFORE_REGISTRATION);
                                })
                                .await;
                        }
                    }
                })
                .await;
                assert_eq!(
                    failure,
                    if after {
                        FORCED_AFTER_REGISTRATION
                    } else {
                        FORCED_BEFORE_REGISTRATION
                    },
                    "the failure is the forced one, not a teardown failure"
                );
                let message = report
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("the unwind could not confirm its cleanup and named why");
                assert!(message.contains("persisted at"), "{message}");
                let root = kept_root.lock().unwrap().clone().unwrap();
                let kept = PathBuf::from(format!("{}.retained-unresolved", root.display()));
                assert!(
                    !root.exists(),
                    "the root was moved out of its removal's way"
                );
                assert!(kept.join(DESCENDANT_LAUNCHING).is_file());
                // The descendant was told to stop; wait for it before removing.
                let pid: u32 = std::fs::read_to_string(kept.join("descendant.pid"))
                    .unwrap()
                    .trim()
                    .parse()
                    .unwrap();
                until("the retained descendant to end", || {
                    matches!(
                        std::fs::read(format!("/proc/{pid}/stat")).map(|stat| stat_state(&stat)),
                        Err(_) | Ok(Seen::Gone)
                    )
                })
                .await;
            }
        }

        /// An armed detached fixture, as the witnesses below build it: a
        /// parent directory, the root nested in it, the shared gate, and the
        /// seal owning the root. Bindings drop in reverse, so the seal's final
        /// check runs before the root's owner and the parent's.
        #[allow(
            clippy::type_complexity,
            reason = "a witness destructures each part into its own binding, so that they drop in a fixed order"
        )]
        fn detached(
            reap_return: Duration,
            launch: Option<Duration>,
            bound: Duration,
        ) -> (
            FixtureDir,
            Arc<Mutex<FixtureDir>>,
            PathBuf,
            Arc<Gate>,
            Arc<LinuxHeldProcessManager>,
            Arc<orch_infra::process::gate::SpawnWork>,
            Seal,
        ) {
            let parent = FixtureDir::new();
            let tmp = Arc::new(Mutex::new(FixtureDir::nested(&parent)));
            let root = tmp.lock().unwrap().path().to_owned();
            let gate = tmp.lock().unwrap().gate();
            let (manager, work, mut seal) = real_bounded(&root, Some(reap_return), launch);
            seal.owned_root = Some(tmp.clone());
            seal.bound = bound;
            seal.arm_descendants();
            (parent, tmp, root, gate, manager, work, seal)
        }

        /// A plain native launch of a long sleep, on `record`.
        async fn launch_sleep(
            manager: &Arc<LinuxHeldProcessManager>,
            root: &std::path::Path,
            record: &LaunchRecord,
        ) -> Result<HeldChild> {
            manager
                .spawn_held_recorded(
                    NoopSpawnAdmission.reserve().await,
                    HeldSpawn {
                        command: "/bin/sleep",
                        args: &["30".into()],
                        entry: HeldEntry::SharedRoot(root),
                        env: Default::default(),
                        stdin: orch_core::process::StdioMode::Ignore,
                        inherit_env: orch_core::process::EnvInheritance::Full,
                    },
                    record,
                )
                .await
                .map_err(LaunchFailure::into_error)
        }

        /// The path an unconfirmed fixture's final check says stays.
        fn retained_path(gate: &Gate) -> PathBuf {
            match gate.outcome() {
                Some(Disposition::Retained { path, .. }) => path,
                other => panic!("the final check retained nothing: {other:?}"),
            }
        }

        /// A native setup refusal whose original is never proved: the launch
        /// failed and said nothing, so the armed fixture's root outlives its
        /// last owner. A launch refused before any thread proves no child and
        /// is removed by the same owners.
        #[tokio::test]
        async fn armed_fixture_setup_lost_retains_root_after_last_owner() {
            // Refused before any child can exist: confirmed, removed.
            {
                let (parent, tmp, root, gate, manager, _work, seal) = detached(
                    Duration::from_millis(300),
                    Some(Duration::from_millis(300)),
                    Duration::from_secs(5),
                );
                let record = seal.attempt();
                let saturation = manager.saturate_work().await;
                let error = bounded(
                    "the unadmitted launch",
                    launch_sleep(&manager, &root, &record),
                )
                .await
                .err()
                .expect("never admitted");
                assert_eq!(
                    LaunchRefused::of(&error).map(|marker| marker.evidence),
                    Some(LaunchEvidence::NeverLaunched)
                );
                assert_eq!(record.state(), LaunchState::NeverLaunched);
                drop(saturation);
                let parent_path = parent.path().to_owned();
                drop(seal);
                assert_eq!(gate.outcome(), Some(Disposition::Confirmed));
                drop(tmp);
                drop(parent);
                assert!(!root.exists() && !parent_path.exists());
            }
            // Refused after the child exists, with its reaper lost.
            let (parent, tmp, root, gate, manager, _work, seal) =
                detached(Duration::from_millis(300), None, Duration::from_millis(500));
            seal.expect_retention();
            let sentinel = b"setup-lost".to_vec();
            std::fs::write(root.join(SENTINEL), &sentinel).unwrap();
            let faults = manager.reap_faults();
            faults.refuse_setup_once();
            faults.lose_proof();
            let record = seal.attempt();
            let error = bounded("the refused launch", launch_sleep(&manager, &root, &record))
                .await
                .err()
                .expect("the setup was refused");
            assert!(
                error.to_string().contains("injected setup refusal"),
                "{error}"
            );
            assert!(LaunchRefused::of(&error).is_none(), "no proof, no marker");
            until("the reaper to end without proof", || {
                matches!(
                    record.state(),
                    LaunchState::Launched {
                        proof: Completion::Lost,
                        ..
                    }
                )
            })
            .await;
            let parent_path = parent.path().to_owned();
            drop(seal);
            drop(tmp);
            drop(parent);
            let Some(Disposition::Retained { path, reason }) = gate.outcome() else {
                panic!(
                    "[L1] a lost original must retain the root: {:?}",
                    gate.outcome()
                )
            };
            check!("L1", reason.contains("Lost"), "{reason}");
            check!(
                "L2",
                is_directory(&path),
                "the retained root outlives every owner"
            );
            check!(
                "L3",
                sentinel_is(&path, &sentinel),
                "the sentinel after the last owner"
            );
            check!(
                "L4",
                strictly_absent(&path.join(DESCENDANT_LAUNCHING)),
                "no launch marker"
            );
            check!("L5", is_directory(&parent_path));
            let janitor = gate.janitor(Duration::from_millis(300));
            let Disposition::Retained {
                path: again,
                reason: lost,
            } = janitor
            else {
                panic!("[L6] the janitor must retain a lost original: {janitor:?}")
            };
            check!(
                "L6",
                again == path && lost.contains("Lost"),
                "{again:?} {lost}"
            );
            check!(
                "L7",
                is_directory(&path),
                "the root persists after the janitor"
            );
            check!(
                "L8",
                sentinel_is(&path, &sentinel),
                "the sentinel persists after the janitor"
            );
        }

        /// The original's reaper ended without proof, and the detached
        /// descendant then exits on its own stop marker: the descendant's
        /// absence discharges the descendant only, never the original.
        #[tokio::test]
        async fn armed_fixture_lost_original_retains_root_after_descendant_exit() {
            let (parent, tmp, root, gate, manager, _work, seal) =
                detached(Duration::from_millis(300), None, Duration::from_millis(500));
            seal.expect_retention();
            let sentinel = b"lost-original".to_vec();
            std::fs::write(root.join(SENTINEL), &sentinel).unwrap();
            manager.reap_faults().lose_proof();
            let (_identity, cleanup, child, _pid) =
                spawn_with_detached_descendant(&manager, &seal, &root).await;
            let record = seal.attempts.lock().unwrap()[0].0.clone();
            drop(child);
            drop(cleanup);
            until("the reaper to end without proof", || {
                matches!(
                    record.state(),
                    LaunchState::Launched {
                        proof: Completion::Lost,
                        ..
                    }
                )
            })
            .await;
            let (pid, start) = seal.descendants.lock().unwrap()[0].clone();
            let parent_path = parent.path().to_owned();
            drop(seal);
            drop(tmp);
            drop(parent);
            let Some(Disposition::Retained { path, reason }) = gate.outcome() else {
                panic!(
                    "[L1] a lost original must retain the root: {:?}",
                    gate.outcome()
                )
            };
            check!("L1", reason.contains("Lost"), "{reason}");
            check!(
                "L2",
                is_directory(&path),
                "the retained root outlives every owner"
            );
            check!(
                "L3",
                sentinel_is(&path, &sentinel),
                "the sentinel after the last owner"
            );
            check!(
                "L4",
                is_regular_file(&path.join(DESCENDANT_LAUNCHING)),
                "the evidence stays"
            );
            check!("L5", is_directory(&parent_path));
            until("the descendant to exit on its stop marker", || {
                descendant_gone(&manager, pid, &start)
            })
            .await;
            // Re-reading with strict observations and no injected failure does
            // not turn the descendant's exit into the original's proof.
            let janitor = gate.janitor(Duration::from_millis(300));
            let Disposition::Retained {
                path: again,
                reason: lost,
            } = janitor
            else {
                panic!("[L6] the janitor must retain a lost original: {janitor:?}")
            };
            check!(
                "L6",
                again == path && lost.contains("Lost"),
                "{again:?} {lost}"
            );
            check!(
                "L7",
                is_directory(&path),
                "the root persists after the janitor"
            );
            check!(
                "L8",
                sentinel_is(&path, &sentinel),
                "the sentinel persists after the janitor"
            );
        }

        /// What the two Pending witnesses differ in: the identity the native
        /// success list holds (B's child was handed out; A's setup was refused
        /// before any owner existed) and whether B's own command could have
        /// written its marker.
        struct PendingKind {
            identity: Option<orch_core::process::ProcessIdentity>,
        }
        impl PendingKind {
            fn listed(&self) -> Vec<orch_core::process::ProcessIdentity> {
                self.identity.iter().cloned().collect()
            }
            fn children_text(&self) -> String {
                format!("children without proof {:?}", self.listed())
            }
            /// What the janitor says while the original is Pending: A is
            /// withheld by the attempt record only, B by the success list.
            fn janitor_reason(&self, pid: u32) -> String {
                match self.identity {
                    None => format!("launch attempt 0 created {pid} and its proof is Pending"),
                    Some(_) => "children without proof".into(),
                }
            }
            fn marker_absent(&self, dir: &std::path::Path) -> bool {
                strictly_absent(&dir.join(DESCENDANT_LAUNCHING))
                    && (self.identity.is_none() || strictly_absent(&dir.join("marker")))
            }
        }

        /// The fixture and the case-specific facts the Pending witnesses hand
        /// to their shared sequence once their own launch is dealt with.
        struct PendingRun {
            parent: FixtureDir,
            tmp: Arc<Mutex<FixtureDir>>,
            gate: Arc<Gate>,
            work: Arc<orch_infra::process::gate::SpawnWork>,
            faults: Arc<orch_infra::process::held::ReapFaults>,
            latch: orch_infra::process::held::PublicationLatch,
            record: LaunchRecord,
            pid: u32,
            seal: Seal,
            sentinel: Vec<u8>,
            kind: PendingKind,
            baseline: usize,
            unresolved: Option<Error>,
        }

        /// The sequence both Pending witnesses share, from the harness's real
        /// resume through the explicit release: the bounded checkpoint, the
        /// Seal's decision, the check on the reported path while latched, the
        /// last owner, the samples after it and the departure.
        async fn pending_sequence(run: PendingRun) {
            let PendingRun {
                parent,
                tmp,
                gate,
                work,
                faults,
                latch,
                record,
                pid,
                seal,
                sentinel,
                kind,
                baseline,
                unresolved,
            } = run;
            let listed = kind.listed();
            let parent_path = parent.path().to_owned();
            let pending_with = |record: &LaunchRecord| {
                matches!(
                    record.state(),
                    LaunchState::Launched { pid: seen, proof: Completion::Pending } if seen == pid
                )
            };
            // The harness's own, first resume. The latch is independent of it.
            faults.resume_reap();
            // Pre-decision checkpoint, bounded: an early publication ends the
            // wait at once and then fails c1, whatever the scheduler does.
            until("[c0] the proof to reach its latch or be published", || {
                latch.arrived() || !pending_with(&record)
            })
            .await;
            check!("c1", pending_with(&record), "{:?}", record.state());
            check!("c2", latch.arrived() && !latch.expired());
            check!(
                "c3",
                work.is_idle(),
                "admission is back while the proof is held"
            );
            check!("c4", faults.unproved() == listed, "{:?}", faults.unproved());
            // The Seal's decision, which every automatic owner only reads.
            drop(seal);
            let Some(Disposition::Retained { path: kept, reason }) = gate.outcome() else {
                panic!(
                    "[d1] the decision was not a retention: {:?}",
                    gate.outcome()
                )
            };
            check!("d2", reason.contains("admission idle true"), "{reason}");
            check!(
                "d3",
                reason.contains("detached descendants alive []"),
                "{reason}"
            );
            check!(
                "d4",
                reason.contains(&format!(
                    "launch attempt 0 created {pid} and its proof is Pending"
                )),
                "{reason}"
            );
            check!("d5", reason.contains(&kind.children_text()), "{reason}");
            // The check on the reported path, with every owner still alive.
            check!("o1", is_directory(&kept), "{kept:?}");
            check!("o2", sentinel_is(&kept, &sentinel));
            check!("o3", kind.marker_absent(&kept));
            check!(
                "o4",
                pending_with(&record) && latch.arrived() && !latch.expired(),
                "{:?}",
                record.state()
            );
            check!("o5", work.is_idle());
            check!("o6", faults.unproved() == listed);
            let latched = gate.janitor(Duration::from_millis(200));
            let Disposition::Retained {
                path: janitor_path,
                reason: janitor_reason,
            } = &latched
            else {
                panic!("[o7] the latched janitor must retain: {latched:?}")
            };
            check!(
                "o7",
                *janitor_path == kept
                    && janitor_reason.contains(&kind.janitor_reason(pid))
                    && matches!(
                        gate.outcome(),
                        Some(Disposition::Retained { ref path, .. }) if *path == kept
                    )
                    && is_directory(&kept)
                    && sentinel_is(&kept, &sentinel),
                "{latched:?}"
            );
            // The last owner.
            drop(tmp);
            drop(parent);
            check!(
                "a1",
                pending_with(&record) && !latch.expired(),
                "{:?}",
                record.state()
            );
            check!("a2", work.is_idle());
            check!("a3", faults.unproved() == listed);
            check!(
                "a4",
                is_directory(&kept) && sentinel_is(&kept, &sentinel),
                "the retained root outlives the last owner"
            );
            check!("a5", kind.marker_absent(&kept));
            check!("a6", is_directory(&parent_path));
            let latched = gate.janitor(Duration::from_millis(200));
            check!(
                "a7",
                matches!(
                    &latched,
                    Disposition::Retained { path, reason }
                        if *path == kept && reason.contains(&kind.janitor_reason(pid))
                ) && sentinel_is(&kept, &sentinel),
                "{latched:?}"
            );
            // The explicit release of the one original's proof.
            latch.release();
            until("[r1] the same original's proof", || {
                matches!(
                    record.state(),
                    LaunchState::Launched {
                        proof: Completion::Reaped(_),
                        ..
                    }
                )
            })
            .await;
            if let Some(error) = &unresolved {
                let proved = bounded(
                    "the same watch's proof",
                    ReapUnresolved::of(error)
                        .expect("a typed unresolved return")
                        .prove_within(Duration::from_secs(5)),
                )
                .await
                .unwrap();
                check!("r1b", proved.is_affirmed(), "{proved:?}");
            }
            check!("r2", work.is_idle());
            check!("r3", faults.unproved().is_empty());
            check!("r4", kind.marker_absent(&kept));
            until("[r5] the native launch thread to depart", || {
                held_launch_threads() == baseline
            })
            .await;
            let janitor = gate.janitor(Duration::from_secs(5));
            check!(
                "r6",
                janitor == Disposition::Confirmed && gate.removed(),
                "{janitor:?}"
            );
            check!(
                "r7",
                strictly_absent(&kept) && strictly_absent(&parent_path),
                "{kept:?} {parent_path:?}"
            );
        }

        /// The caller drops a launch whose sender is live and acknowledged,
        /// after the child exists and before any exchange with it: the root is
        /// retained through every owner and the fixture's own teardown while
        /// the original's proof is held unpublished, and only the janitor,
        /// once the same original is reaped, removes it.
        #[tokio::test]
        async fn armed_fixture_dropped_setup_retains_root_while_original_pending() {
            use orch_infra::process::held::SettleStage;
            let (parent, tmp, root, gate, manager, work, seal) =
                detached(Duration::from_millis(300), None, Duration::from_millis(500));
            seal.expect_retention();
            let sentinel = b"pending-launch".to_vec();
            std::fs::write(root.join(SENTINEL), &sentinel).unwrap();
            let faults = manager.reap_faults();
            let latch = faults.arm_publication_latch();
            let _release = latch.release_on_drop();
            // The live-sender proof: the native thread parks right after the
            // spawn, so it owns the reply sender while the caller drops.
            faults.pause_settle(SettleStage::AfterSpawn);
            let baseline = held_launch_threads();
            check!("base", baseline == 0, "an isolated baseline: {baseline}");
            let started = faults.launch_threads_started();
            let record = seal.attempt();
            let mut launch = Box::pin(launch_sleep(&manager, &root, &record));
            let end = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                tokio::select! {
                    biased;
                    answered = &mut launch => panic!(
                        "[ack] the launch answered while its sender was held: {:?}",
                        answered.map(|_| ())
                    ),
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
                if faults.settle_paused_at() == Some(SettleStage::AfterSpawn)
                    && faults.launch_threads_started() == started + 1
                    && matches!(
                        record.state(),
                        LaunchState::Launched {
                            proof: Completion::Pending,
                            ..
                        }
                    )
                    && !work.is_idle()
                {
                    break;
                }
                assert!(
                    std::time::Instant::now() < end,
                    "[ack] bounded wait for the AfterSpawn acknowledgment"
                );
            }
            check!(
                "ack",
                tokio::time::timeout(Duration::from_millis(50), &mut launch)
                    .await
                    .is_err(),
                "the launch future is still pending"
            );
            let LaunchState::Launched { pid, .. } = record.state() else {
                panic!(
                    "[ack] the acknowledged launch has no child: {:?}",
                    record.state()
                )
            };
            drop(launch);
            check!(
                "step4",
                matches!(
                    record.state(),
                    LaunchState::Launched { pid: seen, proof: Completion::Pending } if seen == pid
                ),
                "a caller drop after the transfer must not say never launched: {:?}",
                record.state()
            );
            pending_sequence(PendingRun {
                parent,
                tmp,
                gate,
                work,
                faults,
                latch,
                record,
                pid,
                seal,
                sentinel,
                kind: PendingKind { identity: None },
                baseline,
                unresolved: None,
            })
            .await;
        }

        /// A release refused by sealed work while the original is live and
        /// acknowledged: the caller gets a genuine physical refusal, observed
        /// apart from the cleanup that follows it, then the exact original as
        /// an unresolved return; the fixture's teardown keeps the root while
        /// that original is unproved, and the janitor removes it once it is.
        #[tokio::test]
        async fn armed_fixture_release_refusal_keeps_exact_original_through_teardown() {
            use orch_infra::process::held::SettleStage;
            let (parent, tmp, root, gate, manager, work, seal) =
                detached(Duration::from_millis(300), None, Duration::from_millis(500));
            seal.expect_retention();
            let sentinel = b"pending-release".to_vec();
            std::fs::write(root.join(SENTINEL), &sentinel).unwrap();
            let faults = manager.reap_faults();
            let latch = faults.arm_publication_latch();
            let _release = latch.release_on_drop();
            faults.pause_settle(SettleStage::WhileLive);
            let baseline = held_launch_threads();
            check!("base", baseline == 0, "an isolated baseline: {baseline}");
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut input = params(&root);
            input.config.command = Some("printf unauthorized > marker".into());
            let pending = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            let record = pending.launch_record();
            seal.attempts.lock().unwrap().push((record.clone(), false));
            let prepared = pending.hold(HeldEntry::SharedRoot(&root)).await.unwrap();
            let (child, continuation) = prepared.into_parts().unwrap();
            let identity = child.identity().clone();
            // Acknowledgment before sealing: the child is live and held.
            until(
                "[step3] the reaper to stop while the original is live",
                || faults.settle_paused_at() == Some(SettleStage::WhileLive),
            )
            .await;
            check!(
                "step3",
                manager.observe(identity.pid).unwrap() == Some(identity.start.clone())
                    && child.try_exit().is_none()
                    && matches!(
                        record.state(),
                        LaunchState::Launched { pid, proof: Completion::Pending }
                            if pid == identity.pid
                    )
                    && !work.is_idle()
                    && faults.unproved() == vec![identity.clone()],
                "{:?}",
                record.state()
            );
            check!(
                "f0",
                faults.release_frames().is_empty(),
                "the frame baseline: {:?}",
                faults.release_frames()
            );
            // The genuine physical refusal, with the frame boundary observed
            // apart from the shell's marker.
            work.seal();
            let Err(error) = child.release() else {
                panic!("[s0] a sealed budget must refuse the release")
            };
            check!("s1", ReapUnresolved::of(&error).is_none(), "{error}");
            check!(
                "s2",
                matches!(
                    &error,
                    orch_core::Error::Domain(orch_domain::DomainError::Other(_))
                ),
                "{error:?}"
            );
            let orch_core::Error::Domain(orch_domain::DomainError::Other(message)) = &error else {
                unreachable!("s2 holds")
            };
            check!("s3", message == "held child unavailable", "{message:?}");
            check!(
                "s4",
                faults.release_frames().is_empty(),
                "no release frame was attempted for this attempt: {:?}",
                faults.release_frames()
            );
            check!("s5", strictly_absent(&root.join("marker")));
            // The separate cleanup observation: the same original, still Pending.
            let Err(unresolved) = bounded("the continuation's abort", continuation.abort()).await
            else {
                panic!("[step5] the original cannot be reaped while its reaper is held")
            };
            check!(
                "step5",
                ReapUnresolved::of(&unresolved).is_some_and(|typed| {
                    typed.identity == identity && typed.state == Completion::Pending
                }),
                "{unresolved}"
            );
            pending_sequence(PendingRun {
                parent,
                tmp,
                gate,
                work,
                faults,
                latch,
                record,
                pid: identity.pid,
                seal,
                sentinel,
                kind: PendingKind {
                    identity: Some(identity),
                },
                baseline,
                unresolved: Some(unresolved),
            })
            .await;
        }

        /// The final check confirms only when every independent condition
        /// does, and each one alone keeps the root: a descendant that is still
        /// running, an original proof not yet published, and admission not yet
        /// returned. Once each is lifted the same owners remove the root.
        #[tokio::test]
        async fn confirmed_fixture_removes_root_after_all_cleanup_evidence() {
            #[derive(Debug, Clone, Copy)]
            enum Held {
                Descendant,
                Proof,
                Admission,
            }
            for held in [Held::Descendant, Held::Proof, Held::Admission] {
                let (parent, tmp, root, gate, manager, work, seal) =
                    detached(Duration::from_millis(300), None, Duration::from_secs(10));
                let faults = manager.reap_faults();
                let latch = matches!(held, Held::Proof).then(|| faults.arm_publication_latch());
                let _release = latch
                    .as_ref()
                    .map(orch_infra::process::held::PublicationLatch::release_on_drop);
                if matches!(held, Held::Descendant) {
                    seal.stop_marker_fails
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
                let (identity, cleanup, child, pid) =
                    spawn_with_detached_descendant(&manager, &seal, &root).await;
                if !matches!(held, Held::Descendant) {
                    // Only the one withholding under test may remain.
                    std::fs::write(root.join(DESCENDANT_STOP), b"").unwrap();
                    let start = seal.descendants.lock().unwrap()[0].1.clone();
                    until("the descendant to exit", || {
                        descendant_gone(&manager, pid, &start)
                    })
                    .await;
                }
                // The original's own stop: the proof, then admission, follow.
                drop(child);
                drop(cleanup);
                let mut saturation = None;
                match held {
                    Held::Proof => {
                        until("the proof to reach its latch", || {
                            latch
                                .as_ref()
                                .is_some_and(orch_infra::process::held::PublicationLatch::arrived)
                        })
                        .await
                    }
                    Held::Descendant | Held::Admission => {
                        until("the original's proof", || faults.unproved().is_empty()).await;
                        bounded("admission", work.wait_idle()).await;
                        assert!(manager.observe(identity.pid).unwrap().is_none());
                    }
                }
                if matches!(held, Held::Admission) {
                    saturation = Some(manager.saturate_work().await);
                }
                let (idle, unproved, alive, launch) = seal.unconfirmed();
                match held {
                    Held::Descendant => assert!(
                        idle && unproved.is_empty() && alive.len() == 1,
                        "{held:?}: {idle} {unproved:?} {alive:?} {launch:?}"
                    ),
                    Held::Proof => assert!(
                        idle && unproved == vec![identity.clone()]
                            && alive.is_empty()
                            && launch.is_some(),
                        "{held:?}: {idle} {unproved:?} {alive:?} {launch:?}"
                    ),
                    Held::Admission => assert!(
                        !idle && unproved.is_empty() && alive.is_empty() && launch.is_none(),
                        "{held:?}: {idle} {unproved:?} {alive:?} {launch:?}"
                    ),
                }
                let message = seal
                    .teardown(Duration::from_millis(300), || "kept in place".into())
                    .unwrap_err();
                assert!(message.contains("unresolved"), "{held:?}: {message}");
                assert!(
                    matches!(gate.outcome(), Some(Disposition::Retained { .. })),
                    "{held:?}"
                );
                // No owner removes a root the final check did not confirm.
                let parent_path = parent.path().to_owned();
                let parked = (tmp, parent);
                assert!(root.is_dir() && parent_path.is_dir());
                // Lift exactly the one withholding.
                match held {
                    Held::Descendant => std::fs::write(root.join(DESCENDANT_STOP), b"").unwrap(),
                    Held::Proof => latch.as_ref().unwrap().release(),
                    Held::Admission => drop(saturation.take()),
                }
                seal.teardown(Duration::from_secs(10), || unreachable!())
                    .unwrap_or_else(|message| panic!("{held:?}: {message}"));
                assert_eq!(gate.outcome(), Some(Disposition::Confirmed), "{held:?}");
                drop(seal);
                drop(parked);
                assert!(!root.exists() && !parent_path.exists(), "{held:?}");
            }
        }

        /// The one term of the janitor's predicate that a case withholds.
        #[derive(Debug, Clone, Copy)]
        enum Term {
            Idle,
            List,
            Attempt,
            Registered,
            Armed,
        }

        /// What lifts a case's one withholding.
        enum Lift {
            Saturation(orch_infra::process::held::WorkSaturation),
            Latch(orch_infra::process::held::PublicationLatch),
            /// The stop marker, then the descendant's confirmed exit: by exact
            /// identity when it was registered, by its number when not.
            Descendant {
                pid: u32,
                start: Option<orch_core::process::ProcessStart>,
            },
        }

        /// A fixture whose Seal retained the root for one withholding alone,
        /// every other term of the janitor's predicate affirmatively true and
        /// every deletion owner already gone, so that only the janitor can
        /// remove it.
        struct Withheld1 {
            gate: Arc<Gate>,
            manager: Arc<LinuxHeldProcessManager>,
            kept: PathBuf,
            parent: PathBuf,
            sentinel: Vec<u8>,
            lift: Option<Lift>,
            _latch: Option<orch_infra::process::held::ReleaseLatchOnDrop>,
        }
        impl Withheld1 {
            /// Lift exactly the one withholding.
            fn lift(&mut self) {
                match self.lift.take().expect("lifted once") {
                    Lift::Saturation(saturation) => drop(saturation),
                    Lift::Latch(latch) => latch.release(),
                    Lift::Descendant { pid, start } => {
                        std::fs::write(self.kept.join(DESCENDANT_STOP), b"").unwrap();
                        let probe = Probe {
                            fails: false,
                            stat: None,
                            manager: &self.manager,
                        };
                        let end = std::time::Instant::now() + Duration::from_secs(10);
                        loop {
                            let seen = match &start {
                                Some(start) => probe.process_state(pid, start),
                                None => probe.number_state(pid),
                            };
                            if seen == Seen::Gone {
                                break;
                            }
                            assert!(
                                std::time::Instant::now() < end,
                                "bounded wait for the descendant to exit on its stop marker"
                            );
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                }
            }
        }

        /// Build the one withholding of `term`, retain the root through the
        /// Seal's own teardown and drop every automatic owner.
        async fn withheld_by(term: Term) -> Withheld1 {
            let (parent, tmp, root, gate, manager, work, seal) =
                detached(Duration::from_millis(300), None, Duration::from_millis(500));
            seal.expect_retention();
            let sentinel = format!("janitor-{term:?}").into_bytes();
            std::fs::write(root.join(SENTINEL), &sentinel).unwrap();
            let faults = manager.reap_faults();
            let mut latch_guard = None;
            let lift = match term {
                Term::Idle => {
                    // A plain original, stopped and affirmatively reaped; only
                    // admission is held, by saturation.
                    let record = seal.attempt();
                    let child = bounded("the launch", launch_sleep(&manager, &root, &record))
                        .await
                        .unwrap();
                    bounded("the original's stop", child.abort()).await.unwrap();
                    until("the original's proof", || faults.unproved().is_empty()).await;
                    bounded("admission", work.wait_idle()).await;
                    Lift::Saturation(manager.saturate_work().await)
                }
                Term::List => {
                    // A held child that no attempt record lists, with its proof
                    // held at the latch: only the success list withholds.
                    let latch = faults.arm_publication_latch();
                    latch_guard = Some(latch.release_on_drop());
                    let record = LaunchRecord::new();
                    let child = bounded("the launch", launch_sleep(&manager, &root, &record))
                        .await
                        .unwrap();
                    // The abort cannot finish while the proof is held.
                    bounded("the original's stop", child.abort()).await.ok();
                    until("the proof to reach its latch", || latch.arrived()).await;
                    Lift::Latch(latch)
                }
                Term::Attempt => {
                    // A refused setup is never in the success list: only its
                    // attempt record withholds, while its proof is held.
                    let latch = faults.arm_publication_latch();
                    latch_guard = Some(latch.release_on_drop());
                    faults.refuse_setup_once();
                    let record = seal.attempt();
                    bounded("the refused launch", launch_sleep(&manager, &root, &record))
                        .await
                        .err()
                        .expect("the setup was refused");
                    until("the proof to reach its latch", || latch.arrived()).await;
                    Lift::Latch(latch)
                }
                Term::Registered | Term::Armed => {
                    let registered = matches!(term, Term::Registered);
                    if registered {
                        // A registered descendant in a root that is not armed.
                        seal.armed.store(false, std::sync::atomic::Ordering::SeqCst);
                    }
                    // Either way the stop marker fails, so the descendant runs on.
                    seal.stop_marker_fails
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    let (identity, cleanup, child, pid) = spawn_detached(
                        &manager,
                        &seal,
                        &root,
                        Detached {
                            arm: !registered,
                            register: registered,
                        },
                    )
                    .await;
                    let start = registered.then(|| seal.descendants.lock().unwrap()[0].1.clone());
                    drop(child);
                    drop(cleanup);
                    until("the original's proof", || faults.unproved().is_empty()).await;
                    bounded("admission", work.wait_idle()).await;
                    assert!(manager.observe(identity.pid).unwrap().is_none());
                    Lift::Descendant { pid, start }
                }
            };
            let parent_path = parent.path().to_owned();
            drop(seal);
            drop(tmp);
            drop(parent);
            let Some(Disposition::Retained { path: kept, .. }) = gate.outcome() else {
                panic!(
                    "[j-seal] the one withholding must retain the root: {:?}",
                    gate.outcome()
                )
            };
            Withheld1 {
                gate,
                manager,
                kept,
                parent: parent_path,
                sentinel,
                lift: Some(lift),
                _latch: latch_guard,
            }
        }

        /// Each term of the janitor's conjunction withholding alone, and the
        /// janitor removing the root only after exactly that term is lifted.
        /// The overlapping terms (the success list and the attempt record for
        /// the original's reap; the registered list and the armed marker for
        /// the descendant) each get a case where only they withhold.
        #[tokio::test]
        async fn janitor_retains_each_withheld_predicate_then_confirms() {
            each_case(
                &[
                    Term::Idle,
                    Term::List,
                    Term::Attempt,
                    Term::Registered,
                    Term::Armed,
                ],
                |term| async move {
                    let (label, reason) = match term {
                        Term::Idle => ("j-idle", "admission is not idle"),
                        Term::List => ("j-list", "children without proof"),
                        Term::Attempt => ("j-attempt", "launch attempt 0 created"),
                        Term::Registered => ("j-registered", "detached descendants"),
                        Term::Armed => ("j-armed", "may still be running"),
                    };
                    let mut case = withheld_by(term).await;
                    let withheld = case.gate.janitor(Duration::from_millis(200));
                    assert!(
                        matches!(
                            &withheld,
                            Disposition::Retained { path, reason: why }
                                if *path == case.kept && why.contains(reason)
                        ),
                        "[{label}-retained] the janitor must retain for {reason:?}: {withheld:?}"
                    );
                    assert!(
                        is_directory(&case.kept)
                            && sentinel_is(&case.kept, &case.sentinel)
                            && is_directory(&case.parent),
                        "[{label}-present] a retention removes nothing"
                    );
                    case.lift();
                    let confirmed = case.gate.janitor(Duration::from_secs(10));
                    assert!(
                        confirmed == Disposition::Confirmed && case.gate.removed(),
                        "[{label}-confirmed] the same janitor removes it once lifted: {confirmed:?}"
                    );
                    assert!(
                        strictly_absent(&case.kept) && strictly_absent(&case.parent),
                        "[{label}-gone] {:?} {:?}",
                        case.kept,
                        case.parent
                    );
                },
            )
            .await;
        }

        /// How a removal fails.
        #[derive(Debug, Clone, Copy)]
        enum Removal {
            /// The fault on the observation root, returning an error.
            Root,
            /// The fault on the enclosing directory, returning an error.
            Parent,
            /// The silent fault on the observation root.
            Silent,
            /// The silent fault on the enclosing directory.
            SilentParent,
        }

        /// The janitor, with one removal made to fail, retains the observation
        /// root with a reason that names the failed path in its fixed form,
        /// removes nothing past it, and removes everything on a retry.
        #[tokio::test]
        async fn janitor_names_a_failed_removal_and_removes_it_on_retry() {
            each_case(
                &[
                    Removal::Root,
                    Removal::Parent,
                    Removal::Silent,
                    Removal::SilentParent,
                ],
                |fault| async move {
                    let mut case = withheld_by(Term::Idle).await;
                    // Lift the one withholding, so the predicate passes.
                    case.lift();
                    let (path, kind, form, on_root) = match fault {
                        Removal::Root => (
                            case.kept.clone(),
                            RemovalFault::Error,
                            "failed after confirmation",
                            true,
                        ),
                        Removal::Parent => (
                            case.parent.clone(),
                            RemovalFault::Error,
                            "failed after confirmation",
                            false,
                        ),
                        Removal::Silent => (
                            case.kept.clone(),
                            RemovalFault::Silent,
                            "did not remove it",
                            true,
                        ),
                        Removal::SilentParent => (
                            case.parent.clone(),
                            RemovalFault::Silent,
                            "did not remove it",
                            false,
                        ),
                    };
                    case.gate.fail_removal(&path, kind);
                    let failed = case.gate.janitor(Duration::from_secs(10));
                    let Disposition::Retained {
                        path: reported,
                        reason,
                    } = &failed
                    else {
                        panic!("[m1] a failed removal must be retained: {failed:?}")
                    };
                    assert!(
                        *reported == case.kept,
                        "[m2] the observation root is reported, not the failed path: {reported:?}"
                    );
                    assert!(
                        reason.contains(&format!("removal of {path:?} {form}")),
                        "[m3] {reason}"
                    );
                    assert!(
                        matches!(
                            case.gate.outcome(),
                            Some(Disposition::Retained { path: ref seen, .. }) if *seen == case.kept
                        ) && !case.gate.removed(),
                        "[m4] the outcome is that retention, unattested"
                    );
                    if on_root {
                        assert!(
                            is_directory(&case.kept) && sentinel_is(&case.kept, &case.sentinel),
                            "[m5] the root and its sentinel stay"
                        );
                    } else {
                        assert!(
                            strictly_absent(&case.kept),
                            "[m5] the root was removed and verified before the parent's fault"
                        );
                    }
                    assert!(is_directory(&case.parent), "[m6] the parent stays");
                    let retry = case.gate.janitor(Duration::from_secs(10));
                    assert!(retry == Disposition::Confirmed, "[m7] {retry:?}");
                    assert!(case.gate.removed(), "[m8]");
                    assert!(
                        strictly_absent(&case.kept) && strictly_absent(&case.parent),
                        "[m9] {:?} {:?}",
                        case.kept,
                        case.parent
                    );
                },
            )
            .await;
        }

        /// How an automatic owner's removal is made to fail, and the control
        /// case in which the janitor confirms before any owner drops.
        #[derive(Debug, Clone, Copy)]
        enum Owned {
            Root,
            Silent,
            Parent,
            Early,
        }

        /// A fixture whose Seal confirms: an original stopped and reaped,
        /// idle admission, no descendant. Only the owners are left to act.
        struct Confirmed1 {
            parent: FixtureDir,
            tmp: Arc<Mutex<FixtureDir>>,
            root: PathBuf,
            parent_path: PathBuf,
            gate: Arc<Gate>,
            sentinel: Vec<u8>,
        }

        async fn confirmed_fixture(sentinel: &[u8]) -> Confirmed1 {
            let (parent, tmp, root, gate, manager, work, seal) =
                detached(Duration::from_millis(300), None, Duration::from_secs(10));
            std::fs::write(root.join(SENTINEL), sentinel).unwrap();
            let faults = manager.reap_faults();
            let record = seal.attempt();
            let child = bounded("the launch", launch_sleep(&manager, &root, &record))
                .await
                .unwrap();
            bounded("the original's stop", child.abort()).await.unwrap();
            until("the original's proof", || faults.unproved().is_empty()).await;
            bounded("admission", work.wait_idle()).await;
            let parent_path = parent.path().to_owned();
            drop(seal);
            assert_eq!(gate.outcome(), Some(Disposition::Confirmed));
            assert!(!gate.removed(), "a confirmation is not an attestation");
            Confirmed1 {
                parent,
                tmp,
                root,
                parent_path,
                gate,
                sentinel: sentinel.to_vec(),
            }
        }

        /// An automatic owner whose removal fails, or fails silently, names
        /// the failed path and keeps the observation root, and no later owner
        /// (the enclosing directory is last) removes anything; the janitor
        /// then removes everything. A janitor that confirms first is
        /// attested, and each owner then finds its path already absent.
        #[tokio::test]
        async fn confirmed_fixture_owner_removal_failure_is_named_and_retried() {
            each_case(
                &[Owned::Root, Owned::Silent, Owned::Parent, Owned::Early],
                |fault| async move {
                    let Confirmed1 {
                        parent,
                        tmp,
                        root,
                        parent_path,
                        gate,
                        sentinel,
                    } = confirmed_fixture(format!("owner-{fault:?}").as_bytes()).await;
                    if matches!(fault, Owned::Early) {
                        let early = gate.janitor(Duration::from_secs(10));
                        assert!(early == Disposition::Confirmed, "[e1] {early:?}");
                        assert!(gate.removed(), "[e2] the attestation is set by the routine");
                        assert!(
                            strictly_absent(&root) && strictly_absent(&parent_path),
                            "[e3] {root:?} {parent_path:?}"
                        );
                        drop(tmp);
                        drop(parent);
                        assert!(
                            gate.outcome() == Some(Disposition::Confirmed) && gate.removed(),
                            "[e4] each owner finds its path absent: {:?}",
                            gate.outcome()
                        );
                        return;
                    }
                    let (path, kind, form, root_fault) = match fault {
                        Owned::Root => (
                            root.clone(),
                            RemovalFault::Error,
                            "failed after confirmation",
                            true,
                        ),
                        Owned::Silent => (
                            root.clone(),
                            RemovalFault::Silent,
                            "did not remove it",
                            true,
                        ),
                        _ => (
                            parent_path.clone(),
                            RemovalFault::Error,
                            "failed after confirmation",
                            false,
                        ),
                    };
                    gate.fail_removal(&path, kind);
                    drop(tmp);
                    drop(parent);
                    let outcome = gate.outcome();
                    let Some(Disposition::Retained {
                        path: reported,
                        reason,
                    }) = &outcome
                    else {
                        panic!(
                            "[n1] a failed owner removal must withdraw the permission: {outcome:?}"
                        )
                    };
                    assert!(*reported == root, "[n2] {reported:?}");
                    assert!(
                        reason.contains(&format!("removal of {path:?} {form}")),
                        "[n3] {reason}"
                    );
                    assert!(!gate.removed(), "[n4] an owner never attests");
                    if root_fault {
                        assert!(
                            is_directory(&root) && sentinel_is(&root, &sentinel),
                            "[n5] the root and its sentinel stay"
                        );
                    } else {
                        assert!(
                            strictly_absent(&root),
                            "[n5] the root's own owner removed and verified it"
                        );
                    }
                    assert!(
                        is_directory(&parent_path),
                        "[n6] no later owner removes the enclosing directory"
                    );
                    let retry = gate.janitor(Duration::from_secs(10));
                    assert!(retry == Disposition::Confirmed, "[n7] {retry:?}");
                    assert!(gate.removed(), "[n8]");
                    assert!(
                        strictly_absent(&root) && strictly_absent(&parent_path),
                        "[n9] {root:?} {parent_path:?}"
                    );
                },
            )
            .await;
        }

        /// How the forced fixture's final check is made uncertain.
        #[derive(Debug, Clone, Copy)]
        enum Uncertain {
            /// Every observation of the final check fails as an I/O error.
            ReadError,
            /// The stop marker is never written, so the descendant outlives the
            /// check's bound.
            Timeout,
        }

        /// A failing armed fixture, before and after its descendant is
        /// registered and with its rename of the retained root working and
        /// refused. The failure is the forced one; the root and a sentinel in
        /// it outlive the outer owner's drop; the janitor, with strict
        /// observations, then removes exactly what it confirmed.
        async fn forced_final(kind: Uncertain) {
            for after in [false, true] {
                for rename_ok in [true, false] {
                    let parent = Arc::new(FixtureDir::new());
                    let seen = Arc::new(Mutex::new(None::<(PathBuf, Arc<Gate>)>));
                    let failure = forced_failure("the uncertain fixture", {
                        let (parent, seen) = (parent.clone(), seen.clone());
                        async move {
                            let tmp = Arc::new(Mutex::new(FixtureDir::nested(&parent)));
                            let root = tmp.lock().unwrap().path().to_owned();
                            let (manager, _work, mut seal) =
                                real_returning(&root, Some(Duration::from_millis(300)));
                            seal.owned_root = Some(tmp.clone());
                            seal.bound = Duration::from_millis(500);
                            seal.rename_fails
                                .store(!rename_ok, std::sync::atomic::Ordering::SeqCst);
                            std::fs::write(root.join("sentinel"), b"kept").unwrap();
                            *seen.lock().unwrap() =
                                Some((root.clone(), tmp.lock().unwrap().gate()));
                            let fail = |seal: &Seal| match kind {
                                Uncertain::ReadError => seal
                                    .observation_fails
                                    .store(true, std::sync::atomic::Ordering::SeqCst),
                                Uncertain::Timeout => seal
                                    .stop_marker_fails
                                    .store(true, std::sync::atomic::Ordering::SeqCst),
                            };
                            if after {
                                let _held =
                                    spawn_with_detached_descendant(&manager, &seal, &root).await;
                                fail(&seal);
                                panic!("{}", FORCED_AFTER_REGISTRATION);
                            } else {
                                let _held = spawn_with_detached_descendant_then(
                                    &manager,
                                    &seal,
                                    &root,
                                    |_| {
                                        fail(&seal);
                                        panic!("{}", FORCED_BEFORE_REGISTRATION);
                                    },
                                )
                                .await;
                            }
                        }
                    })
                    .await;
                    let label = format!("{kind:?} after={after} rename_ok={rename_ok}");
                    assert_eq!(
                        failure,
                        if after {
                            FORCED_AFTER_REGISTRATION
                        } else {
                            FORCED_BEFORE_REGISTRATION
                        },
                        "{label}: the failure is the forced one"
                    );
                    let (root, gate) = seen.lock().unwrap().clone().unwrap();
                    let kept = retained_path(&gate);
                    let parent_path = parent.path().to_owned();
                    // The outer owner's last drop, with the task long over.
                    drop(parent);
                    if rename_ok {
                        assert_eq!(
                            kept,
                            PathBuf::from(format!("{}.retained-unresolved", root.display())),
                            "{label}"
                        );
                        assert!(!root.exists(), "{label}");
                    } else {
                        assert_eq!(kept, root, "{label}");
                    }
                    check!(
                        "forced-final-kept",
                        sentinel_is(&kept, b"kept") && is_directory(&parent_path),
                        "{label}: the retained root survives the outer owner"
                    );
                    if matches!(kind, Uncertain::Timeout) {
                        std::fs::write(kept.join(DESCENDANT_STOP), b"").unwrap();
                    }
                    assert_eq!(
                        gate.janitor(Duration::from_secs(10)),
                        Disposition::Confirmed,
                        "{label}"
                    );
                    assert!(gate.removed(), "{label}: the removal is attested");
                    assert!(
                        strictly_absent(&kept) && strictly_absent(&parent_path),
                        "{label}"
                    );
                }
            }
        }

        #[tokio::test]
        async fn forced_fixture_final_read_error_retains_root_after_outer_drop() {
            forced_final(Uncertain::ReadError).await;
        }

        #[tokio::test]
        async fn forced_fixture_final_timeout_retains_root_after_outer_drop() {
            forced_final(Uncertain::Timeout).await;
        }

        /// A registered descendant whose stat is malformed even in a terminal
        /// state is unknown, never gone; only a well-formed sample is judged.
        #[tokio::test]
        async fn registered_fixture_keeps_root_on_malformed_terminal_stat() {
            let parent = FixtureDir::new();
            let tmp = Arc::new(Mutex::new(FixtureDir::nested(&parent)));
            let root = tmp.lock().unwrap().path().to_owned();
            let (manager, _work, mut seal) = real_returning(&root, None);
            seal.owned_root = Some(tmp.clone());
            seal.bound = Duration::from_millis(200);
            // This process stands in for the registered descendant.
            let pid = std::process::id();
            let start = manager.observe(pid).unwrap().unwrap();
            seal.descendants.lock().unwrap().push((pid, start.clone()));
            let ticks = start.as_str().rsplit(':').next().unwrap().to_owned();
            let stat = |state: &str, ticks: &str| {
                format!("{pid} (x y) {state}{} {ticks} 0 0\n", " 0".repeat(18)).into_bytes()
            };
            let set = |seal: &Seal, stat: Option<Vec<u8>>| {
                *seal.stat_override.lock().unwrap() = stat;
            };
            // Truncated before the start time, but in a terminal state.
            set(&seal, Some(format!("{pid} (x) Z 1 2 3\n").into_bytes()));
            assert_eq!(seal.descendants_alive(), vec![pid]);
            assert!(!seal.confirmed());
            // A start time that does not parse.
            set(&seal, Some(stat("Z", "soon")));
            assert_eq!(seal.descendants_alive(), vec![pid]);
            // Positive controls: a well-formed terminal state, and the number
            // now belonging to another process, are gone; the same identity in
            // a live state is not.
            set(&seal, Some(stat("Z", &ticks)));
            assert!(seal.descendants_alive().is_empty());
            set(&seal, Some(stat("S", "1")));
            assert!(seal.descendants_alive().is_empty());
            set(&seal, Some(stat("S", &ticks)));
            assert_eq!(seal.descendants_alive(), vec![pid]);
            // The final check therefore retains while the sample is malformed.
            set(&seal, Some(format!("{pid} (x) Z 1 2 3\n").into_bytes()));
            let message = seal
                .teardown(Duration::from_millis(200), || "kept in place".into())
                .unwrap_err();
            assert!(message.contains(&format!("{pid}")), "{message}");
            assert!(matches!(
                seal.disposition(),
                Some(Disposition::Retained { .. })
            ));
            assert!(root.is_dir());
            set(&seal, None);
            seal.descendants.lock().unwrap().clear();
            seal.teardown(Duration::from_secs(1), || unreachable!())
                .unwrap();
            drop(seal);
            drop(tmp);
            drop(parent);
            assert!(!root.exists());
        }

        #[test]
        fn a_strict_sample_is_judged_only_when_it_is_well_formed() {
            let start = orch_core::process::ProcessStart::from_recorded("linux:boot:77").unwrap();
            let eio = || Err(std::io::Error::from_raw_os_error(5));
            let boot_eio = || Err(std::io::Error::from_raw_os_error(5));
            let esrch = || Err(std::io::Error::from_raw_os_error(3));
            let stat = |state: &str, ticks: &str| {
                Ok(format!("9 (a b) {state}{} {ticks} 0\n", " 0".repeat(18)).into_bytes())
            };
            let boot = || Ok("boot\n".to_string());
            assert_eq!(strict_process_state(esrch(), boot(), &start), Seen::Gone);
            assert!(matches!(
                strict_process_state(eio(), boot(), &start),
                Seen::Unknown(_)
            ));
            assert_eq!(
                strict_process_state(stat("Z", "77"), boot(), &start),
                Seen::Gone
            );
            assert_eq!(
                strict_process_state(stat("X", "5"), boot_eio(), &start),
                Seen::Gone
            );
            assert!(matches!(
                strict_process_state(Ok(b"9 (a) Z 1\n".to_vec()), boot(), &start),
                Seen::Unknown(_)
            ));
            assert!(matches!(
                strict_process_state(stat("Z", "x"), boot(), &start),
                Seen::Unknown(_)
            ));
            assert_eq!(
                strict_process_state(stat("S", "77"), boot(), &start),
                Seen::Present(())
            );
            assert_eq!(
                strict_process_state(stat("S", "78"), boot(), &start),
                Seen::Gone
            );
            assert!(matches!(
                strict_process_state(stat("S", "77"), boot_eio(), &start),
                Seen::Unknown(_)
            ));
        }

        /// Idle admission is not proof. Stopped between returning admission and
        /// publishing the proof, the work is idle and the fixture's cleanup is
        /// still unconfirmed, naming the child, until the proof is published.
        #[tokio::test]
        async fn a_cleanup_is_unconfirmed_while_the_proof_is_unpublished_though_admission_is_idle()
        {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, seal) = real(root.path());
            let faults = manager.reap_faults();
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let (supervised, identity) =
                supervise_original(&factory, root.path(), "exec /bin/sleep 30").await;
            faults.pause_settle(orch_infra::process::held::SettleStage::BeforeProof);
            let _ = tokio::time::timeout(Duration::from_millis(50), supervised.prove_reap()).await;
            until("the reaper to stop before the proof", || {
                faults.settle_paused_at()
                    == Some(orch_infra::process::held::SettleStage::BeforeProof)
            })
            .await;
            assert!(work.is_idle());
            let (idle, unproved, alive, launch) = seal.unconfirmed();
            assert!(idle && alive.is_empty() && launch.is_none());
            assert_eq!(unproved, vec![identity.clone()]);
            assert!(!seal.confirmed());
            faults.resume_reap();
            until("the cleanup to be confirmed", || seal.confirmed()).await;
            assert!(manager.observe(identity.pid).unwrap().is_none());
        }

        /// Idle admission and an absent number are not proof, and a stuck
        /// descendant is named: an unconfirmed cleanup persists the root.
        #[tokio::test]
        async fn an_unconfirmed_cleanup_names_the_child_and_persists_the_root() {
            let parent = tempfile::tempdir().unwrap();
            let root = parent.path().join("root");
            std::fs::create_dir(&root).unwrap();
            std::fs::write(root.join("child-cwd-marker"), b"").unwrap();
            let (manager, _work, seal) = real_returning(&root, None);
            // A child that is not reaped by anybody: the stand-in is this
            // process, so its identity stays in the kernel.
            let pid = std::process::id();
            let start = manager.observe(pid).unwrap().unwrap();
            assert!(!descendant_gone(&manager, pid, &start));
            seal.descendants.lock().unwrap().push((pid, start));
            assert_eq!(seal.descendants_alive(), vec![pid]);
            let kept = seal.persist_root(|from, to| std::fs::rename(from, to));
            assert!(kept.contains("retained-unresolved"), "{kept}");
            assert!(!root.exists());
            assert!(
                parent
                    .path()
                    .join("root.retained-unresolved/child-cwd-marker")
                    .is_file()
            );
            // The witness has nothing to tear down: keep the Seal's own drop quiet.
            seal.descendants.lock().unwrap().clear();
        }

        #[tokio::test]
        async fn losing_the_split_continuation_aborts_the_unreleased_child_and_worker() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut input = params(root.path());
            input.config.command = Some("printf unauthorized > marker".into());
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            let (child, continuation) = prepared.into_parts().unwrap();
            let identity = child.identity().clone();
            drop(continuation);
            tokio::time::timeout(Duration::from_secs(5), async {
                while factory.workers.available_permits() != 1 || !work.is_idle() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(manager.observe(identity.pid).unwrap().is_none());
            assert!(child.release().is_err());
            assert!(!root.path().join("marker").exists());
            assert!(work.is_idle());
        }

        #[tokio::test]
        async fn all_eight_real_adapters_preserve_commands_options_and_stdin_with_synthetic_children()
         {
            let root = tempfile::tempdir().unwrap();
            for kind in orch_infra::adapters::REGISTRATION_ORDER {
                let baseline = capture();
                let registry = build_registry_with_clock_spawn_domain_and_prompt_directory(
                    baseline.clone(),
                    Arc::new(FixedClock::new()),
                    SpawnDomain::default(),
                    None,
                );
                let adapter = registry.require(kind).unwrap().clone();
                let input = params(root.path());
                let handle = tokio::task::spawn_blocking(move || adapter.execute(input))
                    .await
                    .unwrap()
                    .unwrap();
                let _: Vec<_> = handle.events.collect().await;
                let bridged = capture();
                let factory = factory(bridged.clone(), 1);
                let mut pending = factory
                    .start(
                        kind,
                        params(root.path()),
                        NoopSpawnAdmission.reserve().await,
                    )
                    .unwrap();
                let request = tokio::time::timeout(Duration::from_secs(3), pending.request())
                    .await
                    .unwrap()
                    .unwrap();
                let child = bridged
                    .spawn(&request.command, &request.args, request.options)
                    .unwrap();
                request.reply.send(Ok(child)).unwrap();
                let handle = pending.worker.take().unwrap().await.unwrap().unwrap();
                let _: Vec<_> = handle.events.collect().await;
                // Every path used the actual registered adapter. The fake only
                // supplies pipes; no agent CLI, shell command or probe executes.
                let pipe = {
                    let expected = baseline.calls.lock().unwrap();
                    let actual = bridged.calls.lock().unwrap();
                    assert_eq!(expected.len(), 1, "{kind}");
                    assert_eq!(actual.len(), 1, "{kind}");
                    assert_eq!(expected[0].0, actual[0].0, "{kind}");
                    assert_eq!(expected[0].1, actual[0].1, "{kind}");
                    assert_eq!(expected[0].2.cwd, actual[0].2.cwd, "{kind}");
                    assert_eq!(expected[0].2.env, actual[0].2.env, "{kind}");
                    assert_eq!(expected[0].2.stdin, actual[0].2.stdin, "{kind}");
                    assert_eq!(expected[0].2.inherit_env, actual[0].2.inherit_env, "{kind}");
                    expected[0].2.stdin == orch_core::process::StdioMode::Pipe
                };
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        if (!pipe || !baseline.fake.stdin_bytes().is_empty())
                            && baseline.fake.stdin_bytes() == bridged.fake.stdin_bytes()
                        {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
        }

        #[tokio::test]
        async fn parked_worker_budget_refuses_saturation_and_coordinator_loss_settles_waiters() {
            let root = tempfile::tempdir().unwrap();
            let fake = capture();
            let factory = factory(fake.clone(), 1);
            let mut pending = factory
                .start(
                    "shell",
                    params(root.path()),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap();
            let request = pending.request().await.unwrap();
            assert!(
                factory
                    .start(
                        "shell",
                        params(root.path()),
                        NoopSpawnAdmission.reserve().await
                    )
                    .is_err()
            );
            assert!(fake.calls.lock().unwrap().is_empty());
            let worker = pending.worker.take().unwrap();
            drop(request);
            drop(pending);
            assert!(
                tokio::time::timeout(Duration::from_secs(3), worker)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err()
            );
            assert_eq!(factory.workers.available_permits(), 1);
        }

        #[tokio::test]
        async fn early_validation_cancel_and_wrong_workspace_never_send_a_spawn() {
            let root = tempfile::tempdir().unwrap();
            let fake = capture();
            let factory = factory(fake.clone(), 1);
            let mut input = params(root.path());
            input.config.command = None;
            let mut pending = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_secs(3), pending.request())
                    .await
                    .unwrap()
                    .is_err()
            );
            drop(pending);
            let input = params(root.path());
            input.cancel.cancel();
            let mut pending = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            assert!(pending.request().await.is_err());
            drop(pending);
            tokio::time::timeout(Duration::from_secs(3), async {
                while factory.workers.available_permits() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let (sender, receiver) = oneshot::channel();
            let manager = Rendezvous {
                ordinary: Mutex::new(fake.clone()),
                expected: root.path().into(),
                request: Mutex::new(Some(sender)),
                probe: None,
            };
            assert!(
                manager
                    .spawn("no-command", &[], SpawnOptions::default())
                    .is_err()
            );
            assert!(receiver.await.is_err());
            assert!(fake.calls.lock().unwrap().is_empty());
        }
        /// Runs on success and on a failed assertion alike, while the caller
        /// still holds its scratch root. It releases every injected barrier,
        /// stops the detached descendants it owns, seals the work and waits,
        /// bounded, until every original child is affirmatively reaped (its
        /// definitive proof published) with its admission returned and every
        /// owned descendant gone. A cleanup that cannot be confirmed names the
        /// unresolved children and persists the root beside its original path,
        /// as a failure of its own or, while another panic is already
        /// unwinding, a line on stderr.
        pub(crate) struct Seal {
            work: Arc<orch_infra::process::gate::SpawnWork>,
            faults: Arc<orch_infra::process::held::ReapFaults>,
            manager: Arc<LinuxHeldProcessManager>,
            root: PathBuf,
            descendants: Mutex<Vec<(u32, orch_core::process::ProcessStart)>>,
            /// Set before a detached descendant can exist. From then on the
            /// unwind owes the stop marker and the descendant's absence even
            /// when its identity was never registered.
            armed: std::sync::atomic::AtomicBool,
            /// The fixture's scratch directory, which no owner removes until
            /// this unwind confirms the cleanup.
            owned_root: Option<Arc<Mutex<FixtureDir>>>,
            /// What the unwind waits before it names what it could not confirm.
            bound: Duration,
            /// Makes every marker, number and process observation of the
            /// unwind fail as an I/O error, to witness retention on uncertainty.
            observation_fails: std::sync::atomic::AtomicBool,
            /// Where the unwind leaves the message of a cleanup it could not
            /// confirm, for a witness that cannot see stderr.
            report: Option<Arc<Mutex<Option<String>>>>,
            /// Every native launch attempt the fixture armed, each with the
            /// record the caller holds outside the launch future and whether
            /// the future is known to have ended before it was first polled.
            attempts: Mutex<Vec<(LaunchRecord, bool)>>,
            /// Retention is what this fixture's witness expects: the unwind then
            /// records and names it instead of failing.
            retention_expected: std::sync::atomic::AtomicBool,
            /// Makes the unwind's write of the stop marker fail, so a detached
            /// descendant is left to run and the cleanup cannot confirm.
            stop_marker_fails: std::sync::atomic::AtomicBool,
            /// Makes the unwind's rename of an unconfirmed root fail, so it is
            /// retained where it is.
            rename_fails: std::sync::atomic::AtomicBool,
            /// The stat every observation of the unwind reads, instead of the
            /// kernel's.
            stat_override: Mutex<Option<Vec<u8>>>,
            /// Where the unwind's retention actually left the root, as its own
            /// rename or refusal reported it: never re-derived from the file
            /// system, where a lookup error would read as an absence.
            kept: Mutex<Option<PathBuf>>,
        }
        /// The marker a detached descendant polls for, in the fixture's root.
        const DESCENDANT_STOP: &str = "stop";
        /// Written by the original child just before it launches the detached
        /// descendant: its presence means a launch may have happened.
        const DESCENDANT_LAUNCHING: &str = "launching";
        /// Written by the detached descendant itself, first thing: its own number.
        const DESCENDANT_PID: &str = "descendant.pid";
        /// How long a fixture's teardown waits before it names what it could
        /// not confirm.
        const TEARDOWN: Duration = Duration::from_secs(20);
        impl Seal {
            /// Own the detached launch that is about to happen, before the
            /// child that makes it is released: the unwind then stops and
            /// confirms the descendant whether or not its identity was
            /// registered, and keeps the root while it cannot.
            pub(crate) fn arm_descendants(&self) {
                assert!(
                    self.owned_root.is_some(),
                    "detached fixture must own its root"
                );
                self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            /// Own a detached descendant of this fixture: its unwind stops it
            /// (the `stop` marker in the root) and requires its exact identity,
            /// number and start time, to be gone before the root is removed.
            pub(crate) fn own_descendant(&self, pid: u32) {
                let start = self
                    .manager
                    .observe(pid)
                    .unwrap()
                    .expect("the descendant is running");
                self.descendants.lock().unwrap().push((pid, start));
            }
            /// A fresh record for the next native launch attempt, installed in
            /// this fixture's cleanup state before that launch is first
            /// polled. The cleanup then reads the original's own evidence
            /// through every exit of the launch, including the ones that never
            /// hand a child back.
            pub(crate) fn attempt(&self) -> LaunchRecord {
                let record = LaunchRecord::new();
                self.attempts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push((record.clone(), false));
                record
            }
            /// This attempt's launch future ended before it was first polled,
            /// so no release was possible and no child can exist.
            pub(crate) fn attempt_never_polled(&self, record: &LaunchRecord) {
                for (own, ended) in self
                    .attempts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter_mut()
                {
                    if own.same_attempt(record) {
                        *ended = true;
                    }
                }
            }
            /// A witness that expects the cleanup to be retained: the unwind
            /// records and names the retention and does not fail.
            pub(crate) fn expect_retention(&self) {
                self.retention_expected
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            /// How the last unwind ended.
            pub(crate) fn disposition(&self) -> Option<Disposition> {
                self.owned_root.as_ref().and_then(|root| {
                    root.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .gate
                        .outcome()
                })
            }
            /// What the original launches say, as the reason for any that does
            /// not discharge its root: the launch future that may still run,
            /// a launch that may have happened, a child with no proof or whose
            /// reaper ended without one. Only a positive no-launch or a
            /// definitive reap discharges one; idle admission, an affirmed
            /// advisory and the original's absence from the kernel do not.
            fn attempts_unaccounted(&self) -> Option<String> {
                attempts_unaccounted(
                    &self
                        .attempts
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone(),
                )
            }
            /// The owned descendants not confirmed gone. A descendant whose
            /// state cannot be observed is listed with the live ones: only a
            /// confirmed absence of its exact identity counts as gone.
            fn descendants_alive(&self) -> Vec<u32> {
                self.descendants
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .filter(|(pid, start)| !matches!(self.process_state(*pid, start), Seen::Gone))
                    .map(|(pid, _)| *pid)
                    .collect()
            }
            fn probe(&self) -> Probe<'_> {
                Probe {
                    fails: self
                        .observation_fails
                        .load(std::sync::atomic::Ordering::SeqCst),
                    stat: self
                        .stat_override
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone(),
                    manager: &self.manager,
                }
            }
            /// Read a fixture file, or fail as the injected fault says.
            fn read(&self, path: &std::path::Path) -> std::io::Result<Vec<u8>> {
                self.probe().read(path)
            }
            /// The number alone, as the kernel shows it now.
            fn number_state(&self, pid: u32) -> Seen<()> {
                self.probe().number_state(pid)
            }
            /// One owned descendant: gone only when its exact identity is.
            fn process_state(
                &self,
                pid: u32,
                start: &orch_core::process::ProcessStart,
            ) -> Seen<()> {
                self.probe().process_state(pid, start)
            }
            /// Whether an armed fixture's detached launch is still unaccounted
            /// for, as the reason. Read after the original child's proof is
            /// published: nothing can write the launch marker later. A launch
            /// is accounted for only by its own number, which the descendant
            /// wrote first thing, being confirmed gone from the kernel (or a
            /// zombie); until then, with no number, or with anything that
            /// cannot be read or parsed, it stays unknown: a read error is
            /// never an absence.
            fn launch_unaccounted(&self) -> Option<String> {
                if !self.armed.load(std::sync::atomic::Ordering::SeqCst) {
                    return None;
                }
                self.probe().launch_unaccounted(&self.root)
            }
            /// Keep the root for a descendant that may still be running.
            fn persist_root(
                &self,
                rename: impl Fn(&std::path::Path, &std::path::Path) -> std::io::Result<()>,
            ) -> String {
                // No owner removes anything without the gate's confirmation,
                // so the root only has to be named and put out of reach.
                let (kept, message) = retain_root(&self.root, rename, self.owned_root.is_some());
                *self.kept.lock().unwrap_or_else(|e| e.into_inner()) = Some(kept);
                message
            }
        }
        /// The observations of one unwind (or of the janitor after it): the
        /// kernel and the fixture's files, with an injected failure that makes
        /// each of them an I/O error.
        struct Probe<'a> {
            fails: bool,
            /// A stat the kernel is made to have returned for every number, to
            /// witness how a malformed one is judged.
            stat: Option<Vec<u8>>,
            manager: &'a LinuxHeldProcessManager,
        }
        impl Probe<'_> {
            /// The kernel's stat for one number, as one sample.
            fn stat_of(&self, pid: u32) -> std::io::Result<Vec<u8>> {
                self.observe_or_fail()?;
                match &self.stat {
                    Some(stat) => Ok(stat.clone()),
                    None => std::fs::read(format!("/proc/{pid}/stat")),
                }
            }
            fn observe_or_fail(&self) -> std::io::Result<()> {
                if self.fails {
                    return Err(std::io::Error::from_raw_os_error(5));
                }
                Ok(())
            }
            fn read(&self, path: &std::path::Path) -> std::io::Result<Vec<u8>> {
                self.observe_or_fail()?;
                std::fs::read(path)
            }
            /// Whether a path exists, with an unreadable answer kept as such.
            fn marker(&self, path: &std::path::Path) -> Seen<()> {
                match self
                    .observe_or_fail()
                    .and_then(|()| std::fs::symlink_metadata(path))
                {
                    Ok(_) => Seen::Present(()),
                    Err(error) => seen_from_error(error),
                }
            }
            fn number_state(&self, pid: u32) -> Seen<()> {
                match self.stat_of(pid) {
                    Ok(stat) => stat_state(&stat),
                    Err(error) => seen_from_error(error),
                }
            }
            /// One owned descendant, judged from one strict sample of its stat.
            fn process_state(
                &self,
                pid: u32,
                start: &orch_core::process::ProcessStart,
            ) -> Seen<()> {
                if pid == 0 || pid > i32::MAX as u32 {
                    return Seen::Gone;
                }
                let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id");
                strict_process_state(self.stat_of(pid), boot, start)
            }
            /// An armed fixture's detached launch, as the reason it is still
            /// unaccounted for.
            fn launch_unaccounted(&self, root: &std::path::Path) -> Option<String> {
                match self.marker(&root.join(DESCENDANT_LAUNCHING)) {
                    Seen::Gone => return None,
                    Seen::Unknown(why) => {
                        return Some(format!(
                            "the detached launch marker cannot be observed ({why}): a launch \
                             may have happened"
                        ));
                    }
                    Seen::Present(()) => {}
                }
                let number = match self.read(&root.join(DESCENDANT_PID)) {
                    Ok(bytes) => Some(
                        std::str::from_utf8(&bytes)
                            .ok()
                            .and_then(|text| text.trim().parse::<u32>().ok())
                            .filter(|pid| *pid > 0 && i32::try_from(*pid).is_ok())
                            .ok_or("malformed"),
                    ),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => {
                        return Some(format!(
                            "the detached descendant's number cannot be read ({error}): a \
                             detached launch of unknown identity may still be running"
                        ));
                    }
                };
                match number {
                    Some(Ok(pid)) => match self.number_state(pid) {
                        Seen::Gone => None,
                        Seen::Present(()) => {
                            Some(format!("detached descendant {pid} may still be running"))
                        }
                        Seen::Unknown(why) => Some(format!(
                            "detached descendant {pid} cannot be observed ({why}) and may \
                             still be running"
                        )),
                    },
                    Some(Err(why)) => Some(format!(
                        "the detached descendant's number is {why}: a detached launch of \
                         unknown identity may still be running"
                    )),
                    None => Some(
                        "a detached launch of unknown identity may still be running".to_string(),
                    ),
                }
            }
        }
        /// What an original launch attempt's own record permits. Unpolled with
        /// its future ended, and a launch the thread proved never happened, are
        /// positive no-launch. A reaped original is discharged for itself only.
        /// Anything else keeps the root: a future that may still run, a launch
        /// that may have happened (`Possible`), a child with no proof yet, and
        /// a child whose reaper ended without one, which no later absence of
        /// the child from the kernel discharges.
        fn attempts_unaccounted(attempts: &[(LaunchRecord, bool)]) -> Option<String> {
            use orch_infra::process::held::LaunchState;
            attempts
                .iter()
                .enumerate()
                .find_map(|(index, (record, ended))| match record.state() {
                    LaunchState::NeverLaunched => None,
                    LaunchState::Unpolled if *ended => None,
                    LaunchState::Unpolled => {
                        Some(format!("launch attempt {index} may still be polled"))
                    }
                    LaunchState::Possible => {
                        Some(format!("launch attempt {index} may have created a child"))
                    }
                    LaunchState::Launched {
                        proof: Completion::Reaped(_),
                        ..
                    } => None,
                    LaunchState::Launched { pid, proof } => Some(format!(
                        "launch attempt {index} created {pid} and its proof is {proof:?}"
                    )),
                })
        }

        /// How a detached fixture's final check ended.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub(crate) enum Disposition {
            /// Every predicate held, and the scratch directories were free to go.
            Confirmed,
            /// Something could not be confirmed: the path that stays, and why.
            Retained { path: PathBuf, reason: String },
        }

        /// What the janitor reads again, long after the fixture's own unwind.
        struct Evidence {
            work: Arc<orch_infra::process::gate::SpawnWork>,
            faults: Arc<orch_infra::process::held::ReapFaults>,
            manager: Arc<LinuxHeldProcessManager>,
            descendants: Vec<(u32, orch_core::process::ProcessStart)>,
            armed: bool,
            attempts: Vec<(LaunchRecord, bool)>,
        }

        /// A fault in the gate's removal seam, for a witness of how a failed or
        /// silent removal is handled. It is one shot, bound to one path, and
        /// never relies on file permissions, which the superuser bypasses.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum RemovalFault {
            /// The removal returns `PermissionDenied` and touches nothing.
            Error,
            /// The removal returns `Ok(())` and touches nothing.
            Silent,
        }

        /// The one decision that lets a detached fixture's scratch directories
        /// go. Every owner of one holds it, and an owner dropping removes
        /// nothing unless the final check wrote [`Disposition::Confirmed`]
        /// here: the automatic owner of a directory is never what decides.
        ///
        /// Permission and absence are kept apart. `Confirmed` is permission to
        /// start removing. `removed` is the attestation that every planned path
        /// was then verified absent, and only the removal routine sets it. A
        /// failed removal withdraws the permission by writing `Retained`.
        #[derive(Default)]
        pub(crate) struct Gate {
            outcome: Mutex<Option<Disposition>>,
            owners: Mutex<Vec<PathBuf>>,
            evidence: Mutex<Option<Evidence>>,
            /// The observation root: the path every check reads and a retry
            /// re-reads. It is the kept path on a retention and the root on a
            /// confirmation, and it never changes afterwards.
            observed: Mutex<Option<PathBuf>>,
            removed: std::sync::atomic::AtomicBool,
            fault: Mutex<Option<(PathBuf, RemovalFault)>>,
        }
        impl Gate {
            fn outcome(&self) -> Option<Disposition> {
                self.outcome
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            }
            fn set(&self, outcome: Disposition) {
                *self.outcome.lock().unwrap_or_else(|e| e.into_inner()) = Some(outcome);
            }
            fn confirmed(&self) -> bool {
                self.outcome() == Some(Disposition::Confirmed)
            }
            /// Whether every planned path was verified absent by the removal
            /// routine. Never inferred from the outcome.
            pub(crate) fn removed(&self) -> bool {
                self.removed.load(std::sync::atomic::Ordering::SeqCst)
            }
            /// The observation root the final check recorded.
            pub(crate) fn observed(&self) -> Option<PathBuf> {
                self.observed
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            }
            /// Make the next removal of exactly `path` fail as `fault` says.
            pub(crate) fn fail_removal(&self, path: &std::path::Path, fault: RemovalFault) {
                *self.fault.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some((path.to_owned(), fault));
            }
            /// The only removal call of the fixture, so that every control
            /// keeps the injected fault while it changes the handling.
            fn remove_dir_all(&self, entry: &std::path::Path) -> std::io::Result<()> {
                let fault = {
                    let mut armed = self.fault.lock().unwrap_or_else(|e| e.into_inner());
                    if armed.as_ref().is_some_and(|(path, _)| path == entry) {
                        armed.take().map(|(_, fault)| fault)
                    } else {
                        None
                    }
                };
                match fault {
                    Some(RemovalFault::Error) => {
                        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                    }
                    Some(RemovalFault::Silent) => Ok(()),
                    None => std::fs::remove_dir_all(entry),
                }
            }
            /// Remove one entry and verify it absent at once: absent already,
            /// or removed and then absent. The reason names the entry and says
            /// how it failed.
            fn remove_verified(&self, entry: &std::path::Path) -> std::result::Result<(), String> {
                match std::fs::symlink_metadata(entry) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                    Err(error) => {
                        return Err(format!(
                            "removal of {entry:?} could not be verified absent: {error}"
                        ));
                    }
                    Ok(_) => {}
                }
                if let Err(error) = self.remove_dir_all(entry) {
                    return Err(format!(
                        "removal of {entry:?} failed after confirmation: {error}"
                    ));
                }
                match std::fs::symlink_metadata(entry) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Ok(_) => Err(format!("removal of {entry:?} did not remove it")),
                    Err(error) => Err(format!(
                        "removal of {entry:?} could not be verified absent: {error}"
                    )),
                }
            }
            /// The removal routine: the observation root, then every registered
            /// owner innermost first. Each entry is verified absent before the
            /// next is touched, and the first failure stops it, so no ancestor
            /// of a path that would not go is ever removed.
            fn remove_planned(&self, plan: &[PathBuf]) -> std::result::Result<(), String> {
                for entry in plan {
                    self.remove_verified(entry)?;
                }
                Ok(())
            }
            /// A failed removal withdraws the permission: the observation root
            /// stays named, with the reason, for a retry.
            fn retain_after_failure(
                &self,
                reason: String,
                fallback: &std::path::Path,
            ) -> Disposition {
                let retained = Disposition::Retained {
                    path: self.observed().unwrap_or_else(|| fallback.to_owned()),
                    reason,
                };
                self.set(retained.clone());
                retained
            }
            /// The whole fixture, through the routine.
            fn remove_everything(&self, observed: &std::path::Path) -> Disposition {
                let mut plan = vec![observed.to_owned()];
                plan.extend(
                    self.owners
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .rev()
                        .cloned(),
                );
                match self.remove_planned(&plan) {
                    Ok(()) => {
                        self.removed
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                        Disposition::Confirmed
                    }
                    Err(reason) => self.retain_after_failure(reason, observed),
                }
            }
            /// An automatic owner's removal of its own directory alone.
            fn remove_own(&self, path: &std::path::Path) {
                if let Err(reason) = self.remove_planned(&[path.to_owned()]) {
                    self.retain_after_failure(reason, path);
                }
            }

            /// Check the retained path again, with strict observations and no
            /// injected failure: removed only when the same complete predicate
            /// passes within `bound` (the original proofs, idle admission, no
            /// descendant alive or unknown, and every launch record
            /// discharged). Otherwise it stays, named, with the reason last
            /// observed. A confirmation without the removal attestation (the
            /// permission stands, a removal failed or never ran) goes straight
            /// to the routine; only a confirmation that was also removed
            /// returns early.
            pub(crate) fn janitor(&self, bound: Duration) -> Disposition {
                let path = match self.outcome() {
                    Some(Disposition::Confirmed) if self.removed() => {
                        return Disposition::Confirmed;
                    }
                    Some(Disposition::Confirmed) => {
                        let observed = self.observed().expect("a decision records its root");
                        return self.remove_everything(&observed);
                    }
                    Some(Disposition::Retained { path, .. }) => path,
                    None => panic!("the fixture's final check has not run"),
                };
                let reason = {
                    let evidence = self.evidence.lock().unwrap_or_else(|e| e.into_inner());
                    let evidence = evidence.as_ref().expect("a decision keeps its evidence");
                    let probe = Probe {
                        fails: false,
                        stat: None,
                        manager: &evidence.manager,
                    };
                    let end = std::time::Instant::now() + bound;
                    loop {
                        let unproved = evidence.faults.unproved();
                        let alive: Vec<u32> = evidence
                            .descendants
                            .iter()
                            .filter(|(pid, start)| {
                                !matches!(probe.process_state(*pid, start), Seen::Gone)
                            })
                            .map(|(pid, _)| *pid)
                            .collect();
                        let reason = if !evidence.work.is_idle() {
                            Some("admission is not idle".to_string())
                        } else if !unproved.is_empty() {
                            Some(format!("children without proof {unproved:?}"))
                        } else if let Some(why) = attempts_unaccounted(&evidence.attempts) {
                            Some(why)
                        } else if !alive.is_empty() {
                            Some(format!("detached descendants {alive:?} not confirmed gone"))
                        } else if evidence.armed {
                            probe.launch_unaccounted(&path)
                        } else {
                            None
                        };
                        match reason {
                            None => break None,
                            Some(why) if std::time::Instant::now() >= end => break Some(why),
                            Some(_) => std::thread::sleep(Duration::from_millis(5)),
                        }
                    }
                };
                if let Some(reason) = reason {
                    return Disposition::Retained { path, reason };
                }
                self.set(Disposition::Confirmed);
                self.remove_everything(&path)
            }
        }

        /// A detached fixture's scratch directory. Unlike a temporary
        /// directory, its drop removes nothing unless the fixture's final check
        /// confirmed the cleanup ([`Gate`]), and every directory of one fixture
        /// (a root and the directory enclosing it alike) shares that gate: no
        /// owner outlives the decision, and none can pre-empt it.
        pub(crate) struct FixtureDir {
            path: PathBuf,
            gate: Arc<Gate>,
        }
        impl FixtureDir {
            /// A new directory with a gate of its own: the outermost owner.
            pub(crate) fn new() -> Self {
                Self::create(None, Arc::default())
            }
            /// A directory inside `outer`, sharing its gate.
            pub(crate) fn nested(outer: &FixtureDir) -> Self {
                Self::create(Some(&outer.path), outer.gate.clone())
            }
            fn create(parent: Option<&std::path::Path>, gate: Arc<Gate>) -> Self {
                let builder = tempfile::Builder::new();
                let made = match parent {
                    Some(parent) => builder.tempdir_in(parent),
                    None => builder.tempdir(),
                }
                .unwrap();
                let path = made.keep();
                gate.owners
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(path.clone());
                Self { path, gate }
            }
            pub(crate) fn path(&self) -> &std::path::Path {
                &self.path
            }
            pub(crate) fn gate(&self) -> Arc<Gate> {
                self.gate.clone()
            }
        }
        impl Drop for FixtureDir {
            fn drop(&mut self) {
                // Only while the permission stands, and only this one path: a
                // failure withdraws the permission, so no later owner (the
                // enclosing directory is always last) removes anything.
                if self.gate.confirmed() {
                    self.gate.remove_own(&self.path);
                }
            }
        }

        /// Move an unconfirmed fixture's root out of the way of its removal, and
        /// when that fails, make it unremovable where it is: without any
        /// permission its removal by the scratch directory that still owns it
        /// cannot reach what a child may still be using. Either way the root is
        /// named, and so is a root that neither could keep. The path returned is
        /// where the root actually stays: the renamed sibling when the rename
        /// worked, otherwise the root itself.
        pub(crate) fn retain_root(
            root: &std::path::Path,
            rename: impl Fn(&std::path::Path, &std::path::Path) -> std::io::Result<()>,
            owned: bool,
        ) -> (PathBuf, String) {
            use std::os::unix::fs::PermissionsExt;
            let mut kept = root.to_owned().into_os_string();
            kept.push(".retained-unresolved");
            let kept = PathBuf::from(kept);
            let renamed = rename(root, &kept);
            let Err(rename_error) = renamed else {
                let message = format!("root persisted at {kept:?}");
                return (kept, message);
            };
            if owned {
                return (
                    root.to_owned(),
                    format!(
                        "root {root:?} retained in place: renaming it to {kept:?} failed ({rename_error})"
                    ),
                );
            }
            let message = match std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o0))
            {
                Ok(()) => format!(
                    "root {root:?} retained in place without permissions: it could not be \
                     persisted at {kept:?} ({rename_error})"
                ),
                Err(error) => format!(
                    "root {root:?} could not be retained: persist at {kept:?} failed \
                     ({rename_error}) and removing its permissions failed ({error})"
                ),
            };
            (root.to_owned(), message)
        }
        /// What a fixture could establish about something it looked at. Only
        /// `Gone` is absence: an error that is not "not found", and anything
        /// that cannot be parsed, is `Unknown` and is never read as gone.
        #[derive(Debug, PartialEq, Eq)]
        enum Seen<T> {
            Gone,
            Present(T),
            Unknown(String),
        }
        fn seen_from_error<T>(error: std::io::Error) -> Seen<T> {
            if error.kind() == std::io::ErrorKind::NotFound
                || error.raw_os_error() == Some(3 /* ESRCH */)
            {
                Seen::Gone
            } else {
                Seen::Unknown(error.to_string())
            }
        }
        /// The state letter and start ticks of a kernel process stat, only when
        /// both can be read: a stat that is truncated or whose start time does
        /// not parse says nothing, even in a terminal state.
        fn stat_fields(stat: &[u8]) -> std::result::Result<(u8, u64), &'static str> {
            let end = stat
                .windows(2)
                .rposition(|pair| pair == b") ")
                .ok_or("malformed process stat")?;
            let mut fields = stat[end + 2..]
                .split(u8::is_ascii_whitespace)
                .filter(|field| !field.is_empty());
            let state = match fields.next() {
                Some([letter]) => *letter,
                _ => return Err("malformed process stat"),
            };
            // Field 22 is the original process's start time.
            let start = fields
                .nth(18)
                .and_then(|field| std::str::from_utf8(field).ok()?.parse::<u64>().ok())
                .ok_or("malformed process stat")?;
            Ok((state, start))
        }
        /// A kernel process stat: ended, or a zombie nobody has reaped yet, is
        /// gone; a stat that cannot be parsed is unknown.
        fn stat_state(stat: &[u8]) -> Seen<()> {
            match stat_fields(stat) {
                Ok((b'Z' | b'X', _)) => Seen::Gone,
                Ok(_) => Seen::Present(()),
                Err(why) => Seen::Unknown(why.into()),
            }
        }
        /// The exact identity from one sample of its stat: gone when the number
        /// is absent, a validated terminal state, or now another process (its
        /// start time is not the registered one). A sample that is unreadable,
        /// or malformed even in a terminal state, is unknown: the kernel's own
        /// observation port, which reads a terminal state as absent before it
        /// parses the start time, is not consulted.
        fn strict_process_state(
            stat: std::io::Result<Vec<u8>>,
            boot: std::io::Result<String>,
            start: &orch_core::process::ProcessStart,
        ) -> Seen<()> {
            let stat = match stat {
                Ok(stat) => stat,
                Err(error) => return seen_from_error(error),
            };
            match stat_fields(&stat) {
                Err(why) => Seen::Unknown(why.into()),
                Ok((b'Z' | b'X', _)) => Seen::Gone,
                Ok((_, ticks)) => match boot {
                    Err(error) => Seen::Unknown(error.to_string()),
                    Ok(boot) if start.as_str() == format!("linux:{}:{ticks}", boot.trim()) => {
                        Seen::Present(())
                    }
                    Ok(_) => Seen::Gone,
                },
            }
        }
        /// Ended, or a zombie its new parent has not reaped yet: the number
        /// counts only while its start is the one observed. Only a confirmed
        /// absence is gone.
        fn descendant_gone(
            manager: &LinuxHeldProcessManager,
            pid: u32,
            start: &orch_core::process::ProcessStart,
        ) -> bool {
            Probe {
                fails: false,
                stat: None,
                manager,
            }
            .process_state(pid, start)
                == Seen::Gone
        }
        impl Seal {
            /// What is still unconfirmed, as a cleanup owes it: whether the
            /// work is idle, the children whose definitive proof is not
            /// published, the owned descendants still alive, and a detached
            /// launch that is still unaccounted for. The launch is read last,
            /// after the proofs.
            fn unconfirmed(
                &self,
            ) -> (
                bool,
                Vec<orch_core::process::ProcessIdentity>,
                Vec<u32>,
                Option<String>,
            ) {
                let idle = self.work.is_idle();
                let unproved = self.faults.unproved();
                let alive = self.descendants_alive();
                let launch = if unproved.is_empty() {
                    self.launch_unaccounted()
                } else {
                    None
                };
                // Each armed attempt's own record is read beside the marker:
                // it is what says a launch that never handed a child back has
                // been reaped.
                let launch = launch.or_else(|| self.attempts_unaccounted());
                (idle, unproved, alive, launch)
            }
            fn confirmed(&self) -> bool {
                let (idle, unproved, alive, launch) = self.unconfirmed();
                // An armed launch cannot be read as absent while a child that
                // could still make it has no proof.
                idle && unproved.is_empty() && alive.is_empty() && launch.is_none()
            }
            /// What the unwind owes before the scratch root may go: every
            /// barrier released, the stop marker written for an owned or armed
            /// descendant, the work sealed, then within `bound` every original
            /// child proved reaped with its admission returned and every
            /// descendant accounted for. Otherwise the root is retained and
            /// named, whatever the retention's own rename does.
            fn teardown(
                &self,
                bound: Duration,
                retain: impl FnOnce() -> String,
            ) -> std::result::Result<(), String> {
                self.faults.resume_reap();
                let owes_stop = self.armed.load(std::sync::atomic::Ordering::SeqCst)
                    || !self
                        .descendants
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_empty();
                if owes_stop
                    && !self
                        .stop_marker_fails
                        .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = std::fs::write(self.root.join(DESCENDANT_STOP), b"");
                }
                self.work.seal();
                let end = std::time::Instant::now() + bound;
                while !self.confirmed() && std::time::Instant::now() < end {
                    std::thread::sleep(Duration::from_millis(5));
                }
                if self.confirmed() {
                    self.decide(Disposition::Confirmed);
                    return Ok(());
                }
                let (idle, unproved, alive, launch) = self.unconfirmed();
                let kept = retain();
                let path = self
                    .kept
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                    .unwrap_or_else(|| self.root.clone());
                self.decide(Disposition::Retained {
                    path,
                    reason: format!(
                        "admission idle {idle}, children without proof {unproved:?}, detached \
                         descendants alive {alive:?}, detached launch {launch:?}"
                    ),
                });
                Err(format!(
                    "original-child cleanup unresolved within {bound:?}: admission idle {idle}, \
                     children without proof {unproved:?}, detached descendants alive {alive:?}, \
                     detached launch {launch:?}; {kept}"
                ))
            }
            /// Write the final check's outcome where every owner of the
            /// fixture's directories reads it, with what the janitor needs to
            /// check a retention again later.
            fn decide(&self, outcome: Disposition) {
                let Some(owner) = &self.owned_root else {
                    return;
                };
                let gate = owner.lock().unwrap_or_else(|e| e.into_inner()).gate();
                // The evidence is kept for every outcome, so that a removal that
                // fails after a confirmation can be checked again.
                *gate.evidence.lock().unwrap_or_else(|e| e.into_inner()) = Some(Evidence {
                    work: self.work.clone(),
                    faults: self.faults.clone(),
                    manager: self.manager.clone(),
                    descendants: self
                        .descendants
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone(),
                    armed: self.armed.load(std::sync::atomic::Ordering::SeqCst),
                    attempts: self
                        .attempts
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone(),
                });
                *gate.observed.lock().unwrap_or_else(|e| e.into_inner()) = Some(match &outcome {
                    Disposition::Retained { path, .. } => path.clone(),
                    Disposition::Confirmed => self.root.clone(),
                });
                gate.set(outcome);
            }
        }
        impl Drop for Seal {
            fn drop(&mut self) {
                if let Err(message) = self.teardown(self.bound, || {
                    self.persist_root(|from, to| {
                        if self.rename_fails.load(std::sync::atomic::Ordering::SeqCst) {
                            Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                        } else {
                            std::fs::rename(from, to)
                        }
                    })
                }) {
                    if let Some(report) = &self.report {
                        *report.lock().unwrap_or_else(|e| e.into_inner()) = Some(message.clone());
                    }
                    if std::thread::panicking()
                        || self
                            .retention_expected
                            .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        eprintln!("{message}");
                    } else {
                        panic!("{message}");
                    }
                }
            }
        }
        pub(crate) fn real(
            root: &std::path::Path,
        ) -> (
            Arc<LinuxHeldProcessManager>,
            Arc<orch_infra::process::gate::SpawnWork>,
            Seal,
        ) {
            real_returning(root, None)
        }
        /// [`real`] with a shorter bound on how long a consuming abort waits.
        pub(crate) fn real_returning(
            root: &std::path::Path,
            reap_return: Option<Duration>,
        ) -> (
            Arc<LinuxHeldProcessManager>,
            Arc<orch_infra::process::gate::SpawnWork>,
            Seal,
        ) {
            real_bounded(root, reap_return, None)
        }
        /// [`real_returning`] with a shorter bound on how long a native launch
        /// may take to answer its caller.
        pub(crate) fn real_bounded(
            root: &std::path::Path,
            reap_return: Option<Duration>,
            launch: Option<Duration>,
        ) -> (
            Arc<LinuxHeldProcessManager>,
            Arc<orch_infra::process::gate::SpawnWork>,
            Seal,
        ) {
            use std::os::unix::fs::PermissionsExt;
            // Synthetic bash alias receives the actual shell adapter's argv;
            // no login profile or real AI executable is consulted.
            let alias = root.join("bash");
            std::fs::write(&alias, b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").unwrap();
            std::fs::set_permissions(&alias, std::fs::Permissions::from_mode(0o700)).unwrap();
            let work = Arc::new(orch_infra::process::gate::SpawnWork::default());
            let environment = orch_infra::process::EnvSnapshot {
                base: vec![
                    ("PATH".into(), root.as_os_str().into()),
                    ("HOME".into(), root.as_os_str().into()),
                ],
                forced: Vec::new(),
            };
            let manager = LinuxHeldProcessManager::new(
                &crate::container::held_image::shared(),
                Some(environment),
                work.clone(),
                2,
            )
            .unwrap();
            let manager = match reap_return {
                Some(bound) => manager.with_reap_return(bound),
                None => manager,
            };
            let manager = Arc::new(match launch {
                Some(bound) => manager.with_launch_bound(bound),
                None => manager,
            });
            let faults = manager.reap_faults();
            let seal = Seal {
                work: work.clone(),
                faults,
                manager: manager.clone(),
                root: root.to_owned(),
                descendants: Mutex::new(Vec::new()),
                armed: std::sync::atomic::AtomicBool::new(false),
                owned_root: None,
                bound: TEARDOWN,
                observation_fails: std::sync::atomic::AtomicBool::new(false),
                report: None,
                attempts: Mutex::new(Vec::new()),
                retention_expected: std::sync::atomic::AtomicBool::new(false),
                stop_marker_fails: std::sync::atomic::AtomicBool::new(false),
                rename_fails: std::sync::atomic::AtomicBool::new(false),
                stat_override: Mutex::new(None),
                kept: Mutex::new(None),
            };
            (manager, work, seal)
        }

        #[tokio::test]
        async fn real_parent_rendezvous_holds_then_delivers_the_same_child_output_and_exit() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let ordinary: Arc<dyn ProcessManager> =
                Arc::new(orch_infra::process::SystemProcessManager);
            let factory = factory_for(ordinary, manager.clone(), 1);
            let mut input = params(root.path());
            input.config.command = Some("printf committed > marker; printf actual-output".into());
            let prepared = factory
                .start("shell", input, NoopSpawnAdmission.reserve().await)
                .unwrap()
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            let identity = prepared.child().identity().clone();
            assert!(!root.path().join("marker").exists());
            let delivery = tokio::time::timeout(Duration::from_secs(5), prepared.release())
                .await
                .unwrap()
                .unwrap();
            let handle = delivery.accept();
            assert_eq!(handle.pid, identity.pid);
            let events: Vec<_> =
                tokio::time::timeout(Duration::from_secs(5), handle.events.collect())
                    .await
                    .unwrap();
            assert!(
                events
                    .iter()
                    .any(|event| format!("{event:?}").contains("actual-output"))
            );
            tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
                .await
                .unwrap();
            assert!(manager.observe(identity.pid).unwrap().is_none());
            assert_eq!(
                std::fs::read(root.path().join("marker")).unwrap(),
                b"committed"
            );
        }

        #[tokio::test]
        async fn real_parent_abort_cancel_drop_and_parked_budget_keep_independent_reap_capacity() {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut pending = factory
                .start(
                    "shell",
                    params(root.path()),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap();
            let request = pending.request().await.unwrap();
            assert_eq!(factory.workers.available_permits(), 0);
            let other = manager
                .spawn_held(
                    NoopSpawnAdmission.reserve().await,
                    HeldSpawn {
                        command: "/bin/true",
                        args: &[],
                        entry: HeldEntry::SharedRoot(root.path()),
                        env: Default::default(),
                        stdin: Default::default(),
                        inherit_env: Default::default(),
                    },
                )
                .await
                .unwrap();
            other.abort().await.unwrap();
            drop(request);
            let _ = pending.worker.take().unwrap().await.unwrap();
            drop(pending);
            assert_eq!(factory.workers.available_permits(), 1);
            for mode in [
                "abort",
                "drop",
                "cancel",
                "delivery",
                "cancel_after",
                "shutdown",
            ] {
                let mut input = params(root.path());
                input.config.command = Some("exec /bin/sleep 20".into());
                let cancel = input.cancel.clone();
                let prepared = factory
                    .start("shell", input, NoopSpawnAdmission.reserve().await)
                    .unwrap()
                    .hold(HeldEntry::SharedRoot(root.path()))
                    .await
                    .unwrap();
                let identity = prepared.child().identity().clone();
                match mode {
                    "abort" => prepared.abort().await.unwrap(),
                    "drop" => drop(prepared),
                    "cancel" => {
                        cancel.cancel();
                        assert!(prepared.release().await.is_err());
                    }
                    "delivery" => {
                        let delivery = prepared.release().await.unwrap();
                        drop(delivery);
                    }
                    "cancel_after" => {
                        let delivery = prepared.release().await.unwrap();
                        cancel.cancel();
                        let handle = delivery.accept();
                        drop(handle);
                    }
                    "shutdown" => {
                        work.seal();
                        assert!(prepared.release().await.is_err());
                    }
                    _ => unreachable!(),
                }
                tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
                    .await
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(3), async {
                    while factory.workers.available_permits() != 1 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert!(manager.observe(identity.pid).unwrap().is_none());
            }
            assert!(
                factory
                    .start(
                        "shell",
                        params(root.path()),
                        NoopSpawnAdmission.reserve().await
                    )
                    .is_err()
            );
        }
        struct StartupStall {
            observed: Arc<Mutex<Option<(u32, String)>>>,
        }
        impl orch_core::process::SpawnReservation for StartupStall {
            fn enter(self: Box<Self>) -> Box<dyn orch_core::process::SpawnScope> {
                Box::new(StartupScope {
                    observed: self.observed,
                })
            }
        }
        struct StartupScope {
            observed: Arc<Mutex<Option<(u32, String)>>>,
        }
        impl orch_core::process::SpawnScope for StartupScope {}
        impl Drop for StartupScope {
            fn drop(&mut self) {
                // The real producer leaves this thread-affine spawn scope
                // after spawn and before HELLO. Stall only its native worker.
                let children = std::fs::read_to_string("/proc/thread-self/children").unwrap();
                let pid: u32 = children.split_whitespace().next().unwrap().parse().unwrap();
                let ready = std::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let state =
                        std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
                    let started = std::fs::read_dir(format!("/proc/{pid}/task"))
                        .map(|tasks| tasks.count() >= 2)
                        .unwrap_or(false);
                    if state
                        .rsplit_once(") ")
                        .is_some_and(|(_, tail)| tail.starts_with("Z "))
                        || started
                        || std::time::Instant::now() >= ready
                    {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                let expired = std::time::Instant::now() + Duration::from_secs(2);
                let stat = loop {
                    let state =
                        std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
                    if state
                        .rsplit_once(") ")
                        .is_some_and(|(_, tail)| tail.starts_with("Z "))
                        || std::time::Instant::now() >= expired
                    {
                        break state;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                };
                *self.observed.lock().unwrap() = Some((pid, stat));
            }
        }
        #[tokio::test]
        async fn stalled_actual_hello_refuses_bridge_without_launch_and_definitively_reaps_and_returns_both_budgets()
         {
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let observed = Arc::new(Mutex::new(None));
            let mut input = params(root.path());
            input.config.command = Some("printf unauthorized > marker".into());
            let pending = factory
                .start(
                    "shell",
                    input,
                    Box::new(StartupStall {
                        observed: observed.clone(),
                    }),
                )
                .unwrap();
            assert!(
                tokio::time::timeout(
                    Duration::from_secs(10),
                    pending.hold(HeldEntry::SharedRoot(root.path()))
                )
                .await
                .unwrap()
                .is_err()
            );
            let (pid, stat) = observed.lock().unwrap().clone().unwrap();
            let fields = stat
                .rsplit_once(") ")
                .unwrap()
                .1
                .split_whitespace()
                .collect::<Vec<_>>();
            assert_eq!(fields[0], "Z");
            assert_eq!(fields[49].parse::<u32>().unwrap(), 22 << 8);
            // Z/22 above distinguishes child exit before HELLO from definitive
            // reap below. No READY existed, so no LAUNCH could be transmitted.
            assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
            assert!(manager.observe(pid).unwrap().is_none());
            assert!(work.is_idle());
            assert!(!root.path().join("marker").exists());
            tokio::time::timeout(Duration::from_secs(3), async {
                while factory.workers.available_permits() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            // Returned producer capacity also permits a subsequent timely HELLO.
            let prepared = factory
                .start(
                    "shell",
                    params(root.path()),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap()
                .hold(HeldEntry::SharedRoot(root.path()))
                .await
                .unwrap();
            prepared.abort().await.unwrap();
            assert!(work.is_idle());
        }
        #[tokio::test]
        async fn overlapping_launches_deliver_in_reverse_order_without_cross_delivery() {
            let root = tempfile::tempdir().unwrap();
            let factory = factory(capture(), 2);
            let mut one = params(root.path());
            one.config.command = Some("one".into());
            let mut two = params(root.path());
            two.config.command = Some("two".into());
            let mut one = factory
                .start("shell", one, NoopSpawnAdmission.reserve().await)
                .unwrap();
            let mut two = factory
                .start("shell", two, NoopSpawnAdmission.reserve().await)
                .unwrap();
            let first = one.request().await.unwrap();
            let second = two.request().await.unwrap();
            assert_eq!(first.args.last().unwrap(), "one");
            assert_eq!(second.args.last().unwrap(), "two");
            let a = FakeProcessManager::new()
                .with_pid(9101)
                .with_stdout("first-only\n");
            let b = FakeProcessManager::new()
                .with_pid(9102)
                .with_stdout("second-only\n");
            second
                .reply
                .send(b.spawn(&second.command, &second.args, second.options))
                .unwrap();
            first
                .reply
                .send(a.spawn(&first.command, &first.args, first.options))
                .unwrap();
            let a = one.worker.take().unwrap().await.unwrap().unwrap();
            let b = two.worker.take().unwrap().await.unwrap().unwrap();
            assert_eq!(a.pid, 9101);
            assert_eq!(b.pid, 9102);
            let a: Vec<_> = a.events.collect().await;
            let b: Vec<_> = b.events.collect().await;
            assert!(format!("{a:?}").contains("first-only"));
            assert!(!format!("{a:?}").contains("second-only"));
            assert!(format!("{b:?}").contains("second-only"));
            assert!(!format!("{b:?}").contains("first-only"));
            assert_eq!(factory.workers.available_permits(), 2);
        }

        #[tokio::test]
        async fn second_spawn_on_same_rendezvous_is_refused_without_another_request() {
            let root = tempfile::tempdir().unwrap();
            let (sender, receiver) = oneshot::channel();
            let manager = Arc::new(Rendezvous {
                ordinary: Mutex::new(capture()),
                expected: root.path().into(),
                request: Mutex::new(Some(sender)),
                probe: None,
            });
            let path = root.path().to_owned();
            let worker = tokio::task::spawn_blocking(move || {
                drop(
                    manager
                        .spawn(
                            "first",
                            &[],
                            SpawnOptions {
                                cwd: path.clone(),
                                ..Default::default()
                            },
                        )
                        .unwrap(),
                );
                manager
                    .spawn(
                        "second",
                        &[],
                        SpawnOptions {
                            cwd: path,
                            ..Default::default()
                        },
                    )
                    .is_err()
            });
            let request = receiver.await.unwrap();
            assert_eq!(request.command, "first");
            request
                .reply
                .send(FakeProcessManager::new().spawn(
                    &request.command,
                    &request.args,
                    request.options,
                ))
                .unwrap();
            assert!(worker.await.unwrap());
        }
        #[tokio::test]
        async fn claude_prompt_file_stays_owned_through_parked_execute_and_returned_stream() {
            let root = tempfile::tempdir().unwrap();
            let ordinary = capture();
            let mut factory = factory(ordinary, 1);
            let prompts = root.path().join("prompts");
            std::fs::create_dir(&prompts).unwrap();
            std::fs::set_permissions(
                &prompts,
                std::os::unix::fs::PermissionsExt::from_mode(0o700),
            )
            .unwrap();
            factory.registries = AdapterRegistryFactory::new(
                Arc::new(FixedClock::new()),
                SpawnDomain::default(),
                Some(prompts.clone()),
            );
            let mut input = params(root.path());
            input.system_prompt = Some("private system prompt".into());
            let mut pending = factory
                .start("claude", input, NoopSpawnAdmission.reserve().await)
                .unwrap();
            let request = pending.request().await.unwrap();
            let index = request
                .args
                .iter()
                .position(|arg| arg == "--system-prompt-file")
                .unwrap();
            let file = PathBuf::from(&request.args[index + 1]);
            assert!(file.starts_with(&prompts));
            assert_eq!(
                std::fs::read_to_string(&file).unwrap(),
                "private system prompt"
            );
            request
                .reply
                .send(FakeProcessManager::new().spawn(
                    &request.command,
                    &request.args,
                    request.options,
                ))
                .unwrap();
            let handle = pending.worker.take().unwrap().await.unwrap().unwrap();
            assert!(file.exists());
            drop(handle.events);
            assert!(!file.exists());
        }
        #[tokio::test]
        async fn per_launch_registry_preserves_the_cursor_alias_selected_by_the_ordinary_probe() {
            struct MissingFirst(Arc<Capture>);
            #[async_trait]
            impl ProcessManager for MissingFirst {
                fn is_alive(&self, pid: u32) -> bool {
                    self.0.is_alive(pid)
                }
                fn kill(&self, pid: u32, signal: Signal) {
                    self.0.kill(pid, signal);
                }
                async fn kill_with_grace(&self, pid: u32, grace: Duration) {
                    self.0.kill_with_grace(pid, grace).await;
                }
                fn spawn(
                    &self,
                    command: &str,
                    args: &[String],
                    options: SpawnOptions,
                ) -> Result<SpawnedChild> {
                    if command == "cursor-agent" && args == ["--version"] {
                        return Err(Error::other("synthetic missing first alias"));
                    }
                    self.0.spawn(command, args, options)
                }
            }
            let root = tempfile::tempdir().unwrap();
            let calls = Arc::new(Capture {
                fake: FakeProcessManager::new().with_stdout("v1.2.3\n"),
                calls: Mutex::new(Vec::new()),
            });
            let ordinary: Arc<dyn ProcessManager> = Arc::new(MissingFirst(calls.clone()));
            let factory = factory(ordinary.clone(), 1);
            let registry = factory.registries.build(ordinary);
            let adapter = registry.require("cursor").unwrap();
            assert!(adapter.test().await.ok);
            let handle = adapter.execute(params(root.path())).unwrap();
            let _: Vec<_> = handle.events.collect().await;
            assert_eq!(calls.calls.lock().unwrap().last().unwrap().0, "agent");
            let mut pending = factory
                .start(
                    "cursor",
                    params(root.path()),
                    NoopSpawnAdmission.reserve().await,
                )
                .unwrap();
            let request = pending.request().await.unwrap();
            assert_eq!(
                request.command, "agent",
                "per-launch construction must preserve a successful ordinary fallback probe"
            );
            assert_ne!(request.args, ["--version"]);
            assert_eq!(calls.calls.lock().unwrap().len(), 2);
            request
                .reply
                .send(FakeProcessManager::new().spawn(
                    &request.command,
                    &request.args,
                    request.options,
                ))
                .unwrap();
            let handle = pending.worker.take().unwrap().await.unwrap().unwrap();
            let _: Vec<_> = handle.events.collect().await;
        }
    }
}

#[cfg(test)]
mod held_image_tests {
    use super::held_image::{place, publish, shared};
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::path::{Path, PathBuf};

    fn inode(path: &Path) -> (u64, u64) {
        let meta = std::fs::metadata(path).unwrap();
        (meta.dev(), meta.ino())
    }

    /// A stand-in for the built binary, group-writable as under a 002 umask.
    fn built(target: &Path, bytes: &[u8]) -> PathBuf {
        let path = target.join("orch");
        std::fs::write(&path, bytes).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o775)).unwrap();
        path
    }

    #[test]
    fn two_fixtures_resolve_to_the_one_shared_image() {
        let root = tempfile::tempdir().unwrap();
        let (first, second) = (root.path().join("first"), root.path().join("second"));
        place(&first);
        place(&second);
        assert_eq!([inode(&first), inode(&second)], [inode(&shared()); 2]);
    }

    #[test]
    fn placing_over_an_earlier_name_keeps_it_on_the_shared_image() {
        let root = tempfile::tempdir().unwrap();
        let name = root.path().join("held-image");
        place(&name);
        place(&name);
        assert_eq!(inode(&name), inode(&shared()));
    }

    #[test]
    fn a_group_writable_build_is_published_as_a_read_only_copy() {
        let target = tempfile::tempdir().unwrap();
        let source = built(target.path(), b"one");
        let image = publish(&source);
        let mode = |path: &Path| std::fs::metadata(path).unwrap().mode() & 0o7777;
        assert_eq!(
            (mode(&image), mode(&source), inode(&image) == inode(&source)),
            (0o500, 0o775, false)
        );
    }

    #[test]
    fn an_unchanged_build_is_not_copied_again() {
        let target = tempfile::tempdir().unwrap();
        let source = built(target.path(), b"one");
        let first = inode(&publish(&source));
        assert_eq!(inode(&publish(&source)), first);
    }

    #[test]
    fn a_rebuilt_binary_of_the_same_length_replaces_the_published_image() {
        let target = tempfile::tempdir().unwrap();
        let source = built(target.path(), b"one");
        publish(&source);
        let later = std::fs::metadata(&source).unwrap().modified().unwrap()
            + std::time::Duration::from_secs(1);
        built(target.path(), b"two");
        std::fs::File::open(&source)
            .unwrap()
            .set_modified(later)
            .unwrap();
        assert_eq!(std::fs::read(publish(&source)).unwrap(), b"two");
    }

    #[test]
    fn concurrent_first_publications_share_one_copy() {
        const PUBLISHERS: usize = 8;
        let target = tempfile::tempdir().unwrap();
        let source = built(target.path(), &vec![7; 4 << 20]);
        let start = std::sync::Barrier::new(PUBLISHERS);
        let seen: std::collections::BTreeSet<_> = std::thread::scope(|scope| {
            let publishers: Vec<_> = (0..PUBLISHERS)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        inode(&publish(&source))
                    })
                })
                .collect();
            publishers
                .into_iter()
                .map(|publisher| publisher.join().unwrap())
                .collect()
        });
        assert_eq!(seen.len(), 1, "{seen:?}");
    }

    #[test]
    #[should_panic(expected = "the held image directory must be private")]
    fn a_publication_directory_open_to_others_is_refused() {
        let target = tempfile::tempdir().unwrap();
        let source = built(target.path(), b"one");
        let directory = publish(&source).parent().unwrap().to_owned();
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o755)).unwrap();
        publish(&source);
    }
}
