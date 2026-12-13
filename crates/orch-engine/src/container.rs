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
pub mod operation;
mod tracked;
#[cfg(target_os = "linux")]
pub use assembly::{
    NativeCompletion, NativeDispatch, NativeDispatchError, NativeFacade as NativePeerOwner,
    NativeJob, NativeRemoteDispatch, NativeRemoteError, NativeRemoteOutcome, NativeRuntime,
    NativeShutdown,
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
                    let sql = SqliteStorage::open(data, StorageOptions::default()).unwrap();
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
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    /// The elapsed observation and its sticky stop. Shared with the writer
    /// closures that must sample on the writer thread.
    struct Guard {
        elapsed: Mutex<orch_infra::clock::RestartElapsed>,
        /// Sticky: set by the first failed sample, never cleared. The elapsed
        /// guard is permanent for this lifetime, and this is the engine's
        /// readable record of that, since `StoreError` carries no such cause.
        /// Stored only while holding `publish`.
        stopped: Arc<AtomicBool>,
        /// Serializes the publication of `stopped` with the COMMIT of every
        /// request that armed the writer's commit fence: such a COMMIT either
        /// sees the latch and is refused, or finishes before it is published.
        publish: Arc<Mutex<()>>,
    }
    impl Guard {
        fn sample(&self) -> Result<(), Stopped> {
            let sampled = match self.elapsed.lock() {
                Ok(mut elapsed) => elapsed.sample().map(|_| ()).map_err(|_| ()),
                Err(_) => Err(()),
            };
            if sampled.is_err() {
                // Published under the commit fence, so no armed COMMIT is
                // between its latch read and its return when this stores.
                let first = {
                    let _publishing = self.publish.lock().unwrap_or_else(|e| e.into_inner());
                    !self.stopped.swap(true, Ordering::AcqRel)
                };
                if first {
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
            orch_infra::sqlite::SqliteStorage::arm_commit_fence(
                guard.publish.clone(),
                guard.stopped.clone(),
                refused,
            );
            Ok(value)
        }
    }

    /// The storage handed to one operation that must not publish after a stop:
    /// the Running publication and its release readback, a nonempty mail
    /// acknowledgement. Every `write` is one `ordered` step and is refused as
    /// `StaleEpoch`; `refused()` tells such a refusal from an independent
    /// failure. Reads and daemon-owned boundary writes are untouched. The finish owner and the ordinary Failed
    /// finish of a start never go through it (C-1). Build one per operation:
    /// its marker names that operation alone.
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
            // Only the start's boundary write that settles an unknown commit
            // is daemon-owned here. It changes no row, and ordering it would
            // turn an unknown commit into an unsettled one: it passes through.
            self.inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }

    pub(crate) struct Authority {
        storage: Arc<dyn Storage>,
        caller: Caller,
        pub(crate) session: RestartSession,
        guard: Arc<Guard>,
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
                guard: Arc::new(Guard {
                    elapsed: Mutex::new(elapsed),
                    stopped: Arc::new(AtomicBool::new(false)),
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
            if self.stopped() {
                return Err(RenewError::Stopped);
            }
            let refused = Arc::new(AtomicBool::new(false));
            let settled = storage
                .transaction(
                    caller,
                    Lane::Entities,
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
        pub(crate) async fn renew_checked(
            &self,
            lease: Lease,
            evidence: ExecutionIdentity,
            now_ms: i64,
        ) -> Result<Lease, RenewError> {
            let session = self.session.clone();
            self.fenced(self.storage.as_ref(), self.caller.clone(), move |unit| {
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
                unit.renew_restart_binding(&session, &current, &evidence, now_ms)
            })
            .await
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
    use orch_core::adapter::{ExecuteHandle, ExecuteParams};
    use orch_core::error::{Error, Result};
    use orch_core::process::{
        HeldChild, HeldEntry, HeldProcessManager, HeldSpawn, ProcessManager, Signal, SpawnOptions,
        SpawnReservation, SpawnedChild,
    };
    use orch_infra::adapters::registry::AdapterRegistryFactory;
    use orch_infra::process::held::{LinuxHeldProcessManager, ReleasedChildGuard};
    use tokio::sync::{Semaphore, oneshot};
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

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
            let sender = self
                .request
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .ok_or_else(|| Error::other("held adapter requested a second spawn"))?;
            if options.cwd != self.expected {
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
            response
                .blocking_recv()
                .map_err(|_| Error::other("held coordinator gone"))?
        }
    }

    /// One bounded execute worker per launch. No storage callback or coordinator
    /// needs a worker permit, and every adapter still constructs its own command.
    /// Supply the same registry factory used for ordinary preparation and probes;
    /// only execute receives the private rendezvous manager.
    pub(crate) fn request_hash(body: &[u8]) -> String {
        orch_infra::blob::BlobHash::of(body).to_string()
    }

    pub(crate) struct Factory {
        ordinary: Arc<dyn ProcessManager>,
        registries: AdapterRegistryFactory,
        workers: Arc<Semaphore>,
        manager: Arc<LinuxHeldProcessManager>,
    }
    impl Factory {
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
            })
        }
        pub(crate) fn start(
            &self,
            kind: &str,
            params: ExecuteParams,
            mut admission: Box<dyn SpawnReservation>,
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
            let manager = Arc::new(Rendezvous {
                ordinary: Mutex::new(self.ordinary.clone()),
                expected: params.workspace.clone(),
                request: Mutex::new(Some(sender)),
            });
            let registry = self.registries.build(manager.clone());
            let adapter = registry.require(kind)?.clone();
            let cancel = params.cancel.clone();
            let context = tokio::runtime::Handle::current();
            let worker = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let _context = context.enter();
                // Keep the complete registry alive through execute, including
                // adapter-owned prompt files and the one-shot request sender.
                let _registry = registry;
                adapter.execute(params).map_err(Error::from)
            });
            Ok(Pending {
                request,
                worker: Some(worker),
                admission: Some(admission),
                cancel,
                manager: self.manager.clone(),
                rendezvous: manager,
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
    }
    impl Pending {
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
                    Err(_)=>match self.worker.take().ok_or_else(||Error::other("execute worker unavailable"))?.await.map_err(|_|Error::other("execute worker panicked"))? {
                        Err(error)=>Err(error),
                        Ok(_)=>Err(Error::other("adapter finished without a launch request")),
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
        pub(crate) async fn hold(mut self, entry: HeldEntry<'_>) -> Result<Prepared> {
            let manager = self.manager.clone();
            let request = self.request().await?;
            let options = request.options;
            let admission = self
                .admission
                .take()
                .ok_or_else(|| Error::other("held admission unavailable"))?;
            let held = tokio::select! {
                biased;
                _=self.cancel.cancelled()=>return Err(Error::other("held execute cancelled")),
                held=manager.spawn_held(admission,HeldSpawn { command:&request.command,args:&request.args,entry,env:options.env,stdin:options.stdin,inherit_env:options.inherit_env })=>held?,
            };
            let supervisor = manager.supervisor_for(held.identity())?;
            *self
                .rendezvous
                .ordinary
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = supervisor;
            Ok(Prepared {
                held: Some(held),
                reply: Some(request.reply),
                worker: self.worker.take(),
                cancel: self.cancel.clone(),
                manager,
            })
        }
    }

    pub(crate) struct Prepared {
        held: Option<HeldChild>,
        reply: Option<oneshot::Sender<Result<SpawnedChild>>>,
        worker: Option<JoinHandle<Result<ExecuteHandle>>>,
        cancel: CancellationToken,
        manager: Arc<LinuxHeldProcessManager>,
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
                let _ = worker.await;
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
                    let stopped = cleanup.abort();
                    let stdout = async {
                        if let Some(mut reader) = child.stdout.take() {
                            let _ = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await;
                        }
                    };
                    let stderr = async {
                        if let Some(mut reader) = child.stderr.take() {
                            let _ = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await;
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
                let _ = worker.await;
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
        pub(crate) fn original_exit(&self) -> Option<orch_core::process::ExitOutcome> {
            self.exit.try_get()
        }
        pub(crate) async fn wait_original_exit(&self) -> orch_core::process::ExitOutcome {
            self.exit.wait().await
        }
        /// EOF of an adapter stream alone is not proof of process exit. Keep
        /// native ownership until its definitive reap, even for a failed stream.
        pub(crate) async fn reap(self) -> Result<()> {
            self.cleanup.abort().await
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
                    &image(),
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
            };
            assert!(
                manager
                    .spawn("no-command", &[], SpawnOptions::default())
                    .is_err()
            );
            assert!(receiver.await.is_err());
            assert!(fake.calls.lock().unwrap().is_empty());
        }
        fn image() -> tempfile::TempPath {
            use std::os::unix::fs::PermissionsExt;
            let binary = std::env::current_exe()
                .unwrap()
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .join("orch");
            assert!(
                binary.is_file(),
                "build actual bootstrap with cargo build -p orch-cli --bin orch"
            );
            let copy = tempfile::NamedTempFile::new().unwrap();
            std::fs::copy(binary, copy.path()).unwrap();
            std::fs::set_permissions(copy.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            copy.into_temp_path()
        }
        pub(crate) struct Seal(Arc<orch_infra::process::gate::SpawnWork>);
        impl Drop for Seal {
            fn drop(&mut self) {
                self.0.seal();
                let end = std::time::Instant::now() + Duration::from_secs(2);
                while !self.0.is_idle() && std::time::Instant::now() < end {
                    std::thread::sleep(Duration::from_millis(5));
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
            let manager = Arc::new(
                LinuxHeldProcessManager::new(&image(), Some(environment), work.clone(), 2).unwrap(),
            );
            (manager, work.clone(), Seal(work))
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
