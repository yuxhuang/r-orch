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

pub mod commit;
pub(crate) mod finish_spool;
pub mod operation;
mod tracked;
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
