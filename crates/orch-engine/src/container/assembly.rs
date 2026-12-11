//! Normal inactive SQLite assembly; never connected to file-daemon dispatch.

use std::{path::PathBuf, sync::Arc};

use orch_core::{
    adapter::AdapterRegistry,
    error::{Error, Result},
    process::ProcessManager,
    remote::{RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority},
    storage::ConfigStore,
    store::{Caller, Principal, Storage, leases::restart::PeerAuthority},
};
use orch_infra::{
    adapters::registry::AdapterRegistryFactory,
    data_dir::DataDir,
    process::{
        EnvSnapshot, SnapshotEnvProcessManager,
        gate::{SpawnDomain, SpawnWork, TrackedSpawnAdmission},
        held::LinuxHeldProcessManager,
    },
    sqlite::{SqliteStorage, StorageOptions},
    storage::{FileConfigStore, Paths},
};

use crate::orchestrator::lifecycle_v2::assembly::{Lifecycle, Report, TrustedNormalSource};

/// One inactive daemon owner. Its storage, authority, scratch and spool all
/// retain the same acquired data lock. Only explicit shutdown drains its work.
pub(crate) struct Inactive {
    pub(crate) lifecycle: Arc<Lifecycle>,
    pub(crate) storage: Arc<SqliteStorage>,
    pub(crate) peer: Arc<crate::peer_facade::runtime::PeerRuns>,
    pub(crate) facade: Arc<native_facade::NativeFacade>,
    adapters: Arc<AdapterRegistry>,
    caller: Caller,
    config: orch_domain::OrchestratorConfig,
    source: Arc<dyn ConfigStore>,
    scratch: Arc<super::RetryDiagnosticScratch>,
    work: Arc<SpawnWork>,
}

impl Inactive {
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

    pub(crate) async fn shutdown(&self) -> Report {
        self.work.seal();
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
        let mut report = self.lifecycle.shutdown().await;
        report.include_peer(peer);
        report.include_messages(messages);
        report.include_cleanup(cleanup);
        self.scratch.shutdown();
        self.work.wait_idle().await;
        report
    }
}

impl Drop for Inactive {
    /// The installed transport's hub holds the facade, which holds `peer`, so
    /// without this an owner dropped with no shutdown keeps its storage, and
    /// the data directory lock, until the process exits.
    fn drop(&mut self) {
        self.peer.abandon();
    }
}

/// What the native owner's shutdown settled, for whoever called it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeShutdown {
    /// Lifecycle jobs that completed with a result.
    pub completed: usize,
    /// Lifecycle, peer and message phases that ended in a typed failure.
    pub failed: usize,
    /// Prior leases whose recovery this owner could not settle.
    pub restart_remaining: usize,
}
pub use crate::orchestrator::lifecycle_v2::assembly::{
    Completion as NativeCompletion, Error as NativeDispatchError, Job as NativeJob,
    Request as NativeDispatch,
};
pub use native_facade::NativeFacade;

/// The inactive native runtime as one shared owner. It is kept separate from
/// [`FullEngine`](super::FullEngine) and its active file orchestrator: nothing
/// here binds a socket, starts a link or calls file-daemon dispatch. A peer
/// transport, if any, is prepared by the caller from [`Self::owner`] and is
/// shut down before this owner.
pub struct NativeRuntime(Arc<Inactive>);

impl NativeRuntime {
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
        build(project_root, data, caller, image, environment, seams)
            .await
            .map(|inner| Self(Arc::new(inner)))
    }

    /// The one owner arc that supplies both peer ports to the transport.
    pub fn owner(&self) -> Arc<native_facade::NativeFacade> {
        self.0.facade.clone()
    }

    /// Hand the reserved peer issuer to the transport, once, before it starts.
    pub fn take_issuer(&self) -> Result<Box<dyn PeerAuthority>> {
        self.0
            .peer
            .take_issuer()
            .map_err(|e| Error::other(e.to_string()))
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
        self.0
            .peer
            .install(bridge, authority, recovered)
            .map_err(|e| Error::other(e.to_string()))
    }

    /// Dispatch through the same stored-entity selection, claim, held launch
    /// and finish path the native owner retains. Caller loss drops only the
    /// response; shutdown still drains the admitted job.
    pub async fn dispatch(
        &self,
        request: NativeDispatch,
    ) -> std::result::Result<NativeJob, NativeDispatchError> {
        self.0.lifecycle.dispatch(request).await
    }

    /// Ask the retained lifecycle to cancel a task. It continues to own reap
    /// and fenced settlement; the boolean reports acceptance, not closure.
    pub async fn cancel(&self, task: &str) -> bool {
        self.0.lifecycle.cancel(task).await
    }

    /// Stop admission and drain every owner-held phase. Call it only after the
    /// transport has shut down.
    pub async fn shutdown(&self) -> NativeShutdown {
        let report = self.0.shutdown().await;
        NativeShutdown {
            completed: report.completed(),
            failed: report.failed(),
            restart_remaining: report.restart_remaining(),
        }
    }
}

fn store_error(error: orch_core::store::StoreError) -> Error {
    Error::other(error.to_string())
}

/// Normal compiled construction, kept separate from FullEngine and its active
/// file orchestrator. The caller already holds the exact exclusive DataDir.
/// An installed absolute bootstrap image is mandatory; no PATH discovery.
pub(crate) async fn build(
    project_root: PathBuf,
    data: Arc<DataDir>,
    caller: Caller,
    image: PathBuf,
    environment: EnvSnapshot,
    seams: super::EngineSeams,
) -> Result<Inactive> {
    if !matches!(caller.principal, Principal::Owner { .. }) {
        return Err(Error::invalid_arguments(
            "inactive runtime requires owner authority",
        ));
    }
    let paths = Paths::new(&project_root);
    paths.require_init().await?;
    let source: Arc<dyn ConfigStore> = Arc::new(FileConfigStore::new(paths.clone()));
    let config = source.read().await?;
    let capacity = config.scheduling.max_concurrent_agents;
    if capacity == 0 {
        return Err(Error::invalid_arguments(
            "inactive runtime requires positive capacity",
        ));
    }
    let domain = SpawnDomain::default();
    let work = Arc::new(SpawnWork::default());
    let process: Arc<dyn ProcessManager> =
        Arc::new(SnapshotEnvProcessManager::new(environment.clone()).with_spawn_work(work.clone()));
    let held = Arc::new(LinuxHeldProcessManager::new(
        &image,
        Some(environment),
        work.clone(),
        capacity,
    )?);
    let registries = AdapterRegistryFactory::new(
        seams.clock.clone(),
        domain.clone(),
        seams.claude_prompt_directory,
    );
    let adapters = Arc::new(registries.build(process.clone()));
    let factory = Arc::new(super::held_launch::Factory::new(
        process.clone(),
        registries,
        held.clone(),
        capacity,
    )?);
    let workspace = Arc::new(
        orch_infra::workspace::GitWorkspaceManager::new(project_root, paths.root(), process)
            .with_spawn_domain(domain.clone()),
    );
    let scratch = super::RetryDiagnosticScratch::new(data.clone())
        .await
        .map_err(|e| Error::other(e.to_string()))?;
    let spool = super::finish_spool::open(data.clone())
        .await
        .map_err(|e| Error::other(format!("finish spool: {e:?}")))?;
    let storage = Arc::new(
        SqliteStorage::open(
            data.clone(),
            StorageOptions {
                clock: seams.clock.clone(),
                ..Default::default()
            },
        )
        .map_err(|e| Error::other(e.to_string()))?,
    );
    let authority = Arc::new(
        super::restart_authority::Authority::begin(storage.clone(), caller.clone())
            .await
            .map_err(store_error)?,
    );
    let events = Arc::new(crate::events::EventBus::new());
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
    let lifecycle = Arc::new(
        Lifecycle::assemble(
            storage.clone(),
            caller.clone(),
            scratch.clone(),
            held,
            factory,
            Arc::new(TrackedSpawnAdmission::new(domain, work.clone())),
            workspace,
            config.clone(),
            Arc::new(TrustedNormalSource {
                config: source.clone(),
            }),
            seams.clock,
            seams.ids,
            events.clone(),
            spool,
            authority.clone(),
            Some(Arc::downgrade(&inbound)),
        )
        .await?,
    );
    inbound.bind(lifecycle.clone());
    let peer = Arc::new(
        crate::peer_facade::runtime::PeerRuns::new(
            caller.clone(),
            authority,
            storage.install_peer_authority(&data).map_err(store_error)?,
        )
        .await
        .map_err(|e| Error::other(e.to_string()))?,
    );
    let facade = Arc::new(native_facade::NativeFacade::new(
        storage.clone(),
        caller.clone(),
        peer.clone(),
        orch_infra::storage::remote::FileRemoteStore::new(paths),
        config
            .peer
            .name
            .clone()
            .unwrap_or_else(|| config.project.name.clone()),
        clock,
        events,
        inbound,
    ));
    Ok(Inactive {
        facade,
        peer,
        lifecycle,
        storage,
        adapters,
        caller,
        config,
        source,
        scratch,
        work,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt};
    use orch_domain::{AgentStatus, TaskStatus, WorkspaceMode};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use std::{path::PathBuf, sync::Arc};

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
    async fn reacquire(path: &std::path::Path) -> Arc<DataDir> {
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
        use std::os::unix::fs::PermissionsExt;
        let source = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("orch");
        let image = root.join("held-image");
        std::fs::copy(source, &image).unwrap();
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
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
    async fn normal_assembly_owns_native_finish_replay_and_shutdown() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let path = root.path().join("data");
        let data = Arc::new(DataDir::acquire(&path, &holder()).unwrap());
        let engine = build(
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

    async fn normal_deadlines() {
        for (case, command, timeout, stall, expected, message) in [
            (
                "timeout",
                "for i in $(/usr/bin/seq 1 100); do printf 'active\\n'; /usr/bin/sleep 0.03; done",
                400,
                2000,
                orch_domain::RunStatus::TimedOut,
                Some("Agent execution timed out"),
            ),
            (
                "stall",
                "printf started > deadline-started; /usr/bin/sleep 4",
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
                "printf started > deadline-started; /usr/bin/sleep 4",
                400,
                2000,
                orch_domain::RunStatus::TimedOut,
                Some("Agent execution timed out"),
            ),
            (
                "override",
                "printf started > deadline-started; /usr/bin/sleep 4",
                10000,
                10000,
                orch_domain::RunStatus::TimedOut,
                Some("Agent execution timed out"),
            ),
            (
                "cancel",
                "printf started > deadline-started; /usr/bin/sleep 4",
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
            let engine = build(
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
                tokio::time::timeout(std::time::Duration::from_secs(8), async {
                    while !root.path().join("deadline-started").exists() {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                assert!(engine.lifecycle.cancel("tsk_asm0001").await);
            }
            let response =
                match tokio::time::timeout(std::time::Duration::from_secs(8), job.wait()).await {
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
        let engine = build(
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
    async fn normal_assembly_refuses_non_owner_and_invalid_capacity() {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let mut denied = caller();
        denied.principal = Principal::Worker {
            identity: "worker".into(),
        };
        assert!(
            build(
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
        std::fs::write(
            root.path().join(".orchestry/config.yml"),
            "scheduling:\n  max_concurrent_agents: 0\n",
        )
        .unwrap();
        assert!(
            build(
                root.path().into(),
                data,
                caller(),
                image(root.path()),
                environment(root.path()),
                seams(root.path())
            )
            .await
            .is_err()
        );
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
        let engine = build(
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

    #[tokio::test]
    async fn normal_assembly_blocks_prior_lease_without_forged_recovery() {
        use orch_core::store::leases::{ClaimOutcome, NewLease};
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let engine = build(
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
        let engine = build(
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
        let engine = build(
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
        let result = engine
            .lifecycle
            .dispatch(request("config-refusal"))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(result.failed(), "{result:?}");
        assert!(!root.path().join("forbidden-marker").exists());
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
        assert_eq!(engine.shutdown().await.failed(), 1);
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
        let engine = build(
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
}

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
        ack_unavailable: std::sync::atomic::AtomicBool,
        calls: Mutex<Vec<&'static str>>,
        events: Mutex<Option<tokio::sync::mpsc::UnboundedSender<RemoteRunEvent>>>,
        storage: Arc<orch_infra::sqlite::SqliteStorage>,
        issuer: Box<dyn PeerAuthority>,
        link: Mutex<Option<Box<dyn PeerLink>>>,
        gate: std::sync::atomic::AtomicBool,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }
    #[async_trait]
    impl RemoteExecutionAuthority for Transport {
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
        let transport = Arc::new(Transport {
            terminal: Mutex::new(RemoteOutcome::Cancelled {
                reason: "challenged response".into(),
            }),
            missing_original: Default::default(),
            ack_unavailable: Default::default(),
            calls: Mutex::new(vec![]),
            events: Mutex::new(None),
            storage: storage.clone(),
            issuer,
            link: Mutex::new(None),
            gate: Default::default(),
            entered: Default::default(),
            release: Default::default(),
        });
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
            runs.submit(reservation.clone(), request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .is_err()
        );
        assert!(transport.calls.lock().unwrap().is_empty());
        assert!(
            matches!(transport.storage.read(caller()).await.unwrap().read_peer_discovery().await.unwrap().as_slice(), [PeerDiscovery::Uncertain(r)] if r == &reservation)
        );
        assert!(matches!(
            runs.submit(reservation, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Existing)
        ));
        assert!(transport.calls.lock().unwrap().is_empty());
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
        drop(runs.submit(r.clone(), request()).unwrap());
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
        assert_eq!(*transport.calls.lock().unwrap(), ["submit"]);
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
        assert!(runs.submit(r, request()).is_err());
    }
    #[tokio::test]
    async fn unknown_never_finishes_and_known_close_precedes_idempotent_ack() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        assert!(matches!(
            runs.submit(r.clone(), request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Submitted)
        ));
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
        assert_eq!(*transport.calls.lock().unwrap(), ["submit"]);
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
        assert_eq!(*transport.calls.lock().unwrap(), ["submit"]);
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
        assert_eq!(*transport.calls.lock().unwrap(), ["submit", "ack", "ack"]);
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
                runs.submit(r.clone(), request())
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .as_ref(),
                Ok(Phase::Submitted)
            ));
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
                runs.submit(r.clone(), request())
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .as_ref(),
                Ok(Phase::Submitted)
            ));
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
            scheduling.retry_base_delay_ms = 57;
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
            runs.submit(r.clone(), request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Submitted)
        ));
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
        assert_eq!(*transport.calls.lock().unwrap(), ["submit"]);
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
            ["submit", "ack-unavailable"]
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
        runs.submit(r.clone(), request())
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref()
            .as_ref()
            .unwrap();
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
        assert_eq!(*transport.calls.lock().unwrap(), ["submit"]);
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
        assert_eq!(*transport.calls.lock().unwrap(), ["submit", "ack"]);
        runs.shutdown().await;
    }
    #[tokio::test]
    async fn original_binding_is_consumed_by_the_native_fenced_writer() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        runs.submit(r.clone(), request())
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
    async fn dropped_shutdown_keeps_admitted_binding_work_joinable() {
        let (_temp, runs, transport, _faults, r) = fixture().await;
        runs.submit(r.clone(), request())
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
        let engine = super::build(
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
        let transport = Arc::new(Transport {
            terminal: Mutex::new(RemoteOutcome::Cancelled {
                reason: "challenged response".into(),
            }),
            missing_original: Default::default(),
            ack_unavailable: Default::default(),
            calls: Mutex::new(vec![]),
            events: Mutex::new(None),
            storage: engine.storage.clone(),
            issuer,
            link: Mutex::new(None),
            gate: Default::default(),
            entered: Default::default(),
            release: Default::default(),
        });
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
            runs.submit(r.clone(), request())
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
            runs.submit(r, request())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Existing)
        ));
        assert!(transport.calls.lock().unwrap().is_empty());
        runs.shutdown().await;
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
        let engine = super::build(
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
    use crate::peer_facade::{
        PeerController, PeerFacade, PeerStartup, PeerWorker, PeerWorkerCleanup,
        PeerWorkerCleanupFailure, PeerWorkerReply, PeerWorkerRequest, runtime::PeerRuns,
    };
    use async_trait::async_trait;
    use orch_core::{
        clock::Clock,
        error::{Error, Result},
        store::{
            Caller, Entity, EntityKind, Filter, Lane, PageRequest, ReadSnapshot, Record, Storage,
            StorageExt, StoreError, UnitOfWork,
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
        Outbox(Vec<Message>),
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
        work: Mutex<Work>,
        drain: tokio::sync::Mutex<()>,
    }
    impl NativeFacade {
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
    fn writer_rows(
        unit: &dyn UnitOfWork,
        filter: Filter,
    ) -> std::result::Result<Vec<Record>, StoreError> {
        let mut request = PageRequest::default();
        let mut result = vec![];
        loop {
            let page = unit.list(&filter, &request)?;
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
            if let Some(row) = &record {
                if row.reservation.controller_id != controller_id {
                    return Err(Error::other("Peer reservation controller differs"));
                }
                if row.state == orch_core::store::leases::restart::PeerReservationState::Closed {
                    self.peer.evict(&row.reservation);
                }
            }
            Ok(record)
        }
        async fn remotes(&self) -> Result<Vec<RemoteConfig>> {
            self.metadata.list().await
        }
        async fn local_agents(&self) -> Result<Vec<Agent>> {
            let view = self
                .storage
                .read(self.caller.clone())
                .await
                .map_err(store_error)?;
            let agents = rows(view.as_ref(), Filter::Agents)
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
        ) -> Result<()> {
            self.metadata
                .publish_registered_status(expected, status)
                .await
                .map(|_| ())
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
            let alias = alias.to_owned();
            let storage = self.storage.clone();
            let caller = self.caller.clone();
            let now = self.clock.now_iso();
            match self
                .phase(async move {
                    storage
                        .transaction(caller, Lane::Entities, move |unit| {
                            let mut messages = vec![];
                            // Exhaust the snapshot before updating rows: message status can
                            // change page membership, and no cursor crosses a write.
                            for row in writer_rows(unit, Filter::Messages { recipient: None })? {
                                let Entity::Message(mut message) = row.entity else {
                                    return Err(StoreError::Unrepresentable);
                                };
                                if message.status != MessageStatus::Pending {
                                    continue;
                                }
                                if message.expires_at.as_ref().is_some_and(|at| at <= &now) {
                                    message.status = MessageStatus::Expired;
                                    unit.update(Entity::Message(message), row.revision)?;
                                } else if message
                                    .to_agent_id
                                    .as_deref()
                                    .and_then(|to| to.rsplit_once('@'))
                                    .is_some_and(|(_, dest)| dest == alias)
                                {
                                    messages.push(*message);
                                }
                            }
                            Ok(MessagePhase::Outbox(messages))
                        })
                        .await
                })
                .await?
            {
                MessagePhase::Outbox(messages) => Ok(messages),
                _ => unreachable!(),
            }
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
            self.phase(async move {
                storage
                    .transaction(caller, Lane::Entities, move |unit| {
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
                    })
                    .await
            })
            .await
            .map(|_| ())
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
                orch_infra::sqlite::test_support::open(data.clone(), StorageOptions::default())
                    .unwrap();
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
            let all = rows(view.as_ref(), Filter::Messages { recipient: None })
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
