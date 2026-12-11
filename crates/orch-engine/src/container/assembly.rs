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
}
