//! Inactive routing from a connection's authenticated record to joined handlers.
//! Composition supplies the per-operation handle and daemon facts. This module
//! neither opens a runtime nor keeps one in a session.

use std::future::Future;
use std::ops::ControlFlow;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use orch_core::ids::IdGenerator;
use orch_core::store::attention::DiskSubject;
use orch_core::store::leases::Lease;
use orch_core::store::wal::WalBacklog;
use orch_core::store::{Caller, Page, PageRequest, ReadSnapshot, Record, StoreError, WriteWork};
use orch_domain::goal::GoalStatus;
use orch_domain::{OrchestratorEvent, Task};
use orch_engine::container::commit::{CommitAction, CommitChange, CommitStore, Membership};
use orch_engine::container::{
    LaunchError, LaunchKind, LaunchTicket, NativeEvents, OperationBoundary, Round, RoundResult,
};
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::events::EventBus;
use orch_engine::peer_facade::{
    PeerListenerSnapshot, RegistrationNote, RegistryEdit, RemoveAnswer,
};
use orch_engine::{CancelTask, NativeReadError, SnapshotWork, TaskCancelled};
use orch_infra::data_dir::staging::Staging;
use orch_infra::models::DiscoveryRuntime;
use orch_infra::process::gate::SpawnWork;
use orch_infra::sqlite::{
    ActiveClaim, AttachedWork, AttachmentRead, DatabaseRecords, DeletionExclusion, EventPrunePass,
    PublishedAttachments, SqliteStorage, VerifiedStatus, VerifyOptions, WriteAttempt,
};
use orch_infra::storage::global_config::FileGlobalConfigStore;
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::Part;
use orch_proto::ops::Request;
use orch_proto::ops::args::{DispatchSetArgs, TransferPurpose};
use orch_proto::ops::results::{DaemonStatus, DispatchState, DoctorReport, StopOutcome};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, mpsc, watch};

use super::db_query::reply::Encoding;
use super::joined_changes::staging::{StagingChanges, StagingReply};
use super::joined_changes::{self, AdmittedChange, agent_changes, context, controls, maintenance};
use super::joined_reads::bootstrap::AdmittedBootstrap;
use super::joined_reads::daemon_status::AdmittedDaemonStatus;
use super::joined_reads::diagnostics::AdmittedDoctor;
use super::joined_reads::logs::LogSource;
use super::joined_reads::status::AdmittedStatus;
use super::joined_reads::{AdmittedRead, native_error};
use super::read_catalog_reply;
use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject};
use crate::hub::Hub;
use crate::ops::Observations;
use crate::ops::protocol3::{Executed, change_reply};
use crate::ops::read_reply::ReadReply;
use crate::ops::state_projection::DaemonProcess;
use crate::session::request_context;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    Read,
    TeamPage,
    Events,
    Attachment,
    Status,
    Bootstrap,
    DaemonStatus,
    Doctor,
    EmbeddedCatalogue,
    GlobalRead,
    CatalogueRead,
    HostWrite,
    TemplateWrite,
    OrgDeploy,
    LogsFollow,
    RegistryRead,
    RegistryWrite,
    RemoteStatus,
    PeerAgentRead,
    Change(Change),
    /// Session scratch for attachments. It adds input, so it is not a read.
    Staging,
    SessionControl,
    DispatchSet,
    Dispatch,
    Stop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Context,
    Settings,
    Onboarding,
    TaskCreate,
    TaskEdit,
    TaskDefinitionTransfer,
    PeerTaskCreate,
    PeerTaskAssign,
    TaskCancel,
    Agent,
    AgentStop,
    AgentDefinitionTransfer,
    PeerAgentStop,
    Goal,
    GoalTransition,
    Message,
    PeerMessage,
    Team,
    ExpireContext,
    /// Writes of organization template files. They use no database.
    Template,
}

impl Route {
    /// Whether the route only reads: it changes no state and starts no work.
    fn is_read(self) -> bool {
        !matches!(
            self,
            Route::Change(_)
                | Route::Staging
                | Route::SessionControl
                | Route::DispatchSet
                | Route::Dispatch
                | Route::Stop
                | Route::HostWrite
                | Route::TemplateWrite
                | Route::OrgDeploy
                | Route::RegistryWrite
        )
    }

    /// These replies carry data from the project's SQLite snapshot.
    fn reads_project_snapshot(self) -> bool {
        matches!(
            self,
            Self::Read
                | Self::TeamPage
                | Self::Events
                | Self::Attachment
                | Self::Status
                | Self::Bootstrap
                | Self::DaemonStatus
                | Self::RemoteStatus
                | Self::PeerAgentRead
        )
    }

    /// Check cancellation before handing out a read or dispatch switch.
    fn checks_cancellation(self) -> bool {
        self == Route::DispatchSet || self.is_read()
    }
}

/// A failed joined read ran nothing. Whatever the 1.0 read handlers answer in
/// that case, or whatever a lost receipt or a failed host read maps to, the
/// reply keeps its code, text and hint and is `NotExecuted`.
fn read_not_executed(
    route: Route,
    reply: Result<ReadReply, ErrorBody>,
) -> Result<ReadReply, ErrorBody> {
    reply.map_err(|mut error| {
        if route.is_read() {
            error.execution = Execution::NotExecuted;
        }
        error
    })
}

// This match is deliberately exhaustive over the wire catalogue. Unsupported
// forms must be named here, including ones that currently use file state.
fn route(request: &Request) -> Result<Route, &'static str> {
    use Request as R;
    match request {
        R::AgentGet(args) if args.id.contains('@') => Ok(Route::PeerAgentRead),
        R::ContextGet(_)
        | R::ContextList(_)
        | R::TaskList(_)
        | R::TaskGet(_)
        | R::TaskDefinitionGet(_)
        | R::AgentList(_)
        | R::AgentGet(_)
        | R::AgentDefinitionGet(_)
        | R::GoalList(_)
        | R::GoalGet(_)
        | R::GoalTasks(_)
        | R::GoalProgress(_)
        | R::MessageList(_)
        | R::MessageInbox(_)
        | R::TeamGet(_)
        | R::TeamForAgent(_)
        | R::RunList(_)
        | R::RunGet(_)
        | R::RunHistory(_)
        | R::RunTimings(_)
        | R::ConfigGet(_)
        | R::ConfigDefinitionGet(_)
        | R::ConfigPromptModeGet(_) => Ok(Route::Read),
        R::TeamList(_) => Ok(Route::TeamPage),
        R::RunEvents(_) | R::RunEventsTail(_) => Ok(Route::Events),
        R::TaskAttachmentRead(_) => Ok(Route::Attachment),
        R::StateGet(_) | R::StatusGet(_) => Ok(Route::Status),
        R::UiBootstrap(_) => Ok(Route::Bootstrap),
        R::DaemonStatus(_) => Ok(Route::DaemonStatus),
        R::DoctorRun(_) => Ok(Route::Doctor),
        R::ContextSet(_) | R::ContextDelete(_) => Ok(Route::Change(Change::Context)),
        R::ConfigSet(_)
        | R::ConfigDefinitionApply(_)
        | R::ConfigPromptModeSet(_)
        | R::ConfigPromptModeToggle(_) => Ok(Route::Change(Change::Settings)),
        R::StateCompleteOnboarding(_) => Ok(Route::Change(Change::Onboarding)),
        R::TaskCreate(args) if args.assignee.as_ref().is_some_and(|id| id.contains('@')) => {
            Ok(Route::Change(Change::PeerTaskCreate))
        }
        R::TaskAssign(args) if args.agent_id.contains('@') => {
            Ok(Route::Change(Change::PeerTaskAssign))
        }
        R::TaskDefinitionApply(args) if args.definition.input.input_transfer.is_some() => {
            Ok(Route::Change(Change::TaskDefinitionTransfer))
        }
        R::TaskCreate(_) => Ok(Route::Change(Change::TaskCreate)),
        R::TaskAssign(_)
        | R::TaskApprove(_)
        | R::TaskReviewComplete(_)
        | R::TaskReject(_)
        | R::TaskRetry(_)
        | R::TaskDelete(_)
        | R::TaskUpdateFields(_)
        | R::TaskDefinitionApply(_) => Ok(Route::Change(Change::TaskEdit)),
        R::TaskCancel(_) => Ok(Route::Change(Change::TaskCancel)),
        R::AgentDefinitionApply(args) if args.definition.input.input_transfer.is_some() => {
            Ok(Route::Change(Change::AgentDefinitionTransfer))
        }
        R::AgentCreate(_)
        | R::AgentUpdateFields(_)
        | R::AgentDefinitionApply(_)
        | R::AgentRemove(_)
        | R::AgentEnable(_)
        | R::AgentDisable(_)
        | R::AgentAutonomous(_) => Ok(Route::Change(Change::Agent)),
        R::AgentStop(args) if args.id.contains('@') => Ok(Route::Change(Change::PeerAgentStop)),
        R::AgentStop(_) => Ok(Route::Change(Change::AgentStop)),
        R::GoalStatus(args)
            if args.status == GoalStatus::Paused
                || (args.status == GoalStatus::Achieved && args.force) =>
        {
            Ok(Route::Change(Change::GoalTransition))
        }
        R::GoalCreate(_) | R::GoalUpdate(_) | R::GoalStatus(_) | R::GoalDelete(_) => {
            Ok(Route::Change(Change::Goal))
        }
        R::MessageSend(args) if args.to_agent_id.contains('@') => {
            Ok(Route::Change(Change::PeerMessage))
        }
        R::MessageSend(_) | R::MessageBroadcast(_) | R::MessageMarkRead(_) => {
            Ok(Route::Change(Change::Message))
        }
        R::TeamCreate(_)
        | R::TeamJoin(_)
        | R::TeamLeave(_)
        | R::TeamAddTask(_)
        | R::TeamRemoveTask(_)
        | R::TeamSetLead(_)
        | R::TeamDisband(_) => Ok(Route::Change(Change::Team)),
        R::MaintenanceExpireContext(_) => Ok(Route::Change(Change::ExpireContext)),
        R::OrgTemplateDefinitionApply(_)
        | R::OrgTemplateAgentAdd(_)
        | R::OrgTemplateAgentDefinitionApply(_) => Ok(Route::Change(Change::Template)),
        R::Subscribe(_) | R::Unsubscribe(_) | R::RequestCancel(_) => Ok(Route::SessionControl),
        R::DispatchSet(_) => Ok(Route::DispatchSet),
        R::DaemonStop(_) => Ok(Route::Stop),
        R::DispatchTick(_)
        | R::DispatchRunTask(_)
        | R::DispatchRunAll(_)
        | R::DispatchUntilTerminal(_) => Ok(Route::Dispatch),

        R::LogsFollow(_) => Ok(Route::LogsFollow),
        R::TransferBegin(args) if args.purpose == TransferPurpose::Text => {
            Err("joined text transfers have no consumer")
        }
        R::AttachmentStageImage(_)
        | R::TransferBegin(_)
        | R::TransferChunk(_)
        | R::TransferFinish(_) => Ok(Route::Staging),
        R::RemoteList(_) => Ok(Route::RegistryRead),
        R::RemoteStatus(_) => Ok(Route::RemoteStatus),
        R::RemoteAdd(_) | R::RemoteRemove(_) | R::RemoteListen(_) => Ok(Route::RegistryWrite),
        R::ConfigGlobalGet(_) | R::ConfigGlobalShow(_) => Ok(Route::GlobalRead),
        R::ConfigGlobalSet(_) | R::UiPreferencesPatch(_) => Ok(Route::HostWrite),
        R::CatalogAgents(_) | R::CatalogTemplates(_) | R::OrgList(_) | R::UpdateCheck(_) => {
            Ok(Route::EmbeddedCatalogue)
        }
        R::ModelsCatalog(_)
        | R::OrgTemplateList(_)
        | R::OrgTemplateShow(_)
        | R::OrgTemplateDefinitionGet(_)
        | R::OrgTemplateAgentList(_)
        | R::OrgTemplateAgentDefinitionGet(_) => Ok(Route::CatalogueRead),
        R::OrgDeploy(_) => Ok(Route::OrgDeploy),
        R::OrgTemplateInit(_) | R::OrgTemplateAgentDelete(_) => Ok(Route::TemplateWrite),
    }
}

fn admit_route(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
) -> Result<Route, ErrorBody> {
    enter(
        served,
        connection,
        authenticated,
        Subject::Request(&request.req),
        |_| route(&request.req),
    )?
    .map_err(|reason| unavailable(request.req.name(), reason))
}

fn unavailable(operation: &str, reason: &str) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        &format!("{operation} is not available: {reason}"),
        Execution::NotExecuted,
    )
}

#[derive(Clone, Copy)]
enum FileLockTimeout {
    General,
    InvalidArguments,
}

fn not_executed_core(error: orch_core::Error) -> ErrorBody {
    let mut body = crate::ops::service_error(error);
    body.execution = Execution::NotExecuted;
    body
}

impl LogSource for NativeEvents {
    fn next(&mut self) -> impl Future<Output = Option<Arc<OrchestratorEvent>>> + Send {
        NativeEvents::next(self)
    }
}

/// Live authority facts sampled before emitting a streamed log part.
#[derive(Debug, Clone)]
pub(super) struct LogAuthority {
    pub(super) lease: Option<Lease>,
    pub(super) authenticated: bool,
    pub(super) now_ms: i64,
}

/// Operations supplied by the engine's non-owning handle. A response future
/// has no borrow of the handle. Each operation must check admission and hand
/// accepted work to the engine's stop/drain owner.
pub(super) trait Runtime: Sync {
    type LogStream: LogSource;

    fn follow_events(&self, caller: &Caller) -> Result<Self::LogStream, NativeReadError>;

    /// Whether this process has a live link to `alias`, and if not the fixed
    /// public reason a connected link is not ready, in one sample for
    /// `remote.status`. A runtime that owns no transport has neither.
    fn peer_link(&self, _alias: &str) -> (bool, Option<&'static str>) {
        (false, None)
    }

    /// The live inbound listener's display state, if this runtime has one.
    fn peer_listener(&self) -> Option<PeerListenerSnapshot> {
        None
    }

    fn database_records(
        &self,
        _caller: Caller,
    ) -> impl Future<Output = Result<(WalBacklog, DatabaseRecords), NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn verify_database(
        &self,
        _caller: Caller,
        _options: VerifyOptions,
    ) -> impl Future<Output = Result<VerifiedStatus, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn query_database(
        &self,
        _caller: Caller,
        _statement: String,
        _limit: Option<u32>,
        _deadline: Instant,
        _sink: Encoding,
    ) -> impl Future<Output = Result<Encoding, ErrorBody>> + Send + 'static {
        std::future::ready(Err(super::joined_reads::native_error(
            NativeReadError::Stopping,
        )))
    }

    fn begin_event_prune(&self, _caller: Caller) -> Result<EventPrunePass, NativeReadError> {
        Err(NativeReadError::Stopping)
    }

    fn read<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static;

    /// [`Self::read`] for the bootstrap snapshot. The answer comes only after
    /// that snapshot's own reader has retired it and returned its connection,
    /// so the read that follows cannot overlap it. A retirement that fails
    /// after the work succeeded fails the read.
    fn read_retired<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static;

    fn read_active<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T>
            + Send
            + 'static;

    fn read_active_at_pin<T, W>(
        &self,
        caller: Caller,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
        work: W,
    ) -> impl Future<Output = Result<Result<T, ErrorBody>, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(
                &'s dyn ReadSnapshot,
                Vec<ActiveClaim>,
            ) -> SnapshotWork<'s, Result<T, ErrorBody>>
            + Send
            + 'static,
    {
        self.read_active(caller, move |snapshot, claims| {
            Box::pin(async move {
                after_pin
                    .await
                    .map_err(|error| native_error(NativeReadError::Store(error)))?;
                work(snapshot, claims).await
            })
        })
    }

    fn team_page_at_pin<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        _after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
        prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        self.team_page(caller, page, prepare)
    }

    fn team_page<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static;

    fn events_at_pin(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
        _after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        self.events(caller, run, last, max_bytes)
    }

    fn events(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static;
    fn attachment_at_pin(
        &self,
        caller: Caller,
        task: String,
        name: String,
        _after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        self.attachment(caller, task, name)
    }

    fn attachment(
        &self,
        caller: Caller,
        task: String,
        name: String,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static;
    fn saved_dispatch(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Option<bool>, NativeReadError>> + Send + 'static;
    fn dispatch_sample(&self) -> orch_engine::joined_controls::Sample;
    fn admit_health_read(&self, caller: &Caller) -> Result<(), NativeReadError>;
    fn health(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Value, NativeReadError>> + Send + 'static;
    fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static;
    fn pause_goal(
        &self,
        _caller: Caller,
        _goal: String,
        _expected: Option<orch_core::store::Revision>,
        _key: Option<(String, String)>,
    ) -> impl Future<Output = goal_transitions::PauseReply> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }
    fn cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
    ) -> impl Future<Output = Result<TaskCancelled, NativeReadError>> + Send + 'static;
    fn stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static;
    fn open_staging(&self, caller: &Caller) -> Result<Staging, NativeReadError>;
    fn check_attachment_names(
        &self,
        caller: Caller,
        names: Vec<String>,
        work: AttachedWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static;
    fn publish_attachments(
        &self,
        caller: Caller,
        files: Vec<(String, Vec<u8>)>,
    ) -> impl Future<Output = Result<PublishedAttachments, NativeReadError>> + Send + 'static;
    /// Run `publish` as one read the runtime owns, with its storage and
    /// deletion exclusion.
    fn publish_sources<T, P>(
        &self,
        caller: Caller,
        publish: P,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnOnce(&SqliteStorage, Caller, &DeletionExclusion) -> T + Send + 'static;
    /// The write that takes custody when it starts.
    fn write_attached(
        &self,
        caller: Caller,
        files: PublishedAttachments,
        work: AttachedWork,
        custody: Box<dyn orch_engine::container::AttachmentCustody>,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static;
    fn expire_context(
        &self,
        caller: Caller,
        now: String,
    ) -> impl Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>> + Send + 'static;

    fn open_launch(
        &self,
        caller: Caller,
        kind: LaunchKind,
    ) -> impl Future<Output = Result<LaunchTicket, LaunchError>> + Send + 'static {
        let _ = (caller, kind);
        std::future::ready(Err(LaunchError::NotInstalled))
    }

    fn launch_round(
        &self,
        ticket: &LaunchTicket,
        round: Round,
    ) -> impl Future<Output = Result<RoundResult, LaunchError>> + Send + 'static {
        let _ = (ticket, round);
        std::future::ready(Err(LaunchError::NotInstalled))
    }
}

/// One disk measurement in progress.
pub(super) type DiskSample =
    Pin<Box<dyn Future<Output = Result<FilesystemSpace, StoreError>> + Send>>;

/// Process and session facts owned by the daemon, separately from storage.
pub(super) trait Host: Sync {
    fn remote_files(&self) -> orch_infra::storage::remote::FileRemoteStore;
    fn remote_status_files(
        &self,
    ) -> impl Future<Output = orch_infra::storage::remote::FileRemoteStore> + Send {
        std::future::ready(self.remote_files())
    }
    fn process(&self) -> DaemonProcess;
    fn status(&self) -> DaemonStatus;
    fn global_config(
        &self,
    ) -> impl Future<Output = orch_core::Result<orch_domain::GlobalConfig>> + Send;
    /// Concrete host global-configuration store, shared with
    /// [`Self::global_config`]. Refuses once Stop seals spawn custody.
    fn global_config_store(&self) -> Result<FileGlobalConfigStore, ErrorBody> {
        Err(ErrorBody::new(
            ErrorCode::General,
            "no host preferences",
            Execution::NotExecuted,
        ))
    }
    /// Trusted startup model discovery runtime; refuses once Stop seals spawn custody.
    fn discovery(&self) -> Result<Arc<dyn DiscoveryRuntime>, ErrorBody>;
    /// Spawn custody sealed by the daemon's Stop latch, when composed.
    fn discovery_work(&self) -> Option<Arc<SpawnWork>> {
        None
    }
    /// The router puts no deadline on the probes and does not interrupt them
    /// once they started: the composed host bounds and cancels them. A run that
    /// did not finish is an error, never a report.
    fn doctor(&self) -> impl Future<Output = Result<DoctorReport, ErrorBody>> + Send;
    /// The daemon's disk measurement. It borrows nothing of the host: a change
    /// that held a borrow of it across a measurement would not be `Send`.
    fn disk_sampler(&self) -> impl FnMut(DiskSubject) -> DiskSample + Send + 'static;
    fn task_ids(&self) -> Arc<dyn IdGenerator>;
    /// The staged input of every connection, one for the daemon.
    fn staging(&self) -> Arc<StagingChanges>;
    /// The composer owns saved-state settlement and live dispatch admission.
    fn set_dispatch(
        &self,
        caller: &Caller,
        setting: &DispatchSetArgs,
    ) -> impl Future<Output = Result<DispatchState, ErrorBody>> + Send;
    /// The composer owns Stop through the actual shutdown outcome.
    fn stop(&self) -> impl Future<Output = Result<StopOutcome, ErrorBody>> + Send;
    /// The peer registry files of the served project.
    fn remote_registry(&self) -> FileRemoteStore;
    /// What the served runtime is told of the next peer added.
    fn registration_note(&self) -> RegistrationNote;
    fn peer_paths(&self) -> Paths {
        Paths::new(self.status().project_root.as_path())
    }
    /// Remove the peer `alias` by running `edit` once, if the served runtime's
    /// record of it allows that.
    fn remove_remote(
        &self,
        caller: Caller,
        alias: String,
        assume_stopped: bool,
        edit: RegistryEdit,
    ) -> impl Future<Output = Result<RemoveAnswer, NativeReadError>> + Send;
    /// Live authority facts sampled before emitting each `logs.follow` part.
    fn log_authority(&self, authenticated: &Authenticated, served: &Served<'_>) -> LogAuthority;

    /// Test-only hook fired only after an actual `TryLockError::WouldBlock`
    /// while awaiting a host or template file mutation lock.
    #[cfg(test)]
    fn on_lock_would_block(&self, _lock_path: &Path) {}

    /// Test-only barrier that holds under-lock preparation before completion.
    #[cfg(test)]
    fn prepare_barrier(&self) -> Option<Arc<TestBarrier>> {
        None
    }

    /// Test-only barrier that holds under lock after staging and immediately
    /// before the final publication check and owned handoff.
    #[cfg(test)]
    fn pre_handoff_barrier(&self) -> Option<Arc<TestBarrier>> {
        None
    }
}

/// Sticky test-only signal fired when a contended file lock hits `WouldBlock`.
#[cfg(test)]
struct TestSignal {
    signaled: std::sync::atomic::AtomicBool,
    lock_path: Mutex<Option<std::path::PathBuf>>,
    notify: tokio::sync::Notify,
}

#[cfg(test)]
impl TestSignal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            signaled: std::sync::atomic::AtomicBool::new(false),
            lock_path: Mutex::new(None),
            notify: tokio::sync::Notify::new(),
        })
    }

    fn signal(&self, lock_path: &Path) {
        let mut slot = self
            .lock_path
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(lock_path.to_path_buf());
            drop(slot);
            self.signaled.store(true, Ordering::SeqCst);
            self.notify.notify_waiters();
        }
    }

    async fn wait(&self) -> std::path::PathBuf {
        loop {
            let notified = self.notify.notified();
            if self.signaled.load(Ordering::SeqCst) {
                return self
                    .lock_path
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
                    .expect("lock path recorded before signal");
            }
            notified.await;
        }
    }
}

/// Test-only two-sided barrier supporting both async and blocking-thread waits.
#[cfg(test)]
pub(in crate::ops::authorization) struct TestBarrier {
    arrived: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
    arrived_notify: tokio::sync::Notify,
    released_notify: tokio::sync::Notify,
    blocking_mu: Mutex<()>,
    blocking_cv: std::sync::Condvar,
}

#[cfg(test)]
impl TestBarrier {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            arrived: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
            arrived_notify: tokio::sync::Notify::new(),
            released_notify: tokio::sync::Notify::new(),
            blocking_mu: Mutex::new(()),
            blocking_cv: std::sync::Condvar::new(),
        })
    }

    async fn wait_arrived(&self) {
        loop {
            let notified = self.arrived_notify.notified();
            if self.arrived.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.released_notify.notify_waiters();
        let _guard = self
            .blocking_mu
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.blocking_cv.notify_all();
    }

    pub(in crate::ops::authorization) async fn arrive_and_wait(&self) {
        if !self.arrived.swap(true, Ordering::SeqCst) {
            self.arrived_notify.notify_waiters();
        }
        loop {
            let notified = self.released_notify.notified();
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    fn arrive_and_wait_blocking(&self, stop: &std::sync::atomic::AtomicBool) {
        if !self.arrived.swap(true, Ordering::SeqCst) {
            self.arrived_notify.notify_waiters();
        }
        let mut guard = self
            .blocking_mu
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !self.released.load(Ordering::SeqCst) && !stop.load(Ordering::SeqCst) {
            let (next, _) = self
                .blocking_cv
                .wait_timeout(guard, std::time::Duration::from_millis(5))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next;
        }
    }
}

#[derive(Debug)]
pub(super) enum Reply {
    Read(ReadReply),
    Change(Vec<u8>),
}

/// Bound once by the connection owner. Both the request router and its
/// connection controls receive the same authenticated session record.
pub(super) struct Connection<'a> {
    base: &'a OpContext,
    authenticated: Authenticated,
    controls: controls::SessionControls<'a>,
    instance: &'a str,
}

impl<'a> Connection<'a> {
    pub(super) fn bind(
        base: &'a OpContext,
        authenticated: Authenticated,
        hub: &'a Hub,
        observations: &'a Mutex<Observations>,
        next_subscription: &'a AtomicU64,
        instance: &'a str,
    ) -> Result<Self, ErrorBody> {
        let controls = controls::SessionControls::new(
            base,
            authenticated.clone(),
            hub,
            observations,
            next_subscription,
        )?;
        Ok(Self {
            base,
            authenticated,
            controls,
            instance,
        })
    }

    /// Run one of this connection's own controls.
    fn control(
        &self,
        served: &Served<'_>,
        request: &RequestFrame3,
        commit_seq: u64,
    ) -> Result<ReadReply, ErrorBody> {
        let body = self
            .controls
            .call(served, request.req.clone(), self.instance, commit_seq)?;
        ReadReply::new(OkFrame3::applied(request.id, body, commit_seq), || {
            request.req.name().to_owned()
        })
    }

    /// Prepare the observation context before the transport schedules the
    /// request. The cancellation registry must register this exact flag.
    pub(super) fn call<'b>(
        &'b self,
        served: Served<'b>,
        boundary: &'b Arc<OperationBoundary>,
        request: RequestFrame3,
        parts: Option<mpsc::Sender<Part>>,
    ) -> Call<'b> {
        let context = request_context(self.base, request.id, &request.req, parts);
        Call {
            authenticated: &self.authenticated,
            connection: Some(self),
            served,
            boundary,
            request,
            context,
            stopping: None,
        }
    }
}

pub(super) struct Call<'a> {
    authenticated: &'a Authenticated,
    /// `None` for a call that runs apart from its connection, which therefore
    /// cannot run the connection's controls.
    connection: Option<&'a Connection<'a>>,
    served: Served<'a>,
    boundary: &'a Arc<OperationBoundary>,
    request: RequestFrame3,
    context: OpContext,
    stopping: Option<watch::Receiver<bool>>,
}

impl<'a> Call<'a> {
    /// A call that owns no part of its connection, so that the connection can
    /// close while it runs. `context` is what [`request_context`] gave for
    /// `request`.
    fn detached(
        authenticated: &'a Authenticated,
        served: Served<'a>,
        boundary: &'a Arc<OperationBoundary>,
        request: RequestFrame3,
        context: OpContext,
    ) -> Self {
        Self {
            authenticated,
            connection: None,
            served,
            boundary,
            request,
            context,
            stopping: None,
        }
    }

    pub(super) fn with_stopping(mut self, stopping: watch::Receiver<bool>) -> Self {
        self.stopping = Some(stopping);
        self
    }

    pub(super) fn context(&self) -> &OpContext {
        &self.context
    }

    /// Recheck cancellation/retirement and daemon Stop before starting or
    /// handing off a locked file publication. Every refusal is `NotExecuted`.
    pub(super) fn check_file_publication(
        &self,
        runtime: &impl Runtime,
        host: &impl Host,
    ) -> Result<(), ErrorBody> {
        if self.context().cancelled.load(Ordering::SeqCst) {
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "request cancelled before execution",
                Execution::NotExecuted,
            ));
        }
        if self.stopping.as_ref().is_some_and(|drain| *drain.borrow())
            || host
                .discovery_work()
                .as_ref()
                .is_some_and(|work| work.is_sealed())
        {
            return Err(ErrorBody::new(
                ErrorCode::ShuttingDown,
                "daemon is shutting down",
                Execution::NotExecuted,
            ));
        }
        runtime
            .open_staging(&self.authenticated.caller)
            .map_err(super::joined_reads::native_error)?;
        Ok(())
    }

    /// Wait until request cancellation/retirement or daemon Stop is signalled,
    /// returning the corresponding `NotExecuted` refusal.
    pub(super) async fn wait_for_file_stop(&self, host: &impl Host) -> ErrorBody {
        let cancelled = &self.context().cancelled;
        let discovery_work = host.discovery_work();
        let mut stopping = self.stopping.clone();
        loop {
            if cancelled.load(Ordering::SeqCst) {
                return ErrorBody::new(
                    ErrorCode::Conflict,
                    "request cancelled before execution",
                    Execution::NotExecuted,
                );
            }
            if stopping.as_ref().is_some_and(|drain| *drain.borrow())
                || discovery_work.as_ref().is_some_and(|work| work.is_sealed())
            {
                return ErrorBody::new(
                    ErrorCode::ShuttingDown,
                    "daemon is shutting down",
                    Execution::NotExecuted,
                );
            }
            let stop_watch = async {
                match &mut stopping {
                    Some(drain) => crate::session::until_set(drain).await,
                    None => std::future::pending().await,
                }
            };
            let seal_watch = async {
                match &discovery_work {
                    Some(work) => work.cancelled().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = stop_watch => {}
                () = seal_watch => {}
                () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
        }
    }

    /// Await pre-publication work while remaining responsive to request
    /// cancellation/retirement and daemon Stop. Rechecks cancellation and Stop
    /// immediately after the work finishes.
    pub(super) async fn await_cancellable<T, F>(
        &self,
        work: F,
        runtime: &impl Runtime,
        host: &impl Host,
    ) -> Result<T, ErrorBody>
    where
        F: Future<Output = Result<T, ErrorBody>>,
    {
        self.check_file_publication(runtime, host)?;
        let value = tokio::select! {
            biased;
            error = self.wait_for_file_stop(host) => return Err(error),
            outcome = work => outcome?,
        };
        self.check_file_publication(runtime, host)?;
        Ok(value)
    }

    /// Acquire a host-settings file mutation lock cancellably and recheck
    /// cancellation and Stop while holding the lock before returning it.
    pub(super) async fn acquire_file_lock(
        &self,
        lock_path: &Path,
        runtime: &impl Runtime,
        host: &impl Host,
    ) -> Result<std::fs::File, ErrorBody> {
        self.acquire_file_lock_inner(lock_path, runtime, host, FileLockTimeout::General)
            .await
    }

    /// Acquire `.template-init.lock` cancellably, preserving `org_templates::lock`'s
    /// `InvalidArguments` / `NotExecuted` classification on 5 s timeout.
    pub(super) async fn acquire_template_init_lock(
        &self,
        lock_path: &Path,
        runtime: &impl Runtime,
        host: &impl Host,
    ) -> Result<std::fs::File, ErrorBody> {
        self.acquire_file_lock_inner(lock_path, runtime, host, FileLockTimeout::InvalidArguments)
            .await
    }

    async fn acquire_file_lock_inner(
        &self,
        lock_path: &Path,
        runtime: &impl Runtime,
        host: &impl Host,
        timeout_kind: FileLockTimeout,
    ) -> Result<std::fs::File, ErrorBody> {
        self.await_cancellable(
            async {
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                let mut options = std::fs::OpenOptions::new();
                options.read(true).write(true).create(true).truncate(false);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options
                        .mode(0o600)
                        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK);
                }
                let file = options.open(lock_path).map_err(|err| {
                    not_executed_core(orch_core::Error::io("open mutation lock", lock_path, err))
                })?;
                if !file
                    .metadata()
                    .map_err(|err| {
                        not_executed_core(orch_core::Error::io(
                            "stat mutation lock",
                            lock_path,
                            err,
                        ))
                    })?
                    .is_file()
                {
                    return Err(not_executed_core(orch_core::Error::invalid_arguments(
                        "Lock is not a regular file",
                    )));
                }
                loop {
                    if tokio::time::Instant::now() >= deadline {
                        let error = match timeout_kind {
                            FileLockTimeout::General => orch_core::Error::io(
                                "mutation lock timed out after 5 s; retry",
                                lock_path,
                                std::io::ErrorKind::TimedOut.into(),
                            ),
                            FileLockTimeout::InvalidArguments => {
                                orch_core::Error::invalid_arguments(format!(
                                    "Timed out after 5 s locking {}",
                                    lock_path.display()
                                ))
                            }
                        };
                        return Err(not_executed_core(error));
                    }
                    match file.try_lock() {
                        Ok(()) => return Ok(file),
                        Err(std::fs::TryLockError::WouldBlock) => {
                            #[cfg(test)]
                            host.on_lock_would_block(lock_path);
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        }
                        Err(std::fs::TryLockError::Error(err)) => {
                            return Err(not_executed_core(orch_core::Error::io(
                                "acquire mutation lock",
                                lock_path,
                                err,
                            )));
                        }
                    }
                }
            },
            runtime,
            host,
        )
        .await
    }

    pub(super) async fn run(
        &self,
        runtime: &impl Runtime,
        host: &impl Host,
    ) -> Result<Reply, ErrorBody> {
        let request = &self.request;
        let ctx = self.context();
        let route = admit_route(&self.served, ctx, Some(self.authenticated), request)?;
        // Before anything is handed out, a read or a dispatch
        // switch that was cancelled, or whose connection was retired, starts
        // nothing. A change settles this for itself, and a stop is not called
        // off.
        if route.checks_cancellation() && ctx.is_cancelled() {
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "request cancelled before execution",
                Execution::NotExecuted,
            ));
        }
        if route.reads_project_snapshot() {
            return runtime::with_snapshot_sequence(
                self.boundary,
                Arc::clone(&ctx.cancelled),
                |commit, pin| self.run_admitted(runtime, host, route, commit, pin),
            )
            .await;
        }
        self.run_admitted(
            runtime,
            host,
            route,
            self.boundary.current_commit_seq(),
            None,
        )
        .await
    }

    async fn run_admitted(
        &self,
        runtime: &impl Runtime,
        host: &impl Host,
        route: Route,
        commit: u64,
        pin: Option<runtime::SnapshotPin>,
    ) -> Result<Reply, ErrorBody> {
        let request = &self.request;
        let ctx = self.context();
        // A snapshot read can be called off while waiting for a writer.
        if route.reads_project_snapshot() && ctx.is_cancelled() {
            return Err(ErrorBody::new(
                ErrorCode::Conflict,
                "request cancelled before execution",
                Execution::NotExecuted,
            ));
        }
        let read =
            || AdmittedRead::admit(&self.served, ctx, Some(self.authenticated), request, commit);
        let health = |caller| runtime.health(caller);
        // Each handler's future is boxed: held inline, the largest of them and
        // of every change family would make each request's future too large
        // for a thread's stack.
        let reply = match route {
            Route::Read => {
                Box::pin(
                    read()?
                        .run(|caller, work| runtime.read(caller, runtime::when_pinned(pin, work))),
                )
                .await
            }
            Route::TeamPage => {
                Box::pin(read()?.run_team_list(|caller, page, prepare| {
                    runtime.team_page_at_pin(caller, page, runtime::hand_off_pin(pin), prepare)
                }))
                .await
            }
            Route::Events => {
                Box::pin(read()?.run_events(|caller, run, last, bound| {
                    runtime.events_at_pin(caller, run, last, bound, runtime::hand_off_pin(pin))
                }))
                .await
            }
            Route::Attachment => {
                Box::pin(read()?.run_attachment(|caller, task, name| {
                    runtime.attachment_at_pin(caller, task, name, runtime::hand_off_pin(pin))
                }))
                .await
            }
            Route::Status => {
                Box::pin(
                    AdmittedStatus::admit(
                        &self.served,
                        ctx,
                        Some(self.authenticated),
                        request,
                        commit,
                    )?
                    .run_with_health(
                        host.process(),
                        |caller, work| {
                            runtime.read_active_at_pin(caller, runtime::hand_off_pin(pin), work)
                        },
                        health,
                    ),
                )
                .await
            }
            Route::Bootstrap => {
                Box::pin(
                    AdmittedBootstrap::admit(
                        &self.served,
                        ctx,
                        Some(self.authenticated),
                        request,
                        commit,
                    )?
                    .run(
                        |caller, work| {
                            runtime.read_retired(caller, runtime::when_pinned(pin, work))
                        },
                        |caller| runtime.saved_dispatch(caller),
                        || host.global_config(),
                        || runtime.dispatch_sample(),
                    ),
                )
                .await
            }
            Route::DaemonStatus => {
                Box::pin(
                    AdmittedDaemonStatus::admit(
                        &self.served,
                        ctx,
                        Some(self.authenticated),
                        request,
                        commit,
                    )?
                    .run(
                        host.status(),
                        host.process(),
                        |caller, work| {
                            runtime.read_active_at_pin(caller, runtime::hand_off_pin(pin), work)
                        },
                        |caller| runtime.saved_dispatch(caller),
                        || runtime.dispatch_sample(),
                        health,
                    ),
                )
                .await
            }
            Route::EmbeddedCatalogue => {
                Box::pin(read_catalog_reply::read(
                    &self.served,
                    ctx,
                    Some(self.authenticated),
                    request,
                    commit,
                ))
                .await
            }
            Route::Doctor => {
                Box::pin(
                    AdmittedDoctor::admit(
                        &self.served,
                        ctx,
                        Some(self.authenticated),
                        request,
                        commit,
                    )?
                    .run(
                        |caller| runtime.admit_health_read(caller),
                        || host.doctor(),
                        health,
                    ),
                )
                .await
            }
            Route::GlobalRead => Box::pin(host_reads::global(self, runtime, host)).await,
            Route::CatalogueRead => Box::pin(host_reads::catalogue(self, runtime, host)).await,
            Route::HostWrite => {
                return Box::pin(host_writes::run(self, runtime, host)).await;
            }
            Route::TemplateWrite => {
                return Box::pin(template_writes::run(self, runtime, host)).await;
            }
            Route::OrgDeploy => {
                return Box::pin(deploy::run(self, runtime, host)).await;
            }
            Route::LogsFollow => Box::pin(logs::run(self, runtime, host)).await,
            Route::RegistryRead => Box::pin(registry::read(self, runtime, host)).await,
            Route::RegistryWrite => {
                return Box::pin(registry::write(self, runtime, host)).await;
            }
            Route::RemoteStatus => Box::pin(remote_status::run(read()?, runtime, host, pin)).await,
            Route::PeerAgentRead => Box::pin(peers::read_agent(read()?, runtime, pin)).await,
            Route::Change(change) => {
                let settled = controls::with_write_hints(
                    self.boundary,
                    Box::pin(self.change(ctx, request, runtime, host, change)),
                )
                .await;
                return Ok(Reply::Change(change_reply(
                    request,
                    settled.value,
                    settled.commit_seq,
                )));
            }
            Route::Staging => {
                let body = Box::pin(self.stage(runtime, host)).await?;
                ReadReply::new(
                    OkFrame3::applied(request.id, body, self.boundary.current_commit_seq()),
                    || request.req.name().to_owned(),
                )
            }
            Route::SessionControl => match self.connection {
                Some(connection) => connection.control(&self.served, request, commit),
                None => Err(unavailable(
                    request.req.name(),
                    "a session control runs on its connection",
                )),
            },
            Route::DispatchSet => {
                let Request::DispatchSet(args) = &request.req else {
                    unreachable!("only dispatch.set selects the switch route");
                };
                let state = host.set_dispatch(&self.authenticated.caller, args).await?;
                let body = crate::ops::encode(state)?;
                ReadReply::new(
                    OkFrame3::applied(request.id, body, self.boundary.current_commit_seq()),
                    || request.req.name().to_owned(),
                )
            }
            Route::Dispatch => {
                let result = Box::pin(joined_dispatch::run(
                    ctx,
                    &self.authenticated.caller,
                    &request.req,
                    runtime,
                ))
                .await?;
                result.reply(request.id, self.boundary.current_commit_seq())
            }
            Route::Stop => {
                let body = crate::ops::encode(host.stop().await?)?;
                ReadReply::new(
                    OkFrame3::applied(request.id, body, self.boundary.current_commit_seq()),
                    || request.req.name().to_owned(),
                )
            }
        };
        read_not_executed(route, reply).map(Reply::Read)
    }

    #[expect(
        clippy::redundant_closure,
        reason = "an FnMut is not an AsyncFnMut; only the closure adapts it"
    )]
    async fn stage(
        &self,
        runtime: &impl Runtime,
        host: &impl Host,
    ) -> Result<Box<serde_json::value::RawValue>, ErrorBody> {
        let mut sampler = host.disk_sampler();
        let reply = host
            .staging()
            .apply(
                &self.served,
                &self.context,
                Some(self.authenticated),
                &self.request.req,
                move |subject| sampler(subject),
                |caller| runtime.open_staging(caller),
            )
            .await?;
        match reply {
            StagingReply::Transfer(handle) => crate::ops::encode(handle),
            StagingReply::Image(image) => crate::ops::encode(image),
            StagingReply::Chunk => crate::ops::encode(()),
        }
    }

    /// A task change that names attachment sources. Authorization comes before
    /// the scratch handle, and the handle before any source.
    #[expect(
        clippy::redundant_closure,
        reason = "an FnMut is not an AsyncFnMut; only the closure adapts it"
    )]
    async fn attach(
        &self,
        ctx: &OpContext,
        runtime: &impl Runtime,
        host: &impl Host,
    ) -> Result<Option<Executed>, ErrorBody> {
        let change =
            AdmittedChange::admit(&self.served, ctx, Some(self.authenticated), &self.request)?;
        let scratch = runtime
            .open_staging(&self.authenticated.caller)
            .map_err(super::joined_reads::native_error)?;
        let change = match &self.request.req {
            Request::TaskCreate(args)
                if args
                    .assignee
                    .as_ref()
                    .is_some_and(|id| id.as_str().contains('@')) =>
            {
                change.with_peer_paths(host.peer_paths())
            }
            _ => change,
        };
        let protected = scratch.clone();
        let mut sampler = host.disk_sampler();
        change
            .run_attached_task(
                &host.staging(),
                &scratch,
                host.task_ids(),
                move |subject| sampler(subject),
                |caller, names, work| runtime.check_attachment_names(caller, names, work),
                |caller, files| runtime.publish_attachments(caller, files),
                |caller, sources, cancelled| {
                    runtime.publish_sources(caller, move |storage, caller, exclusion| {
                        joined_changes::publish_paths(
                            storage, caller, exclusion, &cancelled, &protected, sources,
                        )
                    })
                },
                |caller, files, work, custody| runtime.write_attached(caller, files, work, custody),
            )
            .await
    }

    async fn change(
        &self,
        ctx: &OpContext,
        request: &RequestFrame3,
        runtime: &impl Runtime,
        host: &impl Host,
        change: Change,
    ) -> Result<Executed, ErrorBody> {
        let (served, auth) = (&self.served, Some(self.authenticated));
        let admit = || AdmittedChange::admit(served, ctx, auth, request);
        let write = |caller, work| runtime.write(caller, work);
        // Built only by the changes that measure the disk.
        let sample = || {
            let mut sampler = host.disk_sampler();
            move |subject| sampler(subject)
        };
        // Boxed per family, as the reads are in `run`.
        let result = match change {
            Change::TaskCreate if joined_changes::attaches(&request.req) => {
                scope_task_created(self.boundary, Box::pin(self.attach(ctx, runtime, host))).await
            }
            Change::TaskEdit if joined_changes::attaches(&request.req) => {
                Box::pin(self.attach(ctx, runtime, host)).await
            }
            Change::Context => {
                return Box::pin(context::change_context(served, ctx, auth, request, write)).await;
            }
            Change::Settings
                if matches!(&request.req, Request::ConfigDefinitionApply(args)
                    if args.definition.input.input_transfer.is_some()) =>
            {
                return Box::pin(admit()?.run_config_definition_transfer(&host.staging(), write))
                    .await;
            }
            Change::Settings => {
                return Box::pin(joined_changes::settings::change_settings(
                    served, ctx, auth, request, write,
                ))
                .await;
            }
            Change::Onboarding => {
                return Box::pin(admit()?.run_complete_onboarding(write)).await;
            }
            Change::TaskCreate => {
                scope_task_created(
                    self.boundary,
                    Box::pin(admit()?.run_local_task_create(host.task_ids(), sample(), write)),
                )
                .await
            }
            Change::TaskEdit => Box::pin(admit()?.run_local_task_edit(write)).await,
            Change::TaskCancel => {
                Box::pin(
                    admit()?.run_task_cancel(|caller, order| runtime.cancel_task(caller, order)),
                )
                .await
            }
            Change::Agent => {
                return Box::pin(agent_changes::run(served, ctx, auth, request, write)).await;
            }
            Change::AgentStop => {
                return Box::pin(admit()?.run_agent_stop(|caller, agent, work| {
                    runtime.stop_agent(caller, agent, work)
                }))
                .await;
            }
            Change::Goal => Box::pin(admit()?.run_goal_change(sample(), write)).await,
            Change::Message => Box::pin(admit()?.run_message_change(write)).await,
            Change::PeerTaskCreate => {
                scope_task_created(
                    self.boundary,
                    Box::pin(peers::create_task(self, runtime, host)),
                )
                .await
            }
            Change::PeerTaskAssign => Box::pin(peers::assign_task(admit()?, runtime, host)).await,
            Change::PeerMessage => Box::pin(peers::send_message(admit()?, runtime, host)).await,
            Change::PeerAgentStop => {
                return Box::pin(peers::stop_agent(admit()?, runtime)).await;
            }
            Change::GoalTransition => {
                Box::pin(goal_transitions::run(admit()?, runtime, self.boundary)).await
            }
            Change::TaskDefinitionTransfer => {
                Box::pin(definition_transfers::apply_task(admit()?, runtime, host)).await
            }
            Change::AgentDefinitionTransfer => {
                return Box::pin(definition_transfers::apply_agent(self, runtime, host)).await;
            }
            Change::Team => Box::pin(admit()?.run_team_change(write)).await,
            Change::Template => {
                let change = admit()?;
                // Only the runtime's project and seal check: a daemon that is
                // stopping starts no file write.
                runtime
                    .open_staging(&self.authenticated.caller)
                    .map_err(super::joined_reads::native_error)?;
                return Box::pin(change.run_template_change(&host.staging())).await;
            }
            Change::ExpireContext => {
                return Box::pin(maintenance::expire_context(
                    served,
                    ctx,
                    auth,
                    request,
                    |caller, now| runtime.expire_context(caller, now),
                ))
                .await;
            }
        };
        result?.ok_or_else(|| {
            unavailable(
                request.req.name(),
                "this request shape has no joined handler",
            )
        })
    }
}

mod definition_transfers;
mod deploy;
mod goal_transitions;
mod host;
mod host_reads;
mod host_writes;
#[path = "joined_dispatch.rs"]
mod joined_dispatch;
mod logs;
mod peers;
mod registry;
mod remote_status;
mod requests;
mod runtime;
mod template_writes;

#[allow(unused_imports, reason = "composition is inactive until T24")]
pub(crate) use host::{HostFacts, HostGlobalConfig, ProbeRun};
#[allow(unused_imports, reason = "composition is inactive until T24")]
pub(crate) use runtime::{Composed, joined_front};

tokio::task_local! {
    static TASK_CREATED_BOUNDARY: Arc<OperationBoundary>;
}

#[inline(never)]
fn scope_task_created<'a, T: 'a>(
    boundary: &Arc<OperationBoundary>,
    future: Pin<Box<dyn Future<Output = T> + Send + 'a>>,
) -> Pin<Box<dyn Future<Output = T> + Send + 'a>> {
    Box::pin(TASK_CREATED_BOUNDARY.scope(Arc::clone(boundary), future))
}

/// Publish post-commit `task.create` entity metadata and domain event inside
/// the active operation boundary. Must only be called for `Executed::Applied`.
pub(super) fn publish_task_created(task: Task) {
    let _ = TASK_CREATED_BOUNDARY.try_with(|boundary| {
        boundary.record_change(CommitChange {
            store: CommitStore::Tasks,
            id: Some(task.id.clone()),
            action: CommitAction::Created,
            old: None,
            new: Some(Membership {
                goal_id: task.goal_id.clone(),
                agent_id: task.assignee.clone(),
                recipient_id: None,
            }),
        });
        // Buffer onto the active OperationBoundary so OperationGuard::finish()
        // publishes Commit and Bus(TaskCreated) in commit order after releasing
        // the project permit.
        EventBus::with_capacity(1).emit(OrchestratorEvent::TaskCreated {
            task: Box::new(task),
        });
    });
}

#[cfg(test)]
pub(super) async fn with_task_created_boundary<T>(
    boundary: &Arc<OperationBoundary>,
    work: impl Future<Output = T>,
) -> orch_engine::container::OperationOutcome<T> {
    TASK_CREATED_BOUNDARY
        .scope(
            Arc::clone(boundary),
            controls::with_write_hints(boundary, work),
        )
        .await
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use host::tests::fixture_facts;
