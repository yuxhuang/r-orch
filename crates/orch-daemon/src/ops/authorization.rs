//! The authorization matrix (spec "Authorization matrix"; R52 to R54; plan T18),
//! **inactive**: the dispatch entries of [`super::protocol3`] call it, and no
//! session reaches them before activation (T24). The live protocol-2 dispatcher
//! still applies only the session narrowing of `transport`.
//!
//! [`authorize`] is the one decision. It reads nothing: the dispatcher supplies
//! the served project, the authenticated principal, the session and the current
//! lease from its own state, never from the request.

use super::{OpContext, transport};
use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Principal};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::Request;

#[allow(
    dead_code,
    reason = "the context list session reply is inactive until T24"
)]
mod read_context_reply;

#[allow(
    dead_code,
    reason = "attention operations are inactive until they are registered"
)]
pub(crate) mod attention;
#[allow(dead_code, reason = "db.backup is inactive until it is registered")]
pub(crate) mod db_backup;
#[allow(dead_code, reason = "db.export is inactive until it is registered")]
pub(crate) mod db_export;
#[allow(dead_code, reason = "db.prune is inactive until it is registered")]
pub(crate) mod db_prune;
#[allow(dead_code, reason = "db.query is inactive until it is registered")]
pub(crate) mod db_query;
#[allow(dead_code, reason = "db.status is inactive until it is registered")]
pub(crate) mod db_status;
#[allow(dead_code, reason = "db.verify is inactive until it is registered")]
pub(crate) mod db_verify;
#[allow(dead_code, reason = "intent reads are inactive until T24")]
mod intents;
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "the joined writes are inactive until T24")]
mod joined_changes;
#[allow(dead_code, reason = "stop and dispatch rules are inactive until T24")]
pub(crate) mod joined_controls;
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "the joined reads are inactive until T24")]
mod joined_reads;
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "joined session composition has no entry point until T24"
)]
mod joined_router;
#[cfg(all(test, target_os = "linux"))]
pub(crate) use joined_router::fixture_facts;
#[cfg(target_os = "linux")]
#[allow(unused_imports, reason = "composition is inactive until T24")]
pub(crate) use joined_router::{Composed, HostFacts, HostGlobalConfig, ProbeRun, joined_front};
#[allow(dead_code, reason = "lease changes are inactive until T24")]
mod leases;
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "policy.get and policy.set are inactive until T24")]
mod preapproval;
#[allow(dead_code, reason = "agent.list session entry is inactive until T24")]
mod read_agent_list;
mod read_catalog_reply;
#[allow(dead_code, reason = "goal.list session entry is inactive until T24")]
mod read_goal_list;
#[allow(dead_code, reason = "goal.tasks session entry is inactive until T24")]
mod read_goal_tasks;
mod read_message_inbox;
mod read_message_list;
#[allow(dead_code, reason = "the dispatcher entry is inactive until T24")]
mod session;
#[cfg(target_os = "linux")]
mod settings;
pub(crate) mod work_admission;

#[cfg(test)]
mod tests;

#[cfg(all(test, target_os = "linux"))]
mod joined_session_tests;

#[cfg(all(test, target_os = "linux"))]
type FixtureListenRead = Box<
    dyn for<'s> FnOnce(
            &'s dyn orch_core::store::ReadSnapshot,
        ) -> orch_engine::SnapshotWork<
            's,
            Result<orch_proto::ops::results::ConfigValue, ErrorBody>,
        > + Send,
>;

#[cfg(all(test, target_os = "linux"))]
pub(crate) async fn fixture_remote_status<F>(
    caller: Caller,
    read: impl FnOnce(Caller, FixtureListenRead) -> F,
    files: orch_infra::storage::remote::FileRemoteStore,
    listener: impl FnOnce() -> Option<orch_engine::peer_facade::PeerListenerSnapshot>,
) -> serde_json::Value
where
    F: std::future::Future<
            Output = Result<
                Result<orch_proto::ops::results::ConfigValue, ErrorBody>,
                orch_engine::NativeReadError,
            >,
        >,
{
    let connection = tests::session(CallerKind::Cli, SessionMode::ReadOnly);
    let served = session::Served {
        project: &caller.project,
        lease: None,
        now_ms: 0,
    };
    let request = orch_proto::v3::request::RequestFrame3::decode(
        br#"{"id":1,"req":{"op":"remote.status","args":{}}}"#,
    )
    .expect("decode fixture remote.status");
    let authenticated = session::Authenticated {
        session_id: connection.session_id,
        caller: caller.clone(),
        lease: None,
    };
    let reply =
        joined_reads::AdmittedRead::admit(&served, &connection, Some(&authenticated), &request, 0)
            .expect("admit fixture remote.status")
            .run_remote_status_with(
                read,
                || std::future::ready(files),
                |_| false,
                |_| None,
                listener,
            )
            .await
            .expect("answer fixture remote.status");
    let line = reply.lines().next().expect("remote.status returns a frame");
    let wire: serde_json::Value = serde_json::from_slice(&line).expect("decode fixture reply");
    wire.get("ok").expect("remote.status succeeds").clone()
}

/// A storage-port operation that no request names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonOperation {
    /// Appending run events under the run's lease.
    AppendEvents,
    RenewLease,
    ReleaseLease,
    FinishRun,
    ReadIntents,
    AddIntent,
    FinishIntent,
    DeleteFinishedIntents,
    RecordEventGap,
    PruneEvents,
    /// The owner's read of the scheduler metrics (R57).
    ReadMetrics,
    /// The owner's read of the database status (R72).
    ReadDbStatus,
    /// The owner's verification of the database (R73).
    ReadDbVerify,
    /// The owner's statement over the diagnostic views (R74).
    ReadDbQuery,
    /// The owner's export of the database to a file (R80).
    ExportDatabase,
    /// The owner's standalone backup into the data directory (R75).
    BackupDatabase,
    /// The owner's read of the project's pre-approval policy.
    ReadPolicy,
    /// The owner's change of that policy (R93), never the daemon's own work.
    SetPolicy,
    /// The owner's page of the attention queue (R81).
    ReadAttentionList,
    /// The owner's read of one attention record (R131).
    ReadAttentionItem,
    /// The owner's acknowledgement of one attention record (R54, R81).
    AckAttention,
}

/// What is asked for.
#[derive(Debug, Clone, Copy)]
pub enum Subject<'a> {
    Request(&'a Request),
    /// The composed log stream while live task authority is still inactive.
    /// A served lease may exist even when the connection has no bound lease.
    JoinedLogsFollow {
        request: &'a Request,
        bound_lease: bool,
        served_lease: bool,
    },
    Daemon(DaemonOperation),
}

/// The lease a call is bound to.
#[derive(Debug, Clone, Copy)]
pub struct LeaseState<'a> {
    /// The lease as the daemon holds it now.
    pub current: &'a Lease,
    /// The fencing token the call carries.
    pub lineage: &'a str,
    pub epoch: u64,
    /// Whether the connection is the holder of `current`.
    pub held_by_caller: bool,
}

impl<'a> LeaseState<'a> {
    fn compare(bound: &'a Lease, current: &'a Lease) -> Self {
        Self {
            current,
            lineage: &bound.lineage,
            epoch: bound.epoch,
            held_by_caller: (&bound.task, &bound.agent, &bound.run)
                == (&current.task, &current.agent, &current.run),
        }
    }

    fn is_current(self) -> bool {
        self.held_by_caller
            && self.lineage == self.current.lineage
            && self.epoch == self.current.epoch
    }
}

pub(super) fn same_lease_holder(bound: &Lease, current: &Lease) -> bool {
    LeaseState::compare(bound, current).is_current()
}

/// The trusted inputs of one decision.
#[derive(Debug, Clone, Copy)]
pub struct Authority<'a> {
    /// The project the daemon serves.
    pub project: &'a str,
    /// The authenticated principal and its project.
    pub caller: &'a Caller,
    /// `None` only for the daemon's own work; a request always has one.
    pub session: Option<&'a OpContext>,
    /// Required for a task principal and for a lease-bound operation.
    pub lease: Option<LeaseState<'a>>,
}

/// The row of the matrix an operation is in: who it admits, before the lease,
/// project and session rules of [`authorize`].
#[derive(Debug, Clone, Copy)]
enum Row {
    /// The 1.0 catalogue's owner operations, which an agent's session and the web
    /// server keep (AP3). A later owner-only operation is not one of them.
    CatalogueOwner,
    /// The owner's CLI session and the daemon's own work.
    LocalOwner,
    OwnerAndTask,
    /// Bound to a lease, for its holder.
    OwnerAndWorker,
}

/// Every operation has its row here, by name: there is no default arm, so an
/// operation added to the catalogue does not build until it is given one.
fn row(subject: Subject<'_>) -> Row {
    use DaemonOperation as Port;
    use Request as R;
    use Subject::{Daemon, Request as Wire};
    match subject {
        Subject::JoinedLogsFollow { .. } => Row::OwnerAndTask,
        // A task with attachments has the daemon read the named sources, so it
        // is the owner's alone (E718).
        Wire(R::TaskCreate(args))
            if args
                .attachments
                .as_ref()
                .is_some_and(|sources| !sources.is_empty()) =>
        {
            Row::CatalogueOwner
        }
        // Saying that a remote's closed runs ended is not in the 1.0 catalogue: it
        // is the owner's at the command line (issue 1573). The removal without it
        // keeps its row below.
        Wire(R::RemoteRemove(args)) if args.assume_stopped => Row::LocalOwner,
        // The reads of the 1.0 catalogue.
        Wire(
            R::StatusGet(_)
            | R::StateGet(_)
            | R::UiBootstrap(_)
            | R::TaskList(_)
            | R::TaskGet(_)
            | R::TaskDefinitionGet(_)
            | R::TaskAttachmentRead(_)
            | R::AgentList(_)
            | R::AgentGet(_)
            | R::AgentDefinitionGet(_)
            | R::GoalList(_)
            | R::GoalGet(_)
            | R::GoalTasks(_)
            | R::GoalProgress(_)
            | R::MessageInbox(_)
            | R::MessageList(_)
            | R::ContextGet(_)
            | R::ContextList(_)
            | R::TeamList(_)
            | R::TeamGet(_)
            | R::TeamForAgent(_)
            | R::ConfigGet(_)
            | R::ConfigDefinitionGet(_)
            | R::ConfigGlobalGet(_)
            | R::ConfigGlobalShow(_)
            | R::ConfigPromptModeGet(_)
            | R::RunList(_)
            | R::RunGet(_)
            | R::RunEvents(_)
            | R::RunEventsTail(_)
            | R::RunHistory(_)
            | R::RunTimings(_)
            | R::LogsFollow(_)
            | R::DaemonStatus(_)
            | R::RemoteList(_)
            | R::RemoteStatus(_)
            | R::DoctorRun(_)
            | R::ModelsCatalog(_)
            | R::CatalogAgents(_)
            | R::CatalogTemplates(_)
            | R::OrgList(_)
            | R::OrgTemplateList(_)
            | R::OrgTemplateShow(_)
            | R::OrgTemplateDefinitionGet(_)
            | R::OrgTemplateAgentList(_)
            | R::OrgTemplateAgentDefinitionGet(_)
            | R::UpdateCheck(_)
            // The transport controls of one's own connection.
            | R::Subscribe(_)
            | R::Unsubscribe(_)
            | R::RequestCancel(_)
            // The five writes a task may make; the port stamps the row with the
            // run of the caller it is given.
            | R::TaskCreate(_)
            | R::MessageSend(_)
            | R::MessageBroadcast(_)
            | R::MessageMarkRead(_)
            | R::ContextSet(_),
        ) => Row::OwnerAndTask,
        Wire(
            R::TaskAssign(_)
            | R::TaskCancel(_)
            | R::TaskApprove(_)
            | R::TaskReviewComplete(_)
            | R::TaskReject(_)
            | R::TaskRetry(_)
            | R::TaskDelete(_)
            | R::TaskUpdateFields(_)
            | R::TaskDefinitionApply(_)
            | R::AttachmentStageImage(_)
            | R::AgentCreate(_)
            | R::AgentUpdateFields(_)
            | R::AgentRemove(_)
            | R::AgentEnable(_)
            | R::AgentDisable(_)
            | R::AgentAutonomous(_)
            | R::AgentStop(_)
            | R::AgentDefinitionApply(_)
            | R::GoalCreate(_)
            | R::GoalUpdate(_)
            | R::GoalStatus(_)
            | R::GoalDelete(_)
            | R::ContextDelete(_)
            | R::MaintenanceExpireContext(_)
            | R::TeamCreate(_)
            | R::TeamJoin(_)
            | R::TeamLeave(_)
            | R::TeamAddTask(_)
            | R::TeamRemoveTask(_)
            | R::TeamSetLead(_)
            | R::TeamDisband(_)
            | R::ConfigSet(_)
            | R::ConfigDefinitionApply(_)
            | R::ConfigGlobalSet(_)
            | R::UiPreferencesPatch(_)
            | R::ConfigPromptModeSet(_)
            | R::ConfigPromptModeToggle(_)
            | R::StateCompleteOnboarding(_)
            | R::DispatchSet(_)
            | R::DispatchTick(_)
            | R::DispatchRunTask(_)
            | R::DispatchRunAll(_)
            | R::DispatchUntilTerminal(_)
            | R::DaemonStop(_)
            | R::RemoteAdd(_)
            | R::RemoteRemove(_)
            | R::RemoteListen(_)
            | R::OrgDeploy(_)
            | R::OrgTemplateInit(_)
            | R::OrgTemplateDefinitionApply(_)
            | R::OrgTemplateAgentAdd(_)
            | R::OrgTemplateAgentDefinitionApply(_)
            | R::OrgTemplateAgentDelete(_)
            | R::TransferBegin(_)
            | R::TransferChunk(_)
            | R::TransferFinish(_),
        ) => Row::CatalogueOwner,
        Daemon(
            Port::ReadIntents
            | Port::AddIntent
            | Port::FinishIntent
            | Port::DeleteFinishedIntents
            | Port::RecordEventGap
            | Port::PruneEvents
            | Port::ReadMetrics
            | Port::ReadDbStatus
            | Port::ReadDbVerify
            | Port::ReadDbQuery
            | Port::ExportDatabase
            | Port::BackupDatabase
            | Port::ReadPolicy
            | Port::SetPolicy
            | Port::ReadAttentionList
            | Port::ReadAttentionItem
            | Port::AckAttention,
        ) => Row::LocalOwner,
        Daemon(Port::AppendEvents | Port::RenewLease | Port::ReleaseLease | Port::FinishRun) => {
            Row::OwnerAndWorker
        }
    }
}

/// The row of `subject`, or `None` for an operation the matrix has no entry for.
/// [`row`] gives every operation of this build one, so only a test, standing in
/// for a later operation, gets `None` or a row of its own choosing.
fn entry(subject: Subject<'_>) -> Option<Row> {
    #[cfg(test)]
    if let Some(later) = tests::later_entry() {
        return later;
    }
    Some(row(subject))
}

fn refusal() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::NotPermitted,
        "operation is not permitted for this session",
        Execution::NotExecuted,
    )
}

/// The one decision (R52), made before any admission or storage call. The
/// session's mode and the MCP allowlist only narrow what the matrix admits.
pub fn authorize(authority: &Authority<'_>, subject: Subject<'_>) -> Result<(), ErrorBody> {
    let Some(row) = entry(subject) else {
        return Err(refusal());
    };
    let lease = authority.lease;
    let superseded = lease.is_some_and(|lease| !lease.is_current());
    if authority.caller.project != authority.project || superseded {
        return Err(refusal());
    }
    let admitted = match (&authority.caller.principal, row) {
        (Principal::Owner { .. }, Row::CatalogueOwner | Row::LocalOwner | Row::OwnerAndTask) => {
            true
        }
        (Principal::Owner { .. } | Principal::Worker { .. }, Row::OwnerAndWorker) => {
            lease.is_some()
        }
        // A task's own token must be that of the lease held for its run now.
        (
            Principal::Task {
                task,
                run,
                lineage,
                epoch,
                ..
            },
            Row::OwnerAndTask,
        ) => lease.is_some_and(|LeaseState { current, .. }| {
            current.task == *task
                && current.run == *run
                && current.lineage == *lineage
                && current.epoch == *epoch
        }),
        (Principal::Worker { .. }, Row::CatalogueOwner | Row::LocalOwner | Row::OwnerAndTask)
        | (Principal::Task { .. }, Row::CatalogueOwner | Row::LocalOwner | Row::OwnerAndWorker) => {
            false
        }
    };
    if !admitted {
        return Err(refusal());
    }
    // Apply the CLI restriction to both requests and port calls. Caller kind is
    // client-declared attribution; owner authority comes from the principal.
    if matches!(row, Row::LocalOwner)
        && authority
            .session
            .is_some_and(|context| context.session.caller.kind != CallerKind::Cli)
    {
        return Err(refusal());
    }
    match (subject, authority.session) {
        (Subject::Request(request), Some(session)) => transport::authorize(session, request),
        (
            Subject::JoinedLogsFollow {
                request: request @ Request::LogsFollow(_),
                bound_lease,
                served_lease,
            },
            Some(session),
        ) => {
            // Keep the ordinary matrix and transport refusals ahead of the
            // composed route's local-owner restriction.
            transport::authorize(session, request)?;
            if !matches!(authority.caller.principal, Principal::Owner { .. })
                || bound_lease
                || served_lease
                || lease.is_some()
                || session.session.caller.kind != CallerKind::Cli
            {
                return Err(ErrorBody::new(
                    ErrorCode::NotPermitted,
                    "logs.follow is restricted to the local owner session until live authority is wired",
                    Execution::NotExecuted,
                ));
            }
            Ok(())
        }
        (Subject::Request(_), None) | (Subject::JoinedLogsFollow { .. }, _) => Err(refusal()),
        // A real owner session must set preapproval or acknowledge attention.
        (Subject::Daemon(DaemonOperation::SetPolicy | DaemonOperation::AckAttention), None) => {
            Err(refusal())
        }
        // The daemon's own work has no session.
        (Subject::Daemon(_), None) => Ok(()),
        // No port operation is in an MCP allowlist or open to an agent's
        // context (R54, AP3).
        (Subject::Daemon(operation), Some(context)) => {
            let session = &context.session;
            let reads = matches!(
                operation,
                DaemonOperation::ReadIntents
                    | DaemonOperation::ReadMetrics
                    | DaemonOperation::ReadDbStatus
                    | DaemonOperation::ReadDbVerify
                    | DaemonOperation::ReadDbQuery
                    | DaemonOperation::ReadPolicy
                    | DaemonOperation::ReadAttentionList
                    | DaemonOperation::ReadAttentionItem
            );
            if matches!(session.caller.kind, CallerKind::Mcp | CallerKind::Agent)
                || (session.mode == SessionMode::ReadOnly && !reads)
            {
                return Err(refusal());
            }
            Ok(())
        }
    }
}

/// Validate the ordinary-source input of an already authorized attachment
/// change. Staged tickets have their own source validation.
pub fn validate_ordinary_attachment_client(client: CallerKind) -> Result<(), ErrorBody> {
    match client {
        CallerKind::Cli | CallerKind::Mcp | CallerKind::Agent => Ok(()),
        CallerKind::Tui | CallerKind::Web => Err(refusal()),
    }
}
