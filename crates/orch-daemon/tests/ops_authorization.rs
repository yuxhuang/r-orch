//! The authorization matrix (spec "Authorization matrix", R52 to R54; plan T18) and the
//! dispatch entries of `orch_daemon::ops::protocol3` that enforce it, inactive: test
//! principals against the port's reference storage, and one SQLite case.
//!
//! [`OPERATIONS`] is the expected matrix, written out from the spec and not read from the
//! production match.

mod protocol3_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Principal, UnitOfWork};
use orch_daemon::ops::OpContext;
use orch_daemon::ops::authorization::{
    Authority, DaemonOperation, LeaseState, Subject, authorize, validate_ordinary_attachment_client,
};
use orch_daemon::ops::protocol3::{
    Executed, dispatch_get, dispatch_list, dispatch_reference_change,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use orch_proto::ops::{CATALOGUE, OpClass, Request};
use orch_proto::v3::request::RequestFrame3;
use protocol3_support::*;

// -- the expected matrix ---------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    /// The owner alone.
    Owner,
    /// The owner and a task: the 1.0 reads, three transport controls and five writes.
    Task,
}

const T: Row = Row::Task;
const O: Row = Row::Owner;

/// Every operation of the catalogue, in catalogue order, with arguments that decode.
const OPERATIONS: &[(&str, &str, Row)] = &[
    ("status.get", "{}", T),
    ("state.get", "{}", T),
    ("ui.bootstrap", "{}", T),
    ("task.create", r#"{"title":"synthetic"}"#, T),
    ("task.list", "{}", T),
    ("task.get", r#"{"id":"tsk_1"}"#, T),
    ("task.assign", r#"{"id":"tsk_1","agent_id":"agt_1"}"#, O),
    ("task.cancel", r#"{"id":"tsk_1"}"#, O),
    ("task.approve", r#"{"id":"tsk_1"}"#, O),
    ("task.review_complete", r#"{"id":"tsk_1"}"#, O),
    ("task.reject", r#"{"id":"tsk_1"}"#, O),
    ("task.retry", r#"{"id":"tsk_1"}"#, O),
    ("task.delete", r#"{"id":"tsk_1"}"#, O),
    ("task.update_fields", r#"{"id":"tsk_1"}"#, O),
    ("task.definition.get", r#"{"id":"tsk_1"}"#, T),
    (
        "task.definition.apply",
        r#"{"id":"tsk_1","definition":{"input":{"format":"yaml"},"kind":"update"}}"#,
        O,
    ),
    (
        "task.attachment.read",
        r#"{"task_id":"tsk_1","filename":"a.txt"}"#,
        T,
    ),
    (
        "attachment.stage_image",
        r#"{"input_transfer":"transfer_1","format":"png"}"#,
        O,
    ),
    ("agent.create", r#"{"name":"n","adapter":"shell"}"#, O),
    ("agent.list", "{}", T),
    ("agent.get", r#"{"id":"agt_1"}"#, T),
    ("agent.update_fields", r#"{"id":"agt_1"}"#, O),
    ("agent.remove", r#"{"id":"agt_1"}"#, O),
    ("agent.enable", r#"{"id":"agt_1"}"#, O),
    ("agent.disable", r#"{"id":"agt_1"}"#, O),
    ("agent.autonomous", r#"{"id":"agt_1"}"#, O),
    ("agent.stop", r#"{"id":"agt_1"}"#, O),
    ("agent.definition.get", r#"{"id":"agt_1"}"#, T),
    (
        "agent.definition.apply",
        r#"{"id":"agt_1","definition":{"input":{"format":"yaml"},"kind":"update"}}"#,
        O,
    ),
    ("goal.create", r#"{"title":"synthetic"}"#, O),
    ("goal.list", "{}", T),
    ("goal.get", r#"{"id":"goal_1"}"#, T),
    ("goal.update", r#"{"id":"goal_1"}"#, O),
    ("goal.status", r#"{"id":"goal_1","status":"achieved"}"#, O),
    ("goal.delete", r#"{"id":"goal_1"}"#, O),
    ("goal.tasks", r#"{"id":"goal_1"}"#, T),
    ("goal.progress", r#"{"id":"goal_1"}"#, T),
    (
        "message.send",
        r#"{"from_agent_id":"agt_1","to_agent_id":"agt_2","body":"b"}"#,
        T,
    ),
    (
        "message.broadcast",
        r#"{"from_agent_id":"agt_1","body":"b"}"#,
        T,
    ),
    ("message.inbox", r#"{"agent_id":"agt_1"}"#, T),
    ("message.list", "{}", T),
    (
        "message.mark_read",
        r#"{"agent_id":"agt_1","ids":["msg_1"]}"#,
        T,
    ),
    ("context.set", r#"{"key":"k","value":"v"}"#, T),
    ("context.get", r#"{"key":"k"}"#, T),
    ("context.list", "{}", T),
    ("context.delete", r#"{"key":"k"}"#, O),
    ("maintenance.expire_context", "{}", O),
    ("team.create", r#"{"name":"n","lead_agent_id":"agt_1"}"#, O),
    ("team.list", "{}", T),
    ("team.get", r#"{"id":"team_1"}"#, T),
    ("team.join", r#"{"team_id":"team_1","agent_id":"agt_1"}"#, O),
    (
        "team.leave",
        r#"{"team_id":"team_1","agent_id":"agt_1"}"#,
        O,
    ),
    (
        "team.add_task",
        r#"{"team_id":"team_1","task_id":"tsk_1"}"#,
        O,
    ),
    (
        "team.remove_task",
        r#"{"team_id":"team_1","task_id":"tsk_1"}"#,
        O,
    ),
    (
        "team.set_lead",
        r#"{"team_id":"team_1","agent_id":"agt_1"}"#,
        O,
    ),
    ("team.disband", r#"{"id":"team_1"}"#, O),
    ("team.for_agent", r#"{"agent_id":"agt_1"}"#, T),
    ("config.get", r#"{"key":"k"}"#, T),
    ("config.set", r#"{"key":"k","value":"v"}"#, O),
    ("config.definition.get", "{}", T),
    (
        "config.definition.apply",
        r#"{"definition":{"input":{"format":"yaml"},"kind":"update"}}"#,
        O,
    ),
    ("config.global.get", r#"{"key":"k"}"#, T),
    ("config.global.set", r#"{"key":"k","value":"v"}"#, O),
    ("config.global.show", "{}", T),
    ("ui.preferences.patch", "{}", O),
    ("config.prompt_mode.get", "{}", T),
    ("config.prompt_mode.set", r#"{"mode":"eco"}"#, O),
    ("config.prompt_mode.toggle", "{}", O),
    ("state.complete_onboarding", "{}", O),
    ("run.list", "{}", T),
    ("run.get", r#"{"id":"run_1"}"#, T),
    ("run.events", r#"{"run_id":"run_1"}"#, T),
    ("run.events_tail", r#"{"run_id":"run_1","count":1}"#, T),
    ("run.history", "{}", T),
    ("run.timings", "{}", T),
    ("logs.follow", "{}", T),
    ("dispatch.set", r#"{"dispatch":"on"}"#, O),
    ("dispatch.tick", "{}", O),
    ("dispatch.run_task", r#"{"task_id":"tsk_1"}"#, O),
    ("dispatch.run_all", "{}", O),
    ("dispatch.until_terminal", "{}", O),
    ("daemon.status", "{}", T),
    ("daemon.stop", "{}", O),
    ("remote.add", r#"{"alias":"a","addr":"synthetic"}"#, O),
    ("remote.remove", r#"{"alias":"a"}"#, O),
    ("remote.list", "{}", T),
    ("remote.status", "{}", T),
    ("remote.listen", r#"{"enabled":false}"#, O),
    ("doctor.run", "{}", T),
    ("models.catalog", "{}", T),
    ("catalog.agents", "{}", T),
    ("catalog.templates", "{}", T),
    ("org.list", "{}", T),
    ("org.deploy", r#"{"selector":{}}"#, O),
    ("org.template.list", "{}", T),
    ("org.template.show", r#"{"selector":{}}"#, T),
    ("org.template.init", r#"{"name":"n"}"#, O),
    ("org.template.definition.get", r#"{"selector":{}}"#, T),
    (
        "org.template.definition.apply",
        r#"{"selector":{},"definition":{"input":{"format":"yaml"},"kind":"update"}}"#,
        O,
    ),
    ("org.template.agent.list", r#"{"selector":{}}"#, T),
    (
        "org.template.agent.add",
        r#"{"selector":{},"input":{"format":"yaml"}}"#,
        O,
    ),
    (
        "org.template.agent.definition.get",
        r#"{"selector":{},"agent":"a"}"#,
        T,
    ),
    (
        "org.template.agent.definition.apply",
        r#"{"selector":{},"agent":"a","definition":{"input":{"format":"yaml"},"kind":"update"}}"#,
        O,
    ),
    (
        "org.template.agent.delete",
        r#"{"selector":{},"agent":"a"}"#,
        O,
    ),
    ("update.check", "{}", T),
    ("subscribe", r#"{"stores":[]}"#, T),
    ("unsubscribe", r#"{"subscription":1}"#, T),
    ("request.cancel", r#"{"id":1}"#, T),
    (
        "transfer.begin",
        r#"{"purpose":"document","total_bytes":1}"#,
        O,
    ),
    (
        "transfer.chunk",
        r#"{"token":"transfer_1","n":0,"data_base64":""}"#,
        O,
    ),
    (
        "transfer.finish",
        r#"{"token":"transfer_1","sha256":"00"}"#,
        O,
    ),
];

/// The port operations that are not on the wire, with whether each is bound to a lease.
const DAEMON_OPERATIONS: &[(DaemonOperation, bool)] = &[
    (DaemonOperation::AppendEvents, true),
    (DaemonOperation::RenewLease, true),
    (DaemonOperation::ReleaseLease, true),
    (DaemonOperation::FinishRun, true),
    (DaemonOperation::ReadIntents, false),
    (DaemonOperation::AddIntent, false),
    (DaemonOperation::FinishIntent, false),
    (DaemonOperation::DeleteFinishedIntents, false),
    (DaemonOperation::RecordEventGap, false),
    (DaemonOperation::PruneEvents, false),
    (DaemonOperation::ReadMetrics, false),
    (DaemonOperation::ReadPolicy, false),
    (DaemonOperation::SetPolicy, false),
    (DaemonOperation::ReadDbStatus, false),
    (DaemonOperation::ReadDbVerify, false),
    (DaemonOperation::ReadDbQuery, false),
    (DaemonOperation::ExportDatabase, false),
    (DaemonOperation::BackupDatabase, false),
    (DaemonOperation::ReadAttentionList, false),
    (DaemonOperation::ReadAttentionItem, false),
    (DaemonOperation::AckAttention, false),
];

fn request(name: &str, args: &str) -> Request {
    serde_json::from_str(&format!(r#"{{"op":"{name}","args":{args}}}"#))
        .unwrap_or_else(|error| panic!("{name}: {error}"))
}

// -- principals, sessions and leases ---------------------------------------

fn worker(identity: &str, project: &str) -> Caller {
    Caller {
        principal: Principal::Worker {
            identity: identity.into(),
        },
        project: project.into(),
    }
}

/// The task principal that holds [`lease`].
fn task_holder() -> Caller {
    task_principal("me", "p", "run_1", 2)
}

fn lease() -> Lease {
    Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lin".into(),
        epoch: 2,
        expires_at: T0 + 120_000,
    }
}

fn held(current: &Lease) -> LeaseState<'_> {
    LeaseState {
        current,
        lineage: &current.lineage,
        epoch: current.epoch,
        held_by_caller: true,
    }
}

fn session(kind: CallerKind, mode: SessionMode) -> OpContext {
    OpContext::new(Session {
        caller: SessionCaller {
            kind,
            agent_id: None,
            pid: None,
        },
        mode,
    })
}

/// The local owner's command line, which the matrix does not narrow.
fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::Normal)
}

fn authority<'a>(
    caller: &'a Caller,
    session: &'a OpContext,
    lease: Option<LeaseState<'a>>,
) -> Authority<'a> {
    Authority {
        project: "p",
        caller,
        session: Some(session),
        lease,
    }
}

fn not_permitted(result: Result<(), ErrorBody>, what: &str) {
    let error = result.expect_err(what);
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::NotPermitted, Execution::NotExecuted),
        "{what}"
    );
}

const REFUSED: &str = "operation is not permitted for this session";
const LOGS_LOCAL_OWNER: &str =
    "logs.follow is restricted to the local owner session until live authority is wired";
const CALLER_KINDS: [CallerKind; 5] = [
    CallerKind::Cli,
    CallerKind::Tui,
    CallerKind::Web,
    CallerKind::Mcp,
    CallerKind::Agent,
];
const SESSION_MODES: [SessionMode; 3] = [
    SessionMode::Normal,
    SessionMode::ReadOnly,
    SessionMode::AllowDestructive,
];

fn matrix_refusal(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::NotPermitted, message, Execution::NotExecuted)
}

#[track_caller]
fn same_decision(
    before: Result<(), ErrorBody>,
    after: Result<(), ErrorBody>,
    expected_refusal: Option<&str>,
    case: std::fmt::Arguments<'_>,
) {
    let expected = expected_refusal.map_or(Ok(()), |message| Err(matrix_refusal(message)));
    assert_eq!(before, expected, "before: {case}");
    assert_eq!(after, expected, "after: {case}");
}

fn logs_before(
    authority: &Authority<'_>,
    request: &Request,
    kind: CallerKind,
    bound: bool,
    served: bool,
) -> Result<(), ErrorBody> {
    authorize(authority, Subject::Request(request))?;
    if matches!(authority.caller.principal, Principal::Owner { .. })
        && !bound
        && !served
        && kind == CallerKind::Cli
    {
        Ok(())
    } else {
        Err(matrix_refusal(LOGS_LOCAL_OWNER))
    }
}

#[test]
fn switched_off_authorization_preserves_effective_decisions() {
    let current = lease();
    let holder = held(&current);
    let stale = LeaseState {
        epoch: holder.epoch - 1,
        ..holder
    };
    let standard = Some(REFUSED);
    let logs = request("logs.follow", "{}");
    let export = Subject::Daemon(DaemonOperation::ExportDatabase);
    let attachments = [
        ("task.create", r#""title":"invented""#),
        ("task.update_fields", r#""id":"tsk_1""#),
    ];
    let callers = [
        ("owner", owner("me", "p")),
        ("worker", worker("w", "p")),
        ("task", task_holder()),
        ("foreign owner", owner("me", "other")),
    ];
    let leases = [
        (false, false, None, "neither"),
        (false, true, None, "served only"),
        (true, true, Some(holder), "both current"),
        (true, true, Some(stale), "stale binding"),
    ];
    for kind in CALLER_KINDS {
        for mode in SESSION_MODES {
            let connection = session(kind, mode);
            for (principal, caller) in &callers {
                let is_owner = *principal == "owner";
                for (bound, served, lease, label) in leases {
                    let authority = authority(caller, &connection, lease);
                    let expected = if kind == CallerKind::Mcp
                        || label == "stale binding"
                        || !(is_owner || (*principal == "task" && lease.is_some()))
                    {
                        standard
                    } else if !is_owner || kind != CallerKind::Cli || bound || served {
                        Some(LOGS_LOCAL_OWNER)
                    } else {
                        None
                    };
                    same_decision(
                        logs_before(&authority, &logs, kind, bound, served),
                        authorize(
                            &authority,
                            Subject::JoinedLogsFollow {
                                request: &logs,
                                bound_lease: bound,
                                served_lease: served,
                            },
                        ),
                        expected,
                        format_args!("logs.follow {principal} {kind:?} {mode:?} {label}"),
                    );
                }

                let unbound = authority(caller, &connection, None);
                let writing = mode != SessionMode::ReadOnly;
                let before = if kind == CallerKind::Cli {
                    authorize(&unbound, export)
                } else {
                    Err(matrix_refusal(REFUSED))
                };
                same_decision(
                    before,
                    authorize(&unbound, export),
                    (!(is_owner && kind == CallerKind::Cli && writing)).then_some(REFUSED),
                    format_args!("db.export {principal} {kind:?} {mode:?}"),
                );

                for (name, fields) in attachments {
                    for (source, path) in [
                        ("ordinary", "/invented/source.png"),
                        ("staged ticket", "/invented/staged/ticket.png"),
                    ] {
                        let request = request(
                            name,
                            &format!(r#"{{{fields},"attachments":[{{"utf8":"{path}"}}]}}"#),
                        );
                        let subject = Subject::Request(&request);
                        let ordinary = source == "ordinary";
                        let lease = (*principal == "task").then_some(holder);
                        let authority = authority(caller, &connection, lease);
                        let before = authorize(&authority, subject).and_then(|()| {
                            if ordinary && matches!(kind, CallerKind::Tui | CallerKind::Web) {
                                Err(matrix_refusal(REFUSED))
                            } else {
                                Ok(())
                            }
                        });
                        let after = authorize(&authority, subject).and_then(|()| {
                            if ordinary {
                                validate_ordinary_attachment_client(kind)
                            } else {
                                Ok(())
                            }
                        });
                        let expected = (!is_owner
                            || !writing
                            || (kind == CallerKind::Mcp && name == "task.update_fields")
                            || (ordinary && matches!(kind, CallerKind::Tui | CallerKind::Web)))
                        .then_some(REFUSED);
                        same_decision(
                            before,
                            after,
                            expected,
                            format_args!("{name} {source} {principal} {kind:?} {mode:?}",),
                        );
                    }
                }
            }
        }
    }
}

// -- the matrix ------------------------------------------------------------

#[test]
fn every_operation_has_a_row_for_every_principal_kind() {
    let listed: Vec<&str> = OPERATIONS.iter().map(|(name, ..)| *name).collect();
    let catalogue: Vec<&str> = CATALOGUE.iter().map(|(name, _)| *name).collect();
    assert_eq!(listed, catalogue);

    let (cli, current) = (cli(), lease());
    let owner = owner("me", "p");
    let worker = worker("w", "p");
    let task = task_holder();
    for (name, args, row) in OPERATIONS {
        let request = request(name, args);
        let ask =
            |caller, lease| authorize(&authority(caller, &cli, lease), Subject::Request(&request));
        ask(&owner, None).unwrap_or_else(|_| panic!("the owner is refused {name}"));
        not_permitted(ask(&worker, Some(held(&current))), name);
        let by_task = ask(&task, Some(held(&current)));
        match row {
            Row::Task => by_task.unwrap_or_else(|_| panic!("a task is refused {name}")),
            Row::Owner => not_permitted(by_task, name),
        }
    }
}

#[test]
fn worker_is_refused_what_the_matrix_denies() {
    let (cli, current) = (cli(), lease());
    let worker = worker("w", "p");
    let with_lease = authority(&worker, &cli, Some(held(&current)));
    for (name, args, _) in OPERATIONS {
        let request = request(name, args);
        not_permitted(authorize(&with_lease, Subject::Request(&request)), name);
    }
    for (operation, lease_bound) in DAEMON_OPERATIONS {
        let result = authorize(&with_lease, Subject::Daemon(*operation));
        if *lease_bound {
            result.unwrap_or_else(|_| panic!("the holder is refused {operation:?}"));
        } else {
            not_permitted(result, &format!("{operation:?}"));
        }
    }
}

#[test]
fn task_is_refused_what_the_matrix_denies() {
    let (cli, current) = (cli(), lease());
    let task = task_holder();
    let with_lease = authority(&task, &cli, Some(held(&current)));
    let mut refused = 0;
    for (name, args, row) in OPERATIONS {
        if *row == Row::Owner {
            let request = request(name, args);
            not_permitted(authorize(&with_lease, Subject::Request(&request)), name);
            refused += 1;
        }
    }
    assert_eq!(refused, 56);
    // Not even for the lease it holds.
    for (operation, _) in DAEMON_OPERATIONS {
        not_permitted(
            authorize(&with_lease, Subject::Daemon(*operation)),
            &format!("{operation:?}"),
        );
    }
}

fn every_subject(requests: &[Request]) -> impl Iterator<Item = Subject<'_>> {
    requests.iter().map(Subject::Request).chain(
        DAEMON_OPERATIONS
            .iter()
            .map(|(operation, _)| Subject::Daemon(*operation)),
    )
}

fn every_request() -> Vec<Request> {
    OPERATIONS
        .iter()
        .map(|(name, args, _)| request(name, args))
        .collect()
}

#[test]
fn another_project_is_refused() {
    let (cli, current, requests) = (cli(), lease(), every_request());
    for caller in [
        owner("me", "q"),
        worker("w", "q"),
        task_principal("me", "q", "run_1", 2),
    ] {
        let elsewhere = authority(&caller, &cli, Some(held(&current)));
        for subject in every_subject(&requests) {
            not_permitted(authorize(&elsewhere, subject), &format!("{subject:?}"));
        }
    }
}

#[test]
fn stale_future_other_lineage_and_unheld_leases_are_refused() {
    let (cli, current, requests) = (cli(), lease(), every_request());
    let good = held(&current);
    let bad = [
        LeaseState { epoch: 1, ..good },
        LeaseState { epoch: 3, ..good },
        LeaseState {
            lineage: "before-restore",
            ..good
        },
        LeaseState {
            held_by_caller: false,
            ..good
        },
    ];
    for caller in [owner("me", "p"), worker("w", "p"), task_holder()] {
        for state in bad {
            let stale = authority(&caller, &cli, Some(state));
            for subject in every_subject(&requests) {
                not_permitted(authorize(&stale, subject), &format!("{subject:?}"));
            }
        }
    }
}

#[test]
fn a_lease_bound_operation_needs_its_lease() {
    let cli = cli();
    for caller in [owner("me", "p"), worker("w", "p")] {
        let without = authority(&caller, &cli, None);
        for (operation, lease_bound) in DAEMON_OPERATIONS {
            if *lease_bound {
                not_permitted(
                    authorize(&without, Subject::Daemon(*operation)),
                    &format!("{operation:?}"),
                );
            }
        }
    }
}

#[test]
fn a_task_principal_is_refused_without_its_own_current_lease() {
    let (cli, requests) = (cli(), every_request());
    let task = task_holder();
    let others = [
        Lease {
            task: "tsk_2".into(),
            ..lease()
        },
        Lease {
            run: "run_2".into(),
            ..lease()
        },
        // The task's lease has moved on: the principal's own token is stale.
        Lease {
            epoch: 3,
            ..lease()
        },
        Lease {
            lineage: "after-restore".into(),
            ..lease()
        },
    ];
    let without = authority(&task, &cli, None);
    for subject in every_subject(&requests) {
        not_permitted(authorize(&without, subject), &format!("{subject:?}"));
    }
    for other in &others {
        let stale = authority(&task, &cli, Some(held(other)));
        for subject in every_subject(&requests) {
            not_permitted(authorize(&stale, subject), &format!("{subject:?}"));
        }
    }
}

#[test]
fn owner_only_operations_are_refused_to_mcp_and_agent_context() {
    let (owner, current) = (owner("me", "p"), lease());
    let restricted = [
        session(CallerKind::Agent, SessionMode::Normal),
        session(CallerKind::Mcp, SessionMode::Normal),
        session(CallerKind::Mcp, SessionMode::ReadOnly),
        session(CallerKind::Mcp, SessionMode::AllowDestructive),
    ];
    let cli = cli();
    for (operation, _) in DAEMON_OPERATIONS {
        let what = format!("{operation:?}");
        let subject = Subject::Daemon(*operation);
        for session in &restricted {
            not_permitted(
                authorize(&authority(&owner, session, Some(held(&current))), subject),
                &what,
            );
        }
        // The owner's own command line, and the daemon's own work, which has no session
        // and never sets preapproval (R93).
        let mut allowed = authority(&owner, &cli, Some(held(&current)));
        authorize(&allowed, subject).expect(&what);
        allowed.session = None;
        if matches!(
            operation,
            DaemonOperation::SetPolicy | DaemonOperation::AckAttention
        ) {
            not_permitted(authorize(&allowed, subject), &what);
        } else {
            authorize(&allowed, subject).expect(&what);
        }
    }
}

/// R93: the change is admitted to the served project's owner at the command line, in a
/// session that may write, with or without a held lease, and to nobody else.
#[test]
fn only_the_owner_sets_preapproval() {
    let (current, set) = (lease(), Subject::Daemon(DaemonOperation::SetPolicy));
    for caller in [
        owner("me", "p"),
        owner("me", "q"),
        worker("w", "p"),
        task_holder(),
    ] {
        let local = caller.project == "p" && matches!(caller.principal, Principal::Owner { .. });
        for kind in [
            CallerKind::Cli,
            CallerKind::Tui,
            CallerKind::Web,
            CallerKind::Agent,
            CallerKind::Mcp,
        ] {
            for mode in [
                SessionMode::Normal,
                SessionMode::ReadOnly,
                SessionMode::AllowDestructive,
            ] {
                let connection = session(kind, mode);
                for lease in [None, Some(held(&current))] {
                    let what = format!("{caller:?}, {kind:?}, {mode:?}, lease {}", lease.is_some());
                    let result = authorize(&authority(&caller, &connection, lease), set);
                    if local && kind == CallerKind::Cli && mode != SessionMode::ReadOnly {
                        result.unwrap_or_else(|_| panic!("refused: {what}"));
                    } else {
                        not_permitted(result, &what);
                    }
                }
            }
        }
    }
    // The daemon's own work is no owner session.
    let (owner, cli) = (owner("me", "p"), cli());
    let own = Authority {
        session: None,
        ..authority(&owner, &cli, None)
    };
    not_permitted(authorize(&own, set), "the daemon's own work");
}

#[test]
fn a_read_only_session_changes_nothing_through_a_port_operation() {
    let (owner, current) = (owner("me", "p"), lease());
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    for (operation, _) in DAEMON_OPERATIONS {
        let result = authorize(
            &authority(&owner, &read_only, Some(held(&current))),
            Subject::Daemon(*operation),
        );
        if matches!(
            operation,
            DaemonOperation::ReadIntents
                | DaemonOperation::ReadMetrics
                | DaemonOperation::ReadPolicy
                | DaemonOperation::ReadDbStatus
                | DaemonOperation::ReadDbVerify
                | DaemonOperation::ReadDbQuery
                | DaemonOperation::ReadAttentionList
                | DaemonOperation::ReadAttentionItem
        ) {
            result.expect("a read");
        } else {
            not_permitted(result, &format!("{operation:?}"));
        }
    }
}

#[test]
fn session_modes_and_the_mcp_allowlist_still_narrow_the_owner() {
    let owner = owner("me", "p");
    let create = request("task.create", r#"{"title":"synthetic"}"#);
    let read = request("status.get", "{}");
    let hidden = request("state.get", "{}");
    let cancel = request("task.cancel", r#"{"id":"tsk_1"}"#);
    let force = request(
        "goal.status",
        r#"{"id":"goal_1","status":"achieved","force":true}"#,
    );
    let clipboard = request(
        "transfer.begin",
        r#"{"purpose":"clipboard_image","total_bytes":1}"#,
    );
    let ask = |session: &OpContext, request: &Request| {
        authorize(&authority(&owner, session, None), Subject::Request(request))
    };
    for mode in [
        SessionMode::Normal,
        SessionMode::ReadOnly,
        SessionMode::AllowDestructive,
    ] {
        let mcp = session(CallerKind::Mcp, mode);
        ask(&mcp, &read).expect("an exposed read");
        not_permitted(ask(&mcp, &hidden), "not in the MCP allowlist");
        not_permitted(ask(&mcp, &clipboard), "clipboard over MCP");
        assert_eq!(ask(&mcp, &create).is_ok(), mode != SessionMode::ReadOnly);
        let destructive = mode == SessionMode::AllowDestructive;
        assert_eq!(ask(&mcp, &cancel).is_ok(), destructive, "{mode:?}");
        assert_eq!(ask(&mcp, &force).is_ok(), destructive, "{mode:?}");
    }
    not_permitted(
        ask(&session(CallerKind::Cli, SessionMode::ReadOnly), &create),
        "read only",
    );
    // AP3: an agent's session stays an owner session for the 1.0 catalogue.
    ask(&session(CallerKind::Agent, SessionMode::Normal), &cancel).expect("agent context");
}

/// AP3 preserves the 1.0 catalogue for agent sessions. The daemon-owned state spec
/// preserves it for CLI, TUI and web sessions. Read-only mode still narrows each.
#[test]
fn every_1_0_operation_keeps_its_owner_sessions() {
    // Later operations declare their own session rules (R54).
    assert_eq!(OPERATIONS.len(), 111);
    let listed: Vec<_> = OPERATIONS.iter().map(|(name, ..)| *name).collect();
    let catalogue: Vec<_> = CATALOGUE.iter().map(|(name, _)| *name).collect();
    assert_eq!(listed, catalogue);

    let owner = owner("me", "p");
    let mut wrong = Vec::new();
    for ((name, args, _), (_, class)) in OPERATIONS.iter().zip(CATALOGUE) {
        let request = request(name, args);
        let in_read_only = *class == OpClass::Read
            || matches!(*name, "subscribe" | "unsubscribe" | "request.cancel");
        for kind in [
            CallerKind::Cli,
            CallerKind::Tui,
            CallerKind::Web,
            CallerKind::Agent,
        ] {
            for mode in [
                SessionMode::Normal,
                SessionMode::ReadOnly,
                SessionMode::AllowDestructive,
            ] {
                let connection = session(kind, mode);
                let result = authorize(
                    &authority(&owner, &connection, None),
                    Subject::Request(&request),
                );
                let expected = if mode != SessionMode::ReadOnly || in_read_only {
                    Ok(())
                } else {
                    Err((ErrorCode::NotPermitted, Execution::NotExecuted))
                };
                let actual = result.map_err(|error| (error.code, error.execution));
                if actual != expected {
                    wrong.push(format!(
                        "{name}, {kind:?}, {mode:?}: {actual:?}, expected {expected:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Issue 1573: confirming that a remote's closed runs ended is the local owner's alone.
/// The removal without the confirmation stays in the 1.0 catalogue (AP3).
#[test]
fn only_the_local_owner_confirms_a_remote_removal() {
    let current = lease();
    let confirmed = request("remote.remove", r#"{"alias":"a","assume_stopped":true}"#);
    let plain = request("remote.remove", r#"{"alias":"a"}"#);
    for (what, caller) in [
        ("owner", owner("me", "p")),
        ("foreign owner", owner("me", "q")),
        ("worker", worker("w", "p")),
        ("bound task", task_holder()),
    ] {
        let local = what == "owner";
        for kind in CALLER_KINDS {
            for mode in SESSION_MODES {
                let connection = session(kind, mode);
                let from = authority(&caller, &connection, Some(held(&current)));
                let case = format!("{what} {kind:?} {mode:?}");
                let writing = mode != SessionMode::ReadOnly;

                let result = authorize(&from, Subject::Request(&confirmed));
                if local && kind == CallerKind::Cli && writing {
                    result.unwrap_or_else(|_| panic!("refused: {case}"));
                } else {
                    not_permitted(result, &case);
                }

                // MCP is not offered the removal in either form.
                let result = authorize(&from, Subject::Request(&plain));
                if local && kind != CallerKind::Mcp && writing {
                    result.unwrap_or_else(|_| panic!("refused the plain removal: {case}"));
                } else {
                    not_permitted(result, &case);
                }
            }
        }
    }
}

#[test]
fn a_wire_request_without_a_session_is_refused() {
    let owner = owner("me", "p");
    let request = request("status.get", "{}");
    let no_session = Authority {
        project: "p",
        caller: &owner,
        session: None,
        lease: None,
    };
    not_permitted(
        authorize(&no_session, Subject::Request(&request)),
        "no session",
    );
}

// -- the dispatch entries --------------------------------------------------

fn counting_change(
    runs: &Arc<AtomicUsize>,
) -> impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<String> + Send + 'static {
    let runs = Arc::clone(runs);
    move |_| {
        runs.fetch_add(1, Ordering::SeqCst);
        Ok("null".into())
    }
}

fn keyed_frame(name: &str, args: &str) -> RequestFrame3 {
    keyed(KEY, &format!(r#"{{"op":"{name}","args":{args}}}"#))
}

fn refused<T: std::fmt::Debug>(result: Result<T, ErrorBody>, what: &str) {
    not_permitted(result.map(|value| panic!("{what}: {value:?}")), what);
}

#[tokio::test]
async fn a_refused_change_touches_no_storage() {
    let storage = Counting::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let (cli, current) = (cli(), lease());
    let worker = worker("w", "p");
    let task = task_holder();
    let elsewhere = owner("me", "q");
    let mut asked = 0;
    for ((name, args, row), (_, class)) in OPERATIONS.iter().zip(CATALOGUE) {
        if !matches!(class, OpClass::Mutate | OpClass::Destructive) {
            continue;
        }
        let frame = keyed_frame(name, args);
        let mut callers = vec![&worker, &elsewhere];
        if *row == Row::Owner {
            callers.push(&task);
        }
        for caller in callers {
            let result = dispatch_reference_change(
                &*storage,
                &authority(caller, &cli, Some(held(&current))),
                &frame,
                T0,
                counting_change(&runs),
            )
            .await;
            refused(result, name);
            asked += 1;
        }
    }
    assert!(asked > 100, "{asked}");
    assert_eq!(storage.touches(), 0);
    assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_refused_principal_gets_no_stored_result() {
    let storage = Counting::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let (cli, current) = (cli(), lease());
    let frame = keyed_frame("task.create", r#"{"title":"synthetic"}"#);
    let task = task_holder();
    let applied = dispatch_reference_change(
        &*storage,
        &authority(&task, &cli, Some(held(&current))),
        &frame,
        T0,
        counting_change(&runs),
    )
    .await
    .unwrap();
    assert!(matches!(applied, Executed::Applied(_)));
    let owner = owner("me", "p");
    dispatch_reference_change(
        &*storage,
        &authority(&owner, &cli, None),
        &frame,
        T0,
        counting_change(&runs),
    )
    .await
    .unwrap();
    let touched = storage.touches();

    // The same key and body: a worker with the owner's identity, whose key scope is the
    // owner's, and the task once its lease has moved on.
    let impostor = worker("me", "p");
    let moved = Lease {
        epoch: 3,
        ..lease()
    };
    for (what, caller, state) in [
        ("a worker with the owner's identity", &impostor, None),
        ("a superseded task", &task, Some(held(&moved))),
    ] {
        let result = dispatch_reference_change(
            &*storage,
            &authority(caller, &cli, state),
            &frame,
            T0 + 1,
            counting_change(&runs),
        )
        .await;
        refused(result, what);
    }
    assert_eq!(storage.touches(), touched);
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    // The control: the holder still gets its own result.
    let replay = dispatch_reference_change(
        &*storage,
        &authority(&task, &cli, Some(held(&current))),
        &frame,
        T0 + 1,
        counting_change(&runs),
    )
    .await
    .unwrap();
    assert!(matches!(replay, Executed::Replayed(Some(_))));
}

#[tokio::test]
async fn a_refused_read_touches_no_storage() {
    let storage = Counting::new();
    let cli = cli();
    let worker = worker("w", "p");
    let elsewhere = owner("me", "q");
    let get = frame(r#"{"op":"task.get","args":{"id":"tsk_1"}}"#);
    let list = frame(r#"{"op":"task.list","args":{}}"#);
    for caller in [&worker, &elsewhere] {
        let from = authority(caller, &cli, None);
        refused(dispatch_get(&*storage, &from, &get).await, "get");
        refused(dispatch_list(&*storage, &from, &list).await, "list");
    }
    assert_eq!(storage.touches(), 0);
}

#[tokio::test]
async fn an_allowed_read_reads_the_entity_its_operation_names() {
    let storage = Counting::new();
    let owner = owner("me", "p");
    create_task(&*storage, &owner, "tsk_1").await;
    let (cli, current) = (cli(), lease());
    let task = task_holder();
    let get = frame(r#"{"op":"task.get","args":{"id":"tsk_1"}}"#);
    let list = frame(r#"{"op":"task.list","args":{}}"#);
    for from in [
        authority(&owner, &cli, None),
        authority(&task, &cli, Some(held(&current))),
    ] {
        let got = dispatch_get(&*storage, &from, &get).await.unwrap().unwrap();
        assert_eq!(got.entity["id"], "tsk_1");
        let page = dispatch_list(&*storage, &from, &list).await.unwrap();
        assert_eq!(page.items.len(), 1);
    }
    // The other single-entity reads find their own kind, which holds nothing here.
    let from = authority(&owner, &cli, None);
    for req in [
        r#"{"op":"goal.get","args":{"id":"tsk_1"}}"#,
        r#"{"op":"agent.get","args":{"id":"tsk_1"}}"#,
        r#"{"op":"team.get","args":{"id":"tsk_1"}}"#,
        r#"{"op":"run.get","args":{"id":"tsk_1"}}"#,
        r#"{"op":"context.get","args":{"key":"tsk_1"}}"#,
    ] {
        let got = dispatch_get(&*storage, &from, &frame(req)).await.unwrap();
        assert!(got.is_none(), "{req}");
    }
    // An operation that names no single entity reads nothing.
    let touched = storage.touches();
    let error = dispatch_get(&*storage, &from, &list).await.unwrap_err();
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::InvalidArguments, Execution::NotExecuted)
    );
    assert_eq!(storage.touches(), touched);
}

#[tokio::test]
async fn no_other_operation_sets_preapproval() {
    use orch_core::store::{ConfigEntry, Entity, EntityKind, Lane, Storage, StorageExt};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    use orch_proto::v3::request::RequestError;
    use serde_json::{Value, json};

    let root = tempfile::tempdir().expect("an invented project");
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .expect("acquire the project's private data directory");
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .expect("open the invented SQLite store");
    let owner = owner("fixture-owner", "p");
    let make_policy = |on: bool| {
        Entity::Config(ConfigEntry {
            key: "preapproval".into(),
            value: on.to_string(),
        })
    };
    let seeded = storage
        .transaction(owner.clone(), Lane::Entities, move |unit| {
            let initial = unit.create(make_policy(true))?;
            unit.update(make_policy(false), initial.revision)
        })
        .await
        .expect("seed a policy at a noninitial revision");

    assert!(
        OPERATIONS
            .iter()
            .map(|(name, ..)| *name)
            .eq(CATALOGUE.iter().map(|(name, _)| *name)),
        "exercise every catalogue entry in order"
    );
    for (name, args, _) in OPERATIONS {
        let mut args: Value = serde_json::from_str(args).expect("valid fixture arguments");
        let mut wire = json!({"id": 1, "req": {"op": name, "args": args}});
        let clean = RequestFrame3::parse(&wire.to_string())
            .unwrap_or_else(|error| panic!("{name}: clean fixture did not decode: {error}"));
        assert_eq!(clean.req.name(), *name);

        // The ordinary catalogue has no policy.set. Its closed argument
        // types must refuse this member before routing any operation.
        args["preapproval"] = json!(true);
        wire["req"]["args"] = args;
        assert_eq!(
            RequestFrame3::parse(&wire.to_string()),
            Err(RequestError::Arguments),
            "{name}"
        );
        let snapshot = storage
            .read(owner.clone())
            .await
            .expect("open a fresh snapshot");
        let policy = snapshot
            .get(EntityKind::Config, "preapproval")
            .await
            .expect("read the policy row");
        assert_eq!(policy.as_ref(), Some(&seeded), "{name}");
    }
    storage.close().await.expect("close the invented store");
}

mod sqlite {
    use super::*;
    use orch_daemon::ops::protocol3::dispatch_change;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    #[tokio::test]
    async fn a_refused_change_leaves_no_row_and_no_key() {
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
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let cli = cli();
        let frame = keyed_frame("task.assign", r#"{"id":"tsk_1","agent_id":"agt_1"}"#);
        let create = |unit: &mut dyn UnitOfWork| {
            unit.create(orch_core::store::Entity::Task(Box::new(task("tsk_1"))))?;
            Ok("\"created\"".to_owned())
        };
        let impostor = worker("me", "p");
        let result = dispatch_change(
            &storage,
            &authority(&impostor, &cli, None),
            &frame,
            T0,
            create,
        )
        .await;
        refused(result, "a worker");
        let owner = owner("me", "p");
        assert!(task_ids(&storage, &owner).await.is_empty());
        // Had the refusal stored the key, this would be a replay.
        let applied = dispatch_change(
            &storage,
            &authority(&owner, &cli, None),
            &frame,
            T0 + 1,
            create,
        )
        .await
        .unwrap();
        assert_eq!(applied, Executed::Applied("\"created\"".into()));
        assert_eq!(task_ids(&storage, &owner).await, ["tsk_1"]);
        storage.close().await.unwrap();
    }
}
