mod agent_env;
mod agent_list;
#[cfg(target_os = "linux")]
mod combined_db;
mod context_list;
mod goal_list;
mod goal_tasks;
mod message_inbox;
mod message_list;
mod message_replay;
#[cfg(target_os = "linux")]
mod prune_served;
mod reader_matrix;

use std::cell::Cell;
use std::sync::{Arc, Mutex};

use orch_core::scheduler::{Request as ScheduleRequest, SchedulerView};
use orch_core::store::intents::IntentPayload;
use orch_core::store::leases::{ClaimOutcome, LEASE_MS, Lease, NewLease};
use orch_core::store::{
    self, Caller, CommitEvidence, Entity, Lane, Principal, ReadSnapshot, Storage, StorageExt,
    WriteWork,
};
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::{SystemMonotonic, TickRecorder, TickSample};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use orch_proto::ops::{OpClass, Request};
use orch_proto::v3::page::{Cursor, Page};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;
use serde_json::{Value, json};

use super::session::{self, Authenticated, MetricsBinding, Served, enter};
use super::{Authority, DaemonOperation, OpContext, Row, Subject};
use crate::ops::protocol3::{Executed, ReadReply, dispatch_list_reply, dispatch_reference_change};

pub(super) const PROJECT: &str = "project";

pub(super) fn owner(project: &str) -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "owner".into(),
        },
        project: project.into(),
    }
}

pub(super) fn worker() -> Caller {
    Caller {
        principal: Principal::Worker {
            identity: "worker".into(),
        },
        project: PROJECT.into(),
    }
}

pub(super) fn task() -> Caller {
    Caller {
        principal: Principal::Task {
            identity: "task".into(),
            task: "tsk_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
        },
        project: PROJECT.into(),
    }
}

pub(super) fn session(kind: CallerKind, mode: SessionMode) -> OpContext {
    OpContext::new(Session {
        caller: SessionCaller {
            kind,
            agent_id: None,
            pid: None,
        },
        mode,
    })
}

pub(super) fn authority<'a>(caller: &'a Caller, session: &'a OpContext) -> Authority<'a> {
    Authority {
        project: PROJECT,
        caller,
        session: Some(session),
        lease: None,
    }
}

pub(super) fn assert_refused<T: std::fmt::Debug>(result: Result<T, ErrorBody>) {
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::NotPermitted);
    assert_eq!(error.execution, Execution::NotExecuted);
}

pub(super) fn storages(root: &tempfile::TempDir) -> [Box<dyn Storage>; 2] {
    let data = DataDir::acquire(
        &root.path().join("sqlite"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    [
        Box::new(FileStorage::new(root.path().join("files"))),
        Box::new(SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()),
    ]
}

/// The lease of `tsk_1` and `agt_1`, claimed through the port.
pub(super) async fn claim(storage: &dyn Storage, run: &'static str, now_ms: i64) -> Lease {
    let result = storage
        .transaction(owner(PROJECT), Lane::Claims, move |unit| {
            unit.claim_lease(
                &NewLease {
                    task: "tsk_1".into(),
                    agent: "agt_1".into(),
                    run: run.into(),
                },
                now_ms,
            )
        })
        .await
        .unwrap();
    let ClaimOutcome::Granted(lease) = result else {
        panic!("expected to claim the lease, got {result:?}");
    };
    lease
}

/// Authorization refusals must never reach a port entry.
pub(super) struct Untouched;

#[async_trait::async_trait]
impl Storage for Untouched {
    async fn read(&self, _: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        panic!("opened a snapshot for a refused call");
    }

    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> store::Result<()> {
        panic!("admitted a write for a refused call");
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        panic!("admitted a daemon-owned write for a refused call");
    }
}

// -- the dispatcher entry ----------------------------------------------------

const NOW: i64 = 1_000;

fn request(name: &str, args: &str) -> Request {
    serde_json::from_str(&format!(r#"{{"op":"{name}","args":{args}}}"#)).unwrap()
}

fn a_read() -> Request {
    request("task.list", "{}")
}

/// A write the matrix admits for the owner and for a task.
fn a_write() -> Request {
    request("context.set", r#"{"key":"k","value":"v"}"#)
}

fn an_owner_write() -> Request {
    request("task.assign", r#"{"id":"tsk_1","agent_id":"agt_1"}"#)
}

/// The lease [`task`] is the principal of.
fn held_lease() -> Lease {
    Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    }
}

fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::Normal)
}

fn authenticated(connection: &OpContext, caller: Caller, lease: Option<Lease>) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller,
        lease,
    }
}

fn served(lease: Option<&Lease>) -> Served<'_> {
    Served {
        project: PROJECT,
        lease,
        now_ms: NOW,
    }
}

/// The entry refuses `subject` and never calls its opener.
#[track_caller]
fn assert_never_opens(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    subject: Subject<'_>,
    what: &str,
) {
    let mut opened = 0;
    let result = enter(served, connection, authenticated, subject, |_| opened += 1);
    assert_eq!(opened, 0, "{what}: {subject:?} opened storage");
    assert_refused(result);
}

/// A read, a write and a lease-bound port call all stop before the opener.
#[track_caller]
fn assert_nothing_opens(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    what: &str,
) {
    let (read, write) = (a_read(), a_write());
    for subject in [
        Subject::Request(&read),
        Subject::Request(&write),
        Subject::Daemon(DaemonOperation::RenewLease),
    ] {
        assert_never_opens(served, connection, authenticated, subject, what);
    }
}

#[test]
fn an_absent_or_mismatched_session_opens_no_store() {
    let current = held_lease();
    let served = served(Some(&current));
    let connection = cli();
    assert_nothing_opens(&served, &connection, None, "no authenticated session");

    let elsewhere = authenticated(&cli(), owner(PROJECT), Some(current.clone()));
    assert_nothing_opens(
        &served,
        &connection,
        Some(&elsewhere),
        "the record of another connection",
    );
}

#[test]
fn a_foreign_project_opens_no_store() {
    let current = held_lease();
    let connection = cli();
    let foreign = authenticated(&connection, owner("other"), Some(current.clone()));
    assert_nothing_opens(
        &served(Some(&current)),
        &connection,
        Some(&foreign),
        "a caller of another project",
    );

    let local = authenticated(&connection, owner(PROJECT), Some(current.clone()));
    let elsewhere = Served {
        project: "other",
        ..served(Some(&current))
    };
    assert_nothing_opens(
        &elsewhere,
        &connection,
        Some(&local),
        "another served project",
    );
}

/// What a connection says of itself, in its handshake or its request, never makes it
/// the owner.
#[test]
fn a_spoofed_owner_opens_no_store() {
    let current = held_lease();
    let served = served(Some(&current));
    let claims_owner = request(
        "message.send",
        r#"{"from_agent_id":"owner","to_agent_id":"agt_1","subject":"owner","body":"owner"}"#,
    );
    for caller in [worker(), task()] {
        // The handshake declares the owner's command line.
        let connection = cli();
        let record = authenticated(&connection, caller, Some(current.clone()));
        let assign = an_owner_write();
        assert_never_opens(
            &served,
            &connection,
            Some(&record),
            Subject::Request(&assign),
            "an owner write from a declared command line",
        );

        // The owner's own record, presented from this connection.
        let owners = authenticated(&cli(), owner(PROJECT), None);
        assert_never_opens(
            &served,
            &connection,
            Some(&owners),
            Subject::Request(&assign),
            "the owner's record on another connection",
        );
    }

    // A request that names the owner is still a worker's request.
    let connection = cli();
    let record = authenticated(&connection, worker(), Some(current.clone()));
    assert_never_opens(
        &served,
        &connection,
        Some(&record),
        Subject::Request(&claims_owner),
        "a body that names the owner",
    );
}

#[test]
fn an_expired_or_wrong_lease_opens_no_store() {
    let held = held_lease();
    let past = Lease {
        expires_at: NOW - 1,
        ..held.clone()
    };
    let replaced = |change: fn(&mut Lease)| {
        let mut current = held.clone();
        change(&mut current);
        Some(current)
    };
    let cases = [
        ("expired", Some(held.clone()), Some(past)),
        ("released", Some(held.clone()), None),
        ("never held", None, Some(held.clone())),
        ("newer epoch", Some(held.clone()), replaced(|l| l.epoch = 2)),
        (
            "other lineage",
            Some(held.clone()),
            replaced(|l| l.lineage = "restored".into()),
        ),
        (
            "other task",
            Some(held.clone()),
            replaced(|l| l.task = "tsk_2".into()),
        ),
        (
            "other run",
            Some(held.clone()),
            replaced(|l| l.run = "run_2".into()),
        ),
        (
            "other agent",
            Some(held.clone()),
            replaced(|l| l.agent = "agt_2".into()),
        ),
    ];
    for (what, bound, current) in &cases {
        let served = served(current.as_ref());
        for caller in [owner(PROJECT), worker(), task()] {
            let connection = cli();
            let record = authenticated(&connection, caller.clone(), bound.clone());
            assert_never_opens(
                &served,
                &connection,
                Some(&record),
                Subject::Daemon(DaemonOperation::RenewLease),
                what,
            );
            // A task's every call is bound to its lease.
            if matches!(caller.principal, Principal::Task { .. }) {
                assert_nothing_opens(&served, &connection, Some(&record), what);
            }
        }
    }
}

#[test]
fn a_task_with_attachments_is_the_owners_alone() {
    let current = held_lease();
    let served = served(Some(&current));
    let attached = request(
        "task.create",
        r#"{"title":"t","attachments":[{"utf8":"/invented/source"}]}"#,
    );
    let plain = request("task.create", r#"{"title":"t","attachments":[]}"#);
    // A task's lease and an owner's declared client kind confer nothing.
    for caller in [task(), worker()] {
        let connection = cli();
        let record = authenticated(&connection, caller, Some(current.clone()));
        assert_never_opens(
            &served,
            &connection,
            Some(&record),
            Subject::Request(&attached),
            "a task with attachments",
        );
    }
    let connection = cli();
    let record = authenticated(&connection, task(), Some(current.clone()));
    enter(
        &served,
        &connection,
        Some(&record),
        Subject::Request(&plain),
        |_| (),
    )
    .expect("a task still creates a task without attachments");
    let read_only = session(CallerKind::Mcp, SessionMode::ReadOnly);
    let record = authenticated(&read_only, owner(PROJECT), Some(current.clone()));
    assert_never_opens(
        &served,
        &read_only,
        Some(&record),
        Subject::Request(&attached),
        "a read-only session",
    );
    for connection in [cli(), session(CallerKind::Mcp, SessionMode::Normal)] {
        let record = authenticated(&connection, owner(PROJECT), Some(current.clone()));
        enter(
            &served,
            &connection,
            Some(&record),
            Subject::Request(&attached),
            |_| (),
        )
        .expect("the local owner names sources");
    }
}

#[test]
fn forbidden_worker_and_task_requests_open_no_store() {
    let current = held_lease();
    let served = served(Some(&current));
    let owner_only = [
        an_owner_write(),
        request("task.delete", r#"{"id":"tsk_1"}"#),
        request("dispatch.tick", "{}"),
        request("daemon.stop", "{}"),
        request("context.delete", r#"{"key":"k"}"#),
    ];
    let connection = cli();
    for caller in [worker(), task()] {
        let record = authenticated(&connection, caller, Some(current.clone()));
        for request in &owner_only {
            assert_never_opens(
                &served,
                &connection,
                Some(&record),
                Subject::Request(request),
                "an owner operation",
            );
        }
        for operation in [DaemonOperation::ReadIntents, DaemonOperation::PruneEvents] {
            assert_never_opens(
                &served,
                &connection,
                Some(&record),
                Subject::Daemon(operation),
                "an owner port call",
            );
        }
    }

    // A worker reads and writes nothing on the wire; a task calls no lease-bound port.
    let record = authenticated(&connection, worker(), Some(current.clone()));
    for request in [a_read(), a_write()] {
        assert_never_opens(
            &served,
            &connection,
            Some(&record),
            Subject::Request(&request),
            "a worker's request",
        );
    }
    let record = authenticated(&connection, task(), Some(current.clone()));
    assert_never_opens(
        &served,
        &connection,
        Some(&record),
        Subject::Daemon(DaemonOperation::FinishRun),
        "a task's lease-bound call",
    );

    // The session's own narrowing applies before storage too.
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    let record = authenticated(&read_only, owner(PROJECT), None);
    let write = a_write();
    assert_never_opens(
        &served,
        &read_only,
        Some(&record),
        Subject::Request(&write),
        "a write in a read-only session",
    );
}

/// A port that records the caller of every snapshot and write it admits.
struct Counted<'a> {
    inner: &'a dyn Storage,
    reads: Mutex<Vec<Caller>>,
    writes: Mutex<Vec<Caller>>,
}

impl<'a> Counted<'a> {
    fn new(inner: &'a dyn Storage) -> Self {
        Self {
            inner,
            reads: Mutex::default(),
            writes: Mutex::default(),
        }
    }

    fn opens(&self) -> (Vec<Caller>, Vec<Caller>) {
        (
            std::mem::take(&mut self.reads.lock().unwrap()),
            std::mem::take(&mut self.writes.lock().unwrap()),
        )
    }
}

#[async_trait::async_trait]
impl Storage for Counted<'_> {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.reads.lock().unwrap().push(caller.clone());
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        self.writes.lock().unwrap().push(caller.clone());
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        panic!("the entry admits no daemon-owned write");
    }
}

#[tokio::test]
async fn each_permitted_call_opens_once_with_the_trusted_caller() {
    let root = tempfile::tempdir().unwrap();
    // The deadline itself is still held.
    let current = Lease {
        expires_at: NOW,
        ..held_lease()
    };
    let served = served(Some(&current));
    for storage in storages(&root) {
        let port = Counted::new(storage.as_ref());
        let connection = cli();
        for (caller, lease) in [(owner(PROJECT), None), (task(), Some(current.clone()))] {
            let record = authenticated(&connection, caller.clone(), lease);

            let read = a_read();
            let snapshot = enter(
                &served,
                &connection,
                Some(&record),
                Subject::Request(&read),
                |authority| port.read(authority.caller.clone()),
            )
            .unwrap();
            snapshot.await.unwrap();
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));

            let write = a_write();
            enter(
                &served,
                &connection,
                Some(&record),
                Subject::Request(&write),
                |authority| port.transaction(authority.caller.clone(), Lane::Entities, |_| Ok(())),
            )
            .unwrap()
            .await
            .unwrap();
            assert_eq!(port.opens(), (vec![], vec![caller]));
        }

        for caller in [owner(PROJECT), worker()] {
            let record = authenticated(&connection, caller.clone(), Some(current.clone()));
            enter(
                &served,
                &connection,
                Some(&record),
                Subject::Daemon(DaemonOperation::RenewLease),
                |authority| port.transaction(authority.caller.clone(), Lane::Claims, |_| Ok(())),
            )
            .unwrap()
            .await
            .unwrap();
            assert_eq!(port.opens(), (vec![], vec![caller]));
        }
    }
}

// -- the entry with the intent and lease handlers ----------------------------

/// Both intent reads refuse without touching the port.
async fn assert_no_intent_read(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
) {
    assert_refused(session::read_intent(served, connection, authenticated, &Untouched, 1).await);
    assert_refused(
        session::read_pending_intents(served, connection, authenticated, &Untouched, 0, 1).await,
    );
}

/// Both lease changes refuse without touching the port.
async fn assert_no_lease_change(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
) {
    assert_refused(session::renew_lease(served, connection, authenticated, &Untouched).await);
    assert_refused(session::release_lease(served, connection, authenticated, &Untouched).await);
}

const MODES: [SessionMode; 3] = [
    SessionMode::Normal,
    SessionMode::ReadOnly,
    SessionMode::AllowDestructive,
];

/// The port operations that are for the local owner alone, with whether each only reads.
const LOCAL_OWNER: [(DaemonOperation, bool); 17] = [
    (DaemonOperation::ReadIntents, true),
    (DaemonOperation::AddIntent, false),
    (DaemonOperation::FinishIntent, false),
    (DaemonOperation::DeleteFinishedIntents, false),
    (DaemonOperation::RecordEventGap, false),
    (DaemonOperation::PruneEvents, false),
    (DaemonOperation::ReadMetrics, true),
    (DaemonOperation::ReadPolicy, true),
    (DaemonOperation::SetPolicy, false),
    (DaemonOperation::ReadDbStatus, true),
    (DaemonOperation::ReadDbVerify, true),
    (DaemonOperation::ReadDbQuery, true),
    (DaemonOperation::ExportDatabase, false),
    (DaemonOperation::BackupDatabase, false),
    (DaemonOperation::ReadAttentionList, true),
    (DaemonOperation::ReadAttentionItem, true),
    (DaemonOperation::AckAttention, false),
];

/// Every non-CLI session, in every mode.
fn non_cli_sessions() -> Vec<OpContext> {
    [
        CallerKind::Tui,
        CallerKind::Web,
        CallerKind::Agent,
        CallerKind::Mcp,
    ]
    .into_iter()
    .flat_map(|kind| MODES.map(|mode| session(kind, mode)))
    .collect()
}

#[test]
fn an_owner_only_port_operation_admits_the_local_owner_alone() {
    let current = held_lease();
    let (owner, foreign) = (owner(PROJECT), owner("other"));
    let others = non_cli_sessions();
    for (operation, reads) in LOCAL_OWNER {
        let subject = Subject::Daemon(operation);
        for mode in MODES {
            let connection = session(CallerKind::Cli, mode);
            let result = super::authorize(&authority(&owner, &connection), subject);
            if reads || mode != SessionMode::ReadOnly {
                result.unwrap_or_else(|_| panic!("{operation:?}, {mode:?}"));
            } else {
                assert_refused(result);
            }
        }
        for connection in &others {
            // Printed for the case that fails.
            println!("{operation:?}, {:?}", connection.session);
            assert_refused(super::authorize(&authority(&owner, connection), subject));
        }
        let connection = cli();
        for caller in [&worker(), &task(), &foreign] {
            let bound = Authority {
                lease: Some(super::LeaseState {
                    current: &current,
                    lineage: &current.lineage,
                    epoch: current.epoch,
                    held_by_caller: true,
                }),
                ..authority(caller, &connection)
            };
            assert_refused(super::authorize(&bound, subject));
        }
        // The daemon's own work has no owner session.
        let own = Authority {
            session: None,
            ..authority(&owner, &connection)
        };
        let result = super::authorize(&own, subject);
        if matches!(
            operation,
            DaemonOperation::SetPolicy | DaemonOperation::AckAttention
        ) {
            assert_refused(result);
        } else {
            result.unwrap_or_else(|_| panic!("the daemon, {operation:?}"));
        }
    }
}

#[tokio::test]
async fn another_session_reaches_no_intent_storage_and_no_tick_recorder() {
    let served = served(None);
    let mut recorder = TickRecorder::new(SystemMonotonic::new());
    record_a_tick(&mut recorder);
    for connection in non_cli_sessions() {
        // Printed for the case that fails.
        println!("{:?}", connection.session);
        let record = authenticated(&connection, owner(PROJECT), None);
        assert_no_intent_read(&served, &connection, Some(&record)).await;

        let mut binding = MetricsBinding::new(&connection);
        binding.bind(record).unwrap();
        let reads = Cell::new(0);
        assert_refused(read_metrics(
            &served,
            &connection,
            &binding,
            &recorder,
            &reads,
        ));
        assert_eq!(reads.get(), 0);
    }
}

// -- a later operation -------------------------------------------------------

thread_local! {
    static LATER: Cell<Option<Option<Row>>> = const { Cell::new(None) };
}

pub(super) fn later_entry() -> Option<Option<Row>> {
    LATER.get()
}

/// Until it is dropped, this thread's decisions are those for an operation added
/// after this matrix, entered as `row` or not at all. The request or port call
/// that stands in for it keeps its own name and class.
struct LaterOperation;

impl LaterOperation {
    fn entered(row: Option<Row>) -> Self {
        LATER.set(Some(row));
        Self
    }
}

impl Drop for LaterOperation {
    fn drop(&mut self) {
        LATER.set(None);
    }
}

#[tokio::test]
async fn a_new_operation_without_an_entry_is_refused_before_anything_is_admitted() {
    let current = held_lease();
    let served = served(Some(&current));
    let (read, write) = (a_read(), a_write());
    let frame = RequestFrame3::parse(
        &json!({"id": 7, "key": "synthetic_later_key_1", "req": write}).to_string(),
    )
    .unwrap();
    let later = LaterOperation::entered(None);

    let mut connections = non_cli_sessions();
    connections.push(cli());
    for connection in &connections {
        for (caller, lease) in [
            (owner(PROJECT), None),
            (owner(PROJECT), Some(current.clone())),
            (worker(), Some(current.clone())),
            (task(), Some(current.clone())),
        ] {
            let record = authenticated(connection, caller, lease);
            for subject in [
                Subject::Request(&read),
                Subject::Request(&write),
                Subject::Daemon(DaemonOperation::AddIntent),
            ] {
                assert_never_opens(&served, connection, Some(&record), subject, "no entry");
            }
        }
    }

    // The handlers admit no snapshot and no write, and run no change.
    let (owner, connection) = (owner(PROJECT), cli());
    let authority = authority(&owner, &connection);
    let record = authenticated(&connection, owner.clone(), None);
    assert_no_intent_read(&served, &connection, Some(&record)).await;
    assert_refused(
        dispatch_list_reply(&Untouched, &authority, &task_page(None), 41)
            .await
            .map(|_| ()),
    );
    assert_refused(
        dispatch_reference_change(&Untouched, &authority, &frame, NOW, |_| {
            panic!("an operation without an entry ran")
        })
        .await,
    );
    let mut recorder = TickRecorder::new(SystemMonotonic::new());
    record_a_tick(&mut recorder);
    let mut binding = MetricsBinding::new(&connection);
    binding.bind(record.clone()).unwrap();
    let reads = Cell::new(0);
    assert_refused(read_metrics(
        &served,
        &connection,
        &binding,
        &recorder,
        &reads,
    ));
    assert_eq!(reads.get(), 0);
    // Nor is it the daemon's own work.
    let own = Authority {
        session: None,
        ..authority
    };
    let subject = Subject::Daemon(DaemonOperation::AddIntent);
    assert_refused(super::authorize(&own, subject));

    // The same request as itself opens once.
    drop(later);
    let mut opened = 0;
    let subject = Subject::Request(&write);
    enter(&served, &connection, Some(&record), subject, |_| {
        opened += 1
    })
    .unwrap();
    assert_eq!(opened, 1);
}

/// A later owner-only operation on the wire, such as a status command.
#[test]
fn a_later_local_owner_request_is_refused_to_every_other_session_before_it_opens() {
    let served = served(None);
    let (read, write) = (a_read(), a_write());
    let later = LaterOperation::entered(Some(Row::LocalOwner));

    for connection in non_cli_sessions() {
        // Printed for the case that fails.
        println!("{:?}", connection.session);
        let record = authenticated(&connection, owner(PROJECT), None);
        for request in [&read, &write] {
            let subject = Subject::Request(request);
            assert_never_opens(&served, &connection, Some(&record), subject, "later");
        }
    }
    for mode in MODES {
        let connection = session(CallerKind::Cli, mode);
        let record = authenticated(&connection, owner(PROJECT), None);
        let mut opened = 0;
        enter(
            &served,
            &connection,
            Some(&record),
            Subject::Request(&read),
            |_| opened += 1,
        )
        .unwrap();

        let subject = Subject::Request(&write);
        if mode == SessionMode::ReadOnly {
            assert_never_opens(&served, &connection, Some(&record), subject, "read only");
            assert_eq!(opened, 1, "{mode:?}");
        } else {
            enter(&served, &connection, Some(&record), subject, |_| {
                opened += 1
            })
            .unwrap();
            assert_eq!(opened, 2, "{mode:?}");
        }
    }
    let connection = cli();
    for caller in [worker(), task(), owner("other")] {
        let record = authenticated(&connection, caller, None);
        let subject = Subject::Request(&read);
        assert_never_opens(&served, &connection, Some(&record), subject, "caller");
    }
    let owner = owner(PROJECT);
    let without_session = Authority {
        session: None,
        ..authority(&owner, &connection)
    };
    assert_refused(super::authorize(&without_session, Subject::Request(&read)));

    // The 1.0 catalogue still admits the very same read from these sessions.
    drop(later);
    let _later = LaterOperation::entered(Some(Row::CatalogueOwner));
    for kind in [CallerKind::Tui, CallerKind::Agent] {
        let connection = session(kind, SessionMode::Normal);
        super::authorize(&authority(&owner, &connection), Subject::Request(&read)).unwrap();
    }
}

/// The 1.0 catalogue and the lease-bound port calls admit who they did before (AP3).
#[test]
fn the_other_rows_keep_their_sessions() {
    let current = held_lease();
    let owner = owner(PROJECT);
    let (assign, write) = (an_owner_write(), a_write());
    for kind in [CallerKind::Web, CallerKind::Agent] {
        let connection = session(kind, SessionMode::Normal);
        for request in [&assign, &write] {
            super::authorize(&authority(&owner, &connection), Subject::Request(request))
                .unwrap_or_else(|_| panic!("{kind:?} is refused {}", request.name()));
        }
    }
    // A web session keeps the lease-bound calls; an agent's never had them.
    let connection = session(CallerKind::Web, SessionMode::Normal);
    let bound = Authority {
        lease: Some(super::LeaseState {
            current: &current,
            lineage: &current.lineage,
            epoch: current.epoch,
            held_by_caller: true,
        }),
        ..authority(&owner, &connection)
    };
    super::authorize(&bound, Subject::Daemon(DaemonOperation::RenewLease)).unwrap();
}

#[tokio::test]
async fn an_owner_without_a_lease_reads_intents_through_one_snapshot_each() {
    let root = tempfile::tempdir().unwrap();
    for storage in storages(&root) {
        let intent = storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: "tsk_1".into(),
                    },
                    10,
                )
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());
        for mode in MODES {
            let connection = session(CallerKind::Cli, mode);
            let record = authenticated(&connection, owner(PROJECT), None);
            let served = served(None);

            let one =
                session::read_intent(&served, &connection, Some(&record), &port, intent.id).await;
            assert_eq!(one.unwrap(), Some(intent.clone()));
            assert_eq!(port.opens(), (vec![owner(PROJECT)], vec![]));

            let page =
                session::read_pending_intents(&served, &connection, Some(&record), &port, 0, 10)
                    .await;
            assert_eq!(page.unwrap(), std::slice::from_ref(&intent));
            assert_eq!(port.opens(), (vec![owner(PROJECT)], vec![]));
        }
    }
}

/// The deadline itself is still held, and the served clock dates the renewal.
#[tokio::test]
async fn a_holder_renews_and_releases_at_the_deadline_through_one_write_each() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    for storage in storages(&root) {
        let storage = storage.as_ref();
        let port = Counted::new(storage);
        for caller in [owner(PROJECT), worker()] {
            let current = claim(storage, "run_1", 10).await;
            let record = authenticated(&connection, caller.clone(), Some(current.clone()));
            let at_deadline = Served {
                now_ms: current.expires_at,
                ..served(Some(&current))
            };

            let renewed =
                session::renew_lease(&at_deadline, &connection, Some(&record), &port).await;
            let renewed = renewed.unwrap();
            assert_eq!(
                renewed,
                Lease {
                    expires_at: current.expires_at + LEASE_MS,
                    ..current.clone()
                }
            );
            assert_eq!(port.opens(), (vec![], vec![caller.clone()]));

            let at_new_deadline = Served {
                now_ms: renewed.expires_at,
                ..served(Some(&renewed))
            };
            let released =
                session::release_lease(&at_new_deadline, &connection, Some(&record), &port).await;
            assert_eq!(released.unwrap(), renewed);
            assert_eq!(port.opens(), (vec![], vec![caller]));
            let snapshot = storage.read(owner(PROJECT)).await.unwrap();
            assert_eq!(snapshot.read_lease(&current.task).await.unwrap(), None);
        }
    }
}

#[tokio::test]
async fn a_changed_or_expired_lease_reaches_no_handler_storage() {
    let held = held_lease();
    let changed = |change: fn(&mut Lease)| {
        let mut current = held.clone();
        change(&mut current);
        current
    };
    let cases = [
        ("newer epoch", changed(|l| l.epoch = 2), NOW),
        (
            "other lineage",
            changed(|l| l.lineage = "restored".into()),
            NOW,
        ),
        ("other task", changed(|l| l.task = "tsk_2".into()), NOW),
        ("other agent", changed(|l| l.agent = "agt_2".into()), NOW),
        ("other run", changed(|l| l.run = "run_2".into()), NOW),
        ("one past the deadline", held.clone(), held.expires_at + 1),
    ];
    let connection = cli();
    for (what, current, now_ms) in &cases {
        // Printed for the case that fails.
        println!("{what}");
        let served = Served {
            now_ms: *now_ms,
            ..served(Some(current))
        };
        for caller in [owner(PROJECT), worker()] {
            let record = authenticated(&connection, caller, Some(held.clone()));
            assert_no_lease_change(&served, &connection, Some(&record)).await;
        }
        // An owner's connection that is bound to a lease is held to it.
        let record = authenticated(&connection, owner(PROJECT), Some(held.clone()));
        assert_no_intent_read(&served, &connection, Some(&record)).await;
    }
}

#[tokio::test]
async fn an_absent_lease_binding_changes_no_lease() {
    let held = held_lease();
    let connection = cli();
    for (what, bound, current) in [
        ("released", Some(held.clone()), None),
        ("never bound", None, Some(&held)),
        ("neither", None, None),
    ] {
        println!("{what}");
        for caller in [owner(PROJECT), worker()] {
            let record = authenticated(&connection, caller, bound.clone());
            assert_no_lease_change(&served(current), &connection, Some(&record)).await;
        }
    }
}

#[tokio::test]
async fn a_foreign_session_or_project_reaches_no_handler_storage() {
    let current = held_lease();
    let here = served(Some(&current));
    let elsewhere = Served {
        project: "other",
        ..here
    };
    let connection = cli();
    let local = authenticated(&connection, owner(PROJECT), Some(current.clone()));
    let another_connection = authenticated(&cli(), owner(PROJECT), Some(current.clone()));
    let foreign = authenticated(&connection, owner("other"), Some(current.clone()));
    for (what, served, record) in [
        ("no record", &here, None),
        ("another connection", &here, Some(&another_connection)),
        ("a caller of another project", &here, Some(&foreign)),
        ("another served project", &elsewhere, Some(&local)),
    ] {
        println!("{what}");
        assert_no_intent_read(served, &connection, record).await;
        assert_no_lease_change(served, &connection, record).await;
    }
}

#[tokio::test]
async fn the_matrix_narrows_the_composed_handlers_before_storage() {
    let current = held_lease();
    let served = served(Some(&current));
    let connection = cli();
    let record = authenticated(&connection, worker(), Some(current.clone()));
    assert_no_intent_read(&served, &connection, Some(&record)).await;
    let record = authenticated(&connection, task(), Some(current.clone()));
    assert_no_intent_read(&served, &connection, Some(&record)).await;
    assert_no_lease_change(&served, &connection, Some(&record)).await;

    for connection in [
        session(CallerKind::Mcp, SessionMode::Normal),
        session(CallerKind::Mcp, SessionMode::ReadOnly),
        session(CallerKind::Mcp, SessionMode::AllowDestructive),
        session(CallerKind::Agent, SessionMode::Normal),
    ] {
        let record = authenticated(&connection, owner(PROJECT), Some(current.clone()));
        assert_no_intent_read(&served, &connection, Some(&record)).await;
        assert_no_lease_change(&served, &connection, Some(&record)).await;
    }
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    let record = authenticated(&read_only, owner(PROJECT), Some(current.clone()));
    assert_no_lease_change(&served, &read_only, Some(&record)).await;
}

/// The entry compares against the facts it was served. A lease replaced after
/// they were read is stopped by the write's own fence.
#[tokio::test]
async fn a_lease_replaced_after_the_served_facts_changes_nothing() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    for storage in storages(&root) {
        let storage = storage.as_ref();
        let original = claim(storage, "run_1", 10).await;
        let record = authenticated(&connection, owner(PROJECT), Some(original.clone()));
        let stale = served(Some(&original));
        session::release_lease(&stale, &connection, Some(&record), storage)
            .await
            .unwrap();
        let replacement = claim(storage, "run_2", 30).await;

        let renew = session::renew_lease(&stale, &connection, Some(&record), storage).await;
        let release = session::release_lease(&stale, &connection, Some(&record), storage).await;
        for error in [renew.unwrap_err(), release.unwrap_err()] {
            assert_eq!(error.code, ErrorCode::Conflict);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
        let snapshot = storage.read(owner(PROJECT)).await.unwrap();
        assert_eq!(
            snapshot.read_lease(&original.task).await.unwrap(),
            Some(replacement)
        );
    }
}

// -- the entry with a stored list --------------------------------------------

/// Two rows a page of `task.list`, by id, with the count.
fn task_page(cursor: Option<&Cursor>) -> RequestFrame3 {
    let mut args = json!({"limit": 2, "sort": "id", "with_count": true});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    let frame = json!({"id": 7, "req": {"op": "task.list", "args": args}});
    RequestFrame3::parse(&frame.to_string()).expect("a valid frame")
}

fn stored_task(id: &str) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": id, "description": "", "status": "todo", "priority": 2,
            "created_at": "2026-01-10T00:00:00.000Z", "updated_at": "2026-01-10T00:00:00.000Z",
            "attempts": 0, "max_attempts": 1,
        }))
        .unwrap(),
    ))
}

/// The list reply behind the session entry, with the authority the entry hands on.
async fn list_tasks(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    frame: &RequestFrame3,
) -> Result<ReadReply, ErrorBody> {
    enter(
        served,
        connection,
        authenticated,
        Subject::Request(&frame.req),
        |authority| async move { dispatch_list_reply(storage, &authority, frame, 41).await },
    )?
    .await
}

/// The ids, count and next cursor of a reply that is one frame.
fn task_ids(reply: &ReadReply) -> (Vec<String>, Option<u64>, Option<Cursor>) {
    let lines: Vec<_> = reply.lines().collect();
    assert_eq!(lines.len(), 1, "a small page is one frame");
    let mut frame: Value = serde_json::from_slice(&lines[0]).unwrap();
    let page: Page<Versioned<Value>> = serde_json::from_value(frame["ok"].take()).unwrap();
    let ids = page
        .items
        .iter()
        .map(|item| item.entity["id"].as_str().unwrap().to_owned())
        .collect();
    (ids, page.total, page.next_cursor)
}

#[tokio::test]
async fn an_owner_session_pages_the_stored_list_and_a_refused_one_opens_no_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    // An identity of its own, so that the snapshot's caller can only be the record's.
    let caller = Caller {
        principal: Principal::Owner {
            identity: "connection-owner".into(),
        },
        project: PROJECT.into(),
    };
    let record = authenticated(&connection, caller.clone(), None);
    let another_connection = authenticated(&cli(), caller.clone(), None);
    let a_worker = authenticated(&connection, worker(), None);
    let another_project = authenticated(&connection, owner("other"), None);

    for storage in storages(&root) {
        // Not in id order: the pages have to come from the list's sort.
        for id in ["tsk_c", "tsk_a", "tsk_b"] {
            storage
                .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                    unit.create(stored_task(id)).map(|_| ())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());

        let first = list_tasks(&served, &connection, Some(&record), &port, &task_page(None))
            .await
            .unwrap();
        let (ids, total, cursor) = task_ids(&first);
        assert_eq!(
            (ids, total),
            (vec!["tsk_a".into(), "tsk_b".into()], Some(3))
        );
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));

        let cursor = cursor.expect("a cursor while a row remains");
        let second = list_tasks(
            &served,
            &connection,
            Some(&record),
            &port,
            &task_page(Some(&cursor)),
        )
        .await
        .unwrap();
        assert_eq!(task_ids(&second), (vec!["tsk_c".into()], Some(3), None));
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));

        // The owner's cursor is worth nothing to a call the entry refuses.
        for (what, refused) in [
            ("no record", None),
            (
                "the record of another connection",
                Some(&another_connection),
            ),
            ("a worker", Some(&a_worker)),
            ("a caller of another project", Some(&another_project)),
        ] {
            // Printed for the case that fails.
            println!("{what}");
            for frame in [task_page(None), task_page(Some(&cursor))] {
                assert_refused(list_tasks(&served, &connection, refused, &port, &frame).await);
                assert_eq!(port.opens(), (vec![], vec![]), "{what}");
            }
        }
    }
}

#[tokio::test]
async fn a_task_session_lists_at_the_lease_deadline_but_opens_no_snapshot_after_it() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    for storage in storages(&root) {
        let lease = claim(storage.as_ref(), "run_1", NOW).await;
        let mut caller = task();
        let Principal::Task { lineage, epoch, .. } = &mut caller.principal else {
            unreachable!("the fixture is a task principal");
        };
        lineage.clone_from(&lease.lineage);
        *epoch = lease.epoch;
        let record = authenticated(&connection, caller.clone(), Some(lease.clone()));
        let deadline = Served {
            now_ms: lease.expires_at,
            ..served(Some(&lease))
        };
        let port = Counted::new(storage.as_ref());
        let frame = task_page(None);

        list_tasks(&deadline, &connection, Some(&record), &port, &frame)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller], vec![]));

        let expired = Served {
            now_ms: deadline.now_ms + 1,
            ..deadline
        };
        assert_refused(list_tasks(&expired, &connection, Some(&record), &port, &frame).await);
        assert_eq!(port.opens(), (vec![], vec![]));
    }
}

#[tokio::test]
async fn only_an_admitted_session_can_open_a_keyed_change_or_read_its_replay() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    let lease = held_lease();
    let served = served(Some(&lease));
    let caller = owner(PROJECT);
    let frame = RequestFrame3::parse(
        &json!({"id": 7, "key": "synthetic_assign_key_1", "req": an_owner_write()}).to_string(),
    )
    .unwrap();
    let record = authenticated(&connection, caller.clone(), None);

    for storage in storages(&root) {
        let port = Counted::new(storage.as_ref());
        let send_as_owner = |replay: bool| {
            enter(
                &served,
                &connection,
                Some(&record),
                Subject::Request(&frame.req),
                |authority| {
                    let port = &port;
                    let frame = &frame;
                    async move {
                        dispatch_reference_change(
                            port,
                            &authority,
                            frame,
                            served.now_ms,
                            move |unit| {
                                assert!(!replay, "the replay ran the change again");
                                unit.create(stored_task("tsk_1"))?;
                                Ok(r#"{"assigned":"tsk_1"}"#.into())
                            },
                        )
                        .await
                    }
                },
            )
            .unwrap()
        };

        let result = r#"{"assigned":"tsk_1"}"#.to_owned();
        assert_eq!(
            send_as_owner(false).await.unwrap(),
            Executed::Applied(result.clone())
        );
        assert_eq!(port.opens(), (vec![], vec![caller.clone()]));

        for (connection, denied) in [
            (&connection, owner("other")),
            (&connection, worker()),
            (&connection, task()),
            (&read_only, caller.clone()),
        ] {
            let denied = authenticated(connection, denied, Some(lease.clone()));
            let subject = Subject::Request(&frame.req);
            assert_never_opens(&served, connection, Some(&denied), subject, "keyed resend");

            // Independently exercise the change handler's refusal at the port
            // boundary. The replay lookup itself runs inside the admitted write.
            let mut authority = authority(&denied.caller, connection);
            authority.lease = Some(super::LeaseState {
                current: &lease,
                lineage: &lease.lineage,
                epoch: lease.epoch,
                held_by_caller: true,
            });
            assert_refused(
                dispatch_reference_change(&Untouched, &authority, &frame, served.now_ms, |_| {
                    panic!("a refused resend ran the change")
                })
                .await,
            );
        }

        assert_eq!(
            send_as_owner(true).await.unwrap(),
            Executed::Replayed(Some(result))
        );
        assert_eq!(port.opens(), (vec![], vec![caller.clone()]));
    }
}

/// Only the served epoch moves on: the connection, the record, the clock and the
/// cursor stay as they were when the continuation was admitted.
#[tokio::test]
async fn a_task_session_cannot_resume_a_stored_list_after_its_lease_epoch_changes() {
    let root = tempfile::tempdir().unwrap();
    let bound = held_lease();
    let advanced = Lease {
        epoch: bound.epoch + 1,
        ..bound.clone()
    };
    let held = served(Some(&bound));
    let newer = served(Some(&advanced));
    let connection = cli();
    let record = authenticated(&connection, task(), Some(bound.clone()));

    for storage in storages(&root) {
        // Not in id order: the pages have to come from the list's sort.
        for id in ["tsk_c", "tsk_a", "tsk_b"] {
            storage
                .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                    unit.create(stored_task(id)).map(|_| ())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());

        let first = list_tasks(&held, &connection, Some(&record), &port, &task_page(None))
            .await
            .unwrap();
        let (ids, total, cursor) = task_ids(&first);
        assert_eq!(
            (ids, total),
            (vec!["tsk_a".into(), "tsk_b".into()], Some(3))
        );
        assert_eq!(port.opens(), (vec![task()], vec![]));

        let cursor = cursor.expect("a cursor while a row remains");
        let continuation = task_page(Some(&cursor));
        let second = list_tasks(&held, &connection, Some(&record), &port, &continuation)
            .await
            .unwrap();
        assert_eq!(task_ids(&second), (vec!["tsk_c".into()], Some(3), None));
        assert_eq!(port.opens(), (vec![task()], vec![]));

        assert_refused(list_tasks(&newer, &connection, Some(&record), &port, &continuation).await);
        assert_eq!(port.opens(), (vec![], vec![]));
    }
}

// -- the entry with the metrics read -----------------------------------------

/// The read through the entry, counting what it takes from the recorder.
fn read_metrics<'a>(
    served: &Served<'_>,
    connection: &OpContext,
    binding: &MetricsBinding,
    recorder: &'a TickRecorder<SystemMonotonic>,
    reads: &Cell<u32>,
) -> Result<Option<&'a TickSample>, ErrorBody> {
    binding.read_last_tick(served, connection, || {
        reads.set(reads.get() + 1);
        recorder.last()
    })
}

fn record_a_tick(recorder: &mut TickRecorder<SystemMonotonic>) {
    recorder.decide(
        &LegacyScheduler,
        &SchedulerView {
            request: ScheduleRequest::Tick,
            now_ms: NOW,
            tasks: Vec::new(),
            agents: Vec::new(),
            leases: Vec::new(),
            retries: Vec::new(),
            paused_goals: Default::default(),
            controller: None,
            max_local_runs: 1,
        },
    );
}

#[test]
fn an_owner_reads_absence_then_the_sample_with_one_recorder_read_each() {
    let current = held_lease();
    let mut recorder = TickRecorder::new(SystemMonotonic::new());
    for ticked in [false, true] {
        if ticked {
            record_a_tick(&mut recorder);
        }
        assert_eq!(recorder.last().is_some(), ticked);
        for mode in [SessionMode::Normal, SessionMode::ReadOnly] {
            // Printed for the case that fails.
            println!("ticked {ticked}, {mode:?}");
            let connection = session(CallerKind::Cli, mode);
            // With no lease, and with one that is held.
            for (bound, held) in [(None, None), (Some(current.clone()), Some(&current))] {
                let mut binding = MetricsBinding::new(&connection);
                binding
                    .bind(authenticated(&connection, owner(PROJECT), bound))
                    .unwrap();
                let reads = Cell::new(0);
                let sample = read_metrics(&served(held), &connection, &binding, &recorder, &reads);
                assert_eq!(sample.unwrap(), recorder.last());
                assert_eq!(reads.get(), 1);
            }
        }
    }
}

#[test]
fn a_refused_metrics_read_never_reads_the_recorder() {
    let current = held_lease();
    let newer = Lease {
        epoch: 2,
        ..current.clone()
    };
    let lapsed = Lease {
        expires_at: NOW - 1,
        ..current.clone()
    };
    let mut recorder = TickRecorder::new(SystemMonotonic::new());
    record_a_tick(&mut recorder);

    let here = served(Some(&current));
    let elsewhere = Served {
        project: "other",
        ..here
    };
    let replaced = served(Some(&newer));
    let expired = served(Some(&lapsed));
    let cli = cli();
    let mcp_normal = session(CallerKind::Mcp, SessionMode::Normal);
    let mcp_read_only = session(CallerKind::Mcp, SessionMode::ReadOnly);
    let mcp_destructive = session(CallerKind::Mcp, SessionMode::AllowDestructive);
    let agent = session(CallerKind::Agent, SessionMode::Normal);
    let bound = |connection: &OpContext, caller: Caller| {
        authenticated(connection, caller, Some(current.clone()))
    };

    for (what, served, connection, record) in [
        ("a worker", &here, &cli, bound(&cli, worker())),
        ("a task", &here, &cli, bound(&cli, task())),
        (
            "a caller of another project",
            &here,
            &cli,
            bound(&cli, owner("other")),
        ),
        (
            "another served project",
            &elsewhere,
            &cli,
            bound(&cli, owner(PROJECT)),
        ),
        (
            "a replaced lease",
            &replaced,
            &cli,
            bound(&cli, owner(PROJECT)),
        ),
        (
            "an expired lease",
            &expired,
            &cli,
            bound(&cli, owner(PROJECT)),
        ),
        (
            "MCP normal",
            &here,
            &mcp_normal,
            bound(&mcp_normal, owner(PROJECT)),
        ),
        (
            "MCP read-only",
            &here,
            &mcp_read_only,
            bound(&mcp_read_only, owner(PROJECT)),
        ),
        (
            "MCP destructive",
            &here,
            &mcp_destructive,
            bound(&mcp_destructive, owner(PROJECT)),
        ),
        (
            "agent context",
            &here,
            &agent,
            bound(&agent, owner(PROJECT)),
        ),
    ] {
        println!("{what}");
        let mut binding = MetricsBinding::new(connection);
        binding.bind(record).unwrap();
        let reads = Cell::new(0);
        assert_refused(read_metrics(
            served, connection, &binding, &recorder, &reads,
        ));
        assert_eq!(reads.get(), 0, "{what}");
    }
}

#[test]
fn a_metrics_binding_accepts_one_matching_record_and_retires_it() {
    let connection = cli();
    let other_connection = cli();
    let request = connection.for_request(RequestId(1.try_into().unwrap()), OpClass::Read, None);
    let mut binding = MetricsBinding::new(&connection);
    let owner_record = authenticated(&connection, owner(PROJECT), None);
    let mut recorder = TickRecorder::new(SystemMonotonic::new());
    record_a_tick(&mut recorder);
    let reads = Cell::new(0);
    let served = served(None);
    let read = |binding: &MetricsBinding, request: &OpContext| {
        read_metrics(&served, request, binding, &recorder, &reads)
    };

    assert_refused(read(&binding, &request));
    assert_refused(binding.bind(authenticated(&other_connection, owner(PROJECT), None)));
    assert_refused(read(&binding, &request));
    assert_eq!(reads.get(), 0);

    binding.bind(owner_record.clone()).unwrap();
    assert_refused(binding.bind(owner_record.clone()));
    assert_refused(binding.bind(authenticated(&connection, worker(), None)));
    assert_refused(read(&binding, &other_connection));
    assert_eq!(reads.get(), 0);
    assert_eq!(read(&binding, &request).unwrap(), recorder.last());
    assert_eq!(reads.get(), 1);

    binding.retire();
    assert_refused(read(&binding, &request));
    assert_refused(binding.bind(owner_record));
    binding.retire();
    assert_refused(read(&binding, &request));
    assert_eq!(reads.get(), 1);
}

#[test]
fn retiring_an_unbound_metrics_handle_prevents_its_first_binding() {
    let connection = cli();
    let mut binding = MetricsBinding::new(&connection);
    binding.retire();
    assert_refused(binding.bind(authenticated(&connection, owner(PROJECT), None)));

    let recorder = TickRecorder::new(SystemMonotonic::new());
    let reads = Cell::new(0);
    assert_refused(read_metrics(
        &served(None),
        &connection,
        &binding,
        &recorder,
        &reads,
    ));
    assert_eq!(reads.get(), 0);
}
