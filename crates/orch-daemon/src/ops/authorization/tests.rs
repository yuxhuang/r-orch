use std::sync::{Arc, Mutex};

use orch_core::store::leases::Lease;
use orch_core::store::{
    self, Caller, CommitEvidence, Lane, Principal, ReadSnapshot, Storage, StorageExt, WriteWork,
};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use orch_proto::ops::Request;

use super::session::{Authenticated, Served, enter};
use super::{Authority, DaemonOperation, OpContext, Subject};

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
                |trusted| port.read(trusted),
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
                |trusted| port.transaction(trusted, Lane::Entities, |_| Ok(())),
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
                |trusted| port.transaction(trusted, Lane::Claims, |_| Ok(())),
            )
            .unwrap()
            .await
            .unwrap();
            assert_eq!(port.opens(), (vec![], vec![caller]));
        }
    }
}
