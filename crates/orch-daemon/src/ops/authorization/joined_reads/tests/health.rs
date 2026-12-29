//! F4 on the three routes which carry storage health: who is told, how often
//! the sample is asked for, and what a failed read leaves. The rows are
//! invented in a temporary database of the test's own. No runtime starts,
//! nothing is dispatched, and the health supplier answers one of the texts the
//! engine writes.

use std::cell::Cell;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use orch_core::store::leases::{ClaimOutcome, Lease, NewLease};
use orch_core::store::{Entity, Lane, Storage, StorageExt, StoreError};
use orch_engine::joined_controls::Sample;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{ActiveClaim, SqliteStorage, StorageOptions};
use orch_proto::ops::results::{DaemonStatus, DispatchState, DoctorReport, OwnershipStatus};
use orch_proto::path::WirePath;
use serde_json::{Value, json};

use super::super::daemon_status::{AdmittedDaemonStatus, RunningWork};
use super::super::diagnostics::AdmittedDoctor;
use super::super::status::AdmittedStatus;
use super::*;
use crate::ops::OpContext;
use crate::ops::state_projection::DaemonProcess;

const GRANTED: i64 = 4_000_000_000_000;
const COMMIT: u64 = 7;

/// A runtime with nothing to report and no checkpoint job.
const CLEAR: &str = concat!(
    r#"{"writer":null,"pooled_read_failures":null,"checkpoint":null,"finishes":null,"#,
    r#""last_tool_failure":{"backup":null,"export":null,"query":null}}"#,
);
/// A latched writer, a read streak, exhausted finishes and a failed backup.
const FAILED: &str = concat!(
    r#"{"writer":{"connection":"tool","causes":["#,
    r#"{"side":"rollback","cause":"rollback_left_transaction_open"}]},"#,
    r#""pooled_read_failures":3,"checkpoint":null,"#,
    r#""finishes":{"unspooled":2,"counter_exhausted":true},"#,
    r#""last_tool_failure":{"backup":{"at":1000,"code":"space"},"#,
    r#""export":null,"query":null}}"#,
);
/// Words which only a health member holds.
const DISCLOSING: [&str; 4] = [
    "health",
    "pooled_read_failures",
    "counter_exhausted",
    "last_tool_failure",
];

const KINDS: [CallerKind; 5] = [
    CallerKind::Cli,
    CallerKind::Tui,
    CallerKind::Web,
    CallerKind::Mcp,
    CallerKind::Agent,
];
const MODES: [SessionMode; 3] = [
    SessionMode::Normal,
    SessionMode::ReadOnly,
    SessionMode::AllowDestructive,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    Status,
    Daemon,
    Doctor,
}

const ROUTES: [Route; 3] = [Route::Status, Route::Daemon, Route::Doctor];

fn frame(op: &str) -> RequestFrame3 {
    let line = format!(r#"{{"id":1,"req":{{"op":"{op}","args":{{}}}}}}"#);
    RequestFrame3::decode(line.as_bytes()).expect("a request without arguments")
}

impl Route {
    fn request(self) -> RequestFrame3 {
        frame(match self {
            Self::Status => "status.get",
            Self::Daemon => "daemon.status",
            Self::Doctor => "doctor.run",
        })
    }
}

fn wire(text: &str) -> Value {
    serde_json::from_str(text).expect("the literal is JSON")
}

fn process() -> DaemonProcess {
    DaemonProcess {
        pid: 4242,
        started_at: "2026-01-01T00:00:00.000Z".into(),
    }
}

/// The daemon's own record of itself.
fn memory() -> DaemonStatus {
    let path = |text: &str| WirePath::new(text).expect("an invented path");
    DaemonStatus {
        pid: 4242,
        project_root: path("/invented"),
        socket: path("/invented/orch.sock"),
        protocol: 3,
        binary: "test".into(),
        instance: "daemon_1".into(),
        executable: path("/invented/orch"),
        started_at: "2026-01-01T00:00:00.000Z".into(),
        dispatch: DispatchState {
            dispatch_on: false,
            batch_active: true,
        },
        running_tasks: vec!["tsk_from_memory".into()],
        sessions: 1,
        session_cap: 64,
        busy_rejections: 0,
        ownership: OwnershipStatus::Held,
        removed_env: Vec::new(),
    }
}

fn probed() -> DoctorReport {
    DoctorReport {
        checks: Vec::new(),
        adapters_ready: 1,
        adapters_total: 2,
    }
}

fn broken() -> NativeReadError {
    NativeReadError::Store(StoreError::Backend(orch_core::Error::other(
        "invented failure",
    )))
}

/// One authenticated connection and what the daemon serves it with.
struct Connected {
    connection: OpContext,
    record: Authenticated,
    lease: Option<Lease>,
    now_ms: i64,
}

impl Connected {
    fn new(
        caller: Caller,
        lease: Option<&Lease>,
        kind: CallerKind,
        mode: SessionMode,
        claims_agent: bool,
    ) -> Self {
        let mut connection = session(kind, mode);
        connection.session.caller.agent_id =
            claims_agent.then(|| "agt_1".try_into().expect("a bounded id"));
        let record = Authenticated {
            session_id: connection.session_id,
            caller,
            lease: lease.cloned(),
        };
        Self {
            connection,
            record,
            lease: lease.cloned(),
            // At the deadline a lease is still held.
            now_ms: lease.map_or(GRANTED, |lease| lease.expires_at),
        }
    }

    fn cli(caller: Caller, lease: Option<&Lease>) -> Self {
        Self::new(caller, lease, CallerKind::Cli, SessionMode::Normal, false)
    }

    fn served(&self) -> Served<'_> {
        Served {
            project: PROJECT,
            lease: self.lease.as_ref(),
            now_ms: self.now_ms,
        }
    }

    fn state_view(&self, request: &RequestFrame3) -> Result<AdmittedStatus, ErrorBody> {
        let record = Some(&self.record);
        AdmittedStatus::admit(&self.served(), &self.connection, record, request, COMMIT)
    }

    fn daemon_view(&self) -> Result<AdmittedDaemonStatus, ErrorBody> {
        let (record, request) = (Some(&self.record), Route::Daemon.request());
        AdmittedDaemonStatus::admit(&self.served(), &self.connection, record, &request, COMMIT)
    }
}

type Lent<T> =
    Box<dyn for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T> + Send>;

/// A project made for one test, with one claimed task.
struct Invented {
    storage: SqliteStorage,
    lease: Lease,
    probes: Cell<usize>,
    _root: tempfile::TempDir,
}

impl Invented {
    async fn new() -> Self {
        Self::with_options(StorageOptions::default()).await
    }

    async fn with_options(options: StorageOptions) -> Self {
        let root = tempfile::tempdir().expect("a temporary folder");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        let data =
            DataDir::acquire(&root.path().join("sqlite"), &holder).expect("a new data directory");
        let storage = SqliteStorage::open(Arc::new(data), options).expect("a new database");
        let lease = storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                let task = json!({
                    "id": "tsk_1", "title": "Invented task", "description": "",
                    "status": "in_progress", "priority": 2,
                    "created_at": "2026-01-01T00:00:00.000Z",
                    "updated_at": "2026-01-01T00:00:00.000Z",
                    "attempts": 1, "max_attempts": 3,
                });
                let agent = json!({
                    "id": "agt_1", "name": "agt_1", "adapter": "claude", "status": "idle",
                    "role": "Invented role", "config": {},
                    "stats": {
                        "tasks_completed": 0, "tasks_failed": 0,
                        "total_runs": 0, "total_runtime_ms": 0,
                    },
                });
                let run = json!({
                    "id": "run_1", "task_id": "tsk_1", "agent_id": "agt_1", "attempt": 1,
                    "status": "running", "started_at": "2026-01-01T00:00:00.000Z",
                    "workspace_path": "invented-workspace", "prompt": "invented prompt",
                });
                unit.create(Entity::Task(Box::new(
                    serde_json::from_value(task).expect("an invented task"),
                )))?;
                unit.create(Entity::Agent(Box::new(
                    serde_json::from_value(agent).expect("an invented agent"),
                )))?;
                unit.create(Entity::Run(Box::new(
                    serde_json::from_value(run).expect("an invented run"),
                )))?;
                let claim = NewLease {
                    task: "tsk_1".into(),
                    agent: "agt_1".into(),
                    run: "run_1".into(),
                };
                match unit.claim_lease(&claim, GRANTED)? {
                    ClaimOutcome::Granted(lease) => Ok(lease),
                    ClaimOutcome::Held(held) => panic!("the claim is new: {held:?}"),
                }
            })
            .await
            .expect("the invented rows are stored");
        Self {
            storage,
            lease,
            probes: Cell::new(0),
            _root: root,
        }
    }

    fn task_caller(&self) -> Caller {
        Caller {
            principal: Principal::Task {
                identity: "task".into(),
                task: self.lease.task.clone(),
                run: self.lease.run.clone(),
                lineage: self.lease.lineage.clone(),
                epoch: self.lease.epoch,
            },
            project: PROJECT.into(),
        }
    }

    async fn lend<T>(&self, caller: Caller, work: Lent<T>) -> Result<T, NativeReadError> {
        let (snapshot, claims) = self
            .storage
            .read_with_activity(caller)
            .await
            .map_err(NativeReadError::Store)?;
        let done = work(snapshot.as_ref(), claims).await;
        Ok(done)
    }

    /// One call of `route` with storage which reads. `asked` counts the health
    /// samples.
    async fn answer(
        &self,
        route: Route,
        from: &Connected,
        asked: &Cell<usize>,
        sample: impl FnOnce() -> Result<Value, NativeReadError>,
    ) -> Result<ReadReply, ErrorBody> {
        let health = |caller: Caller| {
            assert_eq!(
                caller, from.record.caller,
                "sampled for the admitted caller"
            );
            asked.set(asked.get() + 1);
            ready(sample())
        };
        match route {
            Route::Status => {
                from.state_view(&route.request())?
                    .run_with_health(process(), |caller, work| self.lend(caller, work), health)
                    .await
            }
            Route::Daemon => {
                from.daemon_view()?
                    .run(
                        memory(),
                        process(),
                        |caller, work| self.lend(caller, work),
                        |_| ready(Ok(Some(true))),
                        || Sample {
                            dispatch_on: true,
                            batch_active: false,
                        },
                        health,
                    )
                    .await
            }
            Route::Doctor => {
                let (record, request) = (Some(&from.record), route.request());
                let served = from.served();
                AdmittedDoctor::admit(&served, &from.connection, record, &request, COMMIT)?
                    .run(
                        |_| Ok(()),
                        || {
                            self.probes.set(self.probes.get() + 1);
                            ready(Ok(probed()))
                        },
                        health,
                    )
                    .await
            }
        }
    }
}

/// The `ok` of a reply of one line, and the line.
fn sent(reply: &ReadReply) -> (Value, String) {
    let lines: Vec<Vec<u8>> = reply.lines().collect();
    assert_eq!(lines.len(), 1, "a reply of one line");
    let text = String::from_utf8(lines.concat()).expect("a reply is UTF-8");
    let ok = wire(&text)["ok"].take();
    assert!(ok.is_object(), "{text}");
    (ok, text)
}

fn without(ok: &mut Value, member: &str) -> Option<Value> {
    ok.as_object_mut().expect("an object").remove(member)
}

/// Every principal, client kind, mode and claimed agent id on every route.
#[tokio::test]
async fn health_is_sampled_and_carried_for_the_owners_cli_session_alone() {
    let invented = Invented::new().await;
    let principals = [
        ("owner", owner(PROJECT), None),
        ("task", invented.task_caller(), Some(&invented.lease)),
        ("worker", worker(), None),
    ];
    let (mut disclosed, mut refused) = (0, 0);
    for sample in [CLEAR, FAILED] {
        for (name, caller, lease) in &principals {
            // What the first admitted call of each route was told, without the
            // owner-only members.
            let mut bases: Vec<(Route, Value)> = Vec::new();
            for (kind, mode, claims_agent, route) in KINDS.into_iter().flat_map(|kind| {
                MODES.into_iter().flat_map(move |mode| {
                    [false, true].into_iter().flat_map(move |claims| {
                        ROUTES.map(move |route| (kind, mode, claims, route))
                    })
                })
            }) {
                let case = format!("{name} {kind:?} {mode:?} {claims_agent} {route:?}");
                let from = Connected::new(caller.clone(), *lease, kind, mode, claims_agent);
                let (asked, probes) = (Cell::new(0), invented.probes.get());
                let answered = invented
                    .answer(route, &from, &asked, || Ok(wire(sample)))
                    .await;
                // Worker: no row of these three. MCP: `daemon.status` is not
                // one of its tools.
                if *name == "worker" || (kind == CallerKind::Mcp && route == Route::Daemon) {
                    let error = answered.expect_err(&case);
                    assert_eq!(error.code, ErrorCode::NotPermitted, "{case}");
                    assert_eq!(error.execution, Execution::NotExecuted, "{case}");
                    assert_eq!((asked.get(), invented.probes.get()), (0, probes), "{case}");
                    refused += 1;
                    continue;
                }
                let told = *name == "owner" && kind == CallerKind::Cli;
                let (mut ok, text) = sent(&answered.expect(&case));
                assert_eq!(asked.get(), usize::from(told), "{case}");
                assert_eq!(
                    invented.probes.get() - probes,
                    usize::from(route == Route::Doctor),
                    "{case}"
                );
                assert_eq!(
                    without(&mut ok, "health"),
                    told.then(|| wire(sample)),
                    "{case}"
                );
                if told {
                    disclosed += 1;
                    assert!(text.contains(&format!(r#""health":{sample}"#)), "{case}");
                } else {
                    for word in DISCLOSING {
                        assert!(!text.contains(word), "{case}: {word}");
                    }
                }
                assert_eq!(
                    without(&mut ok, "open_attention").is_some(),
                    told && route == Route::Status,
                    "{case}"
                );
                match bases.iter().find(|(seen, _)| *seen == route) {
                    Some((_, base)) => assert_eq!(&ok, base, "{case}"),
                    None => bases.push((route, ok)),
                }
            }
            assert_eq!(bases.len(), if *name == "worker" { 0 } else { 3 }, "{name}");
        }
    }
    // Per sample: three modes and two claims on three routes are told; a worker
    // is refused all ninety calls, and MCP six of each other principal's.
    assert_eq!((disclosed, refused), (2 * 18, 2 * (90 + 6 + 6)));
    assert!(
        !CLEAR.contains(r#""writer":{"#) && FAILED.contains(r#""writer":{"#),
        "one sample is healthy and one is not"
    );
}

/// What refuses a call before it, refuses it on each route, and nothing is
/// asked of any supplier.
#[tokio::test]
async fn a_refused_connection_is_asked_nothing() {
    let invented = Invented::new().await;
    let by_owner = || Connected::cli(owner(PROJECT), None);
    let by_task = || Connected::cli(invented.task_caller(), Some(&invented.lease));

    let mut wrong_session = by_owner();
    wrong_session.record.session_id = session(CallerKind::Cli, SessionMode::Normal).session_id;
    let wrong_project = Connected::cli(owner("other"), None);
    let mut superseded = by_task();
    if let Some(lease) = &mut superseded.lease {
        lease.epoch += 1;
    }
    let mut expired = by_task();
    expired.now_ms += 1;
    let mut released = by_task();
    released.lease = None;

    for (what, from) in [
        ("another session", &wrong_session),
        ("another project", &wrong_project),
        ("a superseded lease", &superseded),
        ("an expired lease", &expired),
        ("a released lease", &released),
    ] {
        for route in ROUTES {
            let asked = Cell::new(0);
            let error = invented
                .answer(route, from, &asked, || Ok(wire(FAILED)))
                .await
                .expect_err(what);
            assert_eq!(error.code, ErrorCode::NotPermitted, "{what} {route:?}");
            assert_eq!(error.execution, Execution::NotExecuted, "{what} {route:?}");
            assert_eq!(
                (asked.get(), invented.probes.get()),
                (0, 0),
                "{what} {route:?}"
            );
        }
    }

    // A connection which was never authenticated.
    let from = by_owner();
    let served = from.served();
    for route in ROUTES {
        let request = route.request();
        let code = match route {
            Route::Status => {
                AdmittedStatus::admit(&served, &from.connection, None, &request, COMMIT).map(|_| ())
            }
            Route::Daemon => {
                AdmittedDaemonStatus::admit(&served, &from.connection, None, &request, COMMIT)
                    .map(|_| ())
            }
            Route::Doctor => {
                AdmittedDoctor::admit(&served, &from.connection, None, &request, COMMIT).map(|_| ())
            }
        }
        .expect_err("no record")
        .code;
        assert_eq!(code, ErrorCode::NotPermitted, "{route:?}");
    }
}

/// `state.get` shares the entry of `status.get` and has no such member.
#[tokio::test]
async fn a_state_view_is_asked_for_no_sample() {
    let invented = Invented::new().await;
    let asked = Cell::new(0);
    let reply = Connected::cli(owner(PROJECT), None)
        .state_view(&frame("state.get"))
        .expect("the owner reads the state")
        .run_with_health(
            process(),
            |caller, work| invented.lend(caller, work),
            |_| {
                asked.set(asked.get() + 1);
                ready(Ok(wire(FAILED)))
            },
        )
        .await
        .expect("the state is read");
    let (_, text) = sent(&reply);
    assert_eq!(asked.get(), 0);
    for word in DISCLOSING {
        assert!(!text.contains(word), "{word}");
    }
}

/// A sample which is refused, or which the closed type does not read, is never
/// left out as if the storage were healthy.
#[tokio::test]
async fn a_sample_which_cannot_be_had_fails_the_call() {
    let invented = Invented::new().await;
    let from = Connected::cli(owner(PROJECT), None);
    for route in ROUTES {
        let asked = Cell::new(0);
        for (sample, code) in [
            (NativeReadError::Stopping, ErrorCode::ShuttingDown),
            (NativeReadError::NotPermitted, ErrorCode::NotPermitted),
        ] {
            let error = invented
                .answer(route, &from, &asked, || Err(sample))
                .await
                .expect_err("a refused sample");
            assert_eq!(
                (error.code, error.execution),
                (code, Execution::NotExecuted)
            );
        }
        for unread in [
            json!({}),
            json!(null),
            wire(&FAILED.replacen("\"space\"", "\"/invented/secret\"", 1)),
        ] {
            let error = invented
                .answer(route, &from, &asked, || Ok(unread))
                .await
                .expect_err("an unreadable sample");
            assert_eq!(
                error,
                ErrorBody::new(
                    ErrorCode::General,
                    "storage health could not be read",
                    Execution::NotExecuted,
                )
            );
        }
        assert_eq!(asked.get(), 5, "{route:?}");
    }
}

/// `status.get` keeps the error of a failed read. It has no fallback, and the
/// client asks `daemon.status` instead.
#[tokio::test]
async fn a_status_read_which_fails_asks_for_no_sample() {
    let asked = Cell::new(0);
    for (failure, code, execution) in [
        (broken(), ErrorCode::General, Execution::Unknown),
        (
            NativeReadError::Stopping,
            ErrorCode::ShuttingDown,
            Execution::NotExecuted,
        ),
        (
            NativeReadError::NotPermitted,
            ErrorCode::NotPermitted,
            Execution::NotExecuted,
        ),
    ] {
        let error = Connected::cli(owner(PROJECT), None)
            .state_view(&Route::Status.request())
            .expect("the owner reads the status")
            .run_with_health(
                process(),
                |_, _| ready(Err(failure)),
                |_| {
                    asked.set(asked.get() + 1);
                    ready(Ok(wire(FAILED)))
                },
            )
            .await
            .expect_err("a failed read");
        assert_eq!((error.code, error.execution), (code, execution));
    }
    assert_eq!(asked.get(), 0);
}

/// Which read of `daemon.status` fails.
#[derive(Debug, Clone, Copy)]
enum Fails {
    Snapshot,
    View,
    Switch,
}

#[tokio::test]
async fn daemon_status_marks_an_unread_base_and_still_tells_the_owner() {
    let invented = Invented::new().await;
    let by_owner = Connected::cli(owner(PROJECT), None);
    let by_task = Connected::cli(invented.task_caller(), Some(&invented.lease));
    for fails in [Fails::Snapshot, Fails::View, Fails::Switch] {
        for (from, told) in [(&by_owner, true), (&by_task, false)] {
            // The sample sees what the failed read latched: it is taken after.
            let (latched, switched, asked) = (Cell::new(false), Cell::new(0), Cell::new(0));
            let reply = from
                .daemon_view()
                .expect("admitted")
                .run(
                    memory(),
                    process(),
                    |caller, work: RunningWork| {
                        let (invented, latched) = (&invented, &latched);
                        async move {
                            match fails {
                                Fails::Snapshot => {
                                    latched.set(true);
                                    Err(broken())
                                }
                                Fails::View => {
                                    latched.set(true);
                                    Ok(Ok(None))
                                }
                                Fails::Switch => invented.lend(caller, work).await,
                            }
                        }
                    },
                    |_| {
                        switched.set(switched.get() + 1);
                        latched.set(true);
                        ready(Err(broken()))
                    },
                    || panic!("an unsuccessful read cannot sample the book"),
                    |_| {
                        asked.set(asked.get() + 1);
                        ready(Ok(wire(if latched.get() { FAILED } else { CLEAR })))
                    },
                )
                .await
                .expect("an unread base is still a success");
            let (ok, text) = sent(&reply);
            assert_eq!(ok["dispatch"], "unreadable", "{fails:?}");
            assert_eq!(ok.get("running_tasks"), Some(&Value::Null), "{fails:?}");
            assert_eq!(ok["pid"], 4242);
            assert_eq!(
                switched.get(),
                usize::from(matches!(fails, Fails::Switch)),
                "{fails:?}"
            );
            assert_eq!(asked.get(), usize::from(told), "{fails:?}");
            assert_eq!(
                ok.get("health"),
                told.then(|| wire(FAILED)).as_ref(),
                "{fails:?}"
            );
            assert!(!text.contains("invented failure"), "{text}");
            assert!(!text.contains("tsk_from_memory"), "{text}");
        }
    }
}

#[tokio::test]
async fn an_overloaded_snapshot_keeps_the_status_error_and_daemon_memory() {
    let invented = Invented::with_options(
        StorageOptions {
            read_connections: 1,
            // Hold the sole reader until it is explicitly released, even if
            // the debug admission window or the host's scheduling is slow.
            snapshot_idle: Duration::MAX,
            ..StorageOptions::default()
        }
        .with_production_admission(),
    )
    .await;
    let pinned = invented
        .storage
        .read(owner(PROJECT))
        .await
        .expect("the only snapshot is pinned");
    let standalone = invented.storage.read_with_activity(owner(PROJECT)).await;
    let Err(error) = standalone else {
        panic!("a second snapshot must be refused");
    };
    let expected = crate::ops::protocol3::read_error(&error);
    assert_eq!(
        (expected.code, expected.execution),
        (ErrorCode::Overloaded, Execution::NotExecuted)
    );

    let from = Connected::cli(owner(PROJECT), None);
    let status = from
        .state_view(&Route::Status.request())
        .expect("the CLI owner is admitted")
        .run_with_health(
            process(),
            |caller, work| invented.lend(caller, work),
            |_| async { panic!("a failed status read asks for no health") },
        )
        .await;
    assert_eq!(status.expect_err("status keeps its read error"), expected);

    let reply = from
        .daemon_view()
        .expect("the CLI owner is admitted")
        .run(
            memory(),
            process(),
            |caller, work| invented.lend(caller, work),
            |_| async { panic!("an unread snapshot cannot supply stored dispatch") },
            || panic!("an unread snapshot cannot supply live dispatch"),
            |_| ready(Ok(wire(CLEAR))),
        )
        .await
        .expect("daemon status answers from memory");
    let (answer, _) = sent(&reply);
    assert_eq!(answer.get("running_tasks"), Some(&Value::Null));
    assert_eq!(answer["dispatch"], "unreadable");
    assert_eq!(answer["health"], wire(CLEAR));
    assert_eq!(
        pinned
            .read_leases()
            .await
            .expect("the held view is still pinned")
            .len(),
        1
    );
    drop(pinned);
    invented
        .storage
        .close()
        .await
        .expect("close the fixture store");
}

/// C-4: a refusal, a stop and a lost lease are errors, never the unread mark.
#[tokio::test]
async fn daemon_status_never_marks_a_refusal_as_unread() {
    let from = Connected::cli(owner(PROJECT), None);
    let failures: [fn() -> NativeReadError; 3] = [
        || NativeReadError::Stopping,
        || NativeReadError::NotPermitted,
        || NativeReadError::Store(StoreError::StaleEpoch),
    ];
    for failure in failures {
        let expected = native_error(failure());
        for at_switch in [false, true] {
            let (switched, asked) = (Cell::new(0), Cell::new(0));
            let error = from
                .daemon_view()
                .expect("admitted")
                .run(
                    memory(),
                    process(),
                    |_, _| {
                        ready(if at_switch {
                            Ok(Ok(Some(Vec::new())))
                        } else {
                            Err(failure())
                        })
                    },
                    |_| {
                        switched.set(switched.get() + 1);
                        ready(Err(failure()))
                    },
                    || panic!("an unsuccessful read cannot sample the book"),
                    |_| {
                        asked.set(asked.get() + 1);
                        ready(Ok(wire(FAILED)))
                    },
                )
                .await
                .expect_err("a refusal");
            assert_eq!(error, expected, "at the switch: {at_switch}");
            assert_eq!(
                (switched.get(), asked.get()),
                (usize::from(at_switch), 0),
                "at the switch: {at_switch}"
            );
        }
    }
    // A view which refuses the reader is not an unread view either.
    let error = from
        .daemon_view()
        .expect("admitted")
        .run(
            memory(),
            process(),
            |_, _| ready(Ok(Err(refusal()))),
            |_| ready(Ok(None)),
            || panic!("an unsuccessful read cannot sample the book"),
            |_| ready(Ok(wire(FAILED))),
        )
        .await
        .expect_err("a refused view");
    assert_eq!(error, refusal());
}

#[tokio::test]
async fn daemon_status_reads_the_running_tasks_and_the_saved_switch() {
    let invented = Invented::new().await;
    let from = Connected::cli(owner(PROJECT), None);
    for (saved, dispatch_on, batch_active) in [
        (Some(true), true, false),
        (Some(true), false, true),
        (Some(false), true, false),
        (None, true, false),
    ] {
        let row_read = Cell::new(false);
        let reply = from
            .daemon_view()
            .expect("admitted")
            .run(
                memory(),
                process(),
                |caller, work| invented.lend(caller, work),
                |_| {
                    row_read.set(true);
                    ready(Ok(saved))
                },
                || {
                    assert!(row_read.get(), "sample after reading the saved switch");
                    Sample {
                        dispatch_on,
                        batch_active,
                    }
                },
                |_| ready(Ok(wire(CLEAR))),
            )
            .await
            .expect("both reads succeed");
        let (ok, _) = sent(&reply);
        assert_eq!(
            ok["dispatch"],
            json!({"dispatch_on": dispatch_on, "batch_active": batch_active}),
            "{saved:?} {dispatch_on} {batch_active}"
        );
        assert_eq!(ok["running_tasks"], json!(["tsk_1"]));
    }
}

/// Every name the engine's health report can write is one the closed type
/// reads. The engine's own tests pin the same names to its variants.
#[test]
fn every_name_the_engine_writes_decodes() {
    let read = |report: Value| {
        serde_json::from_value::<StorageHealth>(report.clone())
            .unwrap_or_else(|_| panic!("{report}"))
    };
    for text in [CLEAR, FAILED] {
        read(wire(text));
    }
    let mut report = wire(FAILED);
    for connection in ["writer", "reader", "checkpoint", "tool", "artifact"] {
        report["writer"]["connection"] = json!(connection);
        read(report.clone());
    }
    for side in ["operation", "rollback"] {
        for cause in [
            "sqlite_corrupt",
            "sqlite_not_a_database",
            "consecutive_io_errors",
            "retry_without_commit",
            "settlement_failed",
            "logical_corruption",
            "rollback_left_transaction_open",
            "synchronous_not_restored",
        ] {
            report["writer"]["causes"] = json!([{"side": side, "cause": cause}]);
            read(report.clone());
        }
    }
    for code in [
        "unavailable",
        "generation",
        "project",
        "naming",
        "space",
        "measurement",
        "calculation",
        "parent",
        "failed",
    ] {
        report["last_tool_failure"]["backup"]["code"] = json!(code);
        read(report.clone());
    }
}
