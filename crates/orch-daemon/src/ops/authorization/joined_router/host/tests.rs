//! The session front on an in-memory stream, over the refusing runtime: no
//! engine, no storage, no socket and no daemon. The runtime's own side of each
//! operation is proved by the router's tests.

use std::sync::atomic::AtomicBool;

use orch_engine::NativeReadError;
use orch_engine::peer_facade::RemoveAnswer;
use orch_infra::models::SnapshotDiscoveryRuntime;
use orch_infra::process::EnvSnapshot;
use orch_infra::storage::global_config::FileGlobalConfigStore;
use orch_infra::storage::paths::Paths;
use orch_proto::handshake::{
    CallerKind, HandshakeReply, Hello, HelloFrame, ProjectId, Reply as Handshake, SessionMode,
};
use orch_proto::ops::results::OwnershipStatus;
use orch_proto::path::WirePath;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};

use super::super::tests::Refusing;
use super::*;
use crate::session::{Peer, Server, ServerConfig};

/// Bounds every wait, so that a lost reply fails the test instead of hanging.
const BOUND: Duration = Duration::from_secs(10);
const PROJECT_ID: ProjectId = ProjectId { dev: 1, ino: 2 };

impl JoinedSessions for Front<Refusing, JoinedHost> {
    fn serve(
        &self,
        connection: JoinedConnection,
    ) -> Pin<Box<dyn Future<Output = Result<(), ErrorBody>> + Send + '_>> {
        Box::pin(serve_owner(self, connection))
    }

    fn session_counts(&self, sessions: u32, busy_rejections: u64) {
        self.host.update_session_counts(sessions, busy_rejections);
    }
}

/// What a probe run that never ends has seen.
#[derive(Default)]
pub(in crate::ops::authorization::joined_router) struct Stall {
    started: AtomicBool,
    dropped: AtomicBool,
}

struct Dropped(Arc<Stall>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.dropped.store(true, Ordering::SeqCst);
    }
}

fn stalled_probes(stall: Arc<Stall>) -> Box<dyn Fn() -> ProbeRun + Send + Sync> {
    Box::new(move || {
        let stall = Arc::clone(&stall);
        Box::pin(async move {
            let _dropped = Dropped(Arc::clone(&stall));
            stall.started.store(true, Ordering::SeqCst);
            std::future::pending().await
        })
    })
}

fn facts(root: &std::path::Path, probes: Box<dyn Fn() -> ProbeRun + Send + Sync>) -> HostFacts {
    fixture_facts(
        root,
        probes,
        Arc::new(crate::composition::StopControl::new()),
    )
}

pub(crate) fn fixture_facts(
    root: &std::path::Path,
    probes: Box<dyn Fn() -> ProbeRun + Send + Sync>,
    stop: Arc<dyn StopAdmission>,
) -> HostFacts {
    let path = |text: &str| WirePath::new(text).expect("an invented path");
    let discovery = Arc::new(SnapshotDiscoveryRuntime::new(EnvSnapshot {
        base: vec![("HOME".into(), root.as_os_str().to_owned())],
        forced: Vec::new(),
    }));
    let discovery_work = Arc::clone(discovery.spawn_work());
    HostFacts {
        remote_files: FileRemoteStore::new(orch_infra::storage::Paths::new(root)),
        status: DaemonStatus {
            pid: 4242,
            project_root: WirePath::new(root).expect("the fixture root is absolute"),
            socket: path("/invented/orch.sock"),
            protocol: 3,
            binary: orch_proto::BINARY_VERSION.into(),
            instance: "daemon_1".into(),
            executable: path("/invented/orch"),
            started_at: "2026-01-01T00:00:00.000Z".into(),
            dispatch: DispatchState {
                dispatch_on: false,
                batch_active: false,
            },
            running_tasks: Vec::new(),
            sessions: 0,
            session_cap: 64,
            busy_rejections: 0,
            ownership: OwnershipStatus::Held,
            removed_env: Vec::new(),
        },
        global_config: FileGlobalConfigStore::at(root.join("global.yml")).into(),
        discovery,
        discovery_work,
        probes,
        disk: Arc::new(|_| {
            Box::pin(std::future::ready(Ok(FilesystemSpace {
                available_bytes: 1 << 40,
                total_bytes: 1 << 41,
            })))
        }),
        task_ids: Arc::new(orch_infra::ids::NanoIdGenerator),
        peer_removal: Arc::new(|_, alias, _, edit| {
            Box::pin(async move {
                if alias == "held" {
                    return Ok(RemoveAnswer::Unconfirmed(vec!["run_held".into()]));
                }
                Ok(match edit(Box::new(|_| true)).await {
                    Ok(()) => RemoveAnswer::Removed,
                    Err(error) => RemoveAnswer::Edit(error),
                })
            })
        }),
        peer_registration: Arc::new(|| Box::new(|_| {})),
        requests: None,
        stop,
    }
}

/// A joined server over `runtime`, on an invented project.
pub(super) struct Daemon {
    root: tempfile::TempDir,
    server: Arc<Server>,
    pub(super) runtime: Arc<Refusing>,
    host: Arc<JoinedHost>,
    stall: Arc<Stall>,
}

pub(in crate::ops::authorization::joined_router) fn front(
    root: &std::path::Path,
    runtime: Refusing,
) -> (Front<Refusing, JoinedHost>, Arc<Stall>) {
    let stall = Arc::new(Stall::default());
    let clock: Arc<dyn Clock> = Arc::new(orch_infra::clock::SystemClock);
    let front = Front {
        project: root.to_str().expect("the fixture path is UTF-8").into(),
        runtime: Arc::new(runtime),
        last_tick: None,
        host: Arc::new(JoinedHost::new(
            facts(root, stalled_probes(Arc::clone(&stall))),
            Arc::clone(&clock),
        )),
        hub: Arc::default(),
        observations: Arc::default(),
        next_subscription: Arc::new(AtomicU64::new(1)),
        instance: "invented".into(),
        boundary: Arc::new(OperationBoundary::new()),
        clock,
    };
    (front, stall)
}

fn euid() -> u32 {
    nix::unistd::geteuid().as_raw()
}

pub(super) fn daemon(runtime: Refusing) -> Daemon {
    let root = tempfile::tempdir().expect("a new invented project");
    let (front, stall) = front(root.path(), runtime);
    serve_front(root, front, stall)
}

/// A joined server whose host runs the probes `probes` makes, over a runtime
/// that admits the doctor.
fn daemon_probing(
    probes: impl FnOnce(&Arc<Mutex<Observations>>) -> Box<dyn Fn() -> ProbeRun + Send + Sync>,
) -> Daemon {
    let root = tempfile::tempdir().expect("a new invented project");
    let (mut front, stall) = front(root.path(), Refusing::failing(|| NativeReadError::Stopping));
    let probes = probes(&front.observations);
    front.host = Arc::new(JoinedHost::new(
        facts(root.path(), probes),
        Arc::clone(&front.clock),
    ));
    serve_front(root, front, stall)
}

fn serve_front(
    root: tempfile::TempDir,
    front: Front<Refusing, JoinedHost>,
    stall: Arc<Stall>,
) -> Daemon {
    let (runtime, host) = (Arc::clone(&front.runtime), Arc::clone(&front.host));
    let server = Server::joined(
        ServerConfig {
            project_root: root.path().into(),
            project_id: PROJECT_ID,
            instance: "daemon_1".into(),
            pid: 4242,
            // The joined front reads protocol 3 alone, whatever is asked here.
            protocol: orch_proto::LOCAL_PROTOCOL,
            binary: orch_proto::BINARY_VERSION.into(),
            euid: euid(),
        },
        Arc::new(front),
    );
    Daemon {
        root,
        server,
        runtime,
        host,
        stall,
    }
}

pub(super) type Client = BufReader<DuplexStream>;

fn connect(daemon: &Daemon, uid: u32) -> Client {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    daemon.server.admit(
        stream,
        Peer {
            uid: Some(uid),
            pid: None,
        },
    );
    BufReader::new(client)
}

async fn send(client: &mut Client, line: &str) {
    client
        .get_mut()
        .write_all(format!("{line}\n").as_bytes())
        .await
        .expect("the daemon is reading");
}

async fn line(client: &mut Client) -> String {
    let mut line = String::new();
    let read = tokio::time::timeout(BOUND, client.read_line(&mut line))
        .await
        .expect("the daemon answered in time")
        .expect("the pipe is readable");
    assert!(read > 0, "the daemon closed the connection");
    line
}

/// Everything sent until the daemon closed the connection.
async fn rest(client: &mut Client) -> Vec<u8> {
    let mut rest = Vec::new();
    tokio::time::timeout(BOUND, client.read_to_end(&mut rest))
        .await
        .expect("the daemon closed in time")
        .expect("the pipe is readable");
    rest
}

async fn hello(daemon: &Daemon, client: &mut Client, protocol: u32) -> Handshake {
    hello_as(daemon, client, protocol, CallerKind::Cli).await
}

async fn hello_as(
    daemon: &Daemon,
    client: &mut Client,
    protocol: u32,
    kind: CallerKind,
) -> Handshake {
    let caller = orch_proto::handshake::Caller {
        kind,
        agent_id: None,
        pid: None,
    };
    let mut hello = Hello::session(
        WirePath::new(daemon.root.path()).expect("the fixture path"),
        PROJECT_ID,
        &caller,
        SessionMode::Normal,
    );
    hello.protocol = protocol;
    let frame = serde_json::to_string(&HelloFrame { hello }).expect("a hello encodes");
    send(client, &frame).await;
    serde_json::from_str::<HandshakeReply>(&line(client).await)
        .expect("a handshake reply")
        .into_reply()
        .expect("exactly one of welcome and reject")
}

pub(super) async fn session(daemon: &Daemon) -> Client {
    session_as(daemon, CallerKind::Cli).await
}

async fn session_as(daemon: &Daemon, kind: CallerKind) -> Client {
    let mut client = connect(daemon, euid());
    match hello_as(daemon, &mut client, 3, kind).await {
        Handshake::Welcome(welcome) => {
            assert!(welcome.compatible);
            assert_eq!(welcome.protocol, 3);
        }
        other => panic!("expected a welcome, got {other:?}"),
    }
    client
}

pub(super) async fn ask(client: &mut Client, id: u64, op: &str, args: &str) -> Value {
    send(
        client,
        &format!(r#"{{"id":{id},"req":{{"op":"{op}","args":{args}}}}}"#),
    )
    .await;
    serde_json::from_str(&line(client).await).expect("a reply is JSON")
}

async fn until(flag: &AtomicBool) {
    tokio::time::timeout(BOUND, async {
        while !flag.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the flag was set in time");
}

#[test]
fn the_record_is_the_project_owner_named_by_the_kernel_uid() {
    let root = tempfile::tempdir().expect("a new invented project");
    let (front, _stall) = front(root.path(), Refusing::default());
    let record = owner_record(&front, 1234);
    assert_eq!(record.project, front.project);
    assert_eq!(
        record.caller,
        Caller {
            project: front.project.clone(),
            principal: Principal::Owner {
                identity: "uid:1234".into()
            },
        }
    );
}

#[tokio::test]
async fn a_protocol_3_session_reads_and_controls_as_the_owner() {
    let daemon = daemon(Refusing::default());
    let mut client = session(&daemon).await;

    let reply = ask(&mut client, 1, "task.list", "{}").await;
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert_eq!(daemon.runtime.calls(), ["read"]);

    // A control answers only for the record bound to this very session.
    let reply = ask(&mut client, 2, "request.cancel", r#"{"id":1}"#).await;
    assert_eq!(reply["id"], 2, "{reply}");
    assert!(reply.get("err").is_none(), "{reply}");
}

#[tokio::test]
async fn a_protocol_2_session_is_refused_before_any_request() {
    let daemon = daemon(Refusing::default());
    let mut client = connect(&daemon, euid());
    match hello(&daemon, &mut client, 2).await {
        Handshake::Welcome(welcome) => assert!(!welcome.compatible),
        other => panic!("expected an incompatible welcome, got {other:?}"),
    }
    assert_eq!(rest(&mut client).await, b"");
    assert!(daemon.runtime.calls().is_empty());
}

#[tokio::test]
async fn a_foreign_peer_is_closed_before_any_byte() {
    let daemon = daemon(Refusing::default());
    let mut client = connect(&daemon, euid().wrapping_add(1));
    assert_eq!(rest(&mut client).await, b"");
    assert!(daemon.runtime.calls().is_empty());
}

#[tokio::test]
async fn a_drain_ends_the_session_and_releases_its_slot() {
    let daemon = daemon(Refusing::default());
    let mut client = session(&daemon).await;
    assert_eq!(daemon.host.status().sessions, 1);

    daemon.server.begin_drain();
    assert_eq!(rest(&mut client).await, b"");
    assert!(daemon.server.wait_idle(BOUND).await);
    assert_eq!(daemon.host.status().sessions, 0);
}

#[tokio::test]
async fn a_lost_request_task_is_answered_by_its_class() {
    let daemon = daemon(Refusing::failing(|| -> NativeReadError {
        panic!("an invented lost task")
    }));
    let mut client = session(&daemon).await;

    let reply = ask(&mut client, 1, "task.list", "{}").await;
    assert_eq!(
        reply["err"]["message"], "the request ended without an answer",
        "{reply}"
    );
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");

    let reply = ask(
        &mut client,
        2,
        "context.set",
        r#"{"key":"invented","value":"example"}"#,
    )
    .await;
    assert_eq!(
        reply["err"]["message"], "the request ended without an answer",
        "{reply}"
    );
    assert_eq!(reply["err"]["execution"], "unknown", "{reply}");
    assert_eq!(daemon.runtime.calls(), ["read", "write"]);
}

#[tokio::test]
async fn cancelling_a_doctor_drops_the_probes_it_is_observing() {
    let daemon = daemon(Refusing::failing(|| NativeReadError::Stopping));
    let mut client = session(&daemon).await;
    send(
        &mut client,
        r#"{"id":1,"req":{"op":"doctor.run","args":{}}}"#,
    )
    .await;
    until(&daemon.stall.started).await;

    send(
        &mut client,
        r#"{"id":2,"req":{"op":"request.cancel","args":{"id":1}}}"#,
    )
    .await;
    let mut replies = Vec::new();
    for _ in 0..2 {
        let reply: Value = serde_json::from_str(&line(&mut client).await).expect("JSON");
        replies.push(reply);
    }
    let doctor = replies
        .iter()
        .find(|reply| reply["id"] == 1)
        .expect("the cancelled request is answered");
    assert_eq!(doctor["err"]["code"], "conflict", "{doctor}");
    assert_eq!(doctor["err"]["execution"], "not_executed", "{doctor}");
    until(&daemon.stall.dropped).await;
}

#[tokio::test]
async fn a_drain_is_not_held_by_stalled_probes() {
    let daemon = daemon(Refusing::failing(|| NativeReadError::Stopping));
    let mut client = session(&daemon).await;
    send(
        &mut client,
        r#"{"id":1,"req":{"op":"doctor.run","args":{}}}"#,
    )
    .await;
    until(&daemon.stall.started).await;

    daemon.server.begin_drain();
    let reply: Value = serde_json::from_str(&line(&mut client).await).expect("JSON");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    until(&daemon.stall.dropped).await;
}

fn ready_report() -> ProbeReport {
    ProbeReport {
        checks: vec![orch_domain::doctor::DoctorCheck {
            name: "invented".into(),
            status: ProbeStatus::Fail,
            detail: None,
        }],
        adapters_ready: 0,
        adapters_total: 1,
    }
}

/// A Web session is told no storage health, so nothing but the probes can fail
/// its doctor over the refusing runtime.
#[tokio::test]
async fn a_finished_doctor_answers_with_its_negative_findings() {
    let daemon = daemon_probing(|_| Box::new(|| Box::pin(std::future::ready(ready_report()))));
    let mut client = session_as(&daemon, CallerKind::Web).await;

    let reply = ask(&mut client, 1, "doctor.run", "{}").await;

    assert!(reply.get("err").is_none(), "{reply}");
    assert_eq!(reply["ok"]["checks"][0]["status"], "fail", "{reply}");
    assert_eq!(reply["ok"]["adapters_total"], 1, "{reply}");
}

/// The probe run marks its own request and finishes in the same poll, so the
/// flag is set and the report is ready before anything looks at either.
#[tokio::test]
async fn a_set_cancellation_wins_over_a_finished_probe() {
    let daemon = daemon_probing(|observations| {
        let observations = Arc::clone(observations);
        Box::new(move || {
            let observations = Arc::clone(&observations);
            Box::pin(async move {
                let registered = observations.lock().expect("the registry is sound");
                assert_eq!(registered.len(), 1, "the doctor alone is observing");
                for cancelled in registered.values() {
                    cancelled.store(true, Ordering::SeqCst);
                }
                ready_report()
            })
        })
    });
    let mut client = session_as(&daemon, CallerKind::Web).await;

    let reply = ask(&mut client, 1, "doctor.run", "{}").await;

    assert_eq!(reply["err"]["code"], "conflict", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert!(reply.get("ok").is_none(), "{reply}");
}

#[tokio::test]
async fn an_expired_doctor_is_not_executed_on_the_wire() {
    let stall = Arc::new(Stall::default());
    let daemon = daemon_probing(|_| stalled_probes(Arc::clone(&stall)));
    let mut client = session_as(&daemon, CallerKind::Web).await;
    send(
        &mut client,
        r#"{"id":1,"req":{"op":"doctor.run","args":{}}}"#,
    )
    .await;
    until(&stall.started).await;

    tokio::time::pause();
    tokio::time::advance(DOCTOR_DEADLINE).await;
    tokio::time::resume();

    let reply: Value = serde_json::from_str(&line(&mut client).await).expect("JSON");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert!(reply.get("ok").is_none(), "{reply}");
    until(&stall.dropped).await;
}

#[tokio::test(start_paused = true)]
async fn stalled_probes_end_at_the_doctor_deadline() {
    let root = tempfile::tempdir().expect("a new invented project");
    let stall = Arc::new(Stall::default());
    let host = JoinedHost::new(
        facts(root.path(), stalled_probes(Arc::clone(&stall))),
        Arc::new(orch_infra::clock::SystemClock),
    );
    let from = tokio::time::Instant::now();

    let error = host.doctor().await.expect_err("no report without probes");

    assert_eq!(from.elapsed(), DOCTOR_DEADLINE);
    assert!(stall.dropped.load(Ordering::SeqCst));
    assert_eq!(error.execution, orch_proto::error::Execution::NotExecuted);
}

#[tokio::test]
async fn the_probe_report_reaches_the_wire_row_for_row() {
    let root = tempfile::tempdir().expect("a new invented project");
    let host = JoinedHost::new(
        facts(
            root.path(),
            Box::new(|| {
                Box::pin(std::future::ready(ProbeReport {
                    checks: [ProbeStatus::Ok, ProbeStatus::Fail, ProbeStatus::Skip]
                        .into_iter()
                        .enumerate()
                        .map(|(n, status)| orch_domain::doctor::DoctorCheck {
                            name: format!("probe-{n}"),
                            status,
                            detail: Some(format!("detail-{n}")),
                        })
                        .collect(),
                    adapters_ready: 1,
                    adapters_total: 2,
                }))
            }),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );

    let report = host.doctor().await.expect("the probes finished");

    assert_eq!(
        report
            .checks
            .iter()
            .map(|check| (check.name.as_str(), check.status, check.detail.as_deref()))
            .collect::<Vec<_>>(),
        [
            ("probe-0", CheckStatus::Ok, Some("detail-0")),
            ("probe-1", CheckStatus::Fail, Some("detail-1")),
            ("probe-2", CheckStatus::Skip, Some("detail-2")),
        ]
    );
    assert_eq!((report.adapters_ready, report.adapters_total), (1, 2));
}

#[tokio::test]
async fn joined_host_opens_the_served_registry_and_asks_composition_about_an_alias() {
    let root = tempfile::tempdir().expect("a new invented project");
    let (front, _) = front(root.path(), Refusing::default());
    front
        .host
        .remote_registry()
        .add_bounded(
            orch_domain::RemoteConfig {
                alias: "peer".into(),
                addr: "example.invalid:7690".into(),
                added_at: "synthetic".into(),
            },
            |_| {},
        )
        .await
        .expect("add an invented remote");
    assert!(Paths::new(root.path()).remotes_path().is_file());
    let owner = super::super::tests::owner_of("invented");
    for (alias, held) in [("held", true), ("free", false)] {
        let edit = Box::new(|_| Box::pin(std::future::ready(Ok(()))) as _);
        let answer = front
            .host
            .remove_remote(owner.clone(), alias.into(), false, edit)
            .await
            .expect("the fixture answers");
        match answer {
            RemoveAnswer::Unconfirmed(runs) => assert!(held && runs == ["run_held"], "{alias}"),
            RemoveAnswer::Removed => assert!(!held, "{alias}"),
            other => panic!("{alias}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn joined_host_discovery_refuses_once_stop_seals_spawn_work() {
    let root = tempfile::tempdir().expect("a new invented project");
    let host_facts = facts(root.path(), Box::new(|| Box::pin(std::future::pending())));
    let work = Arc::clone(&host_facts.discovery_work);
    let host = JoinedHost::new(host_facts, Arc::new(orch_infra::clock::SystemClock));

    let discovery = host.discovery().expect("discovery is open before Stop");
    assert_eq!(discovery.codex_home(), root.path().join(".codex"));

    work.seal();
    let error = host
        .discovery()
        .err()
        .expect("sealed spawn custody refuses discovery");
    assert_eq!(error.code, ErrorCode::ShuttingDown);
    assert_eq!(error.execution, Execution::NotExecuted);
}

#[tokio::test]
async fn a_protocol_3_session_serves_host_reads_and_refuses_after_discovery_seal() {
    let daemon = daemon(Refusing::default());
    let mut client = session(&daemon).await;

    let global = ask(&mut client, 1, "config.global.get", r#"{"key":"palette"}"#).await;
    assert_eq!(global["ok"]["key"], "palette", "{global}");
    assert_eq!(global["ok"]["value"], "amber", "{global}");

    let models = ask(
        &mut client,
        2,
        "models.catalog",
        r#"{"adapters":["shell"]}"#,
    )
    .await;
    assert_eq!(models["ok"][0]["adapter"], "shell", "{models}");
    assert!(daemon.runtime.calls().is_empty());

    daemon
        .host
        .discovery_work()
        .expect("joined host carries spawn custody")
        .seal();
    let stopped_global = ask(&mut client, 3, "config.global.show", "{}").await;
    assert_eq!(
        stopped_global["err"]["code"], "shutting_down",
        "{stopped_global}"
    );
    assert_eq!(
        stopped_global["err"]["execution"], "not_executed",
        "{stopped_global}"
    );
    let stopped_models = ask(
        &mut client,
        4,
        "models.catalog",
        r#"{"adapters":["shell"]}"#,
    )
    .await;
    assert_eq!(
        stopped_models["err"]["code"], "shutting_down",
        "{stopped_models}"
    );
    assert_eq!(
        stopped_models["err"]["execution"], "not_executed",
        "{stopped_models}"
    );
}

#[test]
fn joined_host_samples_live_clock_for_log_authority() {
    struct FixedClock(std::sync::atomic::AtomicI64);
    impl Clock for FixedClock {
        fn now_ms(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
        fn now_iso(&self) -> String {
            "2026-01-01T00:00:00.000Z".into()
        }
    }

    let root = tempfile::tempdir().expect("a new invented project");
    let stall = Arc::new(Stall::default());
    let clock = Arc::new(FixedClock(std::sync::atomic::AtomicI64::new(250)));
    let host = JoinedHost::new(
        facts(root.path(), stalled_probes(stall)),
        Arc::clone(&clock) as Arc<dyn Clock>,
    );
    let auth = Authenticated {
        session_id: 1,
        caller: Caller {
            project: "invented".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        },
        lease: None,
    };
    let served = Served {
        project: "invented",
        lease: None,
        now_ms: 100,
    };
    let first = host.log_authority(&auth, &served);
    assert!(first.authenticated);
    assert!(first.lease.is_none());
    assert_eq!(first.now_ms, 250);

    clock.0.store(900, Ordering::SeqCst);
    let second = host.log_authority(&auth, &served);
    assert_eq!(second.now_ms, 900);

    // The host reports the bound record's availability without copying the
    // served lease. The matrix still refuses both leased callers.
    let held = orch_core::store::leases::Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: 1_000,
    };
    let task_auth = Authenticated {
        session_id: 2,
        caller: Caller {
            project: "invented".into(),
            principal: Principal::Task {
                identity: "task".into(),
                task: held.task.clone(),
                run: held.run.clone(),
                lineage: held.lineage.clone(),
                epoch: held.epoch,
            },
        },
        lease: Some(held.clone()),
    };
    let leased_served = Served {
        project: "invented",
        lease: Some(&held),
        now_ms: 900,
    };
    let context = crate::ops::authorization::tests::session(CallerKind::Cli, SessionMode::Normal);
    let request = serde_json::from_str(r#"{"op":"logs.follow","args":{}}"#)
        .expect("a log subscription request");
    for mut record in [task_auth, auth] {
        record.session_id = context.session_id;
        let live = host.log_authority(&record, &leased_served);
        assert!(live.authenticated);
        assert!(live.lease.is_none());
        assert_eq!(live.now_ms, 900);
        let result = super::super::super::session::enter(
            &leased_served,
            &context,
            live.authenticated.then_some(&record),
            super::super::super::Subject::JoinedLogsFollow {
                request: &request,
                bound_lease: record.lease.is_some(),
                served_lease: true,
            },
            |_| (),
        );
        let error = result.expect_err("a host sample does not admit a leased caller");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
}

#[tokio::test]
async fn joined_front_admits_local_cli_owner_logs_follow_and_refuses_other_caller_kinds() {
    let cli_daemon = daemon(Refusing::default());

    let mut cli = session(&cli_daemon).await;
    let reply = ask(&mut cli, 1, "logs.follow", "{}").await;
    assert_eq!(reply["err"]["code"], "shutting_down", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert_eq!(cli_daemon.runtime.calls(), ["follow_events"]);

    for (kind, expect_owner_only_text) in [
        (CallerKind::Web, true),
        (CallerKind::Tui, true),
        (CallerKind::Agent, true),
        (CallerKind::Mcp, false),
    ] {
        let refused_daemon = daemon(Refusing::default());
        let mut client = session_as(&refused_daemon, kind).await;
        let reply = ask(&mut client, 2, "logs.follow", "{}").await;
        assert_eq!(reply["err"]["code"], "not_permitted", "{kind:?} {reply}");
        assert_eq!(
            reply["err"]["execution"], "not_executed",
            "{kind:?} {reply}"
        );
        if expect_owner_only_text {
            assert_eq!(
                reply["err"]["message"],
                "logs.follow is restricted to the local owner session until live authority is wired",
                "{kind:?} {reply}"
            );
        }
        assert!(
            refused_daemon.runtime.calls().is_empty(),
            "{kind:?} must be refused before follow_events"
        );
    }
}

#[tokio::test]
async fn a_protocol_3_session_writes_and_reads_one_global_config_and_refuses_after_stop_seal() {
    let root = tempfile::tempdir().expect("a new invented project");
    let runtime = super::super::tests::with_scratch(root.path());
    let (front, stall) = front(root.path(), runtime);
    let daemon = serve_front(root, front, stall);
    let mut client = session(&daemon).await;

    let set = ask(
        &mut client,
        1,
        "config.global.set",
        r#"{"key":"palette","value":"ocean"}"#,
    )
    .await;
    assert_eq!(set["ok"]["key"], "palette", "{set}");
    assert_eq!(set["ok"]["value"], "ocean", "{set}");

    let patch = ask(
        &mut client,
        2,
        "ui.preferences.patch",
        r#"{"notifications":{"bell":true}}"#,
    )
    .await;
    assert_eq!(patch["ok"]["tui"]["palette"], "ocean", "{patch}");
    assert_eq!(patch["ok"]["tui"]["notifications"]["bell"], true, "{patch}");

    // Global reads on the same JoinedHost observe the exact same file.
    let show = ask(&mut client, 3, "config.global.show", "{}").await;
    assert_eq!(show["ok"], patch["ok"], "{show}");
    assert!(!daemon.runtime.calls().contains(&"write"));

    // Sealing discovery_work on Stop refuses further host writes without touching the file.
    let before =
        std::fs::read_to_string(daemon.root.path().join("global.yml")).expect("saved global.yml");
    daemon
        .host
        .discovery_work()
        .expect("joined host carries spawn custody")
        .seal();
    let stopped_set = ask(
        &mut client,
        4,
        "config.global.set",
        r#"{"key":"palette","value":"amber"}"#,
    )
    .await;
    assert_eq!(stopped_set["err"]["code"], "shutting_down", "{stopped_set}");
    assert_eq!(
        stopped_set["err"]["execution"], "not_executed",
        "{stopped_set}"
    );
    let stopped_init = ask(&mut client, 5, "org.template.init", r#"{"name":"blocked"}"#).await;
    assert_eq!(
        stopped_init["err"]["code"], "shutting_down",
        "{stopped_init}"
    );
    assert_eq!(
        stopped_init["err"]["execution"], "not_executed",
        "{stopped_init}"
    );
    assert_eq!(
        std::fs::read_to_string(daemon.root.path().join("global.yml"))
            .expect("global.yml unchanged"),
        before
    );
}
