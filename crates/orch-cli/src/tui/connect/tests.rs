use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_client::lane::Protocol;
use orch_client::testing::fake_transport;
use orch_client::{ClientConfig, ClientError, Project, SubscriptionEvent};
use orch_proto::bounded::{BoundedString, BoundedVec, Id};
use orch_proto::error::Execution;
use orch_proto::frame::{ChangeKind, Event, EventBody, EventFrame, MAX_FRAME_BYTES, Store};
use orch_proto::handshake::{
    Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, SessionMode, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::ops::args::{SubscribeArgs, TaskListArgs};
use orch_tui::backend::TuiBackend as _;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader};
use tokio::net::UnixListener;
use tokio::task::JoinHandle;

use super::Connector;
use super::isolated_project::{self, isolated_project_case};
use crate::tui::DaemonBackend;

const INSTANCE: &str = "fixture-instance";

fn id(text: &str) -> Id {
    Id::new(text).expect("an invented id")
}

/// An invented project listening on its own private socket, and the production
/// connector for it.
fn invented(pointed: bool) -> (tempfile::TempDir, Connector, UnixListener) {
    let dir = tempfile::tempdir().expect("an invented project");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("the state directory");
    if pointed {
        std::fs::write(dir.path().join(".orch-project"), "proj_tui_fixture\n")
            .expect("the invented pointer");
    }
    let socket = dir.path().join("s");
    let listener = UnixListener::bind(&socket).expect("bind a private socket");
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
        .expect("make the socket private");
    let config = ClientConfig {
        cwd: dir.path().to_path_buf(),
        project_root: Some(dir.path().to_path_buf()),
        socket: Some(socket),
        test_socket_root: None,
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
        agent_context: false,
    };
    let connector = Connector::from_config(config, CallerKind::Tui);
    (dir, connector, listener)
}

/// Welcome one connection on the client's protocol and answer each request
/// with the next group of lines. Returns the hello's protocol and the requests.
async fn serve(
    stream: impl AsyncRead + AsyncWrite + Send + Unpin,
    replies: Vec<Vec<Value>>,
) -> (u32, Vec<Value>) {
    let mut replies = replies.into_iter();
    serve_with(stream, move |_| replies.next()).await
}

/// [`serve`], with each request's group of lines made from the request. `None`
/// closes the connection.
async fn serve_with(
    stream: impl AsyncRead + AsyncWrite + Send + Unpin,
    mut answer: impl FnMut(&Value) -> Option<Vec<Value>>,
) -> (u32, Vec<Value>) {
    let (read, mut write) = tokio::io::split(stream);
    let mut read = FrameReader::new(BufReader::new(read));
    let line = read
        .read_line(MAX_HANDSHAKE_BYTES)
        .await
        .expect("read the hello")
        .expect("a hello");
    let hello: HelloFrame = serde_json::from_slice(&line).expect("decode the hello");
    let welcome = Welcome {
        protocol: hello.hello.protocol,
        binary: BoundedString::new(orch_proto::BINARY_VERSION).expect("the version fits"),
        project_id: hello.hello.project_id,
        project_root: hello.hello.project_root.clone(),
        instance: id(INSTANCE),
        pid: std::process::id(),
        compatible: true,
        stop_state: None,
    };
    write_frame(
        &mut write,
        &HandshakeReply::welcome(welcome),
        MAX_HANDSHAKE_BYTES,
    )
    .await
    .expect("write the welcome");
    let mut requests = Vec::new();
    while let Ok(Some(line)) = read.read_line(MAX_FRAME_BYTES).await {
        let request: Value = serde_json::from_slice(&line).expect("a request");
        let lines = answer(&request);
        requests.push(request);
        let Some(lines) = lines else { break };
        for line in lines {
            write
                .write_all(format!("{line}\n").as_bytes())
                .await
                .expect("reply");
        }
    }
    (hello.hello.protocol, requests)
}

fn accept(listener: UnixListener, replies: Vec<Vec<Value>>) -> JoinHandle<(u32, Vec<Value>)> {
    tokio::spawn(async move {
        let (stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("a dial")
            .expect("accept");
        serve(stream, replies).await
    })
}

fn arguments() -> SubscribeArgs {
    SubscribeArgs {
        stores: BoundedVec::new(vec![Store::Tasks]).expect("one store"),
        filter: None,
        bus: false,
    }
}

/// The acknowledgement, one change behind it, then the answer to unsubscribe.
fn observed() -> Vec<Vec<Value>> {
    let change = EventFrame {
        ev: Event {
            subscription: 3,
            instance: id(INSTANCE),
            seq: 1,
            body: EventBody::Change {
                store: Store::Tasks,
                id: Some(id("tsk_tui")),
                kind: ChangeKind::Created,
                commit_seq: 12,
            },
        },
    };
    vec![
        vec![
            json!({"id": 1, "commit_seq": 11,
                "ok": {"subscription": 3, "instance": INSTANCE, "seq": 0}}),
            serde_json::to_value(change).expect("an event"),
        ],
        vec![json!({"id": 2, "commit_seq": 12, "ok": null})],
    ]
}

async fn observes(connector: &Connector, protocol: Protocol) {
    let mut observation = connector.observe(arguments()).await.expect("subscribed");
    assert_eq!(observation.protocol(), protocol);
    assert_eq!(observation.instance(), &id(INSTANCE));
    assert!(matches!(
        observation.next().await.expect("the change"),
        SubscriptionEvent::Change {
            seq: 1,
            commit_seq: 12,
            ..
        }
    ));
    observation.unsubscribe().await.expect("acknowledged");
}

fn names(requests: &[Value]) -> Vec<&str> {
    requests
        .iter()
        .map(|request| request["req"]["op"].as_str().expect("an operation"))
        .collect()
}

isolated_project_case!(
    the_dashboard_opens_protocol_3_on_the_project_socket,
    isolated_the_dashboard_opens_protocol_3_on_the_project_socket,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_the_dashboard_opens_protocol_3_on_the_project_socket() {
    isolated_project::create_discovery_run();
    let wire = orch_proto::v3::PROTOCOL;

    let (_dir, connector, listener) = invented(true);
    let daemon = accept(listener, Vec::new());
    let session = connector.session().await.expect("a session");
    assert_eq!(session.protocol(), Protocol::V3);
    assert_eq!(session.instance(), &id(INSTANCE));
    assert_eq!(session.last_commit_seq(), None);
    drop(session);
    assert_eq!(daemon.await.expect("the peer finishes"), (wire, Vec::new()));

    let (_dir, connector, listener) = invented(true);
    let daemon = accept(listener, observed());
    observes(&connector, Protocol::V3).await;
    let (hello, requests) = daemon.await.expect("the peer finishes");
    assert_eq!(hello, wire);
    assert_eq!(names(&requests), ["subscribe", "unsubscribe"]);

    // A file project is refused alike by every opener, before any dial.
    let (dir, connector, listener) = invented(false);
    std::fs::write(dir.path().join(".orchestry/config.yml"), "{}\n").expect("1.0 state");
    let plain = connector.connect().await.err().expect("no pointer");
    let session = connector.session().await.err().expect("no pointer");
    let observation = connector
        .observe(arguments())
        .await
        .err()
        .expect("no pointer");
    assert_eq!(plain.exit_code(), 3, "{plain:?}");
    assert_eq!(session.render(false), plain.render(false));
    assert_eq!(observation.render(false), plain.render(false));
    let dialed = tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
    assert!(dialed.is_err(), "nothing was dialed");
}

isolated_project_case!(
    the_dashboard_is_never_given_part_of_a_list,
    isolated_the_dashboard_is_never_given_part_of_a_list,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_the_dashboard_is_never_given_part_of_a_list() {
    isolated_project::create_discovery_run();
    let task = json!({
        "id": "tsk_tui", "title": "invented", "description": "invented",
        "status": "todo", "priority": 2, "labels": [], "depends_on": [],
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0, "max_attempts": 3, "revision": 1
    });
    let first = json!({"id": 1, "commit_seq": 11,
        "ok": {"items": [task], "next_cursor": "next"}});

    // The second page never comes.
    let (_dir, connector, listener) = invented(true);
    let daemon = accept(listener, vec![vec![first]]);
    let mut session = connector.session().await.expect("a session");
    let lost = session
        .request(TaskListArgs {
            status: None,
            goal_id: None,
        })
        .await
        .expect_err("half a list is no list");
    assert!(
        matches!(&lost, ClientError::Remote(body) if body.execution == Execution::NotExecuted),
        "{lost:?}"
    );
    assert_eq!(lost.exit_code(), 1);
    let (_, requests) = daemon.await.expect("the peer finishes");
    assert_eq!(names(&requests), ["task.list", "task.list"]);
}

isolated_project_case!(
    an_injected_connector_serves_sessions_and_observations_on_protocol_2,
    isolated_an_injected_connector_serves_sessions_and_observations_on_protocol_2,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_an_injected_connector_serves_sessions_and_observations_on_protocol_2() {
    isolated_project::create_discovery_run();
    let dir = tempfile::tempdir().expect("an invented project");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("the state directory");
    let root = dir.path().to_path_buf();
    let project = root.clone();
    let connector = Connector::new(root, false, move || {
        let project = Project::discover(&project, None).expect("an unpointed project");
        let (client, mut server) = fake_transport();
        tokio::spawn(async move {
            server.accept(id(INSTANCE)).await.expect("a hello");
            for lines in observed() {
                let Ok(Some(_)) = server.recv().await else {
                    return;
                };
                for line in lines {
                    server.send(&line).await.expect("reply");
                }
            }
        });
        Box::pin(async move {
            let caller = Caller {
                kind: CallerKind::Tui,
                agent_id: None,
                pid: None,
            };
            orch_client::Client::from_stream(project, client, caller, SessionMode::Normal).await
        })
    });
    let session = connector.session().await.expect("a session");
    assert_eq!(session.protocol(), Protocol::V2);
    assert_eq!(session.instance(), &id(INSTANCE));
    observes(&connector, Protocol::V2).await;
}

/// The `ui.bootstrap` reply of a SQLite project with the run cap `cap`.
fn launch_reply(cap: Value) -> Value {
    json!({"id": 1, "commit_seq": 11, "ok": {
        "project_name": "invented", "version": "0.0.0", "default_adapter": "claude",
        "palette": "amber", "activity_filter": "all",
        "notifications": {"toast": true, "bell": false},
        "max_concurrent": cap, "max_concurrent_default": false,
        "dispatch_on": false, "prompt_mode": "normal", "startup_warnings": []
    }})
}

const CAP_KEY: &str = "scheduling.max_concurrent_agents";

/// The run cap row the scripted peer holds, as `(value, revision)`. `None` is
/// no row: the project is uncapped.
type CapRow = Option<(u32, u64)>;

/// The reply a daemon gives a `config.set` of the cap: the value is stored,
/// under revision 1 for a new row and the next one for a changed row.
fn stores(row: &mut CapRow, request: &Value) -> Value {
    assert_eq!(request["req"]["op"], "config.set");
    assert_eq!(request["req"]["args"]["key"], CAP_KEY);
    let value: u32 = request["req"]["args"]["value"]
        .as_str()
        .expect("the typed value")
        .parse()
        .expect("a number");
    let revision = match *row {
        Some((stored, revision)) if stored == value => revision,
        Some((_, revision)) => revision + 1,
        None => 1,
    };
    *row = Some((value, revision));
    json!({"id": request["id"], "commit_seq": 12,
        "ok": {"key": CAP_KEY, "value": value, "revision": revision}})
}

/// Open the real dashboard backend on a SQLite project whose run cap row is
/// `row`, then save `to_save` if provided, answering the save with `reply`.
/// Returns the optional cap the dashboard was given, the answer to the save (if
/// attempted), and what the request lane put on the wire.
async fn launch_and_save_run_cap(
    row: &Arc<Mutex<CapRow>>,
    to_save: Option<u32>,
    reply: impl Fn(&mut CapRow, &Value) -> Value + Send + 'static,
) -> (Option<u32>, Option<Result<(), String>>, Vec<Value>) {
    let (dir, connector, listener) = invented(true);
    let peer_row = Arc::clone(row);
    let daemon = tokio::spawn(async move {
        let (observation, _) = listener.accept().await.expect("the observation dial");
        let acknowledgement = vec![observed()[0][0].clone()];
        let observing = tokio::spawn(serve(observation, vec![acknowledgement]));
        let (lane, _) = listener.accept().await.expect("the request dial");
        let (_, requests) = serve_with(lane, move |request| {
            let mut row = peer_row.lock().expect("the stored cap");
            Some(vec![match request["req"]["op"].as_str() {
                Some("ui.bootstrap") => launch_reply(json!(row.map(|(value, _)| value))),
                _ => reply(&mut row, request),
            }])
        })
        .await;
        observing.abort();
        requests
    });
    let cwd = dir.path().to_path_buf();
    let stop = Arc::new(AtomicBool::new(false));
    let mut backend = DaemonBackend::launch(connector, "0.0.0", cwd, stop)
        .await
        .expect("the dashboard opens");
    let shown = backend.context().initial_max_concurrent;
    let saved = match to_save {
        Some(value) => Some(
            tokio::task::spawn_blocking(move || backend.save_max_concurrent(value))
                .await
                .expect("the save returns"),
        ),
        None => {
            drop(backend);
            None
        }
    };
    (shown, saved, daemon.await.expect("the peer finishes"))
}

isolated_project_case!(
    an_uncapped_sqlite_project_opens_the_dashboard_and_gets_no_invented_cap,
    isolated_an_uncapped_sqlite_project_opens_the_dashboard_and_gets_no_invented_cap,
    false
);

#[tokio::test(flavor = "multi_thread")]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_an_uncapped_sqlite_project_opens_the_dashboard_and_gets_no_invented_cap() {
    isolated_project::create_discovery_run();
    let row = Arc::new(Mutex::new(None));
    let stored = || *row.lock().expect("the stored cap");

    // No cap: None (no invented cap). Leaving it unchanged writes nothing.
    let (shown, saved, requests) = launch_and_save_run_cap(&row, None, stores).await;
    assert_eq!((shown, saved), (None, None));
    assert_eq!(names(&requests), ["ui.bootstrap"]);
    assert_eq!(stored(), None);

    // A zero save is refused without touching the wire.
    let (_, saved, requests) = launch_and_save_run_cap(&row, Some(0), stores).await;
    let refusal = saved
        .expect("save attempted")
        .expect_err("zero cap must be refused");
    assert!(
        refusal.contains("runtime limits and concurrency must be positive"),
        "{refusal}"
    );
    assert_eq!(names(&requests), ["ui.bootstrap"]);
    assert_eq!(stored(), None);

    // The first cap of an uncapped project is created.
    let (shown, saved, requests) = launch_and_save_run_cap(&row, Some(12), stores).await;
    assert_eq!(shown, None);
    assert_eq!(saved, Some(Ok(())));
    assert_eq!(names(&requests), ["ui.bootstrap", "config.set"]);
    assert_eq!(stored(), Some((12, 1)));

    // The stored cap is read back, and saving another updates it.
    let (shown, saved, requests) = launch_and_save_run_cap(&row, Some(4), stores).await;
    assert_eq!(shown, Some(12));
    assert_eq!(saved, Some(Ok(())));
    assert_eq!(names(&requests), ["ui.bootstrap", "config.set"]);
    assert_eq!(stored(), Some((4, 2)));

    let (shown, saved, _) = launch_and_save_run_cap(&row, None, stores).await;
    assert_eq!((shown, saved), (Some(4), None));
}

isolated_project_case!(
    a_refused_or_malformed_run_cap_reply_is_not_a_save,
    isolated_a_refused_or_malformed_run_cap_reply_is_not_a_save,
    false
);

#[tokio::test(flavor = "multi_thread")]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_a_refused_or_malformed_run_cap_reply_is_not_a_save() {
    isolated_project::create_discovery_run();
    let row = Arc::new(Mutex::new(Some((12, 3))));

    let (_, saved, requests) = launch_and_save_run_cap(&row, Some(4), |_, request| {
        json!({"id": request["id"], "err": {
            "code": "invalid_arguments", "message": "the invented refusal",
            "exit_code": 2, "execution": "not_executed"}})
    })
    .await;
    let refusal = saved.expect("save attempted").expect_err("refused");
    assert!(refusal.contains("the invented refusal"), "{refusal}");
    assert_eq!(names(&requests), ["ui.bootstrap", "config.set"]);

    // Each is a successful frame but for the one defect.
    let good = json!({"key": CAP_KEY, "value": 4, "revision": 4});
    for (defect, ok) in [
        ("no key", json!({"value": 4, "revision": 4})),
        (
            "wrong key",
            json!({"key": "scheduling.other", "value": 4, "revision": 4}),
        ),
        (
            "wrong cap",
            json!({"key": CAP_KEY, "value": 5, "revision": 4}),
        ),
        ("missing value", json!({"key": CAP_KEY, "revision": 4})),
        ("missing revision", json!({"key": CAP_KEY, "value": 4})),
        (
            "a null cap for a number",
            json!({"key": CAP_KEY, "value": null, "revision": 4}),
        ),
        (
            "string value",
            json!({"key": CAP_KEY, "value": "4", "revision": 4}),
        ),
        (
            "an unknown member",
            json!({"key": CAP_KEY, "value": 4, "revision": 4, "x": 1}),
        ),
        (
            "revision zero",
            json!({"key": CAP_KEY, "value": 4, "revision": 0}),
        ),
        (
            "a null revision",
            json!({"key": CAP_KEY, "value": 4, "revision": null}),
        ),
        ("an array", json!([CAP_KEY, 4, 4])),
        ("null", Value::Null),
    ] {
        assert_ne!(ok, good, "{defect}");
        let (_, saved, requests) = launch_and_save_run_cap(
            &row,
            Some(4),
            move |_, request| json!({"id": request["id"], "commit_seq": 12, "ok": ok.clone()}),
        )
        .await;
        let failure = saved.expect("save attempted").expect_err(defect);
        assert!(
            failure.contains("no longer reachable"),
            "{defect}: {failure}"
        );
        assert_eq!(names(&requests), ["ui.bootstrap", "config.set"], "{defect}");
    }
    assert_eq!(*row.lock().expect("the stored cap"), Some((12, 3)));
}
