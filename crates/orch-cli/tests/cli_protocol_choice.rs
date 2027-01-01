//! The CLI's one-shot commands speak the protocol their project is served on.
//!
//! Commands use the real `orch` binary and a scripted peer. The protocol
//! refusal exercises the client's lane directly against the same peer. Each
//! fixture uses an invented project. No daemon runs and nothing is dispatched.

use std::fs::{DirBuilder, Permissions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::process::{Command, Output};
use std::thread::JoinHandle;

use orch_proto::handshake::{HandshakeReply, HelloFrame, Welcome};
use orch_proto::v3::PROTOCOL;
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};

#[path = "../../orch-client/tests/support/isolated_project.rs"]
mod isolated_project;
use isolated_project::isolated_project_case;

/// Each line the peer read: the hello, then the requests.
type Received = JoinHandle<Vec<Vec<u8>>>;

fn pointed_root(dir: &tempfile::TempDir) -> std::path::PathBuf {
    let root = dir.path().canonicalize().expect("the fixture path");
    DirBuilder::new()
        .mode(0o700)
        .create(root.join(".orchestry"))
        .expect("the state directory");
    std::fs::write(root.join(".orch-project"), "proj_cli_fixture\n").expect("the pointer");
    root
}

/// Run `orch` with `args` in a fresh pointed project whose peer answers each
/// request with the next of `replies`.
fn orch(args: &[&str], replies: Vec<Value>) -> (Output, Vec<Vec<u8>>) {
    let dir = tempfile::tempdir().expect("an invented project");
    let root = pointed_root(&dir);
    std::fs::write(root.join("patch.json"), r#"{"title":"fixture"}"#).expect("the patch");
    let socket = root.join("s");
    let listener = UnixListener::bind(&socket).expect("bind a private socket");
    std::fs::set_permissions(&socket, Permissions::from_mode(0o600))
        .expect("make the socket private");
    listener.set_nonblocking(true).expect("a pollable listener");

    let (done, finished) = std::sync::mpsc::channel::<()>();
    let peer: Received = std::thread::spawn(move || {
        loop {
            match listener.accept() {
                Ok((stream, _)) => return serve(stream, replies),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if finished.try_recv().is_ok() {
                        return Vec::new();
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(error) => panic!("accept: {error}"),
            }
        }
    });

    let output = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(args)
        .env_clear()
        .env("HOME", &root)
        .env("TMPDIR", &root)
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_DIR", root.join("data"))
        .env("ORCH_SOCKET", &socket)
        .current_dir(&root)
        .output()
        .expect("run orch");
    done.send(()).ok();
    (output, peer.join().expect("the peer finishes"))
}

fn serve(stream: std::os::unix::net::UnixStream, replies: Vec<Value>) -> Vec<Vec<u8>> {
    stream.set_nonblocking(false).expect("a blocking stream");
    let mut write = stream.try_clone().expect("the write half");
    let mut read = BufReader::new(stream);
    let mut line = Vec::new();
    read.read_until(b'\n', &mut line).expect("read the hello");
    let hello: HelloFrame = serde_json::from_slice(&line).expect("decode the hello");
    let welcome = Welcome {
        protocol: hello.hello.protocol,
        binary: orch_proto::bounded::BoundedString::new(orch_proto::BINARY_VERSION)
            .expect("the version fits"),
        project_id: hello.hello.project_id,
        project_root: hello.hello.project_root.clone(),
        instance: orch_proto::bounded::Id::new("fixture-instance").expect("an invented id"),
        pid: 42,
        compatible: true,
        stop_state: None,
    };
    let mut frame = serde_json::to_vec(&HandshakeReply::welcome(welcome)).expect("encode");
    frame.push(b'\n');
    write.write_all(&frame).expect("write the welcome");
    let mut lines = vec![line];
    let mut replies = replies.into_iter();
    loop {
        let mut line = Vec::new();
        if read.read_until(b'\n', &mut line).unwrap_or(0) == 0 {
            return lines;
        }
        let request: Value = serde_json::from_slice(&line).expect("a request");
        lines.push(line);
        let Some(ok) = replies.next() else {
            return lines;
        };
        let reply = json!({"id": request["id"], "ok": ok, "commit_seq": 7});
        writeln!(write, "{reply}").expect("reply");
    }
}

fn hello_protocol(lines: &[Vec<u8>]) -> u32 {
    let hello: HelloFrame = serde_json::from_slice(&lines[0]).expect("decode the hello");
    hello.hello.protocol
}

fn requests(lines: &[Vec<u8>]) -> Vec<RequestFrame3> {
    lines[1..]
        .iter()
        .map(|line| RequestFrame3::decode(line).expect("a protocol-3 request"))
        .collect()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn cancelled_task() -> Value {
    json!({
        "id": "tsk_cli", "title": "invented", "description": "invented",
        "status": "cancelled", "priority": 2, "labels": [], "depends_on": [],
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0, "max_attempts": 3, "revision": 4
    })
}

#[test]
fn a_change_on_a_pointed_project_is_sent_once_on_protocol_3() {
    let (output, lines) = orch(&["task", "cancel", "tsk_cli"], vec![cancelled_task()]);

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(text(&output.stdout).contains("Cancelled tsk_cli"));
    assert_eq!(hello_protocol(&lines), PROTOCOL);
    let frames = requests(&lines);
    assert_eq!(frames.len(), 1);
    assert!(frames[0].key.is_some(), "a change carries a request key");
    assert!(frames[0].expected_revision.is_none());
}

#[test]
fn an_unknown_outcome_is_exit_7_and_nothing_is_resent() {
    // The peer closes after it has read the request.
    let (output, lines) = orch(&["task", "cancel", "tsk_cli"], Vec::new());

    assert_eq!(output.status.code(), Some(7), "{}", text(&output.stderr));
    assert_eq!(hello_protocol(&lines), PROTOCOL);
    assert_eq!(lines.len(), 2);
}

#[test]
fn daemon_status_on_a_pointed_project_speaks_protocol_3() {
    let path = json!({"utf8": "/invented"});
    let status = json!({
        "pid": 1, "project_root": path, "socket": path, "protocol": PROTOCOL,
        "binary": orch_proto::BINARY_VERSION, "instance": "invented-instance",
        "executable": path, "started_at": "2026-01-01T00:00:00.000Z",
        "dispatch": {"dispatch_on": false, "batch_active": false}, "running_tasks": [],
        "sessions": 1, "session_cap": 2, "busy_rejections": 0,
        "ownership": "held", "removed_env": []
    });
    let (output, lines) = orch(&["daemon", "status"], vec![status]);

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(text(&output.stdout).contains("invented-instance"));
    assert_eq!(hello_protocol(&lines), PROTOCOL);
    assert_eq!(lines.len(), 2);
}

#[test]
fn config_get_on_protocol_3_distinguishes_null_from_an_omitted_value() {
    let key = "scheduling.max_concurrent_agents";
    for expected in [
        json!({"key": key, "value": 6}),
        json!({"key": key, "value": null}),
        json!({"key": key}),
    ] {
        let (output, lines) = orch(&["--json", "config", "get", key], vec![expected.clone()]);
        assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
        let rendered: Value = serde_json::from_slice(&output.stdout).expect("config output");
        assert_eq!(rendered, expected);
        assert_eq!(hello_protocol(&lines), PROTOCOL);
        let frames = requests(&lines);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].req.name(), "config.get");
        assert!(frames[0].key.is_none());
    }
}

isolated_project_case!(
    what_protocol_3_cannot_carry_is_refused_before_it_is_written,
    isolated_protocol_3_refusal,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_protocol_3_refusal() {
    use orch_client::lane::Connection;
    use orch_client::{ClientConfig, ClientError};
    use orch_proto::handshake::{Caller, CallerKind, SessionMode};

    isolated_project::create_discovery_run();
    let dir = tempfile::tempdir().expect("an invented project");
    let root = pointed_root(&dir);
    let (client, peer) = std::os::unix::net::UnixStream::pair().expect("a private socket pair");
    client.set_nonblocking(true).expect("pollable client");
    let client = tokio::net::UnixStream::from_std(client).expect("async client");
    let observed = std::thread::spawn(move || serve(peer, Vec::new()));
    let caller = Caller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    };
    let config = ClientConfig {
        cwd: root.clone(),
        project_root: Some(root),
        socket: None,
        test_socket_root: None,
        caller: caller.clone(),
        mode: SessionMode::Normal,
        agent_context: false,
    };
    let project = config
        .project()
        .expect("discover the initialized pointed project");
    let mut lane = Connection::from_stream(project, client, caller, SessionMode::Normal)
        .await
        .expect("negotiate protocol 3");
    // Dispatch now has its own protocol-3 lane. Check the original refusal
    // directly at the protocol boundary for a caller that still asks for v2.
    let error = match lane.v2() {
        Err(error) => error,
        Ok(_) => panic!("the pointed project exposed a protocol-2 lane"),
    };
    drop(lane);
    let lines = observed.join().expect("the peer finishes");

    assert!(
        matches!(
            error,
            ClientError::InvalidArguments(ref message)
                if message == "this command is not available on SQLite storage yet"
        ),
        "{error}"
    );
    // InvalidArguments is the same error class the CLI maps to exit 2.
    assert_eq!(hello_protocol(&lines), PROTOCOL);
    assert_eq!(lines.len(), 1, "only the hello was written");
}

#[test]
fn task_patch_on_a_pointed_project_is_sent_once_on_protocol_3() {
    let mut task = cancelled_task();
    task["title"] = json!("fixture");
    let (output, lines) = orch(
        &["task", "patch", "tsk_cli", "-f", "patch.json"],
        vec![task],
    );

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(text(&output.stdout).contains("Updated task tsk_cli"));
    assert_eq!(hello_protocol(&lines), PROTOCOL);
    let frames = requests(&lines);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].req.name(), "task.definition.apply");
    assert!(frames[0].key.is_some(), "a change carries a request key");
}

fn task_page(id: &str, next_cursor: Option<&str>) -> Value {
    let mut task = cancelled_task();
    task["id"] = json!(id);
    json!({"items": [task], "next_cursor": next_cursor})
}

fn assert_task_list_walk(lines: &[Vec<u8>]) {
    assert_eq!(hello_protocol(lines), PROTOCOL);
    let frames = requests(lines);
    assert_eq!(frames.len(), 2);
    for (frame, cursor) in frames.iter().zip([None, Some("next")]) {
        assert_eq!(frame.req.name(), "task.list");
        assert!(frame.key.is_none());
        let page = frame.page.as_ref().expect("a list page was requested");
        assert_eq!(page.cursor.as_ref().map(|cursor| cursor.as_str()), cursor);
    }
}

#[test]
fn task_list_sends_both_pages_and_prints_the_tasks() {
    let (output, lines) = orch(
        &["--json", "task", "list"],
        vec![
            task_page("tsk_first", Some("next")),
            task_page("tsk_second", None),
        ],
    );

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_task_list_walk(&lines);
    let tasks: Vec<Value> = serde_json::from_slice(&output.stdout).expect("the task list");
    let ids: Vec<_> = tasks.iter().map(|task| &task["id"]).collect();
    assert_eq!(ids, [&json!("tsk_first"), &json!("tsk_second")]);
}

#[test]
fn task_list_rejects_an_invalid_later_page_without_printing_partial_results() {
    let (output, lines) = orch(
        &["--json", "task", "list"],
        vec![
            task_page("tsk_first", Some("next")),
            json!({"items": [], "next_cursor": "later"}),
        ],
    );

    assert_eq!(output.status.code(), Some(1), "{}", text(&output.stderr));
    assert_task_list_walk(&lines);
    assert!(output.stdout.is_empty());
    assert!(
        text(&output.stderr).contains("the daemon returned an empty page that is not the last")
    );
}
