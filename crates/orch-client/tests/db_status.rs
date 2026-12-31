//! `db.status` on protocol 3 (spec R72), inactive: one request, one correlated
//! reply, and no status is returned unless the whole reply holds. The peers are
//! scripted streams; no daemon takes part.

#[path = "support/isolated_project.rs"]
mod isolated_project;
use isolated_project::isolated_project_case;

use orch_client::protocol3::db_status::{invoke, invoke_with_transport};
use orch_client::{ClientConfig, ClientError, NoDaemon, Project};
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{
    self, Caller, CallerKind, HandshakeReply, HelloFrame, ProjectId, SessionMode, Welcome,
};
use orch_proto::ndjson::{self, FrameReader};
use orch_proto::v3::PROTOCOL;
use orch_proto::v3::db_status::{DbStatusResult, MISSING, SyncMode};
use serde_json::{Value, json};
use std::os::unix::fs::DirBuilderExt as _;
use std::time::Duration;
use tokio::io::{AsyncWriteExt as _, BufReader, DuplexStream};
use tokio::task::JoinHandle;

/// The one request line, without its LF.
const REQUEST: &[u8] = br#"{"id":1,"req":{"op":"db.status","args":{}}}"#;

/// What the peer's welcome gets wrong.
#[derive(Clone, Copy, PartialEq)]
enum Skew {
    None,
    Protocol,
    Binary,
    Project,
}

/// What the peer does once it has read the request.
enum Then {
    /// Writes these bytes and ends the stream.
    Send(Vec<u8>),
    /// Holds the connection open and says nothing.
    Silence,
}

/// One private peer. The task returns the request line it read, or `None` when
/// the client closed without sending one.
fn peer(skew: Skew, then: Then) -> (DuplexStream, JoinHandle<Option<Vec<u8>>>) {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let task = tokio::spawn(async move {
        let (reader, mut writer) = tokio::io::split(server);
        let mut reader = FrameReader::new(BufReader::new(reader));
        let HelloFrame { hello } = reader
            .read(handshake::MAX_HANDSHAKE_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hello.protocol, PROTOCOL);
        assert_eq!(hello.binary.as_str(), orch_proto::BINARY_VERSION);
        let project_id = if skew == Skew::Project {
            ProjectId {
                ino: hello.project_id.ino ^ 1,
                ..hello.project_id
            }
        } else {
            hello.project_id
        };
        let welcome = Welcome {
            protocol: if skew == Skew::Protocol {
                orch_proto::LOCAL_PROTOCOL
            } else {
                PROTOCOL
            },
            binary: BoundedString::new(if skew == Skew::Binary {
                "0.0.0-fixture-skew"
            } else {
                orch_proto::BINARY_VERSION
            })
            .unwrap(),
            project_id,
            project_root: hello.project_root,
            instance: Id::new("test-instance").unwrap(),
            pid: 1,
            compatible: true,
            stop_state: None,
        };
        ndjson::write_frame(
            &mut writer,
            &HandshakeReply::welcome(welcome),
            handshake::MAX_HANDSHAKE_BYTES,
        )
        .await
        .unwrap();
        let request = reader.read_line(MAX_FRAME_BYTES).await.unwrap();
        match then {
            // The client may close at the first byte it refuses.
            Then::Send(bytes) => {
                let _ = writer.write_all(&bytes).await;
                let _ = writer.shutdown().await;
            }
            Then::Silence => std::future::pending().await,
        }
        request
    });
    (client, task)
}

struct Harness {
    root: tempfile::TempDir,
    project: Project,
    caller: Caller,
}

impl Harness {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(root.path().join(".orchestry"))
            .unwrap();
        let project = Project::discover(root.path(), None).unwrap();
        Self {
            root,
            project,
            caller: Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
        }
    }

    /// A second dial panics: a read is never sent twice.
    async fn status(&self, wire: DuplexStream) -> Result<DbStatusResult, ClientError> {
        let mut wire = Some(wire);
        invoke_with_transport(
            &self.project,
            &self.caller,
            SessionMode::Normal,
            async || Ok(wire.take().expect("a status is dialed once")),
        )
        .await
    }
}

/// The client's answer to a peer that replies with these bytes.
async fn answered(bytes: Vec<u8>) -> Result<DbStatusResult, ClientError> {
    let (wire, task) = peer(Skew::None, Then::Send(bytes));
    let result = Harness::new().status(wire).await;
    assert_eq!(task.await.unwrap().as_deref(), Some(REQUEST));
    result
}

/// A status with nothing to say about the two facts that may be unknown.
fn status() -> Value {
    json!({
        "completeness": "incomplete",
        "tasks": 3,
        "schema_version": 11,
        "journal_mode": "wal",
        "writer_sync": "normal",
        "wal_backlog_bytes": null,
        "oldest_read_ms": null,
        "missing": [
            "database_path", "sizes", "generation", "free_space_and_floor",
            "other_row_counts", "maintenance_job_runs", "import_record", "legacy_changes",
        ],
    })
}

fn with(member: &str, value: Value) -> Value {
    let mut changed = status();
    changed[member] = value;
    changed
}

fn line(value: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(value).unwrap();
    bytes.push(b'\n');
    bytes
}

fn text(line: String) -> Vec<u8> {
    format!("{line}\n").into_bytes()
}

fn reply(result: &Value) -> Vec<u8> {
    line(&json!({"id": 1, "ok": result, "commit_seq": 0}))
}

fn refusal() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::NotPermitted,
        "fixture refusal",
        Execution::NotExecuted,
    )
}

fn assert_unknown(result: Result<DbStatusResult, ClientError>, what: &str) {
    assert!(
        matches!(
            result,
            Err(ClientError::Connection(NoDaemon::NoDaemon {
                detail: NoDaemonDetail::RequestOutcomeUnknown,
                ..
            }))
        ),
        "{what}: {result:?}"
    );
}

#[tokio::test]
async fn a_status_keeps_its_six_facts_and_eight_gaps() {
    let result = answered(reply(&status())).await.unwrap();
    assert_eq!(result.tasks, 3);
    assert_eq!(result.schema_version, 11);
    assert_eq!(result.journal_mode.as_str(), "wal");
    assert_eq!(result.writer_sync, SyncMode::Normal);
    assert_eq!(
        serde_json::to_value(result.missing).unwrap(),
        serde_json::to_value(MISSING).unwrap()
    );
    // Nothing is added, dropped or filled in.
    assert_eq!(serde_json::to_value(&result).unwrap(), status());

    let full = answered(reply(&with("writer_sync", json!("full"))))
        .await
        .unwrap();
    assert_eq!(full.writer_sync, SyncMode::Full);
}

#[tokio::test]
async fn an_unknown_fact_stays_apart_from_zero() {
    let unknown = answered(reply(&status())).await.unwrap();
    assert_eq!(unknown.wal_backlog_bytes, None);
    assert_eq!(unknown.oldest_read_ms, None);

    let mut zeros = with("wal_backlog_bytes", json!(0));
    zeros["oldest_read_ms"] = json!(0);
    zeros["tasks"] = json!(0);
    let zero = answered(reply(&zeros)).await.unwrap();
    assert_eq!(zero.wal_backlog_bytes, Some(0));
    assert_eq!(zero.oldest_read_ms, Some(0));
    assert_eq!(zero.tasks, 0);
}

#[tokio::test]
async fn only_a_journal_mode_that_sqlite_names_is_returned() {
    for mode in ["delete", "truncate", "persist", "memory", "wal", "off"] {
        let result = answered(reply(&with("journal_mode", json!(mode))))
            .await
            .unwrap();
        assert_eq!(result.journal_mode.as_str(), mode);
    }
    // Most of these fit the wire type's length bound, which alone lets a
    // control sequence through to a terminal.
    for mode in [
        "",
        "WAL",
        "Wal",
        " wal",
        "wal ",
        "wal\n",
        "wal\0",
        "walwal",
        "rollback",
        "\u{1b}[2J",
        "\u{9b}31m",
        "wal\u{202e}",
        "seventeen-bytes-x",
    ] {
        assert_unknown(
            answered(reply(&with("journal_mode", json!(mode)))).await,
            &format!("journal mode {mode:?}"),
        );
    }
}

#[tokio::test]
async fn a_status_outside_the_closed_result_is_not_returned() {
    let mut cases = Vec::new();
    for member in status().as_object().unwrap().keys() {
        let mut changed = status();
        changed.as_object_mut().unwrap().remove(member);
        cases.push((format!("no {member}"), changed));
    }
    let mut missing: Vec<Value> = status()["missing"].as_array().unwrap().clone();
    missing.pop();
    cases.push(("seven gaps".into(), with("missing", json!(missing))));
    missing.insert(0, json!("legacy_changes"));
    cases.push(("gaps reordered".into(), with("missing", json!(missing))));
    for (member, value) in [
        ("completeness", json!("complete")),
        ("tasks", json!(null)),
        ("tasks", json!("3")),
        ("tasks", json!(-1)),
        ("tasks", json!(3.5)),
        ("schema_version", json!(null)),
        ("schema_version", json!(4_294_967_296_u64)),
        ("journal_mode", json!(null)),
        ("writer_sync", json!("off")),
        ("wal_backlog_bytes", json!(-1)),
        ("oldest_read_ms", json!("0")),
        ("database_path", json!("/fixture")),
    ] {
        cases.push((format!("{member} {value}"), with(member, value)));
    }
    let fields = status();
    let positional: Vec<&Value> = [
        "completeness",
        "tasks",
        "schema_version",
        "journal_mode",
        "writer_sync",
        "wal_backlog_bytes",
        "oldest_read_ms",
        "missing",
    ]
    .iter()
    .map(|member| &fields[*member])
    .collect();
    cases.push(("an array in field order".into(), json!(positional)));
    cases.push(("null".into(), Value::Null));
    cases.push((
        "a streamed summary".into(),
        json!({"streamed": true, "encoding": "json_utf8", "bytes": 1, "sha256": "0"}),
    ));
    for (what, result) in cases {
        assert_unknown(answered(reply(&result)).await, &what);
    }
}

#[tokio::test]
async fn a_reply_that_is_not_the_one_answer_is_unknown() {
    let good = status();
    let frame = |member: &str, value: Value| {
        let mut frame = json!({"id": 1, "ok": good, "commit_seq": 0});
        frame[member] = value;
        line(&frame)
    };
    let whole = reply(&good);
    let deep = format!("{}{}", "[".repeat(65), "]".repeat(65));
    for (what, bytes) in [
        ("another id", frame("id", json!(2))),
        ("a zero id", frame("id", json!(0))),
        (
            "a refusal of another request",
            line(&json!({"id": 2, "err": refusal()})),
        ),
        // The request has no key, so no replay member belongs, whatever it says.
        ("a replay", frame("replayed", json!(true))),
        ("replayed false", frame("replayed", json!(false))),
        (
            "result_truncated false",
            frame("result_truncated", json!(false)),
        ),
        (
            "a truncated replay",
            line(&json!({
                "id": 1, "ok": null, "commit_seq": 0,
                "replayed": true, "result_truncated": true,
            })),
        ),
        ("another member", frame("extra", json!(1))),
        ("an ok and an err", frame("err", json!(refusal()))),
        ("commit_seq null", frame("commit_seq", json!(null))),
        ("no commit_seq", line(&json!({"id": 1, "ok": good}))),
        ("a frame as an array", line(&json!([1, good, 0]))),
        ("a refusal as an array", line(&json!([1, refusal()]))),
        (
            "a result part",
            line(&json!({"id": 1, "part": {"n": 0, "kind": "result_chunk", "data": "e30="}})),
        ),
        (
            "id twice",
            text(format!(r#"{{"id":1,"id":1,"ok":{good},"commit_seq":0}}"#)),
        ),
        (
            "a result member twice",
            text(format!(
                r#"{{"id":1,"ok":{},"commit_seq":0}}"#,
                good.to_string()
                    .replace(r#""tasks":3"#, r#""tasks":3,"tasks":3"#)
            )),
        ),
        ("not JSON", text("status ok".into())),
        ("an empty line", b"\n".to_vec()),
        ("too deep", text(deep)),
        (
            "bytes after the frame",
            [&whole[..whole.len() - 1], b"{}\n"].concat(),
        ),
        ("no line feed", whole[..whole.len() - 1].to_vec()),
        ("no reply", Vec::new()),
        (
            "a line over the frame limit",
            vec![b' '; MAX_FRAME_BYTES + 2],
        ),
    ] {
        assert_unknown(answered(bytes).await, what);
    }
}

#[tokio::test]
async fn a_refusal_is_the_daemons_error() {
    let Err(ClientError::Remote(error)) = answered(line(&json!({"id": 1, "err": refusal()}))).await
    else {
        panic!("expected the daemon's refusal");
    };
    assert_eq!(error.code, ErrorCode::NotPermitted);
    assert_eq!(error.message.as_str(), "fixture refusal");

    // The same values with the body as an array in field order, which the
    // derived decoder of the shared type would also read.
    let body = json!(refusal());
    let positional: Vec<&Value> = ["code", "message", "hint", "exit_code", "execution"]
        .iter()
        .map(|member| &body[*member])
        .collect();
    assert_unknown(
        answered(line(&json!({"id": 1, "err": positional}))).await,
        "a refusal body as an array",
    );
}

#[tokio::test]
async fn a_daemon_of_another_protocol_build_or_project_is_sent_no_request() {
    for (skew, expected) in [
        (Skew::Protocol, "version_skew"),
        (Skew::Binary, "version_skew"),
        (Skew::Project, "wrong_project"),
    ] {
        let (wire, task) = peer(skew, Then::Send(reply(&status())));
        let error = Harness::new().status(wire).await.unwrap_err();
        assert_eq!(error.exit_code(), 7, "{expected}: {error}");
        assert!(
            matches!(
                (&error, skew),
                (
                    ClientError::Connection(NoDaemon::VersionSkew { .. }),
                    Skew::Protocol | Skew::Binary
                ) | (
                    ClientError::Connection(NoDaemon::WrongProject { .. }),
                    Skew::Project
                )
            ),
            "{expected}: {error:?}"
        );
        assert_eq!(task.await.unwrap(), None, "{expected}: sent a request");
    }
}

#[tokio::test(start_paused = true)]
async fn a_silent_daemon_is_not_waited_for_without_end() {
    let (wire, _task) = peer(Skew::None, Then::Silence);
    let harness = Harness::new();
    let started = tokio::time::Instant::now();
    // The clock is paused, so only timers move it: a client limit over 30 s
    // runs into this one, and one under 30 s ends too soon.
    let limit = Duration::from_secs(30);
    let result = tokio::time::timeout(limit + Duration::from_millis(100), harness.status(wire))
        .await
        .expect("the client waited more than 30 s for a status");
    assert_unknown(result, "silence");
    assert!(started.elapsed() >= limit);
}

isolated_project_case!(
    the_project_socket_reports_that_no_daemon_answers,
    isolated_the_project_socket_reports_that_no_daemon_answers,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_the_project_socket_reports_that_no_daemon_answers() {
    isolated_project::create_discovery_run();
    let harness = Harness::new();
    let root = harness.root.path().to_path_buf();
    std::fs::write(root.join(".orch-project"), "proj_db_status_fixture\n")
        .expect("write the invented project pointer");
    let config = ClientConfig {
        cwd: root.clone(),
        project_root: Some(root.clone()),
        socket: Some(root.join("absent.sock")),
        test_socket_root: None,
        caller: harness.caller.clone(),
        mode: SessionMode::Normal,
        agent_context: false,
    };
    let error = invoke(&config).await.unwrap_err();
    assert!(matches!(error, ClientError::Connection(_)), "{error:?}");
    assert_eq!(error.exit_code(), 7);
}

#[test]
fn the_public_futures_are_send() {
    // Compile-time: nothing here is polled.
    fn assert_send<T: Send>(_: &T) {}
    let harness = Harness::new();
    let config = ClientConfig {
        cwd: harness.root.path().to_path_buf(),
        project_root: None,
        socket: None,
        test_socket_root: None,
        caller: harness.caller.clone(),
        mode: SessionMode::Normal,
        agent_context: false,
    };
    assert_send(&invoke(&config));
    assert_send(&invoke_with_transport(
        &harness.project,
        &harness.caller,
        SessionMode::Normal,
        async || Ok::<DuplexStream, ClientError>(tokio::io::duplex(1).0),
    ));
}
