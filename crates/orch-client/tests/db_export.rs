//! `db.export` on protocol 3 (spec R80), inactive: the notice hook runs before
//! the first request byte, one request is sent once, and no result is returned
//! unless the whole reply holds. The peers are scripted streams; no daemon takes
//! part and no file is exported.

#[path = "support/isolated_project.rs"]
mod isolated_project;
use isolated_project::isolated_project_case;

use orch_client::protocol3::db_export::{ExportError, invoke, invoke_with_transport};
use orch_client::{ClientConfig, ClientError, NoDaemon, Project};
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{
    self, Caller, CallerKind, HandshakeReply, HelloFrame, ProjectId, SessionMode, Welcome,
};
use orch_proto::ndjson::{self, FrameReader};
use orch_proto::path::WirePath;
use orch_proto::v3::PROTOCOL;
use orch_proto::v3::db_export::{
    DbExportArgs, DbExportFrame, DbExportRequest, DbExportResult, ExportPath,
};
use serde_json::{Value, json};
use std::ffi::OsStr;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::DirBuilderExt as _;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader, DuplexStream, ReadBuf};
use tokio::task::JoinHandle;

/// The one request line, without its LF.
const REQUEST: &[u8] = br#"{"id":1,"req":{"op":"db.export","args":{"to":"/abs/dir/file"}}}"#;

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
    /// Waits this long on the runtime's clock, then answers.
    Late(Duration, Vec<u8>),
    /// Ends the stream without a byte of reply.
    Close,
}

/// One private peer. The task returns the request line it read, or `None` when
/// the client closed without sending a whole one.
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
        let request = reader.read_line(MAX_FRAME_BYTES).await.ok().flatten();
        match then {
            // The client may close at the first byte it refuses.
            Then::Send(bytes) => {
                let _ = writer.write_all(&bytes).await;
                let _ = writer.shutdown().await;
            }
            Then::Late(wait, bytes) => {
                tokio::time::sleep(wait).await;
                let _ = writer.write_all(&bytes).await;
                let _ = writer.shutdown().await;
            }
            Then::Close => {}
        }
        request
    });
    (client, task)
}

/// What the client's side of the stream saw, in order.
#[derive(Debug, Clone, PartialEq)]
enum Event {
    Wrote(Vec<u8>),
    Notice,
}

type Log = Arc<Mutex<Vec<Event>>>;

/// Where the stream is cut once the notice has been shown.
#[derive(Debug, Clone, Copy)]
enum Cut {
    Nowhere,
    /// The write fails after this many bytes of the request were taken.
    Write(usize),
    /// The whole request is taken and the flush fails.
    Flush,
}

/// The client's end of the stream, recording its writes beside the notice.
struct Tap {
    inner: DuplexStream,
    log: Log,
    cut: Cut,
    taken: usize,
}

fn broken() -> io::Error {
    io::ErrorKind::BrokenPipe.into()
}

impl AsyncRead for Tap {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Tap {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let noticed = self.log.lock().unwrap().contains(&Event::Notice);
        if let (true, Cut::Write(limit)) = (noticed, self.cut) {
            if self.taken == limit {
                return Poll::Ready(Err(broken()));
            }
            buf = &buf[..buf.len().min(limit - self.taken)];
        }
        let written = std::task::ready!(Pin::new(&mut self.inner).poll_write(cx, buf))?;
        let event = Event::Wrote(buf[..written].to_vec());
        self.log.lock().unwrap().push(event);
        if noticed {
            self.taken += written;
        }
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let noticed = self.log.lock().unwrap().contains(&Event::Notice);
        if noticed && matches!(self.cut, Cut::Flush) {
            return Poll::Ready(Err(broken()));
        }
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// The bytes written before the notice and after it, and how often it was shown.
fn around_notice(log: &Log) -> (Vec<u8>, Vec<u8>, usize) {
    let (mut before, mut after, mut notices) = (Vec::new(), Vec::new(), 0);
    for event in log.lock().unwrap().iter() {
        match event {
            Event::Notice => notices += 1,
            Event::Wrote(bytes) if notices == 0 => before.extend_from_slice(bytes),
            Event::Wrote(bytes) => after.extend_from_slice(bytes),
        }
    }
    (before, after, notices)
}

fn args(to: &str) -> DbExportArgs {
    DbExportArgs {
        to: ExportPath::try_from(WirePath::new(to).unwrap()).unwrap(),
    }
}

struct Harness {
    root: tempfile::TempDir,
    project: Project,
    caller: Caller,
    log: Log,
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
            log: Log::default(),
        }
    }

    /// The hook of a command line that could show the notice.
    fn shown(&self) -> impl FnOnce() -> io::Result<()> + Send + use<> {
        let log = Arc::clone(&self.log);
        move || {
            log.lock().unwrap().push(Event::Notice);
            Ok(())
        }
    }

    /// A second dial panics: an export is never sent twice.
    async fn export_with(
        &self,
        wire: DuplexStream,
        cut: Cut,
        args: DbExportArgs,
        before_send: impl FnOnce() -> io::Result<()>,
    ) -> Result<DbExportResult, ExportError> {
        let mut wire = Some(Tap {
            inner: wire,
            log: Arc::clone(&self.log),
            cut,
            taken: 0,
        });
        invoke_with_transport(
            &self.project,
            &self.caller,
            SessionMode::Normal,
            args,
            async || Ok(wire.take().expect("an export is dialed once")),
            before_send,
        )
        .await
    }

    async fn export(&self, wire: DuplexStream) -> Result<DbExportResult, ExportError> {
        self.export_with(wire, Cut::Nowhere, args("/abs/dir/file"), self.shown())
            .await
    }
}

/// The client's answer to a peer that replies with these bytes.
async fn answered(bytes: Vec<u8>) -> Result<DbExportResult, ExportError> {
    let (wire, task) = peer(Skew::None, Then::Send(bytes));
    let result = Harness::new().export(wire).await;
    assert_eq!(task.await.unwrap().as_deref(), Some(REQUEST));
    result
}

fn digest() -> String {
    "a".repeat(64)
}

fn outcome(publication: &str, backup: Value) -> Value {
    json!({
        "publication": publication,
        "bytes": 1234,
        "manifest_sha256": digest(),
        "backup": backup,
    })
}

fn durable() -> Value {
    outcome("durable", json!({"state": "removed", "name": null}))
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
        ErrorCode::QuotaExceeded,
        "fixture refusal",
        Execution::NotExecuted,
    )
}

#[track_caller]
fn assert_unknown(result: Result<DbExportResult, ExportError>, what: &str) {
    assert!(
        matches!(
            result,
            Err(ExportError::Client(ClientError::Connection(
                NoDaemon::NoDaemon {
                    detail: NoDaemonDetail::RequestOutcomeUnknown,
                    ..
                }
            )))
        ),
        "{what}: {result:?}"
    );
}

#[tokio::test]
async fn the_notice_is_shown_once_after_the_handshake_and_before_the_request() {
    let (wire, task) = peer(Skew::None, Then::Send(reply(&durable())));
    let harness = Harness::new();
    harness.export(wire).await.unwrap();
    assert_eq!(task.await.unwrap().as_deref(), Some(REQUEST));

    let (before, after, notices) = around_notice(&harness.log);
    assert_eq!(notices, 1);
    // Only the whole hello left before the notice, and only the request after it.
    let hello = before.strip_suffix(b"\n").expect("one whole line");
    assert!(!hello.contains(&b'\n'), "more than the hello left first");
    ndjson::decode::<HelloFrame>(hello).unwrap();
    assert_eq!(after, [REQUEST, b"\n"].concat());
}

#[tokio::test]
async fn a_notice_that_cannot_be_shown_sends_no_request_byte() {
    let (wire, task) = peer(Skew::None, Then::Send(reply(&durable())));
    let harness = Harness::new();
    let log = Arc::clone(&harness.log);
    let error = harness
        .export_with(wire, Cut::Nowhere, args("/abs/dir/file"), move || {
            log.lock().unwrap().push(Event::Notice);
            Err(broken())
        })
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ExportError::Notice(cause) if cause.kind() == io::ErrorKind::BrokenPipe),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 1);
    assert_eq!(task.await.unwrap(), None, "a request was sent");
    let (_, after, notices) = around_notice(&harness.log);
    assert_eq!((after, notices), (Vec::new(), 1));
}

#[tokio::test]
async fn a_daemon_of_another_protocol_build_or_project_gets_no_notice_and_no_request() {
    for (skew, expected) in [
        (Skew::Protocol, "version_skew"),
        (Skew::Binary, "version_skew"),
        (Skew::Project, "wrong_project"),
    ] {
        let (wire, task) = peer(skew, Then::Send(reply(&durable())));
        let harness = Harness::new();
        let error = harness.export(wire).await.unwrap_err();
        assert_eq!(error.exit_code(), 7, "{expected}: {error}");
        assert!(
            matches!(
                (&error, skew),
                (
                    ExportError::Client(ClientError::Connection(NoDaemon::VersionSkew { .. })),
                    Skew::Protocol | Skew::Binary
                ) | (
                    ExportError::Client(ClientError::Connection(NoDaemon::WrongProject { .. })),
                    Skew::Project
                )
            ),
            "{expected}: {error:?}"
        );
        assert_eq!(around_notice(&harness.log).2, 0, "{expected}: a notice");
        assert_eq!(task.await.unwrap(), None, "{expected}: sent a request");
    }
}

#[tokio::test]
async fn a_connection_lost_before_the_welcome_gets_no_notice() {
    let (wire, server) = tokio::io::duplex(64 * 1024);
    drop(server);
    let harness = Harness::new();
    let error = harness.export(wire).await.unwrap_err();
    assert!(
        matches!(&error, ExportError::Client(ClientError::Connection(_))),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 7);
    assert_eq!(around_notice(&harness.log).2, 0);
}

isolated_project_case!(
    the_project_socket_reports_that_no_daemon_answers_without_a_notice,
    isolated_the_project_socket_reports_that_no_daemon_answers_without_a_notice,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_the_project_socket_reports_that_no_daemon_answers_without_a_notice() {
    isolated_project::create_discovery_run();
    let harness = Harness::new();
    let root = harness.root.path().to_path_buf();
    std::fs::write(root.join(".orch-project"), "proj_db_export_fixture\n")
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
    let error = invoke(&config, args("/abs/dir/file"), harness.shown())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ExportError::Client(ClientError::Connection(_))),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 7);
    assert_eq!(around_notice(&harness.log).2, 0);
}

/// Once the notice is past, a byte may have left: every cut is unknown, and the
/// request is never sent again.
#[tokio::test]
async fn a_cut_around_the_request_is_unknown_and_nothing_is_sent_again() {
    let whole = [REQUEST, b"\n"].concat();
    for (what, cut, taken) in [
        ("before the write", Cut::Write(0), 0),
        ("during the write", Cut::Write(9), 9),
        ("after the write", Cut::Flush, whole.len()),
        ("before the reply", Cut::Nowhere, whole.len()),
    ] {
        let (wire, task) = peer(Skew::None, Then::Close);
        let harness = Harness::new();
        let result = harness
            .export_with(wire, cut, args("/abs/dir/file"), harness.shown())
            .await;
        assert_unknown(result, what);
        let (_, after, notices) = around_notice(&harness.log);
        assert_eq!(notices, 1, "{what}");
        assert_eq!(after, whole[..taken], "{what}");
        let read = task.await.unwrap();
        assert_eq!(read.is_some(), taken == whole.len(), "{what}");
    }
}

/// An export of many gigabytes is ordinary work: the client sets no reply limit.
#[tokio::test(start_paused = true)]
async fn a_reply_long_after_the_status_limit_still_succeeds() {
    let wait = Duration::from_secs(24 * 60 * 60);
    assert!(wait > handshake::STOP_COMPLETION_TIMEOUT);
    let (wire, task) = peer(Skew::None, Then::Late(wait, reply(&durable())));
    let started = tokio::time::Instant::now();
    let result = Harness::new().export(wire).await.unwrap();
    assert!(started.elapsed() >= wait);
    assert_eq!(serde_json::to_value(result).unwrap(), durable());
    assert_eq!(task.await.unwrap().as_deref(), Some(REQUEST));
}

#[tokio::test]
async fn each_of_the_three_settlements_is_a_result() {
    for result in [
        durable(),
        outcome(
            "durable",
            json!({"state": "cleanup_failed", "name": "synthetic-export"}),
        ),
        outcome(
            "unconfirmed",
            json!({"state": "retained", "name": "synthetic-export"}),
        ),
    ] {
        let returned = answered(reply(&result)).await.unwrap();
        assert_eq!(serde_json::to_value(returned).unwrap(), result);
    }
}

#[tokio::test]
async fn a_path_that_is_not_utf_8_is_sent_byte_for_byte() {
    let raw = b"/abs/dir/file-\xff";
    let to = ExportPath::try_from(WirePath::new(OsStr::from_bytes(raw)).unwrap()).unwrap();
    let (wire, task) = peer(Skew::None, Then::Send(reply(&durable())));
    let harness = Harness::new();
    harness
        .export_with(wire, Cut::Nowhere, DbExportArgs { to }, harness.shown())
        .await
        .unwrap();
    let sent = task.await.unwrap().unwrap();
    let DbExportRequest::Export(sent) = DbExportFrame::decode(&sent).unwrap().req;
    assert_eq!(sent.to.as_path().as_os_str().as_bytes(), raw);
}

#[tokio::test]
async fn a_result_outside_the_closed_wire_type_is_not_returned() {
    let mut cases = Vec::new();
    for member in durable().as_object().unwrap().keys() {
        let mut changed = durable();
        changed.as_object_mut().unwrap().remove(member);
        cases.push((format!("no {member}"), changed));
    }
    let retained = json!({"state": "retained", "name": "synthetic-export"});
    let removed = json!({"state": "removed", "name": null});
    cases.push((
        "durable and retained".into(),
        outcome("durable", retained.clone()),
    ));
    cases.push((
        "unconfirmed and removed".into(),
        outcome("unconfirmed", removed.clone()),
    ));
    cases.push((
        "unconfirmed and cleanup failed".into(),
        outcome(
            "unconfirmed",
            json!({"state": "cleanup_failed", "name": "synthetic-export"}),
        ),
    ));
    cases.push((
        "removed with a name".into(),
        outcome("durable", json!({"state": "removed", "name": "x"})),
    ));
    cases.push((
        "retained with null".into(),
        outcome("unconfirmed", json!({"state": "retained", "name": null})),
    ));
    cases.push((
        "no name".into(),
        outcome("durable", json!({"state": "removed"})),
    ));
    for (member, value) in [
        ("publication", json!("written")),
        ("bytes", json!(-1)),
        ("manifest_sha256", json!("A".repeat(64))),
        ("manifest_sha256", json!("a".repeat(63))),
        ("path", json!("/fixture")),
    ] {
        let mut changed = durable();
        changed[member] = value.clone();
        cases.push((format!("{member} {value}"), changed));
    }
    cases.push((
        "an array in field order".into(),
        json!(["durable", 1234, digest(), removed]),
    ));
    cases.push(("null".into(), Value::Null));
    for (what, result) in cases {
        assert_unknown(answered(reply(&result)).await, &what);
    }
}

#[tokio::test]
async fn a_reply_that_is_not_the_one_answer_is_unknown() {
    let good = durable();
    let frame = |member: &str, value: Value| {
        let mut frame = json!({"id": 1, "ok": good, "commit_seq": 0});
        frame[member] = value;
        line(&frame)
    };
    let whole = reply(&good);
    for (what, bytes) in [
        ("another id", frame("id", json!(2))),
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
        ("another member", frame("extra", json!(1))),
        ("an ok and an err", frame("err", json!(refusal()))),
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
                    .replace(r#""bytes":1234"#, r#""bytes":1234,"bytes":1234"#)
            )),
        ),
        ("not JSON", text("export ok".into())),
        (
            "bytes after the frame",
            [&whole[..whole.len() - 1], b"{}\n"].concat(),
        ),
        ("a reply cut short", whole[..whole.len() / 2].to_vec()),
        ("no line feed", whole[..whole.len() - 1].to_vec()),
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
    let Err(ExportError::Client(ClientError::Remote(error))) =
        answered(line(&json!({"id": 1, "err": refusal()}))).await
    else {
        panic!("expected the daemon's refusal");
    };
    assert_eq!(error.code, ErrorCode::QuotaExceeded);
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
    assert_send(&invoke(&config, args("/abs/dir/file"), harness.shown()));
    assert_send(&invoke_with_transport(
        &harness.project,
        &harness.caller,
        SessionMode::Normal,
        args("/abs/dir/file"),
        async || Ok::<DuplexStream, ClientError>(tokio::io::duplex(1).0),
        harness.shown(),
    ));
}
