use crate::agent_change::isolated_project::{self, isolated_project_case};

use super::*;
use orch_proto::bounded::{BoundedString, BoundedVec, Id, ShortText, Text};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{self, CallerKind, HandshakeReply, HelloFrame, Welcome};
use orch_proto::ndjson::FrameReader;
use orch_proto::ops::args::{
    TaskApproveArgs, TaskAssignArgs, TaskCancelArgs, TaskCreateArgs, TaskDeleteArgs,
    TaskRejectArgs, TaskRetryArgs, TaskReviewCompleteArgs, TaskUpdateFieldsArgs,
};
use orch_proto::v3::revision::Revision;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use tokio::io::{
    AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader, DuplexStream, ReadBuf,
};

struct Harness {
    _root: tempfile::TempDir,
    project: Project,
    caller: Caller,
}

impl Harness {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let project = Project::discover(root.path(), None).unwrap();
        Self {
            _root: root,
            project,
            caller: Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
        }
    }

    async fn invoke(
        &self,
        frame: RequestFrame3,
        connections: &mut VecDeque<Wire>,
    ) -> Result<OkFrame3, ClientError> {
        invoke_with_transport(
            &self.project,
            &self.caller,
            SessionMode::Normal,
            frame,
            async || Ok(connections.pop_front().expect("unexpected dial")),
        )
        .await
    }

    /// The same call against a scripted clock. An extra dial panics.
    async fn invoke_clocked(
        &self,
        frame: RequestFrame3,
        connections: &mut VecDeque<Wire>,
        clock: &dyn Clock,
    ) -> Result<OkFrame3, ClientError> {
        invoke_inner(
            &self.project,
            &self.caller,
            SessionMode::Normal,
            frame,
            clock,
            Queue(connections),
        )
        .await
    }
}

/// The scripted connections, in the order they are dialed.
struct Queue<'a>(&'a mut VecDeque<Wire>);

impl Connect for Queue<'_> {
    async fn connect(&mut self) -> Result<(Box<dyn Transport>, Option<u32>), ClientError> {
        let wire = self.0.pop_front().expect("unexpected dial");
        Ok((Box::new(wire), None))
    }
}

/// Faults a peer arms after it has read the hello or the request.
struct Faults {
    /// Every later write by the client fails.
    break_writes: AtomicBool,
    /// An end of stream is reported to the client as this error.
    read_error: Mutex<Option<ErrorKind>>,
    /// How many more bytes the client's writes may pass before they stall.
    write_room: AtomicUsize,
    /// The client's flush stalls.
    hold_flush: AtomicBool,
    /// Most bytes one ready write passes. A write that is cut short stays ready.
    chunk: AtomicUsize,
    /// Every write reports that it passed no bytes.
    zero_writes: AtomicBool,
    /// Set once the request may follow: only writes and flushes after it count.
    counting: AtomicBool,
    /// Writes the client polled, and flushes, since `counting` was set.
    writes: AtomicUsize,
    flushes: AtomicUsize,
    /// The client's last stalled poll, woken by `release`.
    parked: Mutex<Option<Waker>>,
    /// Signalled whenever a client write or flush stalls on the gate.
    stalled: tokio::sync::Notify,
}

impl Default for Faults {
    fn default() -> Self {
        Self {
            break_writes: AtomicBool::new(false),
            read_error: Mutex::new(None),
            write_room: AtomicUsize::new(usize::MAX),
            hold_flush: AtomicBool::new(false),
            chunk: AtomicUsize::new(usize::MAX),
            zero_writes: AtomicBool::new(false),
            counting: AtomicBool::new(false),
            writes: AtomicUsize::new(0),
            flushes: AtomicUsize::new(0),
            parked: Mutex::new(None),
            stalled: tokio::sync::Notify::new(),
        }
    }
}

/// A stall the peer arms once it has read the hello, before the welcome.
#[derive(Clone, Copy)]
enum Gate {
    Open,
    /// The client may write this many request bytes and then stalls.
    Write(usize),
    /// The client may write the whole request and then stalls in its flush.
    Flush,
    /// Every write is ready and passes at most this many bytes, so the client
    /// never waits and a request takes several writes.
    Chunks(usize),
    /// Every write is ready and passes nothing.
    ZeroWrite,
}

impl Faults {
    fn arm(&self, gate: Gate) {
        match gate {
            Gate::Open => {}
            Gate::Write(bytes) => self.write_room.store(bytes, Ordering::SeqCst),
            Gate::Flush => self.hold_flush.store(true, Ordering::SeqCst),
            Gate::Chunks(bytes) => self.chunk.store(bytes, Ordering::SeqCst),
            Gate::ZeroWrite => self.zero_writes.store(true, Ordering::SeqCst),
        }
        self.counting.store(true, Ordering::SeqCst);
    }

    fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    fn flushes(&self) -> usize {
        self.flushes.load(Ordering::SeqCst)
    }

    fn park(&self, cx: &Context<'_>) {
        *self.parked.lock().unwrap() = Some(cx.waker().clone());
        self.stalled.notify_one();
    }

    /// Open the gate and wake the stalled poll.
    fn release(&self) {
        self.write_room.store(usize::MAX, Ordering::SeqCst);
        self.hold_flush.store(false, Ordering::SeqCst);
        if let Some(waker) = self.parked.lock().unwrap().take() {
            waker.wake();
        }
    }
}

/// The client's end of an in-process connection.
struct Wire {
    inner: DuplexStream,
    faults: Arc<Faults>,
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        if matches!(polled, Poll::Ready(Ok(())))
            && buf.filled().len() == before
            && let Some(kind) = *self.faults.read_error.lock().unwrap()
        {
            return Poll::Ready(Err(kind.into()));
        }
        polled
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.faults.break_writes.load(Ordering::SeqCst) {
            return Poll::Ready(Err(ErrorKind::BrokenPipe.into()));
        }
        if self.faults.counting.load(Ordering::SeqCst) {
            self.faults.writes.fetch_add(1, Ordering::SeqCst);
        }
        if self.faults.zero_writes.load(Ordering::SeqCst) {
            return Poll::Ready(Ok(0));
        }
        let room = self.faults.write_room.load(Ordering::SeqCst);
        if room == 0 {
            self.faults.park(cx);
            return Poll::Pending;
        }
        let room = room.min(self.faults.chunk.load(Ordering::SeqCst));
        let polled = Pin::new(&mut self.inner).poll_write(cx, &buf[..buf.len().min(room)]);
        if let Poll::Ready(Ok(written)) = polled
            && self.faults.write_room.load(Ordering::SeqCst) != usize::MAX
        {
            self.faults.write_room.fetch_sub(written, Ordering::SeqCst);
        }
        polled
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.faults.counting.load(Ordering::SeqCst) {
            self.faults.flushes.fetch_add(1, Ordering::SeqCst);
        }
        if self.faults.hold_flush.load(Ordering::SeqCst) {
            self.faults.park(cx);
            return Poll::Pending;
        }
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

// The reference point of every scripted reading, and the readings themselves.
const T0: Duration = Duration::from_secs(1_000);
const LAST_WRITE_START: Duration = Duration::from_secs(595);

/// What each clock shows, in absolute terms; the first reading is the start.
#[derive(Clone, Copy)]
struct Reading {
    mono: Duration,
    /// Milliseconds of the wall clock, which may step back.
    wall: i64,
}

impl Reading {
    /// `elapsed` after the first write, both clocks agreeing.
    fn after(elapsed: Duration) -> Self {
        Self {
            mono: T0 + elapsed,
            wall: (T0 + elapsed).as_millis() as i64,
        }
    }

    /// `elapsed` on the monotonic clock and `wall` milliseconds on the wall clock.
    fn clocks(elapsed: Duration, wall: i64) -> Self {
        Self {
            mono: T0 + elapsed,
            wall: T0.as_millis() as i64 + wall,
        }
    }
}

/// Answers `now` from a script, one reading per call, and counts the calls. A
/// script that runs out fails the test.
struct FakeClock {
    base: Instant,
    script: Mutex<VecDeque<Reading>>,
    calls: AtomicUsize,
}

impl FakeClock {
    fn new(script: impl IntoIterator<Item = Reading>) -> Self {
        Self {
            base: Instant::now(),
            script: Mutex::new(script.into_iter().collect()),
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

/// The two clocks' readings as a stamp.
fn stamp(base: Instant, reading: Reading) -> Stamp {
    let wall = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let millis = Duration::from_millis(reading.wall.unsigned_abs());
    Stamp {
        mono: base + reading.mono,
        wall: if reading.wall >= 0 {
            wall + millis
        } else {
            wall - millis
        },
    }
}

impl Clock for FakeClock {
    fn now(&self) -> Stamp {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let reading = self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .expect("unscripted reading");
        stamp(self.base, reading)
    }
}

/// Shows whatever the test last set, so that time can move while a call is
/// suspended in the middle of a write. Each reading is counted.
struct LiveClock {
    base: Instant,
    shown: Mutex<Reading>,
    calls: AtomicUsize,
}

impl LiveClock {
    fn new(reading: Reading) -> Self {
        Self {
            base: Instant::now(),
            shown: Mutex::new(reading),
            calls: AtomicUsize::new(0),
        }
    }

    fn set(&self, reading: Reading) {
        *self.shown.lock().unwrap() = reading;
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Clock for LiveClock {
    fn now(&self) -> Stamp {
        self.calls.fetch_add(1, Ordering::SeqCst);
        stamp(self.base, *self.shown.lock().unwrap())
    }
}

enum Reply {
    Drop,
    Partial,
    Replay,
    Applied,
    Refusal(ErrorCode, Execution),
    Malformed,
    /// A reply line longer than any frame, which the reader refuses.
    Oversized,
    WrongId,
    WrongVersion,
    WrongProject,
    WrongBinary,
    DropBeforeWelcome,
    /// The reply is lost as this read error after the request arrived.
    ReadError(ErrorKind),
    /// The client's writes fail once the welcome is sent.
    BreakWrites,
    /// The welcome is sent and nothing more is read.
    Stall,
    /// The welcome is sent and no request may follow it.
    NoRequest,
    /// The welcome is sent, and every byte the client sends until it closes the
    /// connection is returned, complete frame or not.
    Collect,
    /// This line, whatever the request says.
    Line(&'static str),
    /// A scripted multipart read reply, including its line terminators.
    Multipart(Vec<u8>),
}

const NOT_PERMITTED: Reply = Reply::Refusal(ErrorCode::NotPermitted, Execution::NotExecuted);

fn peer(reply: Reply) -> (Wire, tokio::task::JoinHandle<Option<Vec<u8>>>) {
    peer_with(reply, Gate::Open)
}

fn peer_with(reply: Reply, gate: Gate) -> (Wire, tokio::task::JoinHandle<Option<Vec<u8>>>) {
    let (client, server) = tokio::io::duplex(4096);
    let faults = Arc::new(Faults::default());
    let wire = Wire {
        inner: client,
        faults: faults.clone(),
    };
    let task = tokio::spawn(async move {
        let (reader, mut writer) = tokio::io::split(server);
        let mut io = FrameReader::new(BufReader::new(reader));
        let HelloFrame { hello } = io
            .read(handshake::MAX_HANDSHAKE_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hello.protocol, PROTOCOL);
        assert_eq!(hello.binary.as_str(), orch_proto::BINARY_VERSION);
        assert_eq!(
            hello.session_identity().unwrap().caller.kind,
            CallerKind::Cli
        );
        if matches!(reply, Reply::DropBeforeWelcome) {
            return None;
        }
        if matches!(reply, Reply::BreakWrites) {
            faults.break_writes.store(true, Ordering::SeqCst);
        }
        // The client has sent its hello and sends nothing more before the welcome.
        faults.arm(gate);

        let project_id = if matches!(reply, Reply::WrongProject) {
            handshake::ProjectId {
                ino: hello.project_id.ino ^ 1,
                ..hello.project_id
            }
        } else {
            hello.project_id
        };
        let welcome = Welcome {
            protocol: if matches!(reply, Reply::WrongVersion) {
                orch_proto::LOCAL_PROTOCOL
            } else {
                PROTOCOL
            },
            binary: BoundedString::new(if matches!(reply, Reply::WrongBinary) {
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

        match reply {
            Reply::BreakWrites => return None,
            Reply::Stall => std::future::pending().await,
            Reply::Collect => {
                let mut reader = io.into_inner();
                let mut received = Vec::new();
                let mut chunk = [0; 1024];
                loop {
                    let read = reader.read(&mut chunk).await.unwrap();
                    received.extend_from_slice(&chunk[..read]);
                    // End of stream, or a complete frame: either way nothing more
                    // is read, and the client sees the connection close.
                    if read == 0 || received.ends_with(b"\n") {
                        return Some(received);
                    }
                }
            }
            _ => {}
        }
        let bytes = io.read_line(MAX_FRAME_BYTES).await.unwrap();
        if matches!(
            reply,
            Reply::WrongVersion | Reply::WrongProject | Reply::WrongBinary | Reply::NoRequest
        ) {
            assert!(bytes.is_none(), "sent a request that must not be sent");
            return None;
        }
        let bytes = bytes.unwrap();
        let request = RequestFrame3::decode(&bytes).unwrap();
        match reply {
            Reply::Drop => {}
            Reply::Partial => writer.write_all(b"{\"id\":").await.unwrap(),
            Reply::Replay | Reply::Applied => {
                let body = serde_json::value::to_raw_value(&"original result").unwrap();
                let frame = if matches!(reply, Reply::Replay) {
                    OkFrame3::replay(request.id, body, 42)
                } else {
                    OkFrame3::applied(request.id, body, 42)
                };
                ndjson::write_frame(&mut writer, &frame, MAX_FRAME_BYTES)
                    .await
                    .unwrap();
            }
            Reply::Line(line) => writer.write_all(line.as_bytes()).await.unwrap(),
            Reply::Multipart(bytes) => {
                // A refused part can close the stream before the script is sent.
                let _ = writer.write_all(&bytes).await;
            }
            Reply::ReadError(kind) => *faults.read_error.lock().unwrap() = Some(kind),
            Reply::Refusal(..) | Reply::WrongId => {
                let (id, code, execution) = match reply {
                    Reply::Refusal(code, execution) => (request.id, code, execution),
                    _ => (
                        orch_proto::frame::RequestId(std::num::NonZeroU64::new(9).unwrap()),
                        ErrorCode::NotPermitted,
                        Execution::NotExecuted,
                    ),
                };
                let frame = ErrFrame3 {
                    id,
                    err: ErrorBody::new(code, "fixture refusal", execution),
                };
                ndjson::write_frame(&mut writer, &frame, MAX_FRAME_BYTES)
                    .await
                    .unwrap();
            }
            Reply::Malformed => writer.write_all(b"{}\n").await.unwrap(),
            Reply::Oversized => {
                // The client stops reading at the limit, so this write may fail.
                let _ = writer.write_all(&vec![b'x'; MAX_FRAME_BYTES + 2]).await;
            }
            Reply::WrongVersion
            | Reply::WrongProject
            | Reply::WrongBinary
            | Reply::DropBeforeWelcome
            | Reply::BreakWrites
            | Reply::Stall
            | Reply::NoRequest
            | Reply::Collect => unreachable!(),
        }
        Some(bytes)
    });
    (wire, task)
}

fn keyed_request() -> RequestFrame3 {
    RequestFrame3::parse(
        r#"{"id":1,"req":{"op":"task.delete","args":{"id":"tsk_fixture","expected_revision":4}}}"#,
    )
    .unwrap()
}

fn assert_unknown(error: ClientError) {
    assert!(
        matches!(
            error,
            ClientError::Connection(crate::NoDaemon::NoDaemon {
                detail: NoDaemonDetail::RequestOutcomeUnknown,
                ..
            })
        ),
        "{error:?}"
    );
}

/// The first part carries `[`. A valid second part carries `1]`.
async fn read_with_second_part(second_part: &[u8]) -> Result<OkFrame3, ClientError> {
    let mut reply = br#"{"id":1,"part":{"n":0,"kind":"result_chunk","data":"Ww=="}}"#.to_vec();
    reply.push(b'\n');
    reply.extend_from_slice(second_part);
    reply.push(b'\n');
    let summary = serde_json::json!({
        "id": 1,
        "commit_seq": 42,
        "ok": {
            "streamed": true,
            "encoding": "json_utf8",
            "bytes": 3,
            "sha256": crate::call::hex_sha256(b"[1]"),
        },
    });
    reply.extend_from_slice(&serde_json::to_vec(&summary).unwrap());
    reply.push(b'\n');

    let harness = Harness::new();
    let frame =
        RequestFrame3::parse(r#"{"id":1,"req":{"op":"task.get","args":{"id":"tsk_fixture"}}}"#)
            .unwrap();
    let (wire, sent) = peer(Reply::Multipart(reply));
    let result = harness.invoke(frame, &mut VecDeque::from([wire])).await;
    assert!(sent.await.unwrap().is_some());
    result
}

// The wire limit excludes the terminating LF.
const MULTIPART_FRAME_LIMIT: usize = 1024 * 1024;

fn padded_second_part(len: usize) -> Vec<u8> {
    let mut part = br#"{"id":1,"part":{"n":1,"kind":"result_chunk","data":"MV0="}}"#.to_vec();
    part.resize(len, b' ');
    part
}

#[tokio::test]
async fn a_multipart_read_accepts_a_part_at_the_frame_limit() {
    let second_part = padded_second_part(MULTIPART_FRAME_LIMIT);
    let ok = read_with_second_part(&second_part).await.unwrap();
    assert_eq!(ok.ok.get(), "[1]");
}

#[tokio::test]
async fn a_multipart_read_refuses_a_part_one_byte_over_the_frame_limit() {
    let second_part = padded_second_part(MULTIPART_FRAME_LIMIT + 1);
    assert_unknown(read_with_second_part(&second_part).await.unwrap_err());
}

#[tokio::test]
async fn a_multipart_read_refuses_a_duplicate_part_field_after_a_valid_prefix() {
    // Either occurrence of `n` would complete the stream if duplicates were allowed.
    let second_part = br#"{"id":1,"part":{"n":1,"n":1,"kind":"result_chunk","data":"MV0="}}"#;
    assert_unknown(read_with_second_part(second_part).await.unwrap_err());
}

#[tokio::test]
async fn a_zero_part_read_refuses_orphaned_malformed_and_positional_summaries() {
    let digest = crate::call::hex_sha256(b"[1]");
    let cases = [
        format!(
            r#"{{"id":1,"commit_seq":42,"ok":{{"streamed":true,"encoding":"json_utf8","bytes":3,"sha256":"{digest}"}}}}"#
        ),
        format!(
            r#"{{"id":1,"commit_seq":42,"ok":{{"streamed":false,"encoding":"json_utf8","bytes":3,"sha256":"{digest}"}}}}"#
        ),
        format!(
            r#"{{"id":1,"commit_seq":42,"ok":{{"streamed":true,"encoding":"bogus","bytes":3,"sha256":"{digest}"}}}}"#
        ),
        r#"{"id":1,"commit_seq":42,"ok":{"streamed":true}}"#.to_owned(),
        format!(
            r#"{{"id":1,"commit_seq":42,"ok":{{"streamed":true,"encoding":"json_utf8","bytes":3,"sha256":"{digest}","extra":1}}}}"#
        ),
        r#"{"id":1,"commit_seq":42,"ok":{"\u0073treamed":true}}"#.to_owned(),
        r#"{"id":1,"commit_seq":42,"ok":{"streamed":false,"streamed":true}}"#.to_owned(),
        format!(r#"{{"id":1,"commit_seq":42,"ok":[true,"json_utf8",3,"{digest}"]}}"#),
        format!(r#"{{"id":1,"commit_seq":42,"ok":[false,"json_utf8",3,"{digest}"]}}"#),
        r#"{"id":1,"commit_seq":42,"ok":[true,"json_utf8"]}"#.to_owned(),
        format!(r#"{{"id":1,"commit_seq":42,"ok":[true,"bogus",3,"{digest}"]}}"#),
    ];

    let harness = Harness::new();
    for case in cases {
        let line = format!("{case}\n");
        let frame =
            RequestFrame3::parse(r#"{"id":1,"req":{"op":"task.get","args":{"id":"tsk_fixture"}}}"#)
                .expect("parse task.get frame");
        let (wire, sent) = peer(Reply::Multipart(line.into_bytes()));
        let err = harness
            .invoke(frame, &mut VecDeque::from([wire]))
            .await
            .expect_err(&format!("zero-part summary must be refused: {case}"));
        assert_unknown(err);
        assert!(sent.await.expect("peer task finishes").is_some());
    }
}

#[tokio::test]
async fn a_zero_part_read_preserves_ordinary_inline_arrays_and_nested_streamed_keys() {
    let harness = Harness::new();
    for (req_json, ok_json) in [
        (r#"{"id":1,"req":{"op":"task.list","args":{}}}"#, r#"[]"#),
        (
            r#"{"id":1,"req":{"op":"task.list","args":{}}}"#,
            r#"[{"id":"tsk_1"}]"#,
        ),
        (r#"{"id":1,"req":{"op":"task.list","args":{}}}"#, r#"[1]"#),
        (
            r#"{"id":1,"req":{"op":"config.get","args":{"key":"custom"}}}"#,
            r#"{"key":"custom","value":{"streamed":true}}"#,
        ),
    ] {
        let line = format!(r#"{{"id":1,"commit_seq":42,"ok":{ok_json}}}"#) + "\n";
        let frame = RequestFrame3::parse(req_json).expect("parse read request");
        let (wire, sent) = peer(Reply::Multipart(line.into_bytes()));
        let ok = harness
            .invoke(frame, &mut VecDeque::from([wire]))
            .await
            .expect("ordinary inline read reply must succeed");
        assert_eq!(ok.ok.get(), ok_json);
        assert!(sent.await.expect("peer task finishes").is_some());
    }
}

#[tokio::test]
async fn resends_exact_frame_once_and_returns_the_replay() {
    let harness = Harness::new();
    let mut previous_key = None;
    for reply in [Reply::Drop, Reply::Partial] {
        let frame = keyed_request();
        let (first, sent) = peer(reply);
        let (second, resent) = peer(Reply::Replay);

        let replay = harness
            .invoke(frame.clone(), &mut VecDeque::from([first, second]))
            .await
            .unwrap();
        let sent = sent.await.unwrap().unwrap();
        assert_eq!(sent, resent.await.unwrap().unwrap());
        let actual = RequestFrame3::decode(&sent).unwrap();
        let key = actual.effective_key().unwrap();
        assert_ne!(Some(key), previous_key.as_ref());
        assert_eq!(
            (actual.id, actual.req, actual.expected_revision),
            (frame.id, frame.req, frame.expected_revision)
        );
        assert_eq!(
            (replay.replayed, replay.result_truncated, replay.commit_seq),
            (true, false, 42)
        );
        assert_eq!(replay.ok.get(), "\"original result\"");
        previous_key = actual.key;
    }
}

#[tokio::test]
async fn eligible_mutation_sends_a_key_and_accepts_first_success() {
    let harness = Harness::new();
    let frame = RequestFrame3::parse(
        r#"{"id":1,"req":{"op":"context.set","args":{"key":"fixture","value":"value"}}}"#,
    )
    .unwrap();
    let (stream, sent) = peer(Reply::Applied);
    let outcome = harness
        .invoke(frame, &mut VecDeque::from([stream]))
        .await
        .unwrap();
    assert!(!outcome.replayed);
    let sent = sent.await.unwrap().unwrap();
    assert!(
        RequestFrame3::decode(&sent)
            .unwrap()
            .effective_key()
            .is_some()
    );
}

#[tokio::test]
async fn second_drop_keeps_outcome_unknown_and_stops() {
    let harness = Harness::new();
    let (first, sent) = peer(Reply::Drop);
    let (second, resent) = peer(Reply::Drop);
    let mut frame = keyed_request();
    let key = RequestKey::new("fixture-override-key").unwrap();
    frame.key = Some(key.clone());
    let error = harness
        .invoke(frame, &mut VecDeque::from([first, second]))
        .await
        .unwrap_err();
    assert_unknown(error);
    let sent = sent.await.unwrap().unwrap();
    assert_eq!(sent, resent.await.unwrap().unwrap());
    assert_eq!(RequestFrame3::decode(&sent).unwrap().key, Some(key));
}

#[tokio::test]
async fn definitive_refusal_is_returned_without_resend() {
    let harness = Harness::new();
    let (stream, sent) = peer(NOT_PERMITTED);
    let error = harness
        .invoke(keyed_request(), &mut VecDeque::from([stream]))
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::Remote(err) if err.code == ErrorCode::NotPermitted));
    assert!(sent.await.unwrap().is_some());
}

#[tokio::test]
async fn reads_controls_and_excluded_writes_are_not_keyed_or_resent() {
    let harness = Harness::new();
    for req in [
        r#"{"op":"task.get","args":{"id":"tsk_fixture"}}"#,
        r#"{"op":"dispatch.tick","args":{}}"#,
        r#"{"op":"agent.stop","args":{"id":"agt_fixture"}}"#,
        r#"{"op":"maintenance.expire_context","args":{}}"#,
    ] {
        let frame = RequestFrame3::parse(&format!(r#"{{"id":1,"req":{req}}}"#)).unwrap();
        for key in [None, Some(RequestKey::new("fixture-override-key").unwrap())] {
            let (stream, sent) = peer(Reply::Drop);
            let mut frame = frame.clone();
            frame.key = key;
            let error = harness
                .invoke(frame, &mut VecDeque::from([stream]))
                .await
                .unwrap_err();
            assert_unknown(error);
            let bytes = sent.await.unwrap().unwrap();
            assert!(
                RequestFrame3::decode(&bytes).unwrap().key.is_none(),
                "{req}"
            );
        }
    }
}

fn definition_apply(op: &str, input: &str, key: Option<RequestKey>) -> RequestFrame3 {
    let mut frame = RequestFrame3::parse(&format!(
        r#"{{"id":1,"req":{{"op":"{op}","args":{{"id":"fixture","definition":{{"kind":"patch","input":{input}}}}}}}}}"#
    ))
    .unwrap();
    frame.key = key;
    frame
}

const DEFINITION_APPLIES: [&str; 2] = ["task.definition.apply", "agent.definition.apply"];
const TRANSFER_INPUT: &str = r#"{"format":"json","input_transfer":"fixture-transfer"}"#;
const INLINE_INPUT: &str = r#"{"format":"json","document":"{}"}"#;

#[tokio::test]
async fn definition_transfers_send_once_without_keys_and_report_a_lost_reply_as_unknown() {
    let harness = Harness::new();
    for op in DEFINITION_APPLIES {
        for key in [None, Some(RequestKey::new("fixture-override-key").unwrap())] {
            let frame = definition_apply(op, TRANSFER_INPUT, key);
            let (stream, sent) = peer(Reply::Drop);
            let error = harness
                .invoke(frame.clone(), &mut VecDeque::from([stream]))
                .await
                .unwrap_err();
            assert_unknown(error);
            let bytes = sent.await.unwrap().unwrap();
            assert_eq!(
                RequestFrame3::decode(&bytes).unwrap(),
                RequestFrame3 { key: None, ..frame }
            );
        }
    }
}

#[tokio::test]
async fn definition_transfers_accept_application_and_reject_unkeyed_replay() {
    let harness = Harness::new();
    for op in DEFINITION_APPLIES {
        for reply in [Reply::Applied, Reply::Replay] {
            let frame = definition_apply(op, TRANSFER_INPUT, None);
            let replay = matches!(reply, Reply::Replay);
            let (stream, sent) = peer(reply);
            let result = harness.invoke(frame, &mut VecDeque::from([stream])).await;
            if replay {
                assert_unknown(result.unwrap_err());
            } else {
                assert!(!result.unwrap().replayed);
            }
            let bytes = sent.await.unwrap().unwrap();
            assert!(RequestFrame3::decode(&bytes).unwrap().key.is_none());
        }
    }
}

#[tokio::test]
async fn inline_definitions_still_resend_the_same_keyed_frame() {
    let harness = Harness::new();
    for op in DEFINITION_APPLIES {
        for key in [None, Some(RequestKey::new("fixture-override-key").unwrap())] {
            let frame = definition_apply(op, INLINE_INPUT, key.clone());
            let (first, sent) = peer(Reply::Drop);
            let (second, resent) = peer(Reply::Replay);

            let replay = harness
                .invoke(frame.clone(), &mut VecDeque::from([first, second]))
                .await
                .unwrap();
            assert!(replay.replayed);
            let bytes = sent.await.unwrap().unwrap();
            assert_eq!(bytes, resent.await.unwrap().unwrap());
            let actual = RequestFrame3::decode(&bytes).unwrap();
            assert!(actual.key.is_some());
            if key.is_some() {
                assert_eq!(actual.key, key);
            }
            assert_eq!(actual.req, frame.req);
        }
    }
}

#[tokio::test]
async fn invalid_terminal_replies_do_not_trigger_resend() {
    let harness = Harness::new();
    for reply in [Reply::Malformed, Reply::Oversized, Reply::WrongId] {
        let (stream, sent) = peer(reply);
        let error = harness
            .invoke(keyed_request(), &mut VecDeque::from([stream]))
            .await
            .unwrap_err();
        assert_unknown(error);
        assert!(sent.await.unwrap().is_some());
    }
}

#[tokio::test]
async fn failure_before_request_send_does_not_trigger_resend() {
    let harness = Harness::new();
    let (stream, sent) = peer(Reply::DropBeforeWelcome);
    let error = harness
        .invoke(keyed_request(), &mut VecDeque::from([stream]))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ClientError::Connection(crate::NoDaemon::Busy { .. })
    ));
    assert!(sent.await.unwrap().is_none());
}

#[tokio::test]
async fn reconnect_checks_project_and_version_before_resend() {
    let harness = Harness::new();
    for reply in [Reply::WrongProject, Reply::WrongVersion, Reply::WrongBinary] {
        let (first, sent) = peer(Reply::Drop);
        let (second, refused) = peer(reply);
        let error = harness
            .invoke(keyed_request(), &mut VecDeque::from([first, second]))
            .await
            .unwrap_err();
        assert_unknown(error);
        assert!(sent.await.unwrap().is_some());
        assert!(refused.await.unwrap().is_none());
    }
}

// -- the second attempt cannot settle the first ------------------------------

#[tokio::test]
async fn a_refusal_of_the_resend_leaves_the_outcome_unknown() {
    // The first reply is lost, and the first attempt may have committed. A caller
    // revoked in between is refused before the key is looked up (R134), so the
    // matching refusal says nothing about the first attempt.
    let harness = Harness::new();
    for (code, execution) in [
        (ErrorCode::NotPermitted, Execution::NotExecuted),
        (ErrorCode::Conflict, Execution::NotExecuted),
        (ErrorCode::StaleRevision, Execution::NotExecuted),
        (ErrorCode::General, Execution::Unknown),
    ] {
        let frame = keyed_request();
        let (first, sent) = peer(Reply::Drop);
        let (second, resent) = peer(Reply::Refusal(code, execution));
        // A third dial would panic: the queue holds exactly two connections.
        let error = harness
            .invoke(frame, &mut VecDeque::from([first, second]))
            .await
            .unwrap_err();
        assert_unknown(error);
        let sent = sent.await.unwrap().unwrap();
        assert_eq!(sent, resent.await.unwrap().unwrap(), "{code:?}");
    }
}

#[tokio::test]
async fn a_refusal_of_the_first_attempt_is_unchanged_and_not_resent() {
    let harness = Harness::new();
    for code in [ErrorCode::NotPermitted, ErrorCode::StaleRevision] {
        let (stream, sent) = peer(Reply::Refusal(code, Execution::NotExecuted));
        let error = harness
            .invoke(keyed_request(), &mut VecDeque::from([stream]))
            .await
            .unwrap_err();
        assert!(matches!(&error, ClientError::Remote(err) if err.code == code));
        assert!(sent.await.unwrap().is_some());
    }
}

// -- request write and read boundaries (all after a valid welcome) -----------

#[tokio::test]
async fn a_failed_request_write_is_not_resent() {
    let harness = Harness::new();
    let (stream, sent) = peer(Reply::BreakWrites);
    let error = harness
        .invoke(keyed_request(), &mut VecDeque::from([stream]))
        .await
        .unwrap_err();
    assert_unknown(error);
    assert!(sent.await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_stalled_partial_request_write_is_not_resent() {
    // The request is larger than the connection's buffer and nobody reads it, so
    // only the first part is accepted before the write timeout.
    let harness = Harness::new();
    let value = "x".repeat(16 * 1024);
    let frame = RequestFrame3::parse(&format!(
        r#"{{"id":1,"req":{{"op":"context.set","args":{{"key":"fixture","value":"{value}"}}}}}}"#
    ))
    .unwrap();
    let (stream, stalled) = peer(Reply::Stall);
    let started = tokio::time::Instant::now();
    let error = harness
        .invoke(frame, &mut VecDeque::from([stream]))
        .await
        .unwrap_err();
    assert_unknown(error);
    // Paused time moves only when a timer fires: this was the write timeout.
    assert_eq!(started.elapsed(), WRITE_TIMEOUT);
    stalled.abort();
}

#[tokio::test]
async fn a_reset_or_abort_after_the_request_is_resent_once() {
    let harness = Harness::new();
    for kind in [ErrorKind::ConnectionReset, ErrorKind::ConnectionAborted] {
        let (first, sent) = peer(Reply::ReadError(kind));
        let (second, resent) = peer(Reply::Replay);
        let replay = harness
            .invoke(keyed_request(), &mut VecDeque::from([first, second]))
            .await
            .unwrap();
        assert!(replay.replayed, "{kind:?}");
        assert_eq!(sent.await.unwrap(), resent.await.unwrap(), "{kind:?}");
    }
}

#[tokio::test]
async fn a_reset_or_abort_of_the_resend_is_unknown_without_a_third_attempt() {
    let harness = Harness::new();
    for kind in [ErrorKind::ConnectionReset, ErrorKind::ConnectionAborted] {
        let (first, sent) = peer(Reply::ReadError(kind));
        let (second, resent) = peer(Reply::ReadError(kind));
        let error = harness
            .invoke(keyed_request(), &mut VecDeque::from([first, second]))
            .await
            .unwrap_err();
        assert_unknown(error);
        assert_eq!(sent.await.unwrap(), resent.await.unwrap(), "{kind:?}");
    }
}

#[tokio::test]
async fn other_read_errors_are_not_resent() {
    let harness = Harness::new();
    for kind in [ErrorKind::BrokenPipe, ErrorKind::TimedOut, ErrorKind::Other] {
        let (stream, sent) = peer(Reply::ReadError(kind));
        let error = harness
            .invoke(keyed_request(), &mut VecDeque::from([stream]))
            .await
            .unwrap_err();
        assert_unknown(error);
        assert!(sent.await.unwrap().is_some(), "{kind:?}");
    }
}

#[tokio::test]
async fn a_failed_second_dial_is_unknown_and_sends_nothing_more() {
    let harness = Harness::new();
    let (first, sent) = peer(Reply::Drop);
    let mut first = Some(first);
    let mut dials = 0;
    let error = invoke_with_transport(
        &harness.project,
        &harness.caller,
        SessionMode::Normal,
        keyed_request(),
        async || {
            dials += 1;
            first.take().ok_or_else(|| {
                ClientError::from(harness.project.failure(NoDaemonDetail::PermissionDenied))
            })
        },
    )
    .await
    .unwrap_err();
    assert_unknown(error);
    assert_eq!(dials, 2);
    assert!(sent.await.unwrap().is_some());
}

#[tokio::test]
async fn binary_skew_on_the_first_dial_is_the_skew_and_nothing_is_sent() {
    let harness = Harness::new();
    let (stream, refused) = peer(Reply::WrongBinary);
    let error = harness
        .invoke(keyed_request(), &mut VecDeque::from([stream]))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Connection(crate::NoDaemon::VersionSkew { .. })
        ),
        "{error:?}"
    );
    assert!(refused.await.unwrap().is_none());
}

// -- the resend budget (R47) -------------------------------------------------

#[test]
fn the_budget_is_a_fraction_of_the_key_lifetime_with_the_longest_write_inside() {
    // R47 keeps a key for one hour; the client cannot read that figure.
    assert!(RESEND_BUDGET * 6 <= Duration::from_secs(3_600));
    assert_eq!(RESEND_BUDGET - WRITE_TIMEOUT, LAST_WRITE_START);
}

#[tokio::test]
async fn a_resend_that_fits_the_budget_is_taken_and_a_replay_needs_no_third_reading() {
    // Both checks sit exactly on the boundary: the last write may start when its
    // whole timeout still ends inside the budget.
    let harness = Harness::new();
    let clock = FakeClock::new([
        Reading::after(Duration::ZERO),
        Reading::after(LAST_WRITE_START),
        Reading::after(LAST_WRITE_START),
        Reading::after(LAST_WRITE_START),
    ]);
    let (first, sent) = peer(Reply::Drop);
    let (second, resent) = peer(Reply::Replay);
    let replay = harness
        .invoke_clocked(
            keyed_request(),
            &mut VecDeque::from([first, second]),
            &clock,
        )
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(sent.await.unwrap(), resent.await.unwrap());
    // The loss, the write and the flush of the resend, after the start.
    assert_eq!(clock.calls(), 4);
}

#[tokio::test]
async fn a_loss_after_the_budget_is_not_resent() {
    let harness = Harness::new();
    let late = LAST_WRITE_START + Duration::from_nanos(1);
    let clock = FakeClock::new([Reading::after(Duration::ZERO), Reading::after(late)]);
    let (first, sent) = peer(Reply::Drop);
    // Exactly one dial: a second one panics.
    let error = harness
        .invoke_clocked(keyed_request(), &mut VecDeque::from([first]), &clock)
        .await
        .unwrap_err();
    assert_unknown(error);
    assert!(sent.await.unwrap().is_some());
    assert_eq!(clock.calls(), 2);
}

#[tokio::test]
async fn a_reconnect_that_outlasts_the_budget_writes_nothing() {
    // The loss was early, but dialing and the handshake took until the write
    // could no longer end inside the budget.
    let harness = Harness::new();
    let late = LAST_WRITE_START + Duration::from_nanos(1);
    let clock = FakeClock::new([
        Reading::after(Duration::ZERO),
        Reading::after(Duration::from_secs(1)),
        Reading::after(late),
    ]);
    let (first, sent) = peer(Reply::Drop);
    let (second, refused) = peer(Reply::NoRequest);
    let error = harness
        .invoke_clocked(
            keyed_request(),
            &mut VecDeque::from([first, second]),
            &clock,
        )
        .await
        .unwrap_err();
    assert_unknown(error);
    assert!(sent.await.unwrap().is_some());
    assert!(refused.await.unwrap().is_none());
    assert_eq!(clock.calls(), 3);
}

#[tokio::test]
async fn a_fresh_application_of_the_resend_counts_only_inside_the_budget() {
    // The reply to the resend says "applied", not "replayed". The client returns
    // it only if it arrives while the budget still allows. A later arrival says
    // nothing about when the daemon looked the key up, so it is unknown.
    let harness = Harness::new();
    for (arrival, trusted) in [
        (RESEND_BUDGET, true),
        (RESEND_BUDGET + Duration::from_nanos(1), false),
    ] {
        let clock = FakeClock::new([
            Reading::after(Duration::ZERO),
            Reading::after(Duration::from_secs(1)),
            Reading::after(Duration::from_secs(1)),
            Reading::after(Duration::from_secs(1)),
            Reading::after(arrival),
        ]);
        let (first, sent) = peer(Reply::Drop);
        let (second, resent) = peer(Reply::Applied);
        let outcome = harness
            .invoke_clocked(
                keyed_request(),
                &mut VecDeque::from([first, second]),
                &clock,
            )
            .await;
        match (outcome, trusted) {
            (Ok(applied), true) => assert!(!applied.replayed),
            (Err(error), false) => assert_unknown(error),
            (other, _) => panic!("{arrival:?}: {other:?}"),
        }
        assert_eq!(sent.await.unwrap(), resent.await.unwrap());
        assert_eq!(clock.calls(), 5);
    }
}

#[tokio::test]
async fn a_stored_replay_is_returned_whatever_the_time() {
    // A replay is returned as it is: no reading follows the send.
    let harness = Harness::new();
    let clock = FakeClock::new([
        Reading::after(Duration::ZERO),
        Reading::after(Duration::from_secs(1)),
        Reading::after(Duration::from_secs(1)),
        Reading::after(Duration::from_secs(1)),
    ]);
    let (first, _sent) = peer(Reply::Drop);
    let (second, _resent) = peer(Reply::Replay);
    let replay = harness
        .invoke_clocked(
            keyed_request(),
            &mut VecDeque::from([first, second]),
            &clock,
        )
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(clock.calls(), 4);
}

#[tokio::test]
async fn a_first_reply_is_accepted_however_late_it_comes() {
    // Only a resend is bounded; the answer to the first attempt is its own.
    let harness = Harness::new();
    let clock = FakeClock::new([Reading::after(Duration::ZERO)]);
    let (stream, _sent) = peer(Reply::Applied);
    let outcome = harness
        .invoke_clocked(keyed_request(), &mut VecDeque::from([stream]), &clock)
        .await
        .unwrap();
    assert!(!outcome.replayed);
    assert_eq!(clock.calls(), 1);
}

#[tokio::test]
async fn suspend_and_clock_steps_use_the_larger_elapsed_reading() {
    // The wall clock is the daemon's and counts suspended time; the monotonic one
    // does not. A wall clock that lags the monotonic one is not trusted.
    let harness = Harness::new();
    let seconds = Duration::from_secs;
    let hour = 3_600_000;
    // (case, monotonic elapsed, wall milliseconds elapsed, resent)
    let cases = [
        ("suspend or a forward step", seconds(2), hour, false),
        ("wall stepped back", seconds(2), -hour, false),
        ("only monotonic moved", seconds(3_600), 2_000, false),
        ("wall lags past the tolerance", seconds(10), 7_999, false),
        (
            "wall lags by exactly the tolerance",
            seconds(10),
            8_000,
            true,
        ),
        ("wall ahead within the budget", seconds(10), 12_000, true),
    ];
    for (name, mono, wall, resent) in cases {
        let loss = Reading::clocks(mono, wall);
        let (first, _sent) = peer(Reply::Drop);
        let (outcome, calls) = if resent {
            let (second, _resent) = peer(Reply::Replay);
            let clock = FakeClock::new([Reading::after(Duration::ZERO), loss, loss, loss]);
            let outcome = harness
                .invoke_clocked(
                    keyed_request(),
                    &mut VecDeque::from([first, second]),
                    &clock,
                )
                .await;
            (outcome, clock.calls())
        } else {
            let clock = FakeClock::new([Reading::after(Duration::ZERO), loss]);
            let outcome = harness
                .invoke_clocked(keyed_request(), &mut VecDeque::from([first]), &clock)
                .await;
            (outcome, clock.calls())
        };
        match (outcome, resent) {
            (Ok(replay), true) => assert!(replay.replayed, "{name}"),
            (Err(error), false) => assert_unknown(error),
            (other, _) => panic!("{name}: {other:?}"),
        }
        assert_eq!(calls, if resent { 4 } else { 2 }, "{name}");
    }
}

#[tokio::test]
async fn a_forward_wall_step_counts_even_when_the_monotonic_clock_is_early() {
    // Elapsed time is the larger reading: here the wall clock alone puts the loss
    // past the last moment a write may start, so nothing is dialed.
    let harness = Harness::new();
    let wall = (LAST_WRITE_START + Duration::from_millis(1)).as_millis() as i64;
    let clock = FakeClock::new([
        Reading::after(Duration::ZERO),
        Reading::clocks(Duration::from_secs(1), wall),
    ]);
    let (first, sent) = peer(Reply::Drop);
    let error = harness
        .invoke_clocked(keyed_request(), &mut VecDeque::from([first]), &clock)
        .await
        .unwrap_err();
    assert_unknown(error);
    assert!(sent.await.unwrap().is_some());
}

#[tokio::test]
async fn a_monotonic_clock_that_runs_backwards_fails_closed() {
    let harness = Harness::new();
    let back = Reading {
        mono: T0 - Duration::from_secs(1),
        ..Reading::after(Duration::ZERO)
    };
    let clock = FakeClock::new([Reading::after(Duration::ZERO), back]);
    let (first, sent) = peer(Reply::Drop);
    let error = harness
        .invoke_clocked(keyed_request(), &mut VecDeque::from([first]), &clock)
        .await
        .unwrap_err();
    assert_unknown(error);
    assert!(sent.await.unwrap().is_some());
}

#[tokio::test]
async fn operations_that_are_never_resent_never_read_the_clock() {
    let harness = Harness::new();
    let clock = FakeClock::new([]);
    let frame =
        RequestFrame3::parse(r#"{"id":1,"req":{"op":"task.get","args":{"id":"tsk_fixture"}}}"#)
            .unwrap();
    let (stream, _sent) = peer(Reply::Drop);
    let error = harness
        .invoke_clocked(frame, &mut VecDeque::from([stream]), &clock)
        .await
        .unwrap_err();
    assert_unknown(error);
    assert_eq!(clock.calls(), 0);
}

#[test]
fn the_system_clock_moves_forward_and_its_clocks_agree() {
    let (a, b) = (SystemClock.now(), SystemClock.now());
    assert!(b.mono >= a.mono && b.wall >= a.wall);
    let mono = b.mono.duration_since(a.mono);
    assert!(
        signed_since(b.wall, a.wall) + (CLOCK_TOLERANCE.as_nanos() as i128)
            >= mono.as_nanos() as i128
    );
}

// -- a resend write that is pending while time passes ------------------------

/// How many request bytes pass before the scripted stall.
const PREFIX: usize = 100;

/// A request with a key of its own and the exact bytes that every attempt must
/// send for it. It is small enough for the connection to take whatever is left
/// in one poll, so once the gate opens only the checks stand between the prefix
/// and a complete frame.
fn fixture_request() -> (RequestFrame3, Vec<u8>) {
    let value = "x".repeat(1024);
    let mut frame = RequestFrame3::parse(&format!(
        r#"{{"id":1,"req":{{"op":"context.set","args":{{"key":"fixture","value":"{value}"}}}}}}"#
    ))
    .unwrap();
    frame.key = Some(RequestKey::new("fixture-pending-key").unwrap());
    let bytes = ndjson::encode(&frame, MAX_FRAME_BYTES).unwrap();
    assert!(bytes.len() > PREFIX * 4 && bytes.len() < 4096 && bytes.ends_with(b"\n"));
    (frame, bytes)
}

/// What a resend with a stalled write did.
struct Resend {
    outcome: Result<OkFrame3, ClientError>,
    /// Tokio time that passed during the whole call.
    elapsed: Duration,
    /// Everything the first and the second connection received.
    first: Vec<u8>,
    second: Vec<u8>,
}

/// The first connection reads the request and loses its reply. The second takes
/// `reply` and stalls at `gate`. Once that write is pending, `then` changes the
/// clock, the gate opens, and tokio time moves by `advance`. The stalled poll is
/// woken in the same step, so readiness and the time that passed arrive together.
async fn resend_with_a_stalled_write(
    reply: Reply,
    gate: Gate,
    clock: &LiveClock,
    then: impl FnOnce(&LiveClock),
    advance: Duration,
) -> Resend {
    let harness = Harness::new();
    let (frame, _) = fixture_request();
    let (first, first_got) = peer(Reply::Drop);
    let (second, second_got) = peer_with(reply, gate);
    let faults = second.faults.clone();
    let mut connections = VecDeque::from([first, second]);
    let started = tokio::time::Instant::now();
    let (outcome, ()) = tokio::join!(
        harness.invoke_clocked(frame, &mut connections, clock),
        async {
            faults.stalled.notified().await;
            then(clock);
            faults.release();
            if !advance.is_zero() {
                tokio::time::advance(advance).await;
            }
        }
    );
    let elapsed = started.elapsed();
    Resend {
        outcome,
        elapsed,
        first: first_got.await.unwrap().unwrap(),
        second: second_got.await.unwrap().unwrap(),
    }
}

/// A frame as the peer's line reader returns it, without its newline.
fn line(frame: &[u8]) -> &[u8] {
    frame.strip_suffix(b"\n").unwrap()
}

/// Byte equality that reports where two frames differ, not the frames.
#[track_caller]
fn assert_same_bytes(actual: &[u8], expected: &[u8]) {
    let at = actual.iter().zip(expected).position(|(a, b)| a != b);
    assert!(
        actual == expected,
        "lengths {} and {}, first difference at {at:?}",
        actual.len(),
        expected.len()
    );
}

/// The part of the resend that reached the peer is only a prefix of the frame.
fn assert_only_a_prefix(received: &[u8], expected: &[u8]) {
    assert_eq!(received.len(), PREFIX, "only what passed before the stall");
    assert!(!received.ends_with(b"\n"));
    assert_same_bytes(received, &expected[..PREFIX]);
}

#[tokio::test(start_paused = true)]
async fn a_pending_resend_write_that_turns_ready_late_never_completes_the_frame() {
    // The second write has sent a prefix and waits for room. While it waits the
    // clocks move past the cutoff and the write becomes ready in the same step;
    // tokio's own timer, which stopped or has not reached its deadline, allows it.
    // The check runs first, so the rest of the frame is never written.
    let (_, expected) = fixture_request();
    let cutoff = LAST_WRITE_START.as_millis() as i64;
    let back = Reading {
        mono: T0 - Duration::from_secs(1),
        ..Reading::after(Duration::ZERO)
    };
    let cases = [
        (
            "wall clock past the cutoff",
            Reading::clocks(Duration::from_secs(1), cutoff + 1),
        ),
        (
            "suspend: monotonic early, wall an hour on",
            Reading::clocks(Duration::from_secs(1), 3_600_000),
        ),
        (
            "monotonic clock past the cutoff",
            Reading::after(LAST_WRITE_START + Duration::from_nanos(1)),
        ),
        (
            "wall stepped back beyond the tolerance",
            Reading::clocks(Duration::from_secs(10), -3_600_000),
        ),
        ("monotonic clock ran backwards", back),
    ];
    for (name, later) in cases {
        let clock = LiveClock::new(Reading::after(Duration::ZERO));
        let resend = resend_with_a_stalled_write(
            Reply::Collect,
            Gate::Write(PREFIX),
            &clock,
            |clock| clock.set(later),
            Duration::ZERO,
        )
        .await;
        assert_unknown(resend.outcome.unwrap_err());
        assert_only_a_prefix(&resend.second, &expected);
        assert_eq!(resend.second.len(), PREFIX, "{name}");
        assert_same_bytes(&resend.first, line(&expected));
        // Tokio time never moved: its write timeout was nowhere near.
        assert!(resend.elapsed < WRITE_TIMEOUT, "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_pending_resend_write_may_finish_exactly_on_the_cutoff_and_not_after() {
    let (_, expected) = fixture_request();
    for (late, finished) in [(Duration::ZERO, true), (Duration::from_nanos(1), false)] {
        let clock = LiveClock::new(Reading::after(Duration::ZERO));
        let reply = if finished {
            Reply::Replay
        } else {
            Reply::Collect
        };
        let resend = resend_with_a_stalled_write(
            reply,
            Gate::Write(PREFIX),
            &clock,
            |clock| clock.set(Reading::after(LAST_WRITE_START + late)),
            Duration::ZERO,
        )
        .await;
        assert_same_bytes(&resend.first, line(&expected));
        if finished {
            assert!(resend.outcome.unwrap().replayed);
            assert_same_bytes(&resend.second, line(&expected));
        } else {
            assert_unknown(resend.outcome.unwrap_err());
            assert_only_a_prefix(&resend.second, &expected);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn early_partial_progress_that_finishes_sends_the_same_bytes() {
    // The stall ends with the budget intact: the rest of the frame follows the
    // prefix and the peer reads exactly the bytes of the first attempt.
    let (_, expected) = fixture_request();
    for room in [1, PREFIX, expected.len() - 1] {
        let gate = Gate::Write(room);
        let clock = LiveClock::new(Reading::after(Duration::ZERO));
        let resend = resend_with_a_stalled_write(
            Reply::Replay,
            gate,
            &clock,
            |clock| clock.set(Reading::after(Duration::from_secs(1))),
            Duration::ZERO,
        )
        .await;
        assert!(resend.outcome.unwrap().replayed);
        assert_same_bytes(&resend.first, line(&expected));
        assert_same_bytes(&resend.second, line(&expected));
    }
}

#[tokio::test(start_paused = true)]
async fn the_write_deadline_and_readiness_together_stop_a_resend() {
    // The write timeout ends at the very step in which the write becomes ready.
    // Ready I/O must not win: tokio's own timeout would poll the write first.
    let (_, expected) = fixture_request();
    let clock = LiveClock::new(Reading::after(Duration::ZERO));
    let resend = resend_with_a_stalled_write(
        Reply::Collect,
        Gate::Write(PREFIX),
        &clock,
        |_| {},
        WRITE_TIMEOUT,
    )
    .await;
    assert_unknown(resend.outcome.unwrap_err());
    assert_only_a_prefix(&resend.second, &expected);
    assert_eq!(resend.elapsed, WRITE_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn the_write_deadline_and_readiness_together_stop_a_first_write_too() {
    let harness = Harness::new();
    let (frame, expected) = fixture_request();
    let (stream, got) = peer_with(Reply::Collect, Gate::Write(PREFIX));
    let faults = stream.faults.clone();
    let clock = LiveClock::new(Reading::after(Duration::ZERO));
    // A second dial would panic: the first write is not resent.
    let mut connections = VecDeque::from([stream]);
    let (outcome, ()) = tokio::join!(
        harness.invoke_clocked(frame, &mut connections, &clock),
        async {
            faults.stalled.notified().await;
            faults.release();
            tokio::time::advance(WRITE_TIMEOUT).await;
        }
    );
    assert_unknown(outcome.unwrap_err());
    assert_only_a_prefix(&got.await.unwrap().unwrap(), &expected);
}

#[tokio::test(start_paused = true)]
async fn the_flush_of_a_resend_is_checked_like_the_write() {
    // A flush that has to wait is a poll like any other. The frame has already
    // been handed over by then, so the outcome is unknown rather than lost.
    let (_, expected) = fixture_request();
    for (late, finished) in [(false, true), (true, false)] {
        let clock = LiveClock::new(Reading::after(Duration::ZERO));
        let resend = resend_with_a_stalled_write(
            Reply::Replay,
            Gate::Flush,
            &clock,
            |clock| {
                if late {
                    clock.set(Reading::after(LAST_WRITE_START + Duration::from_nanos(1)));
                }
            },
            Duration::ZERO,
        )
        .await;
        assert_same_bytes(&resend.second, line(&expected));
        match (resend.outcome, finished) {
            (Ok(replay), true) => assert!(replay.replayed),
            (Err(error), false) => assert_unknown(error),
            (other, _) => panic!("{late}: {other:?}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_write_is_not_cut_by_the_resend_budget() {
    // Only a resend is bounded: the key is new when the first frame arrives,
    // however long that write took.
    let harness = Harness::new();
    let (frame, expected) = fixture_request();
    let (stream, got) = peer_with(Reply::Applied, Gate::Write(PREFIX));
    let faults = stream.faults.clone();
    let clock = LiveClock::new(Reading::after(Duration::ZERO));
    let mut connections = VecDeque::from([stream]);
    let (outcome, ()) = tokio::join!(
        harness.invoke_clocked(frame, &mut connections, &clock),
        async {
            faults.stalled.notified().await;
            clock.set(Reading::after(RESEND_BUDGET * 2));
            faults.release();
        }
    );
    assert!(!outcome.unwrap().replayed);
    assert_same_bytes(&got.await.unwrap().unwrap(), line(&expected));
    assert_eq!(clock.calls(), 1);
}

// -- every underlying write and flush poll is guarded ------------------------

/// What a resend did when every write is ready and the clock is scripted.
struct ReadyResend {
    outcome: Result<OkFrame3, ClientError>,
    first: Vec<u8>,
    second: Vec<u8>,
    /// The second connection's writes, flushes and stalls.
    wire: Arc<Faults>,
}

/// The first connection reads the request and loses its reply. The second takes
/// `reply` under `gate`, which never leaves a write pending, so the client is
/// never suspended and only its own checks stand between one ready write and the
/// next. A third dial panics.
async fn resend_with_ready_io(reply: Reply, gate: Gate, clock: &FakeClock) -> ReadyResend {
    let harness = Harness::new();
    let (frame, _) = fixture_request();
    let (first, first_got) = peer(Reply::Drop);
    let (second, second_got) = peer_with(reply, gate);
    let wire = second.faults.clone();
    let outcome = harness
        .invoke_clocked(frame, &mut VecDeque::from([first, second]), clock)
        .await;
    ReadyResend {
        outcome,
        first: first_got.await.unwrap().unwrap(),
        second: second_got.await.unwrap().unwrap(),
        wire,
    }
}

/// The start, the loss, the check before the first write, and then `later` before
/// every further write and the flush of a frame sent in `writes` writes.
fn script_crossing(later: Reading, writes: usize) -> Vec<Reading> {
    let early = Reading::after(Duration::from_secs(1));
    let mut script = vec![Reading::after(Duration::ZERO), early, early];
    script.extend(std::iter::repeat_n(later, writes));
    script
}

/// The ways in which the clocks can show that the cutoff has passed.
fn past_the_cutoff() -> [(&'static str, Reading); 5] {
    let cutoff = LAST_WRITE_START.as_millis() as i64;
    let back = Reading {
        mono: T0 - Duration::from_secs(1),
        ..Reading::after(Duration::ZERO)
    };
    [
        (
            "wall clock past the cutoff",
            Reading::clocks(Duration::from_secs(1), cutoff + 1),
        ),
        (
            "suspend: monotonic early, wall an hour on",
            Reading::clocks(Duration::from_secs(1), 3_600_000),
        ),
        (
            "monotonic clock past the cutoff",
            Reading::after(LAST_WRITE_START + Duration::from_nanos(1)),
        ),
        (
            "wall stepped back beyond the tolerance",
            Reading::clocks(Duration::from_secs(10), -3_600_000),
        ),
        ("monotonic clock ran backwards", back),
    ]
}

#[tokio::test(start_paused = true)]
async fn a_cutoff_crossed_between_ready_writes_sends_no_suffix() {
    // The first write passes a prefix and is ready, and so is the next one. The
    // cutoff passes between them, with no stall and no wakeup in between: the
    // check before the second write is the only thing that can stop it.
    let (_, expected) = fixture_request();
    for (name, later) in past_the_cutoff() {
        let clock = FakeClock::new(script_crossing(later, 1));
        let resend = resend_with_ready_io(Reply::Collect, Gate::Chunks(PREFIX), &clock).await;
        assert_unknown(resend.outcome.unwrap_err());
        assert_same_bytes(&resend.first, line(&expected));
        assert_only_a_prefix(&resend.second, &expected);
        assert_eq!(resend.wire.writes(), 1, "{name}: no second write");
        assert_eq!(resend.wire.flushes(), 0, "{name}: no flush");
        assert!(resend.wire.parked.lock().unwrap().is_none(), "{name}");
        // The start, the loss, the first write, and the stop before the second.
        assert_eq!(clock.calls(), 4, "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn ready_writes_may_finish_exactly_on_the_cutoff_and_not_after() {
    let (_, expected) = fixture_request();
    let writes = expected.len().div_ceil(PREFIX);
    for (late, finished) in [(Duration::ZERO, true), (Duration::from_nanos(1), false)] {
        let later = Reading::after(LAST_WRITE_START + late);
        let clock = FakeClock::new(script_crossing(later, writes));
        let reply = if finished {
            Reply::Replay
        } else {
            Reply::Collect
        };
        let resend = resend_with_ready_io(reply, Gate::Chunks(PREFIX), &clock).await;
        assert_same_bytes(&resend.first, line(&expected));
        if finished {
            assert!(resend.outcome.unwrap().replayed);
            assert_same_bytes(&resend.second, line(&expected));
            assert_eq!(resend.wire.writes(), writes);
            assert_eq!(resend.wire.flushes(), 1);
            assert_eq!(clock.calls(), 2 + 1 + writes);
        } else {
            assert_unknown(resend.outcome.unwrap_err());
            assert_only_a_prefix(&resend.second, &expected);
            assert_eq!(resend.wire.writes(), 1);
            assert_eq!(resend.wire.flushes(), 0);
            assert_eq!(clock.calls(), 4);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_cutoff_crossed_just_before_the_first_flush_never_flushes() {
    // The whole frame is handed over in one ready write, and the cutoff passes
    // before the flush that follows it. The frame cannot be taken back, but the
    // flush is not polled and the stream is dropped with the outcome unknown.
    let (_, expected) = fixture_request();
    for (name, later) in past_the_cutoff() {
        let clock = FakeClock::new(script_crossing(later, 1));
        let resend = resend_with_ready_io(Reply::Collect, Gate::Open, &clock).await;
        assert_unknown(resend.outcome.unwrap_err());
        assert_same_bytes(&resend.second, &expected);
        assert_eq!(resend.wire.writes(), 1, "{name}");
        assert_eq!(resend.wire.flushes(), 0, "{name}: the flush was polled");
        assert_eq!(clock.calls(), 4, "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_flush_may_start_exactly_on_the_cutoff_and_not_after() {
    let (_, expected) = fixture_request();
    for (late, flushed) in [(Duration::ZERO, true), (Duration::from_nanos(1), false)] {
        let later = Reading::after(LAST_WRITE_START + late);
        let clock = FakeClock::new(script_crossing(later, 1));
        let reply = if flushed {
            Reply::Replay
        } else {
            Reply::Collect
        };
        let resend = resend_with_ready_io(reply, Gate::Open, &clock).await;
        assert_eq!(resend.wire.flushes(), usize::from(flushed));
        if flushed {
            assert!(resend.outcome.unwrap().replayed);
            assert_same_bytes(&resend.second, line(&expected));
        } else {
            assert_unknown(resend.outcome.unwrap_err());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn short_ready_writes_inside_the_budget_send_the_same_bytes() {
    // Each write is cut short and ready, every check passes: the offset carries
    // on from where the last write stopped, one check per write and one for the
    // flush, and the peer reads exactly the bytes of the first attempt.
    let (_, expected) = fixture_request();
    // Few writes each: tokio makes a task that polls many ready I/Os in a row
    // yield now and then, and every resumption is checked too, so a very small
    // chunk would add readings that depend on that bound, not on the frame.
    for chunk in [PREFIX, 300, expected.len() - 1, expected.len()] {
        let writes = expected.len().div_ceil(chunk);
        let early = Reading::after(Duration::from_secs(1));
        let clock = FakeClock::new(script_crossing(early, writes));
        let resend = resend_with_ready_io(Reply::Replay, Gate::Chunks(chunk), &clock).await;
        assert!(resend.outcome.unwrap().replayed, "chunk {chunk}");
        assert_same_bytes(&resend.first, line(&expected));
        assert_same_bytes(&resend.second, line(&expected));
        assert_eq!(resend.wire.writes(), writes, "chunk {chunk}");
        assert_eq!(resend.wire.flushes(), 1, "chunk {chunk}");
        assert_eq!(clock.calls(), 2 + 1 + writes, "chunk {chunk}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_write_of_zero_bytes_fails_the_send_before_any_flush() {
    // `write_all` fails a write that passes nothing; so must the loop that
    // replaced it, on either attempt, instead of polling it forever.
    let harness = Harness::new();
    let (frame, _) = fixture_request();
    let (stream, got) = peer_with(Reply::Collect, Gate::ZeroWrite);
    let wire = stream.faults.clone();
    let clock = FakeClock::new([Reading::after(Duration::ZERO)]);
    // A second dial would panic: a failed first write is not resent.
    let error = harness
        .invoke_clocked(frame, &mut VecDeque::from([stream]), &clock)
        .await
        .unwrap_err();
    assert_unknown(error);
    assert!(got.await.unwrap().unwrap().is_empty());
    assert_eq!((wire.writes(), wire.flushes()), (1, 0));

    let clock = FakeClock::new(script_crossing(Reading::after(Duration::ZERO), 0));
    let resend = resend_with_ready_io(Reply::Collect, Gate::ZeroWrite, &clock).await;
    assert_unknown(resend.outcome.unwrap_err());
    assert!(resend.second.is_empty());
    assert_eq!((resend.wire.writes(), resend.wire.flushes()), (1, 0));
}

#[tokio::test(start_paused = true)]
async fn short_ready_writes_of_the_first_attempt_read_no_clock() {
    // Only a resend is bounded. The first attempt's ready writes and flush are
    // not cut by the budget, so after its start no reading is taken, however far
    // the clocks have moved.
    let harness = Harness::new();
    let (frame, expected) = fixture_request();
    let (stream, got) = peer_with(Reply::Applied, Gate::Chunks(PREFIX));
    let wire = stream.faults.clone();
    let clock = FakeClock::new([Reading::after(Duration::ZERO)]);
    let outcome = harness
        .invoke_clocked(frame, &mut VecDeque::from([stream]), &clock)
        .await
        .unwrap();
    assert!(!outcome.replayed);
    assert_same_bytes(&got.await.unwrap().unwrap(), line(&expected));
    assert_eq!(wire.writes(), expected.len().div_ceil(PREFIX));
    assert_eq!(wire.flushes(), 1);
    assert_eq!(clock.calls(), 1);
}

// -- the public invocation futures can be spawned ----------------------------

fn assert_send<T: Send>(_: &T) {}

#[test]
fn the_clock_can_be_shared_between_threads() {
    fn assert_sync<T: Sync + ?Sized>() {}
    assert_sync::<dyn Clock>();
    assert_sync::<SystemClock>();
    assert_sync::<FakeClock>();
    assert_sync::<LiveClock>();
}

#[test]
fn the_public_invocation_futures_are_send() {
    // Compile-time: a future that is not `Send` cannot be spawned on the
    // multi-threaded runtime. Nothing here is polled.
    let config = ClientConfig {
        cwd: std::path::PathBuf::from("."),
        project_root: None,
        socket: None,
        test_socket_root: None,
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
        agent_context: false,
    };
    assert_send(&invoke(&config, keyed_request()));

    let harness = Harness::new();
    assert_send(&invoke_with_transport(
        &harness.project,
        &harness.caller,
        SessionMode::Normal,
        keyed_request(),
        async || Ok::<Wire, ClientError>(peer(Reply::Drop).0),
    ));
    let mut connections = VecDeque::new();
    assert_send(&harness.invoke_clocked(keyed_request(), &mut connections, &SystemClock));
}

// -- the task.assign entry ---------------------------------------------------

const ASSIGN_KEY: &str = "fixture-assign-key";

fn assignment(expected_revision: Option<u64>) -> assign::Assignment {
    assign::Assignment {
        id: RequestId(std::num::NonZeroU64::new(7).unwrap()),
        args: TaskAssignArgs {
            id: Id::new("tsk_fixture").unwrap(),
            agent_id: Id::new("agt_fixture").unwrap(),
        },
        key: RequestKey::new(ASSIGN_KEY).unwrap(),
        expected_revision: expected_revision.map(|value| Revision::new(value).unwrap()),
    }
}

impl Harness {
    async fn assign(
        &self,
        assignment: assign::Assignment,
        connections: &mut VecDeque<Wire>,
    ) -> Result<OkFrame3, ClientError> {
        assign::invoke_with_transport(
            &self.project,
            &self.caller,
            SessionMode::Normal,
            assignment,
            async || Ok(connections.pop_front().expect("unexpected dial")),
        )
        .await
    }
}

#[tokio::test]
async fn assign_sends_the_same_typed_request_key_and_revision_on_both_attempts() {
    let harness = Harness::new();
    // Written out here, so the expectation does not come from the code under test.
    for (revision, wire) in [
        (
            Some(12),
            r#"{"id":7,"key":"fixture-assign-key","req":{"op":"task.assign","args":{"id":"tsk_fixture","agent_id":"agt_fixture","expected_revision":12}}}"#,
        ),
        (
            None,
            r#"{"id":7,"key":"fixture-assign-key","req":{"op":"task.assign","args":{"id":"tsk_fixture","agent_id":"agt_fixture"}}}"#,
        ),
    ] {
        let (first, sent) = peer(Reply::Drop);
        let (second, resent) = peer(Reply::Replay);
        let ok = harness
            .assign(assignment(revision), &mut VecDeque::from([first, second]))
            .await
            .unwrap();
        assert!(ok.replayed);
        let sent = sent.await.unwrap().unwrap();
        assert_eq!(sent, resent.await.unwrap().unwrap());
        assert_eq!(
            RequestFrame3::decode(&sent).unwrap(),
            RequestFrame3::parse(wire).unwrap()
        );
        // Omitted means absent from the arguments, not sent as null.
        assert_eq!(
            String::from_utf8(sent)
                .unwrap()
                .contains("expected_revision"),
            revision.is_some()
        );
    }
}

#[tokio::test]
async fn assign_returns_the_first_refusal_with_its_evidence_and_does_not_resend() {
    let harness = Harness::new();
    for (code, execution) in [
        (ErrorCode::StaleRevision, Execution::NotExecuted),
        (ErrorCode::Conflict, Execution::NotExecuted),
        (ErrorCode::NotPermitted, Execution::NotExecuted),
        (ErrorCode::Overloaded, Execution::Unknown),
        (ErrorCode::StorageUnavailable, Execution::Unknown),
        (ErrorCode::General, Execution::Completed),
    ] {
        let (stream, sent) = peer(Reply::Refusal(code, execution));
        // A second dial would panic: the queue holds one connection.
        let error = harness
            .assign(assignment(Some(12)), &mut VecDeque::from([stream]))
            .await
            .unwrap_err();
        let ClientError::Remote(body) = error else {
            panic!("{code:?}: {error:?}");
        };
        assert_eq!(body, ErrorBody::new(code, "fixture refusal", execution));
        assert!(sent.await.unwrap().is_some());
    }
}

#[tokio::test]
async fn assign_resends_once_and_only_an_application_settles_it() {
    let harness = Harness::new();
    for second in [
        Reply::Drop,
        Reply::Applied,
        Reply::Refusal(ErrorCode::StaleRevision, Execution::NotExecuted),
        Reply::Refusal(ErrorCode::Conflict, Execution::NotExecuted),
    ] {
        let fresh = matches!(second, Reply::Applied);
        let (first, sent) = peer(Reply::Drop);
        let (second, resent) = peer(second);
        let outcome = harness
            .assign(assignment(Some(12)), &mut VecDeque::from([first, second]))
            .await;
        // A fresh application inside the budget is the one answer that settles it.
        match outcome {
            Ok(ok) => assert!(fresh && !ok.replayed),
            Err(error) => {
                assert!(!fresh);
                assert_unknown(error);
            }
        }
        assert_eq!(sent.await.unwrap().unwrap(), resent.await.unwrap().unwrap());
    }
}

// The two replay frames differ only in the truncation flag.
const NULL_OUTCOMES: [(&str, u64, bool, bool); 3] = [
    (
        "{\"id\":7,\"ok\":null,\"commit_seq\":41,\"replayed\":false,\"result_truncated\":false}\n",
        41,
        false,
        false,
    ),
    (
        "{\"id\":7,\"ok\":null,\"commit_seq\":42,\"replayed\":true,\"result_truncated\":false}\n",
        42,
        true,
        false,
    ),
    (
        "{\"id\":7,\"ok\":null,\"commit_seq\":42,\"replayed\":true,\"result_truncated\":true}\n",
        42,
        true,
        true,
    ),
];

#[tokio::test]
async fn assign_null_outcomes_preserve_the_frame_and_distinguish_truncation() {
    let harness = Harness::new();
    for (line, commit_seq, replayed, truncated) in NULL_OUTCOMES {
        for lost_first in [false, true] {
            let mut connections = VecDeque::new();
            let lost = lost_first.then(|| {
                let (stream, sent) = peer(Reply::Drop);
                connections.push_back(stream);
                sent
            });
            let (stream, sent) = peer(Reply::Line(line));
            connections.push_back(stream);
            let ok = harness
                .assign(assignment(None), &mut connections)
                .await
                .unwrap_or_else(|err| panic!("{line}: {err}"));
            assert_eq!(
                (
                    ok.id.0.get(),
                    ok.commit_seq,
                    ok.replayed,
                    ok.result_truncated,
                    ok.ok.get()
                ),
                (7, commit_seq, replayed, truncated, "null"),
                "{line}, lost_first={lost_first}"
            );
            assert!(sent.await.unwrap().is_some());
            if let Some(lost) = lost {
                assert!(lost.await.unwrap().is_some());
            }
        }
    }
}

#[tokio::test]
async fn assign_treats_an_inconsistent_terminal_frame_as_unknown() {
    let harness = Harness::new();
    for line in [
        // A result that was not kept, on a frame that is not a replay.
        "{\"id\":7,\"ok\":null,\"commit_seq\":1,\"result_truncated\":true}\n",
        // Another request's answer.
        "{\"id\":8,\"ok\":null,\"commit_seq\":1}\n",
        // Two results.
        "{\"id\":7,\"ok\":1,\"ok\":2,\"commit_seq\":1}\n",
    ] {
        let (stream, sent) = peer(Reply::Line(line));
        let error = harness
            .assign(assignment(None), &mut VecDeque::from([stream]))
            .await
            .unwrap_err();
        assert_unknown(error);
        assert!(sent.await.unwrap().is_some());
    }
}

isolated_project_case!(
    assign_over_the_project_socket_reports_that_no_daemon_answers,
    isolated_assign_over_the_project_socket_reports_that_no_daemon_answers,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_assign_over_the_project_socket_reports_that_no_daemon_answers() {
    isolated_project::create_discovery_run();
    let harness = Harness::new();
    let root = harness._root.path().to_path_buf();
    std::fs::write(root.join(".orch-project"), "proj_assign_fixture\n")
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
    let error = assign::invoke(&config, assignment(None)).await.unwrap_err();
    assert!(matches!(error, ClientError::Connection(_)), "{error:?}");
    // Exit 3, a directory that is no project, is a connection failure too.
    assert_eq!(error.exit_code(), 7, "{error:?}");
}

// -- the task change entry ---------------------------------------------------

const CHANGE_KEY: &str = "fixture-change-key";
const CHANGES: usize = 8;

/// The eight changes, each with the request it must send. The wire text is written
/// out here, so the expectation does not come from the code under test. Creation
/// has no stored revision, so it never carries one.
fn task_changes(revision: Option<u64>) -> [(task_change::TaskChange, String); CHANGES] {
    use task_change::TaskChange;
    let expected_revision = revision.map(|value| Revision::new(value).unwrap());
    let tail = revision.map_or_else(String::new, |value| {
        format!(r#","expected_revision":{value}"#)
    });
    let wire = |op: &str, args: &str| {
        format!(r#"{{"id":7,"key":"{CHANGE_KEY}","req":{{"op":"{op}","args":{{{args}}}}}}}"#)
    };
    let id = || Id::new("tsk_fixture").unwrap();
    let id_only = |op: &str| wire(op, &format!(r#""id":"tsk_fixture"{tail}"#));
    [
        (
            TaskChange::Create(TaskCreateArgs {
                title: ShortText::new("fixture title").unwrap(),
                description: Some(Text::new("fixture description").unwrap()),
                priority: Some(2),
                assignee: Some(Id::new("agt_fixture").unwrap()),
                labels: Some(BoundedVec::new(vec![ShortText::new("one").unwrap()]).unwrap()),
                depends_on: Some(BoundedVec::new(vec![id()]).unwrap()),
                max_attempts: Some(3),
                workspace_mode: None,
                review_criteria: None,
                scope: Some(BoundedVec::new(vec![ShortText::new("src/**").unwrap()]).unwrap()),
                goal_id: Some(Id::new("goal_fixture").unwrap()),
                attachments: None,
            }),
            wire(
                "task.create",
                r#""title":"fixture title","description":"fixture description","priority":2,"assignee":"agt_fixture","labels":["one"],"depends_on":["tsk_fixture"],"max_attempts":3,"scope":["src/**"],"goal_id":"goal_fixture""#,
            ),
        ),
        (
            TaskChange::UpdateFields {
                args: TaskUpdateFieldsArgs {
                    id: id(),
                    title: Some(ShortText::new("fixture title").unwrap()),
                    description: Some(Text::new("fixture description").unwrap()),
                    priority: Some(1),
                    labels: Some(BoundedVec::new(vec![ShortText::new("two").unwrap()]).unwrap()),
                    attachments: None,
                },
                expected_revision,
            },
            wire(
                "task.update_fields",
                &format!(
                    r#""id":"tsk_fixture","title":"fixture title","description":"fixture description","priority":1,"labels":["two"]{tail}"#
                ),
            ),
        ),
        (
            TaskChange::Approve {
                args: TaskApproveArgs { id: id() },
                expected_revision,
            },
            id_only("task.approve"),
        ),
        (
            TaskChange::ReviewComplete {
                args: TaskReviewCompleteArgs { id: id() },
                expected_revision,
            },
            id_only("task.review_complete"),
        ),
        (
            TaskChange::Reject {
                args: TaskRejectArgs {
                    id: id(),
                    feedback: Some(Text::new("fixture feedback").unwrap()),
                },
                expected_revision,
            },
            wire(
                "task.reject",
                &format!(r#""id":"tsk_fixture","feedback":"fixture feedback"{tail}"#),
            ),
        ),
        (
            TaskChange::Retry {
                args: TaskRetryArgs { id: id() },
                expected_revision,
            },
            id_only("task.retry"),
        ),
        (
            TaskChange::Cancel {
                args: TaskCancelArgs { id: id() },
                expected_revision,
            },
            id_only("task.cancel"),
        ),
        (
            TaskChange::Delete {
                args: TaskDeleteArgs { id: id() },
                expected_revision,
            },
            id_only("task.delete"),
        ),
    ]
}

fn keyed(change: task_change::TaskChange) -> task_change::KeyedTaskChange {
    task_change::KeyedTaskChange {
        id: RequestId(std::num::NonZeroU64::new(7).unwrap()),
        change,
        key: RequestKey::new(CHANGE_KEY).unwrap(),
    }
}

impl Harness {
    async fn change(
        &self,
        change: task_change::TaskChange,
        connections: &mut VecDeque<Wire>,
    ) -> Result<OkFrame3, ClientError> {
        task_change::invoke_with_transport(
            &self.project,
            &self.caller,
            SessionMode::Normal,
            keyed(change),
            async || Ok(connections.pop_front().expect("unexpected dial")),
        )
        .await
    }
}

#[tokio::test]
async fn task_changes_send_the_same_typed_request_key_and_revision_on_both_attempts() {
    let harness = Harness::new();
    for revision in [Some(12), None] {
        for (change, wire) in task_changes(revision) {
            let (first, sent) = peer(Reply::Drop);
            let (second, resent) = peer(Reply::Replay);
            let ok = harness
                .change(change, &mut VecDeque::from([first, second]))
                .await
                .unwrap();
            assert!(ok.replayed, "{wire}");
            let sent = sent.await.unwrap().unwrap();
            assert_eq!(sent, resent.await.unwrap().unwrap());
            assert_eq!(
                RequestFrame3::decode(&sent).unwrap(),
                RequestFrame3::parse(&wire).unwrap()
            );
            // Omitted means absent from the arguments, not sent as null.
            assert_eq!(
                String::from_utf8(sent)
                    .unwrap()
                    .contains("expected_revision"),
                wire.contains("expected_revision")
            );
        }
    }
}

#[tokio::test]
async fn task_changes_return_the_first_refusal_with_its_evidence_and_do_not_resend() {
    let harness = Harness::new();
    for (code, execution) in [
        (ErrorCode::StaleRevision, Execution::NotExecuted),
        (ErrorCode::Conflict, Execution::NotExecuted),
        (ErrorCode::NotPermitted, Execution::NotExecuted),
        (ErrorCode::Overloaded, Execution::Unknown),
        (ErrorCode::StorageUnavailable, Execution::Unknown),
        (ErrorCode::General, Execution::Completed),
    ] {
        for (change, wire) in task_changes(Some(12)) {
            let (stream, sent) = peer(Reply::Refusal(code, execution));
            // A second dial would panic: the queue holds one connection.
            let error = harness
                .change(change, &mut VecDeque::from([stream]))
                .await
                .unwrap_err();
            let ClientError::Remote(body) = error else {
                panic!("{code:?} {wire}: {error:?}");
            };
            assert_eq!(body, ErrorBody::new(code, "fixture refusal", execution));
            assert!(sent.await.unwrap().is_some());
        }
    }
}

#[tokio::test]
async fn task_changes_resend_once_and_only_an_application_settles_them() {
    let harness = Harness::new();
    for second in [
        || Reply::Drop,
        || Reply::Applied,
        || Reply::Refusal(ErrorCode::StaleRevision, Execution::NotExecuted),
        || Reply::Refusal(ErrorCode::Conflict, Execution::NotExecuted),
    ] {
        for (change, wire) in task_changes(Some(12)) {
            let second = second();
            let fresh = matches!(second, Reply::Applied);
            let (first, sent) = peer(Reply::Drop);
            let (second, resent) = peer(second);
            // A third dial would panic.
            let outcome = harness
                .change(change, &mut VecDeque::from([first, second]))
                .await;
            // A fresh application inside the budget is the one answer that settles it.
            match outcome {
                Ok(ok) => assert!(fresh && !ok.replayed, "{wire}"),
                Err(error) => {
                    assert!(!fresh, "{wire}");
                    assert_unknown(error);
                }
            }
            assert_eq!(sent.await.unwrap().unwrap(), resent.await.unwrap().unwrap());
        }
    }
}

#[tokio::test]
async fn task_changes_null_outcomes_preserve_the_frame_and_distinguish_truncation() {
    let harness = Harness::new();
    for (line, commit_seq, replayed, truncated) in NULL_OUTCOMES {
        for lost_first in [false, true] {
            for (change, wire) in task_changes(None) {
                let mut connections = VecDeque::new();
                let lost = lost_first.then(|| {
                    let (stream, sent) = peer(Reply::Drop);
                    connections.push_back(stream);
                    sent
                });
                let (stream, sent) = peer(Reply::Line(line));
                connections.push_back(stream);
                let ok = harness
                    .change(change, &mut connections)
                    .await
                    .unwrap_or_else(|err| panic!("{wire}: {line}: {err}"));
                assert_eq!(
                    (
                        ok.id.0.get(),
                        ok.commit_seq,
                        ok.replayed,
                        ok.result_truncated,
                        ok.ok.get()
                    ),
                    (7, commit_seq, replayed, truncated, "null"),
                    "{wire}: {line}, lost_first={lost_first}"
                );
                assert!(sent.await.unwrap().is_some());
                if let Some(lost) = lost {
                    assert!(lost.await.unwrap().is_some());
                }
            }
        }
    }
}

#[tokio::test]
async fn task_changes_treat_an_inconsistent_terminal_frame_as_unknown() {
    let harness = Harness::new();
    for line in [
        // A result that was not kept, on a frame that is not a replay.
        "{\"id\":7,\"ok\":null,\"commit_seq\":1,\"result_truncated\":true}\n",
        // Another request's answer.
        "{\"id\":8,\"ok\":null,\"commit_seq\":1}\n",
        // Two results.
        "{\"id\":7,\"ok\":1,\"ok\":2,\"commit_seq\":1}\n",
    ] {
        for (change, _) in task_changes(None) {
            let (stream, sent) = peer(Reply::Line(line));
            let error = harness
                .change(change, &mut VecDeque::from([stream]))
                .await
                .unwrap_err();
            assert_unknown(error);
            assert!(sent.await.unwrap().is_some());
        }
    }
}

/// A client of the harness's project whose socket no daemon listens on.
fn without_a_daemon(harness: &Harness) -> ClientConfig {
    let root = harness._root.path().to_path_buf();
    ClientConfig {
        cwd: root.clone(),
        project_root: Some(root.clone()),
        socket: Some(root.join("absent.sock")),
        test_socket_root: None,
        caller: harness.caller.clone(),
        mode: SessionMode::Normal,
        agent_context: false,
    }
}

isolated_project_case!(
    task_changes_over_the_project_socket_report_that_no_daemon_answers,
    isolated_task_changes_over_the_project_socket_report_that_no_daemon_answers,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_task_changes_over_the_project_socket_report_that_no_daemon_answers() {
    isolated_project::create_discovery_run();
    let harness = Harness::new();
    std::fs::write(
        harness._root.path().join(".orch-project"),
        "proj_task_change_fixture\n",
    )
    .expect("write the invented project pointer");
    let config = without_a_daemon(&harness);
    for (change, wire) in task_changes(Some(12)) {
        let error = task_change::invoke(&config, keyed(change))
            .await
            .unwrap_err();
        assert!(
            matches!(error, ClientError::Connection(_)),
            "{wire}: {error:?}"
        );
        assert_eq!(error.exit_code(), 7, "{wire}: {error:?}");
    }
}

#[test]
fn the_task_change_futures_are_send() {
    // Compile-time, as for the parent's entries. Nothing here is polled.
    let harness = Harness::new();
    let config = without_a_daemon(&harness);
    for (change, _) in task_changes(None) {
        assert_send(&task_change::invoke(&config, keyed(change)));
    }
    for (change, _) in task_changes(None) {
        assert_send(&task_change::invoke_with_transport(
            &harness.project,
            &harness.caller,
            SessionMode::Normal,
            keyed(change),
            async || Ok::<Wire, ClientError>(peer(Reply::Drop).0),
        ));
    }
}
