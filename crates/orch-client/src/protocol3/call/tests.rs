use crate::agent_change::isolated_project::{self, isolated_project_case};

use super::*;
use crate::NoDaemon;
use crate::call::hex_sha256;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_domain::OrchestratorEvent;
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{
    Event, EventBody, EventFrame, MAX_FRAME_BYTES, Part, PartFrame, PartKind, ResyncReason,
    WRITE_TIMEOUT, limits,
};
use orch_proto::handshake::{
    Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, STOP_COMPLETION_TIMEOUT,
    SessionMode, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::ops::{Request, args};
use orch_proto::v3::{
    PROTOCOL,
    key::RequestKey,
    page::{Cursor, PageArgs, Sort},
    request::RequestFrame3,
    response::{ErrFrame3, OkFrame3},
    revision::Revision,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::future::Future;
use std::future::poll_fn;
use std::os::unix::fs::DirBuilderExt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, BufReader, DuplexStream, ReadBuf, ReadHalf, WriteHalf};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Sleep};

type ServerRead = FrameReader<BufReader<ReadHalf<DuplexStream>>>;
type ServerWrite = WriteHalf<DuplexStream>;

fn fixture_project() -> (tempfile::TempDir, Project) {
    let dir = tempfile::tempdir().expect("create private temp dir");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("create private .orchestry dir");
    let project = Project::discover(dir.path(), None).expect("discover temp project");
    (dir, project)
}

fn fixture_caller() -> Caller {
    Caller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    }
}

fn welcome_v3(hello: &HelloFrame) -> Welcome {
    Welcome {
        protocol: PROTOCOL,
        binary: BoundedString::new(orch_proto::BINARY_VERSION).expect("binary version fits"),
        project_id: hello.hello.project_id,
        project_root: hello.hello.project_root.clone(),
        instance: Id::new("fixture-v3-instance").expect("valid instance id"),
        pid: 42,
        compatible: true,
        stop_state: None,
    }
}

async fn session<F, Fut>(script: F) -> (tempfile::TempDir, Session, JoinHandle<()>)
where
    F: FnOnce(ServerRead, ServerWrite) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    session_with_capacity(4 * 1024 * 1024, script).await
}

async fn session_with_capacity<F, Fut>(
    capacity: usize,
    script: F,
) -> (tempfile::TempDir, Session, JoinHandle<()>)
where
    F: FnOnce(ServerRead, ServerWrite) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    session_over(capacity, |client| client, script).await
}

/// [`session`] with the client end of the transport passed through `wrap`.
async fn session_over<T, F, Fut>(
    capacity: usize,
    wrap: impl FnOnce(DuplexStream) -> T,
    script: F,
) -> (tempfile::TempDir, Session, JoinHandle<()>)
where
    T: Transport + 'static,
    F: FnOnce(ServerRead, ServerWrite) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (dir, project) = fixture_project();
    let (client, server) = tokio::io::duplex(capacity);
    let client = wrap(client);
    let task = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(server);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello: HelloFrame = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello frame present");
        assert_eq!(hello.hello.protocol, PROTOCOL);
        assert_eq!(hello.hello.binary.as_str(), orch_proto::BINARY_VERSION);
        write_frame(
            &mut write,
            &HandshakeReply::welcome(welcome_v3(&hello)),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write welcome");
        script(read, write).await;
    });
    let client = Session::from_stream(project, client, fixture_caller(), SessionMode::Normal)
        .await
        .expect("open v3 session");
    (dir, client, task)
}

async fn recv_v3(read: &mut ServerRead) -> RequestFrame3 {
    let line = read
        .read_line(MAX_FRAME_BYTES)
        .await
        .expect("read request line")
        .expect("request frame present");
    RequestFrame3::decode(&line).expect("decode v3 request frame")
}

async fn send<T: Serialize>(write: &mut ServerWrite, frame: &T) {
    write_frame(write, frame, MAX_FRAME_BYTES)
        .await
        .expect("write frame");
}

async fn send_line(write: &mut ServerWrite, value: &Value) {
    let mut bytes = serde_json::to_vec(value).expect("serialize JSON line");
    bytes.push(b'\n');
    write.write_all(&bytes).await.expect("write raw line");
    write.flush().await.expect("flush raw line");
}

fn ok_applied<T: Serialize>(id: RequestId, value: &T, commit_seq: u64) -> OkFrame3 {
    OkFrame3::applied(
        id,
        serde_json::value::to_raw_value(value).expect("serialize ok body"),
        commit_seq,
    )
}

fn ok_replay<T: Serialize>(id: RequestId, value: &T, commit_seq: u64) -> OkFrame3 {
    OkFrame3::replay(
        id,
        serde_json::value::to_raw_value(value).expect("serialize replay body"),
        commit_seq,
    )
}

fn part<T: Serialize>(id: RequestId, n: u64, kind: PartKind, data: &T) -> PartFrame {
    PartFrame {
        id,
        part: Part {
            n,
            kind,
            data: serde_json::value::to_raw_value(data).expect("serialize part data"),
        },
    }
}

fn event_push(seq: u64) -> EventFrame {
    EventFrame {
        ev: Event {
            subscription: 1,
            instance: Id::new("fixture-v3-instance").expect("valid instance id"),
            seq,
            body: EventBody::Resync {
                reason: ResyncReason::Lagged,
            },
        },
    }
}

fn assigned(task: &str) -> OrchestratorEvent {
    OrchestratorEvent::TaskAssigned {
        task_id: task.into(),
        agent_id: "agt_fixture".into(),
    }
}

fn task_get(id: &str) -> CallRequest {
    CallRequest::from(Request::TaskGet(args::TaskGetArgs {
        id: Id::new(id).expect("valid task id"),
    }))
}

fn assert_unknown(error: &ClientError) {
    assert!(
        matches!(
            error,
            ClientError::Connection(NoDaemon::NoDaemon {
                detail: NoDaemonDetail::RequestOutcomeUnknown,
                ..
            })
        ),
        "expected RequestOutcomeUnknown, got {error:?}"
    );
    assert_eq!(error.exit_code(), 7);
}

async fn assert_lane_poisoned(session: &mut Session) {
    let error = session
        .call(task_get("tsk_after_poison"))
        .await
        .expect_err("poisoned lane must refuse follow-up");
    assert_unknown(&error);
}

fn chunk_part(id: RequestId, n: u64, chunk: &[u8]) -> Value {
    json!({
        "id": id.0.get(),
        "part": {
            "n": n,
            "kind": "result_chunk",
            "data": STANDARD.encode(chunk),
        }
    })
}

fn streamed_summary(id: RequestId, raw: &[u8], commit_seq: u64) -> Value {
    json!({
        "id": id.0.get(),
        "commit_seq": commit_seq,
        "ok": {
            "streamed": true,
            "encoding": "json_utf8",
            "bytes": raw.len(),
            "sha256": hex_sha256(raw),
        }
    })
}

// -- version mismatch and handshake (R50) ------------------------------------

#[test]
fn active_local_protocol_stays_v2_while_v3_codec_is_inactive() {
    assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
    assert_eq!(PROTOCOL, 3);
}

#[tokio::test]
async fn handshake_rejects_protocol_2_future_protocol_and_binary_skew_without_sending_requests() {
    for (protocol, binary) in [
        (orch_proto::LOCAL_PROTOCOL, orch_proto::BINARY_VERSION),
        (PROTOCOL + 1, orch_proto::BINARY_VERSION),
        (PROTOCOL, "0.0.0-fixture-skew"),
    ] {
        let (_dir, project) = fixture_project();
        let (client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(server);
            let mut read = FrameReader::new(BufReader::new(read));
            let hello: HelloFrame = read
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("read hello")
                .expect("hello frame present");
            assert_eq!(hello.hello.protocol, PROTOCOL);
            let mut reply = welcome_v3(&hello);
            reply.protocol = protocol;
            reply.binary = BoundedString::new(binary).expect("valid fixture binary");
            write_frame(
                &mut write,
                &HandshakeReply::welcome(reply),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write skewed welcome");
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none(),
                "no request frame may follow version skew"
            );
        });
        let error = Session::from_stream(project, client, fixture_caller(), SessionMode::Normal)
            .await
            .err()
            .expect("version skew must fail");
        assert_eq!(error.exit_code(), 7);
        match &error {
            ClientError::Connection(NoDaemon::VersionSkew { skew, .. }) => {
                assert_eq!(skew.client_protocol, PROTOCOL);
                assert_eq!(skew.daemon_protocol, protocol);
                assert_eq!(skew.daemon_binary, binary);
            }
            other => panic!("expected VersionSkew, got {other:?}"),
        }
        assert!(
            error
                .to_string()
                .contains("orch daemon stop, then orch daemon start"),
            "{error}"
        );
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn handshake_rejects_wrong_project_and_incompatible_or_stopping_welcome() {
    #[derive(Clone, Copy)]
    enum BadWelcome {
        WrongProject,
        Incompatible,
        Stopping,
    }
    for case in [
        BadWelcome::WrongProject,
        BadWelcome::Incompatible,
        BadWelcome::Stopping,
    ] {
        let (_dir, project) = fixture_project();
        let (client, server) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(server);
            let mut read = FrameReader::new(BufReader::new(read));
            let hello: HelloFrame = read
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("read hello")
                .expect("hello frame present");
            let mut reply = welcome_v3(&hello);
            match case {
                BadWelcome::WrongProject => reply.project_id.ino ^= 1,
                BadWelcome::Incompatible => reply.compatible = false,
                BadWelcome::Stopping => reply.stop_state = Some(handshake::StopState::Accepted),
            }
            write_frame(
                &mut write,
                &HandshakeReply::welcome(reply),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write bad welcome");
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none(),
                "no request frame may follow rejected handshake"
            );
        });
        let error = Session::from_stream(project, client, fixture_caller(), SessionMode::Normal)
            .await
            .err()
            .expect("rejected handshake must fail");
        assert_eq!(error.exit_code(), 7);
        match case {
            BadWelcome::WrongProject => assert!(error.to_string().contains("wrong_project")),
            BadWelcome::Incompatible | BadWelcome::Stopping => {
                assert!(error.to_string().contains("handshake failed"), "{error}");
            }
        }
        task.await.expect("server task finishes cleanly");
    }
}

// -- request id correlation, paging (R49) and validation ---------------------

#[tokio::test]
async fn sequential_calls_assign_monotonic_ids_carry_r49_paging_and_skip_event_pushes() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        // 1: paged task.list with cursor, sort and with_count (R49)
        let first = recv_v3(&mut read).await;
        assert_eq!(first.id.0.get(), 1);
        assert_eq!(first.req.name(), "task.list");
        assert_eq!(first.key, None);
        let page = first.page.expect("paged request carries page args");
        assert_eq!(page.limit, 25);
        assert_eq!(page.sort, Sort::Id);
        assert!(page.with_count);
        assert_eq!(
            page.cursor.as_ref().map(Cursor::as_str),
            Some("cursor-fixture-1")
        );
        // Unsolicited push before the terminal ok must be skipped.
        send(&mut write, &event_push(1)).await;
        send(
            &mut write,
            &ok_applied(
                first.id,
                &json!({"items": [], "next_cursor": null, "total": 0}),
                11,
            ),
        )
        .await;

        // 2: keyed mutation with expected_revision (R45/R48)
        let second = recv_v3(&mut read).await;
        assert_eq!(second.id.0.get(), 2);
        assert_eq!(second.req.name(), "task.delete");
        assert_eq!(
            second.key.as_ref().map(RequestKey::as_str),
            Some("fixture-session-key")
        );
        assert_eq!(second.expected_revision, Revision::new(5));
        send(&mut write, &ok_replay(second.id, &Value::Null, 12)).await;

        // 3: truncated replay with ok=null (R47)
        let third = recv_v3(&mut read).await;
        assert_eq!(third.id.0.get(), 3);
        send(&mut write, &OkFrame3::replay_without_result(third.id, 13)).await;
    })
    .await;

    assert_eq!(client.welcome().protocol, PROTOCOL);
    assert_eq!(client.last_commit_seq(), None);
    assert!(
        client
            .project()
            .root
            .ends_with(_dir.path().file_name().expect("temp dir name"))
    );

    let page_req = CallRequest {
        req: Request::TaskList(args::TaskListArgs {
            status: None,
            goal_id: None,
        }),
        key: Some(RequestKey::new("ignored-on-read-key").expect("valid key")),
        expected_revision: None,
        page: Some(
            PageArgs::check(
                "task.list",
                Some(25),
                Some(Cursor::new("cursor-fixture-1").expect("valid cursor")),
                Some(Sort::Id),
                true,
            )
            .expect("valid page args"),
        ),
        agent_limit: Default::default(),
    };
    let call1 = client.begin(page_req).await.expect("begin call 1");
    assert_eq!(call1.id().0.get(), 1);
    let ok1 = call1.finish().await.expect("finish call 1");
    assert_eq!(ok1.commit_seq, 11);
    assert_eq!(client.last_commit_seq(), Some(11));

    let delete_req = CallRequest {
        req: Request::TaskDelete(args::TaskDeleteArgs {
            id: Id::new("tsk_fixture").expect("valid id"),
        }),
        key: Some(RequestKey::new("fixture-session-key").expect("valid key")),
        expected_revision: Revision::new(5),
        page: None,
        agent_limit: Default::default(),
    };
    let ok2 = client
        .call(delete_req.clone())
        .await
        .expect("call 2 replay");
    assert!(ok2.replayed);
    assert!(!ok2.result_truncated);
    assert_eq!(client.last_commit_seq(), Some(12));

    let ok3 = client
        .call(delete_req)
        .await
        .expect("call 3 truncated replay");
    assert!(ok3.replayed);
    assert!(ok3.result_truncated);
    assert_eq!(ok3.ok.get(), "null");
    assert_eq!(client.last_commit_seq(), Some(13));
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn invalid_or_non_call_requests_are_refused_without_consuming_ids_or_poisoning_lane() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let req = recv_v3(&mut read).await;
        assert_eq!(
            req.id.0.get(),
            1,
            "refused requests must not consume request ids"
        );
        assert_eq!(req.req.name(), "task.get");
        send(&mut write, &ok_applied(req.id, &json!({"id": "tsk_1"}), 1)).await;
    })
    .await;

    let bad_requests = [
        CallRequest::new(Request::RequestCancel(args::RequestCancelArgs {
            id: RequestId(NonZeroU64::MIN),
        })),
        CallRequest::new(Request::Subscribe(args::SubscribeArgs {
            stores: orch_proto::bounded::BoundedVec::new(vec![orch_proto::frame::Store::Tasks])
                .expect("valid stores"),
            filter: None,
            bus: false,
        })),
        CallRequest::new(Request::Unsubscribe(args::UnsubscribeArgs {
            subscription: 1,
        })),
        CallRequest::new(Request::TransferBegin(args::TransferBeginArgs {
            purpose: args::TransferPurpose::Text,
            total_bytes: 1,
        })),
        // expected_revision on an operation that does not accept one
        CallRequest {
            req: Request::TaskGet(args::TaskGetArgs {
                id: Id::new("tsk_1").expect("valid id"),
            }),
            key: None,
            expected_revision: Revision::new(1),
            page: None,
            agent_limit: Default::default(),
        },
        // page on a non-paged operation
        CallRequest {
            req: Request::TaskGet(args::TaskGetArgs {
                id: Id::new("tsk_1").expect("valid id"),
            }),
            key: None,
            expected_revision: None,
            page: Some(PageArgs::check("task.list", Some(10), None, None, false).expect("page")),
            agent_limit: Default::default(),
        },
        // run.list sorted by attempt without task_id
        CallRequest {
            req: Request::RunList(args::RunListArgs {
                task_id: None,
                agent_id: None,
                since_ms: None,
                limit: None,
            }),
            key: None,
            expected_revision: None,
            page: Some(
                PageArgs::check("run.list", Some(10), None, Some(Sort::Attempt), false)
                    .expect("page"),
            ),
            agent_limit: Default::default(),
        },
    ];
    for bad in bad_requests {
        let error = client
            .begin(bad)
            .await
            .err()
            .expect("invalid call request must be refused");
        assert!(matches!(error, ClientError::InvalidArguments(_)), "{error}");
        assert_eq!(error.exit_code(), 2);
    }

    let ok = client
        .call(task_get("tsk_1"))
        .await
        .expect("healthy lane still serves request id 1");
    assert_eq!(ok.id.0.get(), 1);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn mismatched_ok_err_or_part_id_poisons_lane_and_writes_no_further_frames() {
    for reply in [
        json!({"id": 99, "ok": null, "commit_seq": 1}),
        json!({"id": 99, "err": ErrorBody::new(ErrorCode::NotFound, "wrong id", Execution::NotExecuted)}),
        json!({"id": 99, "part": {"n": 0, "kind": "result_chunk", "data": STANDARD.encode(b"{}")}}),
    ] {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let req = recv_v3(&mut read).await;
            assert_eq!(req.id.0.get(), 1);
            send_line(&mut write, &reply).await;
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none(),
                "no request may follow poisoned lane"
            );
        })
        .await;

        let error = client
            .call(task_get("tsk_1"))
            .await
            .expect_err("wrong id must fail");
        assert_unknown(&error);
        assert_eq!(client.last_commit_seq(), None);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn request_id_exhaustion_fails_closed_without_writing() {
    let (_dir, mut client, task) = session(|mut read, _write| async move {
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for eof")
                .is_none()
        );
    })
    .await;
    client.next_id = 0;
    let error = client
        .call(task_get("tsk_1"))
        .await
        .expect_err("exhausted id space must fail");
    assert_unknown(&error);
    drop(client);
    task.await.expect("server task finishes cleanly");
}

// -- parts ordering and R97 streamed read reassembly -------------------------

#[tokio::test]
async fn streamed_large_read_reassembles_chunks_byte_for_byte_and_frees_lane() {
    let payload = json!({
        "id": "tsk_large",
        "description": "é\"\\\n\u{1}".repeat(120_000),
        "revision": 9,
    });
    let raw = serde_json::to_vec(&payload).expect("serialize large payload");
    assert!(raw.len() > MAX_FRAME_BYTES);
    let expected = raw.clone();

    let (_dir, mut client, task) = session(move |mut read, mut write| async move {
        let req1 = recv_v3(&mut read).await;
        assert_eq!(req1.id.0.get(), 1);
        for (n, chunk) in (0u64..).zip(raw.chunks(limits::MAX_CHUNK_BYTES)) {
            if n == 1 {
                // Unsolicited push between chunks is skipped without affecting order.
                send(&mut write, &event_push(1)).await;
            }
            send_line(&mut write, &chunk_part(req1.id, n, chunk)).await;
        }
        send_line(&mut write, &streamed_summary(req1.id, &raw, 55)).await;

        // Follow-up request proves the lane is free after reassembly.
        let req2 = recv_v3(&mut read).await;
        assert_eq!(req2.id.0.get(), 2);
        send(&mut write, &ok_applied(req2.id, &json!({"ok": true}), 56)).await;
    })
    .await;

    let ok1 = client
        .call(task_get("tsk_large"))
        .await
        .expect("reassemble large read");
    assert_eq!(ok1.ok.get().as_bytes(), expected.as_slice());
    assert_eq!(ok1.commit_seq, 55);
    assert_eq!(client.last_commit_seq(), Some(55));

    let ok2 = client
        .call(task_get("tsk_next"))
        .await
        .expect("follow-up on freed lane");
    assert_eq!(ok2.commit_seq, 56);
    assert_eq!(client.last_commit_seq(), Some(56));
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn malformed_out_of_order_or_inconsistent_read_chunks_poison_lane() {
    let raw = br#"{"description":"chunk-ordered-payload"}"#;
    let part0 = chunk_part(RequestId(NonZeroU64::MIN), 0, &raw[..16]);
    let part1 = chunk_part(RequestId(NonZeroU64::MIN), 1, &raw[16..]);
    let summary = streamed_summary(RequestId(NonZeroU64::MIN), raw, 42);
    let oversized_chunk = vec![b'a'; limits::MAX_CHUNK_BYTES + 1];
    let too_deep = [vec![b'['; 65], vec![b']'; 65]].concat();

    let cases: Vec<(&str, Vec<Value>)> = vec![
        (
            "first part numbered 1",
            vec![
                chunk_part(RequestId(NonZeroU64::MIN), 1, raw),
                summary.clone(),
            ],
        ),
        (
            "gap in chunk sequence",
            vec![
                part0.clone(),
                chunk_part(RequestId(NonZeroU64::MIN), 2, &raw[16..]),
                summary.clone(),
            ],
        ),
        (
            "duplicate chunk number",
            vec![part0.clone(), part0.clone(), summary.clone()],
        ),
        (
            "swapped chunks",
            vec![part1.clone(), part0.clone(), summary.clone()],
        ),
        (
            "event part on ordinary read",
            vec![
                json!({"id": 1, "part": {"n": 0, "kind": "event", "data": assigned("tsk_1")}}),
                summary.clone(),
            ],
        ),
        (
            "empty chunk",
            vec![
                chunk_part(RequestId(NonZeroU64::MIN), 0, b""),
                streamed_summary(RequestId(NonZeroU64::MIN), b"", 42),
            ],
        ),
        (
            "chunk over MAX_CHUNK_BYTES",
            vec![
                chunk_part(RequestId(NonZeroU64::MIN), 0, &oversized_chunk),
                streamed_summary(RequestId(NonZeroU64::MIN), &oversized_chunk, 42),
            ],
        ),
        (
            "invalid base64",
            vec![
                json!({"id": 1, "part": {"n": 0, "kind": "result_chunk", "data": "****"}}),
                summary.clone(),
            ],
        ),
        (
            "wrong digest",
            vec![
                part0.clone(),
                part1.clone(),
                json!({
                    "id": 1,
                    "commit_seq": 42,
                    "ok": {
                        "streamed": true,
                        "encoding": "json_utf8",
                        "bytes": raw.len(),
                        "sha256": hex_sha256(b"other"),
                    }
                }),
            ],
        ),
        (
            "wrong length",
            vec![
                part0.clone(),
                part1.clone(),
                json!({
                    "id": 1,
                    "commit_seq": 42,
                    "ok": {
                        "streamed": true,
                        "encoding": "json_utf8",
                        "bytes": raw.len() - 1,
                        "sha256": hex_sha256(raw),
                    }
                }),
            ],
        ),
        (
            "positional array summary",
            vec![
                part0.clone(),
                part1.clone(),
                json!({
                    "id": 1,
                    "commit_seq": 42,
                    "ok": [true, "json_utf8", raw.len(), hex_sha256(raw)],
                }),
            ],
        ),
        ("summary with no preceding parts", vec![summary.clone()]),
        (
            "inline ok after chunks",
            vec![part0.clone(), json!({"id": 1, "commit_seq": 42, "ok": {}})],
        ),
        (
            "replayed flag on read",
            vec![
                part0.clone(),
                part1.clone(),
                json!({
                    "id": 1,
                    "commit_seq": 42,
                    "replayed": true,
                    "ok": {
                        "streamed": true,
                        "encoding": "json_utf8",
                        "bytes": raw.len(),
                        "sha256": hex_sha256(raw),
                    }
                }),
            ],
        ),
        ("eof before terminal", vec![part0.clone()]),
        (
            "reassembled JSON nested past MAX_DEPTH",
            vec![
                chunk_part(RequestId(NonZeroU64::MIN), 0, &too_deep),
                streamed_summary(RequestId(NonZeroU64::MIN), &too_deep, 42),
            ],
        ),
        (
            "positional array part envelope",
            vec![
                json!({"id": 1, "part": [0, "result_chunk", STANDARD.encode(raw)]}),
                summary,
            ],
        ),
    ];

    for (label, script_lines) in cases {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let _req = recv_v3(&mut read).await;
            for line in script_lines {
                let mut bytes = serde_json::to_vec(&line).expect("serialize script line");
                bytes.push(b'\n');
                if write.write_all(&bytes).await.is_err() {
                    return;
                }
            }
            let _ = write.shutdown().await;
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none(),
                "{label}: poisoned lane must not write again"
            );
        })
        .await;

        let error = client
            .call(task_get("tsk_bad_stream"))
            .await
            .expect_err(label);
        assert_unknown(&error);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn event_stream_orders_parts_allows_dropped_oversized_gap_and_rejects_backwards_or_repeats() {
    // Happy path: n=0, unsolicited push, n=2 (dropped oversized n=1), Log part n=3, terminal ok.
    for (op_name, req) in [
        (
            "dispatch.run_task",
            Request::DispatchRunTask(args::DispatchRunTaskArgs {
                task_id: Id::new("tsk_1").expect("valid id"),
            }),
        ),
        (
            "dispatch.tick",
            Request::DispatchTick(args::DispatchTickArgs {}),
        ),
    ] {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let req = recv_v3(&mut read).await;
            assert_eq!(req.req.name(), op_name);
            send(
                &mut write,
                &part(req.id, 0, PartKind::Event, &assigned("tsk_1")),
            )
            .await;
            send(&mut write, &event_push(1)).await;
            send(
                &mut write,
                &part(req.id, 2, PartKind::Event, &assigned("tsk_2")),
            )
            .await;
            send(&mut write, &part(req.id, 3, PartKind::Log, &"ignored")).await;
            send(
                &mut write,
                &ok_applied(req.id, &json!({"finished": true}), 7),
            )
            .await;
        })
        .await;

        let mut call = client
            .begin(CallRequest::new(req))
            .await
            .expect("begin streaming op");
        let mut events = Vec::new();
        let done = loop {
            match call.next().await.expect("read next progress") {
                Progress::Event(ev) => events.push(*ev),
                Progress::Done(ok) => break ok,
            }
        };
        assert_eq!(events, vec![assigned("tsk_1"), assigned("tsk_2")]);
        assert_eq!(done.commit_seq, 7);
        assert_eq!(
            call.next()
                .await
                .expect_err("finished call must not read again")
                .exit_code(),
            2
        );
        task.await.expect("server task finishes cleanly");
    }

    // Ordering violations on EventStream: duplicate n, backwards n, u64::MAX repeat,
    // and a result chunk that does not number after the last event.
    for (label, first_n, second) in [
        (
            "duplicate n",
            1u64,
            part(
                RequestId(NonZeroU64::MIN),
                1,
                PartKind::Event,
                &assigned("t"),
            ),
        ),
        (
            "backwards n",
            2u64,
            part(
                RequestId(NonZeroU64::MIN),
                1,
                PartKind::Event,
                &assigned("t"),
            ),
        ),
        (
            "u64::MAX repeat",
            u64::MAX,
            part(
                RequestId(NonZeroU64::MIN),
                u64::MAX,
                PartKind::Event,
                &assigned("t"),
            ),
        ),
        (
            "result_chunk reusing the event number",
            1u64,
            part(
                RequestId(NonZeroU64::MIN),
                1,
                PartKind::ResultChunk,
                &STANDARD.encode(b"{}"),
            ),
        ),
    ] {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let req = recv_v3(&mut read).await;
            send(
                &mut write,
                &part(req.id, first_n, PartKind::Event, &assigned("t")),
            )
            .await;
            send(&mut write, &second).await;
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none()
            );
        })
        .await;

        let mut call = client
            .begin(CallRequest::new(Request::LogsFollow(
                args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                },
            )))
            .await
            .expect("begin logs.follow");
        assert!(matches!(
            call.next().await.expect("first event"),
            Progress::Event(_)
        ));
        let error = call.next().await.expect_err(label);
        assert_unknown(&error);
        drop(call);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn changes_and_non_streaming_controls_reject_any_part_and_unkeyed_replays() {
    for part_kind in [PartKind::ResultChunk, PartKind::Event, PartKind::Log] {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let req = recv_v3(&mut read).await;
            let data: Value = match part_kind {
                PartKind::ResultChunk => json!(STANDARD.encode(b"{}")),
                PartKind::Event => serde_json::to_value(assigned("t")).expect("event json"),
                PartKind::Log => json!("line"),
            };
            send(&mut write, &part(req.id, 0, part_kind, &data)).await;
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none()
            );
        })
        .await;

        let error = client
            .call(CallRequest::new(Request::TaskDelete(
                args::TaskDeleteArgs {
                    id: Id::new("tsk_1").expect("valid id"),
                },
            )))
            .await
            .expect_err("change must reject parts");
        assert_unknown(&error);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }

    // E394 transfer-backed definition apply strips key and rejects replayed=true.
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let req = recv_v3(&mut read).await;
        assert_eq!(req.key, None, "E394 transfer apply must strip key");
        send(&mut write, &ok_replay(req.id, &Value::Null, 1)).await;
    })
    .await;

    let transfer_frame = RequestFrame3::parse(
        r#"{"id":1,"key":"fixture-stripped-key","req":{"op":"task.definition.apply","args":{"id":"tsk_1","definition":{"kind":"patch","input":{"format":"json","input_transfer":"fixture-transfer"}}}}}"#,
    )
    .expect("parse transfer apply");
    let error = client
        .call(CallRequest {
            req: transfer_frame.req,
            key: transfer_frame.key,
            expected_revision: None,
            page: None,
            agent_limit: Default::default(),
        })
        .await
        .expect_err("unkeyed replay must fail");
    assert_unknown(&error);
    assert_lane_poisoned(&mut client).await;
    drop(client);
    task.await.expect("server task finishes cleanly");
}

// -- terminal errors (R51) ---------------------------------------------------

#[tokio::test]
async fn terminal_errors_decode_all_v3_and_v2_codes_and_free_lane() {
    let cases = [
        (
            ErrorCode::StaleRevision,
            Execution::NotExecuted,
            1,
            Some("refresh and retry"),
        ),
        (ErrorCode::QuotaExceeded, Execution::NotExecuted, 1, None),
        (
            ErrorCode::StorageUnavailable,
            Execution::Unknown,
            1,
            Some("restart the daemon"),
        ),
        (
            ErrorCode::SnapshotExpired,
            Execution::NotExecuted,
            1,
            Some("run the read again"),
        ),
        (ErrorCode::NotPermitted, Execution::NotExecuted, 2, None),
        (
            ErrorCode::LockConflict,
            Execution::NotExecuted,
            4,
            Some("Use: orch status"),
        ),
        (ErrorCode::Overloaded, Execution::NotExecuted, 7, None),
    ];

    let (_dir, mut client, task) = session(move |mut read, mut write| async move {
        for (code, execution, exit_code, hint) in cases {
            let req = recv_v3(&mut read).await;
            let mut body = ErrorBody::new(code, "fixture \u{1b}[31m refusal", execution);
            body.exit_code = exit_code;
            if let Some(hint) = hint {
                body = body.with_hint(hint);
            }
            send(
                &mut write,
                &ErrFrame3 {
                    id: req.id,
                    err: body,
                },
            )
            .await;
        }
        // Final ok proves every terminal error freed the lane.
        let req = recv_v3(&mut read).await;
        assert_eq!(req.id.0.get(), (cases.len() + 1) as u64);
        send(&mut write, &ok_applied(req.id, &Value::Null, 99)).await;
    })
    .await;

    for (code, execution, expected_exit, expected_hint) in cases {
        let error = client
            .call(task_get("tsk_err"))
            .await
            .expect_err("remote error expected");
        let ClientError::Remote(body) = &error else {
            panic!("expected Remote error, got {error:?}");
        };
        assert_eq!(body.code, code);
        assert_eq!(body.execution, execution);
        assert_eq!(error.exit_code(), expected_exit);
        let rendered = error.render(false);
        assert!(
            !rendered.contains('\u{1b}'),
            "controls escaped: {rendered:?}"
        );
        if let Some(hint) = expected_hint {
            assert!(rendered.contains(hint), "{rendered}");
        }
    }

    let ok = client
        .call(task_get("tsk_after_errors"))
        .await
        .expect("lane free after terminal errors");
    assert_eq!(ok.commit_seq, 99);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn refusal_after_read_chunks_discards_chunks_and_frees_lane() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let req1 = recv_v3(&mut read).await;
        send_line(&mut write, &chunk_part(req1.id, 0, b"{\"partial\":")).await;
        send(
            &mut write,
            &ErrFrame3 {
                id: req1.id,
                err: ErrorBody::new(
                    ErrorCode::SnapshotExpired,
                    "snapshot expired mid-stream",
                    Execution::NotExecuted,
                ),
            },
        )
        .await;

        let req2 = recv_v3(&mut read).await;
        assert_eq!(req2.id.0.get(), 2);
        send(&mut write, &ok_applied(req2.id, &json!({"ok": 1}), 10)).await;
    })
    .await;

    let error = client
        .call(task_get("tsk_mid_refusal"))
        .await
        .expect_err("refusal after chunks");
    assert!(
        matches!(&error, ClientError::Remote(err) if err.code == ErrorCode::SnapshotExpired),
        "{error:?}"
    );
    let ok = client
        .call(task_get("tsk_next"))
        .await
        .expect("lane free after refusal");
    assert_eq!(ok.commit_seq, 10);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn malformed_or_ambiguous_terminal_frames_poison_lane() {
    let bad_lines: [&str; 6] = [
        // Positional array for ErrorBody
        "{\"id\":1,\"err\":[\"general\",\"m\",null,1,\"not_executed\"]}\n",
        // Both ok and err
        "{\"id\":1,\"ok\":null,\"commit_seq\":1,\"err\":{\"code\":\"general\",\"message\":\"m\",\"exit_code\":1,\"execution\":\"not_executed\"}}\n",
        // Unknown field on ok
        "{\"id\":1,\"ok\":null,\"commit_seq\":1,\"extra\":true}\n",
        // Duplicate ok field
        "{\"id\":1,\"ok\":1,\"ok\":2,\"commit_seq\":1}\n",
        // Inconsistent result_truncated without replayed
        "{\"id\":1,\"ok\":null,\"commit_seq\":1,\"result_truncated\":true}\n",
        // Top-level array
        "[1,null,1]\n",
    ];
    for raw_line in bad_lines {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let _req = recv_v3(&mut read).await;
            write
                .write_all(raw_line.as_bytes())
                .await
                .expect("write bad frame");
            write.flush().await.expect("flush bad frame");
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none()
            );
        })
        .await;

        let error = client.call(task_get("tsk_bad")).await.expect_err(raw_line);
        assert_unknown(&error);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

// -- cancellation and early drop ---------------------------------------------

#[tokio::test]
async fn cancel_sends_v3_request_cancel_handles_both_orders_and_frees_lane() {
    for (cancel_ack_first, terminal_is_err) in
        [(true, false), (false, false), (true, true), (false, true)]
    {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let follow = recv_v3(&mut read).await;
            assert_eq!(follow.id.0.get(), 1);
            assert_eq!(follow.req.name(), "logs.follow");
            send(
                &mut write,
                &part(follow.id, 0, PartKind::Event, &assigned("tsk_1")),
            )
            .await;

            let cancel = recv_v3(&mut read).await;
            assert_eq!(cancel.id.0.get(), 2);
            assert_eq!(cancel.key, None);
            assert_eq!(
                cancel.req,
                Request::RequestCancel(args::RequestCancelArgs { id: follow.id })
            );
            // In-flight event arriving before original terminal is drained.
            send(
                &mut write,
                &part(follow.id, 1, PartKind::Event, &assigned("tsk_2")),
            )
            .await;
            send(&mut write, &event_push(1)).await;

            async fn send_original(write: &mut ServerWrite, id: RequestId, terminal_is_err: bool) {
                if terminal_is_err {
                    send(
                        write,
                        &ErrFrame3 {
                            id,
                            err: ErrorBody::new(
                                ErrorCode::Conflict,
                                "observation cancelled",
                                Execution::NotExecuted,
                            ),
                        },
                    )
                    .await;
                } else {
                    send(write, &ok_applied(id, &Value::Null, 21)).await;
                }
            }
            if cancel_ack_first {
                send(&mut write, &ok_applied(cancel.id, &Value::Null, 20)).await;
                send_original(&mut write, follow.id, terminal_is_err).await;
            } else {
                send_original(&mut write, follow.id, terminal_is_err).await;
                send(&mut write, &ok_applied(cancel.id, &Value::Null, 20)).await;
            }

            let next = recv_v3(&mut read).await;
            assert_eq!(next.id.0.get(), 3);
            send(
                &mut write,
                &ok_applied(next.id, &json!({"id": "tsk_ok"}), 22),
            )
            .await;
        })
        .await;

        let mut logs = client
            .begin(CallRequest::new(Request::LogsFollow(
                args::LogsFollowArgs {
                    run_id: None,
                    task_id: Some(Id::new("tsk_1").expect("valid id")),
                    agent_id: None,
                },
            )))
            .await
            .expect("begin logs.follow");
        assert!(matches!(
            logs.next().await.expect("first event"),
            Progress::Event(_)
        ));
        let cancelled = logs.cancel().await;
        if terminal_is_err {
            let error = cancelled.expect_err("expected terminal error");
            assert!(
                matches!(
                    &error,
                    CancelError::OriginalRemote(err)
                        if err.code == ErrorCode::Conflict
                            && err.execution == Execution::NotExecuted
                ),
                "{error:?}"
            );
            assert_eq!(error.exit_code(), 1);
            assert_eq!(client.last_commit_seq(), None);
        } else {
            let ok = cancelled.expect("expected terminal ok");
            assert_eq!(ok.commit_seq, 21);
            assert_eq!(client.last_commit_seq(), Some(21));
        }

        let after = client
            .call(task_get("tsk_ok"))
            .await
            .expect("lane free after cancel");
        assert_eq!(after.commit_seq, 22);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn refused_cancel_returns_distinct_refusal_and_keeps_lane_poisoned() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let _follow = recv_v3(&mut read).await;
        let cancel = recv_v3(&mut read).await;
        send(
            &mut write,
            &ErrFrame3 {
                id: cancel.id,
                err: ErrorBody::new(ErrorCode::Overloaded, "busy", Execution::NotExecuted),
            },
        )
        .await;
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for eof")
                .is_none()
        );
    })
    .await;

    let logs = client
        .begin(CallRequest::new(Request::LogsFollow(
            args::LogsFollowArgs {
                run_id: None,
                task_id: None,
                agent_id: None,
            },
        )))
        .await
        .expect("begin logs.follow");
    let error = logs.cancel().await.expect_err("cancel refusal");
    assert!(
        matches!(
            &error,
            CancelError::CancelRefused {
                refusal,
                original: OriginalOutcome::Unknown,
            } if refusal.code == ErrorCode::Overloaded
                && refusal.execution == Execution::NotExecuted
        ),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 7);
    assert_lane_poisoned(&mut client).await;
    drop(client);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn protocol_violation_during_cancel_keeps_lane_poisoned() {
    #[derive(Clone, Copy)]
    enum CancelFault {
        PartAfterOriginalTerminal,
        NonNullCancelAck,
        ReplayedCancelAck,
        DuplicateCancelAck,
        CancelRefusalAfterCancelAck,
    }
    for fault in [
        CancelFault::PartAfterOriginalTerminal,
        CancelFault::NonNullCancelAck,
        CancelFault::ReplayedCancelAck,
        CancelFault::DuplicateCancelAck,
        CancelFault::CancelRefusalAfterCancelAck,
    ] {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let follow = recv_v3(&mut read).await;
            let cancel = recv_v3(&mut read).await;
            match fault {
                CancelFault::PartAfterOriginalTerminal => {
                    send(&mut write, &ok_applied(follow.id, &Value::Null, 1)).await;
                    send(
                        &mut write,
                        &part(follow.id, 0, PartKind::Event, &assigned("late")),
                    )
                    .await;
                }
                CancelFault::NonNullCancelAck => {
                    send(&mut write, &ok_applied(cancel.id, &json!(true), 1)).await;
                }
                CancelFault::ReplayedCancelAck => {
                    send(&mut write, &ok_replay(cancel.id, &Value::Null, 1)).await;
                }
                CancelFault::DuplicateCancelAck => {
                    send(&mut write, &ok_applied(cancel.id, &Value::Null, 1)).await;
                    send(&mut write, &ok_applied(cancel.id, &Value::Null, 1)).await;
                }
                CancelFault::CancelRefusalAfterCancelAck => {
                    send(&mut write, &ok_applied(cancel.id, &Value::Null, 1)).await;
                    send(
                        &mut write,
                        &ErrFrame3 {
                            id: cancel.id,
                            err: ErrorBody::new(
                                ErrorCode::Overloaded,
                                "duplicate terminal for cancel",
                                Execution::NotExecuted,
                            ),
                        },
                    )
                    .await;
                }
            }
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none()
            );
        })
        .await;

        let logs = client
            .begin(CallRequest::new(Request::LogsFollow(
                args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                },
            )))
            .await
            .expect("begin logs.follow");
        let error = logs.cancel().await.expect_err("cancel fault must fail");
        match &error {
            CancelError::Client { error, original } => {
                assert_unknown(error);
                if matches!(fault, CancelFault::PartAfterOriginalTerminal) {
                    assert!(
                        matches!(original, OriginalOutcome::Ok(ok) if ok.commit_seq == 1),
                        "expected retained original ok, got {original:?}"
                    );
                } else {
                    assert!(original.is_unknown(), "expected unknown, got {original:?}");
                }
            }
            other => panic!("expected CancelError::Client, got {other:?}"),
        }
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_timeout_poisons_lane_at_stop_completion_deadline() {
    let (_dir, mut client, task) = session(|mut read, _write| async move {
        let _follow = recv_v3(&mut read).await;
        let _cancel = recv_v3(&mut read).await;
        // Never reply: client must time out at STOP_COMPLETION_TIMEOUT.
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for eof")
                .is_none()
        );
    })
    .await;

    let logs = client
        .begin(CallRequest::new(Request::LogsFollow(
            args::LogsFollowArgs {
                run_id: None,
                task_id: None,
                agent_id: None,
            },
        )))
        .await
        .expect("begin logs.follow");
    let started = tokio::time::Instant::now();
    let error = logs.cancel().await.expect_err("cancel must time out");
    match &error {
        CancelError::Client { error, original } => {
            assert_unknown(error);
            assert!(original.is_unknown());
        }
        other => panic!("expected CancelError::Client timeout, got {other:?}"),
    }
    assert_eq!(started.elapsed(), handshake::STOP_COMPLETION_TIMEOUT);
    assert_lane_poisoned(&mut client).await;
    drop(client);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn dropping_call_early_poisons_lane_and_writes_no_further_frames() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let req = recv_v3(&mut read).await;
        send(
            &mut write,
            &part(req.id, 0, PartKind::Event, &assigned("tsk_1")),
        )
        .await;
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for eof")
                .is_none(),
            "nothing may be sent after early drop"
        );
    })
    .await;

    {
        let mut logs = client
            .begin(CallRequest::new(Request::LogsFollow(
                args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                },
            )))
            .await
            .expect("begin logs.follow");
        assert!(matches!(
            logs.next().await.expect("first event"),
            Progress::Event(_)
        ));
        // Dropped before terminal frame.
    }

    assert_lane_poisoned(&mut client).await;
    drop(client);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test(start_paused = true)]
async fn cancelling_in_flight_next_future_poisons_lane() {
    let (_dir, mut client, task) = session(|mut read, _write| async move {
        let _req = recv_v3(&mut read).await;
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for eof")
                .is_none()
        );
    })
    .await;

    {
        let mut call = client.begin(task_get("tsk_1")).await.expect("begin read");
        let timed_out = tokio::time::timeout(Duration::from_millis(50), call.next()).await;
        assert!(timed_out.is_err(), "outer timeout cancels Call::next");
    }

    assert_lane_poisoned(&mut client).await;
    drop(client);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test(start_paused = true)]
async fn stalled_request_write_times_out_and_poisons_lane_without_resend() {
    let (_dir, project) = fixture_project();
    let (client_io, server_io) = tokio::io::duplex(4096);
    let server = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(server_io);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello: HelloFrame = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello frame present");
        write_frame(
            &mut write,
            &HandshakeReply::welcome(welcome_v3(&hello)),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write welcome");
        // Never read the oversized request so client write stalls past WRITE_TIMEOUT.
        std::future::pending::<()>().await;
    });

    let mut client =
        Session::from_stream(project, client_io, fixture_caller(), SessionMode::Normal)
            .await
            .expect("open session");
    let big_value = "x".repeat(16 * 1024);
    let started = tokio::time::Instant::now();
    let error = client
        .begin(CallRequest::new(Request::ContextSet(
            args::ContextSetArgs {
                key: Id::new("fixture").expect("valid key"),
                value: BoundedString::new(&big_value).expect("value within bound"),
                ttl_ms: None,
            },
        )))
        .await
        .err()
        .expect("stalled write must fail");
    assert_unknown(&error);
    assert_eq!(started.elapsed(), WRITE_TIMEOUT);
    assert_lane_poisoned(&mut client).await;
    server.abort();
}

// -- Send bounds and absent socket -------------------------------------------

fn assert_send<T: Send>(_: &T) {}
fn assert_send_type<T: Send>() {}

fn assert_call_futures_are_send(session: &mut Session) {
    assert_send(&session.begin(task_get("tsk_1")));
    assert_send(&session.call(task_get("tsk_1")));
    assert_send(&async {
        let mut call = session.begin(task_get("tsk_1")).await?;
        assert_send(&call.next());
        assert_send(&call.observe(std::future::pending(), |_| {}));
        assert_send(&call.finish());
        Ok::<(), ClientError>(())
    });
    assert_send(&async {
        let call = session.begin(task_get("tsk_1")).await?;
        assert_send(&call.cancel());
        Ok::<(), ClientError>(())
    });
    assert_send_type::<CancelError>();
    assert_send_type::<OriginalOutcome>();
}

#[test]
fn public_session_and_call_futures_are_send() {
    let (_dir, project) = fixture_project();
    let config = ClientConfig {
        cwd: project.root.clone(),
        project_root: Some(project.root.clone()),
        socket: Some(project.root.join("absent.sock")),
        test_socket_root: None,
        caller: fixture_caller(),
        mode: SessionMode::Normal,
        agent_context: false,
    };
    assert_send(&Session::connect(&config));
    let (client_io, _server_io) = tokio::io::duplex(1024);
    assert_send(&Session::from_stream(
        project,
        client_io,
        fixture_caller(),
        SessionMode::Normal,
    ));
    let _ = assert_call_futures_are_send as fn(&mut Session);
}

isolated_project_case!(
    connect_against_absent_socket_reports_connection_failure,
    isolated_connect_against_absent_socket_reports_connection_failure,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_connect_against_absent_socket_reports_connection_failure() {
    isolated_project::create_discovery_run();
    let (_dir, project) = fixture_project();
    std::fs::write(project.root.join(".orch-project"), "proj_fixture\n")
        .expect("write pointer file");
    let config = ClientConfig {
        cwd: project.root.clone(),
        project_root: Some(project.root.clone()),
        socket: Some(project.root.join("absent.sock")),
        test_socket_root: None,
        caller: fixture_caller(),
        mode: SessionMode::Normal,
        agent_context: false,
    };
    let error = Session::connect(&config)
        .await
        .err()
        .expect("absent socket must fail");
    assert!(
        matches!(
            error,
            ClientError::Connection(NoDaemon::NoDaemon {
                detail: NoDaemonDetail::NoSocket,
                ..
            })
        ),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 7);
}

#[tokio::test]
async fn unary_invoke_shares_object_validation_and_rejects_positional_array_err() {
    let (_dir, project) = fixture_project();
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let server = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(server_io);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello: HelloFrame = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello frame present");
        write_frame(
            &mut write,
            &HandshakeReply::welcome(welcome_v3(&hello)),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write welcome");
        let _req = recv_v3(&mut read).await;
        write
            .write_all(b"{\"id\":1,\"err\":[\"general\",\"m\",null,1,\"not_executed\"]}\n")
            .await
            .expect("write positional array err");
        write.flush().await.expect("flush err");
    });

    let frame = RequestFrame3::parse(r#"{"id":1,"req":{"op":"task.get","args":{"id":"tsk_1"}}}"#)
        .expect("parse unary request");
    let mut wire = Some(client_io);
    let error = super::super::invoke_with_transport(
        &project,
        &fixture_caller(),
        SessionMode::Normal,
        frame,
        async || Ok(wire.take().expect("unary read dials once")),
    )
    .await
    .expect_err("positional array err must be rejected");
    assert_unknown(&error);
    server.await.expect("server task finishes cleanly");
}

// -- SR-1: retained handle cannot reopen a permanently failed lane -----------

#[tokio::test]
async fn retained_call_cannot_reopen_lane_or_write_cancel_after_receive_or_validation_failure() {
    #[derive(Clone, Copy)]
    enum Fault {
        MalformedFrame,
        MisaddressedOk,
        BadReadChunk,
        BadEventPart,
        BadTerminalDigest,
        OrphanedSummary,
    }

    for use_finish in [false, true] {
        for fault in [
            Fault::MalformedFrame,
            Fault::MisaddressedOk,
            Fault::BadReadChunk,
            Fault::BadEventPart,
            Fault::BadTerminalDigest,
            Fault::OrphanedSummary,
        ] {
            let (_dir, mut client, task) = session(move |mut read, mut write| async move {
                let req = recv_v3(&mut read).await;
                let id = req.id;
                match fault {
                    Fault::MalformedFrame => {
                        write
                            .write_all(b"{\"id\":1,\"ok\":null,\"commit_seq\":1,\"extra\":true}\n")
                            .await
                            .expect("write malformed frame");
                        write.flush().await.expect("flush malformed frame");
                    }
                    Fault::MisaddressedOk => {
                        send_line(&mut write, &json!({"id": 99, "ok": null, "commit_seq": 1}))
                            .await;
                    }
                    Fault::BadReadChunk => {
                        send_line(&mut write, &chunk_part(id, 1, b"{}")).await;
                    }
                    Fault::BadEventPart => {
                        send_line(
                            &mut write,
                            &json!({"id": id.0.get(), "part": {"n": 0, "kind": "event", "data": "not-an-object"}}),
                        )
                        .await;
                    }
                    Fault::BadTerminalDigest => {
                        let raw = br#"{"id":"tsk_1"}"#;
                        send_line(&mut write, &chunk_part(id, 0, raw)).await;
                        send_line(
                            &mut write,
                            &json!({
                                "id": id.0.get(),
                                "commit_seq": 4,
                                "ok": {
                                    "streamed": true,
                                    "encoding": "json_utf8",
                                    "bytes": raw.len(),
                                    "sha256": hex_sha256(b"wrong"),
                                }
                            }),
                        )
                        .await;
                    }
                    Fault::OrphanedSummary => {
                        send_line(&mut write, &streamed_summary(id, b"{}", 4)).await;
                    }
                }
                // Trailing valid correlated terminal that a retained Call must
                // NEVER read to reopen the poisoned lane.
                send(&mut write, &ok_applied(id, &json!({"id": "tsk_1"}), 77)).await;
                assert!(
                    read.read_line(MAX_FRAME_BYTES)
                        .await
                        .expect("wait for eof")
                        .is_none(),
                    "retained failed call must write neither cancel nor follow-up requests"
                );
            })
            .await;

            let req = if matches!(fault, Fault::BadEventPart) {
                CallRequest::new(Request::LogsFollow(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                }))
            } else {
                task_get("tsk_1")
            };
            let mut call = client.begin(req).await.expect("begin call");
            let first_err = call.next().await.expect_err("initial receive must fail");
            assert_unknown(&first_err);

            // Retained handle: another next() must fail closed without reading
            // the trailing correlated terminal.
            let second_err = call
                .next()
                .await
                .expect_err("retained call.next must stay failed");
            assert_unknown(&second_err);

            if use_finish {
                let finish_err = call
                    .finish()
                    .await
                    .expect_err("retained call.finish must stay failed");
                assert_unknown(&finish_err);
            } else {
                let cancel_err = call
                    .cancel()
                    .await
                    .expect_err("retained call.cancel must fail without writing");
                match &cancel_err {
                    CancelError::Client { error, original } => {
                        assert_unknown(error);
                        assert!(original.is_unknown());
                    }
                    other => panic!("expected CancelError::Client, got {other:?}"),
                }
            }

            assert_eq!(
                client.last_commit_seq(),
                None,
                "trailing terminal must never have been consumed"
            );
            assert_lane_poisoned(&mut client).await;
            drop(client);
            task.await.expect("server task finishes cleanly");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn retained_call_cannot_reopen_lane_or_write_cancel_after_interrupted_next_poll() {
    for use_finish in [false, true] {
        let (_dir, mut client, task) = session(|mut read, mut write| async move {
            let req = recv_v3(&mut read).await;
            // Send a partial line prefix without LF so FrameReader::read_line
            // consumes bytes into its local buffer before the outer timeout
            // cancels Call::next.
            write
                .write_all(b"{\"id\":1,\"ok\":")
                .await
                .expect("write line prefix");
            write.flush().await.expect("flush line prefix");
            tokio::time::sleep(Duration::from_millis(100)).await;
            // Finish the truncated line and follow with a fresh valid terminal.
            write
                .write_all(b"{},\"commit_seq\":7}\n")
                .await
                .expect("write line suffix");
            send(&mut write, &ok_applied(req.id, &json!({"id": "tsk_1"}), 8)).await;
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none(),
                "interrupted lane must never write cancel or follow-up requests"
            );
        })
        .await;

        let mut call = client.begin(task_get("tsk_1")).await.expect("begin read");
        let timed_out = tokio::time::timeout(Duration::from_millis(50), call.next()).await;
        assert!(timed_out.is_err(), "outer timeout cancels Call::next");

        // Let the peer complete its line and send a valid terminal.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let retry_err = call
            .next()
            .await
            .expect_err("retained call.next after interrupted poll must fail");
        assert_unknown(&retry_err);

        if use_finish {
            let finish_err = call
                .finish()
                .await
                .expect_err("retained call.finish after interrupted poll must fail");
            assert_unknown(&finish_err);
        } else {
            let cancel_err = call
                .cancel()
                .await
                .expect_err("retained call.cancel after interrupted poll must not write");
            match &cancel_err {
                CancelError::Client { error, original } => {
                    assert_unknown(error);
                    assert!(original.is_unknown());
                }
                other => panic!("expected CancelError::Client, got {other:?}"),
            }
        }

        assert_eq!(client.last_commit_seq(), None);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn cancel_on_finished_call_writes_nothing_and_leaves_healthy_lane_usable() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let first = recv_v3(&mut read).await;
        assert_eq!(first.id.0.get(), 1);
        send(
            &mut write,
            &ok_applied(first.id, &json!({"id": "tsk_1"}), 5),
        )
        .await;

        let second = recv_v3(&mut read).await;
        assert_eq!(second.id.0.get(), 2);
        assert_eq!(second.req.name(), "task.get");
        send(
            &mut write,
            &ok_applied(second.id, &json!({"id": "tsk_2"}), 6),
        )
        .await;
    })
    .await;

    let mut call = client.begin(task_get("tsk_1")).await.expect("begin read");
    assert!(matches!(
        call.next().await.expect("read done"),
        Progress::Done(ok) if ok.commit_seq == 5
    ));
    let err = call
        .cancel()
        .await
        .expect_err("cancelling finished call must refuse locally");
    assert_eq!(err.exit_code(), 2);
    assert!(
        matches!(
            err,
            CancelError::Client {
                ref error,
                original: OriginalOutcome::Unknown,
            } if matches!(**error, ClientError::InvalidArguments(_))
        ),
        "{err:?}"
    );

    let ok2 = client
        .call(task_get("tsk_2"))
        .await
        .expect("healthy lane remains usable");
    assert_eq!(ok2.commit_seq, 6);
    task.await.expect("server task finishes cleanly");
}

// -- SR-2: distinct cancel refusal vs original execution certainty -----------

#[tokio::test]
async fn refused_cancel_preserves_distinct_certainty_and_retained_original_in_both_orders() {
    #[derive(Clone, Copy)]
    enum Order {
        CancelRefusalFirst,
        OriginalOkThenCancelRefusal,
        OriginalErrThenCancelRefusal,
    }

    for order in [
        Order::CancelRefusalFirst,
        Order::OriginalOkThenCancelRefusal,
        Order::OriginalErrThenCancelRefusal,
    ] {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let write_req = recv_v3(&mut read).await;
            assert_eq!(write_req.id.0.get(), 1);
            assert_eq!(write_req.req.name(), "task.delete");
            let cancel_req = recv_v3(&mut read).await;
            assert_eq!(cancel_req.id.0.get(), 2);

            let mut cancel_refusal = ErrorBody::new(
                ErrorCode::NotPermitted,
                "cancel \u{1b}[31m refused",
                Execution::NotExecuted,
            );
            cancel_refusal.exit_code = 2;
            cancel_refusal = cancel_refusal.with_hint("retry cancel only");

            match order {
                Order::CancelRefusalFirst => {
                    send(
                        &mut write,
                        &ErrFrame3 {
                            id: cancel_req.id,
                            err: cancel_refusal,
                        },
                    )
                    .await;
                }
                Order::OriginalOkThenCancelRefusal => {
                    send(&mut write, &ok_applied(write_req.id, &Value::Null, 44)).await;
                    send(
                        &mut write,
                        &ErrFrame3 {
                            id: cancel_req.id,
                            err: cancel_refusal,
                        },
                    )
                    .await;
                }
                Order::OriginalErrThenCancelRefusal => {
                    send(
                        &mut write,
                        &ErrFrame3 {
                            id: write_req.id,
                            err: ErrorBody::new(
                                ErrorCode::StaleRevision,
                                "revision mismatch",
                                Execution::NotExecuted,
                            ),
                        },
                    )
                    .await;
                    send(
                        &mut write,
                        &ErrFrame3 {
                            id: cancel_req.id,
                            err: cancel_refusal,
                        },
                    )
                    .await;
                }
            }

            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none(),
                "lane must remain poisoned with no later writes"
            );
        })
        .await;

        let delete = CallRequest {
            req: Request::TaskDelete(args::TaskDeleteArgs {
                id: Id::new("tsk_cancel_write").expect("valid id"),
            }),
            key: Some(RequestKey::new("write-cancel-key").expect("valid key")),
            expected_revision: Revision::new(3),
            page: None,
            agent_limit: Default::default(),
        };
        let call = client.begin(delete).await.expect("begin write");
        let err = call
            .cancel()
            .await
            .expect_err("refused cancel must return CancelError::CancelRefused");
        assert_eq!(
            err.exit_code(),
            7,
            "cancel refusal must never inherit the cancel refusal's exit code as original outcome"
        );
        let rendered = err.render(false);
        assert!(
            !rendered.contains('\u{1b}'),
            "controls must be escaped: {rendered:?}"
        );
        assert!(rendered.contains("request cancel refused"), "{rendered}");
        assert!(rendered.contains("retry cancel only"), "{rendered}");

        match (order, err) {
            (
                Order::CancelRefusalFirst,
                CancelError::CancelRefused {
                    refusal,
                    original: OriginalOutcome::Unknown,
                },
            ) => {
                assert_eq!(refusal.code, ErrorCode::NotPermitted);
                assert_eq!(refusal.execution, Execution::NotExecuted);
                assert_eq!(client.last_commit_seq(), None);
            }
            (
                Order::OriginalOkThenCancelRefusal,
                CancelError::CancelRefused {
                    refusal,
                    original: OriginalOutcome::Ok(ok),
                },
            ) => {
                assert_eq!(refusal.code, ErrorCode::NotPermitted);
                assert_eq!(ok.commit_seq, 44);
                assert_eq!(ok.ok.get(), "null");
                assert_eq!(client.last_commit_seq(), Some(44));
            }
            (
                Order::OriginalErrThenCancelRefusal,
                CancelError::CancelRefused {
                    refusal,
                    original: OriginalOutcome::Remote(orig),
                },
            ) => {
                assert_eq!(refusal.code, ErrorCode::NotPermitted);
                assert_eq!(orig.code, ErrorCode::StaleRevision);
                assert_eq!(orig.execution, Execution::NotExecuted);
                assert_eq!(client.last_commit_seq(), None);
            }
            (_, other) => panic!("unexpected cancel error: {other:?}"),
        }

        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_timeout_after_original_terminal_retains_original_and_poisons_lane() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let req = recv_v3(&mut read).await;
        let _cancel = recv_v3(&mut read).await;
        send(&mut write, &ok_applied(req.id, &json!({"id": "tsk_1"}), 51)).await;
        // Cancel ack never arrives.
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for eof")
                .is_none()
        );
    })
    .await;

    let call = client.begin(task_get("tsk_1")).await.expect("begin read");
    let started = tokio::time::Instant::now();
    let err = call
        .cancel()
        .await
        .expect_err("missing cancel ack must time out");
    assert_eq!(started.elapsed(), handshake::STOP_COMPLETION_TIMEOUT);
    match err {
        CancelError::Client {
            error,
            original: OriginalOutcome::Ok(ok),
        } => {
            assert_unknown(&error);
            assert_eq!(ok.commit_seq, 51);
        }
        other => panic!("expected Client timeout with retained Ok, got {other:?}"),
    }
    assert_eq!(client.last_commit_seq(), Some(51));
    assert_lane_poisoned(&mut client).await;
    drop(client);
    task.await.expect("server task finishes cleanly");
}

// -- SR-3: zero-part orphaned & malformed summaries vs ordinary arrays -------

#[tokio::test]
async fn zero_part_orphaned_and_malformed_summaries_are_refused_across_all_call_modes() {
    let digest = hex_sha256(b"{\"id\":\"tsk_1\"}");
    let raw_cases: Vec<(&str, String)> = vec![
        (
            "valid orphaned summary object",
            format!(
                r#"{{"id":1,"commit_seq":7,"ok":{{"streamed":true,"encoding":"json_utf8","bytes":14,"sha256":"{digest}"}}}}"#
            ),
        ),
        (
            "streamed false summary object",
            format!(
                r#"{{"id":1,"commit_seq":7,"ok":{{"streamed":false,"encoding":"json_utf8","bytes":14,"sha256":"{digest}"}}}}"#
            ),
        ),
        (
            "malformed encoding summary object",
            format!(
                r#"{{"id":1,"commit_seq":7,"ok":{{"streamed":true,"encoding":"bogus","bytes":14,"sha256":"{digest}"}}}}"#
            ),
        ),
        (
            "partial summary object",
            r#"{"id":1,"commit_seq":7,"ok":{"streamed":true}}"#.to_owned(),
        ),
        (
            "extra field summary object",
            format!(
                r#"{{"id":1,"commit_seq":7,"ok":{{"streamed":true,"encoding":"json_utf8","bytes":14,"sha256":"{digest}","extra":1}}}}"#
            ),
        ),
        (
            "non-bool streamed discriminator",
            r#"{"id":1,"commit_seq":7,"ok":{"streamed":"yes"}}"#.to_owned(),
        ),
        (
            "unicode-escaped streamed key",
            r#"{"id":1,"commit_seq":7,"ok":{"\u0073treamed":true}}"#.to_owned(),
        ),
        (
            "duplicate streamed key",
            r#"{"id":1,"commit_seq":7,"ok":{"streamed":false,"streamed":true}}"#.to_owned(),
        ),
        (
            "valid positional array summary",
            format!(r#"{{"id":1,"commit_seq":7,"ok":[true,"json_utf8",14,"{digest}"]}}"#),
        ),
        (
            "false positional array summary",
            format!(r#"{{"id":1,"commit_seq":7,"ok":[false,"json_utf8",14,"{digest}"]}}"#),
        ),
        (
            "truncated positional array summary",
            r#"{"id":1,"commit_seq":7,"ok":[true,"json_utf8"]}"#.to_owned(),
        ),
        (
            "extra element positional array summary",
            format!(r#"{{"id":1,"commit_seq":7,"ok":[true,"json_utf8",14,"{digest}","extra"]}}"#),
        ),
        (
            "bad encoding positional array summary",
            format!(r#"{{"id":1,"commit_seq":7,"ok":[true,"bogus",14,"{digest}"]}}"#),
        ),
    ];

    type RequestBuilder = fn() -> CallRequest;
    let modes: [(&str, RequestBuilder); 3] = [
        ("ReadChunks", || task_get("tsk_1")),
        ("EventStream", || {
            CallRequest::new(Request::LogsFollow(args::LogsFollowArgs {
                run_id: None,
                task_id: None,
                agent_id: None,
            }))
        }),
        ("Unary", || {
            CallRequest::new(Request::TaskDelete(args::TaskDeleteArgs {
                id: Id::new("tsk_1").expect("valid id"),
            }))
        }),
    ];

    for (mode_name, make_req) in modes {
        for &(label, ref line) in &raw_cases {
            let line = format!("{line}\n");
            let (_dir, mut client, task) = session(move |mut read, mut write| async move {
                let req = recv_v3(&mut read).await;
                write
                    .write_all(line.as_bytes())
                    .await
                    .expect("write summary frame");
                write.flush().await.expect("flush summary frame");
                // Trailing valid terminal must never reopen the lane.
                send(&mut write, &ok_applied(req.id, &Value::Null, 9)).await;
                assert!(
                    read.read_line(MAX_FRAME_BYTES)
                        .await
                        .expect("wait for eof")
                        .is_none(),
                    "{mode_name}/{label}: poisoned lane must not write again"
                );
            })
            .await;

            let mut call = client.begin(make_req()).await.expect("begin call");
            let err = call
                .next()
                .await
                .expect_err(&format!("{mode_name}/{label} must be refused"));
            assert_unknown(&err);
            let retry_err = call.next().await.expect_err(&format!(
                "{mode_name}/{label}: retained handle stays failed"
            ));
            assert_unknown(&retry_err);
            drop(call);
            assert_eq!(client.last_commit_seq(), None);
            assert_lane_poisoned(&mut client).await;
            drop(client);
            task.await.expect("server task finishes cleanly");
        }
    }
}

#[tokio::test]
async fn ordinary_inline_arrays_and_nested_streamed_fields_are_preserved() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        // 1: empty array on task.list (ReadChunks)
        let r1 = recv_v3(&mut read).await;
        send(&mut write, &ok_applied(r1.id, &json!([]), 10)).await;

        // 2: object array on task.list (ReadChunks)
        let r2 = recv_v3(&mut read).await;
        send(
            &mut write,
            &ok_applied(r2.id, &json!([{"id": "tsk_1", "title": "ordinary"}]), 11),
        )
        .await;

        // 3: ordinary non-summary scalar array on run.events (ReadChunks)
        let r3 = recv_v3(&mut read).await;
        send(&mut write, &ok_applied(r3.id, &json!([1, 2, 3]), 12)).await;

        // 4: object array on message.send (Unary)
        let r4 = recv_v3(&mut read).await;
        send(
            &mut write,
            &ok_applied(r4.id, &json!([{"id": "msg_1", "body": "ok"}]), 13),
        )
        .await;

        // 5: config.get carrying a nested user object that contains "streamed"
        let r5 = recv_v3(&mut read).await;
        send(
            &mut write,
            &ok_applied(
                r5.id,
                &json!({"key": "user.custom", "value": {"streamed": true, "encoding": "json_utf8"}}),
                14,
            ),
        )
        .await;
    })
    .await;

    let ok1 = client
        .call(CallRequest::new(Request::TaskList(args::TaskListArgs {
            status: None,
            goal_id: None,
        })))
        .await
        .expect("empty inline array preserved");
    assert_eq!(ok1.ok.get(), "[]");

    let ok2 = client
        .call(CallRequest::new(Request::TaskList(args::TaskListArgs {
            status: None,
            goal_id: None,
        })))
        .await
        .expect("inline object array preserved");
    assert_eq!(ok2.ok.get(), r#"[{"id":"tsk_1","title":"ordinary"}]"#);

    let ok3 = client
        .call(CallRequest::new(Request::RunEvents(args::RunEventsArgs {
            run_id: Id::new("run_1").expect("valid run id"),
        })))
        .await
        .expect("inline scalar array preserved");
    assert_eq!(ok3.ok.get(), "[1,2,3]");

    let ok4 = client
        .call(CallRequest::new(Request::MessageSend(
            args::MessageSendArgs {
                to_agent_id: Id::new("agt_1").expect("valid agent id"),
                body: orch_proto::bounded::Text::new("ok").expect("valid body"),
                subject: orch_proto::bounded::ShortText::new("subj").expect("valid subject"),
                from_agent_id: Id::new("agt_2").expect("valid from agent id"),
                reply_to: None,
                ttl_ms: None,
            },
        )))
        .await
        .expect("unary inline array preserved");
    assert_eq!(ok4.ok.get(), r#"[{"id":"msg_1","body":"ok"}]"#);

    let ok5 = client
        .call(CallRequest::new(Request::ConfigGet(args::ConfigGetArgs {
            key: Id::new("user.custom").expect("valid key"),
        })))
        .await
        .expect("nested streamed key inside config value preserved");
    assert_eq!(
        ok5.ok.get(),
        r#"{"key":"user.custom","value":{"streamed":true,"encoding":"json_utf8"}}"#
    );
    assert_eq!(client.last_commit_seq(), Some(14));
    task.await.expect("server task finishes cleanly");
}

fn follow_request() -> CallRequest {
    Request::LogsFollow(args::LogsFollowArgs {
        run_id: None,
        task_id: None,
        agent_id: None,
    })
    .into()
}

async fn read_cancel(read: &mut ServerRead, original: RequestId) -> RequestId {
    let cancel = recv_v3(read).await;
    assert_eq!(cancel.id.0.get(), original.0.get() + 1);
    assert_eq!(cancel.key, None);
    assert_eq!(
        cancel.req,
        Request::RequestCancel(args::RequestCancelArgs { id: original })
    );
    cancel.id
}

#[tokio::test(start_paused = true)]
async fn observation_cancels_after_consuming_a_part_prefix_in_both_terminal_orders() {
    for ack_first in [false, true] {
        let (prefix_ready, prefix) = tokio::sync::oneshot::channel();
        let (trigger, signal) = tokio::sync::oneshot::channel();
        let (_dir, mut client, peer) = session(move |mut read, mut write| async move {
            let original = recv_v3(&mut read).await;
            send(
                &mut write,
                &part(original.id, 1, PartKind::Event, &assigned("before")),
            )
            .await;
            let line = ndjson::encode(
                &part(original.id, 2, PartKind::Event, &assigned("after")),
                MAX_FRAME_BYTES,
            )
            .expect("encode a part");
            write.write_all(&line[..1]).await.expect("write the prefix");
            prefix_ready.send(()).expect("client waits for prefix");
            let cancel = read_cancel(&mut read, original.id).await;
            write
                .write_all(&line[1..])
                .await
                .expect("write the remainder");

            let original_reply = ok_applied(original.id, &Value::Null, 51);
            let cancel_reply = ok_applied(cancel, &Value::Null, 52);
            let replies = if ack_first {
                [&cancel_reply, &original_reply]
            } else {
                [&original_reply, &cancel_reply]
            };
            for reply in replies {
                send(&mut write, reply).await;
            }
            let next = recv_v3(&mut read).await;
            assert_eq!(next.id.0.get(), 3);
            assert_eq!(next.req.name(), "task.get");
            send(&mut write, &ok_applied(next.id, &Value::Null, 53)).await;
        })
        .await;

        let mut call = client.begin(follow_request()).await.expect("begin follow");
        prefix
            .await
            .expect("peer wrote one byte of the second part");
        let mut events = Vec::new();
        let result = {
            let mut observation = pin!(call.observe(
                async { signal.await.expect("the signal arrives") },
                |event| events.push(*event),
            ));
            // This poll delivers the complete first part, consumes the next
            // line's first byte and waits for its remainder.
            poll_fn(|cx| {
                assert!(observation.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            trigger.send(()).expect("observe waits for signal");
            observation.await.expect("both terminals validate")
        };
        drop(call);
        assert_eq!(events, [assigned("before")]);
        assert_eq!(result.commit_seq, 51);
        assert_eq!(client.last_commit_seq(), Some(51));
        client
            .call(task_get("tsk_after"))
            .await
            .expect("reuse lane");
        peer.await
            .expect("peer saw original, cancel and next exactly once");
    }
}

#[tokio::test(start_paused = true)]
async fn observation_drains_original_after_cancel_refusal_and_keeps_it_after_eof() {
    for refused in [true, false] {
        let (_dir, mut client, peer) = session(move |mut read, mut write| async move {
            let original = recv_v3(&mut read).await;
            let cancel = read_cancel(&mut read, original.id).await;
            if refused {
                send(
                    &mut write,
                    &ErrFrame3 {
                        id: cancel,
                        err: ErrorBody::new(
                            ErrorCode::NotPermitted,
                            "cancel refused",
                            Execution::NotExecuted,
                        ),
                    },
                )
                .await;
                tokio::task::yield_now().await;
            }
            send(
                &mut write,
                &ErrFrame3 {
                    id: original.id,
                    err: ErrorBody::new(
                        ErrorCode::Conflict,
                        "original refused",
                        Execution::NotExecuted,
                    ),
                },
            )
            .await;
        })
        .await;
        let result = client
            .begin(follow_request())
            .await
            .expect("begin follow")
            .observe(std::future::ready(()), |_| {})
            .await
            .expect_err("cancel fails");
        let original = match result {
            CancelError::CancelRefused { refusal, original } if refused => {
                assert_eq!(refusal.code, ErrorCode::NotPermitted);
                original
            }
            CancelError::Client { original, .. } if !refused => original,
            other => panic!("unexpected cancellation result: {other:?}"),
        };
        assert!(matches!(original, OriginalOutcome::Remote(error)
            if error.code == ErrorCode::Conflict && error.execution == Execution::NotExecuted));
        assert_lane_poisoned(&mut client).await;
        peer.await.expect("peer saw one cancel");
    }
}

#[tokio::test(start_paused = true)]
async fn observation_ack_alone_preserves_read_and_write_failure_certainty() {
    for read_only in [false, true] {
        let (_dir, mut client, peer) = session(|mut read, mut write| async move {
            let original = recv_v3(&mut read).await;
            let cancel = read_cancel(&mut read, original.id).await;
            send(&mut write, &ok_applied(cancel, &Value::Null, 19)).await;
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for EOF")
                    .is_none()
            );
        })
        .await;
        let request = if read_only {
            task_get("tsk_invented")
        } else {
            Request::ContextSet(args::ContextSetArgs {
                key: Id::new("fixture").expect("valid key"),
                value: BoundedString::new("value").expect("valid value"),
                ttl_ms: None,
            })
            .into()
        };
        let mut call = client.begin(request).await.expect("begin request");
        let start = Instant::now();
        let result = call.observe(std::future::ready(()), |_| {}).await;
        drop(call);
        assert_eq!(start.elapsed(), handshake::STOP_COMPLETION_TIMEOUT);
        match result {
            Err(CancelError::Client {
                error,
                original: OriginalOutcome::NotExecuted,
            }) if read_only => assert!(matches!(
                *error, ClientError::Remote(error) if error.execution == Execution::NotExecuted
            )),
            Err(CancelError::Client {
                original: OriginalOutcome::Unknown,
                ..
            }) if !read_only => {}
            other => panic!("unexpected original outcome: {other:?}"),
        }
        assert_eq!(client.last_commit_seq(), None);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        peer.await.expect("no replay");
    }
}

#[tokio::test(start_paused = true)]
async fn observation_bounds_a_blocked_cancel_write_and_retains_original_ok() {
    let request = task_get("tsk_after");
    let id = RequestId(NonZeroU64::MIN);
    let capacity = 4096;
    // Fill precisely the peer's entire receive buffer with the original request.
    // A context value can make that frame larger than the welcome and hello.
    let request_frame = |value: &str| RequestFrame3 {
        id,
        req: Request::ContextSet(args::ContextSetArgs {
            key: Id::new("fixture").expect("valid key"),
            value: BoundedString::new(value).expect("valid value"),
            ttl_ms: None,
        }),
        key: None,
        expected_revision: None,
        page: None,
        agent_limit: AgentLimitArgs::default(),
    };
    let overhead = prepare_request_frame(&mut request_frame(""), false)
        .expect("encode empty context value")
        .len();
    let original = request_frame(&"x".repeat(capacity - overhead));
    let (closed, wait_for_close) = tokio::sync::oneshot::channel();
    let (_dir, mut client, peer) =
        session_with_capacity(capacity, move |mut read, mut write| async move {
            tokio::time::sleep(Duration::from_secs(4)).await;
            send(&mut write, &ok_applied(id, &Value::Null, 61)).await;
            wait_for_close.await.expect("client retired the lane");
            assert_eq!(recv_v3(&mut read).await.id, id);
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("EOF after original")
                    .is_none()
            );
        })
        .await;
    let mut call = client
        .begin(original.req.into())
        .await
        .expect("original frame fills the buffer");
    let start = Instant::now();
    let result = call.observe(std::future::ready(()), |_| {}).await;
    drop(call);
    assert_eq!(start.elapsed(), WRITE_TIMEOUT);
    assert!(
        matches!(result, Err(CancelError::Client { original: OriginalOutcome::Ok(ok), .. })
        if ok.commit_seq == 61)
    );
    assert!(client.begin(request).await.is_err(), "lane retired");
    drop(client);
    closed.send(()).expect("peer waits for close");
    peer.await.expect("nothing was resent");
}

#[tokio::test(start_paused = true)]
async fn observation_deadline_does_not_extend_with_trickled_parts() {
    let (_dir, mut client, peer) = session(|mut read, mut write| async move {
        let original = recv_v3(&mut read).await;
        let cancel = read_cancel(&mut read, original.id).await;
        send(&mut write, &ok_applied(cancel, &Value::Null, 41)).await;
        for n in 1..=5 {
            tokio::time::sleep(Duration::from_secs(5)).await;
            send(
                &mut write,
                &part(original.id, n, PartKind::Event, &assigned("invented")),
            )
            .await;
        }
        write.write_all(b"{").await.expect("start a stalled line");
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for EOF")
                .is_none()
        );
    })
    .await;
    let mut call = client.begin(follow_request()).await.expect("begin follow");
    let start = Instant::now();
    let result = call
        .observe(std::future::ready(()), |_| panic!("events after signal"))
        .await;
    drop(call);
    assert_eq!(start.elapsed(), handshake::STOP_COMPLETION_TIMEOUT);
    assert!(matches!(
        result,
        Err(CancelError::Client {
            original: OriginalOutcome::NotExecuted,
            ..
        })
    ));
    assert_lane_poisoned(&mut client).await;
    drop(client);
    peer.await.expect("no replay");
}

#[tokio::test(start_paused = true)]
async fn observation_retires_the_lane_after_owner_loss() {
    for has_original in [false, true] {
        let (ready, ready_to_read) = tokio::sync::oneshot::channel();
        let (_dir, mut client, peer) = session(move |mut read, mut write| async move {
            let original = recv_v3(&mut read).await;
            read_cancel(&mut read, original.id).await;
            if has_original {
                send(&mut write, &ok_applied(original.id, &Value::Null, 67)).await;
            }
            ready.send(()).expect("caller waits for peer");
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for EOF")
                    .is_none()
            );
        })
        .await;
        let mut call = client
            .begin(
                Request::ContextSet(args::ContextSetArgs {
                    key: Id::new("fixture").expect("valid key"),
                    value: BoundedString::new("value").expect("valid value"),
                    ttl_ms: None,
                })
                .into(),
            )
            .await
            .expect("begin write");
        {
            let mut observation = pin!(call.observe(std::future::ready(()), |_| {}));
            tokio::select! {
                _ = &mut observation => panic!("peer has sent no cancel terminal"),
                result = ready_to_read => result.expect("peer received cancel"),
            }
            poll_fn(|cx| {
                assert!(observation.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        let original = call
            .take_abandoned_outcome()
            .expect("recover the abandoned outcome");
        if has_original {
            assert!(matches!(original, OriginalOutcome::Ok(ok) if ok.commit_seq == 67));
        } else {
            assert!(matches!(original, OriginalOutcome::Unknown));
        }
        assert!(call.take_abandoned_outcome().is_none());
        drop(call);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        peer.await.expect("no replay");
    }
}

#[tokio::test(start_paused = true)]
async fn observation_rejects_malformed_truncated_and_oversized_lines() {
    for bytes in [
        b"{?}\n".to_vec(),
        b"{".to_vec(),
        vec![b'x'; MAX_FRAME_BYTES + 2],
    ] {
        let (_dir, mut client, peer) = session(move |mut read, mut write| async move {
            let original = recv_v3(&mut read).await;
            read_cancel(&mut read, original.id).await;
            write.write_all(&bytes).await.expect("write the bad frame");
            write.shutdown().await.expect("close inbound stream");
        })
        .await;
        let mut call = client.begin(follow_request()).await.expect("begin follow");
        let result = call.observe(std::future::ready(()), |_| {}).await;
        drop(call);
        assert!(matches!(
            result,
            Err(CancelError::Client {
                original: OriginalOutcome::NotExecuted,
                ..
            })
        ));
        assert_lane_poisoned(&mut client).await;
        peer.await.expect("peer finished");
    }
}

/// Blocks only the cancellation flush, after allowing the complete cancel
/// frame to reach the peer. Its write has a separate stall inside the write
/// bound.
struct StalledCancelFlush {
    stream: DuplexStream,
    release_write: Option<Pin<Box<tokio::time::Sleep>>>,
    flush_started: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl tokio::io::AsyncRead for StalledCancelFlush {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        tokio::io::AsyncRead::poll_read(Pin::new(&mut self.stream), cx, buf)
    }
}

impl tokio::io::AsyncWrite for StalledCancelFlush {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if bytes
            .windows(b"request.cancel".len())
            .any(|part| part == b"request.cancel")
        {
            let delay = self
                .release_write
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(Duration::from_secs(4))));
            if delay.as_mut().poll(cx).is_pending() {
                return std::task::Poll::Pending;
            }
        }
        tokio::io::AsyncWrite::poll_write(Pin::new(&mut self.stream), cx, bytes)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.release_write.is_some() {
            self.flush_started
                .store(true, std::sync::atomic::Ordering::SeqCst);
            return std::task::Poll::Pending;
        }
        tokio::io::AsyncWrite::poll_flush(Pin::new(&mut self.stream), cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        tokio::io::AsyncWrite::poll_shutdown(Pin::new(&mut self.stream), cx)
    }
}

#[tokio::test(start_paused = true)]
async fn observation_bounds_a_stalled_flush_from_the_original_signal() {
    use std::sync::atomic::Ordering;
    let (_dir, project) = fixture_project();
    let (client, peer) = tokio::io::duplex(4096);
    let flush_started = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let saw_cancel_flush = flush_started.clone();
    let peer = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(peer);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello");
        write_frame(
            &mut write,
            &HandshakeReply::welcome(welcome_v3(&hello)),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write welcome");
        let original = recv_v3(&mut read).await;
        let cancel = read_cancel(&mut read, original.id).await;
        assert!(
            saw_cancel_flush.load(Ordering::SeqCst),
            "complete cancel reached the peer while flush was pending"
        );
        send(&mut write, &ok_applied(cancel, &Value::Null, 43)).await;
        send(&mut write, &ok_applied(original.id, &Value::Null, 44)).await;
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("await EOF")
                .is_none()
        );
    });
    let transport = StalledCancelFlush {
        stream: client,
        release_write: None,
        flush_started,
    };
    let mut client =
        Session::from_stream(project, transport, fixture_caller(), SessionMode::Normal)
            .await
            .expect("session opens");
    let mut call = client
        .begin(Request::DispatchTick(args::DispatchTickArgs {}).into())
        .await
        .expect("original write and flush completed");
    let start = Instant::now();
    let result = call.observe(std::future::ready(()), |_| {}).await;
    assert_eq!(start.elapsed(), WRITE_TIMEOUT);
    assert!(
        matches!(result, Err(CancelError::Client { original: OriginalOutcome::Ok(ok), .. })
        if ok.commit_seq == 44)
    );
    drop(call);
    assert_lane_poisoned(&mut client).await;
    drop(client);
    peer.await.expect("no resend");
}

// -- the cancel write bound --------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    Write,
    Flush,
}

/// A transport which, once armed, holds the next write or flush for `delay`.
struct Delayed {
    inner: DuplexStream,
    armed: Arc<AtomicBool>,
    held: Held,
    delay: Duration,
    timer: Option<Pin<Box<Sleep>>>,
}

impl Delayed {
    fn poll_held(&mut self, half: Held, cx: &mut Context<'_>) -> Poll<()> {
        if self.held != half || !self.armed.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        let delay = self.delay;
        let timer = self
            .timer
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(delay)));
        ready!(timer.as_mut().poll(cx));
        self.armed.store(false, Ordering::SeqCst);
        Poll::Ready(())
    }
}

impl AsyncRead for Delayed {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Delayed {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        ready!(self.poll_held(Held::Write, cx));
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        ready!(self.poll_held(Held::Flush, cx));
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

async fn delayed_session<F, Fut>(
    held: Held,
    delay: Duration,
    script: F,
) -> (tempfile::TempDir, Session, JoinHandle<()>, Arc<AtomicBool>)
where
    F: FnOnce(ServerRead, ServerWrite) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let armed = Arc::new(AtomicBool::new(false));
    let switch = Arc::clone(&armed);
    let (dir, client, task) = session_over(
        4 * 1024 * 1024,
        move |inner| Delayed {
            inner,
            armed: switch,
            held,
            delay,
            timer: None,
        },
        script,
    )
    .await;
    (dir, client, task, armed)
}

fn follow_logs() -> Request {
    Request::LogsFollow(args::LogsFollowArgs {
        run_id: None,
        task_id: None,
        agent_id: None,
    })
}

async fn assert_closed(read: &mut ServerRead) {
    assert!(
        matches!(read.read_line(MAX_FRAME_BYTES).await, Ok(None)),
        "nothing more is sent on a retired lane"
    );
}

/// A write which completes inside the ordinary bound still spends the one
/// completion deadline: unanswered, the cancel ends at 30 s and not 34 s.
#[tokio::test(start_paused = true)]
async fn a_delayed_cancel_write_stays_inside_the_single_completion_deadline() {
    for original_answered in [false, true] {
        let (_dir, mut client, task, armed) = delayed_session(
            Held::Write,
            Duration::from_secs(4),
            move |mut read, mut write| async move {
                let follow = recv_v3(&mut read).await;
                let cancel = recv_v3(&mut read).await;
                assert_eq!(cancel.req.name(), "request.cancel");
                if original_answered {
                    send(&mut write, &ok_applied(follow.id, &Value::Null, 21)).await;
                }
                assert_closed(&mut read).await;
            },
        )
        .await;
        let call = client.begin(follow_logs().into()).await.expect("begin");
        armed.store(true, Ordering::SeqCst);
        let started = Instant::now();
        let error = call.cancel().await.expect_err("an unanswered cancel");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= STOP_COMPLETION_TIMEOUT
                && elapsed < STOP_COMPLETION_TIMEOUT + Duration::from_secs(1),
            "{elapsed:?}"
        );
        match error {
            CancelError::Client { original, .. } if original_answered => {
                assert!(matches!(original, OriginalOutcome::Ok(_)));
            }
            CancelError::Client { original, .. } => {
                assert!(matches!(original, OriginalOutcome::Unknown));
            }
            other => panic!("unexpected error {other:?}"),
        }
        assert!(client.begin(follow_logs().into()).await.is_err());
        drop(client);
        task.await.expect("peer");
    }
}

#[tokio::test(start_paused = true)]
async fn a_delayed_cancel_write_settles_with_both_replies_in_either_order() {
    for original_first in [true, false] {
        let (_dir, mut client, task, armed) = delayed_session(
            Held::Write,
            Duration::from_secs(4),
            move |mut read, mut write| async move {
                let follow = recv_v3(&mut read).await;
                let cancel = recv_v3(&mut read).await;
                let original = ok_applied(follow.id, &Value::Null, 21);
                let ack = ok_applied(cancel.id, &Value::Null, 21);
                if original_first {
                    send(&mut write, &original).await;
                    send(&mut write, &ack).await;
                } else {
                    send(&mut write, &ack).await;
                    send(&mut write, &original).await;
                }
                let next = recv_v3(&mut read).await;
                assert_eq!(next.id.0.get(), 3);
            },
        )
        .await;
        let call = client.begin(follow_logs().into()).await.expect("begin");
        armed.store(true, Ordering::SeqCst);
        call.cancel().await.expect("both replies settle the cancel");
        let _next = client
            .begin(follow_logs().into())
            .await
            .expect("a free lane");
        task.await.expect("peer");
    }
}

/// Neither the write nor the flush may outlast the ordinary 5 s bound. A read
/// stays "not executed", a plain cancel stays "unknown".
#[tokio::test(start_paused = true)]
async fn a_stalled_cancel_write_or_flush_fails_at_the_write_bound() {
    for held in [Held::Write, Held::Flush] {
        for observe in [false, true] {
            let (_dir, mut client, task, armed) = delayed_session(
                held,
                Duration::from_secs(10),
                move |mut read, _write| async move {
                    let _follow = recv_v3(&mut read).await;
                    // Only a held flush lets the cancel frame reach the peer.
                    if held == Held::Flush {
                        let cancel = recv_v3(&mut read).await;
                        assert_eq!(cancel.req.name(), "request.cancel");
                    }
                    assert_closed(&mut read).await;
                },
            )
            .await;
            // The call is scoped: it holds the lane until it is dropped.
            let (result, elapsed) = {
                let mut call = client.begin(follow_logs().into()).await.expect("begin");
                armed.store(true, Ordering::SeqCst);
                let started = Instant::now();
                let result = if observe {
                    call.observe(std::future::ready(()), |_| {}).await
                } else {
                    call.cancel().await
                };
                (result, started.elapsed())
            };
            assert!(
                elapsed >= WRITE_TIMEOUT && elapsed < WRITE_TIMEOUT + Duration::from_secs(1),
                "{held:?}: {elapsed:?}"
            );
            let Err(CancelError::Client { original, .. }) = result else {
                panic!("{held:?}: {result:?}");
            };
            if observe {
                assert!(matches!(original, OriginalOutcome::NotExecuted));
            } else {
                assert!(matches!(original, OriginalOutcome::Unknown));
            }
            assert!(client.begin(follow_logs().into()).await.is_err());
            drop(client);
            task.await.expect("peer");
        }
    }
}

/// The original reply, read while the cancel write is stalled, is kept.
#[tokio::test(start_paused = true)]
async fn a_stalled_cancel_write_keeps_an_original_reply_already_read() {
    let (_dir, mut client, task, armed) = delayed_session(
        Held::Write,
        Duration::from_secs(10),
        |mut read, mut write| async move {
            let follow = recv_v3(&mut read).await;
            send(&mut write, &ok_applied(follow.id, &Value::Null, 21)).await;
            assert_closed(&mut read).await;
        },
    )
    .await;
    let call = client.begin(follow_logs().into()).await.expect("begin");
    armed.store(true, Ordering::SeqCst);
    let started = Instant::now();
    let error = call.cancel().await.expect_err("the cancel was not written");
    assert!(started.elapsed() < WRITE_TIMEOUT + Duration::from_secs(1));
    assert!(matches!(
        error,
        CancelError::Client {
            original: OriginalOutcome::Ok(_),
            ..
        }
    ));
    drop(client);
    task.await.expect("peer");
}

// -- chunked terminal results after stream events (#1649) --------------------

fn stream_requests() -> [Request; 5] {
    [
        Request::LogsFollow(args::LogsFollowArgs {
            run_id: None,
            task_id: None,
            agent_id: None,
        }),
        Request::DispatchTick(args::DispatchTickArgs {}),
        Request::DispatchRunTask(args::DispatchRunTaskArgs {
            task_id: Id::new("tsk_1").expect("valid id"),
        }),
        Request::DispatchRunAll(args::DispatchRunAllArgs {}),
        Request::DispatchUntilTerminal(args::DispatchUntilTerminalArgs {}),
    ]
}

fn large_result() -> Vec<u8> {
    let raw = serde_json::to_vec(&json!({"tasks": "é\"\\\n\u{1}".repeat(120_000)}))
        .expect("serialize large result");
    assert!(raw.len() > MAX_FRAME_BYTES);
    raw
}

/// The daemon's `send_ok` above the frame bound: contiguous chunks from
/// `first`, then the summary.
async fn send_chunked(
    write: &mut ServerWrite,
    id: RequestId,
    first: u64,
    raw: &[u8],
    commit_seq: u64,
) {
    for (n, chunk) in (first..).zip(raw.chunks(limits::MAX_CHUNK_BYTES)) {
        send_line(write, &chunk_part(id, n, chunk)).await;
    }
    send_line(write, &streamed_summary(id, raw, commit_seq)).await;
}

#[tokio::test]
async fn event_streams_reassemble_a_chunked_result_after_their_events() {
    // Event numbers sent before the chunks, and the first chunk's number. A
    // dropped oversized event leaves a gap, also when every event was dropped.
    let shapes: [(&[u64], u64); 4] = [(&[0], 1), (&[0, 2], 4), (&[], 0), (&[], 3)];
    for req in stream_requests() {
        for (events, first) in shapes {
            let op = req.name();
            let raw = large_result();
            let expected = raw.clone();
            let (_dir, mut client, task) = session(move |mut read, mut write| async move {
                let request = recv_v3(&mut read).await;
                for n in events {
                    send(
                        &mut write,
                        &part(request.id, *n, PartKind::Event, &assigned("tsk_1")),
                    )
                    .await;
                }
                send_chunked(&mut write, request.id, first, &raw, 61).await;
                let next = recv_v3(&mut read).await;
                send(&mut write, &ok_applied(next.id, &Value::Null, 62)).await;
            })
            .await;

            let mut call = client
                .begin(CallRequest::new(req.clone()))
                .await
                .expect("begin stream");
            let mut seen = 0;
            let done = loop {
                match call.next().await.expect(op) {
                    Progress::Event(event) => {
                        assert_eq!(*event, assigned("tsk_1"));
                        seen += 1;
                    }
                    Progress::Done(ok) => break ok,
                }
            };
            drop(call);
            assert_eq!(seen, events.len(), "{op}");
            assert_eq!(done.ok.get().as_bytes(), expected.as_slice(), "{op}");
            assert_eq!(done.commit_seq, 61);
            assert_eq!(client.last_commit_seq(), Some(61));
            client
                .call(task_get("tsk_next"))
                .await
                .expect("lane free after reassembly");
            task.await.expect("server task finishes cleanly");
        }
    }
}

#[tokio::test]
async fn session_call_drains_events_and_chunks_to_the_final_result() {
    let raw = large_result();
    let expected = raw.clone();
    let (_dir, mut client, task) = session(move |mut read, mut write| async move {
        let request = recv_v3(&mut read).await;
        send(
            &mut write,
            &part(request.id, 0, PartKind::Event, &assigned("tsk_1")),
        )
        .await;
        send(&mut write, &part(request.id, 1, PartKind::Log, &"ignored")).await;
        send_chunked(&mut write, request.id, 2, &raw, 8).await;
    })
    .await;

    let ok = client
        .call(CallRequest::new(Request::DispatchRunAll(
            args::DispatchRunAllArgs {},
        )))
        .await
        .expect("drain to the result");
    assert_eq!(ok.ok.get().as_bytes(), expected.as_slice());
    assert_eq!(client.last_commit_seq(), Some(8));
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn bad_sequence_summary_or_event_around_stream_chunks_poisons_the_lane() {
    let id = RequestId(NonZeroU64::MIN);
    let raw: &[u8] = br#"{"tasks":[],"exit_code":0}"#;
    let event = json!({"id": 1, "part": {"n": 0, "kind": "event", "data": assigned("t")}});
    let first = chunk_part(id, 1, &raw[..8]);
    let second = chunk_part(id, 2, &raw[8..]);
    let summary = streamed_summary(id, raw, 9);
    let altered = |field: &str, value: Value| {
        let mut frame = summary.clone();
        frame["ok"][field] = value;
        frame
    };
    let mut replayed = summary.clone();
    replayed["replayed"] = json!(true);
    let mut keyless_ok = summary.clone();
    keyless_ok["ok"] = json!({"tasks": []});
    let oversized = vec![b'a'; limits::MAX_CHUNK_BYTES + 1];
    let whole = |line: Value| vec![event.clone(), first.clone(), second.clone(), line];
    let after_first = |line: Value| vec![event.clone(), first.clone(), line, summary.clone()];
    // Every chunk arrived, so only the trailing part can spoil the reply.
    let before_summary = |kind: &str, data: Value| {
        let trailing = json!({"id": 1, "part": {"n": 3, "kind": kind, "data": data}});
        vec![
            event.clone(),
            first.clone(),
            second.clone(),
            trailing,
            summary.clone(),
        ]
    };

    let cases: Vec<(&str, Vec<Value>)> = vec![
        (
            "chunk reusing the event number",
            vec![event.clone(), chunk_part(id, 0, raw), summary.clone()],
        ),
        (
            "gap between chunks",
            after_first(chunk_part(id, 3, &raw[8..])),
        ),
        ("repeated chunk", after_first(first.clone())),
        (
            "chunk going backwards",
            after_first(chunk_part(id, 0, &raw[8..])),
        ),
        (
            "event after the chunks",
            before_summary("event", json!(assigned("t"))),
        ),
        ("log after the chunks", before_summary("log", json!("line"))),
        (
            "invalid base64",
            vec![
                json!({"id": 1, "part": {"n": 0, "kind": "result_chunk", "data": "****"}}),
                summary.clone(),
            ],
        ),
        ("empty chunk", vec![chunk_part(id, 0, b""), summary.clone()]),
        (
            "oversized chunk",
            vec![
                chunk_part(id, 0, &oversized),
                streamed_summary(id, &oversized, 9),
            ],
        ),
        (
            "chunk numbered u64::MAX",
            vec![chunk_part(id, u64::MAX, raw), summary.clone()],
        ),
        (
            "wrong digest",
            whole(altered("sha256", json!(hex_sha256(b"other")))),
        ),
        (
            "wrong length",
            whole(altered("bytes", json!(raw.len() - 1))),
        ),
        ("not streamed", whole(altered("streamed", json!(false)))),
        ("unknown summary field", whole(altered("extra", json!(1)))),
        ("inline ok after chunks", whole(keyless_ok)),
        ("replayed summary", whole(replayed)),
        (
            "summary after events only",
            vec![event.clone(), summary.clone()],
        ),
        ("eof before the summary", vec![event.clone(), first.clone()]),
        (
            "event data is not an object",
            vec![json!({"id": 1, "part": {"n": 0, "kind": "event", "data": "text"}})],
        ),
        (
            "event object of no known kind",
            vec![json!({"id": 1, "part": {"n": 0, "kind": "event", "data": {"type": "nothing"}}})],
        ),
    ];

    for (label, lines) in cases {
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let _request = recv_v3(&mut read).await;
            for line in lines {
                let mut bytes = serde_json::to_vec(&line).expect("serialize script line");
                bytes.push(b'\n');
                if write.write_all(&bytes).await.is_err() {
                    return;
                }
            }
            let _ = write.shutdown().await;
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for eof")
                    .is_none(),
                "{label}: poisoned lane must not write again"
            );
        })
        .await;

        let error = client
            .call(CallRequest::new(Request::DispatchRunAll(
                args::DispatchRunAllArgs {},
            )))
            .await
            .expect_err(label);
        assert_unknown(&error);
        assert_lane_poisoned(&mut client).await;
        drop(client);
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn refusal_after_stream_chunks_discards_them_and_frees_the_lane() {
    let (_dir, mut client, task) = session(|mut read, mut write| async move {
        let request = recv_v3(&mut read).await;
        send_line(&mut write, &chunk_part(request.id, 0, b"{")).await;
        send(
            &mut write,
            &ErrFrame3 {
                id: request.id,
                err: ErrorBody::new(ErrorCode::Conflict, "refused", Execution::NotExecuted),
            },
        )
        .await;
        let next = recv_v3(&mut read).await;
        send(&mut write, &ok_applied(next.id, &Value::Null, 3)).await;
    })
    .await;

    let error = client
        .call(follow_request())
        .await
        .expect_err("the daemon refused");
    assert!(
        matches!(&error, ClientError::Remote(body) if body.execution == Execution::NotExecuted),
        "{error:?}"
    );
    client
        .call(task_get("tsk_next"))
        .await
        .expect("lane free after refusal");
    task.await.expect("server task finishes cleanly");
}

#[tokio::test(start_paused = true)]
async fn cancel_drains_a_chunked_result_in_both_terminal_orders() {
    for (ack_first, corrupt) in [(true, false), (false, false), (true, true), (false, true)] {
        let raw: &[u8] = br#"{"tasks":[],"exit_code":0}"#;
        let (_dir, mut client, task) = session(move |mut read, mut write| async move {
            let request = recv_v3(&mut read).await;
            send(
                &mut write,
                &part(request.id, 0, PartKind::Event, &assigned("tsk_1")),
            )
            .await;
            send_line(&mut write, &chunk_part(request.id, 1, &raw[..8])).await;
            let cancel = read_cancel(&mut read, request.id).await;
            let ack = ok_applied(cancel, &Value::Null, 20);
            if ack_first {
                send(&mut write, &ack).await;
            }
            let n = if corrupt { 3 } else { 2 };
            send_line(&mut write, &chunk_part(request.id, n, &raw[8..])).await;
            send_line(&mut write, &streamed_summary(request.id, raw, 21)).await;
            if !ack_first {
                send(&mut write, &ack).await;
            }
            if !corrupt {
                let next = recv_v3(&mut read).await;
                send(&mut write, &ok_applied(next.id, &Value::Null, 22)).await;
            }
        })
        .await;

        let mut call = client.begin(follow_request()).await.expect("begin follow");
        assert!(matches!(
            call.next().await.expect("the event"),
            Progress::Event(_)
        ));
        let result = call.cancel().await;
        if corrupt {
            assert!(
                matches!(
                    &result,
                    Err(CancelError::Client {
                        original: OriginalOutcome::Unknown,
                        ..
                    })
                ),
                "{result:?}"
            );
            assert_lane_poisoned(&mut client).await;
        } else {
            let ok = result.expect("both terminals validate");
            assert_eq!(ok.ok.get().as_bytes(), raw);
            assert_eq!(client.last_commit_seq(), Some(21));
            client
                .call(task_get("tsk_next"))
                .await
                .expect("lane free after cancel");
        }
        task.await.expect("server task finishes cleanly");
    }
}

#[tokio::test]
async fn a_bad_chunked_stream_leaves_an_unrelated_lane_working() {
    let raw: &[u8] = br#"{"tasks":[],"exit_code":0}"#;
    let (_bad_dir, mut bad, bad_task) = session(|mut read, mut write| async move {
        let request = recv_v3(&mut read).await;
        send_line(&mut write, &chunk_part(request.id, 0, b"{")).await;
        send_line(&mut write, &chunk_part(request.id, 0, b"}")).await;
    })
    .await;
    let (_dir, mut good, good_task) = session(move |mut read, mut write| async move {
        let request = recv_v3(&mut read).await;
        send_chunked(&mut write, request.id, 0, raw, 4).await;
    })
    .await;

    let (refused, ok) = tokio::join!(bad.call(follow_request()), good.call(follow_request()));
    assert_unknown(&refused.expect_err("repeated chunk"));
    assert_eq!(ok.expect("unrelated lane").ok.get().as_bytes(), raw);
    assert_lane_poisoned(&mut bad).await;
    bad_task.await.expect("server task finishes cleanly");
    good_task.await.expect("server task finishes cleanly");
}
