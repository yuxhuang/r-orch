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
    Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, SessionMode, Welcome,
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
use std::os::unix::fs::DirBuilderExt;
use std::time::Duration;
use tokio::io::{AsyncWriteExt as _, BufReader, DuplexStream, ReadHalf, WriteHalf};
use tokio::task::JoinHandle;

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
    let (dir, project) = fixture_project();
    let (client, server) = tokio::io::duplex(4 * 1024 * 1024);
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

    // Ordering violations on EventStream: duplicate n, backwards n, u64::MAX repeat, ResultChunk.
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
            "result_chunk on event stream",
            0u64,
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
                matches!(&error, ClientError::Remote(err) if err.code == ErrorCode::Conflict),
                "{error:?}"
            );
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
async fn refused_cancel_returns_refusal_and_keeps_lane_poisoned() {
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
        matches!(&error, ClientError::Remote(err) if err.code == ErrorCode::Overloaded),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 7);
    assert_lane_poisoned(&mut client).await;
    drop(client);
    task.await.expect("server task finishes cleanly");
}

#[tokio::test]
async fn protocol_violation_during_cancel_keeps_lane_poisoned() {
    enum CancelFault {
        PartAfterOriginalTerminal,
        NonNullCancelAck,
        ReplayedCancelAck,
        DuplicateCancelAck,
    }
    for fault in [
        CancelFault::PartAfterOriginalTerminal,
        CancelFault::NonNullCancelAck,
        CancelFault::ReplayedCancelAck,
        CancelFault::DuplicateCancelAck,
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
        assert_unknown(&error);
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
    assert_unknown(&error);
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

fn assert_call_futures_are_send(session: &mut Session) {
    assert_send(&session.begin(task_get("tsk_1")));
    assert_send(&session.call(task_get("tsk_1")));
    assert_send(&async {
        let mut call = session.begin(task_get("tsk_1")).await?;
        assert_send(&call.next());
        assert_send(&call.finish());
        Ok::<(), ClientError>(())
    });
    assert_send(&async {
        let call = session.begin(task_get("tsk_1")).await?;
        assert_send(&call.cancel());
        Ok::<(), ClientError>(())
    });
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

#[tokio::test]
async fn connect_against_absent_socket_reports_connection_failure() {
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
    let error = Session::connect(&config)
        .await
        .err()
        .expect("absent socket must fail");
    assert!(matches!(error, ClientError::Connection(_)), "{error:?}");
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
