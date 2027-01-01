use super::*;
use crate::agent_change::isolated_project::{self, isolated_project_case};
use crate::lane::paging::tests::agent;
use crate::{ClientConfig, Project};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{
    Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, SessionMode, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};
use std::os::unix::fs::DirBuilderExt;
use std::time::Duration;
use tokio::io::{BufReader, DuplexStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const TOKEN: &str = "invented-transfer";
const STAGED_PATH: &str = "/invented/staged.png";
type Peer = JoinHandle<Vec<Value>>;

async fn script(
    stream: DuplexStream,
    replies: Vec<Value>,
    mut waiting: Option<oneshot::Sender<()>>,
) -> Vec<Value> {
    let (read, mut write) = tokio::io::split(stream);
    let mut read = FrameReader::new(BufReader::new(read));
    let hello = read
        .read_line(MAX_HANDSHAKE_BYTES)
        .await
        .expect("read hello")
        .expect("hello");
    let hello: HelloFrame = serde_json::from_slice(&hello).expect("decode hello");
    let welcome = Welcome {
        protocol: hello.hello.protocol,
        binary: BoundedString::new(orch_proto::BINARY_VERSION).expect("version fits"),
        project_id: hello.hello.project_id,
        project_root: hello.hello.project_root,
        instance: Id::new("invented-instance").expect("instance id"),
        pid: 42,
        compatible: true,
        stop_state: None,
    };
    write_frame(
        &mut write,
        &HandshakeReply::welcome(welcome),
        MAX_HANDSHAKE_BYTES,
    )
    .await
    .expect("write welcome");
    let mut requests = Vec::new();
    let mut replies = replies.into_iter();
    while let Some(line) = read.read_line(MAX_FRAME_BYTES).await.expect("read request") {
        let request: Value = serde_json::from_slice(&line).expect("decode request");
        if hello.hello.protocol == orch_proto::v3::PROTOCOL {
            RequestFrame3::parse(std::str::from_utf8(&line).expect("UTF-8"))
                .expect("wire-valid request");
        }
        let id = request["id"].clone();
        requests.push(request);
        if let Some(mut reply) = replies.next() {
            reply["id"] = id;
            write_frame(&mut write, &reply, MAX_FRAME_BYTES)
                .await
                .expect("write reply");
        } else if let Some(waiting) = waiting.take() {
            waiting.send(()).expect("notify the waiting test");
        }
    }
    requests
}

async fn open(pointed: bool, replies: Vec<Value>) -> (tempfile::TempDir, Connection, Peer) {
    open_with_signal(pointed, replies, None).await
}

async fn open_with_signal(
    pointed: bool,
    replies: Vec<Value>,
    waiting: Option<oneshot::Sender<()>>,
) -> (tempfile::TempDir, Connection, Peer) {
    let dir = tempfile::tempdir().expect("invented project");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("create private state directory");
    let caller = Caller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    };
    let project = if pointed {
        std::fs::write(dir.path().join(".orch-project"), "proj_upload_fixture\n")
            .expect("write invented pointer");
        ClientConfig {
            cwd: dir.path().to_path_buf(),
            project_root: Some(dir.path().to_path_buf()),
            socket: None,
            test_socket_root: None,
            caller: caller.clone(),
            mode: SessionMode::Normal,
            agent_context: false,
        }
        .project()
    } else {
        Project::discover(dir.path(), Some(dir.path()))
    }
    .expect("discover project");
    let (client, server) = tokio::io::duplex(1024 * 1024);
    let peer = tokio::spawn(script(server, replies, waiting));
    let connection = Connection::from_stream(project, client, caller, SessionMode::Normal)
        .await
        .expect("open connection");
    (dir, connection, peer)
}

async fn observed(peer: Peer) -> Vec<Value> {
    tokio::time::timeout(Duration::from_secs(5), peer)
        .await
        .expect("the peer sees disconnect")
        .expect("the peer finishes")
}

fn ok(data: Value) -> Value {
    json!({"ok": data, "commit_seq": 7})
}

fn handle(sealed: bool) -> Value {
    ok(json!({"token": TOKEN, "sealed": sealed}))
}

fn task_reply(id: &str, title: &str, revision: u64) -> Value {
    json!({
        "revision":revision,"id":id,"title":title,"description":"",
        "status":"todo","priority":2,"labels":[],"depends_on":[],
        "created_at":"2026-01-01T00:00:00.000Z","updated_at":"2026-01-01T00:00:00.000Z",
        "attempts":0,"max_attempts":3
    })
}

fn refusal() -> Value {
    use orch_proto::error::{ErrorBody, ErrorCode};
    json!({"err": ErrorBody::new(ErrorCode::InvalidArguments, "invented refusal", Execution::NotExecuted)})
}

isolated_project_case!(
    upload_uses_wire_bounds_and_stages_once,
    isolated_upload_wire,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_upload_wire() {
    isolated_project::create_discovery_run();
    let (_dir, mut connection, peer) = open(
        true,
        vec![
            handle(false),
            ok(Value::Null),
            ok(Value::Null),
            handle(true),
            ok(json!({"path":{"utf8":STAGED_PATH},"bytes":27})),
            refusal(),
            ok(task_reply("tsk_with_image", "invented", 1)),
        ],
    )
    .await;
    let mut bytes = vec![0xa5; limits::MAX_CHUNK_BYTES + 1];
    bytes[limits::MAX_CHUNK_BYTES] = 0x12;
    let token = connection
        .upload(TransferPurpose::ClipboardImage, &bytes)
        .await
        .expect("seal the transfer");
    let stage = args::AttachmentStageImageArgs {
        input_transfer: token,
        format: args::ImageFormat::Png,
    };
    let image = connection.request(stage.clone()).await.expect("stage");
    assert_eq!(image.bytes, 27);
    assert!(
        matches!(connection.request(stage).await, Err(ClientError::Remote(body))
        if body.execution == Execution::NotExecuted)
    );
    let create = serde_json::from_value::<args::TaskCreateArgs>(json!({
        "title": "invented",
        "attachments": [image.path],
    }))
    .expect("invented task with the staged image");
    let created = connection
        .request(create)
        .await
        .expect("staged image can still be passed to task creation on the same session");
    assert_eq!(created.id, "tsk_with_image");
    drop(connection);
    let seen = observed(peer).await;
    let expected = [
        "transfer.begin",
        "transfer.chunk",
        "transfer.chunk",
        "transfer.finish",
        "attachment.stage_image",
        "attachment.stage_image",
        "task.create",
    ];
    assert_eq!(seen.len(), expected.len());
    for (index, (wire, op)) in seen.iter().zip(expected).enumerate() {
        assert_eq!(wire["id"], index + 1);
        assert_eq!(wire["req"]["op"], op);
        assert_eq!(wire.get("key").is_some(), op == "task.create");
    }
    assert_eq!(
        seen[0]["req"]["args"],
        json!({"purpose":"clipboard_image","total_bytes":bytes.len()})
    );
    for (n, want) in bytes.chunks(limits::MAX_CHUNK_BYTES).enumerate() {
        let wire = &seen[n + 1]["req"]["args"];
        assert_eq!(wire["n"], n);
        assert_eq!(wire["token"], TOKEN);
        let encoded = wire["data_base64"].as_str().expect("base64");
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .expect("decode chunk"),
            want
        );
    }
    assert_eq!(
        seen[3]["req"]["args"],
        json!({"token": TOKEN, "sha256": hex_sha256(&bytes)})
    );
    assert_eq!(
        seen[4]["req"]["args"],
        json!({"input_transfer":TOKEN,"format":"png"})
    );
    assert_eq!(
        seen[6]["req"]["args"]["attachments"],
        json!([{"utf8":STAGED_PATH}])
    );
}

isolated_project_case!(
    invalid_uploads_write_nothing_and_begin_refusal_is_reusable,
    isolated_bounds,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_bounds() {
    isolated_project::create_discovery_run();
    let chunks = limits::MAX_TRANSFER_BYTES.div_ceil(limits::MAX_CHUNK_BYTES);
    let replies = [refusal(), handle(false)]
        .into_iter()
        .chain(std::iter::repeat_n(ok(Value::Null), chunks))
        .chain([handle(true)])
        .collect();
    let (_dir, mut connection, peer) = open(true, replies).await;
    for bytes in [vec![], vec![0; limits::MAX_TRANSFER_BYTES + 1]] {
        assert!(matches!(
            connection.upload(TransferPurpose::Document, &bytes).await,
            Err(ClientError::InvalidArguments(_))
        ));
    }
    assert!(
        matches!(connection.upload(TransferPurpose::Document, b"{}").await,
        Err(ClientError::Remote(body)) if body.execution == Execution::NotExecuted)
    );
    connection
        .upload(
            TransferPurpose::Document,
            &vec![0; limits::MAX_TRANSFER_BYTES],
        )
        .await
        .expect("an upload at the byte limit");
    drop(connection);
    let seen = observed(peer).await;
    assert_eq!(seen.len(), 3 + chunks);
    assert_eq!(seen[0]["id"], 1);
    assert_eq!(seen[0]["req"]["op"], "transfer.begin");
    assert_eq!(seen[1]["req"]["op"], "transfer.begin");
    assert_eq!(
        seen[1]["req"]["args"]["total_bytes"],
        limits::MAX_TRANSFER_BYTES
    );
    assert_eq!(seen[2 + chunks]["req"]["op"], "transfer.finish");
}

isolated_project_case!(
    failed_upload_steps_disconnect_without_retry,
    isolated_failed_steps,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_failed_steps() {
    isolated_project::create_discovery_run();
    for (replies, count, remote) in [
        (vec![handle(true)], 1, false),
        (vec![handle(false), refusal()], 2, true),
        (vec![handle(false), ok(json!({}))], 2, false),
        (vec![handle(false), ok(Value::Null), refusal()], 3, true),
        (
            vec![handle(false), ok(Value::Null), handle(false)],
            3,
            false,
        ),
        (
            vec![
                handle(false),
                ok(Value::Null),
                ok(json!({"token":"different","sealed":true})),
            ],
            3,
            false,
        ),
    ] {
        let (_dir, mut connection, peer) = open(true, replies).await;
        let error = connection
            .upload(TransferPurpose::Document, b"{}")
            .await
            .expect_err("upload fails");
        if remote {
            assert!(matches!(error, ClientError::Remote(body)
                if body.execution == Execution::NotExecuted));
        } else {
            assert_eq!(error.exit_code(), 7);
        }
        // Await EOF while the connection is still held by the caller.
        assert_eq!(observed(peer).await.len(), count);
        assert!(
            connection
                .request(args::TaskGetArgs {
                    id: Id::new("tsk_upload").expect("task id")
                })
                .await
                .is_err()
        );
    }
}

isolated_project_case!(
    cancelled_upload_disconnects_without_retry,
    isolated_cancelled_upload,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_cancelled_upload() {
    isolated_project::create_discovery_run();
    let (waiting, received_chunk) = oneshot::channel();
    let (_dir, mut connection, peer) =
        open_with_signal(true, vec![handle(false)], Some(waiting)).await;
    let mut upload = Box::pin(connection.upload(TransferPurpose::Document, b"{}"));
    tokio::select! {
        result = &mut upload => panic!("upload finished before the chunk reply: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), received_chunk) => {
            result.expect("the peer receives a chunk").expect("the peer signals");
        }
    }
    drop(upload);
    let seen = observed(peer).await;
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1]["req"]["op"], "transfer.chunk");
}

isolated_project_case!(
    all_six_consumers_share_the_upload_session,
    isolated_consumers,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_consumers() {
    isolated_project::create_discovery_run();
    let task = task_reply("tsk_upload", "Edited", 4);
    let mut edited_agent = serde_json::to_value(agent("agt_upload")).expect("agent");
    edited_agent["revision"] = json!(4);
    let authored_agent = json!({"agent":edited_agent,"diagnostics":[]});
    let definition =
        json!({"document":"{}","digest":"invented-digest","agent_limit_source":"default"});
    let org = json!({"schema_version":1,"name":"invented","lead":"builder"});
    let org_agent = json!({"name":"builder","role":"builder"});
    let responses = [
        task.clone(),
        authored_agent.clone(),
        definition,
        org,
        org_agent.clone(),
        org_agent,
    ];
    let replies = responses
        .into_iter()
        .enumerate()
        .flat_map(|(i, value)| {
            let token = format!("invented-transfer-{i}");
            [
                ok(json!({"token": token, "sealed": false})),
                ok(Value::Null),
                ok(json!({"token": token, "sealed": true})),
                ok(value),
            ]
        })
        .chain([ok(task), ok(authored_agent)])
        .collect();
    let (_dir, mut connection, peer) = open(true, replies).await;

    macro_rules! consume {
        ($args:ident, $body:expr) => {{
            let token = connection.upload(TransferPurpose::Document, b"{}").await.expect("upload");
            let input = json!({"format":"json","input_transfer":token});
            let patch = json!({"kind":"patch","input":input});
            let args: args::$args = serde_json::from_value(($body)(input, patch)).expect("args");
            connection.call_json(args).await.expect("protocol-2 result")
        }};
    }

    let task = consume!(
        TaskDefinitionApplyArgs,
        |_, patch| json!({"id":"tsk_upload","definition":patch})
    );
    assert_eq!(task["title"], "Edited");
    assert!(task.get("revision").is_none());
    let agent = consume!(
        AgentDefinitionApplyArgs,
        |_, patch| json!({"id":"agt_upload","definition":patch})
    );
    assert_eq!(agent["agent"]["id"], "agt_upload");
    assert!(agent["agent"].get("revision").is_none());
    let config = consume!(
        ConfigDefinitionApplyArgs,
        |_, patch| json!({"definition":patch})
    );
    assert_eq!(config["digest"], "invented-digest");
    assert!(config.get("agent_limit_source").is_none());
    let org = consume!(
        OrgTemplateDefinitionApplyArgs,
        |_, patch| json!({"selector":{"name":"invented"},"definition":patch})
    );
    assert_eq!(org["name"], "invented");
    let added = consume!(
        OrgTemplateAgentAddArgs,
        |input, _| json!({"selector":{"name":"invented"},"input":input})
    );
    assert_eq!(added["name"], "builder");
    let updated = consume!(
        OrgTemplateAgentDefinitionApplyArgs,
        |_, patch| json!({"selector":{"name":"invented"},"agent":"builder","definition":patch})
    );
    assert_eq!(updated["role"], "builder");

    let inline = json!({"kind":"patch","input":{"format":"json","document":"{}"}});
    let args: args::TaskDefinitionApplyArgs =
        serde_json::from_value(json!({"id":"tsk_upload","definition":inline}))
            .expect("inline task");
    connection.request(args).await.expect("inline task applies");
    let args: args::AgentDefinitionApplyArgs =
        serde_json::from_value(json!({"id":"agt_upload","definition":inline}))
            .expect("inline agent");
    connection
        .request(args)
        .await
        .expect("inline agent applies");
    drop(connection);

    let seen = observed(peer).await;
    let consumers = [
        "task.definition.apply",
        "agent.definition.apply",
        "config.definition.apply",
        "org.template.definition.apply",
        "org.template.agent.add",
        "org.template.agent.definition.apply",
    ];
    assert_eq!(seen.len(), 26);
    for (i, (frames, consumer)) in seen[..24]
        .as_chunks::<4>()
        .0
        .iter()
        .zip(consumers)
        .enumerate()
    {
        assert_eq!(frames[0]["req"]["op"], "transfer.begin");
        assert_eq!(frames[2]["req"]["op"], "transfer.finish");
        assert_eq!(frames[3]["req"]["op"], consumer);
        assert!(frames[3].get("key").is_none());
        let args = &frames[3]["req"]["args"];
        let input = if consumer == "org.template.agent.add" {
            &args["input"]
        } else {
            &args["definition"]["input"]
        };
        assert_eq!(input["input_transfer"], format!("invented-transfer-{i}"));
        assert!(input["document"].is_null());
    }
    let keys = seen[24..]
        .iter()
        .map(|frame| frame["key"].as_str().expect("fresh inline key"))
        .collect::<Vec<_>>();
    assert_ne!(keys[0], keys[1]);
}

isolated_project_case!(
    unpointed_connection_keeps_v2_upload_bytes,
    isolated_v2_upload,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_v2_upload() {
    isolated_project::create_discovery_run();
    let (_dir, mut connection, peer) = open(
        false,
        vec![
            handle(false),
            ok(Value::Null),
            handle(true),
            ok(json!({"path":{"utf8":STAGED_PATH},"bytes":3})),
        ],
    )
    .await;
    let stage = sealed_clipboard_stage(&mut connection).await;
    assert_eq!(stage.input_transfer.0.as_str(), TOKEN);
    let image = connection.request(stage).await.expect("v2 stage succeeds");
    assert_eq!(image.bytes, 3);
    drop(connection);
    let seen = observed(peer).await;
    assert_eq!(seen.len(), 4);
    assert_eq!(seen[0]["req"]["op"], "transfer.begin");
    assert_eq!(seen[1]["req"]["op"], "transfer.chunk");
    assert_eq!(
        seen[1]["req"]["args"]["data_base64"],
        base64::engine::general_purpose::STANDARD.encode(b"png")
    );
    assert_eq!(seen[2]["req"]["op"], "transfer.finish");
    assert_eq!(seen[3]["req"]["op"], "attachment.stage_image");
}

isolated_project_case!(
    upload_and_stage_reject_unknown_response_fields_without_advancing,
    isolated_upload_closed_replies,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_upload_closed_replies() {
    isolated_project::create_discovery_run();

    // transfer.begin with an unknown field fails without writing any chunk and retires the stream.
    let (_dir, mut connection, peer) = open(
        true,
        vec![ok(json!({"token": TOKEN, "sealed": false, "extra": 1}))],
    )
    .await;
    let err = connection
        .upload(TransferPurpose::ClipboardImage, b"png")
        .await
        .expect_err("unknown begin field must be refused");
    assert!(matches!(
        err,
        ClientError::Connection(crate::NoDaemon::NoDaemon {
            detail: orch_proto::error::NoDaemonDetail::RequestOutcomeUnknown,
            ..
        })
    ));
    let seen = observed(peer).await;
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0]["req"]["op"], "transfer.begin");

    // transfer.finish with an unknown field fails and retires the stream.
    let (_dir, mut connection, peer) = open(
        true,
        vec![
            handle(false),
            ok(Value::Null),
            ok(json!({"token": TOKEN, "sealed": true, "extra": 1})),
        ],
    )
    .await;
    let err = connection
        .upload(TransferPurpose::ClipboardImage, b"png")
        .await
        .expect_err("unknown finish field must be refused");
    assert!(matches!(
        err,
        ClientError::Connection(crate::NoDaemon::NoDaemon {
            detail: orch_proto::error::NoDaemonDetail::RequestOutcomeUnknown,
            ..
        })
    ));
    let seen = observed(peer).await;
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[2]["req"]["op"], "transfer.finish");

    // Unusable or explicitly uncertain replies retire the retained connection.
    let stage_error = |execution| {
        json!({"err": orch_proto::error::ErrorBody::new(
            orch_proto::error::ErrorCode::General, "invented missing stage result", execution,
        )})
    };
    for (response, execution) in [
        (
            ok(json!({"path": {"utf8": STAGED_PATH}, "bytes": 3, "extra": 1})),
            Execution::Unknown,
        ),
        (
            ok(json!({"path": {"utf8": STAGED_PATH}, "bytes": limits::MAX_TRANSFER_BYTES + 1})),
            Execution::Unknown,
        ),
        (stage_error(Execution::Unknown), Execution::Unknown),
        (stage_error(Execution::Completed), Execution::Completed),
    ] {
        let (_dir, mut connection, peer) = open(
            true,
            vec![handle(false), ok(Value::Null), handle(true), response],
        )
        .await;
        let stage = sealed_clipboard_stage(&mut connection).await;
        let err = connection
            .request(stage)
            .await
            .expect_err("stage outcome is unknown");
        if execution == Execution::Completed {
            assert!(matches!(err, ClientError::Remote(body) if body.execution == execution));
        } else {
            assert_stage_outcome_unknown(err);
        }
        assert_stage_retired(&mut connection, peer).await;
    }

    // attachment.stage_image at exact MAX_TRANSFER_BYTES succeeds.
    let (_dir, mut connection, peer) = open(
        true,
        vec![
            handle(false),
            ok(Value::Null),
            handle(true),
            ok(json!({
                "path": {"utf8": "/invented/max.png"},
                "bytes": limits::MAX_TRANSFER_BYTES
            })),
        ],
    )
    .await;
    let stage = sealed_clipboard_stage(&mut connection).await;
    let staged = connection
        .request(stage)
        .await
        .expect("stage at exact 16 MiB ceiling succeeds");
    assert_eq!(staged.bytes, limits::MAX_TRANSFER_BYTES as u64);
    drop(connection);
    assert_eq!(observed(peer).await.len(), 4);
}

fn assert_stage_outcome_unknown(error: ClientError) {
    assert!(matches!(
        error,
        ClientError::Connection(crate::NoDaemon::NoDaemon {
            detail: NoDaemonDetail::RequestOutcomeUnknown,
            ..
        })
    ));
    assert_eq!(error.exit_code(), 7);
}

async fn assert_stage_retired(connection: &mut Connection, peer: Peer) {
    let seen = observed(peer).await;
    assert_eq!(seen.len(), 4);
    assert_eq!(seen[2]["req"]["op"], "transfer.finish");
    assert_eq!(seen[3]["req"]["op"], "attachment.stage_image");
    assert!(seen[3].get("key").is_none());

    let next_err = tokio::time::timeout(
        Duration::from_secs(5),
        connection.request(args::TaskGetArgs {
            id: Id::new("tsk_after_stage_bad").expect("task id"),
        }),
    )
    .await
    .expect("retired lane rejects the follow-up promptly")
    .expect_err("poisoned session must fail closed");
    assert!(matches!(next_err, ClientError::Remote(body)
        if body.execution == Execution::NotExecuted && body.exit_code == 7));
}

async fn sealed_clipboard_stage(connection: &mut Connection) -> args::AttachmentStageImageArgs {
    let input_transfer = connection
        .upload(TransferPurpose::ClipboardImage, b"png")
        .await
        .expect("upload seals");
    args::AttachmentStageImageArgs {
        input_transfer,
        format: args::ImageFormat::Png,
    }
}

isolated_project_case!(
    stalled_stage_retires_the_stream_at_the_deadline,
    isolated_stalled_stage,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_stalled_stage() {
    isolated_project::create_discovery_run();
    tokio::time::pause();
    let (_dir, mut connection, peer) =
        open(true, vec![handle(false), ok(Value::Null), handle(true)]).await;
    let stage = sealed_clipboard_stage(&mut connection).await;
    let started = tokio::time::Instant::now();
    let error = connection
        .request(stage)
        .await
        .expect_err("silent stage must time out");
    let deadline = orch_proto::handshake::STOP_COMPLETION_TIMEOUT;
    let elapsed = started.elapsed();
    assert!((deadline..=deadline + Duration::from_millis(1)).contains(&elapsed));
    assert_stage_outcome_unknown(error);
    assert_stage_retired(&mut connection, peer).await;
}

isolated_project_case!(
    cancelled_stage_retires_the_stream_after_submission,
    isolated_cancelled_stage,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_cancelled_stage() {
    isolated_project::create_discovery_run();
    let (received, waiting) = oneshot::channel();
    let (_dir, mut connection, peer) = open_with_signal(
        true,
        vec![handle(false), ok(Value::Null), handle(true)],
        Some(received),
    )
    .await;
    let stage = sealed_clipboard_stage(&mut connection).await;
    tokio::select! {
        result = connection.request(stage) => panic!("stage settled before cancellation: {result:?}"),
        signal = tokio::time::timeout(Duration::from_secs(5), waiting) => {
            signal.expect("stage reached the peer").expect("peer signalled receipt");
        }
    }
    assert_stage_retired(&mut connection, peer).await;
}

isolated_project_case!(
    stalled_upload_reply_times_out_and_retires_stream_while_held,
    isolated_stalled_upload_timeout,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_stalled_upload_timeout() {
    isolated_project::create_discovery_run();
    tokio::time::pause();

    // Clean begin NotExecuted refusal stays reusable before testing silent stalls.
    {
        let (_dir, mut connection, peer) = open(
            true,
            vec![refusal(), handle(false), ok(Value::Null), handle(true)],
        )
        .await;
        let refused = connection
            .upload(TransferPurpose::Document, b"{}")
            .await
            .expect_err("begin refusal propagates");
        assert!(matches!(
            refused,
            ClientError::Remote(body) if body.execution == Execution::NotExecuted
        ));
        let token = connection
            .upload(TransferPurpose::Document, b"{}")
            .await
            .expect("same session stays usable after clean begin refusal");
        assert_eq!(token.0.as_str(), TOKEN);
        drop(connection);
        assert_eq!(observed(peer).await.len(), 4);
    }

    // Silent peer stalling on begin, chunk, and finish times out without caller drop,
    // reports RequestOutcomeUnknown, retires both stream halves while connection is held,
    // and writes nothing further.
    for (replies, expected_written) in [
        (vec![], 1usize),
        (vec![handle(false)], 2usize),
        (vec![handle(false), ok(Value::Null)], 3usize),
    ] {
        let (_dir, mut connection, peer) = open(true, replies).await;
        let started = tokio::time::Instant::now();
        let err = connection
            .upload(TransferPurpose::ClipboardImage, b"png")
            .await
            .expect_err("silent transfer reply must time out");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= orch_proto::handshake::STOP_COMPLETION_TIMEOUT,
            "timeout must respect STOP_COMPLETION_TIMEOUT, got {elapsed:?}"
        );
        assert!(matches!(
            err,
            ClientError::Connection(crate::NoDaemon::NoDaemon {
                detail: orch_proto::error::NoDaemonDetail::RequestOutcomeUnknown,
                ..
            })
        ));
        assert_eq!(err.exit_code(), 7);
        // Peer sees EOF while `connection` is STILL HELD by caller (stream halves retired).
        let seen = observed(peer).await;
        assert_eq!(seen.len(), expected_written);
        // Subsequent call on the retained connection fails without writing.
        let after = connection
            .request(args::TaskGetArgs {
                id: Id::new("tsk_after_timeout").expect("task id"),
            })
            .await
            .expect_err("timed-out session stays poisoned");
        assert_eq!(after.exit_code(), 7);
    }
}
