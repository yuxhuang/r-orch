//! Protocol 3 reads that answer in `result_chunk` parts (issue 1091), inactive:
//! the client reassembles a bounded, complete and consistent stream or returns
//! nothing of it, and takes no parts for a change.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_client::protocol3::invoke_with_transport;
use orch_client::{ClientError, MAX_STREAMED_RESULT_BYTES, Project};
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, limits};
use orch_proto::handshake::{
    self, Caller, CallerKind, HandshakeReply, HelloFrame, SessionMode, Welcome,
};
use orch_proto::ndjson::{self, FrameReader};
use orch_proto::v3::{PROTOCOL, request::RequestFrame3, response::OkFrame3};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWriteExt as _, BufReader, DuplexStream};

const READS: &[&str] = &[
    r#"{"op":"task.get","args":{"id":"tsk_1"}}"#,
    r#"{"op":"goal.get","args":{"id":"goal_1"}}"#,
    r#"{"op":"agent.get","args":{"id":"agt_1"}}"#,
    r#"{"op":"team.get","args":{"id":"team_1"}}"#,
    r#"{"op":"run.get","args":{"id":"run_1"}}"#,
    r#"{"op":"context.get","args":{"key":"k"}}"#,
    r#"{"op":"task.list","args":{}}"#,
    r#"{"op":"goal.tasks","args":{"id":"goal_1"}}"#,
    r#"{"op":"goal.list","args":{}}"#,
    r#"{"op":"agent.list","args":{}}"#,
    r#"{"op":"team.list","args":{}}"#,
    r#"{"op":"context.list","args":{}}"#,
    r#"{"op":"run.list","args":{}}"#,
    r#"{"op":"message.list","args":{}}"#,
    r#"{"op":"message.inbox","args":{"agent_id":"agt_1"}}"#,
];

const READ: &str = r#"{"op":"task.get","args":{"id":"tsk_1"}}"#;

fn frame(req: &str) -> RequestFrame3 {
    RequestFrame3::parse(&format!(r#"{{"id":7,"req":{req}}}"#)).unwrap()
}

/// One private peer: the handshake, one request, then exactly these lines and
/// an end of stream.
fn peer(lines: Vec<Vec<u8>>) -> DuplexStream {
    let (client, server) = tokio::io::duplex(64 * 1024);
    tokio::spawn(async move {
        let (reader, mut writer) = tokio::io::split(server);
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader
            .read(handshake::MAX_HANDSHAKE_BYTES)
            .await
            .unwrap()
            .unwrap();
        let welcome = Welcome {
            protocol: PROTOCOL,
            binary: BoundedString::new(orch_proto::BINARY_VERSION).unwrap(),
            project_id: hello.hello.project_id,
            project_root: hello.hello.project_root,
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
        reader.read_line(MAX_FRAME_BYTES).await.unwrap().unwrap();
        for line in lines {
            // The client closes at the first line it refuses.
            if writer.write_all(&line).await.is_err() {
                return;
            }
        }
        let _ = writer.shutdown().await;
    });
    client
}

async fn invoke(req: &str, lines: Vec<Vec<u8>>) -> Result<OkFrame3, ClientError> {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let project = Project::discover(root.path(), None).unwrap();
    let caller = Caller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    };
    let mut wire = Some(peer(lines));
    invoke_with_transport(
        &project,
        &caller,
        SessionMode::Normal,
        frame(req),
        async || Ok(wire.take().expect("a read is dialed once")),
    )
    .await
}

fn line(value: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(value).unwrap();
    bytes.push(b'\n');
    bytes
}

fn part(n: u64, chunk: &[u8]) -> Value {
    json!({"id": 7, "part": {"n": n, "kind": "result_chunk", "data": STANDARD.encode(chunk)}})
}

fn hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn summary(raw: &[u8]) -> Value {
    json!({"id": 7, "commit_seq": 42, "ok": {
        "streamed": true, "encoding": "json_utf8", "bytes": raw.len(), "sha256": hex(raw)
    }})
}

/// `raw` as the daemon streams it.
fn stream(raw: &[u8]) -> Vec<Value> {
    let mut lines: Vec<Value> = (0..)
        .zip(raw.chunks(limits::MAX_CHUNK_BYTES))
        .map(|(n, chunk)| part(n, chunk))
        .collect();
    lines.push(summary(raw));
    lines
}

fn lines(values: &[Value]) -> Vec<Vec<u8>> {
    values.iter().map(line).collect()
}

/// A JSON string of exactly `len` bytes.
fn payload(len: usize) -> Vec<u8> {
    let mut raw = vec![b'a'; len];
    raw[0] = b'"';
    raw[len - 1] = b'"';
    raw
}

fn assert_unusable(result: Result<OkFrame3, ClientError>, what: &str) {
    match result {
        Ok(_) => panic!("{what}: an unusable stream was returned as a result"),
        Err(error) => assert_eq!(error.exit_code(), 7, "{what}: {error}"),
    }
}

#[tokio::test]
async fn every_read_reassembles_a_streamed_result_byte_for_byte() {
    // Escapes and multibyte text cross the chunk boundaries.
    let value = json!({"text": "é\"\\\n\u{1}".repeat(120_000), "revision": 3});
    let raw = serde_json::to_vec(&value).unwrap();
    assert!(raw.len() > MAX_FRAME_BYTES);
    for read in READS {
        let ok = invoke(read, lines(&stream(&raw))).await.unwrap();
        assert_eq!(ok.ok.get().as_bytes(), raw, "{read}");
        assert_eq!(ok.commit_seq, 42);
        assert_eq!(ok.id.0.get(), 7);
        assert!(!ok.replayed && !ok.result_truncated);
    }
}

#[tokio::test]
async fn an_inline_read_is_returned_as_before() {
    // A top-level `streamed` key is reserved for the summary of a stream; only a
    // nested one is data.
    for body in [
        json!(null),
        json!({"value": {"streamed": true}}),
        json!([1, 2]),
    ] {
        let reply = json!({"id": 7, "commit_seq": 1, "ok": body});
        let ok = invoke(READ, vec![line(&reply)]).await.unwrap();
        assert_eq!(serde_json::from_str::<Value>(ok.ok.get()).unwrap(), body);
    }
}

#[tokio::test]
async fn an_invalid_or_incomplete_stream_is_never_a_result() {
    let raw = payload(3 * limits::MAX_CHUNK_BYTES);
    let good = stream(&raw);
    assert_eq!(good.len(), 4);
    invoke(READ, lines(&good)).await.unwrap();

    let with = |index: usize, pointer: &str, value: Value| {
        let mut changed = good.clone();
        *changed[index].pointer_mut(pointer).unwrap() = value;
        lines(&changed)
    };
    let without = |index: usize| {
        let mut changed = good.clone();
        changed.remove(index);
        lines(&changed)
    };
    let mut repeated = good.clone();
    repeated.insert(1, good[0].clone());
    let mut swapped = good.clone();
    swapped.swap(0, 1);
    let mut padded = good.clone();
    padded.insert(3, part(3, b""));
    let mut flagged = good.clone();
    flagged[3]["replayed"] = json!(true);
    let mut truncated = flagged.clone();
    truncated[3]["result_truncated"] = json!(true);
    truncated[3]["ok"] = Value::Null;
    let mut inline = good.clone();
    inline[3] = json!({"id": 7, "commit_seq": 42, "ok": {"revision": 1}});
    let oversized_chunk = payload(limits::MAX_CHUNK_BYTES + 1);
    let not_json = vec![b'{'; 2 * limits::MAX_CHUNK_BYTES];
    let too_deep = [vec![b'['; 65], vec![b']'; 65]].concat();

    for (what, sent) in [
        ("a part of another request", with(1, "/id", json!(8))),
        ("a first part numbered 1", with(0, "/part/n", json!(1))),
        ("a gap", with(1, "/part/n", json!(2))),
        ("a part twice", lines(&repeated)),
        ("parts out of order", lines(&swapped)),
        (
            "another kind of part",
            with(1, "/part/kind", json!("event")),
        ),
        (
            "data that is no string",
            with(1, "/part/data", json!({"data_base64": "YQ=="})),
        ),
        (
            "data that is no base64",
            with(1, "/part/data", json!("****")),
        ),
        // The digest and length still agree: only the chunk itself is wrong.
        ("an empty chunk", lines(&padded)),
        ("a lost part", without(1)),
        ("a lost last part", without(2)),
        (
            "a wrong digest",
            with(3, "/ok/sha256", json!(hex(b"other"))),
        ),
        ("a wrong length", with(3, "/ok/bytes", json!(raw.len() - 1))),
        (
            "a summary that says it is not streamed",
            with(3, "/ok/streamed", json!(false)),
        ),
        ("another encoding", with(3, "/ok/encoding", json!("utf16"))),
        ("a terminal of another request", with(3, "/id", json!(8))),
        ("a replayed read", lines(&flagged)),
        ("a truncated read", lines(&truncated)),
        ("parts closed by an inline result", lines(&inline)),
        ("an end of stream before the terminal", without(3)),
        ("a summary with no parts", vec![line(&good[3])]),
        (
            "a chunk over 256 KiB",
            lines(&[part(0, &oversized_chunk), summary(&oversized_chunk)]),
        ),
        ("bytes that are not JSON", lines(&stream(&not_json))),
        ("JSON nested too deep", lines(&stream(&too_deep))),
    ] {
        assert_unusable(invoke(READ, sent).await, what);
    }
}

#[tokio::test]
async fn a_refusal_after_parts_returns_the_refusal_and_none_of_the_parts() {
    let refusal = json!({"id": 7, "err": ErrorBody::new(
        ErrorCode::General, "refused", Execution::NotExecuted
    )});
    let sent = lines(&[part(0, b"\"a"), refusal]);
    let Err(ClientError::Remote(error)) = invoke(READ, sent).await else {
        panic!("expected the daemon's refusal");
    };
    assert_eq!(error.message.as_str(), "refused");
}

#[tokio::test]
async fn a_change_takes_no_parts() {
    let raw = payload(16);
    for change in [
        r#"{"op":"task.cancel","args":{"id":"tsk_1"}}"#,
        r#"{"op":"context.set","args":{"key":"k","value":"v"}}"#,
        r#"{"op":"task.delete","args":{"id":"tsk_1"}}"#,
    ] {
        assert_unusable(invoke(change, lines(&stream(&raw))).await, change);
    }
}

#[tokio::test]
async fn a_streamed_result_is_bounded_at_the_ceiling() {
    assert_eq!(MAX_STREAMED_RESULT_BYTES, 96 * 1024 * 1024);
    for len in [MAX_STREAMED_RESULT_BYTES - 1, MAX_STREAMED_RESULT_BYTES] {
        let raw = payload(len);
        let ok = invoke(READ, lines(&stream(&raw))).await.unwrap();
        assert_eq!(ok.ok.get().len(), len);
    }
    // The part that crosses the ceiling is refused before any terminal frame.
    let raw = payload(MAX_STREAMED_RESULT_BYTES + 1);
    assert_unusable(
        invoke(READ, lines(&stream(&raw))).await,
        "one byte over the ceiling",
    );
}
