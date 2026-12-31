//! The six definition applies as the commands send them over protocol 3, to a
//! scripted peer in an invented project.

use super::rpc::Rpc;
use crate::document_input::MutationKind;
use orch_client::lane::Connection;
use orch_client::{ClientConfig, ClientError};
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::frame::{MAX_FRAME_BYTES, limits};
use orch_proto::handshake::{
    Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, SessionMode, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::ops::args;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{BufReader, DuplexStream};
use tokio::task::JoinHandle;

const TOKEN: &str = "invented-transfer";

pub(crate) type Peer = JoinHandle<Vec<Value>>;

fn reply_to(request: &Value) -> Value {
    let stamp = "2026-01-01T00:00:00.000Z";
    match request["req"]["op"].as_str().expect("operation") {
        "transfer.begin" => json!({"token": TOKEN, "sealed": false}),
        "transfer.chunk" => Value::Null,
        "transfer.finish" => json!({"token": TOKEN, "sealed": true}),
        "task.definition.apply" => json!({
            "revision": 2, "id": "tsk_apply", "title": "Edited", "description": "",
            "status": "todo", "priority": 2, "labels": [], "depends_on": [],
            "created_at": stamp, "updated_at": stamp, "attempts": 0, "max_attempts": 3
        }),
        "agent.definition.apply" => json!({
            "agent": {
                "revision": 2, "id": "agt_apply", "name": "builder", "adapter": "shell",
                "config": {}, "status": "idle",
                "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                          "total_runtime_ms": 0}
            },
            "diagnostics": []
        }),
        "config.definition.apply" => json!({
            "document": "{}", "digest": "invented-digest", "agent_limit_source": "default"
        }),
        "org.template.definition.apply" => {
            json!({"schema_version": 1, "name": "invented", "lead": "builder"})
        }
        "org.template.agent.add" | "org.template.agent.definition.apply" => {
            json!({"name": "builder", "role": "builder"})
        }
        other => panic!("unscripted operation {other}"),
    }
}

/// Answer every request until the client leaves, or hang up instead of
/// answering the first `lose`.
async fn script(stream: DuplexStream, lose: Option<&'static str>) -> Vec<Value> {
    let (read, mut write) = tokio::io::split(stream);
    let mut read = FrameReader::new(BufReader::new(read));
    let hello = read
        .read_line(MAX_HANDSHAKE_BYTES)
        .await
        .expect("read hello")
        .expect("hello");
    let hello: HelloFrame = serde_json::from_slice(&hello).expect("decode hello");
    assert_eq!(hello.hello.protocol, orch_proto::v3::PROTOCOL);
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
    while let Some(line) = read.read_line(MAX_FRAME_BYTES).await.expect("read request") {
        let request: Value = serde_json::from_slice(&line).expect("decode request");
        requests.push(request.clone());
        if lose.is_some_and(|op| request["req"]["op"] == op) {
            break;
        }
        let reply = json!({"id": request["id"], "ok": reply_to(&request), "commit_seq": 7});
        write_frame(&mut write, &reply, MAX_FRAME_BYTES)
            .await
            .expect("write reply");
    }
    requests
}

/// A protocol-3 session on a project of its own, and the peer behind it.
pub(crate) async fn open(lose: Option<&'static str>) -> (tempfile::TempDir, Connection, Peer) {
    let dir = tempfile::tempdir().expect("invented project");
    std::fs::create_dir(dir.path().join(".orchestry")).expect("state directory");
    std::fs::write(dir.path().join(".orch-project"), "proj_apply_fixture\n")
        .expect("invented pointer");
    let caller = Caller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    };
    let project = ClientConfig {
        cwd: dir.path().to_path_buf(),
        project_root: Some(dir.path().to_path_buf()),
        socket: None,
        test_socket_root: None,
        caller: caller.clone(),
        mode: SessionMode::Normal,
        agent_context: false,
    }
    .project()
    .expect("discover invented project");
    let (client, server) = tokio::io::duplex(4 * MAX_FRAME_BYTES);
    let peer = tokio::spawn(script(server, lose));
    let connection = Connection::from_stream(project, client, caller, SessionMode::Normal)
        .await
        .expect("open protocol 3 connection");
    (dir, connection, peer)
}

pub(crate) async fn observed(peer: Peer) -> Vec<Value> {
    tokio::time::timeout(Duration::from_secs(5), peer)
        .await
        .expect("the peer sees the client leave")
        .expect("the peer finishes")
}

pub(crate) fn operations(seen: &[Value]) -> Vec<&str> {
    seen.iter()
        .map(|frame| frame["req"]["op"].as_str().expect("operation"))
        .collect()
}

/// One upload of two chunks, then the apply that consumes it, unkeyed.
pub(crate) fn assert_uploaded(seen: &[Value], consumer: &str) {
    assert_eq!(
        operations(seen),
        [
            "transfer.begin",
            "transfer.chunk",
            "transfer.chunk",
            "transfer.finish",
            consumer
        ]
    );
    let apply = &seen[4];
    assert!(apply.get("key").is_none(), "{consumer} carried a key");
    let args = &apply["req"]["args"];
    let input = if consumer == "org.template.agent.add" {
        &args["input"]
    } else {
        &args["definition"]["input"]
    };
    assert_eq!(input["input_transfer"], TOKEN);
    assert!(input["document"].is_null());
}

/// Above every command's inline threshold, and two chunks long.
pub(crate) fn large() -> Value {
    json!({"description": "x".repeat(limits::MAX_CHUNK_BYTES + 1)})
}

fn rpc(dir: &tempfile::TempDir, connection: Connection) -> Rpc {
    Rpc::from_connection(PathBuf::from(dir.path()), connection)
}

/// Send one document through the command path that serves `op`.
async fn apply(engine: &Rpc, op: &str, input: &Value) -> orch_core::Result<()> {
    let source = |error: orch_core::Error| error;
    let kind = MutationKind::Patch;
    let selector = || -> args::TemplateSelector {
        serde_json::from_value(json!({"name": "invented"})).expect("selector")
    };
    let definition = |input| args::DefinitionInput {
        input,
        kind: args::MutationKind::Patch,
        base_digest: None,
    };
    match op {
        "task.definition.apply" => {
            super::task::apply_definition(engine, "tsk_apply", input, kind, &source)
                .await
                .map(drop)
        }
        "agent.definition.apply" => {
            super::agent::apply_definition(engine, "agt_apply", input, kind, &source)
                .await
                .map(drop)
        }
        "config.definition.apply" => super::config::apply_definition(engine, input, kind, &source)
            .await
            .map(drop),
        "org.template.definition.apply" => {
            super::org_template::document_request(engine, input, |input| {
                args::OrgTemplateDefinitionApplyArgs {
                    selector: selector(),
                    definition: definition(input),
                }
            })
            .await
            .map(drop)
        }
        "org.template.agent.add" => super::org_template::document_request(engine, input, |input| {
            args::OrgTemplateAgentAddArgs {
                selector: selector(),
                input,
            }
        })
        .await
        .map(drop),
        "org.template.agent.definition.apply" => {
            super::org_template::document_request(engine, input, |input| {
                args::OrgTemplateAgentDefinitionApplyArgs {
                    selector: selector(),
                    agent: "builder".to_owned().try_into().expect("agent name"),
                    definition: definition(input),
                }
            })
            .await
            .map(drop)
        }
        other => panic!("not an apply: {other}"),
    }
}

const APPLIES: [&str; 6] = [
    "task.definition.apply",
    "agent.definition.apply",
    "config.definition.apply",
    "org.template.definition.apply",
    "org.template.agent.add",
    "org.template.agent.definition.apply",
];

#[tokio::test]
async fn a_large_document_is_uploaded_and_applied_on_one_protocol_3_session() {
    for op in APPLIES {
        let (dir, connection, peer) = open(None).await;
        let engine = rpc(&dir, connection);
        apply(&engine, op, &large()).await.expect(op);
        drop(engine);
        // The peer accepts one connection, so every frame is from it.
        assert_uploaded(&observed(peer).await, op);
    }
}

#[tokio::test]
async fn only_an_inline_task_or_agent_definition_carries_a_key() {
    for op in APPLIES {
        let (dir, connection, peer) = open(None).await;
        let engine = rpc(&dir, connection);
        apply(&engine, op, &json!({})).await.expect(op);
        drop(engine);
        let seen = observed(peer).await;
        assert_eq!(operations(&seen), [op]);
        let keyed = matches!(op, "task.definition.apply" | "agent.definition.apply");
        assert_eq!(seen[0].get("key").is_some(), keyed, "{op}");
    }
}

#[tokio::test]
async fn a_lost_apply_reply_is_unknown_and_nothing_is_sent_again() {
    for op in APPLIES {
        for input in [json!({}), large()] {
            let (dir, connection, peer) = open(Some(op)).await;
            let engine = rpc(&dir, connection);
            let error = apply(&engine, op, &input).await.expect_err(op);
            let client = super::rpc::recover_client_error(&error).expect("client error");
            assert!(
                matches!(client, ClientError::Connection(_)) && client.exit_code() == 7,
                "{op}: {client:?}"
            );
            drop(engine);
            let seen = observed(peer).await;
            let applies = operations(&seen).iter().filter(|seen| **seen == op).count();
            assert_eq!(applies, 1, "{op}");
            assert_eq!(operations(&seen).last(), Some(&op));
        }
    }
}
