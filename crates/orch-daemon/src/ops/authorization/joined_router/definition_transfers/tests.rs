use std::path::Path;
use std::sync::atomic::Ordering;

use orch_core::store::{Entity, EntityKind, Lane, Storage, StorageExt};
use orch_infra::sqlite::SqliteStorage;
use orch_proto::handshake::{CallerKind, SessionMode};
use serde_json::{Value, json};

use super::super::super::joined_changes::{AdmittedChange, agent_changes};
use super::super::tests::{
    assert_upload_refusal, daemon_over, decoded, frame, joined_session, lost_receipt, owner,
    owner_of, terminal, upload_bytes, upload_call, with_database,
};
use super::super::*;
use crate::ops::authorization::tests::session;
use crate::session::joined;

const OPERATIONS: [(&str, &str); 2] = [
    ("task.definition.apply", "tsk_one"),
    ("agent.definition.apply", "agt_one"),
];
const CHANGED: &str = "authored definition changed; fetch it again before applying";
const GONE: &str = "transfer does not exist or expired";

/// One task and one agent in an invented database, behind a runtime that only
/// reads and writes its rows.
async fn seeded(root: &Path) -> (Arc<super::super::tests::Refusing>, Arc<SqliteStorage>) {
    let host = with_database(root);
    let storage = Arc::clone(host.storage.as_ref().expect("invented database"));
    let project = root.to_str().expect("the fixture path is UTF-8");
    let task = serde_json::from_value(json!({
        "id": "tsk_one", "title": "before", "description": "", "status": "todo",
        "priority": 2, "labels": [], "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z", "attempts": 0, "max_attempts": 3
    }))
    .expect("the invented task is valid");
    let agent = serde_json::from_value(json!({
        "id": "agt_one", "name": "before", "status": "idle", "adapter": "claude", "config": {},
        "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0}
    }))
    .expect("the invented agent is valid");
    storage
        .transaction(owner_of(project), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .expect("seed the invented project");
    (Arc::new(host), storage)
}

/// The task title or agent name as stored.
async fn stored(storage: &SqliteStorage, project: &str, id: &str) -> String {
    let kind = if id.starts_with("tsk_") {
        EntityKind::Task
    } else {
        EntityKind::Agent
    };
    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("read the invented project");
    let row = snapshot.get(kind, id).await.expect("read the row");
    match row.expect("the seeded row remains").entity {
        Entity::Task(task) => task.title,
        Entity::Agent(agent) => agent.name,
        _ => panic!("a task or an agent"),
    }
}

fn document(op: &str, value: &str) -> Vec<u8> {
    let field = if op.starts_with("task.") {
        "title"
    } else {
        "name"
    };
    json!({ field: value }).to_string().into_bytes()
}

fn apply(id: &str, input: Value) -> Value {
    json!({"id": id, "definition": {"kind": "patch", "input": input}})
}

fn uploaded(format: &str, token: &Value) -> Value {
    json!({"format": format, "input_transfer": token})
}

#[tokio::test]
async fn a_transferred_definition_is_consumed_once_by_the_session_that_uploaded_it() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let (host, storage) = seeded(root.path()).await;
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");
    let (other, _channel) = joined_session();
    let mut second = requests::bind(&other, &daemon).expect("bind a second session");
    let readonly = session(CallerKind::Cli, SessionMode::ReadOnly);
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };

    for (op, id) in OPERATIONS {
        let token = upload_bytes(&mut requests, &document(op, "transferred")).await;
        let args = apply(id, uploaded("json", &token));

        let denied = admit_route(
            &facts,
            &readonly,
            Some(&owner(&readonly, project)),
            &frame(op, &args.to_string()),
        )
        .expect_err("read-only cannot apply a definition");
        assert_eq!(denied.code, ErrorCode::NotPermitted, "{op}");
        assert_eq!(denied.execution, Execution::NotExecuted, "{op}");
        let foreign = upload_call(&mut second, op, args.clone()).await;
        assert_upload_refusal(&foreign, GONE);
        let keyed = decoded(
            &json!({"id": 1, "key": "invented-change-key", "req": {"op": op, "args": args}})
                .to_string(),
        );
        let refused = terminal(joined::Requests::accept(&mut requests, keyed).await);
        assert_upload_refusal(
            &refused,
            "a request key cannot be used with a definition input transfer",
        );
        let mut both = args.clone();
        both["definition"]["input"]["document"] = json!("{}");
        let refused = upload_call(&mut requests, op, both).await;
        assert_upload_refusal(&refused, "supply exactly one document or input_transfer");
        assert_eq!(stored(&storage, project, id).await, "before", "{op}");

        // None of those took the upload.
        let applied = upload_call(&mut requests, op, args.clone()).await;
        assert!(applied.get("ok").is_some(), "{op}: {applied}");
        assert_eq!(stored(&storage, project, id).await, "transferred", "{op}");
        assert_upload_refusal(&upload_call(&mut requests, op, args).await, GONE);
    }

    // 1.0 refuses a peer address before it reads the upload.
    let (op, _) = OPERATIONS[1];
    let token = upload_bytes(&mut requests, &document(op, "again")).await;
    let peer = upload_call(
        &mut requests,
        op,
        apply("agt_one@invented", uploaded("json", &token)),
    )
    .await;
    assert_upload_refusal(&peer, "id: remote agents cannot be mutated");
    let applied = upload_call(
        &mut requests,
        op,
        apply("agt_one", uploaded("json", &token)),
    )
    .await;
    assert!(applied.get("ok").is_some(), "{applied}");
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn transferred_and_inline_definitions_fail_alike_and_reading_precedes_staleness() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let (host, storage) = seeded(root.path()).await;
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");

    for (op, id) in OPERATIONS {
        let good = String::from_utf8(document(op, "after")).expect("a UTF-8 document");
        for (format, text, stale, message) in [
            ("json", "{", false, Some("invalid JSON")),
            ("json", "{", true, Some("invalid JSON")),
            (
                "json",
                "[]",
                true,
                Some("document root: expected an object"),
            ),
            ("yaml", "name: [", false, None),
            ("json", good.as_str(), true, Some(CHANGED)),
        ] {
            let case = format!("{op} {format} {text} stale={stale}");
            let token = upload_bytes(&mut requests, text.as_bytes()).await;
            let mut transferred = apply(id, uploaded(format, &token));
            let mut inline = apply(id, json!({"format": format, "document": text}));
            if stale {
                transferred["definition"]["base_digest"] = json!("0");
                inline["definition"]["base_digest"] = json!("0");
            }
            let transferred_reply = upload_call(&mut requests, op, transferred.clone()).await;
            let inline_reply = upload_call(&mut requests, op, inline).await;
            let error = &transferred_reply["err"];
            assert_eq!(error, &inline_reply["err"], "{case}");
            assert_eq!(error["execution"], "not_executed", "{case}");
            if let Some(message) = message {
                let actual = error["message"].as_str().expect("a message");
                assert!(actual.starts_with(message), "{case}: {actual}");
            }
            // The upload was read before any of this was known.
            let again = upload_call(&mut requests, op, transferred).await;
            assert_upload_refusal(&again, GONE);
            assert_eq!(stored(&storage, project, id).await, "before", "{case}");
        }
    }

    let image = upload_call(
        &mut requests,
        "transfer.begin",
        json!({"purpose": "clipboard_image", "total_bytes": 8}),
    )
    .await;
    for (op, id) in OPERATIONS {
        let unsealed = apply(id, uploaded("json", &image["ok"]["token"]));
        let refused = upload_call(&mut requests, op, unsealed).await;
        assert_upload_refusal(&refused, "transfer is not sealed");
        let unknown = apply(id, uploaded("json", &json!("tok_invented")));
        assert_upload_refusal(&upload_call(&mut requests, op, unknown).await, GONE);
    }
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn a_cancelled_definition_keeps_its_upload_and_a_lost_receipt_is_unknown() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let (host, storage) = seeded(root.path()).await;
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let authenticated = owner(&base, project);

    for (op, id) in OPERATIONS {
        let token = upload_bytes(&mut requests, &document(op, "committed")).await;
        let args = apply(id, uploaded("json", &token));
        let request = frame(op, &args.to_string());

        for cancelled in [true, false] {
            base.cancelled.store(cancelled, Ordering::SeqCst);
            let commit = |caller, work| async {
                storage
                    .retained_write(caller, Lane::Entities, None)
                    .attempt(work)
                    .await
                    .expect("the fixture has a receipt")
                    .result
                    .expect("the fixture committed the write");
                Err(lost_receipt())
            };
            let result = if op == "task.definition.apply" {
                AdmittedChange::admit(&facts, &base, Some(&authenticated), &request)
                    .expect("the owner is admitted")
                    .run_task_definition_transfer(&host.staging(), commit)
                    .await
                    .map(drop)
            } else {
                agent_changes::run_with_staging(
                    &facts,
                    &base,
                    Some(&authenticated),
                    &request,
                    Some(&host.staging()),
                    commit,
                )
                .await
                .map(drop)
            };
            let error = result.expect_err("cancelled, or committed without a receipt");
            if cancelled {
                assert_eq!(
                    error.message.as_str(),
                    "request cancelled before execution",
                    "{op}"
                );
                assert_eq!(error.execution, Execution::NotExecuted, "{op}");
                assert_eq!(stored(&storage, project, id).await, "before", "{op}");
            } else {
                // The cancelled attempt left the upload for this one.
                assert_eq!(error.execution, Execution::Unknown, "{op}: {error:?}");
                assert_eq!(stored(&storage, project, id).await, "committed", "{op}");
            }
        }
        assert_upload_refusal(&upload_call(&mut requests, op, args).await, GONE);
    }
    storage.close().await.expect("close invented storage");
}
