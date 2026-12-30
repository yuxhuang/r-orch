use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use orch_core::store::{Entity, EntityKind, Lane, Storage, StorageExt};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::{InboundStatus, RemoteConfig, RemoteStatus};
use orch_infra::sqlite::{AttachmentRead, DeletionExclusion};
use orch_infra::storage::{paths::Paths, remote::FileRemoteStore};
use serde_json::{Value, json};

use super::super::tests::{
    Refusing, change_error, decoded, frame, lost_receipt, owner_of, run_frame, with_database,
};
use super::super::{ErrorBody, ErrorCode, Execution, Reply, RequestFrame3};

#[tokio::test]
async fn peer_stop_refuses_before_admission_and_attached_create_needs_scratch_first() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let registry = seed_offline(root.path()).await;
    assert_eq!(registry.list().await.expect("read the registry").len(), 1);
    for address in ["agt_one@invented", "agt_one@missing"] {
        let host = Refusing::default();
        let args = json!({"id": address});
        let reply = call(project, &host, frame("agent.stop", &args.to_string())).await;
        assert_eq!(
            change_error(reply),
            ErrorBody::new(
                ErrorCode::InvalidArguments,
                "peer agent stop is unavailable",
                Execution::NotExecuted,
            )
        );
        assert!(host.calls().is_empty(), "stop did not reach the runtime");
        // This host also refuses to supply a peer path.
    }

    let runtime = Refusing::default();
    let args = serde_json::json!({
        "title": "invented",
        "assignee": "agt_one@invented",
        "attachments": [orch_proto::path::WirePath::new(root.path().join("invented.txt"))
            .expect("an invented attachment path")],
    });
    let reply = run_frame(project, &runtime, frame("task.create", &args.to_string()))
        .await
        .expect("the attachment refusal has a change envelope");
    assert_eq!(
        change_error(reply),
        ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        )
    );
    assert_eq!(runtime.calls(), ["open_staging"]);
}

#[tokio::test]
async fn peer_agent_get_still_uses_only_the_joined_read() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let runtime = Refusing::failing(lost_receipt);
    let error = run_frame(
        project,
        &runtime,
        frame("agent.get", r#"{"id":"agt_one@invented"}"#),
    )
    .await
    .expect_err("the joined snapshot failed");
    assert_eq!(
        error,
        ErrorBody {
            execution: Execution::NotExecuted,
            ..crate::ops::authorization::joined_reads::native_error(lost_receipt())
        }
    );
    assert_eq!(runtime.calls(), ["read"]);
}

const AT: &str = "2026-01-01T00:00:00.000Z";

async fn seed_offline(root: &Path) -> FileRemoteStore {
    let store = FileRemoteStore::new(Paths::new(root));
    let addr = "127.0.0.1:7690";
    store
        .add(RemoteConfig {
            alias: "invented".into(),
            addr: addr.into(),
            added_at: AT.into(),
        })
        .await
        .expect("register a synthetic peer");
    let mut agent = make_agent();
    agent.id = "agt_one".into();
    agent.name = "worker".into();
    let mut collision = make_agent();
    collision.id = "agt_collision".into();
    collision.name = "agt_one".into();
    store
        .write_status(&RemoteStatus {
            alias: "invented".into(),
            addr: addr.into(),
            online: false,
            last_seen: None,
            last_error: None,
            peer_name: None,
            instance_id: None,
            os: None,
            agents: vec![collision, agent],
            peer_version: None,
            link_state: Default::default(),
            next_retry_at: None,
            attempts: 0,
        })
        .await
        .expect("cache the synthetic offline roster");
    store
}

fn request(op: &str, key: &str, args: Value) -> RequestFrame3 {
    decoded(&json!({"id": 1, "key": key, "req": {"op": op, "args": args}}).to_string())
}

async fn call(project: &str, host: &Refusing, request: RequestFrame3) -> Reply {
    Box::pin(run_frame(project, host, request))
        .await
        .expect("the admitted request has a reply")
}

fn success(reply: Reply) -> Value {
    let Reply::Change(line) = reply else {
        panic!("expected a change reply");
    };
    let reply: Value = serde_json::from_slice(&line).expect("decode the change reply");
    assert!(reply.get("ok").is_some(), "{reply}");
    reply
}

fn refused(reply: Reply, diagnostic: &str) {
    let error = change_error(reply);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert!(error.message.as_str().contains(diagnostic), "{error:?}");
}

#[tokio::test]
async fn qualified_create_keeps_original_key_and_validation_with_an_offline_registry() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let registry = seed_offline(root.path()).await;
    let host = with_database(root.path());
    let create = |key, args| request("task.create", key, args);
    let args = json!({"title": "Synthetic task", "assignee": "worker@invented"});

    let first = success(call(project, &host, create("create-by-name-key", args.clone())).await);
    assert_eq!(first["ok"]["assignee"], "agt_one@invented");
    let by_id = success(
        call(
            project,
            &host,
            create(
                "create-by-id-key-1",
                json!({
                    "title": "Synthetic ID match", "assignee": "agt_one@invented",
                }),
            ),
        )
        .await,
    );
    assert_eq!(by_id["ok"]["assignee"], "agt_one@invented");

    let stale = registry
        .read_status("invented")
        .await
        .expect("read cached status")
        .expect("the offline status exists");
    registry
        .remove("invented")
        .await
        .expect("remove the synthetic alias");
    registry
        .write_status(&stale)
        .await
        .expect("leave a stale snapshot without its registration");
    let replay = success(call(project, &host, create("create-by-name-key", args.clone())).await);
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["ok"], first["ok"]);
    let mismatch = call(
        project,
        &host,
        create(
            "create-by-name-key",
            json!({
                "title": "Synthetic task", "assignee": "agt_one@invented",
            }),
        ),
    )
    .await;
    assert_eq!(change_error(mismatch).code, ErrorCode::Conflict);
    refused(
        call(project, &host, create("create-stale-key-1", args)).await,
        "Unknown remote agent",
    );
    refused(call(project, &host, create("create-depends-key", json!({
        "title": "Synthetic task", "assignee": "worker@invented", "depends_on": ["tsk_missing"],
    }))).await, "Unknown depends_on task ID");
    refused(call(project, &host, create("create-reserved-key", json!({
        "title": "Synthetic mirror", "assignee": "worker@invented", "labels": ["remote-ctl:invented"],
    }))).await, "no joined handler");
    host.storage
        .as_ref()
        .expect("fixture storage")
        .close()
        .await
        .expect("close the database");
}

#[tokio::test]
async fn qualified_message_uses_alias_even_without_roster_and_preserves_validation_order() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let registry = seed_offline(root.path()).await;
    registry
        .write_inbound(&InboundStatus {
            controller_name: "controller".into(),
            instance_id: "synthetic-instance".into(),
            connected_since: AT.into(),
            agents: Vec::new(),
            controller_version: None,
        })
        .await
        .expect("write a synthetic inbound status");
    let host = with_database(root.path());
    let send = |key: &str, args| request("message.send", key, args);
    let args =
        json!({"from_agent_id": "cli", "to_agent_id": "agt_missing@invented", "body": "offline"});
    let first = success(call(project, &host, send("send-offline-key-1", args.clone())).await);
    let message = &first["ok"][0];
    assert_eq!(message["to_agent_id"], "agt_missing@invented");
    assert_eq!(message["from_agent_id"], "cli");
    assert_eq!(message["status"], "pending");
    let storage = host.storage.as_ref().expect("fixture storage");
    let view = storage
        .read(owner_of(project))
        .await
        .expect("read the invented project");
    assert!(
        view.get(
            EntityKind::Message,
            message["id"].as_str().expect("message id")
        )
        .await
        .expect("read the message")
        .is_some()
    );
    drop(view);

    let inbound = success(call(project, &host, send("send-inbound-key-1", json!({
        "from_agent_id": "cli", "to_agent_id": "agt_missing@controller", "body": "inbound",
    }))).await);
    assert_eq!(inbound["ok"][0]["to_agent_id"], "agt_missing@controller");
    registry
        .remove("invented")
        .await
        .expect("remove the invented alias");
    let replay = success(call(project, &host, send("send-offline-key-1", args.clone())).await);
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["ok"], first["ok"]);
    let mut mismatch = args.clone();
    mismatch["body"] = json!("different body");
    assert_eq!(
        change_error(call(project, &host, send("send-offline-key-1", mismatch)).await).code,
        ErrorCode::Conflict
    );
    refused(
        call(project, &host, send("send-removed-key-1", args)).await,
        "Recipient agent not found",
    );
    for (index, from, to, body, ttl, diagnostic) in [
        (
            0,
            "agt_unknown",
            "agt_missing@invented",
            " ",
            0,
            "Message body is required",
        ),
        (
            1,
            "agt_unknown",
            "agt_missing@invented",
            "body",
            0,
            "TTL must be between",
        ),
        (
            2,
            "agt_unknown",
            "agt_missing@invented",
            "body",
            1,
            "Sender agent not found",
        ),
        (
            3,
            "cli",
            "agt_missing@controller@other",
            "body",
            1,
            "Recipient agent not found",
        ),
    ] {
        refused(
            call(
                project,
                &host,
                send(
                    &format!("send-validation-{index}"),
                    json!({
                        "from_agent_id": from, "to_agent_id": to, "body": body, "ttl_ms": ttl,
                    }),
                ),
            )
            .await,
            diagnostic,
        );
    }
    assert!(host.calls().iter().all(|call| *call == "write"));
    storage.close().await.expect("close the database");
}

#[test]
fn attached_qualified_create_publishes_only_after_preflight() {
    // The debug router and ordinary attachment opener share this fixture's
    // thread. Give their combined stack the same budget as the joined fixtures.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build the attachment test runtime");
            runtime.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(10),
                    Box::pin(exercise_attached_qualified_create()),
                )
                .await
                .expect("the synthetic attached change settles");
            });
        })
        .expect("start the attachment test thread")
        .join()
        .expect("complete the attachment test");
}

async fn exercise_attached_qualified_create() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let registry = seed_offline(root.path()).await;
    let mut host = with_database(root.path());
    host.peer_attachment_exclusion = Some(DeletionExclusion::default());
    let path = root.path().join("note.txt");
    let bytes = b"invented attachment content";
    std::fs::write(&path, bytes).expect("seed a synthetic source file");
    let source = orch_proto::path::WirePath::new(&path).expect("encode the synthetic source");
    let create = |key, address| {
        request(
            "task.create",
            key,
            json!({
                "title": "Synthetic attached task", "assignee": address, "attachments": [source],
            }),
        )
    };
    refused(
        call(
            project,
            &host,
            create("attach-unknown-key", "agt_one@missing"),
        )
        .await,
        "Unknown remote agent",
    );
    assert_eq!(
        host.calls(),
        ["open_staging", "disk_sampler", "check_attachment_names"]
    );

    let first = success(
        call(
            project,
            &host,
            create("attach-success-key", "worker@invented"),
        )
        .await,
    );
    assert_eq!(first["ok"]["assignee"], "agt_one@invented");
    assert_eq!(first["ok"]["attachments"], json!(["note.txt"]));
    let task = first["ok"]["id"].as_str().expect("created task ID");
    let storage = host.storage.as_ref().expect("fixture storage");
    assert_eq!(
        storage
            .read_attachment(owner_of(project), task, "note.txt")
            .await
            .expect("read the committed attachment")
            .0,
        AttachmentRead::Found(bytes.to_vec())
    );
    registry
        .remove("invented")
        .await
        .expect("remove the invented alias");
    std::fs::remove_file(&path).expect("retire the synthetic source");
    let replay = success(
        call(
            project,
            &host,
            create("attach-success-key", "worker@invented"),
        )
        .await,
    );
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["ok"], first["ok"]);
    assert_eq!(
        host.calls()
            .iter()
            .filter(|call| **call == "publish_sources")
            .count(),
        1
    );
    storage.close().await.expect("close the database");
}

#[tokio::test]
async fn qualified_assignment_keeps_observed_alias_and_checks_revision_in_writer() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let registry = seed_offline(root.path()).await;
    let mut host = with_database(root.path());
    let storage = Arc::clone(host.storage.as_ref().expect("fixture storage"));
    let task = make_task();
    let task_id = task.id.clone();
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(task)))
        })
        .await
        .expect("seed the task");
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    host.peer_write_gate = Some(Arc::clone(&gate));
    let assign = |key, expected| {
        request(
            "task.assign",
            key,
            json!({
                "id": task_id, "agent_id": "worker@invented", "expected_revision": expected,
            }),
        )
    };
    let saved = assign("assign-before-removal", 1);
    let (reply, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(call(project, &host, saved.clone()), async {
            gate.0.notified().await;
            registry
                .remove("invented")
                .await
                .expect("remove after writer admission");
            gate.1.notify_one();
        })
    })
    .await
    .expect("the observation and write are ordered");
    let first = success(reply);
    assert_eq!(first["ok"]["assignee"], "agt_one@invented");
    assert_eq!(first["ok"]["revision"], 2);
    host.peer_write_gate = None;
    let replay = success(call(project, &host, saved).await);
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["ok"], first["ok"]);

    seed_offline(root.path()).await;
    host.peer_write_gate = Some(Arc::clone(&gate));
    let edit = assign("assign-after-edit-key", 2);
    let (reply, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(call(project, &host, edit.clone()), async {
            gate.0.notified().await;
            let task_id = task_id.clone();
            storage
                .transaction(owner_of(project), Lane::Entities, move |unit| {
                    let row = unit
                        .get(EntityKind::Task, &task_id)?
                        .expect("the synthetic task");
                    let Entity::Task(mut task) = row.entity else {
                        panic!("expected a task")
                    };
                    task.title = "Concurrent edit".into();
                    unit.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })
                .await
                .expect("commit the revision change ahead of assignment");
            gate.1.notify_one();
        })
    })
    .await
    .expect("the revision change and assignment are ordered");
    let stale = change_error(reply);
    assert_eq!(
        (stale.code, stale.execution),
        (ErrorCode::StaleRevision, Execution::NotExecuted)
    );
    host.peer_write_gate = None;
    let retry = success(call(project, &host, assign("assign-after-edit-key", 3)).await);
    assert_ne!(
        retry["replayed"], true,
        "stale assignment left no key receipt"
    );
    assert_eq!(retry["ok"]["title"], "Concurrent edit");
    assert_eq!(retry["ok"]["revision"], 4);
    storage.close().await.expect("close the database");
}

#[tokio::test]
async fn registered_peer_agent_get_stays_not_found_even_with_a_matching_local_id() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    seed_offline(root.path()).await;
    let host = with_database(root.path());
    let storage = host.storage.as_ref().expect("fixture storage");
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            let mut agent = make_agent();
            agent.id = "agt_one".into();
            unit.create(Entity::Agent(Box::new(agent)))
        })
        .await
        .expect("seed a local agent with the same bare ID");
    let local = run_frame(project, &host, frame("agent.get", r#"{"id":"agt_one"}"#))
        .await
        .expect("the local agent is found");
    let Reply::Read(local) = local else {
        panic!("expected a read reply");
    };
    let body: Value = serde_json::from_slice(&local.lines().next().expect("a local reply"))
        .expect("decode the local row");
    assert_eq!(body["ok"]["agent"]["id"], "agt_one");
    let error = run_frame(
        project,
        &host,
        frame("agent.get", r#"{"id":"agt_one@invented"}"#),
    )
    .await
    .expect_err("direct protocol 3 does not project qualified agents");
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::NotFound, Execution::NotExecuted)
    );
    assert_eq!(host.calls(), ["read", "read"]);
    storage.close().await.expect("close the database");
}
