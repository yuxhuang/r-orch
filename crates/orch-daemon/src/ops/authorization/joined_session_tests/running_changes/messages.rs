//! Message writes through the joined writer, against invented SQLite rows.
//! Nothing here gives out work.

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::leases::Lease;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StorageExt,
};
use orch_domain::{
    DEFAULT_MESSAGE_TTL_MS, MAX_MESSAGE_TTL_MS, Message, MessageChannel, MessageStatus, Run,
};
use orch_infra::blob::BlobHash;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;
use serde_json::{Value, json};

use super::super::{ServedProject, holder, start, stop_and_reopen, within};
use super::goal::unexpected_writer;
use super::teams::{Fixture, NOW_TEXT, SEEDED, agent_row, request, team_row};
use super::{NOW, OTHER, assert_error, assert_no_intents, open_storage, owner};
use crate::ops::authorization::joined_changes::AdmittedChange;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{session, task};
use crate::ops::protocol3::Executed;

fn message_row(id: &str, to: &str) -> Entity {
    Entity::Message(Box::new(
        serde_json::from_value(json!({
            "id": id, "channel": "direct", "from_agent_id": "agt_sender",
            "to_agent_id": to, "subject": "seeded", "body": "seeded",
            "created_at": SEEDED, "status": "pending"
        }))
        .expect("the synthetic message is valid"),
    ))
}

const EVERY_MESSAGE: Filter = Filter::Messages {
    recipient: None,
    participant: None,
};

/// Positions, and so broadcast order, follow this order.
async fn fixture() -> Fixture {
    Fixture::new(
        vec![
            agent_row("agt_sender", "idle"),
            agent_row("agt_a", "idle"),
            agent_row("agt_b", "idle"),
            agent_row("agt_off", "disabled"),
            team_row("team_pair", "Pair", "agt_a"),
            message_row("msg_seeded", "agt_a"),
            message_row("msg_for_b", "agt_b"),
        ],
        vec![
            agent_row("agt_a", "idle"),
            agent_row("agt_foreign", "idle"),
            message_row("msg_seeded", "agt_a"),
        ],
    )
    .await
}

async fn run(fixture: &Fixture, request: &RequestFrame3) -> Result<Option<Executed>, ErrorBody> {
    fixture
        .admit(request)
        .run_message_change(|caller, work| fixture.runtime.write(caller, work))
        .await
}

async fn applied(fixture: &Fixture, request: &RequestFrame3) -> String {
    let Some(Executed::Applied(result)) = run(fixture, request)
        .await
        .expect("the message change settles")
    else {
        panic!("the message change must apply");
    };
    result
}

fn decoded(result: &str) -> Vec<Versioned<Message>> {
    serde_json::from_str(result).expect("the outcome is a list of versioned messages")
}

fn recipients(sent: &[Versioned<Message>]) -> Vec<&str> {
    sent.iter()
        .filter_map(|row| row.entity.to_agent_id.as_deref())
        .collect()
}

async fn refuses(fixture: &Fixture, request: &RequestFrame3, message: &str) {
    let outcome = run(fixture, request).await;
    let error = outcome.as_ref().expect_err("the change must be refused");
    assert_eq!(error.message.as_str(), message);
    assert_error(outcome, ErrorCode::InvalidArguments);
}

async fn stored(fixture: &Fixture, id: &str) -> (Message, u64) {
    let id = id.to_owned();
    fixture
        .runtime
        .read(owner(fixture.served_key()), move |snapshot| {
            Box::pin(async move {
                let row = snapshot
                    .get(EntityKind::Message, &id)
                    .await
                    .expect("the message is readable")
                    .expect("the message is stored");
                let Entity::Message(message) = row.entity else {
                    panic!("the row is a message");
                };
                (*message, row.revision.get())
            })
        })
        .await
        .expect("the joined read settles")
}

fn direct(key: &str, mut change: Value) -> RequestFrame3 {
    let mut args = json!({
        "from_agent_id": "agt_sender", "to_agent_id": "agt_a", "subject": "s", "body": "b"
    });
    for (name, value) in change.as_object_mut().expect("an object of overrides") {
        args[name.as_str()] = value.take();
    }
    request("message.send", key, args)
}

async fn exercise_sending() {
    let fixture = fixture().await;
    let ttl_refusal = format!("TTL must be between 1ms and {MAX_MESSAGE_TTL_MS}ms");
    for (args, message) in [
        (
            json!({"body": " \n", "ttl_ms": 0}),
            "Message body is required",
        ),
        (
            json!({"ttl_ms": 0, "from_agent_id": "agt_missing"}),
            ttl_refusal.as_str(),
        ),
        (
            json!({"ttl_ms": MAX_MESSAGE_TTL_MS + 1}),
            ttl_refusal.as_str(),
        ),
        (
            json!({"from_agent_id": "agt_foreign"}),
            "Sender agent not found: agt_foreign",
        ),
        (
            json!({"to_agent_id": "agt_foreign"}),
            "Recipient agent not found: agt_foreign",
        ),
    ] {
        refuses(&fixture, &direct("first", args), message).await;
    }
    assert_eq!(fixture.count(EVERY_MESSAGE).await, 2);

    // No refusal stored the key. The body is cut in UTF-16 units and a
    // character that would be split is dropped whole.
    let long = format!("{}\u{1F600}tail", "a".repeat(3999));
    let first = direct(
        "first",
        json!({"from_agent_id": "cli", "subject": "", "body": long, "reply_to": "msg_seeded"}),
    );
    let result = applied(&fixture, &first).await;
    let sent = decoded(&result);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].revision.get(), 1);
    let message = &sent[0].entity;
    assert!(message.id.starts_with("msg_"));
    assert_eq!(message.channel, MessageChannel::Direct);
    assert_eq!(message.from_agent_id, "cli");
    assert_eq!(message.to_agent_id.as_deref(), Some("agt_a"));
    assert_eq!(message.subject, "(no subject)");
    assert_eq!(message.body, "a".repeat(3999));
    assert_eq!(message.created_at, NOW_TEXT);
    let expires = iso_from_epoch_ms(NOW + DEFAULT_MESSAGE_TTL_MS as i64);
    assert_eq!(message.expires_at.as_deref(), Some(expires.as_str()));
    assert_eq!(message.status, MessageStatus::Pending);
    assert_eq!(message.delivered_at, None);
    assert_eq!(message.team_id, None);
    assert_eq!(message.reply_to.as_deref(), Some("msg_seeded"));
    assert_eq!(stored(&fixture, &message.id).await, (message.clone(), 1));

    assert_eq!(
        run(&fixture, &first).await.expect("the same key replays"),
        Some(Executed::Replayed(Some(result)))
    );
    assert_error(
        run(&fixture, &direct("first", json!({"body": "other"}))).await,
        ErrorCode::Conflict,
    );
    assert_eq!(fixture.count(EVERY_MESSAGE).await, 3);

    let capped = decoded(
        &applied(
            &fixture,
            &direct("subject", json!({"subject": "x".repeat(201), "ttl_ms": 1})),
        )
        .await,
    );
    assert_eq!(capped[0].entity.subject, "x".repeat(200));
    let expires = iso_from_epoch_ms(NOW + 1);
    assert_eq!(
        capped[0].entity.expires_at.as_deref(),
        Some(expires.as_str())
    );

    // A recipient at a peer is held: it opens no writer.
    assert_eq!(
        fixture
            .admit(&direct("peer", json!({"to_agent_id": "agt_a@offline"})))
            .run_message_change(unexpected_writer)
            .await
            .expect("the private cut declines the request"),
        None
    );

    let broadcast = |key, team: Option<&str>| {
        let mut args = json!({"from_agent_id": "agt_sender", "subject": "all", "body": "b"});
        if let Some(team) = team {
            args["team_id"] = json!(team);
        }
        request("message.broadcast", key, args)
    };
    // Not the sender and not the disabled agent; the other project's agent is
    // not a recipient.
    let everyone = broadcast("everyone", None);
    let result = applied(&fixture, &everyone).await;
    let sent = decoded(&result);
    assert_eq!(recipients(&sent), ["agt_a", "agt_b"]);
    assert_ne!(sent[0].entity.id, sent[1].entity.id);
    assert!(
        sent.iter()
            .all(|row| row.entity.channel == MessageChannel::Broadcast)
    );
    assert_eq!(
        run(&fixture, &everyone)
            .await
            .expect("the same key replays"),
        Some(Executed::Replayed(Some(result)))
    );
    let pair = decoded(&applied(&fixture, &broadcast("pair", Some("team_pair"))).await);
    assert_eq!(recipients(&pair), ["agt_a"]);
    assert_eq!(pair[0].entity.team_id.as_deref(), Some("team_pair"));
    // An unknown team narrows nothing, as in 1.0.
    let unknown = decoded(&applied(&fixture, &broadcast("unknown", Some("team_absent"))).await);
    assert_eq!(recipients(&unknown), ["agt_a", "agt_b"]);
    assert_eq!(unknown[0].entity.team_id.as_deref(), Some("team_absent"));
    assert_eq!(fixture.count(EVERY_MESSAGE).await, 9);

    let (_root, data, project) = fixture.finish().await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&project))
        .await
        .expect("reopen the served project");
    let row = view
        .get(EntityKind::Message, &pair[0].entity.id)
        .await
        .expect("the message is readable")
        .expect("the broadcast copy survives the reopen");
    assert_eq!(
        row.entity,
        Entity::Message(Box::new(pair[0].entity.clone()))
    );
    drop(view);
    storage.close().await.expect("close the reopened fixture");
}

#[test]
fn joined_message_sends_keep_the_1_0_rules_and_hold_peer_recipients() {
    within(exercise_sending);
}

async fn exercise_marking() {
    let fixture = fixture().await;
    let mark = |key, ids: &[&str]| {
        request(
            "message.mark_read",
            key,
            json!({"agent_id": "agt_a", "ids": ids}),
        )
    };
    let seeded = stored(&fixture, "msg_seeded").await;

    // The first id is valid each time: the refusal takes its change back too.
    for (ids, message) in [
        (
            ["msg_seeded", "msg_for_b"],
            "message belongs to another recipient",
        ),
        (["msg_seeded", "msg_absent"], "message does not exist"),
    ] {
        refuses(&fixture, &mark("first", &ids), message).await;
        assert_eq!(stored(&fixture, "msg_seeded").await, seeded);
    }

    // A repeated id is marked and returned twice, as in 1.0.
    let first = mark("first", &["msg_seeded", "msg_seeded"]);
    let result = applied(&fixture, &first).await;
    let marked = decoded(&result);
    assert_eq!(
        marked
            .iter()
            .map(|row| (row.entity.id.as_str(), row.revision.get()))
            .collect::<Vec<_>>(),
        [("msg_seeded", 2), ("msg_seeded", 3)]
    );
    assert_eq!(marked[1].entity.status, MessageStatus::Delivered);
    assert_eq!(marked[1].entity.delivered_at.as_deref(), Some(NOW_TEXT));
    assert_eq!(
        stored(&fixture, "msg_seeded").await,
        (marked[1].entity.clone(), 3)
    );
    assert_eq!(
        run(&fixture, &first).await.expect("the same key replays"),
        Some(Executed::Replayed(Some(result)))
    );

    assert_eq!(fixture.count(EVERY_MESSAGE).await, 2);

    // Stopping and reopening keeps the delivery; the other project's message of
    // the same id is still pending.
    let (_root, data, project) = fixture.finish().await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&project))
        .await
        .expect("reopen the served project");
    let row = view
        .get(EntityKind::Message, "msg_seeded")
        .await
        .expect("the message is readable")
        .expect("the delivered message is kept");
    assert_eq!(row.revision.get(), 3);
    assert_eq!(
        row.entity,
        Entity::Message(Box::new(marked[1].entity.clone()))
    );
    drop(view);
    storage.close().await.expect("close the reopened fixture");
}

async fn exercise_authenticated_stamp() {
    let root = tempfile::tempdir().expect("an invented project for the stamped send");
    std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let decoy = Paths::new(root.path())
        .message_path("msg_seeded")
        .expect("a synthetic decoy path");
    let decoy_dir = decoy.parent().expect("the decoy has a parent");
    std::fs::create_dir_all(decoy_dir).expect("create the decoy directory");
    let decoy_bytes = br#"{"body":"legacy decoy"}"#;
    std::fs::write(&decoy, decoy_bytes).expect("write the synthetic decoy");
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let authenticated = Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: served.key.clone(),
            ..task()
        },
        lease: Some(lease.clone()),
    };
    let seed: Run = serde_json::from_value(json!({
        "id": lease.run, "task_id": lease.task, "agent_id": lease.agent,
        "attempt": 1, "status": "succeeded", "started_at": SEEDED, "finished_at": NOW_TEXT,
        "workspace_path": ".", "prompt": "synthetic"
    }))
    .expect("a synthetic run matching the session");
    let storage = open_storage(&data);
    let seeded_run = Entity::Run(Box::new(seed));
    let run_row = seeded_run.clone();
    storage
        .transaction(owner(&served.key), Lane::Entities, move |unit| {
            for row in [
                run_row,
                agent_row("agt_sender", "idle"),
                agent_row("agt_a", "idle"),
                message_row("msg_seeded", "agt_a"),
                message_row("msg_for_b", "agt_b"),
            ] {
                unit.create(row)?;
            }
            Ok(())
        })
        .await
        .expect("seed the run and message rows without dispatch");
    storage
        .transaction(owner(OTHER), Lane::Entities, |unit| {
            unit.create(message_row("msg_seeded", "agt_a"))?;
            Ok(())
        })
        .await
        .expect("seed the other project");
    storage.close().await.expect("close the seeding storage");
    drop(storage);
    let runtime = start(root.path(), &data, &served).await;
    // A task writes messages while it holds its lease, and not without it.
    let facts = Served {
        project: &served.key,
        lease: Some(&lease),
        now_ms: NOW,
    };
    let from_task = direct("task", json!({"from_agent_id": "agt_sender"}));
    let outcome = AdmittedChange::admit(&facts, &connection, Some(&authenticated), &from_task)
        .expect("a task holding its lease is admitted")
        .run_message_change(|caller, work| runtime.write(caller, work))
        .await
        .expect("the task's send settles");
    let Some(Executed::Applied(result)) = outcome else {
        panic!("the task's send must apply");
    };
    let sent = decoded(&result);
    assert_eq!(recipients(&sent), ["agt_a"]);
    assert_eq!(sent[0].entity.from_agent_id, "agt_sender");
    assert_ne!(sent[0].entity.from_agent_id, lease.run);
    let reply: Value = serde_json::from_str(&result).expect("a public message reply");
    let public_message = reply[0].as_object().expect("a versioned message object");
    assert!(!public_message.contains_key("sent_by_run"));
    assert!(!public_message.contains_key("delivered_by_run"));
    let replay = AdmittedChange::admit(&facts, &connection, Some(&authenticated), &from_task)
        .expect("the leased task can replay the identical request")
        .run_message_change(|caller, work| runtime.write(caller, work))
        .await
        .expect("the replay settles");
    assert_eq!(replay, Some(Executed::Replayed(Some(result))));
    let failed_mark = request(
        "message.mark_read",
        "task-mark",
        json!({"agent_id": "agt_a", "ids": [sent[0].entity.id.as_str(), "msg_for_b"]}),
    );
    let refused = AdmittedChange::admit(&facts, &connection, Some(&authenticated), &failed_mark)
        .expect("the task can attempt delivery")
        .run_message_change(|caller, work| runtime.write(caller, work))
        .await;
    assert_error(refused, ErrorCode::InvalidArguments);
    let lapsed = Served {
        lease: None,
        ..facts
    };
    let unused = direct("lapsed", json!({}));
    assert_error(
        AdmittedChange::admit(&lapsed, &connection, Some(&authenticated), &unused).map(|_| ()),
        ErrorCode::NotPermitted,
    );
    let worker = Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: served.key.clone(),
            principal: Principal::Worker {
                identity: "worker".into(),
            },
        },
        lease: None,
    };
    assert_error(
        AdmittedChange::admit(&lapsed, &connection, Some(&worker), &unused).map(|_| ()),
        ErrorCode::NotPermitted,
    );

    stop_and_reopen(runtime, &data).await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&served.key))
        .await
        .expect("reopen the served project");
    let messages = view
        .list(&EVERY_MESSAGE, &PageRequest::default())
        .await
        .expect("read the messages");
    assert_eq!(messages.items.len(), 3);
    let sent_row = view
        .get(EntityKind::Message, &sent[0].entity.id)
        .await
        .expect("read the rolled-back message")
        .expect("the sent message still exists");
    assert_eq!(sent_row.revision.get(), sent[0].revision.get());
    assert_eq!(
        sent_row.entity,
        Entity::Message(Box::new(sent[0].entity.clone()))
    );
    let runs = view
        .list(
            &Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        )
        .await
        .expect("read the stored runs");
    assert_eq!(runs.items.len(), 1);
    assert_eq!(runs.items[0].entity, seeded_run);
    assert!(
        view.read_leases()
            .await
            .expect("read stored leases")
            .is_empty()
    );
    drop(view);
    let other = storage
        .read(owner(OTHER))
        .await
        .expect("reopen the other project");
    let foreign = other
        .get(EntityKind::Message, "msg_seeded")
        .await
        .expect("the other project's row is readable")
        .expect("the other project's row survives");
    assert_eq!(foreign.entity, message_row("msg_seeded", "agt_a"));
    assert_eq!(foreign.revision.get(), 1);
    super::assert_no_work(other.as_ref()).await;
    drop(other);
    storage.close().await.expect("close reopened storage");
    drop(storage);
    assert_no_intents(&data, &served.key).await;
    assert_eq!(
        std::fs::read(&decoy).expect("read the untouched decoy"),
        decoy_bytes
    );
    assert_eq!(
        std::fs::read_dir(decoy_dir)
            .expect("list the legacy directory")
            .count(),
        1
    );

    let id = sent[0].entity.id.clone();
    let project = served.key;
    tokio::task::spawn_blocking(move || {
        let directory = DataDir::acquire(&data, &holder()).expect("reopen the fixture directory");
        let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the stored detail read-only");
        let (detail, bytes, hash): (String, i64, String) = reader.query_row(
            "SELECT detail,detail_bytes,detail_sha256 FROM entity_details
             WHERE project_id=?1 AND family='message' AND key_form=0 AND entity_key=?2 AND format=1",
            [&project, &id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).expect("the committed message has an inline detail");
        assert_eq!(bytes as usize, detail.len());
        assert_eq!(hash, BlobHash::of(detail.as_bytes()).to_string());
        let detail: Value = serde_json::from_str(&detail).expect("the stored detail is JSON");
        assert_eq!(detail["sent_by_run"].as_str(), Some(lease.run.as_str()));
        assert!(detail.get("delivered_by_run").is_none());
        let failed_keys: i64 = reader.query_row(
            "SELECT count(*) FROM request_keys WHERE project_id=?1 AND run_id=?2 AND key=?3",
            [project.as_str(), lease.run.as_str(), "joined-team-message-fixture-task-mark"],
            |row| row.get(0),
        ).expect("count the rolled-back request keys");
        assert_eq!(failed_keys, 0);
    })
    .await
    .expect("inspect the persisted authenticated sender");
}

#[test]
fn joined_mark_read_is_one_unit_and_messages_admit_only_the_owner_and_a_leased_task() {
    within(exercise_marking);
    within(exercise_authenticated_stamp);
}
