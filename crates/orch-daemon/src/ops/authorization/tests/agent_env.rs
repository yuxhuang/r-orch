//! Every protocol 3 read that returns an agent's configuration gives `env` to
//! the owner alone (E591).

use super::super::LeaseState;
use super::*;
use crate::ops::protocol3::{dispatch_get, dispatch_get_reply, dispatch_list};
use orch_domain::Agent;
use sha2::{Digest, Sha256};

const VALUE: &str = "invented-value";

fn read(op: &str, args: Value) -> RequestFrame3 {
    RequestFrame3::parse(&json!({"id": 9, "req": {"op": op, "args": args}}).to_string()).unwrap()
}

fn ok(reply: ReadReply) -> Value {
    let line = reply.lines().next().unwrap();
    serde_json::from_slice::<Value>(&line).unwrap()["ok"].take()
}

/// The `config` of the agent as each route returns it to `authority`.
async fn configs(storage: &dyn Storage, authority: &Authority<'_>) -> Vec<(&'static str, Value)> {
    let get = read("agent.get", json!({"id": "agt_a", "effective": true}));
    let definition = read("agent.definition.get", json!({"id": "agt_a"}));
    let list = read("agent.list", json!({}));

    let point = dispatch_get(storage, authority, &get)
        .await
        .unwrap()
        .unwrap();
    let paged = dispatch_list(storage, authority, &list).await.unwrap();
    let listed = ok(dispatch_list_reply(storage, authority, &list, 41)
        .await
        .unwrap());
    let viewed = ok(dispatch_get_reply(storage, authority, &get, 41)
        .await
        .unwrap());
    let authored = ok(dispatch_get_reply(storage, authority, &definition, 41)
        .await
        .unwrap());
    let document = authored["document"].as_str().unwrap();
    // The digest is of the document this reader got, so it cannot stand for a
    // value the reader was not given.
    assert_eq!(
        authored["digest"],
        format!("{:x}", Sha256::digest(document.as_bytes()))
    );
    let document: Value = serde_json::from_str(document).unwrap();

    vec![
        ("dispatch_get", point.entity["config"].clone()),
        ("dispatch_list", paged.items[0].entity["config"].clone()),
        ("agent.list reply", listed["items"][0]["config"].clone()),
        ("agent.get reply", viewed["agent"]["config"].clone()),
        ("agent.definition.get reply", document["config"].clone()),
    ]
}

#[tokio::test]
async fn every_agent_read_gives_env_to_the_owner_alone() {
    let root = tempfile::tempdir().unwrap();
    let current = held_lease();
    let mut stored: Agent = serde_json::from_value(json!({
        "id": "agt_a", "name": "agt_a", "adapter": "claude", "status": "idle",
        "config": {"system_prompt": "invented prompt", "env": {"SYNTHETIC_NAME": VALUE}},
        "stats": {
            "tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0,
        },
    }))
    .unwrap();
    let full = serde_json::to_value(&stored.config).unwrap();
    stored.config.env = None;
    let without_env = serde_json::to_value(&stored.config).unwrap();
    assert!(without_env.get("env").is_none());
    stored.config = serde_json::from_value(full.clone()).unwrap();

    for storage in storages(&root) {
        let row = Entity::Agent(Box::new(stored.clone()));
        storage
            .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                unit.create(row).map(|_| ())
            })
            .await
            .unwrap();

        // The principal decides, not the kind of client the session declares.
        let caller = owner(PROJECT);
        for kind in [CallerKind::Cli, CallerKind::Web, CallerKind::Agent] {
            let connection = session(kind, SessionMode::Normal);
            let authority = authority(&caller, &connection);
            for (route, config) in configs(storage.as_ref(), &authority).await {
                assert_eq!(config, full, "owner, {kind:?}, {route}");
            }
        }

        let caller = task();
        let connection = cli();
        let authority = Authority {
            lease: Some(LeaseState {
                current: &current,
                lineage: &current.lineage,
                epoch: current.epoch,
                held_by_caller: true,
            }),
            ..authority(&caller, &connection)
        };
        for (route, config) in configs(storage.as_ref(), &authority).await {
            assert_eq!(config, without_env, "task, {route}");
        }
    }
}
