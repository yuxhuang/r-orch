use super::super::read_agent_list::read_agent_list;
use super::*;
use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::{EntityKind, Filter, PageRequest};
use orch_domain::Agent;
use orch_engine::agent_service::project_local_capability;
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::v3::page::{Positioned, is_invalid_cursor};

use crate::ops::protocol3::list_page;

fn list(cursor: Option<&Cursor>, limit: usize, sort: &str, with_count: bool) -> RequestFrame3 {
    let mut args = json!({"limit": limit, "sort": sort, "with_count": with_count});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    RequestFrame3::parse(&json!({"id": 9, "req": {"op": "agent.list", "args": args}}).to_string())
        .unwrap()
}

fn agent(id: &str, system_prompt: &str) -> Agent {
    serde_json::from_value(json!({
        "id": id, "name": id, "adapter": "claude", "status": "idle",
        "config": {"system_prompt": system_prompt},
        "stats": {
            "tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0,
        },
        "capabilities": ["stored-capability"],
    }))
    .unwrap()
}

fn entity(agent: Agent) -> Entity {
    Entity::Agent(Box::new(agent))
}

fn team(id: &str) -> Entity {
    let time = iso_from_epoch_ms(NOW);
    Entity::Team(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "status": "active", "members": [], "task_pool": [],
            "lead_agent_id": "agt_a", "created_at": time, "updated_at": time,
            "config": orch_domain::TeamConfig::default(),
        }))
        .unwrap(),
    ))
}

/// The `ok` body of a reply that is one frame within the bound.
fn body(reply: ReadReply, commit_seq: u64) -> Value {
    let mut lines = reply.lines();
    let line = lines.next().unwrap();
    assert!(line.len() <= MAX_FRAME_BYTES + 1);
    assert!(lines.next().is_none(), "a shortened page fits one frame");
    let mut frame: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(frame["id"], 9);
    assert_eq!(frame["commit_seq"], commit_seq);
    frame["ok"].take()
}

fn page(reply: ReadReply, commit_seq: u64) -> Page<Versioned<Positioned<Value>>> {
    serde_json::from_value(body(reply, commit_seq)).unwrap()
}

fn ids(page: &Page<Versioned<Positioned<Value>>>) -> Vec<(&str, u64)> {
    page.items
        .iter()
        .map(|row| {
            (
                row.entity.entity["id"].as_str().unwrap(),
                row.revision.get(),
            )
        })
        .collect()
}

#[tokio::test]
async fn agent_list_shortened_walk_keeps_order_revisions_and_counts() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let wide = "é".repeat(300_000);

    for storage in storages(&root) {
        let prompt = wide.clone();
        // The order of the ids is neither that of the writes nor of the positions.
        let positions = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let b = unit.create(entity(agent("agt_b", &prompt)))?;
                let c = unit.create(entity(agent("agt_c", &prompt)))?;
                let a = unit.create(entity(agent("agt_a", "before update")))?;
                let a = unit.update(entity(agent("agt_a", &prompt)), a.revision)?;
                Ok([a.position, b.position, c.position])
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());

        let mut cursor = None;
        for (index, (id, revision)) in [("agt_a", 2), ("agt_b", 1), ("agt_c", 1)]
            .into_iter()
            .enumerate()
        {
            let with_count = index != 1;
            let commit_seq = 10 + index as u64;
            let reply = read_agent_list(
                &served,
                &connection,
                Some(&record),
                &port,
                &list(cursor.as_ref(), 100, "id", with_count),
                commit_seq,
            )
            .await
            .unwrap();
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
            let found = page(reply, commit_seq);
            assert_eq!(found.total, with_count.then_some(3));
            assert_eq!(ids(&found), [(id, revision)]);
            let row = &found.items[0].entity;
            assert_eq!(row.position.unwrap().get(), positions[index]);
            assert_eq!(row.entity["config"]["system_prompt"], wide);
            cursor = found.next_cursor;
            assert_eq!(cursor.is_some(), index < 2);
        }
    }
}

#[tokio::test]
async fn agent_list_walk_by_id_returns_each_lasting_row_once() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);

    for storage in storages(&root) {
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                for id in ["agt_d", "agt_b", "agt_c", "agt_a"] {
                    unit.create(entity(agent(id, "first")))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());

        let first = list(None, 2, "id", true);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &first, 20)
            .await
            .unwrap();
        let found = page(reply, 20);
        assert_eq!(found.total, Some(4));
        assert_eq!(ids(&found), [("agt_a", 1), ("agt_b", 1)]);
        let cursor = found.next_cursor.unwrap();

        // Between the pages: a row before the cursor appears, the row the cursor
        // stands on goes, a row not yet returned changes and a last one appears.
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                unit.create(entity(agent("agt_0", "late, behind the cursor")))?;
                unit.create(entity(agent("agt_e", "late, ahead")))?;
                let c = unit.get(EntityKind::Agent, "agt_c")?.unwrap();
                unit.update(entity(agent("agt_c", "second")), c.revision)?;
                let b = unit.get(EntityKind::Agent, "agt_b")?.unwrap();
                unit.delete(EntityKind::Agent, "agt_b", b.revision)?;
                Ok(())
            })
            .await
            .unwrap();

        let second = list(Some(&cursor), 2, "id", true);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &second, 21)
            .await
            .unwrap();
        let found = page(reply, 21);
        // The count is that of the page's own snapshot, not of the walk.
        assert_eq!(found.total, Some(5));
        assert_eq!(ids(&found), [("agt_c", 2), ("agt_d", 1)]);
        let cursor = found.next_cursor.unwrap();

        let third = list(Some(&cursor), 2, "id", false);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &third, 22)
            .await
            .unwrap();
        let found = page(reply, 22);
        assert_eq!(found.total, None);
        assert_eq!(ids(&found), [("agt_e", 1)]);
        assert!(found.next_cursor.is_none());
        assert_eq!(port.opens(), (vec![caller.clone(); 3], vec![]));
    }
}

/// The owner's row is 1.0's agent (R49), its config and that config's `env`
/// included, with the host's capability (R142). The reply adds nothing of the connection,
/// the project or the store.
#[tokio::test]
async fn agent_list_row_is_the_agent_its_position_and_revision_only() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let mut stored = agent("agt_a", "invented prompt");
    stored.config.env = Some(
        [("SYNTHETIC_NAME".to_owned(), "invented-value".to_owned())]
            .into_iter()
            .collect(),
    );

    for storage in storages(&root) {
        let written = entity(stored.clone());
        let position = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                Ok(unit.create(written)?.position)
            })
            .await
            .unwrap();

        let request = list(None, 100, "default", true);
        let reply = read_agent_list(
            &served,
            &connection,
            Some(&record),
            storage.as_ref(),
            &request,
            30,
        )
        .await
        .unwrap();

        let mut read = stored.clone();
        project_local_capability(&mut read);
        let mut row = serde_json::to_value(&read).unwrap();
        row["position"] = json!(position);
        row["revision"] = json!(1);
        assert_eq!(body(reply, 30), json!({"items": [row], "total": 1}));

        // Projecting the read leaves the stored row as it was saved.
        let kept = storage
            .read(caller.clone())
            .await
            .unwrap()
            .list(&Filter::Agents, &PageRequest::default())
            .await
            .unwrap();
        assert_eq!(kept.items[0].entity, entity(stored.clone()));
    }
}

#[tokio::test]
async fn agent_list_refuses_a_cursor_of_another_sort_list_project_or_store() {
    let root = tempfile::tempdir().unwrap();
    let second_root = tempfile::tempdir().unwrap();
    let served = served(None);
    let other = Served {
        project: "other",
        ..served
    };
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let other_caller = owner(other.project);
    let other_record = authenticated(&connection, other_caller.clone(), None);

    for (storage, second) in storages(&root).into_iter().zip(storages(&second_root)) {
        // Both projects of both stores hold the same rows, so only the cursor's
        // binding refuses.
        for (store, caller) in [
            (&storage, &caller),
            (&storage, &other_caller),
            (&second, &caller),
        ] {
            store
                .transaction(caller.clone(), Lane::Entities, |unit| {
                    for id in ["agt_a", "agt_b"] {
                        unit.create(entity(agent(id, "first")))?;
                        unit.create(team(&id.replace("agt", "team")))?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());
        let elsewhere = Counted::new(second.as_ref());

        let first = list(None, 1, "id", false);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &first, 40)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let cursor = page(reply, 40).next_cursor.unwrap();
        let teams = RequestFrame3::parse(
            r#"{"id":9,"req":{"op":"team.list","args":{"limit":1,"sort":"id"}}}"#,
        )
        .unwrap();
        let team_cursor = list_page(storage.as_ref(), caller.clone(), &teams)
            .await
            .unwrap()
            .next_cursor
            .unwrap();

        for (what, service, binding, port, admitted, request) in [
            (
                "another sort",
                &served,
                &record,
                &port,
                &caller,
                list(Some(&cursor), 1, "name", false),
            ),
            (
                "another list",
                &served,
                &record,
                &port,
                &caller,
                list(Some(&team_cursor), 1, "id", false),
            ),
            (
                "another project",
                &other,
                &other_record,
                &port,
                &other_caller,
                list(Some(&cursor), 1, "id", false),
            ),
            (
                "a store that did not issue it",
                &served,
                &record,
                &elsewhere,
                &caller,
                list(Some(&cursor), 1, "id", false),
            ),
        ] {
            let error = read_agent_list(service, &connection, Some(binding), port, &request, 41)
                .await
                .unwrap_err();
            assert!(is_invalid_cursor(&error), "{what}: {error:?}");
            assert_eq!(error.execution, Execution::NotExecuted, "{what}");
            assert_eq!(port.opens(), (vec![admitted.clone()], vec![]), "{what}");
        }

        // The cursor itself is good: its own list, sort, project and store take it.
        let next = list(Some(&cursor), 1, "id", false);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &next, 42)
            .await
            .unwrap();
        let found = page(reply, 42);
        assert_eq!(ids(&found), [("agt_b", 1)]);
        assert!(found.next_cursor.is_none());
    }
}

/// The cursor is a position alone (E591): what a row holds is decided by who
/// reads that page, so the task gets no `env` from the owner's walk.
#[tokio::test]
async fn a_task_that_continues_an_owners_cursor_gets_no_env() {
    let root = tempfile::tempdir().unwrap();
    let current = held_lease();
    let served = served(Some(&current));
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let leased_task = authenticated(&connection, task(), Some(current.clone()));
    let stored = ["agt_a", "agt_b", "agt_c"].map(|id| {
        let mut stored = agent(id, "invented prompt");
        stored.config.env = Some(
            [("SYNTHETIC_NAME".to_owned(), "invented-value".to_owned())]
                .into_iter()
                .collect(),
        );
        stored
    });

    for storage in storages(&root) {
        let rows = stored.clone();
        storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                for row in rows {
                    unit.create(entity(row))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());
        let config = |agent: &Agent| serde_json::to_value(&agent.config).unwrap();
        let without_env = |agent: &Agent| {
            let mut config = config(agent);
            config.as_object_mut().unwrap().remove("env").unwrap();
            config
        };

        let first = list(None, 1, "id", false);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &first, 60)
            .await
            .unwrap();
        let found = page(reply, 60);
        assert_eq!(found.items[0].entity.entity["config"], config(&stored[0]));
        let owners_cursor = found.next_cursor.unwrap();

        let next = list(Some(&owners_cursor), 1, "id", false);
        let reply = read_agent_list(&served, &connection, Some(&leased_task), &port, &next, 61)
            .await
            .unwrap();
        let found = page(reply, 61);
        assert_eq!(ids(&found), [("agt_b", 1)]);
        assert_eq!(
            found.items[0].entity.entity["config"],
            without_env(&stored[1])
        );
        let tasks_cursor = found.next_cursor.unwrap();

        // Every later page of the task's walk, and its own first page.
        for (cursor, row) in [(Some(&tasks_cursor), 2), (None, 0)] {
            let request = list(cursor, 1, "id", false);
            let reply = read_agent_list(
                &served,
                &connection,
                Some(&leased_task),
                &port,
                &request,
                62,
            )
            .await
            .unwrap();
            assert_eq!(
                page(reply, 62).items[0].entity.entity["config"],
                without_env(&stored[row])
            );
        }

        // The owner reading on from the task's cursor has the field again.
        let request = list(Some(&tasks_cursor), 1, "id", false);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &request, 63)
            .await
            .unwrap();
        assert_eq!(
            page(reply, 63).items[0].entity.entity["config"],
            config(&stored[2])
        );
    }
}

/// A cursor carries no authority: each page is admitted by itself.
#[tokio::test]
async fn agent_list_admits_the_principal_on_every_page() {
    let root = tempfile::tempdir().unwrap();
    let current = held_lease();
    let served = served(Some(&current));
    let connection = cli();
    let foreign_connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let foreign_binding = authenticated(&foreign_connection, caller.clone(), None);
    let wrong_project = authenticated(&connection, owner("other"), None);
    let worker = authenticated(&connection, worker(), Some(current.clone()));
    let unleased_task = authenticated(&connection, task(), None);
    let superseded = Lease {
        epoch: 2,
        ..current.clone()
    };
    let stale_task = authenticated(&connection, task(), Some(superseded));
    let leased_task = authenticated(&connection, task(), Some(current.clone()));

    for storage in storages(&root) {
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                unit.create(entity(agent("agt_a", "first")))?;
                unit.create(entity(agent("agt_b", "second")))?;
                Ok(())
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());
        let first = list(None, 1, "id", false);
        let reply = read_agent_list(&served, &connection, Some(&record), &port, &first, 50)
            .await
            .unwrap();
        let cursor = page(reply, 50).next_cursor.unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let next = list(Some(&cursor), 1, "id", false);

        for binding in [
            None,
            Some(&foreign_binding),
            Some(&wrong_project),
            Some(&worker),
            Some(&unleased_task),
            Some(&stale_task),
        ] {
            for request in [&first, &next] {
                assert_refused(
                    read_agent_list(&served, &connection, binding, &Untouched, request, 51).await,
                );
            }
        }

        let reply = read_agent_list(&served, &connection, Some(&leased_task), &port, &next, 52)
            .await
            .unwrap();
        assert_eq!(ids(&page(reply, 52)), [("agt_b", 1)]);
        assert_eq!(port.opens(), (vec![task()], vec![]));
    }

    let wrong_shape =
        RequestFrame3::parse(r#"{"id":9,"req":{"op":"agent.get","args":{"id":"agt_a"}}}"#).unwrap();
    let error = read_agent_list(
        &served,
        &connection,
        Some(&record),
        &Untouched,
        &wrong_shape,
        0,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(error.execution, Execution::NotExecuted);
}
