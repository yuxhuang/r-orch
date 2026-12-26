use super::super::read_goal_list::read_goal_list;
use super::*;
use orch_core::clock::iso_from_epoch_ms;
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::v3::page::{Positioned, is_invalid_cursor};

fn list(
    status: Option<&str>,
    cursor: Option<&Cursor>,
    limit: usize,
    with_count: bool,
) -> RequestFrame3 {
    let mut args = json!({"limit": limit, "with_count": with_count});
    if let Some(status) = status {
        args["status"] = json!(status);
    }
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    RequestFrame3::parse(&json!({"id": 9, "req": {"op": "goal.list", "args": args}}).to_string())
        .unwrap()
}

fn goal(id: &str, status: &str, updated_ms: i64, description: &str) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": id, "description": description, "status": status,
            "created_at": iso_from_epoch_ms(NOW), "updated_at": iso_from_epoch_ms(updated_ms),
        }))
        .unwrap(),
    ))
}

fn page(reply: ReadReply, commit_seq: u64) -> Page<Versioned<Positioned<Value>>> {
    let mut lines = reply.lines();
    let line = lines.next().unwrap();
    assert!(line.len() <= MAX_FRAME_BYTES + 1);
    assert!(lines.next().is_none(), "a shortened page fits one frame");
    let mut frame: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(frame["id"], 9);
    assert_eq!(frame["commit_seq"], commit_seq);
    serde_json::from_value(frame["ok"].take()).unwrap()
}

#[tokio::test]
async fn goal_list_shortened_walk_keeps_the_status_filter_order_and_revisions() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let wide = "é".repeat(300_000);

    for storage in storages(&root) {
        let description = wide.clone();
        // The default order is the newest update, then the stored position:
        // neither the order of the ids nor that of the writes.
        let positions = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let b = unit.create(goal("goal_b", "paused", NOW, &description))?;
                unit.create(goal("goal_x", "active", NOW + 2, "another status"))?;
                let c = unit.create(goal("goal_c", "paused", NOW + 1, &description))?;
                let a = unit.create(goal("goal_a", "paused", NOW, "before update"))?;
                let a = unit.update(goal("goal_a", "paused", NOW, &description), a.revision)?;
                Ok([c.position, b.position, a.position])
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());

        let mut cursor = None;
        for (index, (id, revision)) in [("goal_c", 1), ("goal_b", 1), ("goal_a", 2)]
            .into_iter()
            .enumerate()
        {
            let with_count = index != 1;
            let commit_seq = 10 + index as u64;
            let reply = read_goal_list(
                &served,
                &connection,
                Some(&record),
                &port,
                &list(Some("paused"), cursor.as_ref(), 100, with_count),
                commit_seq,
            )
            .await
            .unwrap();
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
            let found = page(reply, commit_seq);
            assert_eq!(found.total, with_count.then_some(3));
            assert_eq!(found.items.len(), 1);
            let row = &found.items[0];
            assert_eq!(row.revision.get(), revision);
            assert_eq!(row.entity.position.unwrap().get(), positions[index]);
            assert_eq!(row.entity.entity["id"], id);
            assert_eq!(row.entity.entity["status"], "paused");
            assert_eq!(row.entity.entity["description"], wide);
            cursor = found.next_cursor;
            assert_eq!(cursor.is_some(), index < 2);
        }
    }
}

#[tokio::test]
async fn goal_list_refuses_a_cursor_for_another_status_or_project() {
    let root = tempfile::tempdir().unwrap();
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

    for storage in storages(&root) {
        // Both projects hold the same rows, so only the cursor's binding refuses.
        for caller in [&caller, &other_caller] {
            storage
                .transaction(caller.clone(), Lane::Entities, |unit| {
                    unit.create(goal("goal_a", "paused", NOW, "first"))?;
                    unit.create(goal("goal_b", "paused", NOW, "second"))?;
                    unit.create(goal("goal_c", "active", NOW, "another status"))?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());
        let first = list(Some("paused"), None, 1, false);
        let reply = read_goal_list(&served, &connection, Some(&record), &port, &first, 20)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let cursor = page(reply, 20).next_cursor.unwrap();

        for (service, binding, admitted_caller, status) in [
            (&served, &record, &caller, Some("active")),
            (&served, &record, &caller, None),
            (&other, &other_record, &other_caller, Some("paused")),
        ] {
            let error = read_goal_list(
                service,
                &connection,
                Some(binding),
                &port,
                &list(status, Some(&cursor), 1, false),
                21,
            )
            .await
            .unwrap_err();
            assert!(is_invalid_cursor(&error), "{error:?}");
            assert_eq!(error.execution, Execution::NotExecuted);
            assert_eq!(port.opens(), (vec![admitted_caller.clone()], vec![]));
        }

        // The cursor itself is good: its own filter and project resume it.
        let next = list(Some("paused"), Some(&cursor), 1, false);
        let reply = read_goal_list(&served, &connection, Some(&record), &port, &next, 22)
            .await
            .unwrap();
        let found = page(reply, 22);
        assert_eq!(found.items[0].entity.entity["id"], "goal_b");
        assert!(found.next_cursor.is_none());
    }
}

#[tokio::test]
async fn goal_list_refuses_before_opening_a_snapshot() {
    let served = served(None);
    let connection = cli();
    let foreign_connection = cli();
    let foreign_binding = authenticated(&foreign_connection, owner(PROJECT), None);
    let wrong_project = authenticated(&connection, owner("other"), None);
    let worker = authenticated(&connection, worker(), None);
    let unleased_task = authenticated(&connection, task(), None);
    let read = list(None, None, 100, false);

    for binding in [
        None,
        Some(&foreign_binding),
        Some(&wrong_project),
        Some(&worker),
        Some(&unleased_task),
    ] {
        assert_refused(read_goal_list(&served, &connection, binding, &Untouched, &read, 0).await);
    }

    let owner = authenticated(&connection, owner(PROJECT), None);
    let wrong_shape =
        RequestFrame3::parse(r#"{"id":9,"req":{"op":"goal.tasks","args":{"id":"goal_a"}}}"#)
            .unwrap();
    let error = read_goal_list(
        &served,
        &connection,
        Some(&owner),
        &Untouched,
        &wrong_shape,
        0,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(error.execution, Execution::NotExecuted);
}
