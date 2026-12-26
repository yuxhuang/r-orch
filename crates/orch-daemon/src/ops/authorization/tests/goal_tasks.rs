use super::super::read_goal_tasks::read_goal_tasks;
use super::*;
use orch_core::clock::iso_from_epoch_ms;
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::v3::page::{Positioned, is_invalid_cursor};

fn list(goal: &str, cursor: Option<&Cursor>, with_count: bool) -> RequestFrame3 {
    let mut args = json!({"id": goal, "limit": 100, "sort": "id", "with_count": with_count});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    RequestFrame3::parse(&json!({"id": 9, "req": {"op": "goal.tasks", "args": args}}).to_string())
        .unwrap()
}

fn goal_task(id: &str, goal: &str, status: &str, description: &str) -> Entity {
    let time = iso_from_epoch_ms(NOW);
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": id, "description": description, "status": status,
            "goalId": goal, "priority": 2, "created_at": time,
            "updated_at": time, "attempts": 0, "max_attempts": 1,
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
async fn goal_tasks_shortened_walk_preserves_filter_order_and_revisions() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let wide = "é".repeat(300_000);

    for storage in storages(&root) {
        let description = wide.clone();
        let positions = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let c = unit.create(goal_task("tsk_c", "goal_a", "done", &description))?;
                unit.create(goal_task("tsk_aa", "goal_b", "todo", "outside this goal"))?;
                let b = unit.create(goal_task("tsk_b", "goal_a", "todo", &description))?;
                let a = unit.create(goal_task("tsk_a", "goal_a", "todo", "before update"))?;
                let a = unit.update(
                    goal_task("tsk_a", "goal_a", "todo", &description),
                    a.revision,
                )?;
                Ok([a.position, b.position, c.position])
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());

        let mut cursor = None;
        for (index, (id, status, revision)) in [
            ("tsk_a", "todo", 2),
            ("tsk_b", "todo", 1),
            ("tsk_c", "done", 1),
        ]
        .into_iter()
        .enumerate()
        {
            let with_count = index != 1;
            let commit_seq = 10 + index as u64;
            let reply = read_goal_tasks(
                &served,
                &connection,
                Some(&record),
                &port,
                &list("goal_a", cursor.as_ref(), with_count),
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
            assert_eq!(row.entity.entity["goalId"], "goal_a");
            assert_eq!(row.entity.entity["status"], status);
            assert_eq!(row.entity.entity["description"], wide);
            cursor = found.next_cursor;
            assert_eq!(cursor.is_some(), index < 2);
        }
    }
}

#[tokio::test]
async fn goal_tasks_refuses_a_cursor_for_a_different_goal_or_project() {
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
        for caller in [&caller, &other_caller] {
            storage
                .transaction(caller.clone(), Lane::Entities, |unit| {
                    unit.create(goal_task("tsk_a", "goal_a", "todo", "first"))?;
                    unit.create(goal_task("tsk_b", "goal_a", "todo", "second"))?;
                    unit.create(goal_task("tsk_c", "goal_b", "todo", "different goal"))?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());
        let mut first = list("goal_a", None, false);
        first.page.as_mut().unwrap().limit = 1;
        let reply = read_goal_tasks(&served, &connection, Some(&record), &port, &first, 20)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let cursor = page(reply, 20).next_cursor.unwrap();

        for (service, binding, admitted_caller, goal) in [
            (&served, &record, &caller, "goal_b"),
            (&other, &other_record, &other_caller, "goal_a"),
        ] {
            let error = read_goal_tasks(
                service,
                &connection,
                Some(binding),
                &port,
                &list(goal, Some(&cursor), false),
                21,
            )
            .await
            .unwrap_err();
            assert!(is_invalid_cursor(&error), "{error:?}");
            assert_eq!(error.execution, Execution::NotExecuted);
            assert_eq!(port.opens(), (vec![admitted_caller.clone()], vec![]));
        }
    }
}

#[tokio::test]
async fn goal_tasks_refuses_before_opening_a_snapshot() {
    let served = served(None);
    let connection = cli();
    let foreign_connection = cli();
    let foreign_binding = authenticated(&foreign_connection, owner(PROJECT), None);
    let wrong_project = authenticated(&connection, owner("other"), None);
    let worker = authenticated(&connection, worker(), None);
    let read = list("goal_a", None, false);

    for binding in [
        None,
        Some(&foreign_binding),
        Some(&wrong_project),
        Some(&worker),
    ] {
        assert_refused(read_goal_tasks(&served, &connection, binding, &Untouched, &read, 0).await);
    }

    let owner = authenticated(&connection, owner(PROJECT), None);
    let wrong_shape =
        RequestFrame3::parse(r#"{"id":9,"req":{"op":"task.list","args":{}}}"#).unwrap();
    let error = read_goal_tasks(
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
