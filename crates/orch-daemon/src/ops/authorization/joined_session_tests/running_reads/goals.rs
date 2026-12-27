use orch_proto::frame::MAX_FRAME_BYTES;

use super::{
    Cell, Cursor, Entity, EntityKind, ErrorCode, Lane, Lease, NOW, Paths, RequestFrame3,
    SEEDED_TASK, Storage, StorageExt, Value, answer, assert_refused, cli, entry, fixture, frame,
    iso_from_epoch_ms, json, open_storage, owner, record, result, served_facts, start,
    stop_and_reopen, task, task_row, within, work_state,
};

fn goal(id: &str, title: &str, status: &str) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": title, "description": "Invented goal", "status": status,
            "created_at": iso_from_epoch_ms(NOW), "updated_at": iso_from_epoch_ms(NOW),
        }))
        .expect("the literal fixture row is a valid goal"),
    ))
}

fn linked_task(id: &str, goal: &str, status: &str, description: &str) -> Entity {
    let mut row = task_row(id, id, status);
    row.goal_id = Some(goal.into());
    row.description = description.to_owned();
    Entity::Task(Box::new(row))
}

fn list_goals(status: &str, cursor: Option<&Cursor>) -> RequestFrame3 {
    let mut args = json!({"status": status, "limit": 1, "sort": "id", "with_count": true});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame("goal.list", args)
}

fn list_tasks(goal: &str, cursor: Option<&Cursor>) -> RequestFrame3 {
    // The requested limit can hold both rows. Only the frame bound can cut this page.
    let mut args = json!({"id": goal, "limit": 100, "sort": "id", "with_count": true});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame("goal.tasks", args)
}

fn only_item(page: &Value) -> &Value {
    let items = page["items"]
        .as_array()
        .expect("the page has an items array");
    let [row] = items.as_slice() else {
        panic!("the page should contain one row, found {}", items.len());
    };
    row
}

fn next(page: &Value) -> Cursor {
    Cursor::new(page["next_cursor"].as_str().expect("another row remains"))
        .expect("the cursor fits its wire bound")
}

#[test]
fn a_running_joined_owner_pages_filtered_goals_and_their_tasks() {
    within(exercise_goal_lists);
}

async fn exercise_goal_lists() {
    let fixture = fixture().await;
    let project = fixture.served.key.as_str();
    let caller = owner(project);
    let width = "é".repeat(300_000);
    assert!(width.len() < MAX_FRAME_BYTES && 2 * width.len() > MAX_FRAME_BYTES);
    let storage = open_storage(&fixture.data);
    let description = width.clone();
    let (goal_positions, task_positions) = storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            let last_goal = unit.create(goal("goal_z", "Second stored goal", "active"))?;
            unit.create(goal("goal_m", "Paused goal", "paused"))?;
            let first_goal = unit.create(goal("goal_a", "Before update", "active"))?;
            let first_goal = unit.update(
                goal("goal_a", "First stored goal", "active"),
                first_goal.revision,
            )?;
            let last_task = unit.create(linked_task("tsk_z", "goal_a", "done", &description))?;
            unit.create(linked_task("tsk_m", "goal_z", "todo", "Different goal"))?;
            let first_task =
                unit.create(linked_task("tsk_a", "goal_a", "todo", "Before update"))?;
            let first_task = unit.update(
                linked_task("tsk_a", "goal_a", "todo", &description),
                first_task.revision,
            )?;
            Ok((
                [first_goal.position, last_goal.position],
                [first_task.position, last_task.position],
            ))
        })
        .await
        .expect("invented goals and tasks are stored");
    storage
        .transaction(owner("synthetic-other"), Lane::Entities, |unit| {
            unit.create(goal("goal_a", "Another project's goal", "active"))?;
            unit.create(linked_task("tsk_a", "goal_a", "todo", "Another project"))?;
            Ok(())
        })
        .await
        .expect("same-id rows exist in the second invented project");
    storage
        .close()
        .await
        .expect("seeding finishes before start");

    let paths = Paths::new(fixture.root.path());
    let Entity::Goal(file_goal) = goal("goal_file", "File-only goal", "active") else {
        unreachable!("goal builds a goal row");
    };
    let Entity::Task(file_task) = linked_task("tsk_file", "goal_a", "todo", "File-only task")
    else {
        unreachable!("linked_task builds a task row");
    };
    let decoys = [
        (
            paths.goal_path("goal_file").expect("a valid goal path"),
            serde_json::to_vec(&file_goal).expect("the decoy goal serializes"),
        ),
        (
            paths.task_path("tsk_file").expect("a valid task path"),
            serde_json::to_vec(&file_task).expect("the decoy task serializes"),
        ),
    ];
    for (path, bytes) in &decoys {
        std::fs::create_dir_all(path.parent().expect("a decoy has a directory"))
            .expect("the invented file-store folder is created");
        std::fs::write(path, bytes).expect("the file-store decoy is written");
    }

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let connection = cli();
    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let owner_record = record(&connection, caller.clone(), None);
    let mut task_caller = task();
    task_caller.project = project.into();
    let task_record = record(&connection, task_caller, Some(held.clone()));
    let asked = Cell::new(0);

    for (auth, lease) in [(&owner_record, None), (&task_record, Some(&held))] {
        let read = async |request: RequestFrame3, lease: Option<&Lease>, now_ms: i64| {
            answer(
                &served_facts(project, lease, now_ms),
                &connection,
                Some(auth),
                &request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await
        };
        let goal_first = result(read(list_goals("active", None), lease, NOW).await);
        assert_eq!(goal_first["total"], 2);
        let goal_first_row = only_item(&goal_first);
        assert_eq!(goal_first_row["id"], "goal_a");
        assert_eq!(goal_first_row["title"], "First stored goal");
        assert_eq!(goal_first_row["status"], "active");
        assert_eq!(goal_first_row["revision"], 2);
        assert_eq!(goal_first_row["position"], json!(goal_positions[0]));
        let goal_cursor = next(&goal_first);
        assert_eq!(
            read(list_goals("paused", Some(&goal_cursor)), lease, NOW + 1)
                .await
                .expect_err("a different status filter invalidates the cursor"),
            orch_proto::v3::page::invalid_cursor_error()
        );

        let goal_last =
            result(read(list_goals("active", Some(&goal_cursor)), lease, NOW + 1).await);
        assert_eq!(goal_last["total"], 2);
        let goal_last_row = only_item(&goal_last);
        assert_eq!(goal_last_row["id"], "goal_z");
        assert_eq!(goal_last_row["revision"], 1);
        assert_eq!(goal_last_row["position"], json!(goal_positions[1]));
        assert!(goal_last["next_cursor"].is_null());

        let mut cursor = None;
        for (index, (id, status, revision)) in [("tsk_a", "todo", 2), ("tsk_z", "done", 1)]
            .into_iter()
            .enumerate()
        {
            let page = result(read(list_tasks("goal_a", cursor.as_ref()), lease, NOW).await);
            assert_eq!(
                page["total"], 2,
                "the count covers the entire filtered snapshot"
            );
            let row = only_item(&page);
            assert_eq!(row["id"], id);
            assert_eq!(row["goalId"], "goal_a");
            assert_eq!(row["description"], width);
            assert_eq!(row["status"], status);
            assert_eq!(row["revision"], revision);
            assert_eq!(row["position"], json!(task_positions[index]));

            if index == 0 {
                let token = next(&page);
                assert_eq!(
                    read(list_tasks("goal_z", Some(&token)), lease, NOW)
                        .await
                        .expect_err("a cursor is bound to its goal"),
                    orch_proto::v3::page::invalid_cursor_error()
                );
                if lease.is_some() {
                    let before = asked.get();
                    assert_refused(
                        read(list_tasks("goal_a", Some(&token)), None, NOW + 1).await,
                        ErrorCode::NotPermitted,
                        "a continuation whose lease was lost",
                    );
                    assert_eq!(asked.get(), before);
                }
                cursor = Some(token);
            } else {
                assert!(page["next_cursor"].is_null(), "the walk has no extra page");
            }
        }
    }
    assert_eq!(asked.get(), 12, "each admitted page asks for one snapshot");
    stop_and_reopen(runtime, &fixture.data).await;
    for (path, bytes) in decoys {
        assert_eq!(std::fs::read(path).expect("the file decoy remains"), bytes);
    }

    let (mut tasks, runs, leases, saved) = work_state(&fixture.data, &caller).await;
    tasks.sort();
    let mut expected = [
        ("tsk_a".to_owned(), 2),
        ("tsk_m".to_owned(), 1),
        ("tsk_z".to_owned(), 1),
        (SEEDED_TASK.to_owned(), 1),
    ];
    expected.sort();
    assert_eq!(tasks, expected);
    assert_eq!((runs, leases, saved), (0, 0, Some(false)));

    let storage = open_storage(&fixture.data);
    let snapshot = storage
        .read(caller)
        .await
        .expect("the released project is readable");
    for (id, title, status, revision) in [
        ("goal_a", "First stored goal", "active", 2),
        ("goal_m", "Paused goal", "paused", 1),
        ("goal_z", "Second stored goal", "active", 1),
    ] {
        let row = snapshot
            .get(EntityKind::Goal, id)
            .await
            .expect("the stored goal is readable")
            .expect("the goal remains after stop");
        assert_eq!(row.entity, goal(id, title, status));
        assert_eq!(row.revision.get(), revision);
    }
    // IDs begin at one, so a start intent would leave the first row even if settled.
    assert!(
        snapshot
            .read_intent(1)
            .await
            .expect("the intent lookup succeeds")
            .is_none()
    );
    drop(snapshot);
    storage.close().await.expect("inspection finishes");
}

#[test]
fn a_running_joined_owner_answers_goal_point_reads_from_its_own_rows() {
    within(exercise_goal_points);
}

async fn exercise_goal_points() {
    let fixture = fixture().await;
    let project = fixture.served.key.as_str();
    let caller = owner(project);
    let expected = [
        (goal("goal_point", "Stored goal", "active"), 2),
        (linked_task("tsk_done", "goal_point", "done", "Done"), 1),
        (linked_task("tsk_open", "goal_point", "todo", "Open"), 2),
        (
            linked_task("tsk_other", "goal_other", "todo", "Unlinked"),
            1,
        ),
        (entry("goal_point-progress", "Halfway", Some(NOW)), 1),
        (
            entry("goal_orphan-progress", "Note without a goal", None),
            1,
        ),
    ];
    let rows = expected.clone();
    let storage = open_storage(&fixture.data);
    storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            let first = unit.create(goal("goal_point", "Before update", "active"))?;
            unit.update(rows[0].0.clone(), first.revision)?;
            unit.create(rows[1].0.clone())?;
            let first = unit.create(linked_task("tsk_open", "goal_point", "todo", "Before"))?;
            unit.update(rows[2].0.clone(), first.revision)?;
            for (row, _) in rows.into_iter().skip(3) {
                unit.create(row)?;
            }
            Ok(())
        })
        .await
        .expect("the goal, linked tasks and notes are stored");
    storage
        .transaction(owner("synthetic-other"), Lane::Entities, |unit| {
            unit.create(goal("goal_point", "Another project's goal", "active"))?;
            unit.create(goal("goal_missing", "Only in another project", "active"))?;
            unit.create(linked_task(
                "tsk_open",
                "goal_point",
                "todo",
                "Foreign task",
            ))?;
            unit.create(entry("goal_point-progress", "Foreign note", None))?;
            unit.create(entry("goal_missing-progress", "Foreign-only note", None))?;
            Ok(())
        })
        .await
        .expect("foreign rows cannot substitute for served rows");
    storage
        .close()
        .await
        .expect("seeding finishes before start");

    let paths = Paths::new(fixture.root.path());
    let decoys = [
        (
            paths.goal_path("goal_missing").expect("a valid goal path"),
            goal("goal_missing", "File-only goal", "active"),
        ),
        (
            paths.task_path("tsk_file").expect("a valid task path"),
            linked_task("tsk_file", "goal_point", "todo", "File-only task"),
        ),
        (
            paths
                .context_path("goal_missing-progress")
                .expect("a valid note path"),
            entry("goal_missing-progress", "File-only note", None),
        ),
    ]
    .map(|(path, row)| {
        let bytes = serde_json::to_vec(&json!(row)["value"]).expect("the decoy serializes");
        std::fs::create_dir_all(path.parent().expect("a decoy has a directory"))
            .expect("the invented file-store folder is created");
        std::fs::write(&path, &bytes).expect("the file-store decoy is written");
        (path, bytes)
    });

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let connection = cli();
    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let owner_record = record(&connection, caller.clone(), None);
    let mut task_caller = task();
    task_caller.project = project.into();
    let task_record = record(&connection, task_caller, Some(held.clone()));
    let asked = Cell::new(0);

    let versioned = |(row, revision): &(Entity, u64)| {
        let mut value = json!(row)["value"].clone();
        value["revision"] = json!(revision);
        value
    };
    // The default order puts the open task first even though the done task was stored first.
    let expected_reply = json!({
        "goal": versioned(&expected[0]),
        "tasks": [versioned(&expected[2]), versioned(&expected[1])],
    });
    let mut at_cutoff = expected_reply.clone();
    at_cutoff["progress"] = json!("Halfway");
    for (auth, lease) in [(&owner_record, None), (&task_record, Some(&held))] {
        let read = async |op: &str, id: &str, now_ms| {
            answer(
                &served_facts(project, lease, now_ms),
                &connection,
                Some(auth),
                &frame(op, json!({"id": id})),
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await
        };
        assert_eq!(result(read("goal.get", "goal_point", NOW).await), at_cutoff);
        assert_eq!(
            result(read("goal.get", "goal_point", NOW + 1).await),
            expected_reply
        );
        for (id, now, note) in [
            ("goal_point", NOW, json!("Halfway")),
            ("goal_point", NOW + 1, Value::Null),
            ("goal_orphan", NOW, json!("Note without a goal")),
            ("goal_missing", NOW, Value::Null),
        ] {
            assert_eq!(result(read("goal.progress", id, now).await), note, "{id}");
        }
        for id in ["goal_orphan", "goal_missing"] {
            assert_refused(
                read("goal.get", id, NOW).await,
                ErrorCode::NotFound,
                "the goal is absent from the served project",
            );
        }
    }
    assert_eq!(
        asked.get(),
        16,
        "each admitted point read asks for one snapshot"
    );
    stop_and_reopen(runtime, &fixture.data).await;
    for (path, bytes) in decoys
        .into_iter()
        .chain([(fixture.decoy, fixture.decoy_bytes)])
    {
        assert_eq!(std::fs::read(path).expect("the file decoy remains"), bytes);
    }

    let (mut tasks, runs, leases, saved) = work_state(&fixture.data, &caller).await;
    tasks.sort();
    assert_eq!(
        tasks,
        ["tsk_done", "tsk_open", "tsk_other", SEEDED_TASK]
            .into_iter()
            .zip([1, 2, 1, 1])
            .map(|(id, revision)| (id.to_owned(), revision))
            .collect::<Vec<_>>(),
    );
    assert_eq!((runs, leases, saved), (0, 0, Some(false)));

    let storage = open_storage(&fixture.data);
    let snapshot = storage
        .read(caller)
        .await
        .expect("the released project is readable");
    for (entity, revision) in expected {
        let row = snapshot
            .get(entity.kind(), entity.id())
            .await
            .expect("the stored row is readable")
            .expect("point reads leave the row in storage");
        assert_eq!(row.entity, entity);
        assert_eq!(row.revision.get(), revision);
    }
    assert!(
        snapshot
            .read_intent(1)
            .await
            .expect("the intent lookup succeeds")
            .is_none()
    );
    drop(snapshot);
    storage.close().await.expect("inspection finishes");
}
