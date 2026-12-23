use super::tests::{at, cli, context, list_authority, owner, reply_body, request, sqlite};
use super::*;
use orch_core::store::StorageExt;
use orch_proto::frame::RequestId;
use serde_json::json;

fn task(id: &str, status: &str, goal: &str) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": id, "description": "", "status": status,
            "goalId": goal, "priority": 2, "created_at": at(0), "updated_at": at(0),
            "attempts": 0, "max_attempts": 1,
        }))
        .unwrap(),
    ))
}

fn goal(id: &str, status: &str) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": id, "description": "", "status": status, "created_at": at(0),
        }))
        .unwrap(),
    ))
}

fn agent(id: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "shell", "config": {}, "status": "idle",
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0},
        }))
        .unwrap(),
    ))
}

fn team(id: &str) -> Entity {
    Entity::Team(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "status": "active", "members": [], "task_pool": [],
            "lead_agent_id": "agt_a", "created_at": at(0), "updated_at": at(0),
            "config": orch_domain::TeamConfig::default(),
        }))
        .unwrap(),
    ))
}

async fn read_reply(
    storage: &SqliteStorage,
    mut request: RequestFrame3,
    id: u64,
    commit_seq: u64,
) -> Value {
    request.id = RequestId(id.try_into().unwrap());
    reply_body(
        dispatch_list_reply(
            storage,
            &list_authority(&owner(), &cli()),
            &request,
            commit_seq,
        )
        .await
        .unwrap(),
        id,
        commit_seq,
    )
}

fn assert_item(body: &Value, expected: &Entity, revision: u64) {
    let page: Page<Versioned<Value>> = serde_json::from_value(body.clone()).unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(
        page.items[0].entity,
        serde_json::to_value(expected).unwrap()["value"]
    );
    assert_eq!(page.items[0].revision.get(), revision);
}

async fn records(storage: &SqliteStorage, rows: &[Entity]) -> Vec<Record> {
    let snapshot = storage.read(owner()).await.unwrap();
    let mut records = Vec::new();
    for row in rows {
        records.push(snapshot.get(row.kind(), row.id()).await.unwrap().unwrap());
    }
    records
}

#[tokio::test]
async fn entity_list_replies_preserve_filtered_order_versions_and_optional_counts() {
    let rows = vec![
        task("tsk_c", "todo", "goal_a"),
        task("tsk_b", "todo", "goal_b"),
        task("tsk_d", "done", "goal_a"),
        task("tsk_a", "todo", "goal_a"),
        goal("goal_c", "active"),
        goal("goal_b", "paused"),
        goal("goal_a", "active"),
        agent("agt_z"),
        agent("agt_a"),
        team("team_z"),
        team("team_a"),
    ];
    let (storage, _root) = sqlite(rows.clone()).await;
    for row in [&rows[0], &rows[2], &rows[4], &rows[7], &rows[9]] {
        let row = row.clone();
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                let old = unit.get(row.kind(), row.id())?.unwrap();
                unit.update(row, old.revision).map(|_| ())
            })
            .await
            .unwrap();
    }
    let before = records(&storage, &rows).await;
    assert!(before[0].revision.get() > 1);

    for (op, args, changed_args, expected) in [
        (
            "task.list",
            r#""status":"todo","goal_id":"goal_a","#,
            r#""status":"todo","goal_id":"goal_b","#,
            &[3, 0][..],
        ),
        (
            "goal.tasks",
            r#""id":"goal_a","#,
            r#""id":"goal_b","#,
            &[3, 0, 2],
        ),
        (
            "goal.list",
            r#""status":"active","#,
            r#""status":"paused","#,
            &[6, 4],
        ),
        ("agent.list", "", "", &[8, 7]),
        ("team.list", "", "", &[10, 9]),
    ] {
        let mut cursor = None;
        for (page_index, &row_index) in expected.iter().enumerate() {
            let mut req = request(op, args, cursor.as_ref());
            req.page.as_mut().unwrap().with_count = page_index == 0;
            let id = 11 + page_index as u64;
            let body = read_reply(&storage, req, id, 50 + id).await;
            assert_item(&body, &rows[row_index], before[row_index].revision.get());
            if page_index == 0 {
                assert_eq!(body["total"], expected.len(), "{op}");
            } else {
                assert!(body.get("total").is_none(), "{op}");
            }
            let page: Page<Versioned<Value>> = serde_json::from_value(body).unwrap();
            cursor = page.next_cursor;
            assert_eq!(cursor.is_some(), page_index + 1 < expected.len(), "{op}");

            if page_index == 0 {
                let mut wrong = request(op, changed_args, cursor.as_ref());
                if args == changed_args {
                    wrong.page.as_mut().unwrap().sort = Sort::Name;
                }
                assert_eq!(
                    dispatch_list_reply(&storage, &list_authority(&owner(), &cli()), &wrong, 0)
                        .await
                        .unwrap_err(),
                    invalid_cursor_error(),
                    "{op}"
                );
            }
        }
    }
    assert_eq!(records(&storage, &rows).await, before);
}

#[tokio::test]
async fn context_list_reply_preserves_live_at_across_resume_and_refuses_a_changed_instant() {
    let now = SystemClock.now_ms();
    let expires_at = now + 3_600_000;
    let rows = vec![
        context("k3", None),
        context("k2", Some(iso_from_epoch_ms(expires_at))),
        context("k0", Some(iso_from_epoch_ms(now - 3_600_000))),
        context("k1", None),
    ];
    let (storage, _root) = sqlite(rows.clone()).await;
    let before = records(&storage, &rows).await;

    let first = read_reply(&storage, request("context.list", "", None), 17, 51).await;
    assert_item(&first, &rows[3], 1);
    assert_eq!(first["total"], 3);
    let first: Page<Versioned<Value>> = serde_json::from_value(first).unwrap();
    let cursor = first.next_cursor.unwrap();
    let (as_of, token) = time::open(&cursor).unwrap();
    assert!((now..expires_at).contains(&as_of));

    let mut resumed = request("context.list", "", Some(&cursor));
    resumed.page.as_mut().unwrap().with_count = false;
    let second = read_reply(&storage, resumed.clone(), 18, 52).await;
    assert_item(&second, &rows[1], 1);
    assert!(second.get("total").is_none());
    let second: Page<Versioned<Value>> = serde_json::from_value(second).unwrap();
    let next = second.next_cursor.unwrap();
    assert_eq!(time::open(&next).unwrap().0, as_of);

    // A continuation after expiration still uses the cutoff of page one.
    let later = list_page_at(&storage, owner(), &resumed, expires_at + 1)
        .await
        .unwrap();
    assert_eq!(later.items[0].entity["key"], "k2");

    let last = read_reply(&storage, request("context.list", "", Some(&next)), 19, 53).await;
    assert_item(&last, &rows[0], 1);
    assert_eq!(last["total"], 3);
    assert!(last.get("next_cursor").is_none());

    let moved = time::seal(as_of + 1, token).unwrap();
    let wrong = request("context.list", "", Some(&moved));
    assert_eq!(
        dispatch_list_reply(&storage, &list_authority(&owner(), &cli()), &wrong, 54)
            .await
            .unwrap_err(),
        invalid_cursor_error()
    );
    assert_eq!(records(&storage, &rows).await, before);
}
