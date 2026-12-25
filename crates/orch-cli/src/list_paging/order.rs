//! The 1.0 order of a completed walk (spec R49, AP4; plan T17), **inactive**:
//! nothing calls this until the commands speak protocol 3 (plan T24).
//!
//! A walk reads a list by the sort `id`. 1.0 ordered it by a key of each entity
//! and, among equal keys, by the order of saves, for which a row carries the
//! store's `position`. A row without one cannot be placed, so then the whole
//! walk keeps the order it was received in, and [`Restored::Received`] says so.
//! There is no partial sort, no second walk, no tie break by id and no error.
//!
//! Pages may come from different states. The result is the rows as each was
//! observed, sorted by the keys observed with them; it is not a claim that the
//! list was ever in that order at one instant.

use orch_domain::{Agent, Goal, Message, Task, TaskStatus, goal_status_order};
use orch_proto::v3::page::Positioned;
use orch_proto::v3::revision::Versioned;
use std::cmp::Ordering;

/// One row of a positioned list, as [`walk_all`](super::walk_all) collects it.
pub type Row<T> = Versioned<Positioned<T>>;

/// The entities of a completed walk, without `position` or `revision`, and which
/// order they are in.
#[derive(Debug, Clone, PartialEq)]
#[must_use]
pub enum Restored<T> {
    /// Every row had a position: sorted by 1.0's keys, then by position.
    Legacy(Vec<T>),
    /// At least one row had none: the walk's own order, unchanged.
    Received(Vec<T>),
}

/// `task.list` and `goal.tasks`.
pub fn tasks(rows: Vec<Row<Task>>) -> Restored<Task> {
    restore(rows, |a, b| {
        task_rank(a.status)
            .cmp(&task_rank(b.status))
            .then_with(|| b.updated_at.cmp(&a.updated_at))
    })
}

/// `goal.list`.
pub fn goals(rows: Vec<Row<Goal>>) -> Restored<Goal> {
    restore(rows, |a, b| {
        goal_status_order(a.status)
            .cmp(&goal_status_order(b.status))
            .then_with(|| {
                // 1.0 sorts an absent `updated_at` as an empty one.
                let a_time = a.updated_at.as_deref().unwrap_or("");
                let b_time = b.updated_at.as_deref().unwrap_or("");
                b_time.cmp(a_time)
            })
    })
}

/// `agent.list`, whose order is that of saves alone. The rows are the stored
/// agents only: the caller appends the remote ones once, afterwards.
pub fn agents(rows: Vec<Row<Agent>>) -> Restored<Agent> {
    restore(rows, |_, _| Ordering::Equal)
}

/// `message.list` and `message.inbox`.
pub fn messages(rows: Vec<Row<Message>>) -> Restored<Message> {
    restore(rows, |a, b| a.created_at.cmp(&b.created_at))
}

/// 1.0's display rank of a task status. The file store's own is private, and this
/// crate has no dependency on it outside tests.
fn task_rank(status: TaskStatus) -> u8 {
    match status {
        TaskStatus::InProgress => 0,
        TaskStatus::Retrying => 1,
        TaskStatus::Review => 2,
        TaskStatus::Todo => 3,
        TaskStatus::Done => 4,
        TaskStatus::Failed => 5,
        TaskStatus::Cancelled => 6,
    }
}

/// Sort by `key`, then by position, when every row has one.
fn restore<T>(mut rows: Vec<Row<T>>, key: impl Fn(&T, &T) -> Ordering) -> Restored<T> {
    let positioned = rows.iter().all(|row| row.entity.position.is_some());
    if positioned {
        rows.sort_by(|a, b| {
            key(&a.entity.entity, &b.entity.entity)
                .then_with(|| a.entity.position.cmp(&b.entity.position))
        });
    }
    let entities = rows.into_iter().map(|row| row.entity.entity).collect();
    if positioned {
        Restored::Legacy(entities)
    } else {
        Restored::Received(entities)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::list_paging::walk_all;
    use orch_core::storage::{
        AgentStore, GoalFilter, GoalStore, MessageStore, TaskFilter, TaskStore,
    };
    use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt};
    use orch_daemon::ops::protocol3::list_page_at;
    use orch_infra::clock::SystemClock;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::agent::host_capability;
    use orch_infra::storage::{
        FileAgentStore, FileGoalStore, FileMessageStore, FileTaskStore, Paths,
    };
    use orch_proto::error::ErrorBody;
    use orch_proto::v3::page::{Cursor, Page, Position, invalid_cursor_error};
    use orch_proto::v3::request::RequestFrame3;
    use orch_proto::v3::revision::Revision;
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use serde_json::{Value, json};
    use std::collections::VecDeque;
    use std::sync::Arc;

    const AT: &str = "2026-01-01T00:00:00.000Z";
    const LATER: &str = "2026-01-02T00:00:00.000Z";
    const NOW: i64 = 1_768_003_200_000;

    fn task(id: &str, status: &str, updated_at: &str) -> Task {
        serde_json::from_value(json!({
            "id": id, "title": id, "description": "", "status": status, "goalId": "goal_a",
            "priority": 2, "created_at": AT, "updated_at": updated_at,
            "attempts": 0, "max_attempts": 1,
        }))
        .unwrap()
    }

    fn goal(id: &str, status: &str, updated_at: Option<&str>) -> Goal {
        let mut goal: Goal = serde_json::from_value(json!({
            "id": id, "title": id, "description": "", "status": status, "created_at": AT,
        }))
        .unwrap();
        goal.updated_at = updated_at.map(str::to_owned);
        goal
    }

    fn agent(id: &str) -> Agent {
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "shell", "config": {}, "status": "idle",
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0},
        }))
        .unwrap()
    }

    fn message(id: &str, created_at: &str) -> Message {
        serde_json::from_value(json!({
            "id": id, "channel": "direct", "from_agent_id": "agt_s", "to_agent_id": "agt_1",
            "subject": id, "body": "synthetic", "created_at": created_at, "status": "pending",
        }))
        .unwrap()
    }

    fn row<T>(entity: T, position: Option<u64>) -> Row<T> {
        Versioned {
            entity: Positioned {
                entity,
                position: position.map(|p| Position::new(p).unwrap()),
            },
            revision: Revision::new(1).unwrap(),
        }
    }

    fn task_id(row: &Row<Task>) -> &str {
        &row.entity.entity.id
    }

    fn goal_id(row: &Row<Goal>) -> &str {
        &row.entity.entity.id
    }

    fn agent_id(row: &Row<Agent>) -> &str {
        &row.entity.entity.id
    }

    fn message_id(row: &Row<Message>) -> &str {
        &row.entity.entity.id
    }

    fn ids(rows: &Restored<Agent>) -> Vec<&str> {
        let (Restored::Legacy(rows) | Restored::Received(rows)) = rows;
        rows.iter().map(|row| row.id.as_str()).collect()
    }

    fn task_ids(rows: &[Task]) -> Vec<&str> {
        rows.iter().map(|row| row.id.as_str()).collect()
    }

    /// A completed walk over `script`, one answer a request. An answer has a
    /// continuation while another follows it.
    async fn walk<T>(
        script: impl IntoIterator<Item = Result<Vec<Row<T>>, ErrorBody>>,
        id_of: fn(&Row<T>) -> &str,
    ) -> Vec<Row<T>> {
        let mut script: VecDeque<_> = script.into_iter().collect();
        let mut calls = 0;
        walk_all(
            async |_| {
                calls += 1;
                let answer = script.pop_front().expect("a scripted answer");
                let next_cursor =
                    (!script.is_empty()).then(|| Cursor::new(calls.to_string()).unwrap());
                answer.map(|items| Page {
                    items,
                    next_cursor,
                    total: None,
                })
            },
            id_of,
        )
        .await
        .unwrap()
    }

    fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "p".into(),
        }
    }

    /// The SQLite backend, with `rows` created in their order.
    async fn sqlite(rows: Vec<Entity>) -> (SqliteStorage, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        for row in rows {
            storage
                .transaction(owner(), Lane::Entities, move |unit| {
                    unit.create(row).map(|_| ())
                })
                .await
                .unwrap();
        }
        (storage, root)
    }

    /// Walk `op` two rows a page by `id`, through the daemon's own projection
    /// and the wire form of each page.
    async fn walk_daemon<T: DeserializeOwned>(
        storage: &SqliteStorage,
        op: &str,
        args: &str,
        id_of: fn(&Row<T>) -> &str,
    ) -> Vec<Row<T>> {
        walk_all(
            async |cursor: Option<Cursor>| -> Result<Page<Row<T>>, ErrorBody> {
                let cursor =
                    cursor.map_or_else(String::new, |c| format!(r#","cursor":"{}""#, c.as_str()));
                let frame = RequestFrame3::parse(&format!(
                    r#"{{"id":1,"req":{{"op":"{op}","args":{{{args}"limit":2,"sort":"id"{cursor}}}}}}}"#
                ))
                .expect("a valid frame");
                let page = list_page_at(storage, owner(), &frame, NOW).await?;
                let wire = serde_json::to_string(&page).unwrap();
                Ok(serde_json::from_str::<Page<Row<T>>>(&wire).unwrap())
            },
            id_of,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn observed_rows_are_sorted_without_a_snapshot_claim() {
        // The store starts c@1, a@2, b@3. Page one reads a and b; then a moves
        // to 4 and c to 5, and page two reads c@5. The store held c-a-b, c-b-a
        // and b-a-c, never a-b-c: the documented limit, not a defect.
        let rows = walk(
            [
                Ok(vec![row(agent("a"), Some(2)), row(agent("b"), Some(3))]),
                Ok(vec![row(agent("c"), Some(5))]),
            ],
            agent_id,
        )
        .await;
        let restored = agents(rows);
        assert!(matches!(restored, Restored::Legacy(_)));
        assert_eq!(ids(&restored), ["a", "b", "c"]);
    }

    #[tokio::test]
    async fn full_positions_restore_the_legacy_order_of_tasks() {
        // Inserted against the order of ids, with equal keys that a page of two
        // splits.
        let inserted = [
            task("tsk_f", "todo", AT),
            task("tsk_e", "done", AT),
            task("tsk_d", "todo", LATER),
            task("tsk_c", "todo", AT),
            task("tsk_b", "in_progress", AT),
            task("tsk_a", "todo", AT),
        ];
        let root = tempfile::tempdir().unwrap();
        let legacy = FileTaskStore::new(Paths::new(root.path()));
        for row in &inserted {
            legacy.save(row).await.unwrap();
        }
        let expected = legacy.list(&TaskFilter::default()).await.unwrap();
        assert_eq!(
            task_ids(&expected),
            ["tsk_b", "tsk_d", "tsk_f", "tsk_c", "tsk_a", "tsk_e"]
        );

        let entities = inserted
            .iter()
            .map(|row| Entity::Task(Box::new(row.clone())))
            .collect();
        let (storage, _data) = sqlite(entities).await;
        for (op, args) in [("task.list", ""), ("goal.tasks", r#""id":"goal_a","#)] {
            let rows = walk_daemon(&storage, op, args, task_id).await;
            assert_eq!(tasks(rows), Restored::Legacy(expected.clone()), "{op}");
        }
    }

    #[tokio::test]
    async fn full_positions_restore_the_legacy_order_of_goals() {
        let inserted = [
            goal("goal_e", "active", None),
            goal("goal_d", "active", Some(LATER)),
            goal("goal_c", "paused", Some(LATER)),
            goal("goal_b", "active", None),
            goal("goal_a", "active", Some(AT)),
        ];
        let root = tempfile::tempdir().unwrap();
        let legacy = FileGoalStore::new(Paths::new(root.path()));
        for row in &inserted {
            legacy.save(row).await.unwrap();
        }
        let expected = legacy.list(&GoalFilter::default()).await.unwrap();
        let order: Vec<_> = expected.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(order, ["goal_d", "goal_a", "goal_e", "goal_b", "goal_c"]);

        let entities = inserted
            .iter()
            .map(|row| Entity::Goal(Box::new(row.clone())))
            .collect();
        let (storage, _data) = sqlite(entities).await;
        let rows = walk_daemon(&storage, "goal.list", "", goal_id).await;
        assert_eq!(goals(rows), Restored::Legacy(expected));
    }

    #[tokio::test]
    async fn full_positions_restore_the_legacy_order_of_agents() {
        let inserted = [agent("agt_c"), agent("agt_b"), agent("agt_a")];
        let root = tempfile::tempdir().unwrap();
        let legacy = FileAgentStore::new(Paths::new(root.path()));
        for row in &inserted {
            legacy.save(row).await.unwrap();
        }
        let expected = legacy.list().await.unwrap();
        let order: Vec<_> = expected.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(order, ["agt_c", "agt_b", "agt_a"]);

        let entities = inserted
            .iter()
            .map(|row| Entity::Agent(Box::new(row.clone())))
            .collect();
        let (storage, _data) = sqlite(entities).await;
        let rows = walk_daemon(&storage, "agent.list", "", agent_id).await;
        let Restored::Legacy(restored) = agents(rows) else {
            panic!("every row has a position");
        };
        // Every field, the order and the host's capability included (#1228).
        assert_eq!(restored, expected);
        for row in &restored {
            assert_eq!(row.capabilities, [host_capability()], "{}", row.id);
        }

        // The capability belongs to the read: SQLite still holds the stored
        // list, here empty (R142).
        let snapshot = storage.read(owner()).await.unwrap();
        for row in &inserted {
            let stored = snapshot
                .get(EntityKind::Agent, &row.id)
                .await
                .unwrap()
                .unwrap();
            assert!(row.capabilities.is_empty(), "{}", row.id);
            assert_eq!(stored.entity, Entity::Agent(Box::new(row.clone())));
        }
    }

    #[tokio::test]
    async fn full_positions_restore_the_legacy_order_of_messages() {
        let inserted = [
            message("msg_d", LATER),
            message("msg_c", AT),
            message("msg_b", AT),
            message("msg_a", AT),
        ];
        let root = tempfile::tempdir().unwrap();
        let legacy = FileMessageStore::new(Paths::new(root.path()), Arc::new(SystemClock));
        for row in &inserted {
            legacy.save(row).await.unwrap();
        }
        let listed = legacy.list().await.unwrap();
        let order: Vec<_> = listed.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(order, ["msg_c", "msg_b", "msg_a", "msg_d"]);
        let pending = legacy.list_pending("agt_1").await.unwrap();

        let entities = inserted
            .iter()
            .map(|row| Entity::Message(Box::new(row.clone())))
            .collect();
        let (storage, _data) = sqlite(entities).await;
        let rows = walk_daemon(&storage, "message.list", "", message_id).await;
        assert_eq!(messages(rows), Restored::Legacy(listed));
        let args = r#""agent_id":"agt_1","#;
        let rows = walk_daemon(&storage, "message.inbox", args, message_id).await;
        assert_eq!(messages(rows), Restored::Legacy(pending));
    }

    #[tokio::test]
    async fn an_absent_and_an_empty_goal_time_tie_and_position_decides() {
        for inserted in [
            [("goal_b", None), ("goal_a", Some(""))],
            [("goal_b", Some("")), ("goal_a", None)],
        ] {
            let inserted = inserted.map(|(id, at)| goal(id, "active", at));
            let root = tempfile::tempdir().unwrap();
            let legacy = FileGoalStore::new(Paths::new(root.path()));
            for row in &inserted {
                legacy.save(row).await.unwrap();
            }
            let expected = legacy.list(&GoalFilter::default()).await.unwrap();
            let order: Vec<_> = expected.iter().map(|row| row.id.as_str()).collect();
            assert_eq!(order, ["goal_b", "goal_a"]);

            let entities = inserted
                .iter()
                .map(|row| Entity::Goal(Box::new(row.clone())))
                .collect();
            let (storage, _data) = sqlite(entities).await;
            let rows = walk_daemon(&storage, "goal.list", "", goal_id).await;
            assert_eq!(goals(rows), Restored::Legacy(expected));
        }
    }

    #[tokio::test]
    async fn task_rank_matches_the_file_store_for_every_status() {
        let root = tempfile::tempdir().unwrap();
        let legacy = FileTaskStore::new(Paths::new(root.path()));
        let statuses = [
            "cancelled",
            "failed",
            "done",
            "todo",
            "review",
            "retrying",
            "in_progress",
        ];
        for status in statuses {
            legacy.save(&task(status, status, AT)).await.unwrap();
        }
        let listed = legacy.list(&TaskFilter::default()).await.unwrap();
        assert_eq!(listed.len(), statuses.len());
        assert!(
            listed
                .windows(2)
                .all(|w| task_rank(w[0].status) < task_rank(w[1].status)),
            "{:?}",
            task_ids(&listed)
        );
    }

    #[tokio::test]
    async fn a_missing_position_keeps_the_received_order_of_the_whole_walk() {
        // Keys and positions would both reorder these, were any sort applied.
        let a = |position| row(task("a", "done", AT), position);
        let b = |position| row(task("b", "todo", AT), position);
        let c = |position| row(task("c", "in_progress", AT), position);
        for (case, first, second) in [
            ("all missing", vec![a(None), b(None)], vec![c(None)]),
            (
                "mixed across pages",
                vec![a(Some(9)), b(Some(4))],
                vec![c(None)],
            ),
            (
                "mixed in one page",
                vec![a(Some(9)), b(None)],
                vec![c(Some(1))],
            ),
        ] {
            let rows = walk([Ok(first), Ok(second)], task_id).await;
            let Restored::Received(rows) = tasks(rows) else {
                panic!("{case}: a row without a position cannot be placed");
            };
            assert_eq!(task_ids(&rows), ["a", "b", "c"], "{case}");
        }
    }

    #[tokio::test]
    async fn a_position_missing_from_a_dropped_buffer_does_not_count() {
        let rows = walk(
            [
                Ok(vec![row(agent("a"), None), row(agent("b"), Some(2))]),
                Err(invalid_cursor_error()),
                Ok(vec![row(agent("a"), Some(2)), row(agent("b"), Some(1))]),
                Ok(vec![row(agent("c"), Some(3))]),
            ],
            agent_id,
        )
        .await;
        let restored = agents(rows);
        assert!(matches!(restored, Restored::Legacy(_)));
        assert_eq!(ids(&restored), ["b", "a", "c"]);
    }

    #[test]
    fn restored_rows_have_neither_position_nor_revision() {
        fn assert_plain<T: Serialize>(restored: Restored<T>) {
            let (Restored::Legacy(rows) | Restored::Received(rows)) = restored;
            for row in rows {
                let Value::Object(object) = serde_json::to_value(row).unwrap() else {
                    panic!("an entity is an object");
                };
                assert!(!object.contains_key("position"));
                assert!(!object.contains_key("revision"));
            }
        }
        assert_plain(tasks(vec![row(task("a", "todo", AT), Some(1))]));
        assert_plain(goals(vec![row(goal("a", "active", None), None)]));
        assert_plain(agents(vec![row(agent("a"), Some(1))]));
        assert_plain(messages(vec![row(message("a", AT), None)]));
    }
}
