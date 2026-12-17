//! Cursor-paged lists at the dispatcher (spec R9, R10, R49), inactive: the list
//! executor of `orch_daemon::ops::protocol3` against the port's reference storage.

mod protocol3_support;

use std::sync::Arc;

use async_trait::async_trait;
use orch_core::storage::ContextEntry;
use orch_core::store::{
    Caller, CommitEvidence, Entity, Lane, ReadSnapshot, Result as StoreResult, Storage, StorageExt,
    StoreError, WriteWork,
};
use orch_core::test_support::{make_agent, make_run};
use orch_daemon::ops::protocol3::list_page;
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::v3::page::is_invalid_cursor;
use orch_proto::v3::request::RequestFrame3;
use protocol3_support::*;

fn list(op: &str, args: &str) -> RequestFrame3 {
    frame(&format!(r#"{{"op":"{op}","args":{args}}}"#))
}

async fn tasks(storage: &(impl Storage + ?Sized), me: &Caller, ids: &[&str]) {
    for id in ids {
        create_task(storage, me, id).await;
    }
}

fn ids(
    page: &orch_proto::v3::page::Page<orch_proto::v3::revision::Versioned<serde_json::Value>>,
) -> Vec<String> {
    page.items
        .iter()
        .map(|i| i.entity["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn list_operations_page() {
    let storage = Counting::new();
    let me = owner("me", "p");
    tasks(
        &*storage,
        &me,
        &["tsk_a", "tsk_b", "tsk_c", "tsk_d", "tsk_e"],
    )
    .await;

    let first = list_page(
        &*storage,
        me.clone(),
        &list("task.list", r#"{"limit":2,"sort":"id","with_count":true}"#),
    )
    .await
    .unwrap();
    assert_eq!(ids(&first), ["tsk_a", "tsk_b"]);
    assert_eq!(
        first.total,
        Some(5),
        "the count is of the whole filter, not of the page"
    );
    assert!(
        first.items.iter().all(|i| i.revision.get() == 1),
        "every row carries its revision"
    );
    let cursor = first.next_cursor.clone().expect("more rows remain");

    let args = |cursor: &str, count: bool| {
        format!(r#"{{"limit":2,"sort":"id","cursor":"{cursor}","with_count":{count}}}"#)
    };
    let second = list_page(
        &*storage,
        me.clone(),
        &list("task.list", &args(cursor.as_str(), false)),
    )
    .await
    .unwrap();
    assert_eq!(ids(&second), ["tsk_c", "tsk_d"]);
    assert_eq!(second.total, None, "no count unless asked");
    let third = list_page(
        &*storage,
        me.clone(),
        &list(
            "task.list",
            &args(second.next_cursor.as_ref().unwrap().as_str(), false),
        ),
    )
    .await
    .unwrap();
    assert_eq!(ids(&third), ["tsk_e"]);
    assert!(
        third.next_cursor.is_none(),
        "no cursor once the rows are exhausted"
    );

    // Without paging arguments a list is one page of up to 100 rows.
    let all = list_page(&*storage, me, &list("task.list", "{}"))
        .await
        .unwrap();
    assert_eq!(all.items.len(), 5);
    assert!(all.next_cursor.is_none() && all.total.is_none());
}

#[tokio::test]
async fn every_paged_family_pages_by_the_sort_id() {
    let storage = Counting::new();
    let me = owner("me", "p");
    // agents
    for n in 1..=3 {
        let mut agent = make_agent();
        agent.id = format!("agt_{n}");
        agent.name = format!("Agent{n}");
        storage
            .transaction(me.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Agent(Box::new(agent))).map(|_| ())
            })
            .await
            .unwrap();
    }
    // runs of one task and of another
    for (id, task) in [("run_1", "tsk_x"), ("run_2", "tsk_x"), ("run_3", "tsk_y")] {
        let mut run = make_run();
        run.id = id.into();
        run.task_id = task.into();
        storage
            .transaction(me.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Run(Box::new(run))).map(|_| ())
            })
            .await
            .unwrap();
    }
    // context
    for key in ["k1", "k2"] {
        let entry = ContextEntry {
            key: key.into(),
            value: "v".into(),
            created_at: "2025-01-01T00:00:00.000Z".into(),
            updated_at: "2025-01-01T00:00:00.000Z".into(),
            ttl_ms: None,
            expires_at: None,
        };
        storage
            .transaction(me.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Context(entry)).map(|_| ())
            })
            .await
            .unwrap();
    }
    // goal.tasks filters by the goal.
    let mut t = task("tsk_g1");
    t.goal_id = Some("goal_1".into());
    storage
        .transaction(me.clone(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(t))).map(|_| ())
        })
        .await
        .unwrap();
    create_task(&*storage, &me, "tsk_loose").await;

    for (op, args, expected) in [
        (
            "agent.list",
            r#"{"limit":2,"sort":"id"}"#,
            vec!["agt_1", "agt_2"],
        ),
        (
            "run.list",
            r#"{"limit":5,"sort":"id"}"#,
            vec!["run_1", "run_2", "run_3"],
        ),
        (
            "run.list",
            r#"{"task_id":"tsk_x","limit":5,"sort":"id"}"#,
            vec!["run_1", "run_2"],
        ),
        (
            "goal.tasks",
            r#"{"id":"goal_1","limit":5,"sort":"id"}"#,
            vec!["tsk_g1"],
        ),
    ] {
        let page = list_page(&*storage, me.clone(), &list(op, args))
            .await
            .unwrap_or_else(|e| panic!("{op}: {e:?}"));
        assert_eq!(ids(&page), expected, "{op} {args}");
    }
    let context = list_page(
        &*storage,
        me.clone(),
        &list("context.list", r#"{"limit":1,"sort":"id"}"#),
    )
    .await
    .unwrap();
    assert_eq!(context.items[0].entity["key"], "k1");
    assert!(context.next_cursor.is_some());
}

#[tokio::test]
async fn a_walk_returns_each_row_present_throughout_exactly_once() {
    let storage = Counting::new();
    let me = owner("me", "p");
    tasks(
        &*storage,
        &me,
        &["tsk_a", "tsk_b", "tsk_c", "tsk_d", "tsk_e"],
    )
    .await;
    let page = |cursor: Option<String>| {
        let args = match cursor {
            None => r#"{"limit":2,"sort":"id"}"#.to_owned(),
            Some(c) => format!(r#"{{"limit":2,"sort":"id","cursor":"{c}"}}"#),
        };
        list("task.list", &args)
    };
    let first = list_page(&*storage, me.clone(), &page(None)).await.unwrap();
    // Between the pages: a row not yet reached is deleted and rows are inserted on
    // both sides of the cursor.
    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            let rev = unit
                .get(orch_core::store::EntityKind::Task, "tsk_c")?
                .unwrap()
                .revision;
            unit.delete(orch_core::store::EntityKind::Task, "tsk_c", rev)?;
            unit.create(Entity::Task(Box::new(task("tsk_0"))))?;
            unit.create(Entity::Task(Box::new(task("tsk_f"))))?;
            Ok(())
        })
        .await
        .unwrap();
    let mut seen = ids(&first);
    let mut cursor = first.next_cursor.map(|c| c.as_str().to_owned());
    while let Some(c) = cursor {
        let next = list_page(&*storage, me.clone(), &page(Some(c)))
            .await
            .unwrap();
        seen.extend(ids(&next));
        cursor = next.next_cursor.map(|c| c.as_str().to_owned());
    }
    assert_eq!(
        seen,
        ["tsk_a", "tsk_b", "tsk_d", "tsk_e", "tsk_f"],
        "rows before the cursor are not repeated"
    );
}

#[tokio::test]
async fn a_cursor_used_with_another_sort_or_filter_is_the_restart_refusal() {
    let storage = Counting::new();
    let me = owner("me", "p");
    tasks(&*storage, &me, &["tsk_a", "tsk_b", "tsk_c"]).await;
    let first = list_page(
        &*storage,
        me.clone(),
        &list("task.list", r#"{"limit":1,"sort":"id"}"#),
    )
    .await
    .unwrap();
    let cursor = first.next_cursor.unwrap();
    for args in [
        format!(
            r#"{{"limit":1,"sort":"priority","cursor":"{}"}}"#,
            cursor.as_str()
        ),
        format!(
            r#"{{"limit":1,"sort":"id","status":"done","cursor":"{}"}}"#,
            cursor.as_str()
        ),
    ] {
        let error = list_page(&*storage, me.clone(), &list("task.list", &args))
            .await
            .unwrap_err();
        assert!(is_invalid_cursor(&error), "{args}: {error:?}");
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::InvalidArguments, Execution::NotExecuted)
        );
    }
    // A made-up cursor is the same refusal.
    let error = list_page(
        &*storage,
        me,
        &list("task.list", r#"{"limit":1,"sort":"id","cursor":"made-up"}"#),
    )
    .await
    .unwrap_err();
    assert!(is_invalid_cursor(&error), "{error:?}");
}

#[tokio::test]
async fn a_page_that_cannot_be_exact_is_refused_before_the_storage_is_read() {
    let storage = Counting::new();
    let me = owner("me", "p");
    for (op, args) in [
        ("run.list", r#"{"since_ms":1000}"#),
        ("message.list", r#"{"agent_id":"agt_1"}"#),
    ] {
        let error = list_page(&*storage, me.clone(), &list(op, args))
            .await
            .unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::InvalidArguments, Execution::NotExecuted),
            "{op}"
        );
    }
    // An operation that does not list is not a page.
    let error = list_page(
        &*storage,
        me,
        &frame(r#"{"op":"task.get","args":{"id":"t"}}"#),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(storage.touches(), 0);
}

/// A storage whose reads fail the way the SQLite adapter's do.
struct Failing(&'static str);

#[async_trait]
impl Storage for Failing {
    async fn read(&self, _: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
        Err(StoreError::Backend(orch_core::Error::other(self.0)))
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> StoreResult<()> {
        Err(StoreError::Backend(orch_core::Error::other(self.0)))
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> StoreResult<()> {
        Err(StoreError::Backend(orch_core::Error::other(self.0)))
    }
}

#[tokio::test]
async fn a_read_the_adapter_expired_or_could_not_serve_is_typed() {
    for (token, code) in [
        ("snapshot_expired", ErrorCode::SnapshotExpired),
        (
            "storage_unavailable: reader connection: operation SQLITE_CORRUPT",
            ErrorCode::StorageUnavailable,
        ),
        ("overloaded", ErrorCode::Overloaded),
    ] {
        let error = list_page(&Failing(token), owner("me", "p"), &list("task.list", "{}"))
            .await
            .unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (code, Execution::NotExecuted),
            "{token}"
        );
    }
    let error = list_page(
        &Failing("storage_unavailable_extra: fixture path"),
        owner("me", "p"),
        &list("task.list", "{}"),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::General, Execution::Unknown)
    );
    assert_eq!(error.message.as_str(), "storage operation failed");
}
