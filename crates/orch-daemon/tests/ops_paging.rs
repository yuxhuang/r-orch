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

/// A real SQLite `task.list` walk by `id` over task IDs that share a long prefix and are longer
/// than a cursor token can carry whole (R9, R10, R49, the `Cursor` row). The token of such an ID
/// is a reference to the row and holds a prefix, a length and a digest; the walk through the
/// inactive dispatcher must still return every row exactly once, in byte order, with a bounded
/// cursor, the count of the filter and an exhausted cursor at the end.
mod sqlite_long_ids {
    use super::*;
    use orch_domain::TaskStatus;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    type Page = orch_proto::v3::page::Page<orch_proto::v3::revision::Versioned<serde_json::Value>>;

    /// Bytes of ID that a token of `sort = id` carries whole: its 256 raw bytes less the
    /// 26-byte header (spec, `Cursor` row). One byte more and the token holds a reference.
    const INLINE_ID_BYTES: usize = 230;
    /// A token is at most 512 bytes of text.
    const TOKEN_BYTES: usize = 512;
    /// The longest stored ID.
    const MAX_ID_BYTES: usize = 65_536;

    /// An ID of exactly `len` bytes that begins with `tag`.
    fn id_of(len: usize, tag: &str) -> String {
        format!("{tag}{}", "k".repeat(len - tag.len()))
    }

    /// Distinct IDs in no particular order: two short ones that bracket the rest; consecutive
    /// lengths on both sides of the inline capacity, each the prefix of the next; a prefix of 400
    /// bytes that is an ID itself and four siblings that it begins, three of one length (only
    /// the digest tells those apart); and three of the longest length that share all but their
    /// last byte.
    fn dataset() -> Vec<String> {
        let mut ids = vec!["tsk_z".to_owned(), "tsk_a".to_owned()];
        for len in [
            INLINE_ID_BYTES + 2,
            INLINE_ID_BYTES - 1,
            INLINE_ID_BYTES + 1,
            INLINE_ID_BYTES,
        ] {
            ids.push(id_of(len, "tsk_b"));
        }
        let shared = format!("tsk_s{}", "s".repeat(395));
        for tail in ["3", "", "22", "1", "2"] {
            ids.push(format!("{shared}{tail}"));
        }
        let longest = format!("tsk_q{}", "q".repeat(MAX_ID_BYTES - 6));
        for tail in ["b", "c", "a"] {
            ids.push(format!("{longest}{tail}"));
        }
        ids
    }

    /// The dataset in the order of the sort `id`, the bytes of the IDs ascending.
    fn ordered() -> Vec<String> {
        let mut ids = dataset();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), dataset().len(), "the dataset's IDs are distinct");
        ids
    }

    /// Every second row of the order is done: the filters then skip over rows of the other
    /// status, as a page boundary on a long ID rarely falls on the next row of the filter.
    fn status_of(position: usize) -> TaskStatus {
        if position.is_multiple_of(2) {
            TaskStatus::Todo
        } else {
            TaskStatus::Done
        }
    }

    fn open(root: &tempfile::TempDir) -> SqliteStorage {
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
        SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
    }

    async fn seeded(root: &tempfile::TempDir, me: &Caller) -> SqliteStorage {
        let storage = open(root);
        for (position, id) in ordered().into_iter().enumerate().rev() {
            let mut entity = task(&id);
            entity.status = status_of(position);
            storage
                .transaction(me.clone(), Lane::Entities, move |unit| {
                    unit.create(Entity::Task(Box::new(entity))).map(|_| ())
                })
                .await
                .unwrap();
        }
        storage
    }

    async fn page(storage: &SqliteStorage, me: &Caller, args: &str) -> Page {
        list_page(storage, me.clone(), &list("task.list", args))
            .await
            .unwrap_or_else(|e| panic!("{args}: {e:?}"))
    }

    /// The first two hex digits of a token are its kind: 1 holds the last ID whole and 2 holds
    /// a reference to it (the layout of `task_adapter/cursor.rs`).
    fn kind(token: &str) -> &str {
        &token[..2]
    }

    /// Walks `task.list` by `id` in pages of `limit`, with the status filter `status` if any,
    /// and checks every page against `expected`, the rows of the filter in order.
    async fn walk(
        storage: &SqliteStorage,
        me: &Caller,
        status: Option<&str>,
        limit: usize,
        with_count: bool,
        expected: &[String],
    ) -> Vec<(Vec<String>, Option<String>)> {
        let filter = status.map_or_else(String::new, |s| format!(r#","status":"{s}""#));
        let mut pages = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let resume = cursor
                .as_ref()
                .map_or_else(String::new, |c| format!(r#","cursor":"{c}""#));
            let args = format!(
                r#"{{"limit":{limit},"sort":"id"{filter},"with_count":{with_count}{resume}}}"#
            );
            let page = page(storage, me, &args).await;
            assert_eq!(
                page.total,
                with_count.then(|| u64::try_from(expected.len()).unwrap()),
                "{args}: the count is of the whole filter, and only when asked"
            );
            assert!(page.items.iter().all(|i| i.revision.get() == 1), "{args}");
            cursor = page.next_cursor.as_ref().map(|c| c.as_str().to_owned());
            pages.push((ids(&page), cursor.clone()));
            assert!(
                pages.len() <= expected.len(),
                "{args}: the walk does not end"
            );
            if cursor.is_none() {
                break;
            }
        }
        let got: Vec<_> = pages.iter().flat_map(|(ids, _)| ids.clone()).collect();
        assert_eq!(
            got, expected,
            "{status:?} limit {limit}: every row once, in byte order"
        );
        assert_eq!(
            pages.len(),
            expected.len().div_ceil(limit),
            "{status:?} {limit}"
        );
        for (n, (page, token)) in pages.iter().enumerate() {
            let last = n + 1 == pages.len();
            assert!(!page.is_empty(), "no empty page, even at the end");
            assert!(last || page.len() == limit, "a short page is the last");
            // Exhausted exactly with the rows, a full last page included.
            assert_eq!(token.is_none(), last, "{status:?} limit {limit} page {n}");
            let Some(token) = token else { continue };
            assert!(token.len() <= TOKEN_BYTES, "{} bytes", token.len());
            assert!(
                token
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            );
            let whole = page.last().unwrap().len() <= INLINE_ID_BYTES;
            assert_eq!(kind(token), if whole { "01" } else { "02" }, "page {n}");
        }
        pages
    }

    #[tokio::test]
    async fn a_walk_by_id_crosses_the_inline_capacity_and_shared_prefixes_exactly_once() {
        let root = tempfile::tempdir().unwrap();
        let me = owner("me", "p");
        let storage = seeded(&root, &me).await;
        let all = ordered();
        assert!(all.iter().any(|id| id.len() == MAX_ID_BYTES));
        assert!(all.iter().any(|id| id.len() == INLINE_ID_BYTES));
        assert!(all.iter().any(|id| id.len() == INLINE_ID_BYTES + 1));

        // The sibling IDs of the 400-byte prefix sort by bytes, the prefix itself first.
        let siblings: Vec<_> = all.iter().filter(|id| id.starts_with("tsk_ss")).collect();
        assert_eq!(siblings.len(), 5);
        assert_eq!(siblings[0].len(), 400);
        assert!(
            siblings[1..]
                .iter()
                .all(|id| (401..=402).contains(&id.len()))
        );

        // Page sizes that end a page on every kind of row, and 7 and 14, which divide the rows.
        for limit in [1, 2, 3, 4, 7, 14] {
            let pages = walk(&storage, &me, None, limit, true, &all).await;
            if limit == 1 {
                // Every row is a page end, so both kinds of token and every sibling of a prefix.
                let kinds: Vec<_> = pages.iter().filter_map(|p| p.1.as_deref()).collect();
                assert_eq!(kinds.len(), all.len() - 1);
                // Ten IDs are longer than the capacity: two of the boundary run, the five
                // siblings of the prefix and the three of the longest length.
                assert_eq!(kinds.iter().filter(|t| kind(t) == "02").count(), 10);
                assert_eq!(kinds.iter().filter(|t| kind(t) == "01").count(), 3);
                // A cursor holds no snapshot: presented again, it returns the same page.
                for (n, token) in kinds.iter().enumerate() {
                    let args = format!(r#"{{"limit":1,"sort":"id","cursor":"{token}"}}"#);
                    assert_eq!(ids(&page(&storage, &me, &args).await), pages[n + 1].0);
                }
            }
        }
        // A count only when asked, and nothing else changes.
        walk(&storage, &me, None, 2, false, &all).await;
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_filtered_walk_by_id_over_long_ids_returns_the_rows_of_the_filter_once() {
        let root = tempfile::tempdir().unwrap();
        let me = owner("me", "p");
        let storage = seeded(&root, &me).await;
        let all = ordered();
        for (status, parity) in [("todo", 0), ("done", 1)] {
            let expected: Vec<_> = all
                .iter()
                .enumerate()
                .filter(|(position, _)| position % 2 == parity)
                .map(|(_, id)| id.clone())
                .collect();
            assert_eq!(expected.len(), all.len() / 2);
            for limit in [1, 2, 3, 7] {
                walk(&storage, &me, Some(status), limit, true, &expected).await;
            }
        }
        storage.close().await.unwrap();
    }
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
