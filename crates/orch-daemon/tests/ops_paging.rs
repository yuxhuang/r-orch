//! Cursor-paged lists at the dispatcher (spec R9, R10, R49), inactive: the list
//! executor of `orch_daemon::ops::protocol3` against reference storage and SQLite,
//! including cursor behavior after reopening the SQLite database.

mod protocol3_support;

use std::sync::Arc;

use async_trait::async_trait;
use orch_core::storage::ContextEntry;
use orch_core::store::{
    Caller, CommitEvidence, Entity, EntityKind, Lane, ReadSnapshot, Result as StoreResult, Storage,
    StorageExt, StoreError, WriteWork,
};
use orch_daemon::ops::protocol3::list_page;
use orch_domain::TaskStatus;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};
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
async fn sqlite_id_walk_resumes_after_writes_with_current_revisions_and_counts() {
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
    let me = owner("me", "p");
    tasks(
        &storage,
        &me,
        &["tsk_e", "tsk_c", "tsk_a", "tsk_d", "tsk_b"],
    )
    .await;
    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            let mut excluded = task("tsk_c_done");
            excluded.status = TaskStatus::Done;
            unit.create(Entity::Task(Box::new(excluded)))?;
            Ok(())
        })
        .await
        .unwrap();

    let first = list_page(
        &storage,
        me.clone(),
        &list(
            "task.list",
            r#"{"limit":2,"sort":"id","status":"todo","with_count":true}"#,
        ),
    )
    .await
    .unwrap();
    assert_eq!(ids(&first), ["tsk_a", "tsk_b"]);
    assert_eq!(first.total, Some(5));
    let cursor = first.next_cursor.as_ref().expect("more todo tasks");

    // An insertion behind the cursor would shift an offset. An edit ahead
    // leaves the ID sort and filter membership intact but advances the revision.
    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(task("tsk_0"))))?;
            let record = unit.get(EntityKind::Task, "tsk_d")?.unwrap();
            let Entity::Task(mut edited) = record.entity else {
                panic!("expected a task");
            };
            edited.title = "Updated task".into();
            unit.update(Entity::Task(edited), record.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    let wrong_filter = list(
        "task.list",
        &format!(
            r#"{{"limit":2,"sort":"id","cursor":"{}"}}"#,
            cursor.as_str()
        ),
    );
    let error = list_page(&storage, me.clone(), &wrong_filter)
        .await
        .unwrap_err();
    assert!(is_invalid_cursor(&error), "{error:?}");
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::InvalidArguments, Execution::NotExecuted)
    );

    let resume = |cursor: &str, count: bool| {
        list(
            "task.list",
            &format!(
                r#"{{"limit":2,"sort":"id","status":"todo","cursor":"{cursor}","with_count":{count}}}"#
            ),
        )
    };
    let second = list_page(&storage, me.clone(), &resume(cursor.as_str(), false))
        .await
        .unwrap();
    assert_eq!(ids(&second), ["tsk_c", "tsk_d"]);
    assert_eq!(second.total, None);
    assert_eq!(second.items[1].entity["title"], "Updated task");

    let cursor = second.next_cursor.as_ref().expect("one todo task remains");
    let last = list_page(&storage, me, &resume(cursor.as_str(), true))
        .await
        .unwrap();
    assert_eq!(ids(&last), ["tsk_e"]);
    assert_eq!(last.total, Some(6), "count includes rows before the cursor");
    assert!(last.next_cursor.is_none());
    assert_eq!(
        first
            .items
            .iter()
            .chain(&second.items)
            .chain(&last.items)
            .map(|row| row.revision.get())
            .collect::<Vec<_>>(),
        [1, 1, 1, 2, 1]
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_filtered_walk_skips_an_unseen_task_that_leaves_the_filter() {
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
    let me = owner("me", "p");
    tasks(
        &storage,
        &me,
        &["tsk_e", "tsk_c", "tsk_a", "tsk_d", "tsk_b"],
    )
    .await;

    let first = list_page(
        &storage,
        me.clone(),
        &list(
            "task.list",
            r#"{"limit":2,"sort":"id","status":"todo","with_count":true}"#,
        ),
    )
    .await
    .unwrap();
    assert_eq!(ids(&first), ["tsk_a", "tsk_b"]);
    assert_eq!(first.total, Some(5));
    let cursor = first.next_cursor.as_ref().expect("more todo tasks");

    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            let record = unit.get(EntityKind::Task, "tsk_c")?.unwrap();
            let Entity::Task(mut edited) = record.entity else {
                panic!("expected a task");
            };
            edited.status = TaskStatus::Done;
            unit.update(Entity::Task(edited), record.revision)
                .map(|_| ())
        })
        .await
        .unwrap();

    let last = list_page(
        &storage,
        me.clone(),
        &list(
            "task.list",
            &format!(
                r#"{{"limit":2,"sort":"id","status":"todo","with_count":true,"cursor":"{}"}}"#,
                cursor.as_str(),
            ),
        ),
    )
    .await
    .unwrap();
    assert_eq!(ids(&last), ["tsk_d", "tsk_e"]);
    assert_eq!(last.total, Some(4), "count includes both pages' todo tasks");
    assert!(
        last.next_cursor.is_none(),
        "the full final page ends the walk"
    );

    let unfiltered = list_page(
        &storage,
        me,
        &list("task.list", r#"{"sort":"id","with_count":true}"#),
    )
    .await
    .unwrap();
    assert_eq!(
        ids(&unfiltered),
        ["tsk_a", "tsk_b", "tsk_c", "tsk_d", "tsk_e"]
    );
    assert_eq!(unfiltered.items[2].entity["status"], "done");
    assert_eq!(unfiltered.total, Some(5));
    storage.close().await.unwrap();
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

/// A real SQLite `context.list` walk through the inactive dispatcher (R9, R10, R49, and
/// "Cursors of the eight families other than Task"). A context entry is identified by its key,
/// and the key never changes: the order is the key's original bytes ascending, whatever else of
/// the entry is rewritten, and a walk must return every key exactly once, with its value and
/// revision, at any page size, with the count of the filter when asked, and no cursor once the
/// keys are exhausted. The page step itself is tested through `Storage` in `orch-infra`; this is
/// the dispatcher's page arguments, rows, count and cursor over that adapter.
mod sqlite_context_keys {
    use super::*;
    use orch_core::store::EntityKind;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    use std::hash::{DefaultHasher, Hash, Hasher};

    type Page = orch_proto::v3::page::Page<orch_proto::v3::revision::Versioned<serde_json::Value>>;

    /// The longest key that a row keeps inline; one byte more is stored behind its digest.
    const INLINE_KEY_BYTES: usize = 65_536;

    /// Distinct keys in no particular order, chosen so that their bytes disagree with a
    /// case-folding, length-first or number-aware order: upper case before lower, a key before
    /// the keys that it begins, `k10` before `k2`, the empty key first, a NUL inside a key, and
    /// non-ASCII keys after every ASCII one.
    fn scrambled() -> Vec<String> {
        [
            "k2", "b", "é", "a b", "k10", "B", "k", "a\0b", "k00", "😀", "a-b", "", "Z", "ab", "a",
            "aB", "€", "k0", "z", "k1", "A",
        ]
        .map(str::to_owned)
        .to_vec()
    }

    /// The keys in the order of the sort `id`: their bytes ascending, computed here and never
    /// by SQL.
    fn ordered(keys: &[String]) -> Vec<String> {
        let mut sorted = keys.to_vec();
        sorted.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        sorted.dedup();
        assert_eq!(sorted.len(), keys.len(), "the keys are distinct");
        // Labels only name a key in a failure message, but they name it unambiguously.
        let mut named = labels(keys);
        named.sort();
        named.dedup();
        assert_eq!(
            named.len(),
            keys.len(),
            "the labels of the keys are distinct"
        );
        assert_ne!(sorted, keys, "the keys are seeded out of order");
        sorted.reverse();
        assert_ne!(
            sorted, keys,
            "the keys are not seeded in reverse order either"
        );
        sorted.reverse();
        sorted
    }

    /// The value of a key, distinct for each key of a dataset and bound to the key's bytes.
    fn value_of(key: &str) -> String {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        format!("{} bytes, {:016x}", key.len(), hasher.finish())
    }

    fn entry(key: &str, value: &str) -> ContextEntry {
        ContextEntry {
            key: key.into(),
            value: value.into(),
            created_at: "2026-12-19T00:00:00.000Z".into(),
            updated_at: "2026-12-19T00:00:00.000Z".into(),
            ttl_ms: None,
            expires_at: None,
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

    /// A database holding `keys`, created one transaction each in the order given.
    async fn seeded(root: &tempfile::TempDir, me: &Caller, keys: &[String]) -> SqliteStorage {
        let storage = open(root);
        for key in keys {
            let entity = Entity::Context(entry(key, &value_of(key)));
            storage
                .transaction(me.clone(), Lane::Entities, move |unit| {
                    unit.create(entity).map(|_| ())
                })
                .await
                .unwrap();
        }
        storage
    }

    fn args(limit: usize, sort: Option<&str>, cursor: Option<&str>, count: bool) -> String {
        let sort = sort.map_or_else(String::new, |s| format!(r#","sort":"{s}""#));
        let cursor = cursor.map_or_else(String::new, |c| format!(r#","cursor":"{c}""#));
        format!(r#"{{"limit":{limit}{sort}{cursor},"with_count":{count}}}"#)
    }

    async fn page(storage: &SqliteStorage, me: &Caller, args: &str) -> Page {
        list_page(storage, me.clone(), &list("context.list", args))
            .await
            .unwrap_or_else(|e| panic!("{args}: {e:?}"))
    }

    /// Every page of a walk, first to last, each asked for with the same arguments.
    async fn walk(
        storage: &SqliteStorage,
        me: &Caller,
        limit: usize,
        sort: Option<&str>,
        count: bool,
    ) -> Vec<Page> {
        let mut pages = vec![page(storage, me, &args(limit, sort, None, count)).await];
        while let Some(cursor) = pages.last().unwrap().next_cursor.clone() {
            assert!(pages.len() < 1000, "the walk does not end");
            let next = args(limit, sort, Some(cursor.as_str()), count);
            pages.push(page(storage, me, &next).await);
        }
        pages
    }

    /// A key as a failure message shows it: whole when short, else its length and its end, so
    /// that two keys of 65,536 bytes are not printed in full. A label only describes a key and
    /// is never compared: two different long keys can share one.
    fn labels(keys: &[String]) -> Vec<String> {
        keys.iter()
            .map(|key| match key.len() {
                0..=32 => format!("{key:?}"),
                len => {
                    let end: Vec<char> = key.chars().rev().take(3).collect();
                    format!(
                        "{len} bytes ending {:?}",
                        end.into_iter().rev().collect::<String>()
                    )
                }
            })
            .collect()
    }

    /// `seen` holds exactly the keys of `expected`, in order, compared byte for byte. A failure
    /// names the first position and byte at which they differ, because the labels of two long
    /// keys that differ in the middle read the same.
    fn assert_keys(seen: &[String], expected: &[String], at: &str) {
        if seen == expected {
            return;
        }
        let position = seen
            .iter()
            .zip(expected)
            .position(|(a, b)| a != b)
            .unwrap_or(seen.len().min(expected.len()));
        let byte = seen
            .get(position)
            .zip(expected.get(position))
            .map(|(a, b)| {
                a.bytes()
                    .zip(b.bytes())
                    .position(|(x, y)| x != y)
                    .unwrap_or(a.len().min(b.len()))
            });
        panic!(
            "{at}: every key once, by bytes: saw {:?}, expected {:?}; first difference at key \
             {position}, byte {byte:?}",
            labels(seen),
            labels(expected)
        );
    }

    fn keys_of(page: &Page) -> Vec<String> {
        page.items
            .iter()
            .map(|i| i.entity["key"].as_str().unwrap().to_owned())
            .collect()
    }

    /// A walk that returned every key of `expected` once, in order, with the value of each key
    /// and revision 1, in `ceil(n / limit)` full pages and a last one, a cursor on every page
    /// but the last, and the count of the filter on every page exactly when it was asked for.
    fn assert_exact_walk(pages: &[Page], expected: &[String], limit: usize, count: bool) {
        let at = format!("limit {limit}, count {count}");
        assert_eq!(pages.len(), expected.len().div_ceil(limit), "{at}: pages");
        let mut seen = Vec::new();
        let mut cursors = Vec::new();
        for (position, page) in pages.iter().enumerate() {
            let last = position + 1 == pages.len();
            let rest = expected.len() - position * limit;
            assert_eq!(
                page.items.len(),
                rest.min(limit),
                "{at}: page {position} is full"
            );
            assert_eq!(
                page.next_cursor.is_none(),
                last,
                "{at}: cursor of page {position}"
            );
            assert_eq!(
                page.total,
                count.then_some(expected.len() as u64),
                "{at}: count"
            );
            for item in &page.items {
                let key = item.entity["key"].as_str().unwrap();
                assert_eq!(
                    item.entity["value"],
                    value_of(key),
                    "{at}: value of {key:?}"
                );
                assert_eq!(item.revision.get(), 1, "{at}: revision of {key:?}");
            }
            seen.extend(keys_of(page));
            cursors.extend(page.next_cursor.iter().map(|c| c.as_str().to_owned()));
        }
        assert_keys(&seen, expected, &at);
        assert!(
            cursors.iter().all(|c| !c.is_empty()),
            "{at}: cursors are text"
        );
        cursors.sort();
        cursors.dedup();
        assert_eq!(
            cursors.len(),
            pages.len() - 1,
            "{at}: each cursor names its own place"
        );
    }

    #[tokio::test]
    async fn a_walk_by_key_returns_every_key_once_in_byte_order_at_every_page_size() {
        let root = tempfile::tempdir().unwrap();
        let me = owner("me", "p");
        let keys = scrambled();
        let storage = seeded(&root, &me, &keys).await;
        let expected = ordered(&keys);
        let n = expected.len();
        for sort in [Some("id"), None] {
            for limit in [1, 2, 3, 4, 5, 7, 10, n - 1, n, n + 1] {
                let pages = walk(&storage, &me, limit, sort, true).await;
                assert_exact_walk(&pages, &expected, limit, true);
            }
            let pages = walk(&storage, &me, 2, sort, false).await;
            assert_exact_walk(&pages, &expected, 2, false);
        }
        // Without paging arguments a list is one page of up to 100 rows.
        let all = page(&storage, &me, "{}").await;
        assert_keys(&keys_of(&all), &expected, "no paging arguments");
        assert!(all.next_cursor.is_none() && all.total.is_none());
    }

    #[tokio::test]
    async fn a_walk_by_key_crosses_the_inline_key_limit_and_shared_prefixes_exactly_once() {
        let root = tempfile::tempdir().unwrap();
        let me = owner("me", "p");
        let inline = "x".repeat(INLINE_KEY_BYTES);
        // Keys behind a digest share the 65,536 bytes of an inline key: only the original bytes
        // order them, and their digests order them differently.
        let keys: Vec<String> = [
            format!("{inline}b"),
            "Z".to_owned(),
            inline.clone(),
            "a".to_owned(),
            format!("{inline}a"),
            "é".to_owned(),
            format!("{inline}{}", "a".repeat(5)),
            "x".repeat(INLINE_KEY_BYTES - 1),
            format!("{inline}é"),
        ]
        .to_vec();
        assert!(keys.iter().any(|k| k.len() == INLINE_KEY_BYTES));
        assert_eq!(
            keys.iter().filter(|k| k.len() > INLINE_KEY_BYTES).count(),
            4
        );
        let storage = seeded(&root, &me, &keys).await;
        let expected = ordered(&keys);
        for limit in [1, 2, 3, 4, expected.len()] {
            let pages = walk(&storage, &me, limit, Some("id"), true).await;
            assert_exact_walk(&pages, &expected, limit, true);
        }
    }

    #[tokio::test]
    async fn a_walk_by_key_is_stable_while_values_change_and_keys_come_and_go_between_pages() {
        let root = tempfile::tempdir().unwrap();
        let me = owner("me", "p");
        let keys: Vec<String> = ["k5", "k1", "k8", "k3", "k6", "k2", "k7", "k4"]
            .map(str::to_owned)
            .to_vec();
        let storage = seeded(&root, &me, &keys).await;
        let first = page(&storage, &me, &args(2, Some("id"), None, true)).await;
        assert_eq!(keys_of(&first), ["k1", "k2"]);
        assert_eq!(first.total, Some(8));
        // Between the pages: the value of a returned key and of one not yet reached change, the
        // key that ends the page and the next one are deleted, and keys are created before the
        // cursor, between it and the next row, and after the last row.
        let changed = storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                for (key, value) in [("k1", "rewritten k1"), ("k5", "rewritten k5")] {
                    let rev = unit.get(EntityKind::Context, key)?.unwrap().revision;
                    unit.update(Entity::Context(entry(key, value)), rev)?;
                }
                for key in ["k2", "k3"] {
                    let rev = unit.get(EntityKind::Context, key)?.unwrap().revision;
                    unit.delete(EntityKind::Context, key, rev)?;
                }
                for key in ["k0", "k25", "k9"] {
                    unit.create(Entity::Context(entry(key, &value_of(key))))?;
                }
                Ok(())
            })
            .await;
        changed.unwrap();
        let mut resumed = Vec::new();
        let mut shapes = Vec::new();
        let mut cursor = first.next_cursor.map(|c| c.as_str().to_owned());
        while let Some(c) = cursor {
            assert!(
                shapes.len() < 4,
                "the resumed walk ends after four pages; so far {shapes:?}"
            );
            let next = page(&storage, &me, &args(2, Some("id"), Some(&c), true)).await;
            shapes.push((next.items.len(), next.next_cursor.is_some()));
            assert_eq!(
                next.total,
                Some(9),
                "the count is of the filter as it now is"
            );
            resumed.extend(next.items.iter().map(|i| {
                (
                    i.entity["key"].as_str().unwrap().to_owned(),
                    i.entity["value"].as_str().unwrap().to_owned(),
                    i.revision.get(),
                )
            }));
            cursor = next.next_cursor.map(|c| c.as_str().to_owned());
        }
        // Seven rows at two a page: three full pages with a cursor, then one row and none.
        assert_eq!(
            shapes,
            [(2, true), (2, true), (2, true), (1, false)],
            "the resumed pages: rows, and whether a cursor follows"
        );
        let current = |key: &str, rev: u64| (key.to_owned(), value_of(key), rev);
        assert_eq!(
            resumed,
            [
                current("k25", 1),
                current("k4", 1),
                ("k5".to_owned(), "rewritten k5".to_owned(), 2),
                current("k6", 1),
                current("k7", 1),
                current("k8", 1),
                current("k9", 1),
            ],
            "after the cursor: every key present throughout once, new keys included, and no key \
             of before it"
        );
        // A new walk is in key order, so a rewritten key keeps its place.
        let fresh = walk(&storage, &me, 3, Some("id"), true).await;
        let fresh_keys: Vec<String> = fresh.iter().flat_map(keys_of).collect();
        assert_eq!(
            fresh_keys,
            ["k0", "k1", "k25", "k4", "k5", "k6", "k7", "k8", "k9"]
        );
        assert_eq!(fresh[0].items[1].entity["value"], "rewritten k1");
        assert_eq!(fresh[0].items[1].revision.get(), 2);
    }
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

#[tokio::test]
async fn sqlite_id_walk_resumes_after_deleting_the_page_boundary() {
    use orch_core::store::EntityKind;
    use orch_domain::TaskStatus;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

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
    let me = owner("me", "p");
    tasks(&storage, &me, &["tsk_d", "tsk_b", "tsk_a", "tsk_c"]).await;
    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            let mut excluded = task("tsk_c_done");
            excluded.status = TaskStatus::Done;
            unit.create(Entity::Task(Box::new(excluded)))?;
            Ok(())
        })
        .await
        .unwrap();

    let first = list_page(
        &storage,
        me.clone(),
        &list(
            "task.list",
            r#"{"limit":2,"sort":"id","status":"todo","with_count":true}"#,
        ),
    )
    .await
    .unwrap();
    let first_ids = ids(&first);
    assert_eq!(first_ids, ["tsk_a", "tsk_b"]);
    assert_eq!(first.total, Some(4));
    let cursor = first.next_cursor.as_ref().expect("more todo tasks");

    let boundary = first_ids.into_iter().last().unwrap();
    storage
        .transaction(me.clone(), Lane::Entities, move |unit| {
            let record = unit.get(EntityKind::Task, &boundary)?.unwrap();
            unit.delete(EntityKind::Task, &boundary, record.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    // Both unread matches still fit on the final page. An offset would skip
    // the first of them because the preceding page lost its boundary row.
    let last = list_page(
        &storage,
        me,
        &list(
            "task.list",
            &format!(
                r#"{{"limit":2,"sort":"id","status":"todo","with_count":true,"cursor":"{}"}}"#,
                cursor.as_str()
            ),
        ),
    )
    .await
    .unwrap();
    assert_eq!(ids(&last), ["tsk_c", "tsk_d"]);
    assert_eq!(
        last.total,
        Some(3),
        "count includes the surviving first-page row"
    );
    assert!(
        last.next_cursor.is_none(),
        "a full final page has no cursor"
    );
    storage.close().await.unwrap();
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

/// A real SQLite `task.list` cursor across a close and a reopen of the same data directory
/// (R10, R41, R49, P-E4). A Task cursor is stateless: it holds no snapshot and binds the
/// project, the filter, the sort and the daemon generation, and it expires after 24 hours.
mod sqlite_reopen {
    use super::*;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    const GENERATION: &str = "synthetic-generation-1";

    fn data(root: &tempfile::TempDir) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        )
    }

    /// Opens with a stated generation; `None` is the product's way, a fresh one per start.
    fn open(data: &Arc<DataDir>, generation: Option<&str>) -> SqliteStorage {
        let mut options = StorageOptions::default();
        if let Some(generation) = generation {
            options.generation = generation.into();
        }
        SqliteStorage::open(Arc::clone(data), options).unwrap()
    }

    async fn page(
        storage: &SqliteStorage,
        me: &Caller,
        args: &str,
    ) -> Result<
        orch_proto::v3::page::Page<orch_proto::v3::revision::Versioned<serde_json::Value>>,
        orch_proto::error::ErrorBody,
    > {
        list_page(storage, me.clone(), &list("task.list", args)).await
    }

    fn assert_restart_refusal(
        result: Result<
            orch_proto::v3::page::Page<orch_proto::v3::revision::Versioned<serde_json::Value>>,
            orch_proto::error::ErrorBody,
        >,
        what: &str,
    ) {
        let error = result.expect_err(what);
        assert!(is_invalid_cursor(&error), "{what}: {error:?}");
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::InvalidArguments, Execution::NotExecuted),
            "{what}"
        );
    }

    /// Five tasks in a database that is closed and opened again after the first page of two.
    async fn first_page_then_reopen(
        generation_after: Option<&str>,
    ) -> (
        tempfile::TempDir,
        Caller,
        String,
        SqliteStorage,
        Arc<DataDir>,
    ) {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let storage = open(&data, Some(GENERATION));
        let me = owner("me", "p");
        tasks(
            &storage,
            &me,
            &["tsk_e", "tsk_c", "tsk_a", "tsk_d", "tsk_b"],
        )
        .await;
        let first = page(
            &storage,
            &me,
            r#"{"limit":2,"sort":"id","with_count":true}"#,
        )
        .await
        .unwrap();
        assert_eq!(ids(&first), ["tsk_a", "tsk_b"]);
        assert_eq!(first.total, Some(5));
        let cursor = first.next_cursor.expect("more rows remain");
        storage.close().await.unwrap();
        drop(storage);
        let reopened = open(&data, generation_after);
        (root, me, cursor.as_str().to_owned(), reopened, data)
    }

    /// A cursor holds no snapshot, so given the same generation value it outlives the reopen:
    /// another sort or filter is the typed restart refusal, a refusal leaves the cursor
    /// usable, and the walk it came from returns every remaining row exactly once. The
    /// product never reopens with a generation it has used (R41); the test passes the value
    /// only to show that the refusals come from the binding and not from the reopen.
    #[tokio::test]
    async fn a_reopen_within_a_generation_refuses_another_sort_or_filter_and_resumes_the_walk() {
        let (_root, me, cursor, storage, _data) = first_page_then_reopen(Some(GENERATION)).await;

        for args in [
            format!(r#"{{"limit":2,"sort":"priority","cursor":"{cursor}"}}"#),
            format!(r#"{{"limit":2,"sort":"id","status":"done","cursor":"{cursor}"}}"#),
            format!(r#"{{"limit":2,"sort":"id","status":"todo","cursor":"{cursor}"}}"#),
        ] {
            assert_restart_refusal(page(&storage, &me, &args).await, &args);
        }

        let second = page(
            &storage,
            &me,
            &format!(r#"{{"limit":2,"sort":"id","with_count":true,"cursor":"{cursor}"}}"#),
        )
        .await
        .unwrap();
        assert_eq!(ids(&second), ["tsk_c", "tsk_d"]);
        assert_eq!(second.total, Some(5));
        let next = second.next_cursor.expect("one row remains");
        let third = page(
            &storage,
            &me,
            &format!(
                r#"{{"limit":2,"sort":"id","with_count":true,"cursor":"{}"}}"#,
                next.as_str()
            ),
        )
        .await
        .unwrap();
        assert_eq!(ids(&third), ["tsk_e"]);
        assert!(third.next_cursor.is_none(), "the walk ends with the rows");
        storage.close().await.unwrap();
    }

    /// A start takes a new generation (R41), so the cursor of the earlier start is the typed
    /// restart refusal for its own sort and filter too, and a walk from the first page then
    /// returns every row exactly once, its cursors valid in the new generation.
    #[tokio::test]
    async fn a_reopen_with_a_new_generation_ends_the_cursor_and_a_restarted_walk_is_complete() {
        let (_root, me, cursor, storage, _data) = first_page_then_reopen(None).await;

        assert_restart_refusal(
            page(
                &storage,
                &me,
                &format!(r#"{{"limit":2,"sort":"id","cursor":"{cursor}"}}"#),
            )
            .await,
            "the cursor of the earlier generation",
        );

        let mut seen = Vec::new();
        let mut next: Option<String> = None;
        for _ in 0..3 {
            let args = match &next {
                None => r#"{"limit":2,"sort":"id"}"#.to_owned(),
                Some(c) => format!(r#"{{"limit":2,"sort":"id","cursor":"{c}"}}"#),
            };
            let walked = page(&storage, &me, &args).await.unwrap();
            seen.extend(ids(&walked));
            next = walked.next_cursor.map(|c| c.as_str().to_owned());
        }
        assert_eq!(seen, ["tsk_a", "tsk_b", "tsk_c", "tsk_d", "tsk_e"]);
        assert!(next.is_none(), "the restarted walk ends with the rows");
        storage.close().await.unwrap();
    }
}
