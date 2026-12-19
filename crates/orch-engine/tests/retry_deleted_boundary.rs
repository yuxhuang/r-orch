//! A retry walk continued past a deleted key across a SQLite close and reopen.
//!
//! `storage_contract::retries_v2::a_cursor_outlives_its_row_in_a_later_snapshot`
//! deletes the cursor's row inside one session, with no row tied to the
//! deleted key, and never looks at a later page or the end of the walk. These
//! cases read the first page of the complete read, keep only its cursor, delete
//! the cursor's own row in one committed unit, close the storage, release the
//! directory, open it again, and continue from the old cursor twice: through a
//! read snapshot (`read_retries`) and inside a transaction (`list_retries`).
//! The table holds a row tied to the deleted deadline on each side of the
//! deleted key (one uppercase, so byte order differs from case-insensitive
//! order), an earlier deadline whose task id sorts after the key, a later
//! deadline whose task id sorts before it, and another project's rows,
//! one under the deleted task's id.
//! SQLite only. Synthetic rows in a private temporary directory; no daemon.
#![allow(
    clippy::unwrap_used,
    reason = "helpers outside #[test] functions; clippy.toml allows unwrap only inside them"
)]

use orch_core::store::{
    Caller, Lane, Principal, Storage, StorageExt,
    retries::{Retry, RetryCursor, RetryPage},
};
use orch_core::test_support::assert_hermetic;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};
use std::{path::Path, sync::Arc};

const PROJECT: &str = "synthetic";
const OTHER_PROJECT: &str = "synthetic-other";
const DELETED: &str = "tsk_m_deleted";
const DELETED_DUE: i64 = 2_000;
/// Page size of the first read, which ends on the row about to be deleted.
const FIRST_PAGE: usize = 4;

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn row(task: &str, attempt: u32, due_at: i64) -> Retry {
    Retry {
        task: task.into(),
        attempt,
        due_at,
        error: format!("synthetic failure of {task}"),
    }
}

/// The row whose key the cursor names, before it is deleted.
fn doomed() -> Retry {
    row(DELETED, 1, DELETED_DUE)
}

/// Rows of the project that the delete leaves alone, in read order.
/// `tsk_y_earlier_deadline` sorts after the key by task id but before it by
/// deadline; `tsk_b_later_deadline` sorts before the key by task id but after
/// it by deadline.
fn survivors() -> Vec<Retry> {
    vec![
        row("tsk_a_first", 1, 1_000),
        row("tsk_y_earlier_deadline", 2, 1_500),
        row("tsk_Z_tie_before", 3, DELETED_DUE),
        row("tsk_n_tie_after", 2, DELETED_DUE),
        row("tsk_zz_tie_after", 4, DELETED_DUE),
        row("tsk_p_between", 5, 3_000),
        row("tsk_b_later_deadline", 1, 3_500),
        row("tsk_q_last", 6, 4_000),
    ]
}

/// What a continuation from the old cursor must return, derived from the
/// surviving rows without the backend: earliest deadline first, ties by the
/// bytes of the task id, strictly after `(DELETED_DUE, DELETED)`.
fn expected_rest() -> Vec<Retry> {
    let mut rows: Vec<Retry> = survivors()
        .into_iter()
        .filter(|r| (r.due_at, r.task.as_bytes()) > (DELETED_DUE, DELETED.as_bytes()))
        .collect();
    rows.sort_by(|a, b| (a.due_at, a.task.as_bytes()).cmp(&(b.due_at, b.task.as_bytes())));
    rows
}

fn other_rows() -> Vec<Retry> {
    vec![row(DELETED, 9, 2_500), row("tsk_o_other_only", 1, 2_600)]
}

fn tasks(rows: &[Retry]) -> Vec<&str> {
    rows.iter().map(|r| r.task.as_str()).collect()
}

fn open(root: &Path) -> SqliteStorage {
    assert_hermetic(root);
    // A second acquire fails while the first is held, so a reopen that left
    // the directory locked cannot reach the assertions.
    let data = Arc::new(
        DataDir::acquire(
            &root.join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap(),
    );
    SqliteStorage::open(data, StorageOptions::default()).unwrap()
}

/// An orderly close, which releases the directory, then a fresh open.
async fn reopen(root: &Path, storage: SqliteStorage) -> SqliteStorage {
    storage.close().await.unwrap();
    drop(storage);
    open(root)
}

async fn commit(storage: &SqliteStorage, project: &str, rows: Vec<Retry>) {
    for row in rows {
        storage
            .transaction(caller(project), Lane::Entities, move |u| u.put_retry(&row))
            .await
            .unwrap();
    }
}

/// Reads the first page of the project, which ends on the row about to be
/// deleted, keeps only its cursor, deletes the row in one committed unit, and
/// returns the storage reopened together with that cursor.
async fn deleted_then_reopened() -> (tempfile::TempDir, SqliteStorage, RetryCursor) {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    commit(&storage, PROJECT, survivors()).await;
    commit(&storage, PROJECT, vec![doomed()]).await;
    commit(&storage, OTHER_PROJECT, other_rows()).await;
    let first = storage
        .read(caller(PROJECT))
        .await
        .unwrap()
        .read_retries(None, FIRST_PAGE)
        .await
        .unwrap();
    assert_eq!(
        tasks(&first.rows),
        [
            "tsk_a_first",
            "tsk_y_earlier_deadline",
            "tsk_Z_tie_before",
            DELETED
        ],
        "the first page ends on the row about to be deleted"
    );
    let cursor = first.next.unwrap();
    assert_eq!(cursor, RetryCursor::after(&doomed()));
    let deleted = storage
        .transaction(caller(PROJECT), Lane::Entities, |u| u.delete_retry(DELETED))
        .await
        .unwrap();
    assert!(deleted, "the delete reported that it removed a row");
    let reopened = reopen(root.path(), storage).await;
    assert!(
        reopened
            .read(caller(PROJECT))
            .await
            .unwrap()
            .read_retry(DELETED)
            .await
            .unwrap()
            .is_none(),
        "the deleted retry must remain absent after reopening the primary project"
    );
    (root, reopened, cursor)
}

/// Walks from `cursor` through one read snapshot, returning each page.
async fn snapshot_pages(
    storage: &SqliteStorage,
    project: &str,
    cursor: &RetryCursor,
    limit: usize,
) -> Vec<RetryPage> {
    let snapshot = storage.read(caller(project)).await.unwrap();
    let (mut pages, mut after) = (Vec::new(), Some(cursor.clone()));
    while let Some(cursor) = after {
        assert!(pages.len() <= 20, "the cursor does not advance");
        let page = snapshot.read_retries(Some(&cursor), limit).await.unwrap();
        after = page.next.clone();
        pages.push(page);
    }
    pages
}

/// Walks from `cursor` inside one transaction, which writes nothing.
async fn transaction_pages(
    storage: &SqliteStorage,
    cursor: &RetryCursor,
    limit: usize,
) -> Vec<RetryPage> {
    let cursor = cursor.clone();
    storage
        .transaction(caller(PROJECT), Lane::Entities, move |u| {
            let (mut pages, mut after) = (Vec::new(), Some(cursor));
            for _ in 0..=20 {
                let Some(cursor) = after.take() else { break };
                let page = u.list_retries(Some(&cursor), limit)?;
                after = page.next.clone();
                pages.push(page);
            }
            Ok(pages)
        })
        .await
        .unwrap()
}

/// Every page holds at most `limit` rows and, but for the last, ends on a
/// cursor naming its own last row; the last page has no cursor; the rows
/// flatten to `expected`.
fn assert_walk(pages: &[RetryPage], limit: usize, expected: &[Retry], what: &str) {
    assert!(!pages.is_empty(), "{what}: no page");
    for (n, page) in pages.iter().enumerate() {
        assert!(page.rows.len() <= limit, "{what}: page {n} exceeds {limit}");
        assert!(!page.rows.is_empty(), "{what}: page {n} is empty");
        match (&page.next, n + 1 == pages.len()) {
            (None, true) => {}
            (Some(next), false) => {
                assert_eq!(
                    next,
                    &RetryCursor::after(page.rows.last().unwrap()),
                    "{what}"
                );
            }
            (next, last) => panic!("{what}: page {n} (last: {last}) has cursor {next:?}"),
        }
    }
    let flat: Vec<Retry> = pages.iter().flat_map(|p| p.rows.clone()).collect();
    assert_eq!(flat, expected, "{what}");
}

#[tokio::test]
async fn a_snapshot_read_from_the_old_cursor_returns_every_later_row_in_order_and_ends() {
    let (_root, storage, cursor) = deleted_then_reopened().await;
    let pages = snapshot_pages(&storage, PROJECT, &cursor, 1_000).await;
    assert_eq!(pages.len(), 1);
    assert_walk(&pages, 1_000, &expected_rest(), "one snapshot page");
}

#[tokio::test]
async fn a_transaction_list_from_the_old_cursor_returns_every_later_row_in_order_and_ends() {
    let (_root, storage, cursor) = deleted_then_reopened().await;
    let pages = transaction_pages(&storage, &cursor, 1_000).await;
    assert_eq!(pages.len(), 1);
    assert_walk(&pages, 1_000, &expected_rest(), "one transaction page");
}

#[tokio::test]
async fn a_paged_snapshot_walk_respects_each_limit_and_loses_or_repeats_no_row() {
    let (_root, storage, cursor) = deleted_then_reopened().await;
    for limit in 1..=expected_rest().len() + 1 {
        let pages = snapshot_pages(&storage, PROJECT, &cursor, limit).await;
        assert_walk(
            &pages,
            limit,
            &expected_rest(),
            &format!("snapshot limit {limit}"),
        );
    }
}

#[tokio::test]
async fn a_paged_transaction_walk_respects_each_limit_and_loses_or_repeats_no_row() {
    let (_root, storage, cursor) = deleted_then_reopened().await;
    for limit in 1..=expected_rest().len() + 1 {
        let pages = transaction_pages(&storage, &cursor, limit).await;
        assert_walk(
            &pages,
            limit,
            &expected_rest(),
            &format!("transaction limit {limit}"),
        );
    }
}

#[tokio::test]
async fn an_exact_multiple_page_size_ends_with_no_cursor_and_no_trailing_empty_page() {
    let (_root, storage, cursor) = deleted_then_reopened().await;
    let exact = expected_rest().len();
    for pages in [
        snapshot_pages(&storage, PROJECT, &cursor, exact).await,
        transaction_pages(&storage, &cursor, exact).await,
    ] {
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].next, None);
    }
}

#[tokio::test]
async fn the_tied_successor_is_first_and_the_deleted_row_and_tied_predecessor_are_absent() {
    let (_root, storage, cursor) = deleted_then_reopened().await;
    let snapshot_rows = snapshot_pages(&storage, PROJECT, &cursor, 1_000)
        .await
        .remove(0)
        .rows;
    let transaction_rows = transaction_pages(&storage, &cursor, 1_000)
        .await
        .remove(0)
        .rows;
    for rows in [&snapshot_rows, &transaction_rows] {
        let names = tasks(rows);
        assert_eq!(&names[..2], ["tsk_n_tie_after", "tsk_zz_tie_after"]);
        assert!(!names.contains(&DELETED));
        assert!(!names.contains(&"tsk_Z_tie_before"));
    }
}

#[tokio::test]
async fn the_other_projects_row_under_the_deleted_task_id_survives_the_delete() {
    let (_root, storage, cursor) = deleted_then_reopened().await;
    assert_eq!(
        storage
            .read(caller(OTHER_PROJECT))
            .await
            .unwrap()
            .read_retry(DELETED)
            .await
            .unwrap(),
        Some(row(DELETED, 9, 2_500))
    );
    // The same cursor against that project reads that project's own rows.
    let pages = snapshot_pages(&storage, OTHER_PROJECT, &cursor, 1_000).await;
    assert_walk(&pages, 1_000, &other_rows(), "other project");
}
