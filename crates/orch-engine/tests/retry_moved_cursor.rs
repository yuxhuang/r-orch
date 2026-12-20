//! A retry walk continued past a moved key across a SQLite close and reopen.
//!
//! `storage_contract::retries_v2::a_cursor_outlives_its_row_in_a_later_snapshot`
//! replaces the cursor's row with a later deadline inside one session, with no
//! row tied to the old key, and `a_snapshot_walk_ignores_commits_made_between_its_pages`
//! moves rows that lie beyond the cursor. Neither closes the database between
//! the page that produced the cursor and the pages that use it. These cases
//! read the first page of the complete read, keep only its cursor, move the
//! cursor's own row to a later deadline in one committed unit, close the
//! storage, release the directory, open it again and continue from the old
//! cursor through the public port. The table holds a row tied to the old
//! deadline on each side of the old key (one of them uppercase, so byte order
//! differs from case-insensitive order), rows tied to the new deadline on each
//! side of the moved row, and another project's rows under the same task ids.
//! SQLite only. Synthetic rows in a private temporary directory; no daemon.
#![allow(
    clippy::unwrap_used,
    reason = "helpers outside #[test] functions; clippy.toml allows unwrap only inside them"
)]

use orch_core::store::{
    Caller, Lane, Principal, Storage, StorageExt,
    retries::{MAX_DUE_RETRIES, Retry, RetryCursor, RetryPage},
};
use orch_core::test_support::assert_hermetic;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};
use std::{path::Path, sync::Arc};

const PROJECT: &str = "synthetic";
const OTHER_PROJECT: &str = "synthetic-other";
const MOVED: &str = "tsk_m_moved";
const OLD_DUE: i64 = 2_000;
const NEW_DUE: i64 = 3_500;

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

/// The row whose key the cursor names, as first written.
fn old_moved() -> Retry {
    row(MOVED, 1, OLD_DUE)
}

/// The same task after the move: later deadline, higher attempt, new text.
fn new_moved() -> Retry {
    Retry {
        task: MOVED.into(),
        attempt: 2,
        due_at: NEW_DUE,
        error: "synthetic failure after the move".into(),
    }
}

/// Rows of the project that the move leaves alone. `tsk_Z_tie_old_before`
/// sorts before the moved row's old key by bytes and `tsk_n_tie_old_after`
/// after it, both at the old deadline; the two `new` rows tie with the new
/// deadline on either side of the moved row.
fn unmoved() -> Vec<Retry> {
    vec![
        row("tsk_a_first", 1, 1_000),
        row("tsk_Z_tie_old_before", 3, OLD_DUE),
        row("tsk_n_tie_old_after", 2, OLD_DUE),
        row("tsk_p_between", 4, 3_000),
        row("tsk_k_tie_new_before", 5, NEW_DUE),
        row("tsk_z_tie_new_after", 6, NEW_DUE),
        row("tsk_q_last", 1, 4_000),
    ]
}

/// The read order the port documents, derived here without the backend:
/// earliest deadline first, ties by the bytes of the task id.
fn due_order(rows: &[Retry]) -> Vec<Retry> {
    let mut sorted = rows.to_vec();
    sorted.sort_by(|a, b| {
        a.due_at
            .cmp(&b.due_at)
            .then_with(|| a.task.as_bytes().cmp(b.task.as_bytes()))
    });
    sorted
}

/// The table after the move, in read order.
fn final_table() -> Vec<Retry> {
    let mut rows = unmoved();
    rows.push(new_moved());
    due_order(&rows)
}

/// What a continuation from the old cursor must return, derived from the
/// final table: the rows whose key is strictly after `(OLD_DUE, MOVED)`.
fn expected_rest() -> Vec<Retry> {
    final_table()
        .into_iter()
        .filter(|r| (r.due_at, r.task.as_bytes()) > (OLD_DUE, MOVED.as_bytes()))
        .collect()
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

/// An orderly close: admission stops, the writer drains and joins, and the
/// last handle goes, which releases the directory.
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

async fn page(
    storage: &SqliteStorage,
    project: &str,
    after: Option<&RetryCursor>,
    limit: usize,
) -> RetryPage {
    let snapshot = storage.read(caller(project)).await.unwrap();
    snapshot.read_retries(after, limit).await.unwrap()
}

/// Reads the first three rows of the project, which end on the moved row's old
/// key, keeps only the cursor, moves the row in one committed unit, and
/// returns the storage reopened together with that cursor.
async fn moved_then_reopened() -> (tempfile::TempDir, SqliteStorage, RetryCursor) {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    commit(&storage, PROJECT, unmoved()).await;
    commit(&storage, PROJECT, vec![old_moved()]).await;
    // Another project's rows after the old key, one under the moved task's id.
    commit(
        &storage,
        OTHER_PROJECT,
        vec![
            row(MOVED, 9, 2_500),
            row("tsk_o_other_only", 1, 2_600),
            row("tsk_zz_other_late", 1, 9_000),
        ],
    )
    .await;
    let first = page(&storage, PROJECT, None, 3).await;
    assert_eq!(
        tasks(&first.rows),
        ["tsk_a_first", "tsk_Z_tie_old_before", MOVED],
        "the first page ends on the row about to move"
    );
    let cursor = first.next.unwrap();
    assert_eq!(cursor, RetryCursor::after(&old_moved()));
    storage
        .transaction(caller(PROJECT), Lane::Entities, move |u| {
            u.put_retry(&new_moved())
        })
        .await
        .unwrap();
    let reopened = reopen(root.path(), storage).await;
    (root, reopened, cursor)
}

/// Walks from `cursor` with `limit` rows a page, returning each page.
async fn walk(storage: &SqliteStorage, cursor: &RetryCursor, limit: usize) -> Vec<RetryPage> {
    let (mut pages, mut after) = (Vec::new(), Some(cursor.clone()));
    while let Some(cursor) = after {
        assert!(pages.len() <= 20, "the cursor does not advance");
        let next = page(storage, PROJECT, Some(&cursor), limit).await;
        after = next.next.clone();
        pages.push(next);
    }
    pages
}

#[tokio::test]
async fn the_old_cursor_continues_with_every_row_after_the_old_key_in_the_new_order() {
    let (_root, storage, cursor) = moved_then_reopened().await;
    let rest = page(&storage, PROJECT, Some(&cursor), MAX_DUE_RETRIES).await;
    assert_eq!(rest.rows, expected_rest());
}

#[tokio::test]
async fn the_tied_successor_after_the_old_key_is_returned_and_the_tied_predecessor_is_not() {
    let (_root, storage, cursor) = moved_then_reopened().await;
    let rest = page(&storage, PROJECT, Some(&cursor), MAX_DUE_RETRIES).await;
    let names = tasks(&rest.rows);
    assert_eq!(names.first(), Some(&"tsk_n_tie_old_after"));
    assert!(!names.contains(&"tsk_Z_tie_old_before"));
}

#[tokio::test]
async fn the_moved_row_is_read_once_at_its_new_position_between_its_new_ties() {
    let (_root, storage, cursor) = moved_then_reopened().await;
    let rest = page(&storage, PROJECT, Some(&cursor), MAX_DUE_RETRIES).await;
    let at_new_deadline: Vec<&Retry> = rest.rows.iter().filter(|r| r.due_at == NEW_DUE).collect();
    assert_eq!(
        at_new_deadline,
        [
            &row("tsk_k_tie_new_before", 5, NEW_DUE),
            &new_moved(),
            &row("tsk_z_tie_new_after", 6, NEW_DUE)
        ],
        "the moved row sits between the rows tied to its new deadline, once, with its new content"
    );
}

#[tokio::test]
async fn a_paged_continuation_has_no_omission_or_duplicate_at_any_page_size() {
    let (_root, storage, cursor) = moved_then_reopened().await;
    for limit in 1..=expected_rest().len() + 1 {
        let pages = walk(&storage, &cursor, limit).await;
        for (index, page) in pages.iter().enumerate() {
            assert!(
                page.rows.len() <= limit,
                "page {} returned {} rows for limit {limit}",
                index + 1,
                page.rows.len()
            );
        }
        let rows: Vec<Retry> = pages.into_iter().flat_map(|p| p.rows).collect();
        assert_eq!(rows, expected_rest(), "limit {limit}");
    }
}

#[tokio::test]
async fn a_page_cutting_through_the_new_ties_ends_on_a_cursor_that_resumes_after_it() {
    let (_root, storage, cursor) = moved_then_reopened().await;
    // Rest: n_tie(2000), p(3000), k(3500), moved(3500), z(3500), q(4000).
    // Four rows end on the moved row; the cursor is its new key, not the old.
    let pages = walk(&storage, &cursor, 4).await;
    assert_eq!(pages.len(), 2);
    assert_eq!(
        tasks(&pages[0].rows),
        [
            "tsk_n_tie_old_after",
            "tsk_p_between",
            "tsk_k_tie_new_before",
            MOVED
        ]
    );
    assert_eq!(pages[0].next, Some(RetryCursor::after(&new_moved())));
    assert_eq!(tasks(&pages[1].rows), ["tsk_z_tie_new_after", "tsk_q_last"]);
}

#[tokio::test]
async fn the_last_page_has_no_cursor_and_an_exact_multiple_ends_without_an_empty_page() {
    let (_root, storage, cursor) = moved_then_reopened().await;
    let exact = expected_rest().len();
    let one_page = walk(&storage, &cursor, exact).await;
    assert_eq!(one_page.len(), 1, "no trailing empty page");
    assert_eq!(one_page[0].rows, expected_rest());
    assert_eq!(one_page[0].next, None);
    let two_pages = walk(&storage, &cursor, exact - 1).await;
    assert_eq!(two_pages.len(), 2);
    assert_eq!(
        two_pages[0].next,
        Some(RetryCursor::after(&two_pages[0].rows[exact - 2]))
    );
    assert_eq!(two_pages[1].next, None);
}

#[tokio::test]
async fn the_same_cursor_against_another_project_reads_that_projects_own_rows() {
    let (_root, storage, cursor) = moved_then_reopened().await;
    assert_eq!(
        page(&storage, OTHER_PROJECT, Some(&cursor), MAX_DUE_RETRIES)
            .await
            .rows,
        [
            row(MOVED, 9, 2_500),
            row("tsk_o_other_only", 1, 2_600),
            row("tsk_zz_other_late", 1, 9_000)
        ]
    );
}
