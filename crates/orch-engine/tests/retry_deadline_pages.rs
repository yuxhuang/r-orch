//! Retry deadline pages that a replacement and a deletion fall between, on the
//! file reference and on SQLite, across a reopen.
//!
//! The pages are the tick's deadline-only read,
//! `TickSnapshot::retry_deadlines`: a task and its deadline, ascending by
//! deadline and then task id bytes. A cursor is only the key of the last row
//! returned, so a walk that continues in a later snapshot is not atomic: rows
//! appear or vanish with their keys (`orch_core::store::retries`). It must
//! still return every row whose key is after the cursor, once.
//!
//! Synthetic rows in a private temporary directory; in process; no daemon.

mod file_ticks;

use std::{path::Path, sync::Arc};

use file_ticks::FileTicks;
use orch_core::store::{
    Caller, Lane, Principal, StorageExt,
    retries::{Retry, RetryCursor},
};
use orch_core::test_support::assert_hermetic;
use orch_engine::scheduler::stored::{RetryDeadlinePage, TickSnapshot, TickStore};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};

/// A deadline row as a page reports it.
type Key = (&'static str, i64);

/// The seeded table in read order. The tie at 2000 has an uppercase id first,
/// so byte order differs from case-insensitive order, and `b_late` and
/// `c_moved` sort before the cursor's task id but after its deadline.
const SEEDED: [Key; 14] = [
    ("a_first", 1_000),
    ("Z_tie", 2_000),
    ("m_tie", 2_000),
    ("n_tie", 2_000),
    ("o_tie", 2_000),
    ("y_tie", 2_000),
    ("zz_tie", 2_000),
    ("c_moved", 3_000),
    ("p_gone", 3_000),
    ("b_late", 3_500),
    ("k_end", 4_000),
    ("q_end", 4_000),
    ("r_end", 4_000),
    ("s_last", 4_500),
];

/// How many rows are read before the table changes. The cursor then lies
/// inside the tie, on `n_tie`, at each of [`SPLIT_LIMITS`].
const HEAD: usize = 4;

/// Page sizes one and two, and four, of which the eight rows that follow the
/// cursor after the change are an exact multiple.
const SPLIT_LIMITS: [usize; 3] = [1, 2, 4];

/// What follows the cursor once [`replace_and_delete`] has committed.
const AFTER_CHANGE: [Key; 8] = [
    ("y_tie", 2_000),
    ("zz_tie", 2_000),
    ("b_late", 3_500),
    ("k_end", 4_000),
    ("q_end", 4_000),
    ("r_end", 4_000),
    ("s_last", 4_500),
    ("c_moved", 5_000),
];

/// The whole table once [`replace_and_delete`] has committed.
const CHANGED: [Key; 11] = [
    ("Z_tie", 500),
    ("a_first", 1_000),
    ("m_tie", 2_000),
    ("y_tie", 2_000),
    ("zz_tie", 2_000),
    ("b_late", 3_500),
    ("k_end", 4_000),
    ("q_end", 4_000),
    ("r_end", 4_000),
    ("s_last", 4_500),
    ("c_moved", 5_000),
];

#[derive(Clone, Copy)]
enum Backend {
    Files,
    Sqlite,
}

enum Store {
    Files(FileTicks),
    Sqlite(SqliteStorage),
}

impl Store {
    fn open(backend: Backend, root: &Path) -> Self {
        assert_hermetic(root);
        match backend {
            Backend::Files => Self::Files(FileTicks::new(root)),
            Backend::Sqlite => {
                let holder = Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                };
                let data = DataDir::acquire(&root.join("data"), &holder)
                    .expect("the synthetic data directory is free");
                Self::Sqlite(
                    SqliteStorage::open(Arc::new(data), StorageOptions::default())
                        .expect("the synthetic database opens"),
                )
            }
        }
    }

    fn ticks(&self) -> &dyn TickStore {
        match self {
            Self::Files(store) => store,
            Self::Sqlite(store) => store,
        }
    }

    /// Closes the store and opens the same directory again.
    async fn reopen(self, root: &Path) -> Self {
        let backend = match self {
            Self::Files(_) => Backend::Files,
            Self::Sqlite(store) => {
                store.close().await.expect("the database closes");
                Backend::Sqlite
            }
        };
        Self::open(backend, root)
    }
}

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn retry(task: &str, attempt: u32, due_at: i64) -> Retry {
    Retry {
        task: task.into(),
        attempt,
        due_at,
        error: "synthetic".into(),
    }
}

/// A store of `backend` holding [`SEEDED`].
async fn seeded(backend: Backend) -> (tempfile::TempDir, Store) {
    let root = tempfile::tempdir().expect("a temporary directory");
    let store = Store::open(backend, root.path());
    store
        .ticks()
        .transaction(caller(), Lane::Entities, |unit| {
            // Written last row first, so read order is not write order.
            for (task, due_at) in SEEDED.into_iter().rev() {
                unit.put_retry(&retry(task, 1, due_at))?;
            }
            Ok(())
        })
        .await
        .expect("the rows commit");
    (root, store)
}

/// One committed unit that deletes the cursor's row and two unread ones,
/// replaces a read and an unread row where they are, moves a read row before
/// the cursor and moves an unread row to the end.
async fn replace_and_delete(store: &dyn TickStore) {
    store
        .transaction(caller(), Lane::Entities, |unit| {
            for task in ["n_tie", "o_tie", "p_gone"] {
                assert!(unit.delete_retry(task)?, "{task} was there to delete");
            }
            unit.put_retry(&retry("a_first", 2, 1_000))?;
            unit.put_retry(&retry("y_tie", 2, 2_000))?;
            unit.put_retry(&retry("Z_tie", 2, 500))?;
            unit.put_retry(&retry("c_moved", 2, 5_000))
        })
        .await
        .expect("the change commits");
}

async fn snapshot(store: &dyn TickStore) -> Box<dyn TickSnapshot> {
    store
        .tick_snapshot(caller())
        .await
        .expect("a tick snapshot")
}

async fn page(
    snapshot: &dyn TickSnapshot,
    after: Option<&RetryCursor>,
    limit: usize,
) -> RetryDeadlinePage {
    snapshot
        .retry_deadlines(after, limit)
        .await
        .expect("a deadline page")
}

fn keys(pages: &[RetryDeadlinePage]) -> Vec<(&str, i64)> {
    pages
        .iter()
        .flat_map(|page| &page.rows)
        .map(|row| (row.task.as_str(), row.due_at))
        .collect()
}

/// Reads the first [`HEAD`] rows of [`SEEDED`] and returns the cursor on the
/// last of them.
async fn head(snapshot: &dyn TickSnapshot, limit: usize) -> RetryCursor {
    let mut pages: Vec<RetryDeadlinePage> = Vec::new();
    let mut after = None;
    while keys(&pages).len() < HEAD {
        let next = page(snapshot, after.as_ref(), limit).await;
        after = next.next.clone();
        pages.push(next);
    }
    assert_eq!(keys(&pages), &SEEDED[..HEAD], "limit {limit}: the head");
    after.expect("rows follow the head")
}

/// Every page from `after` to the end, each from a snapshot of its own.
async fn rest(
    store: &dyn TickStore,
    mut after: Option<RetryCursor>,
    limit: usize,
) -> Vec<RetryDeadlinePage> {
    let mut pages = Vec::new();
    loop {
        assert!(pages.len() <= SEEDED.len(), "the cursor does not advance");
        let next = page(snapshot(store).await.as_ref(), after.as_ref(), limit).await;
        after = next.next.clone();
        pages.push(next);
        if after.is_none() {
            return pages;
        }
    }
}

/// The pages hold `expected` and nothing else, every page but the last is full
/// and ends on the cursor of its last row, and no empty page trails an exact
/// multiple.
fn assert_walk(pages: &[RetryDeadlinePage], limit: usize, expected: &[Key]) {
    assert_eq!(keys(pages), expected, "limit {limit}: the rows");
    assert_eq!(
        pages.len(),
        expected.len().div_ceil(limit),
        "limit {limit}: the number of pages"
    );
    for (index, page) in pages.iter().enumerate() {
        let last = index + 1 == pages.len();
        let cursor = page.rows.last().filter(|_| !last).map(|row| RetryCursor {
            task: row.task.clone(),
            due_at: row.due_at,
        });
        assert_eq!(
            page.next, cursor,
            "limit {limit}: the cursor of page {index}"
        );
        assert!(
            page.rows.len() == limit || last && page.rows.len() < limit,
            "limit {limit}: page {index} holds {} rows",
            page.rows.len()
        );
    }
}

async fn a_reopened_walk_returns_every_row_after_the_cursor_once(backend: Backend) {
    for limit in SPLIT_LIMITS {
        let (root, store) = seeded(backend).await;
        let cursor = head(snapshot(store.ticks()).await.as_ref(), limit).await;
        replace_and_delete(store.ticks()).await;
        let store = store.reopen(root.path()).await;

        let pages = rest(store.ticks(), Some(cursor), limit).await;

        assert_walk(&pages, limit, &AFTER_CHANGE);
    }
}

async fn a_new_walk_after_the_reopen_reads_the_whole_changed_table(backend: Backend) {
    for limit in [1, 2, CHANGED.len()] {
        let (root, store) = seeded(backend).await;
        head(snapshot(store.ticks()).await.as_ref(), 2).await;
        replace_and_delete(store.ticks()).await;
        let store = store.reopen(root.path()).await;

        let pages = rest(store.ticks(), None, limit).await;

        assert_walk(&pages, limit, &CHANGED);
    }
}

async fn a_read_row_moved_past_the_cursor_is_returned_again_at_its_new_deadline(backend: Backend) {
    const EXPECTED: [Key; 11] = [
        ("o_tie", 2_000),
        ("y_tie", 2_000),
        ("zz_tie", 2_000),
        ("c_moved", 3_000),
        ("p_gone", 3_000),
        ("b_late", 3_500),
        ("m_tie", 3_750),
        ("k_end", 4_000),
        ("q_end", 4_000),
        ("r_end", 4_000),
        ("s_last", 4_500),
    ];
    for limit in [1, 2, EXPECTED.len()] {
        let (root, store) = seeded(backend).await;
        let cursor = head(snapshot(store.ticks()).await.as_ref(), 2).await;
        store
            .ticks()
            .transaction(caller(), Lane::Entities, |unit| {
                unit.put_retry(&retry("m_tie", 2, 3_750))
            })
            .await
            .expect("the replacement commits");
        let store = store.reopen(root.path()).await;

        let pages = rest(store.ticks(), Some(cursor), limit).await;

        assert_walk(&pages, limit, &EXPECTED);
    }
}

async fn deleting_every_page_once_it_is_read_loses_and_repeats_no_row(backend: Backend) {
    // Fourteen rows: two and seven divide them exactly.
    for limit in [1, 2, 7] {
        let (root, mut store) = seeded(backend).await;
        let mut pages: Vec<RetryDeadlinePage> = Vec::new();
        let mut after = None;
        loop {
            assert!(pages.len() <= SEEDED.len(), "the cursor does not advance");
            let next = page(
                snapshot(store.ticks()).await.as_ref(),
                after.as_ref(),
                limit,
            )
            .await;
            let read: Vec<String> = next.rows.iter().map(|row| row.task.clone()).collect();
            store
                .ticks()
                .transaction(caller(), Lane::Entities, move |unit| {
                    for task in &read {
                        assert!(unit.delete_retry(task)?, "{task} was there to delete");
                    }
                    Ok(())
                })
                .await
                .expect("the deletion commits");
            store = store.reopen(root.path()).await;
            after = next.next.clone();
            pages.push(next);
            if after.is_none() {
                break;
            }
        }

        assert_walk(&pages, limit, &SEEDED);
    }
}

async fn one_snapshot_keeps_its_pages_through_a_replacement_and_a_deletion(backend: Backend) {
    // Ten rows follow the cursor as seeded: one and two divide them exactly.
    for limit in SPLIT_LIMITS {
        let (_root, store) = seeded(backend).await;
        let held = snapshot(store.ticks()).await;
        let cursor = head(held.as_ref(), limit).await;
        replace_and_delete(store.ticks()).await;

        let mut pages: Vec<RetryDeadlinePage> = Vec::new();
        let mut after = Some(cursor);
        while let Some(cursor) = after {
            assert!(pages.len() <= SEEDED.len(), "the cursor does not advance");
            let next = page(held.as_ref(), Some(&cursor), limit).await;
            after = next.next.clone();
            pages.push(next);
        }

        assert_walk(&pages, limit, &SEEDED[HEAD..]);
    }
}

macro_rules! on_both_stores {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            use super::Backend;

            #[tokio::test]
            async fn on_files() {
                super::$scenario(Backend::Files).await;
            }

            #[tokio::test]
            async fn on_sqlite() {
                super::$scenario(Backend::Sqlite).await;
            }
        }
    )+};
}

on_both_stores!(
    a_reopened_walk_returns_every_row_after_the_cursor_once,
    a_new_walk_after_the_reopen_reads_the_whole_changed_table,
    a_read_row_moved_past_the_cursor_is_returned_again_at_its_new_deadline,
    deleting_every_page_once_it_is_read_loses_and_repeats_no_row,
    one_snapshot_keeps_its_pages_through_a_replacement_and_a_deletion,
);
