//! R126, R127, R137 through the WAL port, over real SQLite files. Synthetic data only.
use super::{
    SqliteStorage, WalFigures,
    tests::{r127_pressure_backlog, without_admission_expiry},
};
use crate::data_dir::{DataDir, Holder, LockKind};
use orch_core::store::{
    Caller, Lane, Principal, Storage, StorageExt, StoreError,
    retries::Retry,
    wal::{CheckpointCall, CheckpointExtent, CheckpointFacts, WalFrames, WalStore},
};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

const PAGE: u64 = 4096;

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn open(dir: &Path) -> SqliteStorage {
    let data = DataDir::acquire(
        dir,
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data), without_admission_expiry()).unwrap()
}

fn fresh() -> (tempfile::TempDir, SqliteStorage) {
    let temp = tempfile::tempdir().unwrap();
    let storage = open(&temp.path().join("data"));
    (temp, storage)
}

/// One committed transaction of about `bytes` inline bytes.
async fn write(storage: &SqliteStorage, bytes: usize) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let task = format!("t{}", NEXT.fetch_add(1, Ordering::SeqCst));
    storage
        .transaction(owner(), Lane::Entities, move |unit| {
            unit.put_retry(&Retry {
                task,
                attempt: 1,
                due_at: 1,
                error: "x".repeat(bytes),
            })
        })
        .await
        .unwrap();
}

async fn write_large(storage: &SqliteStorage, rows: usize) {
    for _ in 0..rows {
        write(storage, 32_000).await;
    }
}

fn backlog(storage: &SqliteStorage) -> Option<u64> {
    storage.wal_backlog(owner()).unwrap().bytes
}

async fn checkpoint(storage: &SqliteStorage) -> CheckpointFacts {
    match storage.checkpoint_wal(owner()).await.unwrap() {
        CheckpointCall::Succeeded(facts) => facts,
        other => panic!("{other:?}"),
    }
}

/// A dropped snapshot ends its read transaction on its own worker, shortly after.
async fn checkpoint_until_complete(storage: &SqliteStorage) -> Vec<CheckpointFacts> {
    let mut calls = Vec::new();
    for _ in 0..500 {
        let facts = checkpoint(storage).await;
        calls.push(facts);
        if facts.after.copied == facts.after.log {
            return calls;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never complete: {calls:?}");
}

fn database_len(storage: &SqliteStorage) -> u64 {
    std::fs::metadata(storage.synthetic_data().unwrap().database_path())
        .unwrap()
        .len()
}

#[tokio::test]
async fn backlog_is_logical_page_scaled_and_reset_exactly_without_running_total() {
    let (_temp, storage) = fresh();
    assert_eq!(backlog(&storage), None, "nothing has reported since open");
    write_large(&storage, 4).await;
    let first = backlog(&storage).unwrap();
    assert!(first > 0 && first.is_multiple_of(PAGE), "{first}");
    write_large(&storage, 4).await;
    let second = backlog(&storage).unwrap();
    assert!(second > first && second.is_multiple_of(PAGE), "{second}");

    let call = checkpoint(&storage).await;
    // How much of the log was copied was never told since open: no credit.
    assert_eq!(call.before, None);
    assert_eq!(call.after.log * PAGE, second);
    assert_eq!(call.after.copied, call.after.log);
    assert_eq!(call.extent, CheckpointExtent::Complete);
    assert_eq!(backlog(&storage), Some(0));

    // Repeated calls report the same totals before and after: nothing was copied.
    for _ in 0..3 {
        let again = checkpoint(&storage).await;
        assert_eq!(again.before, Some(call.after));
        assert_eq!(again.after, call.after);
        assert_eq!(backlog(&storage), Some(0));
    }
}

#[tokio::test]
async fn a_commit_never_checkpoints_and_the_count_passes_sqlites_automatic_threshold() {
    let (_temp, storage) = fresh();
    let before = database_len(&storage);
    write_large(&storage, 200).await;
    assert_eq!(database_len(&storage), before, "a commit copied frames");
    let counted = backlog(&storage).unwrap();
    assert!(counted / PAGE > 1_000, "{counted}");
    let call = checkpoint(&storage).await;
    assert_eq!(call.after.log * PAGE, counted);
    assert!(database_len(&storage) > before);
}

#[tokio::test]
async fn a_log_that_starts_again_counts_from_nothing() {
    let (_temp, storage) = fresh();
    write_large(&storage, 8).await;
    let complete = checkpoint(&storage).await.after;
    write(&storage, 10).await;
    let small = backlog(&storage).unwrap();
    assert!(small > 0 && small < complete.log * PAGE, "{small}");
    let call = checkpoint(&storage).await;
    let frames = small / PAGE;
    assert_eq!(
        call.before,
        Some(WalFrames {
            log: frames,
            copied: 0
        })
    );
    assert_eq!(
        call.after,
        WalFrames {
            log: frames,
            copied: frames
        }
    );
}

#[tokio::test]
async fn frames_held_back_by_a_read_stay_counted_and_are_credited_once() {
    let (_temp, storage) = fresh();
    write_large(&storage, 4).await;
    let held = storage.read(owner()).await.unwrap();
    write_large(&storage, 4).await;
    let partial = checkpoint(&storage).await;
    assert!(partial.after.copied < partial.after.log, "{partial:?}");
    assert_eq!(partial.extent, CheckpointExtent::Remaining);
    assert_eq!(
        backlog(&storage),
        Some((partial.after.log - partial.after.copied) * PAGE)
    );
    assert!(
        partial.oldest_read.is_some()
            && storage.wal_backlog(owner()).unwrap().oldest_read.is_some()
    );
    assert_eq!(partial.interrupted_reads, 0, "under R127's limits");

    write_large(&storage, 2).await;
    let grown = backlog(&storage).unwrap();
    assert!(grown > (partial.after.log - partial.after.copied) * PAGE);
    let still = checkpoint(&storage).await;
    let before = still.before.expect("frames were left, so the same log");
    assert_eq!(before.copied, partial.after.copied);
    assert_eq!(still.after.copied, partial.after.copied);
    assert_eq!(before.log, still.after.log);

    drop(held);
    let calls = checkpoint_until_complete(&storage).await;
    let credited: u64 = calls
        .iter()
        .map(|call| call.after.copied - call.before.expect("same log").copied)
        .sum();
    assert_eq!(credited, still.after.log - still.after.copied);
    assert_eq!(backlog(&storage), Some(0));
    assert_eq!(storage.wal_backlog(owner()).unwrap().oldest_read, None);
}

#[tokio::test]
async fn an_untellable_generation_counts_every_frame_and_credits_nothing() {
    let (_temp, storage) = fresh();
    write_large(&storage, 4).await;
    // Pinned at the end of the log: it does not hold a copy back, and the next
    // write cannot start the log again.
    let held = storage.read(owner()).await.unwrap();
    let complete = checkpoint(&storage).await.after;
    assert_eq!(complete.copied, complete.log);
    write(&storage, 10).await;
    let counted = backlog(&storage).unwrap() / PAGE;
    assert!(counted > complete.log, "the larger count: {counted}");
    let call = checkpoint(&storage).await;
    assert_eq!(call.before, None);
    assert_eq!(call.after.log, counted);
    // The result is exact again: only the new frames are left.
    assert_eq!(
        backlog(&storage),
        Some((call.after.log - call.after.copied) * PAGE)
    );
    assert!(backlog(&storage).unwrap() < counted * PAGE);
    drop(held);
}

/// Commits from inside the next checkpoint call, after SQLite answered it.
fn commit_during_the_next_call(storage: &SqliteStorage) {
    let writer = storage.clone();
    let runtime = tokio::runtime::Handle::current();
    storage
        .owner
        .shared
        .wal
        .seams
        .during_next_call(move || runtime.block_on(write(&writer, 20_000)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_during_a_call_that_left_frames_is_not_lost() {
    let (_temp, storage) = fresh();
    write_large(&storage, 4).await;
    let held = storage.read(owner()).await.unwrap();
    write_large(&storage, 4).await;
    commit_during_the_next_call(&storage);
    let racing = checkpoint(&storage).await;
    assert!(racing.after.copied < racing.after.log, "{racing:?}");
    assert_eq!(racing.extent, CheckpointExtent::Remaining);
    let counted = backlog(&storage).unwrap();
    assert!(counted > (racing.after.log - racing.after.copied) * PAGE);
    let next = checkpoint(&storage).await;
    let before = next.before.expect("frames were left, so the same log");
    assert_eq!(before.copied, racing.after.copied);
    assert_eq!(counted, (before.log - before.copied) * PAGE);
    assert_eq!(before.log, next.after.log);
    drop(held);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_starts_the_log_again_during_a_call_is_uncertain() {
    let (_temp, storage) = fresh();
    write_large(&storage, 4).await;
    commit_during_the_next_call(&storage);
    let racing = checkpoint(&storage).await;
    assert_eq!(racing.after.copied, racing.after.log, "{racing:?}");
    assert_eq!(racing.extent, CheckpointExtent::Uncertain);
    let counted = backlog(&storage).unwrap();
    assert!(counted > 0);
    let next = checkpoint(&storage).await;
    assert_eq!(next.before, None);
    assert_eq!(next.after.log * PAGE, counted);
    assert_eq!(backlog(&storage), Some(0));
}

/// Waits, within a bound, for another thread to get somewhere.
fn until(reached: impl Fn() -> bool) {
    for _ in 0..30_000 {
        if reached() {
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("never reached");
}

/// A read on a connection of its own, pinned where the log now ends until it is dropped.
fn pinned_read(storage: &SqliteStorage) -> rusqlite::Connection {
    let path = storage.synthetic_data().unwrap().database_path();
    let reader = rusqlite::Connection::open(path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    reader
        .query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))
        .unwrap();
    reader
}

/// SQLite answers that every frame of its result is copied while committed frames wait
/// (the E448 review's probe): that is `Remaining`, and the same call with no commit is
/// `Complete`. The probe's commit landed inside the copy and was appended. Here it follows
/// SQLite's answer, and a read pinned at the end of the log keeps it appended too.
#[tokio::test(flavor = "multi_thread")]
async fn a_result_with_every_frame_copied_says_whether_commits_still_wait() {
    for commit in [false, true] {
        let (_temp, storage) = fresh();
        write_large(&storage, 4).await;
        let early = pinned_read(&storage);
        write_large(&storage, 4).await;
        let partial = checkpoint(&storage).await;
        assert!(partial.after.copied < partial.after.log, "{partial:?}");
        assert_eq!(partial.extent, CheckpointExtent::Remaining);
        drop(early);
        // Pinned at the end: it holds no copy back, and the log cannot start again.
        let at_end = pinned_read(&storage);

        if commit {
            commit_during_the_next_call(&storage);
        }
        let call = checkpoint(&storage).await;
        assert_eq!(call.after.copied, call.after.log, "{call:?}");
        // The copy is credited either way: frames were left, so it is the same log.
        assert_eq!(call.before, Some(partial.after));
        if !commit {
            assert_eq!(call.extent, CheckpointExtent::Complete);
            assert_eq!(backlog(&storage), Some(0));
            continue;
        }
        assert_eq!(call.extent, CheckpointExtent::Remaining);
        assert!(backlog(&storage).unwrap() > 0);
        drop(at_end);
        let next = checkpoint(&storage).await;
        assert!(next.after.log > call.after.log, "{next:?}");
        assert_eq!(next.after.copied, next.after.log);
        assert_eq!(next.extent, CheckpointExtent::Complete);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_copied_beside_an_open_write_is_uncertain_and_interrupts_no_read() {
    let (_temp, storage) = fresh();
    write_large(&storage, 2).await;
    checkpoint_until_complete(&storage).await;
    // A read begun on a fully copied log holds back every later copy.
    let held = storage.read(owner()).await.unwrap();
    r127_pressure_backlog(&storage);
    storage
        .owner
        .shared
        .active_reads
        .age_for_test(Duration::from_secs(31));

    let (entered, inside) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let open = storage
        .owner
        .writer
        .submit(crate::sqlite::writer::Lane::Entities, None, move |_| {
            entered.send(()).unwrap();
            let _ = released.recv();
            Ok(())
        })
        .unwrap();
    inside.recv().unwrap();
    let during = checkpoint(&storage).await;
    assert_eq!(during.after.copied, 0, "{during:?}");
    assert!(during.after.log * PAGE > 256 * 1024 * 1024, "{during:?}");
    assert_eq!(during.extent, CheckpointExtent::Uncertain);
    assert_eq!(during.before, None);
    assert_eq!(during.interrupted_reads, 0);
    release.send(()).unwrap();
    open.wait().unwrap();

    let after = checkpoint(&storage).await;
    assert_eq!(after.after.copied, 0, "{after:?}");
    assert_eq!(after.extent, CheckpointExtent::Remaining);
    assert_eq!(after.interrupted_reads, 1);
    drop(held);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_call_makes_no_checkpoint_after_a_failure_or_a_close() {
    for close in [false, true] {
        let (_temp, storage) = fresh();
        write_large(&storage, 2).await;
        let (queued, queue) = mpsc::channel();
        let second = storage.clone();
        let runtime = tokio::runtime::Handle::current();
        // The first call holds the slot here until the second one waits for it.
        storage.owner.shared.wal.seams.during_next_call(move || {
            let waiter = second.clone();
            let call = runtime.spawn(async move { waiter.checkpoint_wal(owner()).await });
            until(|| second.owner.shared.wal.seams.waiting_and_begun().0 == 2);
            if close {
                runtime.block_on(second.close()).unwrap();
            } else {
                second.failure_state().latch(
                    crate::sqlite::FailureSource::Writer,
                    crate::sqlite::FatalCause::SqliteCorrupt,
                );
            }
            queued.send(call).unwrap();
        });
        checkpoint(&storage).await;
        let refused = queue.recv().unwrap().await.unwrap().unwrap_err();
        let cause = if close {
            "closed"
        } else {
            "storage_unavailable"
        };
        assert!(refused.to_string().contains(cause), "{refused}");
        assert_eq!(storage.owner.shared.wal.seams.waiting_and_begun(), (2, 1));
    }
}

#[tokio::test]
async fn a_fatal_latch_after_checkpoint_setup_refuses_sql() {
    let (_temp, storage) = fresh();
    write_large(&storage, 2).await;
    let shared = &storage.owner.shared;
    let state = storage.failure_state();
    shared.active_reads.after_next_checkpoint_setup(move || {
        state.latch(
            crate::sqlite::FailureSource::Writer,
            crate::sqlite::FatalCause::SqliteCorrupt,
        );
    });

    let result = storage.checkpoint_wal(owner()).await;
    assert!(
        matches!(&result, Err(StoreError::Backend(error)) if error.to_string() == "storage_unavailable"),
        "{result:?}"
    );
    assert_eq!(shared.wal.seams.waiting_and_begun(), (1, 0));
}

#[tokio::test]
async fn a_close_after_checkpoint_setup_refuses_sql() {
    let (_temp, storage) = fresh();
    write_large(&storage, 2).await;
    let shared = &storage.owner.shared;
    let closing = storage.clone();
    let runtime = tokio::runtime::Handle::current();
    shared.active_reads.after_next_checkpoint_setup(move || {
        runtime.block_on(closing.close()).unwrap();
    });

    let result = storage.checkpoint_wal(owner()).await;
    assert!(
        matches!(&result, Err(StoreError::Backend(error)) if error.to_string() == "SQLite writer is closed"),
        "{result:?}"
    );
    assert_eq!(shared.wal.seams.waiting_and_begun(), (1, 0));
}

#[tokio::test]
async fn an_available_checkpoint_after_setup_reaches_sql() {
    let (_temp, storage) = fresh();
    write_large(&storage, 2).await;
    let shared = &storage.owner.shared;
    let (send, observed) = mpsc::channel();
    shared.active_reads.after_next_checkpoint_setup(move || {
        send.send(()).unwrap();
    });

    let result = checkpoint(&storage).await;
    assert_eq!(observed.try_recv(), Ok(()));
    assert!(result.after.log > 0);
    assert_eq!(result.extent, CheckpointExtent::Complete);
    assert_eq!(shared.wal.seams.waiting_and_begun(), (1, 1));
}

#[tokio::test]
async fn a_fatal_result_is_observed_before_the_slot_is_given_up() {
    let (_temp, storage) = fresh();
    write_large(&storage, 2).await;
    let seams = &storage.owner.shared.wal.seams;
    seams.fail_next_call(rusqlite::ffi::SQLITE_CORRUPT);
    let state = storage.failure_state();
    let (seen, latched) = mpsc::channel();
    seams.at_next_release(move || seen.send(state.failure().is_some()).unwrap());
    assert_eq!(
        storage.checkpoint_wal(owner()).await.unwrap(),
        CheckpointCall::Failed
    );
    assert!(latched.recv().unwrap(), "the next caller could be admitted");
    assert!(storage.checkpoint_wal(owner()).await.is_err());
}

#[tokio::test]
async fn the_log_left_by_an_earlier_open_is_counted_from_the_first_commit() {
    let (_temp, storage) = fresh();
    let path = storage.synthetic_data().unwrap().database_path();
    let dir = path.parent().unwrap().to_owned();
    // Another open connection keeps the close from checkpointing the log away.
    let holder = rusqlite::Connection::open(&path).unwrap();
    holder
        .query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))
        .unwrap();
    write_large(&storage, 4).await;
    let left = backlog(&storage).unwrap();
    storage.close().await.unwrap();
    drop(storage);

    let storage = open(&dir);
    assert_eq!(backlog(&storage), None, "unknown, never zero");
    write(&storage, 10).await;
    let counted = backlog(&storage).unwrap();
    assert!(counted > left, "{counted} <= {left}");
    let call = checkpoint(&storage).await;
    assert_eq!(call.before, None);
    assert_eq!(call.after.log * PAGE, counted);
    drop(holder);
}

static PARKED: AtomicBool = AtomicBool::new(false);
static RELEASE: AtomicBool = AtomicBool::new(false);
fn park(_: i32) -> bool {
    PARKED.store(true, Ordering::SeqCst);
    while !RELEASE.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(1));
    }
    false
}

#[tokio::test]
async fn a_busy_call_is_apart_from_a_failed_one_and_neither_moves_the_counts() {
    let (_temp, storage) = fresh();
    write_large(&storage, 4).await;
    let held = storage.read(owner()).await.unwrap();
    write_large(&storage, 4).await;
    let partial = checkpoint(&storage).await.after;
    let counted = backlog(&storage);
    let path = storage.synthetic_data().unwrap().database_path();

    // A full checkpoint elsewhere holds SQLite's checkpoint lock while it waits for
    // the reader: the passive call is answered SQLITE_BUSY.
    let (done, finished) = mpsc::sync_channel(1);
    let other = path.clone();
    let full = std::thread::spawn(move || {
        let mut conn = rusqlite::Connection::open(other).unwrap();
        conn.busy_handler(Some(park)).unwrap();
        let _ = done.send(conn.query_row("PRAGMA wal_checkpoint(FULL)", [], |row| {
            row.get::<_, i64>(0)
        }));
    });
    for _ in 0..5_000 {
        if PARKED.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(PARKED.load(Ordering::SeqCst), "the other call never waited");
    assert_eq!(
        storage.checkpoint_wal(owner()).await.unwrap(),
        CheckpointCall::Busy
    );
    assert_eq!(backlog(&storage), counted);
    RELEASE.store(true, Ordering::SeqCst);
    assert_eq!(finished.recv().unwrap().unwrap(), 1);
    full.join().unwrap();

    // A second name for the database is refused before SQLite opens it.
    let link = path.with_file_name("second-name");
    std::fs::hard_link(&path, &link).unwrap();
    assert_eq!(
        storage.checkpoint_wal(owner()).await.unwrap(),
        CheckpointCall::Failed
    );
    assert_eq!(backlog(&storage), counted);
    std::fs::remove_file(link).unwrap();

    let next = checkpoint(&storage).await;
    assert_eq!(next.before, Some(partial));
    assert_eq!(storage.failure_state().failure(), None);
    drop(held);
}

#[tokio::test]
async fn only_the_owner_is_served_and_no_call_is_made_after_a_failure_or_close() {
    let (_temp, storage) = fresh();
    write_large(&storage, 2).await;
    let task = Principal::Task {
        identity: "synthetic".into(),
        task: "a".into(),
        run: "r".into(),
        lineage: "l".into(),
        epoch: 1,
    };
    let worker = Principal::Worker {
        identity: "synthetic".into(),
    };
    for principal in [task, worker] {
        let caller = Caller {
            project: "p".into(),
            principal,
        };
        assert!(matches!(
            storage.wal_backlog(caller.clone()),
            Err(orch_core::store::StoreError::Unrepresentable)
        ));
        assert!(matches!(
            storage.checkpoint_wal(caller).await,
            Err(orch_core::store::StoreError::Unrepresentable)
        ));
    }
    let counted = backlog(&storage);

    storage.failure_state().latch(
        crate::sqlite::FailureSource::Writer,
        crate::sqlite::FatalCause::SqliteCorrupt,
    );
    let refused = storage.checkpoint_wal(owner()).await.unwrap_err();
    assert!(
        refused.to_string().contains("storage_unavailable"),
        "{refused}"
    );
    assert_eq!(backlog(&storage), counted, "reported from memory");

    storage.close().await.unwrap();
    assert!(storage.wal_backlog(owner()).is_err());
    assert!(storage.checkpoint_wal(owner()).await.is_err());
}

#[tokio::test]
async fn a_backend_without_the_log_refuses_both_calls() {
    struct Unsupported;
    impl WalStore for Unsupported {}
    assert!(matches!(
        Unsupported.wal_backlog(owner()),
        Err(orch_core::store::StoreError::Unrepresentable)
    ));
    assert!(matches!(
        Unsupported.checkpoint_wal(owner()).await,
        Err(orch_core::store::StoreError::Unrepresentable)
    ));
}

fn file_len(storage: &SqliteStorage) -> u64 {
    let database = storage
        .synthetic_data()
        .expect("the fixture directory")
        .database_path();
    std::fs::metadata(database.with_file_name("orch.db-wal"))
        .expect("read the WAL metadata")
        .len()
}

#[tokio::test]
async fn figures_report_a_log_that_exists_before_any_write() {
    let (_temp, storage) = fresh();
    let figures = storage.wal_figures(owner()).expect("read figures at open");
    assert_eq!(figures.wal_file_bytes, Some(file_len(&storage)));
    storage.close().await.expect("close storage");
}

#[tokio::test]
async fn figures_refuse_when_teardown_has_taken_the_directory() {
    let (_temp, storage) = fresh();
    // Reproduce the lost directory between the initial backlog check and
    // acquisition of the data directory, without racing real filesystem I/O.
    let _data = storage
        .owner
        .data
        .lock()
        .expect("the data directory lock is not poisoned")
        .take()
        .expect("the open storage holds the directory");
    storage
        .wal_backlog(owner())
        .expect("the backlog read passed");
    let error = storage
        .wal_figures(owner())
        .expect_err("a missing owner directory is a storage error");
    assert!(
        error.to_string().contains("SQLite writer is closed"),
        "{error}"
    );
    storage.close().await.expect("close storage");
}

#[tokio::test]
async fn figures_report_the_commit_time_the_backlog_and_the_length_apart() {
    let (_temp, storage) = fresh();
    write_large(&storage, 4).await;
    let before = storage
        .wal_figures(owner())
        .expect("figures before checkpoint");
    assert!(before.writer_commit.is_some());
    assert_eq!(before.wal_bytes, backlog(&storage));
    assert!(before.wal_bytes.expect("observed backlog") > 0);
    assert_eq!(before.wal_file_bytes, Some(file_len(&storage)));

    checkpoint_until_complete(&storage).await;
    let after = storage
        .wal_figures(owner())
        .expect("figures after checkpoint");
    assert_eq!(after.wal_bytes, Some(0));
    assert_eq!(after.wal_file_bytes, Some(file_len(&storage)));
    assert!(after.wal_file_bytes.expect("the file remains") > 0);
    assert_eq!(after.writer_commit, before.writer_commit);

    // The length is looked at when asked, so a name that is gone is not zero.
    let database = storage
        .synthetic_data()
        .expect("the fixture directory")
        .database_path();
    let log = database.with_file_name("orch.db-wal");
    let aside = database.with_file_name("aside");
    std::fs::rename(&log, &aside).expect("hide the WAL name");
    let absent = storage
        .wal_figures(owner())
        .expect("figures with no WAL file");
    assert_eq!(
        absent,
        WalFigures {
            wal_file_bytes: None,
            ..after
        }
    );
    std::fs::rename(&aside, &log).expect("restore the WAL name");

    let mut worker = owner();
    worker.principal = Principal::Worker {
        identity: "synthetic".into(),
    };
    assert!(storage.wal_figures(worker).is_err());
    storage.close().await.expect("close storage");
    assert!(storage.wal_figures(owner()).is_err());
}
