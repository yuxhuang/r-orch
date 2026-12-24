//! The writer's bounded stop (R139): at the drain deadline it gives up a retried
//! transaction and runs nothing still queued, and only an ended worker is proof
//! that nothing more can commit.

use super::*;
use std::sync::atomic::AtomicUsize;

const DRAIN: Duration = Duration::from_millis(100);

/// Both halves of the writer's stop, as storage runs them.
fn end_by(handle: &WriterHandle, drain: Instant, bound: Instant) -> Option<WriterEnded> {
    handle.begin_end(drain);
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(handle.ended_by(bound))
}

fn rows(data: &crate::data_dir::DataDir) -> i64 {
    count(&open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap())
}

fn sample(handle: &WriterHandle) -> WriteReceipt<()> {
    handle
        .submit(Lane::Entities, None, |tx| {
            tx.execute_batch("CREATE TABLE sample(id INTEGER) STRICT")?;
            Ok(())
        })
        .unwrap()
}

fn insert(handle: &WriterHandle, id: i64) -> WriteReceipt<()> {
    handle
        .submit(Lane::Entities, None, move |tx| {
            tx.execute("INSERT INTO sample VALUES(?1)", [id])?;
            Ok(())
        })
        .unwrap()
}

/// Holds the writer inside one transaction until the returned sender is used.
fn held(handle: &WriterHandle, id: i64) -> (WriteReceipt<()>, mpsc::SyncSender<()>) {
    let (entered, running) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel::<()>(1);
    let receipt = handle
        .submit(Lane::Entities, None, move |tx| {
            tx.execute("INSERT INTO sample VALUES(?1)", [id])?;
            entered.send(()).unwrap();
            released.recv_timeout(BOUND).unwrap();
            Ok(())
        })
        .unwrap();
    running.recv_timeout(BOUND).unwrap();
    (receipt, release)
}

fn admission_closed(handle: &WriterHandle) {
    let deadline = Instant::now() + BOUND;
    while !matches!(
        handle.submit(Lane::Maintenance, None, |_| Ok(())),
        Err(SqliteError::WriterClosed)
    ) {
        assert!(Instant::now() < deadline, "admission never closed");
        std::thread::yield_now();
    }
}

#[test]
fn the_transaction_in_progress_commits_and_queued_work_is_not_run_after_the_drain_deadline() {
    if !in_scenario_child(
        "sqlite::writer::tests::stop::the_transaction_in_progress_commits_and_queued_work_is_not_run_after_the_drain_deadline",
    ) {
        return;
    }
    let (_temp, data) = test_data();
    let (writer, handle) = Writer::open(&data, Synchronous::Normal, 8).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        sample(&handle).wait_bounded().unwrap();
        let (running, release) = held(&handle, 1);
        let ran = Arc::new(AtomicUsize::new(0));
        let seen = ran.clone();
        let queued = handle
            .submit(Lane::Entities, None, move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .unwrap();
        let stopping = handle.clone();
        let end = scope.spawn(move || {
            let drain = Instant::now();
            end_by(&stopping, drain, drain + BOUND)
        });
        admission_closed(&handle);
        release.send(()).unwrap();
        running.wait_bounded().unwrap();
        assert!(matches!(
            queued.wait_bounded(),
            Err(SqliteError::WriterClosed)
        ));
        assert!(end.join().unwrap().is_some());
        assert_eq!(ran.load(Ordering::SeqCst), 0);
        worker.join().unwrap();
    });
    assert_eq!(rows(&data), 1);
}

#[test]
fn queued_work_is_drained_before_the_deadline() {
    if !in_scenario_child("sqlite::writer::tests::stop::queued_work_is_drained_before_the_deadline")
    {
        return;
    }
    let (_temp, data) = test_data();
    let (writer, handle) = Writer::open(&data, Synchronous::Normal, 8).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        sample(&handle).wait_bounded().unwrap();
        let (running, release) = held(&handle, 1);
        let queued = insert(&handle, 2);
        let stopping = handle.clone();
        let end = scope.spawn(move || {
            let now = Instant::now();
            end_by(&stopping, now + BOUND, now + BOUND)
        });
        admission_closed(&handle);
        release.send(()).unwrap();
        running.wait_bounded().unwrap();
        queued.wait_bounded().unwrap();
        assert!(end.join().unwrap().is_some());
        worker.join().unwrap();
    });
    assert_eq!(rows(&data), 2);
}

#[test]
fn a_retried_commit_is_given_up_at_the_drain_deadline() {
    if !in_scenario_child(
        "sqlite::writer::tests::stop::a_retried_commit_is_given_up_at_the_drain_deadline",
    ) {
        return;
    }
    let (_temp, data) = test_data();
    let (mut writer, handle) = Writer::open(&data, Synchronous::Normal, 8).unwrap();
    // Every COMMIT of the insert answers BUSY, so only the stop can end it.
    let (attempted, attempt) = mpsc::channel();
    let busy = Arc::new(AtomicBool::new(false));
    let armed = busy.clone();
    writer.set_commit_probe(Box::new(move |_| {
        armed.load(Ordering::SeqCst).then(|| {
            let _ = attempted.send(());
            Err(injected_sql(rusqlite::ffi::SQLITE_BUSY))
        })
    }));
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        sample(&handle).wait_bounded().unwrap();
        busy.store(true, Ordering::SeqCst);
        let retried = insert(&handle, 1);
        attempt.recv_timeout(BOUND).unwrap();
        let drain = Instant::now() + DRAIN;
        assert!(end_by(&handle, drain, drain + BOUND).is_some());
        assert!(matches!(
            retried.wait_bounded(),
            Err(SqliteError::WriterClosed)
        ));
        worker.join().unwrap();
    });
    assert_eq!(rows(&data), 0);
}

#[test]
fn a_retried_begin_is_given_up_at_the_drain_deadline() {
    if !in_scenario_child(
        "sqlite::writer::tests::stop::a_retried_begin_is_given_up_at_the_drain_deadline",
    ) {
        return;
    }
    let (_temp, data) = test_data();
    let (writer, handle) = Writer::open(&data, Synchronous::Normal, 8).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        sample(&handle).wait_bounded().unwrap();
        let other = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let blocked = insert(&handle, 1);
        // The request is taken before the deadline and then waits for the lock.
        let drain = Instant::now() + DRAIN;
        assert!(end_by(&handle, drain, drain + 2 * BOUND).is_some());
        assert!(matches!(
            blocked.wait_bounded(),
            Err(SqliteError::WriterClosed)
        ));
        other.execute_batch("ROLLBACK").unwrap();
        worker.join().unwrap();
    });
    assert_eq!(rows(&data), 0);
}

#[test]
fn a_writer_still_running_at_the_bound_gives_no_proof_until_it_has_ended() {
    if !in_scenario_child(
        "sqlite::writer::tests::stop::a_writer_still_running_at_the_bound_gives_no_proof_until_it_has_ended",
    ) {
        return;
    }
    let (_temp, data) = test_data();
    let (writer, handle) = Writer::open(&data, Synchronous::Normal, 8).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        sample(&handle).wait_bounded().unwrap();
        let (running, release) = held(&handle, 1);
        let now = Instant::now();
        assert!(end_by(&handle, now, now + DRAIN).is_none());
        release.send(()).unwrap();
        // The transaction that outlived the bound still commits.
        running.wait_bounded().unwrap();
        let now = Instant::now();
        assert!(end_by(&handle, now, now + BOUND).is_some());
        assert!(end_by(&handle, now, now).is_some(), "a repeated stop");
        worker.join().unwrap();
    });
    assert_eq!(rows(&data), 1);
}
