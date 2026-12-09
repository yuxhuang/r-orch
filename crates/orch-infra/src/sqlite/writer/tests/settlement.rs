use super::*;
use std::sync::atomic::AtomicUsize;

#[test]
fn unknown_receipt_settlement_failure_keeps_every_lane_fenced_after_drop() {
    if in_scenario_child(
        "sqlite::writer::tests::settlement::unknown_receipt_settlement_failure_keeps_every_lane_fenced_after_drop",
    ) {
        settlement_fence(false);
    }
}

#[test]
fn pending_receipt_settlement_failure_keeps_every_lane_fenced_after_drop() {
    if in_scenario_child(
        "sqlite::writer::tests::settlement::pending_receipt_settlement_failure_keeps_every_lane_fenced_after_drop",
    ) {
        settlement_fence(true);
    }
}

// S14: loss of evidence or an operation must preserve its admitted episode,
// including a worker receipt that arrives after cancellation.
fn settlement_fence(pending: bool) {
    let (_root, data) = test_data();
    let state = FailureState::new();
    let (mut writer, handle) =
        Writer::open_with_state(&data, Synchronous::Normal, 8, state.clone()).unwrap();
    writer.set_commit_probe(Box::new(|tx| {
        tx.execute_batch("COMMIT").unwrap();
        Some(Err(injected_sql(1)))
    }));
    let episode = Episode::new(
        state.clone(),
        Some(Instant::now() + Duration::from_millis(200)),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let (started, start) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let receipt = handle
        .submit_episode(
            Lane::Entities,
            episode.clone(),
            move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
                started.send(()).unwrap();
                released.recv_timeout(BOUND).unwrap();
                Ok(())
            },
            || {},
        )
        .unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        start.recv_timeout(BOUND).unwrap();
        let ran = Arc::new(AtomicUsize::new(0));
        let mut queued = Vec::new();
        for lane in [
            Lane::Claims,
            Lane::Entities,
            Lane::Events,
            Lane::Maintenance,
        ] {
            let seen = ran.clone();
            queued.push(
                handle
                    .submit(lane, None, move |_| {
                        seen.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .unwrap(),
            );
        }
        if pending {
            episode.settlement_failed();
            release.send(()).unwrap();
            assert!(receipt.wait_bounded().is_err());
        } else {
            release.send(()).unwrap();
            assert!(receipt.wait_bounded().is_err());
            assert_eq!(episode.snapshot().0, WriteOutcome::Unknown);
            handle.wait_for_park_test();
            episode.settlement_failed();
        }
        // A completion racing with the failed operation cannot release it.
        episode.outcome(WriteOutcome::Committed, None);
        episode.finish();
        drop(episode);
        for receipt in queued {
            assert!(matches!(
                receipt.wait_bounded(),
                Err(SqliteError::StorageUnavailable(_))
            ));
        }
        assert_eq!(ran.load(Ordering::SeqCst), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.failure().unwrap().source, FailureSource::Writer);
        assert_eq!(
            state.failure().unwrap().causes[0].1,
            FatalCause::SettlementFailed
        );
        state.check_retry_timeout(Instant::now() + Duration::from_secs(61));
        assert!(
            state.claims_suppressed(),
            "failed registration survives drop and deadline"
        );
        for lane in [
            Lane::Claims,
            Lane::Entities,
            Lane::Events,
            Lane::Maintenance,
        ] {
            assert!(matches!(
                handle.submit(lane, None, |_| Ok(())),
                Err(SqliteError::StorageUnavailable(_))
            ));
        }
        handle.close();
        worker.join().unwrap();
    });
}

#[test]
fn settlement_failure_before_worker_start_keeps_first_cause_and_hold() {
    let state = FailureState::new();
    let now = Instant::now();
    let episode = Episode::new(state.clone(), Some(now));
    state.latch(FailureSource::Reader, FatalCause::SqliteCorrupt);
    episode.settlement_failed();
    episode.prepare();
    episode.outcome(WriteOutcome::RolledBack, None);
    episode.finish();
    drop(episode);
    state.check_retry_timeout(now + Duration::from_secs(61));
    assert_eq!(state.failure().unwrap().source, FailureSource::Reader);
    assert!(state.claims_suppressed());
}

#[test]
fn worker_clock_drives_queue_expiry_and_busy_commit_pair_without_sleeps() {
    if !in_scenario_child(
        "sqlite::writer::tests::settlement::worker_clock_drives_queue_expiry_and_busy_commit_pair_without_sleeps",
    ) {
        return;
    }
    for queued in [false, true] {
        for daemon in [false, true] {
            let (_root, data) = test_data();
            let setup =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            setup
                .execute_batch("CREATE TABLE clock_pair(id INTEGER) STRICT")
                .unwrap();
            drop(setup);
            let (mut writer, handle) = Writer::open(&data, Synchronous::Normal, 8).unwrap();
            let start = Instant::now();
            let clock = Arc::new(Mutex::new(start));
            let now = clock.clone();
            let advancing = clock.clone();
            writer.set_clock_and_wait(
                move || *now.lock().unwrap(),
                move |d| {
                    *advancing.lock().unwrap() += d;
                },
            );
            let attempts = Arc::new(AtomicUsize::new(0));
            let commits = attempts.clone();
            writer.set_commit_probe(Box::new(move |_| {
                (commits.fetch_add(1, Ordering::SeqCst) < 3).then(|| Err(injected_sql(5)))
            }));
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let receipt = handle
                .submit(
                    Lane::Entities,
                    (!daemon).then_some(start + Duration::from_millis(200)),
                    move |tx| {
                        seen.fetch_add(1, Ordering::SeqCst);
                        tx.execute("INSERT INTO clock_pair VALUES(1)", [])?;
                        Ok(())
                    },
                )
                .unwrap();
            if queued {
                *clock.lock().unwrap() = start + Duration::from_millis(200);
            }
            std::thread::scope(|scope| {
                let worker = scope.spawn(|| writer.run());
                let _close = CloseOnDrop(&handle);
                let result = receipt.wait_bounded();
                if daemon {
                    result.unwrap();
                    assert_eq!(attempts.load(Ordering::SeqCst), 4);
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    assert_eq!(
                        *clock.lock().unwrap() - start,
                        Duration::from_millis(if queued { 550 } else { 350 })
                    );
                } else {
                    assert!(matches!(result, Err(SqliteError::Overloaded)), "{result:?}");
                    assert_eq!(attempts.load(Ordering::SeqCst), if queued { 0 } else { 3 });
                    assert_eq!(calls.load(Ordering::SeqCst), usize::from(!queued));
                    assert_eq!(*clock.lock().unwrap() - start, Duration::from_millis(200));
                }
                handle.close();
                worker.join().unwrap();
            });
            let reader =
                open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
            assert_eq!(
                reader
                    .query_row("SELECT count(*) FROM clock_pair", [], |r| r
                        .get::<_, i64>(0))
                    .unwrap(),
                i64::from(daemon)
            );
        }
    }
}

#[test]
fn known_callback_panic_keeps_ordinary_episode_cleanup() {
    if !in_scenario_child(
        "sqlite::writer::tests::settlement::known_callback_panic_keeps_ordinary_episode_cleanup",
    ) {
        return;
    }
    let (_root, data) = test_data();
    let state = FailureState::new();
    let (writer, handle) =
        Writer::open_with_state(&data, Synchronous::Normal, 8, state.clone()).unwrap();
    let episode = Episode::new(state.clone(), None);
    let callback_state = state.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let receipt = handle
        .submit_episode(
            Lane::Entities,
            episode.clone(),
            move |_| {
                contain(&callback_state, || -> Result<()> {
                    seen.fetch_add(1, Ordering::SeqCst);
                    panic!("synthetic known callback panic");
                })
            },
            || {},
        )
        .unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        assert!(matches!(
            receipt.wait_bounded(),
            Err(SqliteError::CallbackPanicked(_))
        ));
        assert_eq!(episode.snapshot().0, WriteOutcome::RolledBack);
        assert!(!episode.commit_attempted());
        episode.finish();
        drop(episode);
        assert!(state.failure().is_none());
        assert!(!state.claims_suppressed());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        for lane in [
            Lane::Claims,
            Lane::Entities,
            Lane::Events,
            Lane::Maintenance,
        ] {
            handle
                .submit(lane, None, |_| Ok(()))
                .unwrap()
                .wait_bounded()
                .unwrap();
        }
        handle.close();
        worker.join().unwrap();
    });
}
