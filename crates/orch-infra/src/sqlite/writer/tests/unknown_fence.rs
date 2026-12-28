use super::*;
use std::sync::atomic::AtomicUsize;

// S3 at the retained writer seam. A full worker selection pass, rather than a
// timed absence of an answer, establishes that no lane runs before settlement.
#[test]
fn codeless_unknown_holds_every_lane_before_the_producer_receipt() {
    if !in_scenario_child(
        "sqlite::writer::tests::unknown_fence::codeless_unknown_holds_every_lane_before_the_producer_receipt",
    ) {
        return;
    }
    let (_root, data) = test_data();
    let state = FailureState::new();
    let setup = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    setup
        .execute_batch("CREATE TABLE sample(id INTEGER PRIMARY KEY) STRICT")
        .unwrap();
    drop(setup);
    let (mut writer, handle) =
        Writer::open_with_state(&data, Synchronous::Normal, 8, state.clone()).unwrap();
    let mut once = true;
    writer.set_commit_probe(Box::new(move |tx| {
        if !once {
            return None;
        }
        once = false;
        tx.execute_batch("COMMIT").unwrap();
        Some(Err(injected_sql(1)))
    }));
    let episode = Episode::new(state.clone(), None);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let unknown = handle
        .submit_episode(
            Lane::Entities,
            episode.clone(),
            move |tx| {
                seen.fetch_add(1, Ordering::SeqCst);
                tx.execute("INSERT INTO sample VALUES(1)", [])?;
                Ok(())
            },
            || {},
        )
        .unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| writer.run());
        let _close = CloseOnDrop(&handle);
        assert!(unknown.wait_bounded().is_err());
        assert_eq!(episode.snapshot().0, WriteOutcome::Unknown);
        assert_eq!(episode.snapshot().1, None);
        assert!(episode.commit_attempted());
        let ran = Arc::new(AtomicUsize::new(0));
        let mut queued = Vec::new();
        for lane in [
            Lane::Claims,
            Lane::Entities,
            Lane::Events,
            Lane::Maintenance,
        ] {
            let ran = ran.clone();
            queued.push(
                handle
                    .submit(lane, None, move |tx| {
                        ran.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(count(tx), 1);
                        Ok(())
                    })
                    .unwrap(),
            );
        }
        handle.wait_for_park_test();
        assert_eq!(
            ran.load(Ordering::SeqCst),
            0,
            "a lane ran before settlement"
        );
        assert!(state.claims_suppressed());
        assert!(state.failure().is_none());
        episode.outcome(WriteOutcome::Committed, None);
        state.writer_committed();
        episode.finish();
        for receipt in queued {
            receipt.wait_bounded().unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(ran.load(Ordering::SeqCst), 4);
        assert!(!state.claims_suppressed());
        handle.close();
        worker.join().unwrap();
    });
}

// S12: an already-open Events episode uses its continuation before the fresh
// unknown unit in either admission order. It cannot survive that unit's start.
#[test]
fn prior_event_episode_settles_before_unknown_in_both_admission_orders() {
    if !in_scenario_child(
        "sqlite::writer::tests::unknown_fence::prior_event_episode_settles_before_unknown_in_both_admission_orders",
    ) {
        return;
    }
    for event_admitted_first in [false, true] {
        let (_root, data) = test_data();
        let state = FailureState::new();
        let setup = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        setup
            .execute_batch("CREATE TABLE sample(id INTEGER PRIMARY KEY) STRICT")
            .unwrap();
        drop(setup);
        let (mut writer, handle) =
            Writer::open_with_state(&data, Synchronous::Normal, 8, state.clone()).unwrap();
        writer.set_commit_probe(Box::new(|_| Some(Err(injected_sql(13)))));
        let prior = Episode::new(state.clone(), None);
        let now = Instant::now();
        assert!(
            execute_episode(
                &mut writer.connection,
                &writer.gate,
                &state,
                &prior,
                &|| now,
                &|_| {},
                |tx| {
                    tx.execute("INSERT INTO sample VALUES(1)", [])?;
                    Ok(())
                }
            )
            .is_err()
        );
        assert_eq!(prior.snapshot().0, WriteOutcome::RolledBack);
        assert_eq!(prior.snapshot().1, Some(RetryCode::Full));
        assert!(prior.retrying());
        let mut commits = 0;
        writer.set_commit_probe(Box::new(move |tx| {
            commits += 1;
            if commits != 2 {
                return None;
            }
            tx.execute_batch("COMMIT").unwrap();
            Some(Err(injected_sql(1)))
        }));
        let current = Episode::new(state.clone(), None);
        let submit_event = || {
            handle
                .submit_episode(
                    Lane::Events,
                    prior.clone(),
                    |tx| {
                        tx.execute("INSERT INTO sample VALUES(1)", [])?;
                        Ok(())
                    },
                    || {},
                )
                .unwrap()
        };
        let prior_at_start = prior.clone();
        let submit_current = || {
            handle
                .submit_episode(
                    Lane::Entities,
                    current.clone(),
                    move |tx| {
                        assert!(!prior_at_start.retrying(), "two episodes would overlap");
                        assert_eq!(count(tx), 1, "prior continuation has not committed");
                        tx.execute("INSERT INTO sample VALUES(2)", [])?;
                        Ok(())
                    },
                    || {},
                )
                .unwrap()
        };
        let (event, unknown) = if event_admitted_first {
            (submit_event(), submit_current())
        } else {
            let unknown = submit_current();
            (submit_event(), unknown)
        };
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| writer.run());
            let _close = CloseOnDrop(&handle);
            event.wait_bounded().unwrap();
            assert!(unknown.wait_bounded().is_err());
            assert!(!prior.retrying());
            assert_eq!(current.snapshot().0, WriteOutcome::Unknown);
            assert_eq!(current.snapshot().1, None);
            let late = Episode::new(state.clone(), None);
            let ran = Arc::new(AtomicBool::new(false));
            let seen = ran.clone();
            let queued = handle
                .submit_episode(
                    Lane::Events,
                    late,
                    move |tx| {
                        seen.store(true, Ordering::SeqCst);
                        assert_eq!(count(tx), 2, "settlement's staged rows changed");
                        tx.execute("INSERT INTO sample VALUES(3)", [])?;
                        Ok(())
                    },
                    || {},
                )
                .unwrap();
            handle.wait_for_park_test();
            assert!(
                !ran.load(Ordering::SeqCst),
                "retained Events bypassed settlement"
            );
            assert!(state.claims_suppressed());
            current.outcome(WriteOutcome::Committed, None);
            state.writer_committed();
            current.finish();
            queued.wait_bounded().unwrap();
            assert!(!state.claims_suppressed());
            handle.close();
            worker.join().unwrap();
        });
    }
}

// S13: use the real retained producer, including its public retry decision.
#[tokio::test]
async fn codeless_event_unknown_settled_absent_grants_no_rebuild() {
    use crate::sqlite::{SqliteStorage, StorageOptions};
    use orch_core::store::{self, Caller, Entity, EntityKind, Principal, Storage};
    let (_root, data) = test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_setup: Some(Box::new(|connection| {
                connection.rollback_hook(None::<fn()>).unwrap();
            })),
            writer_commit_probe: Some(Box::new(|tx| {
                tx.execute_batch("ROLLBACK").unwrap();
                Some(Err(injected_sql(1)))
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let caller = Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut event = storage.retained_write(caller.clone(), store::Lane::Events, None);
    let answer = event
        .attempt(Box::new(move |unit| {
            seen.fetch_add(1, Ordering::SeqCst);
            let entity = Entity::Team(Box::new(serde_json::from_value(serde_json::json!({
            "id": "event-marker", "name": "marker", "status": "active", "members": [],
            "task_pool": [], "lead_agent_id": "a", "created_at": "opaque", "updated_at": "opaque",
            "config": {"auto_claim": false}
        })).unwrap()));
            unit.create(entity).map(|_| ())
        }))
        .await
        .unwrap();
    assert!(answer.result.is_err());
    assert_eq!(answer.outcome, WriteOutcome::Unknown);
    assert_eq!(answer.retry_code, None);
    assert!(!answer.retryable());
    assert!(storage.failure_state().claims_suppressed());
    assert!(
        !event
            .reconcile(|snapshot| async move {
                Ok(snapshot
                    .get(EntityKind::Team, "event-marker")
                    .await?
                    .is_some())
            })
            .await
            .unwrap()
    );
    assert!(!storage.failure_state().claims_suppressed());
    assert!(storage.failure_state().failure().is_none());
    assert!(
        event
            .attempt(Box::new(|_| panic!("codeless unknown granted a rebuild")))
            .await
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        storage
            .read(caller)
            .await
            .unwrap()
            .get(EntityKind::Team, "event-marker")
            .await
            .unwrap()
            .is_none()
    );
    storage.close().await.unwrap();
}

// S3a through the existing Storage::retained_write API, without the new entry.
#[tokio::test]
async fn sqlite_retained_write_unknown_commit_without_a_retry_code_holds_every_lane() {
    use crate::sqlite::{SqliteStorage, StorageOptions};
    use orch_core::store::{self, Caller, Entity, EntityKind, Principal, Storage};
    let (_root, data) = test_data();
    let mut once = true;
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_commit_probe: Some(Box::new(move |tx| {
                if !once {
                    return None;
                }
                once = false;
                tx.execute_batch("COMMIT").unwrap();
                Some(Err(injected_sql(1)))
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let caller = Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut unknown = storage.retained_write(caller.clone(), store::Lane::Entities, None);
    let answer = unknown
        .attempt(Box::new(move |unit| {
            seen.fetch_add(1, Ordering::SeqCst);
            let entity = Entity::Team(Box::new(serde_json::from_value(serde_json::json!({
            "id": "committed-marker", "name": "marker", "status": "active", "members": [],
            "task_pool": [], "lead_agent_id": "a", "created_at": "opaque", "updated_at": "opaque",
            "config": {"auto_claim": false}
        })).unwrap()));
            unit.create(entity).map(|_| ())
        }))
        .await
        .unwrap();
    assert!(answer.result.is_err());
    assert_eq!(answer.outcome, WriteOutcome::Unknown);
    assert_eq!(answer.retry_code, None);
    assert!(!answer.retryable());
    let ran = Arc::new(AtomicBool::new(false));
    let seen = ran.clone();
    let mut claims = storage.retained_write(caller.clone(), store::Lane::Claims, None);
    let mut waiting = Box::pin(claims.attempt(Box::new(move |_| {
        seen.store(true, Ordering::SeqCst);
        Ok(())
    })));
    assert!(futures::poll!(&mut waiting).is_pending());
    // On the predecessor, wait for the admitted claim's concrete commit before
    // asserting the defect. On the correction the synchronous post-receipt
    // registry check establishes the hold; the worker-level S3 checks every lane.
    if !storage.failure_state().claims_suppressed() {
        let committed = tokio::time::timeout(BOUND, &mut waiting)
            .await
            .unwrap()
            .unwrap();
        assert!(committed.result.is_ok());
        assert!(
            !ran.load(Ordering::SeqCst),
            "Claims committed while the token was unsettled"
        );
    }
    assert!(storage.failure_state().claims_suppressed());
    assert!(
        unknown
            .reconcile(|snapshot| async move {
                Ok(snapshot
                    .get(EntityKind::Team, "committed-marker")
                    .await?
                    .is_some())
            })
            .await
            .unwrap()
    );
    assert!(
        tokio::time::timeout(BOUND, &mut waiting)
            .await
            .unwrap()
            .unwrap()
            .result
            .is_ok()
    );
    drop(waiting);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(ran.load(Ordering::SeqCst));
    assert!(!storage.failure_state().claims_suppressed());
    assert!(
        storage
            .read(caller)
            .await
            .unwrap()
            .get(EntityKind::Team, "committed-marker")
            .await
            .unwrap()
            .is_some()
    );
    storage.close().await.unwrap();
}

// R51, E687: after an I/O error at a COMMIT that syncs the log, SQLite's
// rollback proves nothing. The connection's level at that COMMIT decides,
// whatever raised it. Every other failed COMMIT keeps its proven rollback.
#[test]
fn an_io_error_at_commit_is_unknown_exactly_at_an_effective_level_of_full_or_stricter() {
    use WriteOutcome::{RolledBack, Unknown};
    #[derive(Clone, Copy, Debug)]
    enum Level {
        Normal,
        Full,
        /// Stricter than `FULL`, set on the writer's own connection.
        Extra,
        /// The writer cannot read its level, so nothing proves it did not sync.
        Unreadable,
        /// A synced save on a connection configured at `NORMAL`.
        Synced,
    }
    let io_sync = rusqlite::ffi::SQLITE_IOERR_FSYNC;
    let io_write = rusqlite::ffi::SQLITE_IOERR_WRITE;
    for (level, code, expected, retry) in [
        (Level::Normal, io_sync, RolledBack, Some(RetryCode::Io)),
        (Level::Full, io_sync, Unknown, Some(RetryCode::Io)),
        (Level::Full, io_write, Unknown, Some(RetryCode::Io)),
        (Level::Extra, io_sync, Unknown, Some(RetryCode::Io)),
        (Level::Unreadable, io_sync, Unknown, Some(RetryCode::Io)),
        (Level::Synced, io_sync, Unknown, Some(RetryCode::Io)),
        (
            Level::Full,
            rusqlite::ffi::SQLITE_FULL,
            RolledBack,
            Some(RetryCode::Full),
        ),
        (
            Level::Full,
            rusqlite::ffi::SQLITE_BUSY,
            RolledBack,
            Some(RetryCode::Busy),
        ),
        (
            Level::Full,
            rusqlite::ffi::SQLITE_LOCKED,
            RolledBack,
            Some(RetryCode::Locked),
        ),
        (Level::Full, rusqlite::ffi::SQLITE_ERROR, RolledBack, None),
    ] {
        let case = format!("{level:?} {code}");
        let (_root, data) = test_data();
        let configured = match level {
            Level::Full | Level::Extra => Synchronous::Full,
            _ => Synchronous::Normal,
        };
        let mut connection =
            open_connection(&data, ConnectionRole::Writer, configured).expect("open the writer");
        connection
            .execute_batch("CREATE TABLE sample(id INTEGER PRIMARY KEY) STRICT")
            .expect("create the sample table");
        let gate = Gate::install(&mut connection).expect("install the gate");
        match level {
            Level::Extra => connection
                .pragma_update(None, "synchronous", 3)
                .expect("raise the level to EXTRA"),
            Level::Unreadable => connection
                .for_migration()
                .authorizer(Some(|ctx: rusqlite::hooks::AuthContext<'_>| {
                    match ctx.action {
                        rusqlite::hooks::AuthAction::Pragma {
                            pragma_name: "synchronous",
                            pragma_value: None,
                        } => rusqlite::hooks::Authorization::Deny,
                        _ => rusqlite::hooks::Authorization::Allow,
                    }
                }))
                .expect("refuse reading the level"),
            _ => {}
        }
        *gate.commit_probe.lock().expect("set the probe") = Some(Box::new(move |tx| {
            tx.execute_batch("ROLLBACK").expect("roll back for real");
            Some(Err(injected_sql(code)))
        }));
        let state = FailureState::new();
        let mut episode = Episode::new(state.clone(), None);
        episode.sync_commit = matches!(level, Level::Synced);
        let calls = std::cell::Cell::new(0);
        let run = |connection: &mut ConnectionHandle<'_>| {
            execute_episode(
                connection,
                &gate,
                &state,
                &episode,
                &Instant::now,
                &|_| {},
                |tx| {
                    calls.set(calls.get() + 1);
                    tx.execute("INSERT INTO sample VALUES(1)", [])?;
                    Ok(())
                },
            )
        };
        let answer = if episode.sync_commit {
            execute_synced(&mut connection, &state, run)
        } else {
            run(&mut connection)
        };
        assert!(answer.is_err(), "{case}");
        assert_eq!(episode.snapshot().0, expected, "{case}");
        assert_eq!(episode.snapshot().1, retry, "{case}");
        assert_eq!(calls.get(), 1, "{case}");
        assert_eq!(count(&connection), 0, "{case}");
        assert!(state.failure().is_none(), "{case}");
    }
}

// The same I/O error before COMMIT is a proven rollback at FULL: nothing was
// asked to sync.
#[test]
fn an_io_error_before_commit_stays_a_proven_rollback_at_full() {
    let (_root, data) = test_data();
    let mut connection =
        open_connection(&data, ConnectionRole::Writer, Synchronous::Full).expect("open the writer");
    let gate = Gate::install(&mut connection).expect("install the gate");
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    let answer: Result<()> = execute_episode(
        &mut connection,
        &gate,
        &state,
        &episode,
        &Instant::now,
        &|_| {},
        |_| Err(injected_sql(rusqlite::ffi::SQLITE_IOERR_WRITE).into()),
    );
    assert!(answer.is_err());
    assert!(!episode.commit_attempted());
    assert_eq!(episode.snapshot().0, WriteOutcome::RolledBack);
}
