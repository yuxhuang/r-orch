use super::view::DatabaseFacts;
use super::*;
use orch_core::store::{Principal, Storage, StorageExt};

// These fixtures prove latch/cleanup semantics, not wall-clock admission speed.
// Queue, pool, real SQLite pin, Unit and original receipt paths stay unchanged.
pub(super) fn without_admission_expiry() -> StorageOptions {
    StorageOptions {
        unbounded_read_admission: true,
        write_admission: Some(Arc::new(|_, _| None)),
        ..Default::default()
    }
}

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn team(id: &str) -> Entity {
    Entity::Team(Box::new(serde_json::from_value(serde_json::json!({"id":id,"name":id,"status":"active","members":[],"task_pool":[],"lead_agent_id":"a","created_at":"opaque","updated_at":"opaque","config":{"auto_claim":false}})).unwrap()))
}
#[tokio::test]
async fn owned_snapshot_pins_at_open_and_stops_with_last_storage_handle() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    storage
        .transaction(owner(), orch_core::store::Lane::Entities, |u| {
            u.create(team("later"))
        })
        .await
        .unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "later")
            .await
            .unwrap()
            .is_none()
    );
    let newer = storage.read(owner()).await.unwrap();
    assert!(
        newer
            .get(EntityKind::Team, "later")
            .await
            .unwrap()
            .is_some()
    );
    drop(storage);
    assert!(snapshot.get(EntityKind::Team, "later").await.is_err());
}
#[tokio::test]
async fn callback_panic_is_resumed_and_the_following_write_commits() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let other = storage.clone();
    let result = tokio::spawn(async move {
        other
            .write(
                owner(),
                orch_core::store::Lane::Entities,
                Box::new(|u| {
                    u.create(team("rolled-back"))?;
                    panic!("synthetic callback panic")
                }),
            )
            .await
    })
    .await;
    assert!(result.unwrap_err().is_panic());
    storage
        .transaction(owner(), orch_core::store::Lane::Entities, |u| {
            u.create(team("kept"))
        })
        .await
        .unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "rolled-back")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        snapshot
            .get(EntityKind::Team, "kept")
            .await
            .unwrap()
            .is_some()
    );
    assert!(storage.failure_state().failure().is_none());
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn idle_snapshot_releases_the_only_reader_and_reports_expiry() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            snapshot_idle: Duration::from_millis(30),
            ..Default::default()
        },
    )
    .unwrap();
    let expired = storage.read(owner()).await.unwrap();
    // Opening this snapshot waits for the first worker's idle bound. There is
    // no sleep or unrelated await while an active snapshot is intentionally held.
    let next = storage.read(owner()).await.unwrap();
    assert!(
        expired
            .get(EntityKind::Team, "absent")
            .await
            .unwrap_err()
            .to_string()
            .contains("snapshot_expired")
    );
    assert!(
        next.get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn fatal_reader_observation_discards_the_straddling_snapshot_only() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), without_admission_expiry()).unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    let error = SqliteError::Sql(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
        None,
    ));
    storage
        .failure_state()
        .observe(FailureSource::Reader, &error);
    assert!(snapshot.get(EntityKind::Team, "absent").await.is_err());
    // A read requested after the observation is served (issue 389); writes are not.
    let later = storage.read(owner()).await.unwrap();
    assert!(
        later
            .get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        storage
            .transaction(owner(), orch_core::store::Lane::Entities, |u| {
                u.create(team("refused"))
            })
            .await
            .is_err()
    );
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn close_ends_a_live_snapshot_and_releases_the_directory_lock() {
    use crate::data_dir::{DataDir, Holder, LockKind};
    let (temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    storage.close().await.unwrap();
    assert!(snapshot.get(EntityKind::Team, "absent").await.is_err());
    let second = DataDir::acquire(
        &temp.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic second".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    drop(second);
}

#[tokio::test]
async fn layout_order_and_leaf_pages_agree_for_every_non_task_shape() {
    use super::super::non_task_cursor::Layout;
    use orch_core::store::{ConfigEntry, Sort, TemplateEntry};
    use orch_core::test_support::{make_agent, make_run};
    use orch_domain::{Goal, GoalStatus};
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    storage.transaction(owner(),store::Lane::Entities,|u| {
        for (index,id,name) in [(0,"b","é"),(1,"a","a"),(2,"c","a")] {
            let mut agent=make_agent(); agent.id=id.into();agent.name=name.into();
            u.create(Entity::Agent(Box::new(agent)))?;
            let Entity::Team(mut t)=team(id) else { unreachable!() };t.name=name.into();t.created_at=name.into();
            u.create(Entity::Team(t))?;
            let mut run=make_run();run.id=id.into();run.task_id="t".into();run.agent_id="a".into();run.attempt=[2,10,10][index];run.started_at=name.into();
            u.create(Entity::Run(Box::new(run)))?;
            u.create(Entity::Message(Box::new(serde_json::from_value(serde_json::json!({"id":id,"channel":"direct","from_agent_id":"sender","to_agent_id":"recipient","subject":"s","body":"b","created_at":name,"status":"pending"})).unwrap())))?;
            u.create(Entity::Goal(Box::new(Goal { id:id.into(),title:"title".into(),description:"description".into(),status:[GoalStatus::Active,GoalStatus::Paused,GoalStatus::Active][index],assignee:None,created_at:name.into(),updated_at:[None,Some(""),Some("z")][index].map(str::to_owned) })))?;
            u.create(Entity::Context(orch_core::storage::ContextEntry { key:id.into(),value:"v".into(),created_at:"opaque".into(),updated_at:"opaque".into(),ttl_ms:None,expires_at:None }))?;
            u.create(Entity::Config(ConfigEntry { key:id.into(),value:"v".into() }))?;
            u.create(Entity::Template(TemplateEntry { name:id.into(),body:"v".into() }))?;
        }
        Ok(())
    }).await.unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    for filter in [
        Filter::Agents,
        Filter::Teams,
        Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        },
        Filter::Runs {
            task: Some("t".into()),
            agent: Some("a".into()),
            finished_since: None,
        },
        Filter::Messages {
            recipient: Some("recipient".into()),
            participant: None,
        },
        Filter::PendingMessages {
            recipient: "recipient".into(),
            now: "z".into(),
        },
        Filter::Goals { status: None },
        Filter::Context { live_at: None },
        Filter::Config,
        Filter::Templates,
    ] {
        for sort in [
            Sort::Default,
            Sort::Id,
            Sort::Position,
            Sort::Name,
            Sort::Priority,
            Sort::CreatedAt,
            Sort::UpdatedAt,
            Sort::Attempt,
        ] {
            let Some(layout) = Layout::of(&filter, sort) else {
                continue;
            };
            let request = PageRequest {
                limit: 1000,
                sort,
                with_count: true,
                ..Default::default()
            };
            let all = snapshot.list(&filter, &request).await.unwrap();
            assert_eq!(all.items.len(), 3, "{filter:?} {sort:?}");
            for rows in all.items.windows(2) {
                let a = page::tuple(&filter, sort, &rows[0]).unwrap();
                let b = page::tuple(&filter, sort, &rows[1]).unwrap();
                assert!(layout.compare(&a, &b).is_lt(), "{filter:?} {sort:?}");
            }
            let mut request = PageRequest {
                limit: 1,
                ..request
            };
            let mut walked = Vec::new();
            loop {
                let one = snapshot.list(&filter, &request).await.unwrap();
                assert!(
                    walked.len() + one.items.len() <= all.items.len(),
                    "cursor did not advance: {filter:?} {sort:?}"
                );
                walked.extend(one.items);
                let Some(cursor) = one.next_cursor else { break };
                request.cursor = Some(cursor);
            }
            assert_eq!(walked, all.items, "{filter:?} {sort:?}");
        }
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_queued_snapshot_is_refused_at_admission_deadline() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let held = storage.read(owner()).await.unwrap();
    let refused = tokio::time::timeout(Duration::from_millis(500), storage.read(owner())).await;
    assert!(
        matches!(refused,Ok(Err(ref e)) if e.to_string().contains("overloaded")),
        "queued read must answer overload before the holder's idle bound"
    );
    assert!(
        held.get(EntityKind::Team, "missing")
            .await
            .unwrap()
            .is_none()
    );
    storage.close().await.unwrap();
}

// Exercise the real admission and worker path while supplying deterministic
// adapter jobs, without test hooks in the production worker.
async fn worker_snapshot(storage: &SqliteStorage) -> Snapshot {
    let (commands, receiver) = mpsc::sync_channel(SNAPSHOT_CALL_CAPACITY);
    let (ready, answer) = oneshot::channel();
    let observed = storage.failure_state().fatal_observations();
    let expired = Arc::new(AtomicBool::new(false));
    let mut request = OpenRead {
        expired: expired.clone(),
        caller: owner(),
        deadline: Instant::now() + Duration::from_secs(2),
        commands: receiver,
        ready,
        retired: oneshot::channel().0,
    };
    loop {
        match storage.owner.reads.try_send(request) {
            Ok(()) => break,
            Err(mpsc::TrySendError::Full(queued)) => {
                assert!(Instant::now() < queued.deadline, "test admission deadline");
                request = queued;
                tokio::task::yield_now().await;
            }
            Err(_) => panic!("test reader closed"),
        }
    }
    answer.await.unwrap().unwrap();
    Snapshot {
        expired,
        owner: storage.owner.clone(),
        caller: owner(),
        commands,
        capacity: Arc::new(Semaphore::new(SNAPSHOT_CALL_CAPACITY)),
        observed,
    }
}

#[tokio::test]
async fn owner_sync_matches_the_writer_when_the_reader_uses_the_opposite_mode() {
    for (mode, writer, reader) in [
        (Synchronous::Normal, 1_i64, 2_i64),
        (Synchronous::Full, 2, 1),
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let (send, mut observed) = oneshot::channel();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                synchronous: mode,
                read_connections: 1,
                writer_setup: Some(Box::new(move |conn| {
                    let value = conn
                        .query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))
                        .unwrap();
                    send.send(value).unwrap();
                })),
                reader_setup: Some(Box::new(move |conn| {
                    conn.pragma_update(None, "synchronous", reader).unwrap();
                })),
                ..Default::default()
            },
        )
        .unwrap();
        // Open completes after writer_setup, so the observation must already be ready.
        let writer_sync = observed.try_recv().unwrap();
        let snapshot = worker_snapshot(&storage).await;
        let reader_sync = snapshot
            .call(|v| {
                Ok(v.tx.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?)
            })
            .await
            .unwrap();
        drop(snapshot);
        storage.close().await.unwrap();

        assert_eq!(writer_sync, writer, "writer pragma for {mode:?}");
        assert_eq!(reader_sync, reader, "opposite reader pragma for {mode:?}");
        assert_eq!(storage.owner.sync, mode, "owner mode for {mode:?}");
    }
}

#[tokio::test]
async fn reader_operation_panic_retires_view_without_losing_worker() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let error = snapshot
        .call::<()>(|_| panic!("synthetic reader panic"))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("reader operation panicked"),
        "{error}"
    );
    assert!(snapshot.get(EntityKind::Team, "absent").await.is_err());
    let next = worker_snapshot(&storage).await;
    assert!(
        next.get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    assert!(storage.failure_state().failure().is_none());
    drop(next);
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn forty_snapshot_calls_wait_for_bounded_capacity() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = Arc::new(worker_snapshot(&storage).await);
    let (release, blocked) = mpsc::sync_channel(1);
    let (entered, started) = oneshot::channel();
    let first = snapshot.clone();
    let blocker = tokio::spawn(async move {
        first
            .call(move |_| {
                let _ = entered.send(());
                blocked.recv().unwrap();
                Ok(())
            })
            .await
    });
    started.await.unwrap();
    let mut calls = Vec::new();
    for _ in 0..40 {
        let snapshot = snapshot.clone();
        calls.push(tokio::spawn(async move {
            snapshot.get(EntityKind::Config, "absent").await
        }));
        tokio::task::yield_now().await;
    }
    // The runtime remained able to poll this task while the bounded queue was full.
    release.send(()).unwrap();
    blocker.await.unwrap().unwrap();
    let mut failures = Vec::new();
    for call in calls {
        if let Err(e) = call.await.unwrap() {
            failures.push(e.to_string());
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
    storage.close().await.unwrap();
}

fn corrupt_error() -> SqliteError {
    SqliteError::Sql(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
        None,
    ))
}
#[tokio::test]
async fn first_fatal_read_replies_unavailable_after_observation() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let error = snapshot
        .call::<()>(|_| Err(corrupt_error()))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("storage_unavailable"), "{error}");
    let failure = storage.failure_state().failure().unwrap();
    assert_eq!(failure.source, FailureSource::Reader);
    assert_eq!(
        failure.causes,
        vec![(
            super::super::Role::Operation,
            super::super::FatalCause::SqliteCorrupt
        )]
    );
    storage.close().await.unwrap();
}
#[tokio::test]
async fn fatal_observation_during_successful_read_prevents_reply() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    storage
        .transaction(owner(), store::Lane::Entities, |unit| {
            unit.create(team("damaged"))
        })
        .await
        .unwrap();
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute(
            "DELETE FROM entity_details WHERE project_id='p' AND family='team'",
            [],
        )
        .unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let (entered, running) = oneshot::channel();
    let (release, blocked) = mpsc::sync_channel(1);
    let reading = tokio::spawn(async move {
        snapshot
            .call(move |view| {
                let value = view.get(EntityKind::Config, "absent")?;
                let _ = entered.send(());
                blocked.recv().unwrap();
                Ok(value)
            })
            .await
    });
    running.await.unwrap();
    // A real read on the separate writer connection discovers damaged detail
    // after the reader computed its value but before it can expose that value.
    let writer = storage
        .write(
            owner(),
            store::Lane::Entities,
            Box::new(|unit| unit.get(EntityKind::Team, "damaged").map(|_| ())),
        )
        .await;
    release.send(()).unwrap();
    let result = reading.await.unwrap();
    storage.close().await.unwrap();
    assert!(writer.is_err());
    assert!(
        matches!(result, Err(ref e) if e.to_string().contains("storage_unavailable")),
        "{result:?}"
    );
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Writer
    );
}

#[tokio::test]
async fn ordinary_sql_error_retires_connection_and_counts_once() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let snapshot = worker_snapshot(&storage).await;
    snapshot
        .call(|v| {
            v.tx.execute_batch("PRAGMA cache_size=1234")?;
            Ok(())
        })
        .await
        .unwrap();
    let result = snapshot
        .call::<()>(|_| {
            Err(SqliteError::Sql(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                None,
            )))
        })
        .await;
    assert!(result.is_err());
    assert_eq!(storage.failure_state().pool_failure_streak(), 1);
    let next = worker_snapshot(&storage).await;
    let size = next
        .call(|v| {
            Ok(v.tx.query_row("PRAGMA cache_size", [], |r| r.get::<_, i64>(0))?)
        })
        .await
        .unwrap();
    assert_ne!(size, 1234, "failed connection must be reopened");
    assert_eq!(
        storage.failure_state().pool_failure_streak(),
        1,
        "an open snapshot is not a finished pool read"
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn invalid_cursor_keeps_snapshot_and_failure_streak() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    let result = snapshot
        .list(
            &Filter::Teams,
            &PageRequest {
                cursor: Some(store::Cursor::new("malformed".into()).unwrap()),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(result, Err(StoreError::InvalidCursor)));
    assert!(
        snapshot
            .get(EntityKind::Config, "absent")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(storage.failure_state().pool_failure_streak(), 0);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_and_expired_opens_do_not_retire_a_healthy_connection() {
    for cancelled in [true, false] {
        let (_temp, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                read_connections: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let held = worker_snapshot(&storage).await;
        held.call(|v| {
            v.tx.execute_batch("PRAGMA cache_size=1234")?;
            Ok(())
        })
        .await
        .unwrap();
        let (_commands, receiver) = mpsc::sync_channel(SNAPSHOT_CALL_CAPACITY);
        let (ready, answer) = oneshot::channel();
        let deadline = if cancelled {
            Instant::now() + Duration::from_secs(5)
        } else {
            Instant::now()
        };
        storage
            .owner
            .reads
            .try_send(OpenRead {
                expired: Arc::new(AtomicBool::new(false)),
                caller: owner(),
                deadline,
                commands: receiver,
                ready,
                retired: oneshot::channel().0,
            })
            .unwrap_or_else(|_| panic!("stale admission"));
        if cancelled {
            drop(answer);
        } else {
            drop(held);
            assert!(matches!(
                answer.await.unwrap(),
                Err(SqliteError::Overloaded)
            ));
            let next = worker_snapshot(&storage).await;
            let size = next
                .call(|v| {
                    Ok(v.tx.query_row("PRAGMA cache_size", [], |r| r.get::<_, i64>(0))?)
                })
                .await
                .unwrap();
            assert_eq!(size, 1234, "expired open must skip the pool");
            storage.close().await.unwrap();
            continue;
        }
        drop(held);
        let next = worker_snapshot(&storage).await;
        let size = next
            .call(|v| {
                Ok(v.tx.query_row("PRAGMA cache_size", [], |r| r.get::<_, i64>(0))?)
            })
            .await
            .unwrap();
        assert_eq!(size, 1234, "cancelled open must skip the pool");
        storage.close().await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn close_stops_idle_snapshot_independently_of_its_long_idle_bound() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            snapshot_idle: Duration::from_secs(60),
            ..Default::default()
        },
    )
    .unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    let close = storage.clone();
    let mut closing = tokio::spawn(async move { close.close().await });
    let stopped = tokio::time::timeout(Duration::from_secs(1), &mut closing).await;
    // Also let a mutated worker exit on channel disconnection before asserting.
    drop(snapshot);
    match stopped {
        Ok(result) => result.unwrap().unwrap(),
        Err(_) => {
            closing.await.unwrap().unwrap();
            panic!("close waited for idle expiry");
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn close_interrupts_a_statement_that_is_already_running() {
    let (_temp, data) = crate::sqlite::test_data();
    let (entered, running) = oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            reader_progress: Some(Box::new({
                let mut fallback = None;
                move || {
                    if let Some(entered) = entered.lock().unwrap().take() {
                        fallback = Some(Instant::now() + Duration::from_secs(4));
                        let _ = entered.send(());
                    }
                    // A broken stop interrupt still exits and cleans up.
                    fallback.is_some_and(|deadline| Instant::now() >= deadline)
                }
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let query = tokio::spawn(async move {
        snapshot.call(move |v| {
            v.tx.query_row("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000000000) SELECT sum(x) FROM n", [], |r| r.get::<_, i64>(0)).map_err(Into::into)
        }).await
    });
    running.await.unwrap();
    let stopped = tokio::time::timeout(Duration::from_secs(1), storage.close()).await;
    let result = query.await.unwrap();
    storage.close().await.unwrap();
    assert!(result.is_err(), "close must interrupt SQL");
    stopped
        .expect("close must not wait for the statement fallback")
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_an_in_flight_snapshot_returns_its_connection_without_a_transaction() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            snapshot_idle: Duration::from_secs(60),
            ..Default::default()
        },
    )
    .unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let (release, blocked) = mpsc::sync_channel(1);
    let (entered, running) = oneshot::channel();
    let call = tokio::spawn(async move {
        snapshot
            .call(move |_| {
                let _ = entered.send(());
                blocked.recv().unwrap();
                Ok(())
            })
            .await
    });
    running.await.unwrap();
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    let next = worker_snapshot(&storage).await;
    // A write after cancelled delivery must be visible in a new snapshot.
    drop(next);
    storage
        .transaction(owner(), store::Lane::Entities, |u| {
            u.create(team("after-cancel"))
        })
        .await
        .unwrap();
    let next = storage.read(owner()).await.unwrap();
    assert!(
        next.get(EntityKind::Team, "after-cancel")
            .await
            .unwrap()
            .is_some()
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn failed_task_cleanup_unwinds_before_native_list_and_retires_writer() {
    use orch_core::{store::ConfigEntry, test_support::make_task};
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    storage
        .transaction(owner(), store::Lane::Entities, |u| {
            let mut task = make_task();
            task.created_at = "2025-01-01T00:00:00.000Z".into();
            task.updated_at = task.created_at.clone();
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Config(ConfigEntry {
                key: "kept".into(),
                value: "v".into(),
            }))?;
            Ok(())
        })
        .await
        .unwrap();
    super::super::open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap().execute_batch(
        "CREATE TRIGGER abort_move BEFORE UPDATE ON tasks BEGIN SELECT RAISE(ROLLBACK, 'synthetic cleanup failure'); END"
    ).unwrap();
    let refused = Arc::new(AtomicBool::new(false));
    let seen = refused.clone();
    let result = storage
        .write(
            owner(),
            store::Lane::Entities,
            Box::new(move |u| {
                u.create(team("must-rollback"))?;
                assert!(
                    u.move_to_end(EntityKind::Task, "tsk_test1", Revision::ONE)
                        .is_err()
                );
                seen.store(
                    u.list(&Filter::Config, &PageRequest::default()).is_err(),
                    Ordering::SeqCst,
                );
                Ok(())
            }),
        )
        .await;
    assert!(
        result.is_err(),
        "executor must reject the swallowed cleanup failure"
    );
    assert!(
        !refused.load(Ordering::SeqCst),
        "cleanup unwind must escape before the native page call"
    );
    assert!(storage.failure_state().failure().is_none());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("SQLite writer is closed")
    );
    assert!(
        storage
            .transaction::<(), _>(owner(), store::Lane::Entities, |_| panic!(
                "closed callback ran"
            ))
            .await
            .is_err()
    );
    assert!(storage.close().await.is_err());
    let storage = SqliteStorage::open(data, without_admission_expiry()).unwrap();
    storage
        .transaction(owner(), store::Lane::Entities, |u| {
            u.create(team("following"))
        })
        .await
        .unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "must-rollback")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        snapshot
            .get(EntityKind::Team, "following")
            .await
            .unwrap()
            .is_some()
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn invalid_non_task_limit_precedes_malformed_cursor() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    for limit in [0, 1001] {
        let result = snapshot
            .list(
                &Filter::Teams,
                &PageRequest {
                    limit,
                    cursor: Some(store::Cursor::new("malformed".into()).unwrap()),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(result, Err(StoreError::InvalidPage(_))),
            "{result:?}"
        );
    }
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn close_drains_admitted_write_and_releases_lock_with_live_snapshot() {
    use crate::data_dir::{DataDir, Holder, LockKind};
    let (temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    let (release, blocked) = mpsc::sync_channel(1);
    let (entered, running) = oneshot::channel();
    let writer = storage.clone();
    let writing = tokio::spawn(async move {
        writer
            .write(
                owner(),
                store::Lane::Entities,
                Box::new(move |u| {
                    u.create(team("admitted"))?;
                    let _ = entered.send(());
                    blocked.recv().unwrap();
                    Ok(())
                }),
            )
            .await
    });
    running.await.unwrap();
    let close = storage.clone();
    let closing = tokio::spawn(async move { close.close().await });
    tokio::task::yield_now().await;
    release.send(()).unwrap();
    writing.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(1), closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(snapshot.get(EntityKind::Team, "admitted").await.is_err());
    let second = DataDir::acquire(
        &temp.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let conn = open_connection(&second, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM teams WHERE project_id='p' AND id='admitted'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn cancelled_open_never_enters_pool_or_resets_its_failure_streak() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let failed = worker_snapshot(&storage).await;
    assert!(
        failed
            .call::<()>(|_| Err(SqliteError::Sql(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                None,
            ))))
            .await
            .is_err()
    );
    assert_eq!(storage.failure_state().pool_failure_streak(), 1);
    let (_commands, commands) = mpsc::sync_channel(SNAPSHOT_CALL_CAPACITY);
    let (ready, answer) = oneshot::channel();
    drop(answer);
    storage
        .owner
        .reads
        .try_send(OpenRead {
            expired: Arc::new(AtomicBool::new(false)),
            caller: owner(),
            deadline: Instant::now() + Duration::from_secs(2),
            commands,
            ready,
            retired: oneshot::channel().0,
        })
        .unwrap_or_else(|_| panic!("cancelled test admission"));
    let next = worker_snapshot(&storage).await;
    assert_eq!(
        storage.failure_state().pool_failure_streak(),
        1,
        "cancelled open must never count as a successful pool read"
    );
    assert!(
        next.get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn last_storage_drop_releases_lock_while_snapshot_metadata_remains() {
    use crate::data_dir::{DataDir, Holder, LockKind};
    let (temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            snapshot_idle: Duration::from_secs(60),
            ..Default::default()
        },
    )
    .unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    drop(storage);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(second) = DataDir::acquire(
                &temp.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            ) {
                drop(second);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("last storage client must stop owner and release lock");
    assert!(snapshot.get(EntityKind::Team, "absent").await.is_err());
}

#[tokio::test]
async fn first_fatal_writer_read_replies_unavailable_and_rolls_back() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    storage
        .transaction(owner(), store::Lane::Entities, |u| {
            u.create(team("damaged"))
        })
        .await
        .unwrap();
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute(
            "DELETE FROM entity_details WHERE project_id='p' AND family='team'",
            [],
        )
        .unwrap();
    let refused = Arc::new(AtomicBool::new(false));
    let seen = refused.clone();
    let result = storage
        .write(
            owner(),
            store::Lane::Entities,
            Box::new(move |u| {
                let result = u.get(EntityKind::Team, "damaged");
                seen.store(
                    matches!(&result, Err(e) if e.to_string().contains("storage_unavailable")),
                    Ordering::SeqCst,
                );
                result.map(|_| ())
            }),
        )
        .await;
    assert!(
        matches!(result, Err(ref e) if e.to_string().contains("storage_unavailable")),
        "{result:?}"
    );
    assert!(
        refused.load(Ordering::SeqCst),
        "the unit must expose the first fatal refusal before the callback handles it"
    );
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Writer
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn failed_savepoint_cleanup_with_active_transaction_refuses_native_list() {
    use orch_core::store::{ConfigEntry, UnitOfWork};
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    conn.for_migration()
        .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Savepoint {
                savepoint_name: "entity_task_move",
                operation: TransactionOperation::Release | TransactionOperation::Rollback,
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut unit = Unit::new(&tx, &caller, &storage.owner.shared);
    let mut task = orch_core::test_support::make_task();
    task.created_at = "2025-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    unit.create(Entity::Task(Box::new(task))).unwrap();
    unit.create(Entity::Config(ConfigEntry {
        key: "kept".into(),
        value: "v".into(),
    }))
    .unwrap();
    // Deliberately swallow the typed unwind only to inspect the defensive guards.
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        crate::sqlite::writer::contain::contain(&storage.failure_state(), || {
            let _ = unit.move_to_end(EntityKind::Task, "tsk_test1", Revision::ONE);
            Ok(())
        })
    }))
    .unwrap_err();
    assert!(unwind.is::<crate::sqlite::writer::contain::CleanupUnwind>());
    assert!(
        !tx.is_autocommit(),
        "exercise the active-transaction guard, not the leaf's autocommit guard"
    );
    assert!(storage.failure_state().transaction_must_abort().is_some());
    assert!(
        unit.list(&Filter::Config, &PageRequest::default()).is_err(),
        "page bridge must refuse a poisoned unit even with the transaction open"
    );
    drop(unit);
    tx.rollback().unwrap();
    drop(conn);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn fatal_schema_damage_at_snapshot_open_reports_the_first_refusal() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    // Corrupt only this synthetic live database after the factory opened it.
    // Changing the schema cookie forces the pool's next prepare to see damage.
    let corruptor = rusqlite::Connection::open(data.database_path()).unwrap();
    corruptor.execute_batch("PRAGMA writable_schema=ON; UPDATE sqlite_schema SET sql='invalid table definition' WHERE name='tasks'; PRAGMA schema_version=999").unwrap();
    drop(corruptor);
    let error = storage
        .read(owner())
        .await
        .err()
        .expect("damaged schema must refuse pinning");
    storage.close().await.unwrap();
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Reader
    );
    assert!(error.to_string().contains("storage_unavailable"), "{error}");
}

#[tokio::test(flavor = "current_thread")]
async fn fresh_fatal_observation_while_queued_refuses_snapshot_open() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let held = storage.read(owner()).await.unwrap();
    let mut opening = Box::pin(storage.read(owner()));
    assert!(futures::poll!(&mut opening).is_pending());
    storage
        .failure_state()
        .observe(FailureSource::Writer, &corrupt_error());
    drop(held);
    let result = opening.await;
    let refused = matches!(result, Err(ref e) if e.to_string().contains("storage_unavailable"));
    drop(result);
    let next = storage.read(owner()).await.unwrap();
    assert!(
        next.get(EntityKind::Config, "absent")
            .await
            .unwrap()
            .is_none()
    );
    storage.close().await.unwrap();
    assert!(
        refused,
        "the queued request must retain its pre-admission fatal baseline"
    );
}

async fn native_fatal_read_is_observed_before_pool_cleanup(bridge: bool) {
    use orch_core::store::ConfigEntry;
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let (entered, rolling_back) = oneshot::channel();
    let (release, blocked) = mpsc::sync_channel(1);
    let hook = Mutex::new(Some((entered, blocked)));
    let storage = SqliteStorage::open(
        data.clone(),
        StorageOptions {
            read_connections: 1,
            reader_setup: Some(Box::new(move |conn| {
                let (entered, blocked) = hook.lock().unwrap().take().unwrap();
                let mut entered = Some(entered);
                let mut blocked = Some(blocked);
                conn.rollback_hook(Some(move || {
                    if let Some(entered) = entered.take() {
                        let _ = entered.send(());
                    }
                    if let Some(blocked) = blocked.take() {
                        blocked.recv().unwrap();
                    }
                }))
                .unwrap();
            })),
            ..Default::default()
        },
    )
    .unwrap();
    storage
        .transaction(owner(), store::Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "damaged".into(),
                value: "v".into(),
            }))
        })
        .await
        .unwrap();
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute(
            "DELETE FROM entity_details WHERE project_id='p' AND family='config'",
            [],
        )
        .unwrap();
    let snapshot = storage.read(owner()).await.unwrap();
    let reading = tokio::spawn(async move {
        if bridge {
            snapshot
                .list(&Filter::Config, &PageRequest::default())
                .await
                .map(|_| ())
        } else {
            snapshot
                .get(EntityKind::Config, "damaged")
                .await
                .map(|_| ())
        }
    });
    // ReadPool classifies a returned error after transaction cleanup. Pause
    // that cleanup to prove the source observation already protects the writer.
    rolling_back.await.unwrap();
    let invoked = Arc::new(AtomicBool::new(false));
    let seen = invoked.clone();
    let writer = storage
        .write(
            owner(),
            store::Lane::Entities,
            Box::new(move |unit| {
                seen.store(true, Ordering::SeqCst);
                unit.create(team("during-reader-cleanup")).map(|_| ())
            }),
        )
        .await;
    release.send(()).unwrap();
    let read = reading.await.unwrap();
    storage.close().await.unwrap();
    let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let rows: i64 = conn
        .query_row("SELECT count(*) FROM teams", [], |row| row.get(0))
        .unwrap();
    assert!(
        matches!(writer, Err(ref e) if e.to_string().contains("storage_unavailable")),
        "{writer:?}"
    );
    assert!(!invoked.load(Ordering::SeqCst));
    assert_eq!(
        rows, 0,
        "no write may commit while a known fatal read is being cleaned up"
    );
    assert!(
        matches!(read, Err(ref e) if e.to_string().contains("storage_unavailable")),
        "{read:?}"
    );
}
#[tokio::test(flavor = "current_thread")]
async fn native_get_observes_fatal_damage_before_pool_cleanup() {
    native_fatal_read_is_observed_before_pool_cleanup(false).await;
}
#[tokio::test(flavor = "current_thread")]
async fn native_page_bridge_observes_fatal_damage_before_pool_cleanup() {
    native_fatal_read_is_observed_before_pool_cleanup(true).await;
}

// R140 / issue 127: pool cleanup must not be the first observer of an actual
// SQLITE_CORRUPT returned by either native ReadView dispatch path.
async fn native_real_corruption_is_observed_before_pool_cleanup(bridge: bool) {
    use super::super::{FatalCause, Role};
    use std::io::{Seek, SeekFrom, Write};

    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let seed = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    seed.transaction(owner(), store::Lane::Entities, |unit| {
        unit.create(Entity::Config(store::ConfigEntry {
            key: "damaged".into(),
            value: "v".into(),
        }))
    })
    .await
    .unwrap();
    seed.close().await.unwrap();

    // All adapter connections are closed before changing this private fixture.
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    let root: i64 = conn
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='project_config'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let size: i64 = conn
        .query_row("PRAGMA page_size", [], |r| r.get(0))
        .unwrap();
    drop(conn);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(data.database_path())
        .unwrap();
    file.seek(SeekFrom::Start(((root - 1) * size) as u64))
        .unwrap();
    file.write_all(&[0xff]).unwrap(); // Invalid b-tree page type.
    file.sync_all().unwrap();
    drop(file);

    let (entered, rolling_back) = oneshot::channel();
    let (release, blocked) = mpsc::sync_channel(1);
    let hook = Mutex::new(Some((entered, blocked)));
    let storage = SqliteStorage::open(
        data,
        StorageOptions {
            read_connections: 1,
            reader_setup: Some(Box::new(move |conn| {
                let (entered, blocked) = hook.lock().unwrap().take().unwrap();
                let mut gate = Some((entered, blocked));
                conn.rollback_hook(Some(move || {
                    if let Some((entered, blocked)) = gate.take() {
                        let _ = entered.send(());
                        // Disconnect on test unwind releases the hook too. The bound
                        // only prevents a broken harness from hanging the test suite.
                        let _ = blocked.recv_timeout(Duration::from_secs(10));
                    }
                }))
                .unwrap();
            })),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    // Declare after storage so unwinding disconnects the gate before dropping
    // the storage owner, whose shutdown joins the reader thread.
    let release = release;
    let snapshot = storage.read(owner()).await.unwrap();
    let reading = tokio::spawn(async move {
        if bridge {
            snapshot
                .list(&Filter::Config, &PageRequest::default())
                .await
                .map(|_| ())
        } else {
            snapshot
                .get(EntityKind::Config, "damaged")
                .await
                .map(|_| ())
        }
    });
    let cleanup = tokio::time::timeout(Duration::from_secs(5), rolling_back).await;
    // Capture now; ReadPool will observe the same error after rollback. Checking
    // only after releasing this gate would let M7a (ReadView observe off) survive.
    let before_cleanup = storage.failure_state().failure();
    let reply_pending = !reading.is_finished();
    let _ = release.send(());
    let read = reading.await.unwrap();
    storage.close().await.unwrap();

    cleanup.expect("reader must reach rollback").unwrap();
    assert!(reply_pending, "the reply must still await pool cleanup");
    let failure = before_cleanup.expect("ReadView must observe before pool cleanup");
    assert_eq!(failure.source, FailureSource::Reader);
    assert_eq!(
        failure.causes,
        [(Role::Operation, FatalCause::SqliteCorrupt)]
    );
    assert!(
        matches!(read, Err(ref e) if e.to_string().contains("storage_unavailable")),
        "{read:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn native_get_observes_real_corruption_before_pool_cleanup() {
    native_real_corruption_is_observed_before_pool_cleanup(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_page_bridge_observes_real_corruption_before_pool_cleanup() {
    native_real_corruption_is_observed_before_pool_cleanup(true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_known_commit_keeps_its_receipt_when_a_later_connection_latches() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let (entered, running) = oneshot::channel();
    let (release, blocked) = mpsc::sync_channel(1);
    let mut writing = Box::pin(storage.write(
        owner(),
        store::Lane::Entities,
        Box::new(move |unit| {
            unit.create(team("committed"))?;
            let _ = entered.send(());
            blocked.recv().unwrap();
            Ok(())
        }),
    ));
    assert!(futures::poll!(&mut writing).is_pending());
    running.await.unwrap();
    release.send(()).unwrap();
    let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let rows: i64 = conn
            .query_row("SELECT count(*) FROM teams", [], |row| row.get(0))
            .unwrap();
        if rows == 1 {
            break;
        }
        assert!(Instant::now() < deadline, "writer did not commit");
        std::thread::sleep(Duration::from_millis(1));
    }
    // The write future has not been polled since admission. A separate
    // connection fails after the committed row is externally visible.
    storage
        .failure_state()
        .observe(FailureSource::Checkpoint, &corrupt_error());
    let outcome = writing.await;
    let later = storage
        .write(owner(), store::Lane::Entities, Box::new(|_| Ok(())))
        .await;
    storage.close().await.unwrap();
    assert!(
        outcome.is_ok(),
        "known commit must retain its successful receipt: {outcome:?}"
    );
    assert!(matches!(later, Err(ref e) if e.to_string().contains("storage_unavailable")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_snapshot_fanout_waits_for_the_production_capacity() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    storage
        .transaction(owner(), store::Lane::Entities, |unit| {
            for i in 0..200 {
                unit.create(team(&format!("t{i:03}")))?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let mut failures = Vec::new();
    for round in 0..5 {
        let snapshot: Arc<dyn ReadSnapshot> = Arc::from(storage.read(owner()).await.unwrap());
        let calls = (0..40).map(|_| {
            let snapshot = snapshot.clone();
            tokio::spawn(
                async move { snapshot.list(&Filter::Teams, &PageRequest::default()).await },
            )
        });
        for result in futures::future::join_all(calls).await {
            match result.unwrap() {
                Ok(page) => assert_eq!(page.items.len(), 100),
                Err(error) => failures.push((round, error.to_string())),
            }
        }
    }
    storage.close().await.unwrap();
    assert!(
        failures.is_empty(),
        "public snapshot calls were refused: {failures:?}"
    );
}

#[tokio::test]
async fn logical_refusal_after_fresh_fatal_retires_the_snapshot() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let state = storage.failure_state();
    let before = state.fatal_observations();
    let error = snapshot
        .call::<()>(move |_| {
            // Preserve a real structured observation before the logical Store error.
            state.observe(FailureSource::Checkpoint, &corrupt_error());
            Err(SqliteError::Store(StoreError::InvalidCursor))
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("storage_unavailable"), "{error}");
    assert!(storage.failure_state().fatal_observations() > before);
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Checkpoint
    );
    // #494: the failing call is answered from `retired_reply`, before the worker
    // drops the command receiver. Until it does, the next call is still admitted
    // and is answered as a fresh-fatal sibling, `storage_unavailable`. Wait for
    // the receiver itself to go: a witness job that never runs is dropped either
    // with the receiver (queued) or with the refusal (already disconnected).
    let ran = Arc::new(AtomicBool::new(false));
    let (gone, disconnected) = mpsc::channel();
    let signal = DropSignal(gone);
    let seen = ran.clone();
    let witness: ReadJob = Box::new(move |_, _| {
        let _signal = signal;
        seen.store(true, Ordering::SeqCst);
        Ok(())
    });
    match snapshot.commands.try_send(witness) {
        Ok(()) => {}
        Err(mpsc::TrySendError::Disconnected(witness)) => drop(witness),
        Err(mpsc::TrySendError::Full(_)) => panic!("one witness cannot fill the queue"),
    }
    disconnected
        .recv_timeout(Duration::from_secs(10))
        .expect("the retired view never dropped its command receiver");
    assert!(
        !ran.load(Ordering::SeqCst),
        "a retired view must not run a job queued after its refusal"
    );
    let later = snapshot.call(|_| Ok(())).await.unwrap_err();
    assert!(later.to_string().contains("snapshot_expired"), "{later}");
    storage.close().await.unwrap();
}

/// Reports, by being dropped, that the job holding it was dropped or finished.
struct DropSignal(mpsc::Sender<()>);
impl Drop for DropSignal {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn stopped_snapshot_is_refused_after_waiting_for_a_permit() {
    use std::sync::atomic::AtomicUsize;
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let held = snapshot
        .capacity
        .clone()
        .acquire_many_owned(SNAPSHOT_CALL_CAPACITY as u32)
        .await
        .unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let seen = ran.clone();
    let mut call = Box::pin(snapshot.call(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }));
    std::future::poll_fn(|cx| {
        assert!(
            call.as_mut().poll(cx).is_pending(),
            "must wait for capacity"
        );
        std::task::Poll::Ready(())
    })
    .await;
    storage.owner.shared.stop();
    drop(held);
    let error = call.await.unwrap_err();
    assert!(
        error.to_string().contains("SQLite writer is closed"),
        "must refuse before enqueue: {error}"
    );
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn expiry_inside_pool_refuses_before_the_schema_pin() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::atomic::AtomicUsize;
    let (_temp, data) = crate::sqlite::test_data();
    let pins = Arc::new(AtomicUsize::new(0));
    let seen = pins.clone();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            // Advance only the final pin-time check. The queued open remains live.
            pin_now: Some(Arc::new(|| Instant::now() + Duration::from_secs(7200))),
            reader_setup: Some(Box::new(move |connection| {
                let seen = seen.clone();
                connection
                    .authorizer(Some(move |ctx: AuthContext<'_>| {
                        if matches!(ctx.action, AuthAction::Read { .. }) {
                            seen.fetch_add(1, Ordering::SeqCst);
                        }
                        Authorization::Allow
                    }))
                    .unwrap();
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let (_commands, receiver) = mpsc::sync_channel(SNAPSHOT_CALL_CAPACITY);
    let (ready, answer) = oneshot::channel();
    storage
        .owner
        .reads
        .try_send(OpenRead {
            expired: Arc::new(AtomicBool::new(false)),
            caller: owner(),
            deadline: Instant::now() + Duration::from_secs(3600),
            commands: receiver,
            ready,
            retired: oneshot::channel().0,
        })
        .unwrap_or_else(|_| panic!("live admission"));
    assert!(matches!(
        answer.await.unwrap(),
        Err(SqliteError::Overloaded)
    ));
    assert_eq!(
        pins.load(Ordering::SeqCst),
        0,
        "expired view must never pin"
    );
    storage.close().await.unwrap();
}

// #408: observe the actual normal-port defaults before substituting a fixed
// already-expired deadline. No sleep, larger budget or alternate executor.
#[tokio::test]
async fn normal_write_preserves_each_lane_budget_and_withdraws_before_invoking_work() {
    use std::sync::atomic::AtomicUsize;
    let (_temp, data) = crate::sqlite::test_data();
    let budgets = Arc::new(Mutex::new(Vec::new()));
    let seen = budgets.clone();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            write_admission: Some(Arc::new(move |now, deadline| {
                seen.lock()
                    .unwrap()
                    .push(deadline.expect("normal writes are bounded") - now);
                Some(now - Duration::from_secs(1))
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    for lane in [
        store::Lane::Claims,
        store::Lane::Entities,
        store::Lane::Events,
        store::Lane::Maintenance,
    ] {
        let seen = calls.clone();
        let error = storage
            .write(
                owner(),
                lane,
                Box::new(move |u| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    u.create(team("expired")).map(|_| ())
                }),
            )
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("overloaded"),
            "{lane:?}: {error}"
        );
    }
    assert_eq!(
        *budgets.lock().unwrap(),
        [
            Duration::from_millis(50),
            Duration::from_millis(200),
            Duration::from_secs(1),
            Duration::from_secs(5)
        ]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn normal_write_without_incidental_fixture_expiry_commits_callback_once() {
    use std::sync::atomic::AtomicUsize;
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    storage
        .write(
            owner(),
            store::Lane::Entities,
            Box::new(move |u| {
                seen.fetch_add(1, Ordering::SeqCst);
                u.create(team("once")).map(|_| ())
            }),
        )
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    storage.close().await.unwrap();
    let reopened = SqliteStorage::open(data, without_admission_expiry()).unwrap();
    let snapshot = reopened.read(owner()).await.unwrap();
    assert_eq!(
        snapshot
            .get(EntityKind::Team, "once")
            .await
            .unwrap()
            .unwrap()
            .revision,
        Revision::ONE
    );
    drop(snapshot);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn unbounded_fixture_read_pins_despite_an_expired_queue_deadline_and_pin_clock() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            pin_now: Some(Arc::new(|| Instant::now() + Duration::from_secs(3600))),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    let (_commands, receiver) = mpsc::sync_channel(SNAPSHOT_CALL_CAPACITY);
    let (ready, answer) = oneshot::channel();
    storage
        .owner
        .reads
        .try_send(OpenRead {
            expired: Arc::new(AtomicBool::new(false)),
            caller: owner(),
            deadline: Instant::now() - Duration::from_secs(1),
            commands: receiver,
            ready,
            retired: oneshot::channel().0,
        })
        .unwrap_or_else(|_| panic!("admit fixture read"));
    answer.await.unwrap().unwrap();
    // Exercise the normal Storage::read caller path too, not just OpenRead.
    let snapshot = storage.read(owner()).await.unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    drop((_commands, snapshot));
    storage.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn fixture_read_waits_for_the_real_pin_after_the_normal_caller_timer_would_expire() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let (_temp, data) = crate::sqlite::test_data();
    let (started, pinning) = oneshot::channel();
    let started = Arc::new(Mutex::new(Some(started)));
    let (release, released) = mpsc::sync_channel(1);
    let released = Arc::new(Mutex::new(released));
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            reader_setup: Some(Box::new(move |connection| {
                let started = started.clone();
                let released = released.clone();
                connection
                    .authorizer(Some(move |ctx: AuthContext<'_>| {
                        if matches!(ctx.action, AuthAction::Read { .. })
                            && let Some(started) = started.lock().unwrap().take()
                        {
                            let _ = started.send(());
                            // Liveness bound only. The test releases this real pin explicitly.
                            let _ = released
                                .lock()
                                .unwrap()
                                .recv_timeout(Duration::from_secs(10));
                        }
                        Authorization::Allow
                    }))
                    .unwrap();
            })),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    let mut opening = Box::pin(storage.read(owner()));
    assert!(futures::poll!(opening.as_mut()).is_pending());
    pinning.await.unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(
        futures::poll!(opening.as_mut()).is_pending(),
        "fixture admission must await its original pin, not the production timer"
    );
    release.send(()).unwrap();
    let snapshot = opening.await.unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    drop(snapshot);
    storage.close().await.unwrap();
}

// Grow the pinned backlog through the production writer, including its BEGIN
// and COMMIT admission. Ordinary writes must reach R127's >256 MiB threshold.
pub(super) fn r127_pressure_backlog(storage: &SqliteStorage) {
    storage
        .owner
        .writer
        .submit(super::super::writer::Lane::Entities, None, |tx| {
            tx.execute_batch("CREATE TABLE r127_pressure(value BLOB) STRICT")?;
            Ok(())
        })
        .unwrap()
        .wait()
        .unwrap();
    for _ in 0..258 {
        storage
            .owner
            .writer
            .submit(super::super::writer::Lane::Entities, None, |tx| {
                tx.execute("INSERT INTO r127_pressure VALUES(zeroblob(1048576))", [])?;
                Ok(())
            })
            .unwrap()
            .wait()
            .unwrap();
    }
}

#[tokio::test]
async fn active_checkpoint_expiry_interrupts_owned_sql_and_expires_that_same_snapshot() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let (entered, running) = oneshot::channel();
    let entered = Arc::new(Mutex::new(Some(entered)));
    let armed = Arc::new(AtomicBool::new(false));
    let signal = armed.clone();
    let storage = SqliteStorage::open(
        data.clone(),
        StorageOptions {
            reader_progress: Some(Box::new(move || {
                if signal.load(Ordering::SeqCst)
                    && let Some(entered) = entered.lock().unwrap().take()
                {
                    let _ = entered.send(());
                }
                false
            })),
            read_connections: 1,
            snapshot_idle: Duration::from_secs(60),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    let snapshot = worker_snapshot(&storage).await;
    let work = snapshot.call(move |view| {
        // The hook is armed only for SQL on this already selecting transaction.
        armed.store(true, Ordering::SeqCst);
        let result = view.tx.query_row("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<1000000000) SELECT sum(x) FROM n", [], |r| r.get::<_, i64>(0));
        result.map_err(SqliteError::from)
    });
    tokio::pin!(work);
    // Poll the public call concurrently with maintenance; receiving the hook
    // signal proves the query is running inside that original snapshot.
    let maintenance = async {
        running.await.unwrap();
        r127_pressure_backlog(&storage);
        storage
            .owner
            .shared
            .active_reads
            .age_for_test(Duration::from_secs(31));
        let observation = storage.checkpoint().await.unwrap();
        assert!(observation.backlog_bytes > 256 * 1024 * 1024);
        assert_eq!(observation.interrupted, 1);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(&mut work, maintenance)
    })
    .await
    .expect("R127 interruption must terminate the actual SQL");
    assert!(result.unwrap_err().to_string().contains("snapshot_expired"));
    assert!(
        snapshot
            .get(EntityKind::Team, "absent")
            .await
            .unwrap_err()
            .to_string()
            .contains("snapshot_expired")
    );
    let next = storage.read(owner()).await.unwrap();
    assert!(
        next.get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    assert!(storage.failure_state().failure().is_none());
    assert_eq!(storage.checkpoint().await.unwrap().backlog_bytes, 0);
    drop(next);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_idle_owned_snapshot_expires_and_releases_backlog_before_its_idle_timeout() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(
        data.clone(),
        StorageOptions {
            read_connections: 1,
            snapshot_idle: Duration::from_secs(60),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    let snapshot = worker_snapshot(&storage).await;
    assert!(
        snapshot
            .get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    r127_pressure_backlog(&storage);
    storage
        .owner
        .shared
        .active_reads
        .age_for_test(Duration::from_secs(31));
    let observation = storage.checkpoint().await.unwrap();
    assert_eq!(observation.interrupted, 1);
    assert!(observation.backlog_bytes > 256 * 1024 * 1024);
    assert!(
        snapshot
            .get(EntityKind::Team, "absent")
            .await
            .unwrap_err()
            .to_string()
            .contains("snapshot_expired")
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if storage.checkpoint().await.unwrap().backlog_bytes == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("R127 must release the idle selecting view without its 60s idle timeout");
    assert!(storage.failure_state().failure().is_none());
    let next = storage.read(owner()).await.unwrap();
    assert!(
        next.get(EntityKind::Team, "absent")
            .await
            .unwrap()
            .is_none()
    );
    drop(next);
    drop(snapshot);
    storage.close().await.unwrap();
}

#[path = "operational_guard_tests.rs"]
mod operational_guard_tests;

async fn create_count_task(storage: &SqliteStorage, caller: Caller, id: &'static str) {
    storage
        .transaction(caller, store::Lane::Entities, move |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = id.into();
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn task_count_is_project_local_and_pinned_at_snapshot_open() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), without_admission_expiry()).unwrap();
    let other = Caller {
        project: "other".into(),
        ..owner()
    };
    create_count_task(&storage, owner(), "shared").await;
    create_count_task(&storage, other.clone(), "shared").await;
    create_count_task(&storage, other.clone(), "other-only").await;

    let snapshot = storage.snapshot(owner()).await.unwrap();
    create_count_task(&storage, owner(), "late").await;
    assert_eq!(snapshot.task_count().await.unwrap(), 1);
    drop(snapshot);
    let current = storage.snapshot(owner()).await.unwrap();
    assert_eq!(current.task_count().await.unwrap(), 2);
    drop(current);

    let other_snapshot = storage.snapshot(other).await.unwrap();
    assert_eq!(other_snapshot.task_count().await.unwrap(), 2);
    drop(other_snapshot);
    let empty = Caller {
        project: "empty".into(),
        ..owner()
    };
    assert_eq!(
        storage
            .snapshot(empty)
            .await
            .unwrap()
            .task_count()
            .await
            .unwrap(),
        0
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn task_count_uses_the_project_import_marker_from_its_pinned_snapshot() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    create_count_task(&storage, owner(), "task").await;

    let before_import = storage.snapshot(owner()).await.unwrap();
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    fixture
        .execute(
            "INSERT INTO daemon_config VALUES (?1, ?2, 1)",
            ["import:p", r#"{"status":"unfinished"}"#],
        )
        .unwrap();

    assert_eq!(before_import.task_count().await.unwrap(), 1);
    drop(before_import);

    let task_read = storage.snapshot(owner()).await.unwrap();
    let refusal = task_read
        .get(EntityKind::Task, "task")
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(
        refusal,
        backend("SQLite storage operation failed").to_string()
    );
    drop(task_read);

    let marked = storage.snapshot(owner()).await.unwrap();
    assert_eq!(marked.task_count().await.unwrap_err().to_string(), refusal);
    drop(marked);

    let clean = Caller {
        project: "other".into(),
        ..owner()
    };
    let clean_snapshot = storage.snapshot(clean).await.unwrap();
    assert_eq!(clean_snapshot.task_count().await.unwrap(), 0);
    drop(clean_snapshot);

    let marked = storage.snapshot(owner()).await.unwrap();
    fixture
        .execute("DELETE FROM daemon_config WHERE key = ?1", ["import:p"])
        .unwrap();
    assert_eq!(marked.task_count().await.unwrap_err().to_string(), refusal);
    drop(marked);

    let completed = storage.snapshot(owner()).await.unwrap();
    assert_eq!(completed.task_count().await.unwrap(), 1);
    assert!(storage.admits_writes());
    drop(completed);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn task_count_does_not_hydrate_damaged_details() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    create_count_task(&storage, owner(), "damaged").await;
    create_count_task(&storage, owner(), "healthy").await;
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    assert_eq!(
        fixture
            .execute(
                "DELETE FROM task_details WHERE project_id = ? AND task_id = ?",
                ["p", "damaged"]
            )
            .unwrap(),
        1
    );
    drop(fixture);

    let snapshot = storage.snapshot(owner()).await.unwrap();
    assert_eq!(snapshot.task_count().await.unwrap(), 2);
    assert!(storage.failure_state().failure().is_none());

    // The same snapshot proves that its detail is actually damaged.
    assert_eq!(
        snapshot
            .get(EntityKind::Task, "damaged")
            .await
            .unwrap_err()
            .to_string(),
        backend("storage_unavailable").to_string()
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn task_count_sql_failure_returns_a_bounded_error_without_latching() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    fixture
        .execute_batch("ALTER TABLE tasks RENAME TO fixture_tasks")
        .unwrap();

    let snapshot = storage.snapshot(owner()).await.unwrap();
    assert_eq!(
        snapshot.task_count().await.unwrap_err().to_string(),
        backend("SQLite storage operation failed").to_string()
    );
    assert!(storage.admits_writes());
    fixture
        .execute_batch("ALTER TABLE fixture_tasks RENAME TO tasks")
        .unwrap();
    drop(fixture);
    assert_eq!(
        storage
            .snapshot(owner())
            .await
            .unwrap()
            .task_count()
            .await
            .unwrap(),
        0
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn task_count_detected_corruption_latches_the_writer() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let seed = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    create_count_task(&seed, owner(), "task").await;
    seed.close().await.unwrap();

    // Damage only the Task b-trees of the closed fixture. Snapshot pinning
    // reads sqlite_schema, and the aggregate then encounters real corruption
    // regardless of which Task index the planner selects.
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    let roots = fixture
        .prepare("SELECT name FROM sqlite_schema WHERE tbl_name = 'tasks'")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    drop(fixture);
    assert!(roots.iter().any(|name| name == "tasks"));
    for name in roots {
        crate::sqlite::corrupt_root_page(&data, &name);
    }

    let storage = SqliteStorage::open(data, without_admission_expiry()).unwrap();
    let snapshot = storage.snapshot(owner()).await.unwrap();
    assert!(storage.admits_writes());
    assert_eq!(
        snapshot.task_count().await.unwrap_err().to_string(),
        backend("storage_unavailable").to_string()
    );
    let failure = storage.failure_state().failure().unwrap();
    assert_eq!(failure.source, FailureSource::Reader);
    assert_eq!(
        failure.causes,
        vec![(
            super::super::Role::Operation,
            super::super::FatalCause::SqliteCorrupt
        )]
    );
    assert!(!storage.admits_writes());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn database_facts_match_an_independent_connection_and_stay_pinned() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    let version: u32 = fixture
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    let mode: String = fixture
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    let expected = DatabaseFacts {
        schema_version: version,
        journal_mode: mode.clone(),
    };

    let pinned = storage.snapshot(owner()).await.unwrap();
    assert_eq!(pinned.database_facts().await.unwrap(), expected);
    // Another number than the binary's shows that the persisted one is read.
    let later = version + 1;
    fixture.pragma_update(None, "user_version", later).unwrap();
    assert_eq!(pinned.database_facts().await.unwrap(), expected);
    drop(pinned);

    let current = storage.snapshot(owner()).await.unwrap();
    assert_eq!(
        current.database_facts().await.unwrap(),
        DatabaseFacts {
            schema_version: later,
            journal_mode: mode,
        }
    );
    drop(current);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn database_facts_only_query_pragmas_and_bound_each_failure() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    for denied in ["user_version", "journal_mode"] {
        let (_temp, data) = crate::sqlite::test_data();
        let deny = Arc::new(AtomicBool::new(false));
        let denying = deny.clone();
        let actions = Arc::new(Mutex::new(Vec::new()));
        let seen = actions.clone();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                read_connections: 1,
                reader_setup: Some(Box::new(move |connection| {
                    let denying = denying.clone();
                    let seen = seen.clone();
                    connection
                        .authorizer(Some(move |ctx: AuthContext<'_>| {
                            seen.lock().unwrap().push(format!("{:?}", ctx.action));
                            match ctx.action {
                                AuthAction::Pragma { pragma_name, .. }
                                    if pragma_name == denied && denying.load(Ordering::SeqCst) =>
                                {
                                    Authorization::Deny
                                }
                                _ => Authorization::Allow,
                            }
                        }))
                        .unwrap();
                })),
                ..without_admission_expiry()
            },
        )
        .unwrap();

        let snapshot = storage.snapshot(owner()).await.unwrap();
        actions.lock().unwrap().clear();
        snapshot.database_facts().await.unwrap();
        // Two queries without a value: no setter, write or other statement.
        // Copy first, so that a failed assertion cannot poison the hook's lock.
        let observed = actions.lock().unwrap().clone();
        assert_eq!(
            observed,
            ["user_version", "journal_mode"].map(|pragma_name| format!(
                "{:?}",
                AuthAction::Pragma {
                    pragma_name,
                    pragma_value: None
                }
            ))
        );

        deny.store(true, Ordering::SeqCst);
        assert_eq!(
            snapshot.database_facts().await.unwrap_err().to_string(),
            backend("SQLite storage operation failed").to_string(),
            "denied {denied}"
        );
        assert!(storage.failure_state().failure().is_none());
        assert!(storage.admits_writes());
        drop(snapshot);
        // The failed connection is retired and its replacement answers.
        let next = storage.snapshot(owner()).await.unwrap();
        next.database_facts().await.unwrap();
        drop(next);
        storage.close().await.unwrap();
    }
}

/// The status an independent connection leads one to expect of a `Normal` writer.
fn expected_status(fixture: &rusqlite::Connection, tasks: u64) -> DatabaseStatus {
    DatabaseStatus {
        tasks,
        schema_version: fixture
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap(),
        journal_mode: fixture
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap(),
        writer_sync: Synchronous::Normal,
    }
}

#[tokio::test]
async fn database_status_reports_the_writers_mode_while_the_reader_uses_the_opposite_one() {
    for (mode, writer, reader) in [
        (Synchronous::Normal, 1_i64, 2_i64),
        (Synchronous::Full, 2, 1),
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let (send, mut observed) = oneshot::channel();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                synchronous: mode,
                read_connections: 1,
                writer_setup: Some(Box::new(move |conn| {
                    let value = conn
                        .query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))
                        .unwrap();
                    send.send(value).unwrap();
                })),
                reader_setup: Some(Box::new(move |conn| {
                    conn.pragma_update(None, "synchronous", reader).unwrap();
                })),
                ..without_admission_expiry()
            },
        )
        .unwrap();
        assert_eq!(observed.try_recv().unwrap(), writer, "writer {mode:?}");

        let status = storage.database_status(owner()).await.unwrap();

        assert_eq!(status.writer_sync, mode);
        // The only reader, which served the status, holds the other mode.
        let snapshot = storage.snapshot(owner()).await.unwrap();
        let held = snapshot
            .call(|v| {
                Ok(v.tx.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?)
            })
            .await
            .unwrap();
        assert_eq!(held, reader, "reader beside {mode:?}");
        drop(snapshot);
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn database_status_reads_the_pinned_snapshot_and_not_the_present() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    create_count_task(&storage, owner(), "first").await;
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    let old = expected_status(&fixture, 1);

    let pinned = storage.snapshot(owner()).await.unwrap();
    create_count_task(&storage, owner(), "late").await;
    // Another number than the binary's shows that the persisted one is read.
    let later = old.schema_version + 1;
    fixture.pragma_update(None, "user_version", later).unwrap();

    assert_eq!(
        status::read(&pinned, Synchronous::Normal).await.unwrap(),
        old
    );
    drop(pinned);
    assert_eq!(
        storage.database_status(owner()).await.unwrap(),
        expected_status(&fixture, 2)
    );
    assert_eq!(expected_status(&fixture, 2).schema_version, later);

    // A project with no task is a zero that was counted, beside the same facts.
    let empty = Caller {
        project: "empty".into(),
        ..owner()
    };
    assert_eq!(
        storage.database_status(empty).await.unwrap(),
        expected_status(&fixture, 0)
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn database_status_refuses_a_worker_or_task_before_a_snapshot_opens() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), without_admission_expiry()).unwrap();
    storage.close().await.unwrap();

    for principal in [
        Principal::Worker {
            identity: "worker".into(),
        },
        Principal::Task {
            identity: "task".into(),
            task: "tsk_a".into(),
            run: "run_a".into(),
            lineage: "lineage".into(),
            epoch: 1,
        },
    ] {
        let caller = Caller {
            principal,
            ..owner()
        };
        let error = storage.database_status(caller).await.unwrap_err();
        assert!(matches!(error, StoreError::Unrepresentable), "{error}");
    }
    // The owner reaches admission and finds the storage closed, so each refusal
    // above came before it.
    assert_eq!(
        storage
            .database_status(owner())
            .await
            .unwrap_err()
            .to_string(),
        backend("SQLite writer is closed").to_string()
    );
}

#[tokio::test]
async fn database_status_of_an_unfinished_import_is_an_error_and_not_partial_facts() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    create_count_task(&storage, owner(), "task").await;
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    fixture
        .execute(
            "INSERT INTO daemon_config VALUES (?1, ?2, 1)",
            ["import:p", r#"{"status":"unfinished"}"#],
        )
        .unwrap();

    assert_eq!(
        storage
            .database_status(owner())
            .await
            .unwrap_err()
            .to_string(),
        backend("SQLite storage operation failed").to_string()
    );
    assert!(storage.failure_state().failure().is_none());
    assert!(storage.admits_writes());
    // The marker is the project's, not the database's.
    let other = Caller {
        project: "other".into(),
        ..owner()
    };
    assert_eq!(storage.database_status(other).await.unwrap().tasks, 0);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn database_status_counts_a_task_with_damaged_details_and_a_read_still_detects_it() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    create_count_task(&storage, owner(), "damaged").await;
    create_count_task(&storage, owner(), "healthy").await;
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    assert_eq!(
        fixture
            .execute(
                "DELETE FROM task_details WHERE project_id = ? AND task_id = ?",
                ["p", "damaged"]
            )
            .unwrap(),
        1
    );
    drop(fixture);

    // The count reads no detail, so it neither finds the damage nor latches.
    assert_eq!(storage.database_status(owner()).await.unwrap().tasks, 2);
    assert!(storage.failure_state().failure().is_none());
    assert!(storage.admits_writes());

    let snapshot = storage.snapshot(owner()).await.unwrap();
    assert_eq!(
        snapshot
            .get(EntityKind::Task, "damaged")
            .await
            .unwrap_err()
            .to_string(),
        backend("storage_unavailable").to_string()
    );
    drop(snapshot);
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Reader
    );
    assert!(!storage.admits_writes());
    // A latch set before it does not refuse the status (issue 389).
    assert_eq!(storage.database_status(owner()).await.unwrap().tasks, 2);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn database_status_bounds_each_refused_probe_and_returns_no_part_of_the_status() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    for denied in ["tasks", "user_version", "journal_mode"] {
        let (_temp, data) = crate::sqlite::test_data();
        let deny = Arc::new(AtomicBool::new(true));
        let denying = deny.clone();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                read_connections: 1,
                reader_setup: Some(Box::new(move |connection| {
                    let denying = denying.clone();
                    connection
                        .authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
                            AuthAction::Read {
                                table_name: name, ..
                            }
                            | AuthAction::Pragma {
                                pragma_name: name, ..
                            } if name == denied && denying.load(Ordering::SeqCst) => {
                                Authorization::Deny
                            }
                            _ => Authorization::Allow,
                        }))
                        .unwrap();
                })),
                ..without_admission_expiry()
            },
        )
        .unwrap();

        assert_eq!(
            storage
                .database_status(owner())
                .await
                .unwrap_err()
                .to_string(),
            backend("SQLite storage operation failed").to_string(),
            "denied {denied}"
        );
        assert!(storage.failure_state().failure().is_none());
        assert!(storage.admits_writes());

        // The same probes answer once they are allowed.
        deny.store(false, Ordering::SeqCst);
        assert_eq!(storage.database_status(owner()).await.unwrap().tasks, 0);
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn database_status_that_detects_corruption_latches_the_writer() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let seed = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    create_count_task(&seed, owner(), "task").await;
    seed.close().await.unwrap();

    // As for the aggregate's own control: damage every Task b-tree of the
    // closed fixture, so that any index the planner selects is corrupt.
    let fixture = rusqlite::Connection::open(data.database_path()).unwrap();
    let roots = fixture
        .prepare("SELECT name FROM sqlite_schema WHERE tbl_name = 'tasks'")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    drop(fixture);
    assert!(roots.iter().any(|name| name == "tasks"));
    for name in roots {
        crate::sqlite::corrupt_root_page(&data, &name);
    }

    let storage = SqliteStorage::open(data, without_admission_expiry()).unwrap();
    assert!(storage.admits_writes());
    assert_eq!(
        storage
            .database_status(owner())
            .await
            .unwrap_err()
            .to_string(),
        backend("storage_unavailable").to_string()
    );
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Reader
    );
    assert!(!storage.admits_writes());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn writer_ended_by_observes_passively_before_and_after_end_with_admission_open() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), without_admission_expiry())
        .expect("open invented storage");

    // Before writer end: passive observation times out and leaves admission open.
    assert!(
        !storage
            .writer_ended_by(Instant::now() + Duration::from_millis(40))
            .await,
        "running writer has not ended"
    );
    storage
        .transaction(owner(), orch_core::store::Lane::Entities, |u| {
            u.create(team("after-passive-observe"))
        })
        .await
        .expect("passive writer_ended_by must leave write admission open");

    // Subscribe before ending writes, then end writer and verify immediate wakeup.
    let mut passive = std::pin::pin!(storage.writer_ended_by(Instant::now() + TEST_WAIT));
    assert!(futures::poll!(passive.as_mut()).is_pending());
    assert!(
        storage
            .end_writer_by(Instant::now(), Instant::now() + TEST_WAIT)
            .await
            .is_some(),
        "writer ends cleanly"
    );
    assert!(
        tokio::time::timeout(TEST_WAIT, passive)
            .await
            .expect("passive observer wakes before watchdog"),
        "passive observer sees WriterEnded"
    );

    // After writer end: passive observation returns true immediately.
    assert!(
        storage
            .writer_ended_by(Instant::now() + Duration::from_millis(40))
            .await,
        "already-ended writer answers true"
    );
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn owned_close_reports_lost_task_as_failed_before_and_at_bound() {
    let (tx, rx) = tokio::sync::watch::channel(None);
    drop(tx);
    let mut handle = OwnedClose::from_receiver_for_test(rx);
    let expected = CloseState::Failed(LOST_CLOSE_TASK.to_owned());
    assert_eq!(
        handle
            .wait_by(Instant::now() + Duration::from_secs(5))
            .await,
        expected
    );
    assert_eq!(
        handle
            .wait_by(Instant::now() - Duration::from_millis(10))
            .await,
        expected
    );
    assert_eq!(handle.wait().await, Err(LOST_CLOSE_TASK.to_owned()));
}

#[tokio::test]
async fn owned_close_retains_worker_panic_across_dropped_waits_and_repeated_joins() {
    let (temp, data) = crate::sqlite::test_data();
    let path = temp.path().join("data");
    crate::sqlite::test_support::hook_next_storage_close(&path, true, |_| {})
        .expect("install worker fault hook");
    let storage = SqliteStorage::open(Arc::new(data), without_admission_expiry())
        .expect("open invented storage");

    // Start the single owned close and drop the first waiter immediately.
    let dropped = storage.owned_close();
    drop(dropped);

    let mut second = storage.owned_close();
    let first_outcome = second.wait_by(Instant::now() + TEST_WAIT).await;
    assert!(
        matches!(&first_outcome, CloseState::Failed(msg) if msg.contains("SQLite worker panicked")),
        "expected worker panic failure, got {first_outcome:?}"
    );

    // Even at an already-expired bound, a repeated join returns Failed and never Done or Pending.
    let mut third = storage.owned_close();
    assert_eq!(
        third
            .wait_by(Instant::now() - Duration::from_millis(10))
            .await,
        first_outcome
    );
    assert!(
        !storage.close_by(Instant::now() + TEST_WAIT).await,
        "close_by after ordered stop failure must stay false"
    );
}
