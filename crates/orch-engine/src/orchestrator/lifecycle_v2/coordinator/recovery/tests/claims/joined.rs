//! Restart over the same store with committed process stops pending.
mod manager_loss;
use super::*;

#[tokio::test]
async fn joined_startup_finishes_an_earlier_stop_intent_without_launching() {
    for sqlite in [false, true] {
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let holder = real::data(&fixture.root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        // An agreeing legacy PID carries no start authority.
        let stop = seed_committed_stop(storage.as_ref(), 1, None, true).await;
        close_store(store).await;
        drop((storage, authority, holder));

        let holder = real::data(&fixture.root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        let process = Arc::new(Processes::new(Some(IDENTITY)));
        let started = runtime(
            &fixture,
            diagnostic_fixture::native_runtime_ports(fixture.root.path()).await,
            Arc::new(authority),
            process.clone(),
            Arc::new(FixedClock::at(100)),
        )
        .await;
        let completed = intent_row(storage.as_ref(), stop.id).await;
        started.shutdown().await;
        close_store(store).await;

        assert_eq!(process.probes.load(Ordering::SeqCst), 0);
        assert_eq!(
            completed.done_at,
            Some(100),
            "startup did not replay process.stop"
        );
    }
}

#[tokio::test]
async fn joined_startup_retains_an_unconfirmed_stop_and_replays_later_pages_once() {
    for sqlite in [false, true] {
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let path = fixture.root.path().join("recovery-data");
        let holder = real::data(&path);
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        let refused = seed_committed_stop(storage.as_ref(), 1, Some(IDENTITY), false).await;
        // Put the second stop just beyond the first page. Other intent kinds
        // occupy cursor positions but never authorize an identity-aware stop.
        let filler = storage
            .transaction(caller(), Lane::Entities, |unit| {
                let payload = IntentPayload::BlobDelete {
                    hash: "a".repeat(64),
                };
                let mut last = None;
                for _ in 1..MAX_ROWS {
                    last = Some(unit.add_intent(&payload, 2)?);
                }
                Ok(last.unwrap())
            })
            .await
            .unwrap();
        let later = seed_committed_stop(storage.as_ref(), 2, Some(BOUND_START), false).await;
        assert_eq!(later.id - refused.id, MAX_ROWS as u64);
        close_store(store).await;
        drop((storage, authority, holder));

        for (time, first, second) in [(100, None, Some(100)), (200, Some(200), Some(100))] {
            let holder = real::data(&path);
            let (authority, store) = open_recovery_store(&holder, sqlite).await;
            let storage = authority.storage(&caller()).unwrap();
            let replies = if time == 100 {
                [
                    (
                        IDENTITY,
                        Err(orch_core::Error::other("synthetic stop unconfirmed")),
                    ),
                    (BOUND_START, Ok(IdentifiedStop::Stopped)),
                ]
                .into_iter()
                .collect()
            } else {
                [(IDENTITY, Ok(IdentifiedStop::Replaced))]
                    .into_iter()
                    .collect()
            };
            let process = Arc::new(StopReplies(Mutex::new(replies)));
            let started = runtime(
                &fixture,
                diagnostic_fixture::native_runtime_ports(fixture.root.path()).await,
                Arc::new(authority),
                process.clone(),
                Arc::new(FixedClock::at(time)),
            )
            .await;
            let original = intent_row(storage.as_ref(), refused.id).await;
            let subsequent = intent_row(storage.as_ref(), later.id).await;
            let skipped = intent_row(storage.as_ref(), filler.id).await;
            started.shutdown().await;
            close_store(store).await;

            assert_eq!(
                original,
                Intent {
                    done_at: first,
                    ..refused.clone()
                }
            );
            assert_eq!(
                subsequent,
                Intent {
                    done_at: second,
                    ..later.clone()
                }
            );
            assert_eq!(skipped, filler);
            assert!(process.0.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn joined_startup_signals_no_leased_run_and_stops_it_once_after_release() {
    for sqlite in [false, true] {
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let path = fixture.root.path().join("recovery-data");
        let holder = real::data(&path);
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        // Both stops were committed while their runs stayed leased. One process
        // is still alive; R41 ends the other and releases its lease.
        let alive = seed_leased_stop(storage.as_ref(), 1, Some(IDENTITY)).await;
        let dead = seed_leased_stop(storage.as_ref(), 2, Some(IDENTITY)).await;
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let payload = IntentPayload::BlobDelete {
                    hash: "a".repeat(64),
                };
                for _ in 0..MAX_ROWS {
                    unit.add_intent(&payload, 2)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let later = seed_committed_stop(storage.as_ref(), 3, Some(IDENTITY), false).await;
        assert!(later.id - dead.id > MAX_ROWS as u64);
        let survivor = linked_rows(storage.as_ref(), 1).await;
        assert!(survivor.1.is_some());
        close_store(store).await;
        drop((storage, authority, holder));

        let mut closed = None;
        for (time, signalled, dead_done) in [
            (100, &[PID + 3][..], None),
            (200, &[PID + 2][..], Some(200)),
            (300, &[][..], Some(200)),
        ] {
            let holder = real::data(&path);
            let (authority, store) = open_recovery_store(&holder, sqlite).await;
            let storage = authority.storage(&caller()).unwrap();
            let process = Arc::new(OneSurvivor::default());
            let started = runtime(
                &fixture,
                diagnostic_fixture::native_runtime_ports(fixture.root.path()).await,
                Arc::new(authority),
                process.clone(),
                Arc::new(FixedClock::at(time)),
            )
            .await;
            let first = intent_row(storage.as_ref(), alive.id).await;
            let second = intent_row(storage.as_ref(), dead.id).await;
            let third = intent_row(storage.as_ref(), later.id).await;
            let kept = linked_rows(storage.as_ref(), 1).await;
            let ended = linked_rows(storage.as_ref(), 2).await;
            started.shutdown().await;
            close_store(store).await;

            assert_eq!(process.stopped.lock().unwrap().as_slice(), signalled);
            assert_eq!(first, alive, "a leased run's stop stays pending");
            assert_eq!(
                second,
                Intent {
                    done_at: dead_done,
                    ..dead.clone()
                }
            );
            assert_eq!(
                third,
                Intent {
                    done_at: Some(100),
                    ..later.clone()
                }
            );
            // The whole lease, so its epoch and expiry are unchanged.
            assert_eq!(kept, survivor);
            let Entity::Run(run) = &ended.0[0].entity else {
                unreachable!();
            };
            assert_eq!(run.status, RunStatus::Cancelled);
            assert_eq!(run.finished_at, Some(iso_from_epoch_ms(100)));
            assert_eq!(ended.1, None);
            assert_eq!(closed.get_or_insert_with(|| ended.clone()), &ended);
        }
    }
}

/// Run `r1` is alive with its recorded identity and every other PID is gone.
#[derive(Default)]
struct OneSurvivor {
    stopped: Mutex<Vec<u32>>,
}

#[async_trait::async_trait]
impl HeldProcessManager for OneSurvivor {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("startup attempted to launch a process");
    }

    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        Ok((pid == PID + 1).then(|| ProcessStart::from_recorded(IDENTITY).unwrap()))
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        _: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        assert_eq!(identity.start.as_str(), IDENTITY);
        self.stopped.lock().unwrap().push(identity.pid);
        Ok(IdentifiedStop::Stopped)
    }
}

/// The run, task and agent of record `n`, and the task's lease.
async fn linked_rows(storage: &dyn Storage, n: u32) -> ([Record; 3], Option<Lease>) {
    let view = storage.read(caller()).await.unwrap();
    let mut rows = Vec::new();
    for (kind, prefix) in [
        (EntityKind::Run, "r"),
        (EntityKind::Task, "t"),
        (EntityKind::Agent, "a"),
    ] {
        let id = format!("{prefix}{n}");
        rows.push(view.get(kind, &id).await.unwrap().unwrap());
    }
    let lease = view.read_lease(&format!("t{n}")).await.unwrap();
    (rows.try_into().unwrap(), lease)
}

struct StopReplies(
    Mutex<std::collections::VecDeque<(&'static str, orch_core::Result<IdentifiedStop>)>>,
);

#[async_trait::async_trait]
impl HeldProcessManager for StopReplies {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("startup attempted to launch a process");
    }

    fn observe(&self, _: u32) -> orch_core::Result<Option<ProcessStart>> {
        panic!("a stop must use identity-aware process handling");
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        _: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        let (start, result) = self.0.lock().unwrap().pop_front().expect("unexpected stop");
        let pid = if start == IDENTITY { PID + 1 } else { PID + 2 };
        assert_eq!(
            *identity,
            ProcessIdentity {
                pid,
                start: ProcessStart::from_recorded(start).unwrap()
            }
        );
        result
    }
}

async fn seed_committed_stop(
    storage: &dyn Storage,
    n: u32,
    start: Option<&'static str>,
    pending_start: bool,
) -> Intent {
    let stop = seed_stop(storage, n, RunStatus::Cancelled, start, pending_start).await;
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let lease = unit.get_lease(&format!("t{n}"))?.unwrap();
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
        })
        .await
        .unwrap();
    stop
}

/// A stop for a run that is still running and still holds its lease.
async fn seed_leased_stop(storage: &dyn Storage, n: u32, start: Option<&'static str>) -> Intent {
    seed_stop(storage, n, RunStatus::Running, start, false).await
}

async fn seed_stop(
    storage: &dyn Storage,
    n: u32,
    status: RunStatus,
    start: Option<&'static str>,
    pending_start: bool,
) -> Intent {
    let (id, task, agent) = (format!("r{n}"), format!("t{n}"), format!("a{n}"));
    disposal_record_for(storage, "proj", &id, &task, &agent).await;
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, &id)?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                unreachable!();
            };
            run.status = status;
            run.pid = Some(PID + n);
            run.process_start = start.map(str::to_owned);
            unit.update(Entity::Run(run), row.revision)?;
            if pending_start {
                unit.add_intent(&IntentPayload::ProcessStart { run: id.clone() }, 1)?;
            }
            unit.add_intent(&IntentPayload::ProcessStop { run: id }, 2)
        })
        .await
        .unwrap()
}

async fn intent_row(storage: &dyn Storage, id: u64) -> Intent {
    storage
        .read(caller())
        .await
        .unwrap()
        .read_intent(id)
        .await
        .unwrap()
        .unwrap()
}

async fn close_store(store: Option<Arc<SqliteStorage>>) {
    if let Some(store) = store {
        store.close().await.unwrap();
    }
}
