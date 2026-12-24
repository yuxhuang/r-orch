use super::*;
use orch_domain::OrchestratorEvent;

#[derive(Clone, Copy)]
enum Cut {
    Preflight,
    Write,
    Live,
    Rollback,
}

async fn exhaust(cut: Cut) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let stops = Stops::default();
    let (owner, faults) = open_with_stops(root, data.clone(), stops.clone()).await;
    let link = install(&owner).await;
    let original = owner
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = TASK.into();
            task.status = TaskStatus::Retrying;
            task.attempts = task.max_attempts;
            let row = unit.create(Entity::Task(Box::new(task)))?;
            unit.put_retry(&orch_core::store::retries::Retry {
                task: TASK.into(),
                attempt: 3,
                due_at: NOW,
                error: "synthetic prior failure".into(),
            })?;
            Ok(row)
        })
        .await
        .unwrap();

    let parked = ParkWrite::new(owner.storage.clone());
    let dispatch = outbound(&owner, parked.clone(), Directory::new(vec![projection()]));
    let mut events = dispatch.events.subscribe();
    let stored = || rows(owner.storage.as_ref(), TASK, "run_0000001");
    let (entered, release) = parked.arm();
    let mut result = Some(Box::pin(dispatch.dispatch(request(
        TASK,
        REMOTE,
        "exhausted",
        false,
    ))));
    let mut contender = Box::pin(owner.lifecycle.admit_task_claim(TASK));

    if matches!(cut, Cut::Preflight) {
        let (arrived, arrival) = std::sync::mpsc::channel();
        let (go, held) = std::sync::mpsc::channel();
        *link.preflight_gate.lock().unwrap() = Some((arrived, held));
        within(async {
            tokio::select! {
                result = result.as_mut().unwrap() => panic!("preflight was skipped: {result:?}"),
                arrival = tokio::task::spawn_blocking(move || arrival.recv_timeout(BOUND)) => {
                    arrival.unwrap().expect("the link entered preflight");
                }
            }
        })
        .await;
        assert!(futures::poll!(contender.as_mut()).is_pending());
        let samples = stops.reads();
        drop(result.take());
        let pending = futures::poll!(contender.as_mut()).is_pending();
        let after = stops.reads();
        if after != samples || !pending {
            go.send(()).unwrap();
            panic!("next admission passed while preflight was parked: {samples} -> {after}");
        }
        assert_eq!(stored().await.task, original);
        assert!(events.try_drain().is_empty());
        go.send(()).unwrap();
        within(entered).await.unwrap();
    } else {
        within(async {
            tokio::select! {
                result = result.as_mut().unwrap() => panic!("the writer was skipped: {result:?}"),
                entry = entered => entry.unwrap(),
            }
        })
        .await;
        assert!(futures::poll!(contender.as_mut()).is_pending());
        if matches!(cut, Cut::Write) {
            drop(result.take());
        }
    }

    assert_eq!(parked.staged(), 1);
    assert_eq!(
        stored().await.task,
        original,
        "the staged failure is uncommitted"
    );
    assert!(
        events.try_drain().is_empty(),
        "nothing publishes before commit"
    );
    let samples = stops.reads();
    let pending = futures::poll!(contender.as_mut()).is_pending();
    assert_eq!(
        stops.reads(),
        samples,
        "next admission passed while the exhaustion write was parked"
    );
    assert!(pending);
    if matches!(cut, Cut::Rollback) {
        faults.arm(CommitFault::RolledBackUnknown).unwrap();
    }
    release.send(()).unwrap();
    if let Some(result) = result.take() {
        let reply = within(result).await;
        if matches!(cut, Cut::Rollback) {
            assert!(
                matches!(reply, Err(Error(coordinator::Error::Store(StoreError::Backend(error))))
                if error.to_string() == "daemon write did not commit")
            );
        } else {
            assert_eq!(reply.unwrap(), Dispatched::Exhausted(1));
        }
    }

    let guard = within(contender).await.unwrap().unwrap();
    let after = stored().await;

    assert!(after.run.is_none() && after.leases.is_empty());
    assert!(after.reservation.is_none() && after.discovery.is_empty());
    let snapshot = owner.storage.read(caller()).await.unwrap();
    assert!(
        snapshot
            .read_pending_intents(0, 16)
            .await
            .unwrap()
            .is_empty()
    );
    let retries = snapshot.read_retries(None, 16).await.unwrap().rows;
    assert_eq!(link.preflights.load(Ordering::SeqCst), 1);
    assert!(link.sent.lock().unwrap().is_empty());
    let published = events.try_drain();
    if matches!(cut, Cut::Rollback) {
        assert_eq!(after.task, original);
        assert_eq!(retries.len(), 1);
        assert!(published.is_empty());
    } else {
        assert_eq!(after.task.revision, original.revision.next().unwrap());
        assert!(
            matches!(after.task.entity, Entity::Task(task) if task.status == TaskStatus::Failed)
        );
        assert!(retries.is_empty());
        assert!(matches!(published.as_slice(), [event]
            if matches!(event.as_ref(), OrchestratorEvent::TaskStatusChanged { task_id, from, to }
                if task_id == TASK && *from == TaskStatus::Retrying && *to == TaskStatus::Failed)));
    }
    drop(result);
    drop((guard, snapshot, dispatch, parked));
    within(close(owner, link, data, root)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_exhaustion_survives_caller_drop_in_preflight() {
    exhaust(Cut::Preflight).await;
}

#[tokio::test]
async fn outbound_exhaustion_survives_caller_drop_in_parked_write() {
    exhaust(Cut::Write).await;
}

#[tokio::test]
async fn outbound_exhaustion_returns_its_count_to_a_live_caller() {
    exhaust(Cut::Live).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_exhaustion_preserves_the_storage_error_and_skips_publication() {
    exhaust(Cut::Rollback).await;
}
