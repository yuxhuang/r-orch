//! The outbound drain (#782) against real SQLite. Every dispatch cut holds it at
//! a known point, polls the drain there, and reads the store, the link and the
//! events at the instant the drain returns. The joined-stop case submits no
//! work and holds a drain place alone.
use super::*;
use crate::container::{NativeRuntime, assembly::with_stop_test_runtime};
use orch_domain::OrchestratorEvent;

const OTHER: &str = "tsk_b";
/// The first ID the fixture's generator gives a dispatch.
const RUN: &str = "run_0000001";

fn stopped<T: std::fmt::Debug>(reply: Result<T>) {
    assert!(
        matches!(reply, Err(Error(coordinator::Error::Stopped))),
        "{reply:?}"
    );
}

/// The claim gate is free: the next admission gets it, whatever it then says.
async fn gate_is_free(owner: &Inactive) {
    drop(
        within(owner.lifecycle.admit_task_claim(OTHER))
            .await
            .unwrap(),
    );
}

/// The one claim and its one Submit, as stored and as sent.
async fn assert_submitted_once(owner: &Inactive, link: &Link) {
    let stored = rows(owner.storage.as_ref(), TASK, RUN).await;
    assert!(stored.run.is_some() && stored.reservation.is_some());
    assert_eq!(stored.leases.len(), 1);
    assert_send(link, RUN, "w-agent");
}

async fn assert_unclaimed(owner: &Inactive, original: &Record) {
    let stored = rows(owner.storage.as_ref(), original.entity.id(), RUN).await;
    assert_eq!(&stored.task, original);
    assert!(stored.run.is_none() && stored.leases.is_empty());
    assert!(stored.reservation.is_none() && stored.discovery.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_drain_outlasts_a_submit_whose_caller_was_lost_in_preflight() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let (owner, _) = open(root, data.clone()).await;
    let link = install(&owner).await;
    let original = seed(owner.storage.as_ref(), TASK).await;
    let other = seed(owner.storage.as_ref(), OTHER).await;
    // A second agent with no run: `REMOTE`'s lease alone would refuse another
    // claim on it, so a late dispatch there could not show admission left open.
    let mut idle = projection();
    idle.id = "idle-agent@worker".into();
    idle.name = "IdleAgent@worker".into();
    let dispatch = outbound(
        &owner,
        owner.storage.clone(),
        Directory::new(vec![projection(), idle.clone()]),
    );

    let (arrived, arrival) = std::sync::mpsc::channel();
    let (go, held) = std::sync::mpsc::channel();
    *link.preflight_gate.lock().unwrap() = Some((arrived, held));
    let mut caller = Box::pin(dispatch.dispatch(request(TASK, REMOTE, "submitted", false)));
    within(async {
        tokio::select! {
            result = caller.as_mut() => panic!("preflight was skipped: {result:?}"),
            arrival = tokio::task::spawn_blocking(move || arrival.recv_timeout(BOUND)) => {
                arrival.unwrap().expect("the link entered preflight");
            }
        }
    })
    .await;
    drop(caller);

    // A drain whose own caller is lost, then two that wait side by side.
    let mut lost = Box::pin(dispatch.drain());
    assert!(futures::poll!(lost.as_mut()).is_pending());
    drop(lost);
    let mut first = Box::pin(dispatch.drain());
    let mut second = Box::pin(dispatch.drain());
    let early = futures::poll!(first.as_mut()).is_ready();
    let duplicate = futures::poll!(second.as_mut()).is_ready();
    if early || duplicate {
        go.send(()).unwrap();
        panic!("drain returned while preflight was parked: {early} {duplicate}");
    }
    assert_unclaimed(&owner, &original).await;
    assert!(link.sent.lock().unwrap().is_empty());

    go.send(()).unwrap();
    within(first).await;
    assert_submitted_once(&owner, &link).await;
    within(second).await;
    within(dispatch.drain()).await;

    gate_is_free(&owner).await;
    // `TASK`'s claim is still stored, so compare the rows around the late dispatch.
    let before = rows(owner.storage.as_ref(), OTHER, RUN).await;
    assert_eq!(before.task, other);
    let late = within(dispatch.dispatch(request(OTHER, &idle.id, "late", false))).await;
    assert_eq!(rows(owner.storage.as_ref(), OTHER, RUN).await, before);
    stopped(late);
    // The key that ran is still answered from its receipt.
    assert_eq!(
        within(dispatch.dispatch(request(TASK, REMOTE, "submitted", false)))
            .await
            .unwrap(),
        Dispatched::Replay(Some(RUN.into()))
    );
    assert_submitted_once(&owner, &link).await;

    gate_is_free(&owner).await;
    drop(dispatch);
    within(close(owner, link, data, root)).await;
}

/// Holds an admitted dispatch at its last read before the claim.
struct HeldReads {
    inner: Directory,
    hold: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
}

#[async_trait]
impl RemoteReads for HeldReads {
    async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>> {
        self.inner.observe().await
    }

    async fn roster(&self, limit: usize) -> orch_core::Result<Option<Vec<Agent>>> {
        self.inner.roster(limit).await
    }

    async fn controller_id(&self) -> orch_core::Result<String> {
        let hold = self.hold.lock().unwrap().take();
        if let Some((entered, release)) = hold {
            entered.send(()).unwrap();
            release.await.expect("release the pre-claim hold");
        }
        self.inner.controller_id().await
    }
}

async fn admitted_before_claim(lose_caller: bool) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let (owner, _) = open(root, data.clone()).await;
    let link = install(&owner).await;
    let original = seed(owner.storage.as_ref(), TASK).await;
    let (entered, entry) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let mut dispatch = outbound(
        &owner,
        owner.storage.clone(),
        Directory::new(vec![projection()]),
    );
    dispatch.remote = Arc::new(HeldReads {
        inner: Directory::new(vec![projection()]),
        hold: Mutex::new(Some((entered, held))),
    });

    let mut caller = Some(Box::pin(
        dispatch.dispatch(request(TASK, REMOTE, "admitted", false)),
    ));
    within(async {
        tokio::select! {
            result = caller.as_mut().unwrap() => panic!("the read was skipped: {result:?}"),
            entry = entry => entry.unwrap(),
        }
    })
    .await;
    let mut drain = Box::pin(dispatch.drain());
    assert!(
        futures::poll!(drain.as_mut()).is_pending(),
        "drain returned while an admitted dispatch could still claim"
    );

    if lose_caller {
        drop(caller.take());
        within(drain).await;
        assert_unclaimed(&owner, &original).await;
        assert!(link.calls().is_empty());
    } else {
        release.send(()).unwrap();
        let (reply, ()) = within(async { tokio::join!(caller.take().unwrap(), drain) }).await;
        assert!(matches!(reply.unwrap(), Dispatched::Submitted { run, .. } if run == RUN));
        assert_submitted_once(&owner, &link).await;
    }

    gate_is_free(&owner).await;
    drop(caller);
    drop(dispatch);
    within(close(owner, link, data, root)).await;
}

#[tokio::test]
async fn outbound_drain_waits_for_an_admitted_dispatch_to_claim() {
    admitted_before_claim(false).await;
}

#[tokio::test]
async fn outbound_drain_is_released_by_an_admitted_dispatch_lost_before_its_claim() {
    admitted_before_claim(true).await;
}

#[tokio::test]
async fn outbound_drain_refuses_a_dispatch_queued_for_the_gate_without_waiting_for_it() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let (owner, _) = open(root, data.clone()).await;
    let link = install(&owner).await;
    let original = seed(owner.storage.as_ref(), TASK).await;
    let lookups = Arc::new(Lookups {
        storage: owner.storage.clone(),
        trace: Arc::default(),
        hold: Mutex::default(),
    });
    let dispatch = outbound(&owner, lookups.clone(), Directory::new(vec![projection()]));

    let holder = within(owner.lifecycle.admit_task_claim(OTHER))
        .await
        .unwrap()
        .unwrap();
    let mut queued = Box::pin(dispatch.dispatch(request(TASK, REMOTE, "queued", false)));
    pending_after_first_lookup(queued.as_mut(), &lookups).await;
    within(dispatch.drain()).await;
    assert!(futures::poll!(queued.as_mut()).is_pending());
    drop(holder);
    stopped(within(queued).await);

    assert_unclaimed(&owner, &original).await;
    assert!(link.calls().is_empty());
    gate_is_free(&owner).await;
    drop((dispatch, lookups));
    within(close(owner, link, data, root)).await;
}

#[derive(Clone, Copy, PartialEq)]
enum Cut {
    /// The caller is lost while preflight is parked, before the write.
    Preflight,
    /// The caller is lost while the exhaustion write is parked.
    Write,
    /// The caller stays through the parked write.
    Live,
    /// The caller is lost and the parked write rolls back.
    Rollback,
}

async fn exhaustion(cut: Cut) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let (owner, faults) = open(root, data.clone()).await;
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
    let (entered, release) = parked.arm();
    let mut result = Some(Box::pin(dispatch.dispatch(request(
        TASK,
        REMOTE,
        "exhausted",
        false,
    ))));
    let mut first = Box::pin(dispatch.drain());
    let mut second = Box::pin(dispatch.drain());

    if cut == Cut::Preflight {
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
        drop(result.take());
        let early = futures::poll!(first.as_mut()).is_ready();
        go.send(()).unwrap();
        assert!(!early, "drain returned while preflight was parked");
        within(entered).await.unwrap();
    } else {
        within(async {
            tokio::select! {
                result = result.as_mut().unwrap() => panic!("the writer was skipped: {result:?}"),
                entry = entered => entry.unwrap(),
            }
        })
        .await;
        if cut != Cut::Live {
            drop(result.take());
        }
    }

    assert_eq!(parked.staged(), 1);
    assert!(
        futures::poll!(first.as_mut()).is_pending(),
        "drain returned while the exhaustion write was parked"
    );
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert!(events.try_drain().is_empty());
    if cut == Cut::Rollback {
        faults.arm(CommitFault::RolledBackUnknown).unwrap();
    }
    release.send(()).unwrap();
    within(first).await;

    // Read at the drain's return, before any reply is awaited.
    let published = events.try_drain();
    let after = rows(owner.storage.as_ref(), TASK, RUN).await;
    assert!(after.run.is_none() && after.leases.is_empty());
    assert!(after.reservation.is_none() && after.discovery.is_empty());
    assert!(link.sent.lock().unwrap().is_empty());
    if cut == Cut::Rollback {
        assert_eq!(after.task, original);
        assert!(published.is_empty());
    } else {
        assert_eq!(after.task.revision, original.revision.next().unwrap());
        assert!(
            matches!(&after.task.entity, Entity::Task(task) if task.status == TaskStatus::Failed)
        );
        assert!(matches!(published.as_slice(), [event]
            if matches!(event.as_ref(), OrchestratorEvent::TaskStatusChanged { task_id, from, to }
                if task_id == TASK && *from == TaskStatus::Retrying && *to == TaskStatus::Failed)));
    }
    within(second).await;
    if let Some(result) = result.take() {
        assert_eq!(within(result).await.unwrap(), Dispatched::Exhausted(1));
    }
    assert!(events.try_drain().is_empty());

    gate_is_free(&owner).await;
    drop(result);
    drop((dispatch, parked));
    within(close(owner, link, data, root)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_drain_outlasts_exhaustion_from_preflight_after_caller_loss() {
    exhaustion(Cut::Preflight).await;
}

#[tokio::test]
async fn outbound_drain_outlasts_a_parked_exhaustion_write_after_caller_loss() {
    exhaustion(Cut::Write).await;
}

#[tokio::test]
async fn outbound_drain_leaves_a_live_callers_exhaustion_reply() {
    exhaustion(Cut::Live).await;
}

#[tokio::test]
async fn outbound_drain_outlasts_a_rolled_back_exhaustion_write() {
    exhaustion(Cut::Rollback).await;
}

/// The joined stop's wait for the outbound drain, with no work submitted. A
/// detached task holds a drain place, as a retained settlement does once its
/// caller is lost, and writes through storage before it gives the place back.
#[test]
fn native_stop_waits_for_a_held_outbound_place_before_closing_storage() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (owner, _) = open(root, acquire(root)).await;
        let storage = owner.storage.clone();
        let outbound = owner.outbound.clone();
        let place = outbound.drain.admit().expect("admission is open");
        let (release, held) = oneshot::channel();
        let settling = storage.clone();
        // No handle is kept: nothing but the place makes the stop wait for it.
        tokio::spawn(async move {
            let _place = place;
            held.await.unwrap();
            settling
                .transaction(caller(), Lane::Entities, |unit| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = TASK.into();
                    unit.create(Entity::Task(Box::new(task))).map(|_| ())
                })
                .await
                .expect("storage stayed open for the held place");
        });
        let mut stop = NativeRuntime::over(owner).stop();

        tokio::time::timeout(BOUND, async {
            while outbound.drain.admit().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("stop never began the outbound drain");
        drop(outbound);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stop.wait())
                .await
                .is_err(),
            "stop returned with an outbound place held"
        );
        assert!(
            storage.read(caller()).await.is_ok(),
            "storage closed with an outbound place held"
        );

        release.send(()).unwrap();
        within(stop.wait()).await.as_ref().expect("joined stop");
        assert!(storage.read(caller()).await.is_err());

        let reopened = SqliteStorage::open(acquire(root), StorageOptions::default()).unwrap();
        let view = reopened.read(caller()).await.unwrap();
        assert!(
            view.get(EntityKind::Task, TASK).await.unwrap().is_some(),
            "the held place's write was lost"
        );
        drop(view);
        within(reopened.close()).await.unwrap();
    });
}
