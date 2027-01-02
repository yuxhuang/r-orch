//! The joined SQLite owner on an invented folder, with only its entry test-only:
//! started, refused to a second holder, stopped, drained, closed and reopened.
//! The guard at the end keeps product code from reaching that owner at all.
//!
//! Nothing is given out here: no dispatch is ever asked for.

use super::tests::{environment, fixture_root, holder, seams};
use super::write::probe::SweepStep;
use super::*;
use orch_core::storage::ContextEntry;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record, StorageExt,
    StoreError,
    intents::IntentPayload,
    leases::{ClaimOutcome, NewLease},
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus, WorkspaceMode};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    path::Path,
    pin::{Pin, pin},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::Poll,
    time::{Duration, Instant},
};
use tokio::sync::mpsc::UnboundedReceiver;

/// How long the whole lifecycle may take before the test fails instead of
/// hanging. A normal run takes seconds.
const BOUND: Duration = Duration::from_secs(60);
/// How long a close is watched not to end while an accepted write is parked. A
/// loaded host can only make this pass, never fail a correct close.
const PARKED: Duration = Duration::from_millis(200);
const TASK: &str = "tsk_joined01";
const AGENT: &str = "agt_joined01";
const RUN: &str = "run_joined01";
/// What tells the two holder records of this test apart.
const FIRST: &str = "synthetic-first-holder";
const NEXT: &str = "synthetic-next-holder";

fn caller() -> Caller {
    Caller {
        project: "synthetic-joined".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

/// Where a body under [`within`] names the step it is about to take.
type Steps = mpsc::Sender<&'static str>;

/// Runs `body` on a thread of its own and fails the calling one when it has not
/// ended within `limit`, naming the last step it reported. A timer inside the
/// runtime cannot do that: the start opens SQLite without yielding, and dropping
/// a runtime waits for its blocking joins, also while a failed test unwinds. A
/// stalled thread is left behind and ends with the test process.
fn within<T: Send + 'static>(
    limit: Duration,
    body: impl FnOnce(&Steps) -> T + Send + 'static,
) -> T {
    let (step, steps) = mpsc::channel();
    // The sender goes last, after everything `body` owns was dropped.
    let work = std::thread::spawn(move || body(&step));
    let until = Instant::now() + limit;
    let mut last = "its first step";
    loop {
        match steps.recv_timeout(until.saturating_duration_since(Instant::now())) {
            Ok(next) => last = next,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!("no end within {limit:?}: stalled at {last}")
            }
        }
    }
    work.join().unwrap_or_else(|panic| resume_unwind(panic))
}

/// A runtime like the one `#[tokio::test]` makes, owned by the caller.
fn current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|context| Poll::Ready(future.as_mut().poll(context))).await
}

/// An image of this test's own that would start nothing. The start only opens
/// and checks it, so the shared one and the lock that publishes it stay unused.
fn inert_image(root: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let image = root.join("inert-image");
    std::fs::write(&image, b"#!/bin/sh\nexit 97\n").unwrap();
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    image
}

async fn start(root: &Path, data: Arc<DataDir>) -> NativeRuntime {
    build(root, data).await.unwrap()
}

/// The one way in: the public entry, given the data lock the caller took.
async fn build(root: &Path, data: Arc<DataDir>) -> Result<NativeRuntime> {
    NativeRuntime::build(
        root.to_path_buf(),
        data,
        caller(),
        inert_image(root),
        environment(root),
        seams(root),
    )
    .await
}

fn task(id: &str) -> Entity {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    task.status = TaskStatus::Todo;
    task.attempts = 0;
    task.assignee = None;
    task.workspace_mode = Some(WorkspaceMode::Shared);
    Entity::Task(Box::new(task))
}

/// A ready task and an idle local agent: work that a dispatch could give out.
async fn seed(runtime: &NativeRuntime) {
    let mut agent = orch_core::test_support::make_agent();
    agent.id = AGENT.into();
    agent.adapter = "shell".into();
    agent.status = AgentStatus::Idle;
    agent.current_task = None;
    agent.config.command = Some("printf given-out > given-out".into());
    runtime
        .inner
        .storage
        .transaction(caller(), Lane::Maintenance, move |unit| {
            unit.create(task(TASK))?;
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn row(runtime: &NativeRuntime, kind: EntityKind, id: &str) -> Option<Record> {
    let view = runtime.inner.storage.read(caller()).await.unwrap();
    view.get(kind, id).await.unwrap()
}

async fn seeded(runtime: &NativeRuntime) -> [Record; 2] {
    [
        row(runtime, EntityKind::Task, TASK).await.unwrap(),
        row(runtime, EntityKind::Agent, AGENT).await.unwrap(),
    ]
}

/// The seeded rows as first stored, with no run, lease, intent or live work.
async fn assert_nothing_given_out(runtime: &NativeRuntime, before: &[Record; 2]) {
    assert_eq!(&seeded(runtime).await, before);
    let view = runtime.inner.storage.read(caller()).await.unwrap();
    let runs = Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    };
    let runs = view.list(&runs, &PageRequest::default()).await.unwrap();
    assert!(runs.items.is_empty(), "{:?}", runs.items);
    assert!(view.read_leases().await.unwrap().is_empty());
    assert!(view.read_pending_intents(0, 16).await.unwrap().is_empty());
    assert!(runtime.inner.work.is_idle());
}

/// A second holder is refused, and told who actually holds the folder.
fn assert_refused_naming(path: &Path, actual: &str) {
    let mut held = holder();
    held.started_at = actual.into();
    let mut second = holder();
    second.pid = held.pid.wrapping_add(1);
    second.started_at = "synthetic-second-holder".into();
    let refused = DataDir::acquire(path, &second).expect_err("a second holder was admitted");
    assert_eq!(refused.exit_code(), 4);
    assert_eq!(
        refused.to_string(),
        format!(
            "data directory held by {:?}",
            serde_json::to_string(&held).unwrap()
        )
    );
}

/// The stop with no work of the owner outstanding.
async fn stop_owner(runtime: &NativeRuntime) {
    assert_eq!(
        runtime.shutdown().await,
        NativeShutdown {
            completed: 0,
            failed: 0,
            restart_remaining: 0,
            workspace_outstanding: vec![],
        }
    );
}

/// Drop every holder of the data lock, then take it again with one attempt: no
/// wait and no retry, so a holder left behind fails here.
fn release_and_retake(
    runtime: NativeRuntime,
    storage: Arc<SqliteStorage>,
    path: &Path,
    next: &str,
) -> Arc<DataDir> {
    let mut taker = holder();
    taker.started_at = next.into();
    let owner = Arc::downgrade(&runtime.inner);
    drop(storage);
    drop(runtime);
    assert!(owner.upgrade().is_none(), "something still holds the owner");
    Arc::new(DataDir::acquire(path, &taker).expect("the closed owner still holds its folder"))
}

#[test]
fn the_joined_owner_refuses_a_second_holder_drains_its_stop_and_reopens_at_once() {
    within(BOUND, |step| current_thread().block_on(lifecycle(step)));
}

async fn lifecycle(step: &Steps) {
    // Only names a stall; nothing waits for these.
    let at = |name: &'static str| {
        let _ = step.send(name);
    };
    let root = fixture_root();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let path = root.path().join("data");
    let mut first = holder();
    first.started_at = FIRST.into();

    // Start. The owner gets the only handle on the data lock.
    let data = Arc::new(DataDir::acquire(&path, &first).unwrap());
    let database = data.database_path();
    at("the start");
    let runtime = start(root.path(), data).await;
    assert!(database.is_file(), "the owner did not open SQLite");
    assert!(
        std::fs::read_dir(path.join("run"))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(!root.path().join(".orchestry/daemon.json").exists());
    at("the seed and its readback");
    seed(&runtime).await;
    let before = seeded(&runtime).await;
    assert_nothing_given_out(&runtime, &before).await;
    let session = runtime
        .inner
        .storage
        .transaction(caller(), Lane::Maintenance, |unit| {
            unit.get_restart_session()
        })
        .await
        .unwrap()
        .expect("a started owner has a restart session");

    // A second holder is refused, changes nothing and leaves the first usable.
    let lock = path.join("orch.lock");
    let record = std::fs::read(&lock).unwrap();
    assert_eq!(record, serde_json::to_vec(&first).unwrap());
    assert_refused_naming(&path, FIRST);
    assert_eq!(std::fs::read(&lock).unwrap(), record);
    let storage = runtime.inner.storage.clone();
    at("the write after the refusal");
    storage
        .transaction(caller(), Lane::Maintenance, |unit| {
            unit.create(task("tsk_after001"))?;
            Ok(())
        })
        .await
        .unwrap();

    // The owner stop ends with nothing outstanding and leaves the rows alone.
    at("the owner stop");
    stop_owner(&runtime).await;
    assert_nothing_given_out(&runtime, &before).await;

    // The stopped owner leaves storage open. The block ends the borrows of it.
    {
        // Two accepted writes: one parked inside its transaction, one queued
        // behind it. Dropping `release` on a failure ends the parked one too.
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, parked) = std::sync::mpsc::channel::<()>();
        let mut accepted = pin!(
            storage.transaction(caller(), Lane::Maintenance, move |unit| {
                unit.create(task("tsk_parked01"))?;
                let _ = entered.send(());
                parked
                    .recv_timeout(BOUND)
                    .map_err(|error| StoreError::Backend(Error::other(error.to_string())))
            })
        );
        at("the parked write");
        tokio::select! {
            early = &mut accepted => panic!("the parked write ended early: {early:?}"),
            entered = running => entered.unwrap(),
        }
        let applied = Arc::new(AtomicBool::new(false));
        let ran = applied.clone();
        let mut queued = pin!(
            storage.transaction(caller(), Lane::Maintenance, move |unit| {
                unit.create(task("tsk_queued01"))?;
                ran.store(true, Ordering::SeqCst);
                Ok(())
            })
        );
        assert!(poll_once(queued.as_mut()).await.is_pending());

        // Close: no new call is admitted, and it waits for the accepted writes.
        at("the calls on a closing storage");
        let mut close = pin!(storage.close());
        assert!(poll_once(close.as_mut()).await.is_pending());
        assert!(storage.read(caller()).await.is_err());
        let late = storage
            .transaction(caller(), Lane::Maintenance, |unit| {
                unit.create(task("tsk_late0001"))?;
                Ok(())
            })
            .await;
        assert!(late.is_err(), "a closing storage admitted a write");
        assert!(
            tokio::time::timeout(PARKED, &mut close).await.is_err(),
            "close ended while an accepted write was unfinished"
        );
        assert_refused_naming(&path, FIRST);
        release.send(()).unwrap();
        at("the close");
        close.await.unwrap();
        // The writer was joined, so the queued write has run by now.
        assert!(
            applied.load(Ordering::SeqCst),
            "close returned before an accepted write ran"
        );
        at("the receipts of the accepted writes");
        accepted.await.unwrap();
        queued.await.unwrap();
    }

    // Release every holder and reopen the same folder in this process.
    let data = release_and_retake(runtime, storage, &path, NEXT);
    at("the second start");
    let runtime = start(root.path(), data).await;
    assert_refused_naming(&path, NEXT);
    at("the readback after the reopen");
    for id in ["tsk_after001", "tsk_parked01", "tsk_queued01"] {
        assert!(row(&runtime, EntityKind::Task, id).await.is_some(), "{id}");
    }
    assert!(
        row(&runtime, EntityKind::Task, "tsk_late0001")
            .await
            .is_none()
    );
    assert_nothing_given_out(&runtime, &before).await;
    let reopened = runtime
        .inner
        .storage
        .transaction(caller(), Lane::Maintenance, |unit| {
            unit.get_restart_session()
        })
        .await
        .unwrap()
        .expect("a reopened owner has a restart session");
    assert_eq!(reopened.lineage, session.lineage);
    assert_eq!(reopened.sequence, session.sequence + 1);
    assert_eq!(reopened.previous, Some(session.sequence));
    assert_ne!(reopened.identity, session.identity);

    // The same stop again leaves the folder free.
    at("the second owner stop");
    stop_owner(&runtime).await;
    let storage = runtime.inner.storage.clone();
    at("the second close");
    storage.close().await.unwrap();
    drop(release_and_retake(runtime, storage, &path, FIRST));
    assert!(!root.path().join("given-out").exists());
    at("the runtime teardown");
}

/// One started owner over an invented folder, with the ready task and idle
/// agent seeded, and the folder it holds.
async fn served() -> (tempfile::TempDir, PathBuf, NativeRuntime) {
    let root = fixture_root();
    std::fs::create_dir(root.path().join(".orchestry"))
        .expect("the invented project folder is created");
    let path = root.path().join("data");
    let mut first = holder();
    first.started_at = FIRST.into();
    let data =
        Arc::new(DataDir::acquire(&path, &first).expect("the invented data folder is acquired"));
    let runtime = start(root.path(), data).await;
    seed(&runtime).await;
    (root, path, runtime)
}

/// The rows a handle's operations could change, as stored now.
async fn handled_rows(runtime: &NativeRuntime) -> [Option<Record>; 3] {
    [
        row(runtime, EntityKind::Task, TASK).await,
        row(runtime, EntityKind::Agent, AGENT).await,
        row(runtime, EntityKind::Task, "tsk_handle01").await,
    ]
}

/// A write for `id` that sets `ran` when the writer runs it.
fn creating(id: &'static str, ran: &Arc<AtomicBool>) -> WriteWork {
    let ran = ran.clone();
    Box::new(move |unit| {
        ran.store(true, Ordering::SeqCst);
        unit.create(task(id))?;
        Ok(())
    })
}

/// Whether the seeded task is visible to a read of the lent snapshot.
fn found<'s>(snapshot: &'s dyn ReadSnapshot) -> SnapshotWork<'s, bool> {
    Box::pin(async move {
        snapshot
            .get(EntityKind::Task, TASK)
            .await
            .expect("the seeded task is read")
            .is_some()
    })
}

fn assert_stopping<T>(answer: std::result::Result<T, NativeReadError>, operation: &str) {
    assert!(
        matches!(answer, Err(NativeReadError::Stopping)),
        "{operation} did not answer Stopping"
    );
}

#[test]
fn a_request_handle_serves_a_running_owner_and_refuses_every_operation_once_sealed() {
    within(BOUND, |_| current_thread().block_on(sealed_handle()));
}

async fn sealed_handle() {
    let (_root, _path, runtime) = served().await;
    let handle = runtime.joined_request_handle();
    let ran = Arc::new(AtomicBool::new(false));
    macro_rules! touch {
        () => {{
            let ran = ran.clone();
            move |_snapshot| {
                Box::pin(async move {
                    ran.store(true, Ordering::SeqCst);
                })
            }
        }};
    }

    // The running owner serves each family of operation through the handle.
    let untouched = handled_rows(&runtime).await;
    assert!(
        handle
            .read(caller(), found)
            .await
            .expect("the running owner serves a read")
    );
    assert!(
        handle
            .read_retired(caller(), found)
            .await
            .expect("the running owner serves a retired read")
    );
    assert!(
        handle
            .read_active(caller(), |snapshot, _claims| found(snapshot))
            .await
            .expect("the running owner serves an active read")
    );
    assert_eq!(
        handle
            .saved_dispatch(caller())
            .await
            .expect("the running owner answers the saved switch"),
        None
    );
    handle
        .admit_health_read(&caller())
        .expect("the running owner admits a health read");
    handle
        .health(caller())
        .await
        .expect("the running owner answers health");
    let written = handle
        .write(caller(), creating("tsk_handle01", &ran))
        .await
        .expect("the running owner accepts the control write");
    written.result.expect("the control write commits");
    assert!(ran.swap(false, Ordering::SeqCst), "the control write ran");
    // The comparison below is not vacuous: a row written through storage shows.
    let changed = handled_rows(&runtime).await;
    assert_ne!(changed, untouched);
    let before = seeded(&runtime).await;

    // Sealed, every operation refuses before it hands anything out.
    runtime.seal(tokio::time::Instant::now());
    assert_stopping(handle.read(caller(), touch!()).await, "read");
    assert_stopping(
        handle.read_retired(caller(), touch!()).await,
        "read_retired",
    );
    assert_stopping(
        handle
            .read_active(caller(), {
                let ran = ran.clone();
                move |_snapshot, _claims| {
                    Box::pin(async move {
                        ran.store(true, Ordering::SeqCst);
                    })
                }
            })
            .await,
        "read_active",
    );
    assert_stopping(
        handle
            .read_team_page(caller(), PageRequest::default(), {
                let ran = ran.clone();
                move |_page| {
                    ran.store(true, Ordering::SeqCst);
                    std::ops::ControlFlow::Break(())
                }
            })
            .await,
        "read_team_page",
    );
    assert_stopping(
        handle
            .read_event_array(caller(), "run_joined01".into(), None, 1024)
            .await,
        "read_event_array",
    );
    assert_stopping(
        handle
            .read_attachment(caller(), TASK.into(), "none.txt".into())
            .await,
        "read_attachment",
    );
    assert_stopping(handle.saved_dispatch(caller()).await, "saved_dispatch");
    assert_stopping(handle.admit_health_read(&caller()), "admit_health_read");
    assert_stopping(handle.health(caller()).await, "health");
    assert_stopping(
        handle.write(caller(), creating("tsk_handle02", &ran)).await,
        "write",
    );
    assert_stopping(
        handle
            .stop_agent(caller(), AGENT.into(), creating("tsk_handle03", &ran))
            .await,
        "stop_agent",
    );
    assert_stopping(
        handle
            .cancel_task(
                caller(),
                CancelTask {
                    task: TASK.into(),
                    expected: None,
                    key: None,
                    hash: String::new(),
                    encode: Box::new(|_, _| Ok(String::new())),
                    watch: Box::new(|work| {
                        let _ = &work;
                        work
                    }),
                },
            )
            .await,
        "cancel_task",
    );
    assert_stopping(
        handle
            .expire_context(caller(), "1970-01-01T00:00:00Z".into())
            .await,
        "expire_context",
    );
    assert!(
        !ran.load(Ordering::SeqCst),
        "a refused operation ran its work"
    );
    assert_eq!(handled_rows(&runtime).await, changed);
    assert_nothing_given_out(&runtime, &before).await;
    stop_owner(&runtime).await;
}

#[test]
fn a_request_handle_kept_past_the_stop_holds_nothing_and_never_binds_the_next_owner() {
    within(BOUND, |_| current_thread().block_on(stale_handle()));
}

async fn stale_handle() {
    let (root, path, runtime) = served().await;
    let stale = runtime.joined_request_handle();
    assert!(
        stale
            .saved_dispatch(caller())
            .await
            .expect("a running owner answers")
            .is_none()
    );
    stop_owner(&runtime).await;
    assert_stopping(
        stale.saved_dispatch(caller()).await,
        "a stopped owner's read",
    );
    let storage = runtime.inner.storage.clone();
    storage
        .close()
        .await
        .expect("the stopped owner's storage closes");

    // The handle is still alive, and the folder is free again at once.
    let data = release_and_retake(runtime, storage, &path, NEXT);
    assert_stopping(
        stale.saved_dispatch(caller()).await,
        "a dropped owner's read",
    );
    let runtime = start(root.path(), data).await;
    let fresh = runtime.joined_request_handle();
    fresh
        .saved_dispatch(caller())
        .await
        .expect("the reopened owner answers its own handle");
    assert_stopping(
        stale.saved_dispatch(caller()).await,
        "the old handle's read",
    );
    stop_owner(&runtime).await;
    let storage = runtime.inner.storage.clone();
    storage
        .close()
        .await
        .expect("the stopped owner's storage closes");
    drop(release_and_retake(runtime, storage, &path, FIRST));
}

#[test]
fn an_accepted_handle_write_outlives_its_dropped_answer_and_the_stop_waits_for_it() {
    within(BOUND, |_| current_thread().block_on(dropped_answer()));
}

async fn dropped_answer() {
    let (root, path, runtime) = served().await;
    let handle = runtime.joined_request_handle();
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, parked) = std::sync::mpsc::channel::<()>();
    let work: WriteWork = Box::new(move |unit| {
        unit.create(task("tsk_parked02"))?;
        let _ = entered.send(());
        parked
            .recv_timeout(BOUND)
            .map_err(|error| StoreError::Backend(Error::other(error.to_string())))
    });
    let mut answer = Box::pin(handle.write(caller(), work));
    tokio::select! {
        early = &mut answer => panic!("the parked write ended early: {:?}", early.map(|_| ())),
        entered = running => entered.expect("the parked write reports that it is running"),
    }
    // The session loses interest. The runtime keeps the accepted write.
    drop(answer);
    assert!(
        row(&runtime, EntityKind::Task, "tsk_parked02")
            .await
            .is_none()
    );

    // Stop closes admission and waits for the write before storage may close.
    {
        let mut stop = pin!(runtime.shutdown());
        assert!(poll_once(stop.as_mut()).await.is_pending());
        assert_stopping(
            handle
                .write(caller(), creating("tsk_late0002", &Arc::default()))
                .await,
            "a write after the stop began",
        );
        assert!(
            tokio::time::timeout(PARKED, &mut stop).await.is_err(),
            "the stop ended while an accepted write was unfinished"
        );
        release.send(()).expect("the parked write is released");
        stop.await;
        assert!(
            row(&runtime, EntityKind::Task, "tsk_parked02")
                .await
                .is_some()
        );
        assert!(
            row(&runtime, EntityKind::Task, "tsk_late0002")
                .await
                .is_none()
        );
    }

    // The write is durable across the close and the reopen of the folder.
    let storage = runtime.inner.storage.clone();
    storage
        .close()
        .await
        .expect("the owner's storage closes before the reopen");
    let data = release_and_retake(runtime, storage, &path, NEXT);
    let runtime = start(root.path(), data).await;
    assert!(
        row(&runtime, EntityKind::Task, "tsk_parked02")
            .await
            .is_some()
    );
    stop_owner(&runtime).await;
    let storage = runtime.inner.storage.clone();
    storage
        .close()
        .await
        .expect("the reopened owner's storage closes");
    drop(release_and_retake(runtime, storage, &path, FIRST));
}

#[test]
fn a_dropped_bootstrap_read_finishes_and_retires_without_closing_the_shared_pool() {
    within(BOUND, |_| current_thread().block_on(dropped_bootstrap()));
}

async fn dropped_bootstrap() {
    let (_root, _path, runtime) = served().await;
    let handle = runtime.joined_request_handle();
    let (entered, running) = tokio::sync::oneshot::channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let finished = Arc::new(AtomicBool::new(false));
    let (parked, done) = (release.clone(), finished.clone());
    let mut consumer = Box::pin(handle.read_retired(caller(), move |snapshot| {
        Box::pin(async move {
            let found = snapshot
                .get(EntityKind::Task, TASK)
                .await
                .expect("the parked snapshot reads the seeded task")
                .is_some();
            let _ = entered.send(());
            parked.notified().await;
            done.store(true, Ordering::SeqCst);
            found
        })
    }));
    tokio::select! {
        early = &mut consumer => panic!("the parked read ended early: {:?}", early.map(|_| ())),
        entered = running => entered.expect("the parked read reports that it is running"),
    }
    // An unrelated reader is served from the pool while this snapshot is held.
    assert!(
        handle
            .read(caller(), |snapshot| Box::pin(async move {
                snapshot
                    .get(EntityKind::Task, TASK)
                    .await
                    .expect("the pooled snapshot reads the seeded task")
                    .is_some()
            }))
            .await
            .expect("an unrelated read is served from the pool")
    );
    // The consumer goes away. The runtime still owns the read to its end.
    drop(consumer);
    assert!(!finished.load(Ordering::SeqCst));
    release.notify_one();
    let until = Instant::now() + BOUND;
    while !finished.load(Ordering::SeqCst) {
        assert!(Instant::now() < until, "the abandoned read never finished");
        tokio::task::yield_now().await;
    }
    // Its retirement leaves the pool open: the next bootstrap read is served.
    assert!(
        handle
            .read_retired(caller(), |snapshot| Box::pin(async move {
                snapshot
                    .get(EntityKind::Task, TASK)
                    .await
                    .expect("the next snapshot reads the seeded task")
                    .is_some()
            }))
            .await
            .expect("the next bootstrap read is served")
    );
    stop_owner(&runtime).await;
}

enum RecoveryFixture {
    DeadRun,
    MissingRunForPendingStart,
}

/// Stop the empty owner before seeding its open storage. Only the reopened
/// owner can judge these rows. Neither case records any stop authority.
async fn recovery_fixture(root: &Path, fixture: RecoveryFixture) -> Arc<DataDir> {
    std::fs::create_dir(root.join(".orchestry")).unwrap();
    let path = root.join("data");
    let data = Arc::new(DataDir::acquire(&path, &holder()).unwrap());
    let runtime = start(root, data).await;
    stop_owner(&runtime).await;
    seed(&runtime).await;
    let storage = runtime.inner.storage.clone();
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let lease = unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: RUN.into(),
                },
                0,
            )?;
            assert!(matches!(lease, ClaimOutcome::Granted(_)));
            match fixture {
                RecoveryFixture::DeadRun => {
                    let mut run = orch_core::test_support::make_run();
                    run.id = RUN.into();
                    run.task_id = TASK.into();
                    run.agent_id = AGENT.into();
                    run.status = RunStatus::Running;
                    // A historical PID without a start identity is dead for R41.
                    run.pid = Some(4242);
                    unit.create(Entity::Run(Box::new(run)))?;
                }
                RecoveryFixture::MissingRunForPendingStart => {
                    unit.add_intent(&IntentPayload::ProcessStart { run: RUN.into() }, 0)?;
                }
            }
            Ok(())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
    release_and_retake(runtime, storage, &path, NEXT)
}

#[test]
fn joined_build_settles_a_dead_run_and_its_lease_before_returning() {
    within(BOUND, |step| {
        current_thread().block_on(async {
            let root = fixture_root();
            step.send("seeding a dead prior run").unwrap();
            let data = recovery_fixture(root.path(), RecoveryFixture::DeadRun).await;
            step.send("reopening and settling the prior run").unwrap();
            let runtime = start(root.path(), data).await;
            let view = runtime.inner.storage.read(caller()).await.unwrap();
            let record = view.get(EntityKind::Run, RUN).await.unwrap().unwrap();
            let Entity::Run(run) = record.entity else {
                panic!("expected the recovered run");
            };
            assert_eq!(run.status, RunStatus::Cancelled);
            assert!(run.finished_at.is_some());
            assert!(view.read_leases().await.unwrap().is_empty());
            drop(view);
            stop_owner(&runtime).await;
            runtime.inner.storage.close().await.unwrap();
        });
    });
}

#[test]
fn joined_build_refuses_a_runtime_when_recovery_cannot_read_the_start_run() {
    within(BOUND, |step| {
        current_thread().block_on(async {
            let root = fixture_root();
            step.send("seeding a pending start with a missing run")
                .unwrap();
            let data =
                recovery_fixture(root.path(), RecoveryFixture::MissingRunForPendingStart).await;
            step.send("reopening and refusing the missing run").unwrap();
            let error = match build(root.path(), data).await {
                Ok(_) => panic!("build returned a runtime after a recovery error"),
                Err(error) => error,
            };
            assert_eq!(error.to_string(), StoreError::Unrepresentable.to_string());
        });
    });
}

/// How long one step of a held sweep may take. It fails inside the runtime, so
/// the failing body drops the release and nothing stays parked.
const STEP: Duration = Duration::from_secs(20);
/// The admitted time of the sweep, and a time before it.
const SWEEP_NOW: &str = "2026-01-02T01:00:00.000Z";
const EXPIRED: &str = "2026-01-01T00:00:00.000Z";
const OTHER: &str = "synthetic-joined-other";

fn other() -> Caller {
    Caller {
        project: OTHER.into(),
        ..caller()
    }
}

fn entry(key: &str, expires: &str) -> ContextEntry {
    ContextEntry {
        key: key.into(),
        value: "invented".into(),
        created_at: EXPIRED.into(),
        updated_at: EXPIRED.into(),
        ttl_ms: None,
        expires_at: Some(expires.into()),
    }
}

fn context(key: &str, expires: &str) -> Entity {
    Entity::Context(entry(key, expires))
}

async fn context_keys(storage: &SqliteStorage, caller: Caller) -> Vec<String> {
    let view = storage.read(caller).await.expect("read the context");
    let mut keys: Vec<String> = view
        .list(&Filter::Context { live_at: None }, &PageRequest::default())
        .await
        .expect("list the context")
        .items
        .iter()
        .map(|row| row.entity.id().to_owned())
        .collect();
    keys.sort();
    keys
}

async fn next_step(steps: &mut UnboundedReceiver<SweepStep>) -> SweepStep {
    tokio::time::timeout(STEP, steps.recv())
        .await
        .expect("no further step of the sweep or the stop")
        .expect("the owner dropped its rendezvous")
}

#[test]
fn a_stop_after_a_lost_reply_waits_for_the_held_context_sweep_before_closing_storage() {
    within(BOUND, |step| current_thread().block_on(held_sweep(step)));
}

async fn held_sweep(step: &Steps) {
    let at = |name: &'static str| {
        let _ = step.send(name);
    };
    let root = fixture_root();
    let files = root.path().join(".orchestry/context");
    std::fs::create_dir_all(&files).expect("create the invented project");
    // An expired 1.0 entry that the joined sweep must neither count nor touch.
    let decoy = files.join("file-only.json");
    let file = serde_json::to_vec(&entry("file-only", EXPIRED)).expect("encode the decoy");
    std::fs::write(&decoy, &file).expect("write the decoy");
    let path = root.path().join("data");
    let data = Arc::new(DataDir::acquire(&path, &holder()).expect("take the new folder"));

    at("the start");
    let runtime = start(root.path(), data).await;
    let storage = runtime.inner.storage.clone();
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(context("due", EXPIRED))?;
            unit.create(context("equal", SWEEP_NOW))?;
            Ok(())
        })
        .await
        .expect("seed the served project");
    storage
        .transaction(other(), Lane::Entities, |unit| {
            unit.create(context("due", EXPIRED))?;
            Ok(())
        })
        .await
        .expect("seed the same key in another project");
    let (mut steps, release) = runtime.inner.writes.hold_expiry_write();

    at("the sweep up to its first write");
    {
        let mut reply = pin!(runtime.expire_context(caller(), SWEEP_NOW.into()));
        tokio::select! {
            early = &mut reply => panic!("a held sweep replied: {early:?}"),
            held = next_step(&mut steps) => assert_eq!(held, SweepStep::Held),
        }
        // The reply is dropped here, with the sweep still held.
    }
    assert_eq!(context_keys(&storage, caller()).await, ["due", "equal"]);

    at("the drain of the stop");
    let mut stop = runtime.stop();
    // With no drain that waits, the next step is the close instead.
    assert_eq!(next_step(&mut steps).await, SweepStep::Draining(1));
    // A closing storage refuses reads, whichever path began the close.
    assert!(
        storage.read(caller()).await.is_ok(),
        "storage began to close under an accepted sweep"
    );
    drop(storage);
    release.send(()).expect("the sweep is still held");

    at("the sweep, the close and the end of the stop");
    assert_eq!(
        next_step(&mut steps).await,
        SweepStep::Settled("Ok((1, Some(Stopping)))".into())
    );
    assert_eq!(next_step(&mut steps).await, SweepStep::Closing);
    let stopped = tokio::time::timeout(STEP, stop.wait())
        .await
        .expect("the stop did not end");
    assert_eq!(
        stopped,
        &Ok(NativeShutdown {
            completed: 0,
            failed: 0,
            restart_remaining: 0,
            workspace_outstanding: vec![],
        })
    );

    // One attempt, at once: the stop left no holder of the folder.
    let mut taker = holder();
    taker.started_at = NEXT.into();
    let data = Arc::new(DataDir::acquire(&path, &taker).expect("the stop kept the folder"));

    at("the readback after the reopen");
    let storage =
        SqliteStorage::open(data, StorageOptions::default()).expect("reopen the closed storage");
    assert_eq!(context_keys(&storage, caller()).await, ["equal"]);
    assert_eq!(context_keys(&storage, other()).await, ["due"]);
    for project in [caller(), other()] {
        let view = storage.read(project).await.expect("read the project");
        let runs = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        let runs = view
            .list(&runs, &PageRequest::default())
            .await
            .expect("list the runs");
        assert!(runs.items.is_empty(), "{:?}", runs.items);
        assert!(view.read_leases().await.expect("read leases").is_empty());
    }
    storage.close().await.expect("close the reopened storage");
    drop(storage);

    // Every stored intent, the completed ones included.
    let data = DataDir::acquire(&path, &taker).expect("the folder is free again");
    let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open a read-only connection");
    for project in [caller().project, other().project] {
        let intents: i64 = reader
            .query_row(
                "SELECT COUNT(*) FROM intents WHERE project_id=?1",
                [&project],
                |row| row.get(0),
            )
            .expect("count the intents");
        assert_eq!(intents, 0, "{project}");
    }
    assert_eq!(std::fs::read(&decoy).expect("the decoy remains"), file);
    at("the runtime teardown");
}

/// What [`within`] says about a body that does not end.
fn stall_of(body: impl FnOnce(&Steps) + Send + 'static) -> String {
    let limit = Duration::from_secs(2);
    let failed = catch_unwind(AssertUnwindSafe(|| within(limit, body)))
        .expect_err("a stalled body passed its bound");
    *failed.downcast::<String>().unwrap()
}

/// The bound itself, held by a wait that only this test ends: once by a body that
/// never yields, once by the teardown of a runtime after its body failed.
#[test]
fn the_lifecycle_bound_fails_a_stalled_start_and_a_stalled_teardown() {
    let (release, held) = mpsc::channel::<()>();
    let message = stall_of(move |step| {
        current_thread().block_on(async {
            step.send("a held start").unwrap();
            let _ = held.recv();
        });
    });
    assert_eq!(message, "no end within 2s: stalled at a held start");
    drop(release);

    let (release, held) = mpsc::channel::<()>();
    let message = stall_of(move |step| {
        current_thread().block_on(async {
            let (entered, running) = mpsc::channel();
            tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                let _ = held.recv();
            });
            // A job that has not started would be dropped, not waited for.
            running.recv().unwrap();
            step.send("a held teardown").unwrap();
            panic!("synthetic failure ahead of the teardown");
        });
    });
    assert_eq!(message, "no end within 2s: stalled at a held teardown");
    drop(release);
}

// The reachability guard. It looks for whole words in the source text, comments
// and strings included, and reads no Rust. Code that reaches the joined owner
// has to write one of these names somewhere, however it imports it, since a
// rename writes the original name too. So each name may appear only in the files
// listed for it. It is a tripwire with limits: a listed file is trusted with
// whatever it does with a name, so a wrapper or a re-export under another name
// added there goes unnoticed, as do a name built by a macro and source compiled
// from outside `crates/*/src`.

const GUARD: &str = "orch-engine/src/container/assembly/joined_sqlite_tests.rs";
const ASSEMBLY: &str = "orch-engine/src/container/assembly.rs";
const CONTAINER: &str = "orch-engine/src/container.rs";
const REQUEST_HANDLE: &str = "orch-engine/src/container/assembly/request_handle.rs";
const WORKSPACE_TESTS: &str = "orch-engine/src/container/assembly/workspace_tests.rs";
const CRATE_ROOT: &str = "orch-engine/src/lib.rs";
const LIFECYCLE: &str = "orch-engine/src/orchestrator/lifecycle_v2/assembly.rs";
const R40_CALLER: &str = "orch-engine/src/orchestrator/r40_caller.rs";
const CANCEL_RETENTION: &str =
    "orch-engine/src/orchestrator/lifecycle_v2/cancel/tests/retention.rs";
const FINISH_RETENTION: &str =
    "orch-engine/src/orchestrator/lifecycle_v2/finish/tests/retention.rs";
const STOP_TESTS: &str = "orch-engine/src/container/assembly/stop_tests.rs";
const DRAIN_TESTS: &str =
    "orch-engine/src/orchestrator/lifecycle_v2/outbound/tests/passage/drain.rs";

/// Each way to the joined owner, with every source file that writes it today.
const SITES: &[(&str, &[&str])] = &[
    (
        "NativeRuntime",
        &[
            CONTAINER,
            ASSEMBLY,
            // The inactive attachment read of the runtime, an `impl` block.
            "orch-engine/src/container/assembly/attachment_read.rs",
            // The inactive startup dispatch decision, an `impl` block (R44).
            "orch-engine/src/container/assembly/saved_dispatch.rs",
            "orch-engine/src/container/assembly/settings.rs",
            // The weak handle on the runtime's seal, an `impl` block (R139).
            "orch-engine/src/container/assembly/stop_seal.rs",
            "orch-engine/src/container/assembly/timers.rs",
            "orch-engine/src/container/assembly/task_cancel.rs",
            STOP_TESTS,
            WORKSPACE_TESTS,
            "orch-engine/src/container/assembly/joined_dispatch_tests.rs",
            DRAIN_TESTS,
            CRATE_ROOT,
            // The private, uncalled T24 composer and its inline proofs.
            "orch-daemon/src/composition.rs",
            "orch-daemon/src/composition/shutdown_proof.rs",
            "orch-daemon/src/composition/tests/served_1591.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/agent.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/agent_lease_changes.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/context.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/database.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/goal.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/maintenance.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/registry.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/settings.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/tasks.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_changes/teams.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/agents.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/attachments.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/bootstrap.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/events.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/import.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/logs.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/registry.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/settings.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/status.rs",
            "orch-daemon/src/ops/authorization/joined_session_tests/running_reads/teams.rs",
            GUARD,
        ],
    ),
    // The weak request handle: the type, its constructor and the daemon adapter.
    (
        "JoinedRequestHandle",
        &[
            CONTAINER,
            ASSEMBLY,
            REQUEST_HANDLE,
            // DRAFT, NOT TO BE MERGED: the served #1591 tests (E926).
            "orch-daemon/src/composition/tests/served_1591.rs",
            "orch-daemon/src/ops/authorization/joined_router/runtime.rs",
            GUARD,
        ],
    ),
    (
        "joined_request_handle",
        &[
            ASSEMBLY,
            "orch-daemon/src/composition/tests/served_1591.rs",
            GUARD,
        ],
    ),
    ("NativeFacade", &[CONTAINER, ASSEMBLY, GUARD]),
    // The public alias of `NativeFacade`.
    ("NativePeerOwner", &[CONTAINER, CRATE_ROOT, GUARD]),
    ("native_facade", &[ASSEMBLY, LIFECYCLE, GUARD]),
    (
        "build_with",
        &[
            ASSEMBLY,
            "orch-engine/src/container/assembly/outbound_tests.rs",
            GUARD,
        ],
    ),
    (
        "build_with_seam",
        &[
            ASSEMBLY,
            WORKSPACE_TESTS,
            "orch-engine/src/orchestrator/collect/custody/replay/tests.rs",
            "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests.rs",
            "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/regressions.rs",
            "orch-engine/src/orchestrator/lifecycle_v2/outbound/tests/passage.rs",
            R40_CALLER,
            GUARD,
        ],
    ),
    ("build_gated", &[ASSEMBLY, GUARD]),
    // The crate-private builder, named apart from every other `build` so that a
    // word finds it.
    (
        "build_inactive_sqlite",
        &[
            ASSEMBLY,
            LIFECYCLE,
            CANCEL_RETENTION,
            FINISH_RETENTION,
            GUARD,
        ],
    ),
    // The inactive automatic-loop handoff: definition, uncalled composer and guard.
    (
        "start_automatic_dispatch",
        &[
            "orch-engine/src/container/assembly/saved_dispatch.rs",
            "orch-daemon/src/composition.rs",
            GUARD,
        ],
    ),
];

/// Fewer sources than this means the inventory lost part of the tree.
const INVENTORY_FLOOR: usize = 700;

// DRAFT, NOT TO BE MERGED: the one way into the draft composer. Begin.

/// The only crate-visible function that starts the draft composer.
const DRAFT_ENTRY: &str = "run_draft";

/// Every source that writes `DRAFT_ENTRY`, with the exact number of times as a
/// whole word, comments and strings included: its declaration and the one call
/// of the daemon start. This file is left out, since it names the word to count
/// it.
const DRAFT_ENTRY_USES: [(&str, usize); 2] = [
    ("orch-daemon/src/composition.rs", 1),
    ("orch-daemon/src/lifecycle.rs", 1),
];

/// The one call, spelled in full, so that no import renames the way in.
const DRAFT_ENTRY_CALL: &str = "crate::composition::run_draft(";

/// The hosted proof of the joined front (t16-20.md G6): it builds the owner and
/// takes its handle itself, as no product code may.
const FRONT_PROOF: &str = "orch-daemon/src/composition/front_proof.rs";

/// Ways to the joined owner that only the draft composer and its diagnostic
/// proof write. No row of `SITES` changes.
const DRAFT_SITES: &[(&str, &str)] = &[
    ("joined_request_handle", "orch-daemon/src/composition.rs"),
    ("joined_request_handle", FRONT_PROOF),
    ("NativeRuntime", FRONT_PROOF),
];

/// The sources that write `DRAFT_ENTRY`, with how often each does.
fn draft_entry_uses(sources: &BTreeMap<String, String>) -> BTreeMap<&str, usize> {
    sources
        .iter()
        .filter(|(file, _)| file.as_str() != GUARD)
        .map(|(file, text)| {
            let uses = text
                .split(|c: char| c != '_' && !c.is_alphanumeric())
                .filter(|word| *word == DRAFT_ENTRY)
                .count();
            (file.as_str(), uses)
        })
        .filter(|(_, uses)| *uses > 0)
        .collect()
}

#[test]
fn the_draft_entry_guard_notices_an_extra_live_call() {
    let sources = crate_sources();
    for (file, added) in [
        (
            "orch-daemon/src/lifecycle.rs",
            "fn start() { crate::composition::run_draft(start, config, serve, publish); }",
        ),
        (
            "orch-daemon/src/composition.rs",
            "fn start() { run_draft(start, config, serve, publish); }",
        ),
        (
            "orch-daemon/src/guard.rs",
            "use crate::composition::{run_draft as open};",
        ),
        (
            "orch-cli/src/lib.rs",
            "fn start() { orch_daemon::run_draft(); }",
        ),
    ] {
        let mut changed = sources.clone();
        changed
            .get_mut(file)
            .expect("the control file is inventoried")
            .push_str(&format!("\n{added}"));
        assert_ne!(
            draft_entry_uses(&changed),
            BTreeMap::from(DRAFT_ENTRY_USES),
            "{added} in {file} went unnoticed"
        );
    }
}

// DRAFT: end.

/// The ways to the joined owner that one source writes.
fn writes(text: &str) -> BTreeSet<&'static str> {
    let words: BTreeSet<&str> = text
        .split(|c: char| c != '_' && !c.is_alphanumeric())
        .collect();
    SITES
        .iter()
        .map(|(way, _)| *way)
        .filter(|way| words.contains(way))
        .collect()
}

/// Every Rust source under every crate's `src/`, keyed from `crates/`.
fn crate_sources() -> BTreeMap<String, String> {
    fn walk(base: &Path, dir: &Path, into: &mut BTreeMap<String, String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(base, &path, into);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let name = path.strip_prefix(base).unwrap().to_str().unwrap();
                into.insert(name.to_owned(), std::fs::read_to_string(&path).unwrap());
            }
        }
    }
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut sources = BTreeMap::new();
    for entry in std::fs::read_dir(crates).unwrap() {
        let source = entry.unwrap().path().join("src");
        if source.is_dir() {
            walk(crates, &source, &mut sources);
        }
    }
    sources
}

#[test]
fn no_product_code_leads_to_the_joined_sqlite_owner() {
    let sources = crate_sources();
    assert!(
        sources.len() >= INVENTORY_FLOOR,
        "only {} sources inventoried",
        sources.len()
    );
    let written: BTreeSet<(&str, &str)> = sources
        .iter()
        .flat_map(|(file, text)| {
            writes(text)
                .into_iter()
                .map(move |way| (way, file.as_str()))
        })
        .collect();
    let listed: BTreeSet<(&str, &str)> = SITES
        .iter()
        .flat_map(|(way, files)| files.iter().map(move |file| (*way, *file)))
        .chain(DRAFT_SITES.iter().copied())
        .collect();
    // Equality also holds every listed file to existing and writing its name.
    assert_eq!(
        written, listed,
        "a file started or stopped writing a way to the joined SQLite owner: \
         only tests may start it"
    );
    // DRAFT, NOT TO BE MERGED: the draft composer keeps its one caller.
    assert_eq!(
        draft_entry_uses(&sources),
        BTreeMap::from(DRAFT_ENTRY_USES),
        "the draft entry gained or lost a use"
    );
    assert!(
        sources["orch-daemon/src/lifecycle.rs"].contains(DRAFT_ENTRY_CALL),
        "the daemon start no longer calls the draft entry by its path"
    );
    // DRAFT, NOT TO BE MERGED: the test harness's start is declared once and
    // called once, by the harness that only the `testing` feature builds.
    let test_entry: BTreeMap<&str, usize> = sources
        .iter()
        .filter(|(file, _)| file.as_str() != GUARD)
        .map(|(file, text)| {
            let uses = text
                .split(|c: char| c != '_' && !c.is_alphanumeric())
                .filter(|word| *word == "start_for_tests")
                .count();
            (file.as_str(), uses)
        })
        .filter(|(_, uses)| *uses > 0)
        .collect();
    assert_eq!(
        test_entry,
        BTreeMap::from([
            ("orch-daemon/src/composition.rs", 1),
            ("orch-daemon/src/testing/mod.rs", 1),
        ]),
        "the test harness's start gained or lost a use"
    );
}

#[test]
fn the_reachability_guard_notices_each_way_in_and_only_whole_words() {
    let sources = crate_sources();
    // What an inventoried source that writes no way in would with `added`.
    let with = |file: &str, added: &str| {
        let text = &sources[file];
        assert!(writes(text).is_empty(), "{file} is no clean control");
        writes(&format!("{text}\n{added}"))
    };
    let lock = "orch-engine/src/lock.rs";

    for (way, file, added) in [
        (
            "NativeRuntime",
            "orch-daemon/src/lifecycle.rs",
            "fn start() { let _ = orch_engine::NativeRuntime::build; }",
        ),
        (
            "NativeRuntime",
            "orch-cli/src/lib.rs",
            "#[cfg(unix)] use orch_engine::{container::{NativeRuntime as Owner}};",
        ),
        (
            "JoinedRequestHandle",
            "orch-daemon/src/lifecycle.rs",
            "fn start() { let _ = orch_engine::container::JoinedRequestHandle::read; }",
        ),
        (
            "joined_request_handle",
            "orch-cli/src/lib.rs",
            "fn open(runtime: &Runtime) { let _ = runtime.joined_request_handle(); }",
        ),
        (
            "NativeFacade",
            lock,
            "use crate::container::{assembly::{NativeFacade}};",
        ),
        (
            "NativePeerOwner",
            "orch-tui/src/lib.rs",
            "use orch_engine::NativePeerOwner;",
        ),
        (
            "native_facade",
            "orch-peer/src/lib.rs",
            "type Owner = native_facade::Owner;",
        ),
        (
            "build_with",
            lock,
            "use crate::container::assembly::{build_with};",
        ),
        ("build_with_seam", lock, "use r#build_with_seam as open;"),
        ("build_gated", lock, "fn f() { build_gated(); }"),
        (
            "build_inactive_sqlite",
            lock,
            "use crate::{container::{assembly::{build_inactive_sqlite as open}}};",
        ),
        // A call that writes no path, its import being in another file.
        (
            "build_inactive_sqlite",
            "orch-engine/src/container/finish_spool.rs",
            "fn f() { build_inactive_sqlite(); }",
        ),
        (
            "start_automatic_dispatch",
            "orch-daemon/src/lifecycle.rs",
            "fn start(runtime: &Runtime) { let _ = runtime.start_automatic_dispatch(); }",
        ),
    ] {
        assert!(
            with(file, added).contains(way),
            "{way} in {file} went unnoticed: {added}"
        );
    }
    let others = "struct NativeRuntimePorts; fn build_without_native_facades() {} \
                  fn build() {} fn build_inactive_sqlite_rows() {} \
                  struct JoinedRequestHandles; fn joined_request_handle_rows() {} \
                  fn start_automatic_dispatch_rows() {}";
    assert!(with(lock, others).is_empty(), "another word was counted");
}
