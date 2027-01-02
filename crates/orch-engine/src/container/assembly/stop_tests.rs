use super::stop_report::tests::{Told, done_but};
use super::*;
use crate::joined_controls::LineEnd;
use crate::scheduler::metrics::OpenTasks;
use orch_core::{
    RunUsage,
    clock::{Clock, iso_from_epoch_ms},
    store::{
        Entity, EntityKind, Filter, Lane, PageRequest, Record, StorageExt,
        events::{EventGap, EventTail, SequencedEvent, read_event_tail_with_gaps},
        finish::{FinishOutcome, ProjectTotals, RunFinish, RunOnlyWrite, RunOutcome, TotalsDelta},
        leases::{ClaimedRunOutcome, Lease},
    },
};
use orch_domain::{AgentStatus, RunEvent, RunEventType, RunStatus, TaskStatus, WorkspaceMode};
use orch_infra::sqlite::{
    ConnectionHandle, ConnectionRole, CustodyClaim, ExportRefusal, ExportRefused, FailureSource,
    FatalCause, Role, Synchronous, open_connection, test_support::hook_next_export,
};
#[cfg(target_os = "linux")]
use std::time::Instant;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    path::Path,
    time::Duration,
};

const BOUND: Duration = Duration::from_secs(15);
/// The export syncs a backup and an archive, which a loaded disk slows down.
const EXPORT_BOUND: Duration = Duration::from_secs(30);
const TASK: &str = "tsk_status";

const READY: &str = "tsk_ready";
const AGENT: &str = "agt_ready";
const LONG: &str = "tsk_long";
const DURING: &str = "tsk_during";
const AFTER: &str = "tsk_after";
const OLD_RUN: &str = "run_old";
const RECENT_RUN: &str = "run_recent";
const ABSENT_RUN: &str = "run_absent";
/// `OLD_FINISH` is 91 days before this, and `RECENT_FINISH` one day before it.
const PRUNE_NOW_MS: i64 = 1_767_225_600_000 + 91 * 86_400_000;
const OLD_FINISH: &str = "2026-01-01T00:00:00Z";
const RECENT_FINISH: &str = "2026-04-01T00:00:00Z";
const DRAINED: &str = "synthetic seeded event read";
/// A made-up stored id of the data directory, in the shape the export requires.
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

pub(crate) fn with_stop_test_runtime<F: Future<Output = ()>>(
    test: impl FnOnce() -> F + Send + 'static,
) {
    within_bound(BOUND, test);
}

fn within_bound<F: Future<Output = ()>>(
    bound: Duration,
    test: impl FnOnce() -> F + Send + 'static,
) {
    // The outside watchdog also covers synchronous storage startup and runtime
    // teardown, where a Tokio timer cannot run.
    let (finished, result) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| {
            runtime.block_on(async {
                tokio::time::timeout(bound, test())
                    .await
                    .expect("native stop test timed out");
            });
        }));
        runtime.shutdown_timeout(bound);
        let _ = finished.send(result);
    });
    let result = result
        .recv_timeout(bound * 3)
        .expect("native stop fixture did not finish startup, test and teardown");
    worker.join().unwrap();
    if let Err(error) = result {
        resume_unwind(error);
    }
}

fn caller() -> Caller {
    Caller {
        project: "synthetic-stop".into(),
        principal: Principal::Owner {
            identity: "synthetic-owner".into(),
        },
    }
}

async fn open(root: &Path) -> NativeRuntime {
    let image = root.join("unused-held-image");
    std::fs::write(&image, b"#!/bin/sh\nexit 127\n").unwrap();
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    open_runtime(
        root,
        caller(),
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), root.as_os_str().into())],
            forced: vec![],
        },
    )
    .await
}

pub(super) async fn open_with_worker(root: &Path, owner: Caller) -> NativeRuntime {
    open_runtime(root, owner, tests::image(root), tests::environment(root)).await
}

async fn open_runtime(
    root: &Path,
    owner: Caller,
    image: PathBuf,
    env: EnvSnapshot,
) -> NativeRuntime {
    std::fs::create_dir(root.join(".orchestry")).expect("invented project state");
    let data = Arc::new(DataDir::acquire(&root.join("data"), &tests::holder()).unwrap());
    NativeRuntime::build(
        root.to_path_buf(),
        data,
        owner,
        image,
        env,
        super::tests::seams(root),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn admission_close_terms_the_released_child_before_the_spawn_seal() {
    use orch_core::process::{
        EnvInheritance, HeldEntry, HeldProcessManager, HeldSpawn, NoopSpawnAdmission,
        SpawnAdmission, StdioMode,
    };
    let root = tempfile::tempdir().expect("invented project");
    let path = root.path();
    let runtime = open_with_worker(path, caller()).await;
    let args = [
        "-c".to_owned(),
        "trap 'printf term > term; exit 0' TERM; : > ready; while :; do /bin/sleep 0.05; done"
            .to_owned(),
    ];
    let child = runtime
        .inner
        .held
        .spawn_held(
            NoopSpawnAdmission.reserve().await,
            HeldSpawn {
                command: "/bin/sh",
                args: &args,
                entry: HeldEntry::SharedRoot(path),
                env: Default::default(),
                stdin: StdioMode::Ignore,
                inherit_env: EnvInheritance::Full,
            },
        )
        .await
        .expect("held fake worker");
    let guard = runtime
        .inner
        .held
        .retain_child(child.identity())
        .expect("original custody");
    let child = child.release().expect("release fake worker");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.join("ready").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("fake worker installed its trap");
    let at = tokio::time::Instant::now();
    runtime.stop_seal()(at);
    assert!(
        !runtime.inner.work.is_sealed(),
        "transport drain has not started"
    );
    let exit = tokio::time::timeout(Duration::from_secs(5), child.exit.wait())
        .await
        .expect("TERM precedes spawn sealing");
    assert_eq!(exit.code, Some(0));
    assert_eq!(
        std::fs::read(path.join("term")).expect("TERM acknowledgement"),
        b"term"
    );
    guard.disarm();
    let report = runtime
        .stop_admitted(at)
        .wait()
        .await
        .clone()
        .expect("ordered stop");
    assert_eq!(report.failed, 0);
}

pub(super) struct CancelPhase {
    entered: oneshot::Sender<()>,
    held: oneshot::Receiver<()>,
}

impl CancelPhase {
    pub(super) async fn wait(self) {
        let _ = self.entered.send(());
        let _ = self.held.await;
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum RequestStopStep {
    Quiescing,
    DrainingTransitions,
    JoiningLifecycle,
    WriterEnded(bool),
}

impl Inactive {
    pub(super) fn report_request_stop(&self, step: RequestStopStep) {
        if let Some(steps) = self
            .request_stop_steps
            .lock()
            .expect("Stop phases")
            .as_ref()
        {
            let _ = steps.send(step);
        }
    }
}

fn watch_request_stop(
    runtime: &NativeRuntime,
) -> tokio::sync::mpsc::UnboundedReceiver<RequestStopStep> {
    let (steps, seen) = tokio::sync::mpsc::unbounded_channel();
    *runtime
        .inner
        .request_stop_steps
        .lock()
        .expect("Stop phases") = Some(steps);
    seen
}

impl Inactive {
    pub(crate) fn for_lifecycle_stop_test(self) -> NativeRuntime {
        NativeRuntime {
            inner: Arc::new(self),
            retained_drain: Default::default(),
        }
    }
}

impl NativeRuntime {
    pub(crate) fn watch_lifecycle_stop(&self) -> impl Future<Output = ()> + use<> {
        let mut steps = watch_request_stop(self);
        async move {
            while let Some(step) = steps.recv().await {
                if step == RequestStopStep::JoiningLifecycle {
                    return;
                }
            }
            panic!("stop did not enter the lifecycle join");
        }
    }
}

fn cancel_request(task: &str) -> CancelTask {
    CancelTask {
        task: task.into(),
        expected: None,
        key: Some(format!("synthetic-cancel-{task}")),
        hash: "0".repeat(64),
        encode: Box::new(|task, _| Ok(task.status.to_string())),
        watch: Box::new(|work| work),
    }
}

fn insert_task(id: &'static str) -> WriteWork {
    Box::new(move |unit| {
        let mut task = orch_core::test_support::make_task();
        task.id = id.into();
        unit.create(Entity::Task(Box::new(task))).map(|_| ())
    })
}

fn reopen(root: &Path) -> SqliteStorage {
    let data = DataDir::acquire(&root.join("data"), &tests::holder())
        .expect("Stop released the invented data directory");
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).expect("reopen stopped storage")
}

async fn task_status(storage: &SqliteStorage, id: &str) -> Option<TaskStatus> {
    let snapshot = storage.read(caller()).await.expect("read reopened project");
    snapshot
        .get(EntityKind::Task, id)
        .await
        .expect("read invented task")
        .map(|row| {
            let Entity::Task(task) = row.entity else {
                panic!("the invented row must be a task");
            };
            task.status
        })
}

async fn advance_seal_refuses_new_requests_and_status_before_registration(
    runtime: &NativeRuntime,
) -> tokio::time::Instant {
    let weak = runtime.request_owner();
    let stop_at = tokio::time::Instant::now();
    runtime.seal(stop_at);
    assert!(
        !runtime.inner.work.is_sealed(),
        "the advance seal preserves lifecycle work"
    );

    // Check the result inside admission, while the runtime is still alive.
    assert!(matches!(
        weak.admit(|_| panic!("sealed request reached its owner")),
        Err(NativeReadError::Stopping)
    ));
    assert_eq!(weak.upgrades.load(Ordering::Relaxed), 0);
    let refused = runtime.write(caller(), insert_task(AFTER));
    let status = runtime.db_status(caller(), Origin::Local);
    let unauthorized = runtime.db_status(caller(), Origin::Remote);
    let read = runtime.read(caller(), |_| Box::pin(async { panic!("sealed read ran") }));
    assert!(runtime.inner.reads.lock().expect("read jobs").is_empty());
    assert!(matches!(
        unauthorized.await,
        Err(DbStatusError::NotPermitted)
    ));
    assert!(
        matches!(status.await, Err(DbStatusError::Store(StoreError::Backend(error))) if error.to_string() == "the native runtime is stopping")
    );
    assert!(matches!(read.await, Err(NativeReadError::Stopping)));
    assert!(matches!(refused.await, Err(NativeReadError::Stopping)));
    stop_at
}

async fn stop_cuts_off_writer_while_an_admitted_upgrade_is_parked(
    runtime: NativeRuntime,
    root: &Path,
) {
    let mut steps = watch_request_stop(&runtime);
    let weak = runtime.request_owner();
    let refused = runtime.request_owner();
    let (entered, entry) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let worker = tokio::task::spawn_blocking(move || {
        weak.admit(|_| {
            entered.send(()).expect("admission phase receiver");
            held.recv_timeout(BOUND)
                .expect("let admitted handout return");
        })
    });
    entry.await.expect("the handout has upgraded");
    let started = tokio::time::Instant::now();
    let admitted = started - STOP_BOUND + Duration::from_millis(300);
    let wait_by = started + Duration::from_millis(500);
    let (give_back, mut directory) = oneshot::channel();
    let mut stop = runtime.stop_admitted_giving_back(admitted, give_back);
    assert_eq!(steps.recv().await, Some(RequestStopStep::Quiescing));
    assert!(matches!(
        refused.admit(|_| panic!("the crossed seal allowed another upgrade")),
        Err(NativeReadError::Stopping)
    ));
    assert_eq!(refused.upgrades.load(Ordering::Relaxed), 0);
    assert_eq!(steps.recv().await, Some(RequestStopStep::WriterEnded(true)));
    let outcome = tokio::time::timeout_at(wait_by, stop.wait())
        .await
        .expect("Stop stays bounded while the handout owns a strong reference")
        .as_ref()
        .expect_err("the admitted handout has not returned");
    assert!(
        tokio::time::Instant::now() <= wait_by,
        "Stop answered within 500 ms"
    );
    assert!(!outcome.directory_free);
    assert!(
        outcome
            .storage
            .as_deref()
            .is_some_and(|text| text.contains("request admission"))
    );
    let path = root.join("data");
    assert!(matches!(
        DataDir::acquire(&path, &tests::holder()),
        Err(DataDirError::Held(_))
    ));

    assert!(matches!(
        directory.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(()).expect("release parked handout");
    worker
        .await
        .expect("handout worker")
        .expect("admitted handout");
    let returned = directory.await.expect("settlement returned the directory");
    assert_eq!(Arc::strong_count(&returned), 1);
    drop(returned);
    DataDir::acquire(&path, &tests::holder()).expect("reacquire the settled directory");
}

async fn park_cancel(
    runtime: &NativeRuntime,
    task: &str,
) -> (oneshot::Sender<()>, write::Receipt<TaskCancelled>) {
    create_task(
        &runtime.inner.storage,
        task,
        "synthetic cancel target".into(),
    )
    .await;
    let (entered, entry) = oneshot::channel();
    let (release, held) = oneshot::channel();
    *runtime
        .inner
        .cancel_between_units
        .lock()
        .expect("cancel phase") = Some(CancelPhase { entered, held });
    let receipt = runtime
        .begin_cancel_task(caller(), cancel_request(task), Default::default())
        .expect("admit cancellation");
    entry
        .await
        .expect("the keyed lookup finished without polling its receipt");
    (release, receipt)
}

#[test]
fn native_stop_keeps_close_failure_after_interrupted_waits() {
    with_stop_test_runtime(|| async {
        let (entered, entry) = oneshot::channel();
        let (release, held) = oneshot::channel();
        let report = NativeShutdown {
            completed: 2,
            failed: 1,
            restart_remaining: 0,
            workspace_outstanding: Vec::new(),
        };
        let settled = report.clone();
        let mut stop = NativeStop {
            driver: tokio::spawn(async move {
                entered.send(()).unwrap();
                held.await.unwrap();
                NativeStopError::outcome(Some(settled), Some("SQLite worker panicked".into()), true)
            }),
            outcome: None,
        };
        entry.await.unwrap();
        for _ in 0..3 {
            let wait = stop.wait();
            tokio::pin!(wait);
            assert!(futures::poll!(wait.as_mut()).is_pending());
        }
        release.send(()).unwrap();
        assert_eq!(
            NativeStopError::outcome(Some(report.clone()), None, true),
            Ok(report.clone())
        );
        let expected = Err(NativeStopError {
            settled: Some(report),
            storage: Some("SQLite worker panicked".into()),
            directory_free: true,
        });
        assert_eq!(stop.wait().await, &expected);
        assert_eq!(stop.wait().await, &expected);
    });
}

#[test]
fn native_stop_reports_a_lost_driver_once() {
    with_stop_test_runtime(|| async {
        let mut stop = NativeStop {
            driver: tokio::spawn(async { panic!("synthetic stop driver failure") }),
            outcome: None,
        };
        let expected = Err(NativeStopError {
            settled: None,
            storage: Some("stop driver lost".into()),
            directory_free: false,
        });
        assert_eq!(stop.wait().await, &expected);
        assert_eq!(stop.wait().await, &expected);
    });
}

/// A stop admitted this long ago, so no case here waits out the whole bound:
/// its drain deadline is 11 s after that moment and its bound 19 s after it.
fn admitted_ago(seconds: u64) -> tokio::time::Instant {
    tokio::time::Instant::now() - Duration::from_secs(seconds)
}

/// Waits until the unsettled work of an incomplete stop has released `data`.
async fn freed(data: &Path) -> DataDir {
    loop {
        match DataDir::acquire(data, &tests::holder()) {
            Ok(data) => return data,
            Err(DataDirError::Held(_)) => tokio::time::sleep(Duration::from_millis(10)).await,
            Err(error) => panic!("acquire the invented data directory: {error}"),
        }
    }
}

/// A held storage close leaves the four parts that share its end untold and no
/// other one. All four share the successful close's timestamp, including
/// when the subsequent staging sweep is refused.
#[test]
fn native_stop_is_incomplete_at_its_bound_over_a_held_backup_and_keeps_the_lock() {
    within_bound(EXPORT_BOUND * 2, || async {
        let storage_parts = [
            StopPart::Reads,
            StopPart::Checkpoint,
            StopPart::WriterLanes,
            StopPart::StorageClose,
        ];
        for swept in [true, false] {
            let root = tempfile::tempdir().expect("create the invented project");
            let runtime = open(root.path()).await;
            let data = root.path().join("data");
            let (entered, entry) = oneshot::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let mut hold = Some((entered, released));
            hook_next_export(&data, move |point| {
                if point.at == "setting up the keeper"
                    && let Some((entered, released)) = hold.take()
                {
                    let _ = entered.send(());
                    released
                        .recv_timeout(EXPORT_BOUND)
                        .map_err(std::io::Error::other)?;
                    return Err(std::io::Error::other("synthetic end of the backup"));
                }
                Ok(())
            })
            .expect("install the backup hook");
            let backup = tokio::spawn(runtime.back_up(caller()));
            entry.await.expect("the backup reaches the keeper");

            // The drain deadline is still ahead, so the idle owner drains as usual.
            let told = Told::default();
            let (give_back, returned) = oneshot::channel();
            let observations = Arc::new(Mutex::new(Vec::new()));
            let observe = observations.clone();
            let record = told.reporter();
            let run = data.join("run");
            let report = Arc::new(move |part, end, at| {
                if storage_parts.contains(&part) {
                    observe.lock().expect("the storage observations").push(at);
                }
                record(part, end, at);
            });
            let mut stop = runtime.stop_admitted_reporting(
                admitted_ago(STOP_DRAIN.as_secs() - 1),
                give_back,
                report,
            );
            let failure = stop
                .wait()
                .await
                .clone()
                .expect_err("the stop is not finished");
            assert_eq!(
                failure.storage.as_deref(),
                Some(
                    "stop incomplete at its bound, still waiting for storage close \
                     (backup: checking the write-ahead log)"
                )
            );
            assert!(failure.settled.is_some() && !failure.directory_free);
            assert!(matches!(
                DataDir::acquire(&data, &tests::holder()),
                Err(DataDirError::Held(_))
            ));
            assert_eq!(
                told.parts(),
                done_but(&storage_parts.map(|part| (part, None)))
            );

            if !swept {
                std::fs::set_permissions(&run, std::fs::Permissions::from_mode(0o755))
                    .expect("force staging to refuse the invented run directory");
            }
            release.send(()).expect("release the held backup");
            backup
                .await
                .expect("join the backup task")
                .expect("the backup was admitted")
                .expect_err("the hook ends the backup");
            let returned = returned.await.expect("sent once the stop has ended");
            std::fs::set_permissions(&run, std::fs::Permissions::from_mode(0o700))
                .expect("close the invented run directory again");
            drop(returned);
            drop(freed(&data).await);
            assert_eq!(
                told.parts(),
                done_but(&storage_parts.map(|part| (part, Some(LineEnd::Done))))
            );
            assert_eq!(stop.wait().await, &Err(failure), "the answer stands");
            let observations = observations.lock().expect("the storage observations");
            assert_eq!(observations.len(), 4);
            assert!(observations.iter().all(|at| *at == observations[0]));
        }
    });
}

#[test]
fn native_stop_refuses_queued_writes_even_when_its_timer_cannot_run() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().expect("create the invented project");
        let runtime = open(root.path()).await;
        let storage = runtime.inner.storage.clone();
        let (entered, entry) = oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        // Admitted to the runtime, so the stop waits for it. The reply is
        // dropped after the poll that admits it.
        {
            let held = runtime.write(
                caller(),
                Box::new(move |_| {
                    entered.send(()).expect("report that the writer entered");
                    released
                        .recv_timeout(BOUND)
                        .expect("release the held writer before the watchdog");
                    Ok(())
                }),
            );
            tokio::pin!(held);
            assert!(futures::poll!(held.as_mut()).is_pending());
        }
        entry.await.expect("the writer enters its transaction");

        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut stop = {
            let seen = ran.clone();
            // Retain a queued request without its own deadline so only the
            // stop cutoff can refuse it.
            let mut write = storage.retained_write(caller(), Lane::Maintenance, None);
            let queued = write.attempt(Box::new(move |_| {
                seen.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }));
            tokio::pin!(queued);
            assert!(futures::poll!(queued.as_mut()).is_pending());
            // The writer gets the already-due cutoff synchronously. Drive
            // only the receipt on this thread so neither stop task can run
            // before the independent SQLite worker settles the queued write.
            let stop = runtime.stop_admitted(admitted_ago(STOP_DRAIN.as_secs()));
            release.send(()).expect("release the held writer");
            let refused = futures::executor::block_on(queued)
                .expect("receive the queued write outcome")
                .result
                .expect_err("queued past the drain deadline");
            assert!(
                refused.to_string().contains("SQLite writer is closed"),
                "{refused}"
            );
            stop
        };
        assert!(!ran.load(std::sync::atomic::Ordering::SeqCst));
        drop(storage);
        if let Err(failure) = stop.wait().await {
            assert!(failure.directory_free, "{failure}");
        }
        DataDir::acquire(&root.path().join("data"), &tests::holder())
            .expect("the stop finished inside its bound");
    });
}

/// A build that ends past the drain deadline is parked: its directory and the
/// way back stay with it, and no part of a stop is told of.
#[test]
fn a_begun_build_past_the_stop_bound_is_incomplete_and_keeps_the_lock() {
    within_bound(EXPORT_BOUND, || async {
        // `None`: the standalone stop. `Some`: a caller that asks for the
        // directory back, and whether it gives up waiting before the build has
        // ended.
        for caller_first in [None, Some(true), Some(false)] {
            let root = tempfile::tempdir().expect("create the invented project");
            std::fs::create_dir(root.path().join(".orchestry"))
                .expect("create the invented project metadata");
            let path = root.path().join("data");
            let data = Arc::new(
                DataDir::acquire(&path, &tests::holder())
                    .expect("lock the invented data directory"),
            );
            let (entered, entry) = oneshot::channel();
            let (release, released) = oneshot::channel::<()>();
            let mut build = Box::pin(NativeRuntime::build_checked(
                root.path().to_path_buf(),
                data.clone(),
                caller(),
                super::tests::image(root.path()),
                super::tests::environment(root.path()),
                super::tests::seams(root.path()),
                move |_| async move {
                    entered
                        .send(())
                        .expect("report that the build reached its check");
                    released.await.expect("release the held build");
                    Ok(())
                },
            ));
            tokio::select! {
                _ = &mut build => panic!("the build passed its held check"),
                reached = entry => reached.expect("the build reports that it reached its check"),
            }

            let (ended, build_ended) = oneshot::channel();
            let build = async move {
                let built = build.await;
                // The stop parks in this same poll, before the test goes on.
                ended.send(()).expect("the test waits for the build");
                built
            };
            let (give_back, mut returned) = oneshot::channel();
            let told = Told::default();
            let mut stop = if caller_first.is_some() {
                NativeRuntime::stop_begun_build_reporting(
                    data,
                    admitted_ago(17),
                    build,
                    give_back,
                    told.reporter(),
                )
            } else {
                NativeRuntime::stop_begun_build(data, admitted_ago(17), build)
            };
            assert_eq!(
                stop.wait().await,
                &Err(NativeStopError {
                    settled: None,
                    storage: Some(
                        "stop incomplete at its bound, still waiting for the begun build".into()
                    ),
                    directory_free: false,
                })
            );
            let held = || {
                matches!(
                    DataDir::acquire(&path, &tests::holder()),
                    Err(DataDirError::Held(_))
                )
            };
            assert!(held());

            if caller_first == Some(true) {
                returned.close();
                assert!(held(), "released under a build that still runs");
            }
            release.send(()).expect("release the held build");
            build_ended.await.expect("the build runs on to its end");
            assert!(held(), "a parked build released its directory");
            if caller_first == Some(false) {
                assert!(
                    matches!(
                        returned.try_recv(),
                        Err(oneshot::error::TryRecvError::Empty)
                    ),
                    "a parked build sent its directory back"
                );
            }
            assert!(told.parts().is_empty());
        }
    });
}

#[test]
fn native_stop_reports_a_retained_owner() {
    with_stop_test_runtime(|| async {
        // The standalone stop releases the directory itself. A caller that asks
        // for it back holds it afterwards, and is not an owner the stop reports.
        for scenario in [
            Some((false, true)),
            Some((true, true)),
            Some((true, false)),
            None,
        ] {
            let root = tempfile::tempdir().expect("invented retained-owner directory");
            let runtime = open(root.path()).await;
            let Some((given_back, retained)) = scenario else {
                stop_cuts_off_writer_while_an_admitted_upgrade_is_parked(runtime, root.path())
                    .await;
                continue;
            };
            assert_last_tick_reads_the_held_sample(&runtime);
            let drain = runtime.shutdown().await;
            assert!(matches!(
                runtime.follow_events(&caller()),
                Err(NativeReadError::Stopping)
            ));
            // With a sample held, the seal is still an error and never `None`.
            assert!(matches!(
                runtime.last_tick(&caller()),
                Err(NativeReadError::Stopping)
            ));
            let owner = retained.then(|| runtime.owner());
            let (give_back, returned) = oneshot::channel();
            let mut stop = if given_back {
                runtime.stop_admitted_giving_back(tokio::time::Instant::now(), give_back)
            } else {
                runtime.stop()
            };
            let expected = if retained {
                Err(NativeStopError {
                    settled: Some(drain),
                    storage: None,
                    directory_free: false,
                })
            } else {
                Ok(drain)
            };
            assert_eq!(stop.wait().await, &expected);
            let returned = if given_back {
                let returned = returned.await.expect("the stop sends the directory back");
                assert_eq!(Arc::strong_count(&returned) > 1, retained);
                Some(returned)
            } else {
                None
            };
            let data = root.path().join("data");
            assert!(matches!(
                DataDir::acquire(&data, &tests::holder()),
                Err(DataDirError::Held(found)) if found.contains("synthetic")
            ));
            drop(returned);
            if let Some(owner) = owner {
                assert!(matches!(
                    DataDir::acquire(&data, &tests::holder()),
                    Err(DataDirError::Held(_))
                ));
                drop(owner);
            }
            DataDir::acquire(&data, &tests::holder()).expect("the last share releases");
        }
    });
}

/// A begun build that fails gives the directory back too.
#[test]
fn a_failed_begun_build_gives_the_directory_back() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().expect("create the invented project");
        let path = root.path().join("data");
        let data = Arc::new(
            DataDir::acquire(&path, &tests::holder()).expect("lock the invented data directory"),
        );
        let (give_back, returned) = oneshot::channel();
        let mut stop = NativeRuntime::stop_begun_build_giving_back(
            data,
            tokio::time::Instant::now(),
            async { Err::<NativeRuntime, _>(Error::other("invented build failure")) },
            give_back,
        );
        assert_eq!(
            stop.wait().await,
            &Err(NativeStopError {
                settled: None,
                storage: Some("the begun build failed: invented build failure".into()),
                directory_free: true,
            })
        );
        let returned = returned.await.expect("the stop sends the directory back");
        assert!(matches!(
            DataDir::acquire(&path, &tests::holder()),
            Err(DataDirError::Held(_))
        ));
        drop(returned);
        DataDir::acquire(&path, &tests::holder()).expect("the last share releases");
    });
}

#[test]
fn native_stop_joins_the_retained_drain_and_uses_its_report() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let (release, held) = oneshot::channel();
        let (entered, entry) = oneshot::channel();
        let mut drain = runtime.retained_drain.lock().await;
        *drain = Some(tokio::spawn(async move {
            entered.send(()).unwrap();
            held.await.unwrap();
            Report::workspace_pending(vec!["synthetic retained report".into()])
        }));
        drop(drain);
        entry.await.unwrap();
        let (release_held, held_receipt) = park_cancel(&runtime, READY).await;
        let (release_dropped, dropped_receipt) = park_cancel(&runtime, LONG).await;
        drop(dropped_receipt);
        drop(
            runtime
                .begin_write(caller(), insert_task(DURING))
                .expect("admit durable write"),
        );
        let mut steps = watch_request_stop(&runtime);

        let allow_transitions = async move {
            assert_eq!(steps.recv().await, Some(RequestStopStep::Quiescing));
            assert_eq!(
                steps.recv().await,
                Some(RequestStopStep::DrainingTransitions)
            );
            release_held
                .send(())
                .expect("release cancel with held observer");
            release_dropped
                .send(())
                .expect("release cancel with dropped observer");
        };
        let report =
            stop_with_parked_verification(runtime, root.path(), release, allow_transitions).await;
        assert_eq!(report.workspace_outstanding, ["synthetic retained report"]);
        assert!(matches!(
            held_receipt.await,
            Ok(Ok(TaskCancelled::Applied(reply))) if reply == "cancelled"
        ));
        let storage = reopen(root.path());
        assert_eq!(
            task_status(&storage, READY).await,
            Some(TaskStatus::Cancelled)
        );
        assert_eq!(
            task_status(&storage, LONG).await,
            Some(TaskStatus::Cancelled)
        );
        assert!(task_status(&storage, DURING).await.is_some());
        assert_eq!(task_status(&storage, AFTER).await, None);
        storage.close().await.expect("close reopened project");
    });
}

/// A cancellation whose job goes away while its writer holds the unit keeps
/// the receipt open: the unit may still commit, so the answer is the writer's
/// own missing receipt, never a claim that nothing was submitted.
#[test]
fn a_cancel_whose_job_is_lost_after_submission_keeps_its_receipt_open() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().expect("synthetic root");
        let runtime = Arc::new(open(root.path()).await);
        create_task(
            &runtime.inner.storage,
            READY,
            "synthetic cancel target".into(),
        )
        .await;
        let (entered, entry) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let mut request = cancel_request(READY);
        request.watch = Box::new(move |work| {
            Box::new(move |unit: &mut dyn orch_core::store::UnitOfWork| {
                entered.send(()).expect("the test sees writer entry");
                held.recv_timeout(BOUND)
                    .expect("the test releases the writer");
                work(unit)
            })
        });
        let owner = caller();
        let answering = {
            let runtime = Arc::clone(&runtime);
            tokio::spawn(async move { runtime.cancel_task(owner, request).await })
        };
        entry.await.expect("the writer entered its unit");
        runtime.inner.transitions.abort_all();
        let lost = answering
            .await
            .expect("the caller still polls its answer")
            .expect("the job's writer recorded its submission");
        assert!(
            matches!(
                lost,
                TaskCancelled::Failed {
                    outcome: None,
                    ref error,
                } if error.to_string().contains("task cancel receipt lost")
            ),
            "{lost:?}"
        );
        release.send(()).expect("the writer still holds its unit");
        // The unit committed after all, and the same key answers from it.
        let replay = runtime
            .cancel_task(caller(), cancel_request(READY))
            .await
            .expect("the replay settles");
        assert!(
            matches!(&replay, TaskCancelled::Replayed(Some(reply)) if reply == "cancelled"),
            "{replay:?}"
        );
    });
}

/// A cancellation whose job goes away before it submitted anything answers
/// with no receipt: the unit that changes the task was never handed over.
#[test]
fn a_cancel_whose_job_is_lost_before_submission_submitted_nothing() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().expect("synthetic root");
        let runtime = Arc::new(open(root.path()).await);
        create_task(
            &runtime.inner.storage,
            READY,
            "synthetic cancel target".into(),
        )
        .await;
        let (entered, entry) = oneshot::channel();
        let (release, held) = oneshot::channel();
        *runtime
            .inner
            .cancel_between_units
            .lock()
            .expect("cancel phase") = Some(CancelPhase { entered, held });
        let owner = caller();
        let answering = {
            let runtime = Arc::clone(&runtime);
            tokio::spawn(async move { runtime.cancel_task(owner, cancel_request(READY)).await })
        };
        entry
            .await
            .expect("the keyed lookup finished without polling its receipt");
        runtime.inner.transitions.abort_all();
        let lost = answering
            .await
            .expect("the caller still polls its answer")
            .expect_err("the job is gone with its answer");
        assert!(
            matches!(
                lost,
                NativeReadError::Store(ref error)
                    if error.to_string().contains("task cancel receipt lost")
            ),
            "{lost:?}"
        );
        // The parked phase went with the job; its sender answers nothing.
        let _ = release.send(());
        let applied = runtime
            .cancel_task(caller(), cancel_request(READY))
            .await
            .expect("the unchanged key applies once");
        assert!(
            matches!(&applied, TaskCancelled::Applied(reply) if reply == "cancelled"),
            "{applied:?}"
        );
    });
}

#[test]
fn native_stop_closes_storage_even_when_the_retained_drain_panics() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let admitted = runtime
            .begin_write(caller(), insert_task(DURING))
            .expect("admit the synthetic write");
        let stop_at =
            advance_seal_refuses_new_requests_and_status_before_registration(&runtime).await;
        assert!(matches!(
            runtime.cancel_task(caller(), cancel_request(READY)).await,
            Err(NativeReadError::Stopping)
        ));
        admitted
            .await
            .expect("admitted write returned an answer")
            .expect("admitted writer receipt")
            .result
            .expect("admitted write committed");
        let storage = runtime.inner.storage.clone();
        *runtime.retained_drain.lock().await = Some(tokio::spawn(async {
            panic!("synthetic retained drain failure");
        }));
        let told = Told::default();
        let (give_back, returned) = oneshot::channel();
        let mut stop = runtime.stop_admitted_reporting(stop_at, give_back, told.reporter());
        assert_eq!(
            stop.wait().await,
            &Err(NativeStopError {
                settled: None,
                storage: None,
                directory_free: true,
            })
        );
        // Nothing of what the lost drain held is known to have ended.
        let lost = [
            StopPart::Seats,
            StopPart::Runs,
            StopPart::Finishes,
            StopPart::Disposals,
            StopPart::Collectors,
        ];
        assert_eq!(told.parts(), done_but(&lost.map(|part| (part, None))));
        drop(returned.await.expect("the stop sends the directory back"));
        assert!(storage.read(caller()).await.is_err());
        DataDir::acquire(&root.path().join("data"), &tests::holder()).unwrap();
        let reopened = reopen(root.path());
        assert!(task_status(&reopened, DURING).await.is_some());
        assert_eq!(task_status(&reopened, AFTER).await, None);
        reopened.close().await.expect("close reopened project");
    });
}

#[cfg(target_os = "linux")]
async fn assert_status_host_joins_after_retirement(runtime: &NativeRuntime) {
    use orch_core::store::wal::WalStore;

    let storage = runtime.inner.storage.clone();
    let start = Instant::now();
    let limit = Duration::from_secs(5);
    let origin = Origin::Local;

    storage.fail_next_read();
    let failed = runtime.status_with_host(
        caller(),
        origin,
        limit,
        move || start,
        |_| -> std::future::Ready<()> {
            panic!("a failed snapshot cannot start the host supplier")
        },
    );
    assert!(matches!(failed.await, Err(NativeReadError::Store(_))));

    let (entered, entry) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let request = runtime.status_with_host(
        caller(),
        origin,
        limit,
        move || start,
        |deadline| async move {
            entered
                .send(deadline)
                .expect("the test observes host entry");
            held.await.expect("release the host sample")
        },
    );
    assert_eq!(entry.await.expect("the host joins"), start + limit);
    let wal = storage
        .wal_backlog(caller())
        .expect("read backlog while host is held");
    assert_eq!(wal.oldest_read, None, "status retired its own SQL snapshot");
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_status_after_snapshot".into();
            unit.create(Entity::Task(Box::new(task))).map(|_| ())
        })
        .await
        .expect("a write commits with the host supplier held");
    release.send(17).expect("the held sampler is still owned");
    let (wal, status, sample) = request.await.expect("status finishes");
    assert_eq!(
        wal.oldest_read, None,
        "WAL age does not include this status"
    );
    assert_eq!(sample, 17);
    assert_eq!(
        status.records.status.tasks, 1,
        "the earlier snapshot supplies tasks"
    );
    assert!(matches!(status.legacy, Err(LegacyStatusError::NoImport)));
}

#[cfg(target_os = "linux")]
async fn assert_status_compares_only_the_bound_project(runtime: &NativeRuntime, root: &Path) {
    use orch_infra::import::{
        completion::{ImportComplete, LegacyFile},
        preflight::{LegacyFileStatus, LegacyState},
    };
    use sha2::{Digest, Sha256};

    let decoy = root.join("decoy");
    let decoy_state = decoy.join(".orchestry");
    std::fs::create_dir_all(&decoy_state).expect("create invented decoy state");
    std::fs::write(decoy_state.join("state.json"), b"longer decoy")
        .expect("seed the decoy with distinct bytes");
    let served_state = root.join(".orchestry");
    std::fs::write(served_state.join("state.json"), b"current").expect("seed the served file");
    let decoy_meta = std::fs::metadata(&decoy).expect("read invented decoy identity");
    let file = LegacyFile {
        path: "state.json".into(),
        size: 7,
        sha256: format!("{:x}", Sha256::digest(b"initial")),
    };
    let marker = ImportComplete {
        version: 1,
        project_id: caller().project,
        project_dir_dev: decoy_meta.dev(),
        project_dir_ino: decoy_meta.ino(),
        completed_at: 3,
        legacy_files: vec![file.path.clone()],
    };
    {
        let directory = runtime
            .inner
            .directory
            .upgrade()
            .expect("live synthetic data");
        let writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open fixture storage");
        writer
            .execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [decoy.to_str().expect("synthetic path is UTF-8")],
            )
            .expect("plant a decoy directory in the stored row");
        writer
            .execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
                (
                    ImportComplete::key(&marker.project_id),
                    serde_json::to_string(&marker).expect("valid marker"),
                ),
            )
            .expect("seed the import marker");
        writer
            .execute(
                "INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at)
             VALUES('synthetic-stop','legacy_file_v1',?1,?2,3)",
                (
                    file.entity_id().expect("bounded manifest name"),
                    file.sha256,
                ),
            )
            .expect("seed the recorded file");
    }
    let read = || {
        runtime.status_suppliers(
            caller(),
            Origin::Local,
            Duration::from_secs(5),
            Instant::now,
        )
    };
    let report = read().await.expect("status compares the served file");
    assert_eq!(
        report.legacy.expect("served comparison"),
        [LegacyFileStatus {
            name: "state.json",
            state: LegacyState::Changed { bytes: 7 }
        }]
    );
    std::fs::remove_file(served_state.join("state.json")).expect("remove the served fixture");
    let report = read().await.expect("status compares the removed file");
    assert_eq!(
        report.legacy.expect("served comparison"),
        [LegacyFileStatus {
            name: "state.json",
            state: LegacyState::Absent
        }]
    );
}

#[test]
fn native_db_status_refuses_before_reading_and_returns_the_served_count() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let storage = &runtime.inner.storage;
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = TASK.into();
                unit.create(Entity::Task(Box::new(task))).map(|_| ())
            })
            .await
            .unwrap();
        storage.fail_next_read();
        let wrong_project = Caller {
            project: "other-synthetic-project".into(),
            ..caller()
        };
        let worker = Caller {
            principal: Principal::Worker {
                identity: "synthetic-worker".into(),
            },
            ..caller()
        };
        let task = Caller {
            principal: Principal::Task {
                identity: "synthetic-task".into(),
                task: TASK.into(),
                run: "run_status".into(),
                lineage: "synthetic-lineage".into(),
                epoch: 1,
            },
            ..caller()
        };
        for (caller, origin) in [
            (wrong_project, Origin::Local),
            (worker, Origin::Local),
            (task, Origin::Local),
            (caller(), Origin::Mcp),
            (caller(), Origin::Agent),
            (caller(), Origin::Remote),
        ] {
            #[cfg(target_os = "linux")]
            assert!(matches!(
                runtime
                    .status_with_host(
                        caller.clone(),
                        origin,
                        Duration::from_secs(5),
                        Instant::now,
                        |_| -> std::future::Ready<()> {
                            panic!("a refused status cannot start the host supplier")
                        },
                    )
                    .await,
                Err(NativeReadError::NotPermitted)
            ));
            assert!(matches!(
                runtime.db_status(caller, origin).await,
                Err(DbStatusError::NotPermitted)
            ));
            assert!(storage.read_fault_pending());
        }
        assert!(matches!(
            runtime.db_status(caller(), Origin::Local).await,
            Err(DbStatusError::Store(StoreError::Backend(_)))
        ));
        assert!(!storage.read_fault_pending());
        let status = runtime.db_status(caller(), Origin::Local).await.unwrap();
        assert_eq!(status.tasks, 1);
        assert_eq!(status.journal_mode, "wal");

        // A joined read of another project opens no snapshot.
        storage.fail_next_read();
        let other = Caller {
            project: "other-synthetic-project".into(),
            ..caller()
        };
        assert!(matches!(
            runtime.read(other, |_| Box::pin(async {})).await,
            Err(NativeReadError::NotPermitted)
        ));
        assert!(storage.read_fault_pending());
        assert!(matches!(
            runtime.read(caller(), |_| Box::pin(async {})).await,
            Err(NativeReadError::Store(StoreError::Backend(_)))
        ));
        assert!(!storage.read_fault_pending());
        runtime
            .read(caller(), |_| Box::pin(async {}))
            .await
            .unwrap();

        // One read keeps one snapshot: an update it overtakes is not in it.
        let (entered, entry) = oneshot::channel();
        let (release, held) = oneshot::channel::<()>();
        let parked = runtime.read(caller(), |snapshot| {
            Box::pin(async move {
                let before = revision(snapshot).await;
                entered.send(()).unwrap();
                held.await.unwrap();
                (before, revision(snapshot).await)
            })
        });
        entry.await.unwrap();
        let record = storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Task, TASK)
            .await
            .unwrap()
            .unwrap();
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.update(record.entity, record.revision).map(|_| ())
            })
            .await
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(parked.await.unwrap(), (1, 1));
        let later = runtime
            .read(caller(), |snapshot| Box::pin(revision(snapshot)))
            .await
            .unwrap();
        assert_eq!(later, 2);

        // A panic in the work loses that read and no later one.
        let lost: std::result::Result<(), _> = runtime
            .read(caller(), |_| {
                Box::pin(async { panic!("synthetic read work failure") })
            })
            .await;
        assert!(matches!(
            lost,
            Err(NativeReadError::Store(StoreError::Backend(_)))
        ));
        assert_eq!(
            runtime
                .read(caller(), |snapshot| Box::pin(revision(snapshot)))
                .await
                .unwrap(),
            2
        );
        assert_dropped_verify_reply_keeps_the_slot(&runtime).await;
        #[cfg(target_os = "linux")]
        {
            assert_status_host_joins_after_retirement(&runtime).await;
            assert_status_compares_only_the_bound_project(&runtime, root.path()).await;
        }
        assert_closed_store_error_parity(&runtime).await;
        runtime.stop().wait().await.as_ref().unwrap();
    });
}

/// The revision of [`TASK`] as `snapshot` holds it.
async fn revision(snapshot: &dyn ReadSnapshot) -> u64 {
    snapshot
        .get(EntityKind::Task, TASK)
        .await
        .unwrap()
        .unwrap()
        .revision
        .get()
}

#[test]
fn native_stop_closes_open_snapshots_and_joins_owned_reads() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let mut follower = live_log_follower(&runtime).await;
        let bus = Arc::downgrade(&runtime.inner.events);
        let storage = runtime.inner.storage.clone();
        storage.fail_next_read();
        drop(runtime.db_status(caller(), Origin::Local));
        while storage.read_fault_pending() {
            tokio::task::yield_now().await;
        }
        let snapshot = storage.read(caller()).await.unwrap();
        let status = runtime.db_status(caller(), Origin::Local);

        // A joined read parked while it holds its snapshot.
        let (entered, entry) = oneshot::channel();
        let (resume, parked) = oneshot::channel::<()>();
        let joined = runtime.read(caller(), |snapshot| {
            Box::pin(async move {
                entered.send(()).unwrap();
                parked.await.unwrap();
                snapshot.get(EntityKind::Task, TASK).await.is_err()
            })
        });
        entry.await.unwrap();

        // The engine has no parked db_status snapshot hook. Put a held reader
        // task into the same set to observe the actual join after SQLite closes.
        let (release, held) = oneshot::channel();
        let (finished, mut done) = oneshot::channel();
        runtime.inner.reads.lock().unwrap().spawn(async move {
            held.await.unwrap();
            finished.send(()).unwrap();
        });
        runtime.inner.events.emit(log_event("buffered at Stop"));
        #[cfg(target_os = "linux")]
        let status_hosts = {
            let mut hosts = Vec::new();
            for drop_reply in [false, true] {
                let (entered, entry) = oneshot::channel();
                let (release, held) = oneshot::channel::<()>();
                let (completed, done) = oneshot::channel();
                let request = runtime.status_with_host(
                    caller(),
                    Origin::Local,
                    Duration::from_secs(5),
                    Instant::now,
                    |_| async move {
                        entered.send(()).expect("observe the host entry");
                        held.await.expect("release the held host worker");
                        completed.send(()).expect("observe host settlement");
                    },
                );
                let request = if drop_reply {
                    drop(request);
                    None
                } else {
                    Some(request)
                };
                entry.await.expect("the host runs inside the owned read");
                hosts.push((request, release, done));
            }
            hosts
        };
        let mut stop = runtime.stop();
        assert!(
            follower.next().await.is_none(),
            "the seal wins over buffered events"
        );
        while storage.read(caller()).await.is_ok() {
            tokio::task::yield_now().await;
        }
        assert!(snapshot.get(EntityKind::Task, TASK).await.is_err());
        // Leave the task parked while a real wait drives the stop. The outer
        // timeout also bounds the fixture if storage never closes.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stop.wait())
                .await
                .is_err(),
            "stop returned before its read task ended"
        );
        release.send(()).unwrap();
        // The parked joined read alone still holds the stop.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stop.wait())
                .await
                .is_err(),
            "stop returned before its joined read ended"
        );
        resume.send(()).unwrap();
        #[cfg(target_os = "linux")]
        let status_hosts: Vec<_> = status_hosts
            .into_iter()
            .map(|(request, release, done)| {
                release.send(()).expect("Stop kept the host worker owned");
                (request, done)
            })
            .collect();
        assert!(stop.wait().await.is_ok());
        #[cfg(target_os = "linux")]
        for (request, mut done) in status_hosts {
            done.try_recv().expect("host settled before Stop finished");
            if let Some(request) = request {
                assert!(matches!(request.await, Err(NativeReadError::Stopping)));
            }
        }
        done.try_recv()
            .expect("owned reader ended before stop succeeded");
        assert!(
            joined.await.unwrap(),
            "the closed database answered a parked read"
        );
        DataDir::acquire(&root.path().join("data"), &tests::holder())
            .expect("the stop released the directory");
        assert!(bus.upgrade().is_none(), "the follower holds no bus sender");
        assert!(follower.next().await.is_none());
        match status.await {
            Ok(status) => assert_eq!(status.tasks, 0),
            Err(DbStatusError::Store(_)) => {}
            Err(error) => panic!("admitted read was refused: {error}"),
        }
    });
}

// The joined event reads and the joined export. Everything below is invented,
// written through storage, and dispatch is saved off and never asked for.

fn foreign() -> Caller {
    Caller {
        project: "synthetic-foreign".into(),
        ..caller()
    }
}

async fn save_off(storage: &SqliteStorage) {
    let saved = storage.saved_dispatch(caller()).unwrap();
    saved.save(false).await.unwrap();
}

async fn saved_dispatch(storage: &SqliteStorage) -> Option<bool> {
    let saved = storage.saved_dispatch(caller()).unwrap();
    saved.load().await.unwrap()
}

async fn create_task(storage: &SqliteStorage, id: &str, description: String) {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    task.description = description;
    task.status = TaskStatus::Todo;
    task.attempts = 0;
    task.assignee = None;
    task.workspace_mode = Some(WorkspaceMode::Shared);
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task))).map(|_| ())
        })
        .await
        .unwrap();
}

/// A ready task and an idle local agent: work that could be given out.
async fn seed_ready_work(storage: &SqliteStorage) {
    create_task(storage, READY, "synthetic ready work".into()).await;
    let mut agent = orch_core::test_support::make_agent();
    agent.id = AGENT.into();
    agent.adapter = "shell".into();
    agent.status = AgentStatus::Idle;
    agent.current_task = None;
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.create(Entity::Agent(Box::new(agent))).map(|_| ())
        })
        .await
        .unwrap();
}

/// Every task and agent record, whole, with its revision and position.
async fn records(storage: &SqliteStorage) -> Vec<Record> {
    let view = storage.read(caller()).await.unwrap();
    let tasks = Filter::Tasks {
        status: None,
        goal: None,
    };
    let mut records = Vec::new();
    for filter in [tasks, Filter::Agents] {
        let page = view.list(&filter, &PageRequest::default()).await.unwrap();
        records.extend(page.items);
    }
    records
}

fn without_task(mut records: Vec<Record>, id: &str) -> Vec<Record> {
    records.retain(|record| !matches!(&record.entity, Entity::Task(task) if task.id == id));
    records
}

async fn run_ids(storage: &SqliteStorage, caller: Caller) -> Vec<String> {
    let view = storage.read(caller).await.unwrap();
    let runs = Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    };
    let runs = view.list(&runs, &PageRequest::default()).await.unwrap();
    runs.items
        .into_iter()
        .map(|record| match record.entity {
            Entity::Run(run) => run.id,
            other => panic!("not a run: {other:?}"),
        })
        .collect()
}

async fn assert_no_claim_or_intent(storage: &SqliteStorage, caller: Caller) {
    let view = storage.read(caller).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty());
    assert!(view.read_pending_intents(0, 16).await.unwrap().is_empty());
}

/// The change that a claim would count, written through storage. It shows that
/// the record comparison can fail.
async fn count_an_attempt(storage: &SqliteStorage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Task, READY)?.expect("seeded task");
            let Entity::Task(mut task) = row.entity else {
                panic!("the seeded task changed kind");
            };
            task.attempts += 1;
            unit.update(Entity::Task(task), row.revision).map(|_| ())
        })
        .await
        .unwrap();
}

fn event(seq: u64, text: &str) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: OLD_FINISH.into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!({ "text": text }),
        },
    }
}

/// Stores a terminal run bound to its claim and releases its lease after writing
/// the events and gap in the same transaction.
async fn seed_run(
    storage: &SqliteStorage,
    caller: Caller,
    id: &str,
    status: RunStatus,
    finished_at: &str,
    events: Vec<SequencedEvent>,
    gap: Option<EventGap>,
) -> Lease {
    let mut run = orch_core::test_support::make_run();
    run.id = id.into();
    run.task_id = format!("tsk_of_{id}");
    run.agent_id = format!("agt_of_{id}");
    run.error = (status == RunStatus::Failed).then(|| "synthetic foreign failure".into());
    run.status = status;
    run.finished_at = Some(finished_at.into());
    storage
        .transaction(caller, Lane::Entities, move |unit| {
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("fresh seeded claim is blocked");
            };
            unit.append_events(&lease.run, &lease.lineage, lease.epoch, &events)?;
            if let Some(gap) = gap {
                unit.record_event_gap(&lease.run, gap.after_seq, gap.dropped)?;
            }
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(lease)
        })
        .await
        .unwrap()
}

async fn run_record(storage: &SqliteStorage, caller: Caller, id: &str) -> Record {
    let view = storage.read(caller).await.unwrap();
    view.get(EntityKind::Run, id)
        .await
        .unwrap()
        .expect("seeded run")
}

async fn assert_usage_survives(
    storage: &SqliteStorage,
    usage: &RunUsage,
    old_run: &Record,
    foreign_run: &Record,
    when: &str,
) {
    let served = storage.read(caller()).await.unwrap();
    let other = storage.read(foreign()).await.unwrap();
    let unknown = RunUsage::default();
    for (view, id, expected) in [
        (served.as_ref(), OLD_RUN, Some(usage)),
        (served.as_ref(), RECENT_RUN, Some(&unknown)),
        (served.as_ref(), ABSENT_RUN, None),
        (other.as_ref(), OLD_RUN, Some(&unknown)),
        (other.as_ref(), RECENT_RUN, None),
    ] {
        assert_eq!(
            view.read_run_usage(id).await.unwrap().as_ref(),
            expected,
            "usage for {id} {when}"
        );
    }
    for (view, expected) in [(served, old_run), (other, foreign_run)] {
        assert_eq!(
            view.get(EntityKind::Run, OLD_RUN).await.unwrap().as_ref(),
            Some(expected),
            "terminal run record {when}"
        );
        assert_eq!(
            view.read_totals().await.unwrap(),
            ProjectTotals::default(),
            "totals {when}"
        );
    }
}

/// What one snapshot says about a run's events.
#[derive(Debug, PartialEq)]
struct Seen {
    from_start: Vec<SequencedEvent>,
    after_first: Vec<SequencedEvent>,
    last: EventTail,
}

async fn seen(
    storage: &SqliteStorage,
    caller: Caller,
    run: &str,
) -> orch_core::store::Result<Seen> {
    let view = storage.read(caller).await?;
    Ok(Seen {
        from_start: view.read_events(run, 0, 10).await?,
        after_first: view.read_events(run, 1, 10).await?,
        last: read_event_tail_with_gaps(view.as_ref(), run, 1).await?,
    })
}

#[derive(Debug)]
struct PruneClock;

impl Clock for PruneClock {
    fn now_ms(&self) -> i64 {
        PRUNE_NOW_MS
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(PRUNE_NOW_MS)
    }
}

#[test]
fn seeded_event_reads_survive_a_joined_drain_and_prune_only_the_eligible_run() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let storage = runtime.inner.storage.clone();
        save_off(&storage).await;
        seed_ready_work(&storage).await;
        let seeded = records(&storage).await;

        // Stored out of order, with a gap between the two.
        let gap = EventGap {
            after_seq: 1,
            dropped: 2,
        };
        let old = vec![event(4, "fourth"), event(1, "first")];
        let lease = seed_run(
            &storage,
            caller(),
            OLD_RUN,
            RunStatus::Succeeded,
            OLD_FINISH,
            old,
            Some(gap),
        )
        .await;
        let recent = vec![event(1, "recent")];
        seed_run(
            &storage,
            caller(),
            RECENT_RUN,
            RunStatus::Succeeded,
            RECENT_FINISH,
            recent,
            None,
        )
        .await;
        // The same run ID in another project, old enough to meet failed retention.
        let other = vec![event(1, "foreign")];
        seed_run(
            &storage,
            foreign(),
            OLD_RUN,
            RunStatus::Failed,
            "2025-01-01T00:00:00Z",
            other,
            None,
        )
        .await;
        let foreign_run = run_record(&storage, foreign(), OLD_RUN).await;
        let before = run_record(&storage, caller(), OLD_RUN).await;
        assert_eq!(before.revision.get(), 1);
        let usage = RunUsage {
            tokens_input: Some(17),
            tokens_output: Some(0),
            tokens_cache_read: Some(4),
            model: Some("synthetic-reported-model".into()),
            ..Default::default()
        };
        let finish = RunFinish {
            run: lease.run,
            lineage: lease.lineage,
            epoch: lease.epoch,
            outcome: RunOutcome {
                status: RunStatus::Failed,
                finished_at: RECENT_FINISH.into(),
                error: Some("synthetic late failure".into()),
                error_kind: None,
                tokens: None,
            },
            usage: usage.clone(),
            result: None,
            task: None,
            agent: None,
            retry: None,
            totals: TotalsDelta {
                runs: 1,
                tokens_input: Some(17),
                tokens_output: Some(0),
                tokens_cache_read: Some(4),
                ..Default::default()
            },
            remove_workspace: false,
        };
        let outcome = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.finish_run(&finish, PRUNE_NOW_MS)
            })
            .await
            .unwrap();
        let FinishOutcome::RunOnly {
            run: old_run,
            wrote: RunOnlyWrite::Usage,
        } = outcome
        else {
            panic!("expected a run-only usage write, got {outcome:?}");
        };
        assert_eq!(old_run.entity, before.entity);
        assert_eq!(old_run.position, before.position);
        assert_eq!(old_run.revision.get(), 2);
        assert_eq!(records(&storage).await, seeded);
        assert_eq!(run_ids(&storage, caller()).await, [OLD_RUN, RECENT_RUN]);
        assert_no_claim_or_intent(&storage, caller()).await;
        assert_no_claim_or_intent(&storage, foreign()).await;
        assert!(runtime.inner.work.is_idle());
        let expected = Seen {
            from_start: vec![event(1, "first"), event(4, "fourth")],
            after_first: vec![event(4, "fourth")],
            last: EventTail {
                events: vec![event(4, "fourth")],
                gaps: vec![gap],
            },
        };

        // The retained drain reads only once the stop is already waiting for it.
        let (release, held) = oneshot::channel();
        let (entered, entry) = oneshot::channel();
        let (report_read, read) = oneshot::channel();
        *runtime.retained_drain.lock().await = Some(tokio::spawn(async move {
            entered.send(()).unwrap();
            held.await.unwrap();
            let events = seen(&storage, caller(), OLD_RUN).await;
            let view = storage.read(caller()).await.unwrap();
            let usage = view.read_run_usage(OLD_RUN).await.unwrap();
            drop(view);
            let _ = report_read.send((events, usage));
            drop(storage);
            Report::workspace_pending(vec![DRAINED.into()])
        }));
        let mut stop = runtime.stop();
        entry.await.unwrap();
        // The wait also lets the stop's own task run up to the held drain.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stop.wait())
                .await
                .is_err(),
            "stop returned before its retained drain ended"
        );
        release.send(()).unwrap();
        let (during, during_usage) = read.await.expect("the drain ran to its read");
        assert_eq!(during.expect("storage was open for the drain"), expected);
        assert_eq!(during_usage.as_ref(), Some(&usage));
        let report = stop.wait().await.as_ref().expect("the joined stop");
        assert_eq!(report.workspace_outstanding, [DRAINED]);

        // One attempt: nothing still holds the directory.
        let data = DataDir::acquire(&root.path().join("data"), &tests::holder())
            .expect("the stopped owner released its directory");
        let options = StorageOptions {
            clock: Arc::new(PruneClock),
            ..Default::default()
        };
        let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
        assert_eq!(
            seen(&storage, caller(), OLD_RUN).await.unwrap(),
            expected,
            "the stop or the reopen changed the events"
        );
        assert_eq!(records(&storage).await, seeded);
        assert_eq!(run_ids(&storage, caller()).await, [OLD_RUN, RECENT_RUN]);
        assert_no_claim_or_intent(&storage, caller()).await;
        let recent_before = seen(&storage, caller(), RECENT_RUN).await.unwrap();
        assert_eq!(recent_before.from_start, [event(1, "recent")]);
        let foreign_before = seen(&storage, foreign(), OLD_RUN).await.unwrap();
        assert_eq!(foreign_before.from_start, [event(1, "foreign")]);
        assert_usage_survives(&storage, &usage, &old_run, &foreign_run, "after reopen").await;

        let pruned = storage
            .prune_retained_run_events(caller(), Some(90), Some(365))
            .await
            .unwrap();
        assert_eq!(pruned, (1, 2), "(runs, events)");
        assert_eq!(
            seen(&storage, caller(), OLD_RUN).await.unwrap(),
            Seen {
                from_start: vec![],
                after_first: vec![],
                last: EventTail {
                    events: vec![],
                    gaps: vec![gap],
                },
            }
        );
        assert_eq!(
            seen(&storage, caller(), RECENT_RUN).await.unwrap(),
            recent_before
        );
        assert_eq!(
            seen(&storage, foreign(), OLD_RUN).await.unwrap(),
            foreign_before
        );
        assert_eq!(run_ids(&storage, caller()).await, [OLD_RUN, RECENT_RUN]);
        assert_eq!(run_ids(&storage, foreign()).await, [OLD_RUN]);
        assert_usage_survives(&storage, &usage, &old_run, &foreign_run, "after prune").await;
        assert_eq!(records(&storage).await, seeded);
        count_an_attempt(&storage).await;
        assert_ne!(records(&storage).await, seeded);
        storage.close().await.unwrap();
    });
}

/// The members of a packed archive, read without Orch's own reader: the narrow
/// `ustar` profile of the spec, ended by zero blocks.
fn tar_members(mut rest: &[u8]) -> Vec<(String, u8, &[u8])> {
    let text = |field: &[u8]| {
        let field = field.split(|&byte| byte == 0).next().unwrap();
        String::from_utf8(field.to_vec()).unwrap()
    };
    let mut members = Vec::new();
    loop {
        let (header, after) = rest.split_at(512);
        if header.iter().all(|&byte| byte == 0) {
            assert!(rest.len() >= 1024 && rest.iter().all(|&byte| byte == 0));
            return members;
        }
        assert_eq!(&header[257..263], b"ustar\0");
        let size = usize::from_str_radix(text(&header[124..136]).trim(), 8).unwrap();
        members.push((text(&header[..100]), header[156], &after[..size]));
        rest = &after[size.next_multiple_of(512)..];
    }
}

fn entries(directory: &Path) -> Vec<String> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

#[test]
fn a_live_joined_owner_exports_its_snapshot_and_leaves_the_seeded_records_unchanged() {
    within_bound(EXPORT_BOUND, || async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let storage = runtime.inner.storage.clone();
        save_off(&storage).await;
        seed_ready_work(&storage).await;
        // Too long to be stored inline, so the archive has to carry a blob.
        create_task(&storage, LONG, "x".repeat(65_537)).await;
        let seeded = records(&storage).await;

        // The catalogue row that names the caller's project. The export refuses
        // a source that does not belong to it.
        let directory = runtime.inner.directory.upgrade().expect("a live owner");
        open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute(
                "INSERT INTO projects VALUES ('synthetic-stop','synthetic-stop','synthetic','active',0,1)",
                [],
            )
            .unwrap();
        // Released here, or the stop would find the directory still held.
        drop(directory);

        let out = root.path().join("out");
        std::fs::create_dir(&out).unwrap();
        let to = out.join("export.tar");
        let workspaces = root.path().join(".orchestry/workspaces");
        std::fs::create_dir_all(&workspaces).unwrap();
        let workspaces = ConfinedDir::open(&workspaces).unwrap();
        let backups = root.path().join("data/backups");

        // The export runs on the live owner's storage and is held at its notice.
        let (notice, noticed) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let exporting = tokio::task::spawn_blocking({
            let storage = storage.clone();
            let to = to.clone();
            move || {
                let exclusion = DeletionExclusion::default();
                storage.export_to(
                    caller(),
                    &exclusion,
                    GENERATION,
                    &workspaces,
                    &to,
                    move |line| {
                        let _ = notice.send(line.to_owned());
                        held.recv_timeout(BOUND).map_err(std::io::Error::other)
                    },
                )
            }
        });
        let Ok(line) = noticed.await else {
            panic!("the export gave no notice: {:?}", exporting.await);
        };
        assert_eq!(line, EXPORT_NOTICE);
        assert!(entries(&backups).is_empty() && entries(&out).is_empty());

        // Committed after the notice and before the copy, so the archive owes it.
        create_task(&storage, DURING, "synthetic work during export".into()).await;
        let at_snapshot = records(&storage).await;
        let session = storage
            .transaction(caller(), Lane::Maintenance, |unit| {
                unit.get_restart_session()
            })
            .await
            .unwrap()
            .expect("a started owner has a restart session");
        release.send(()).unwrap();
        let report = exporting.await.unwrap().expect("a healthy export");

        let archive = std::fs::read(&to).unwrap();
        let file = std::fs::metadata(&to).unwrap();
        assert_eq!(
            (file.len(), file.mode() & 0o7777, file.nlink()),
            (report.bytes, 0o600, 1)
        );
        // The temporary backup stays only where durability is unproven.
        match &report.backup {
            ExportBackup::Removed => assert!(entries(&backups).is_empty()),
            ExportBackup::Retained { name } => {
                assert!(name.ends_with("-export"), "{name}");
                assert_eq!(entries(&backups), std::slice::from_ref(name));
            }
            other => panic!("the export did not settle: {other:?}"),
        }

        // The owner keeps working, and the finished archive does not follow it.
        create_task(&storage, AFTER, "synthetic work after export".into()).await;
        let status = runtime.db_status(caller(), Origin::Local).await.unwrap();
        assert_eq!(status.tasks, 4);
        assert_eq!(std::fs::read(&to).unwrap(), archive);
        let live = without_task(records(&storage).await, AFTER);
        assert_eq!(live, at_snapshot);
        assert_eq!(without_task(live, DURING), seeded);
        assert_eq!(saved_dispatch(&storage).await, Some(false));
        assert!(run_ids(&storage, caller()).await.is_empty());
        assert_no_claim_or_intent(&storage, caller()).await;
        assert!(runtime.inner.work.is_idle());
        let before_change = records(&storage).await;
        count_an_attempt(&storage).await;
        assert_ne!(records(&storage).await, before_change);

        // The export has ended, so the stop leaves the directory free at once.
        drop(storage);
        assert_eq!(
            runtime.stop().wait().await,
            &Ok(NativeShutdown {
                completed: 0,
                failed: 0,
                restart_remaining: 0,
                workspace_outstanding: vec![],
            })
        );
        let data = DataDir::acquire(&root.path().join("data"), &tests::holder())
            .expect("the stopped owner released its directory");

        // The manifest comes first and names every other file by size and hash.
        let members = tar_members(&archive);
        let (first, _, manifest) = &members[0];
        assert_eq!(first, "manifest.json");
        assert_eq!(BlobHash::of(manifest), report.manifest_sha256);
        let manifest: serde_json::Value = serde_json::from_slice(manifest).unwrap();
        let by_name: BTreeMap<&str, (u8, &[u8])> = members
            .iter()
            .map(|(name, kind, bytes)| (name.as_str(), (*kind, *bytes)))
            .collect();
        assert_eq!(by_name.len(), members.len(), "a member appears twice");
        let mut owed: BTreeSet<&str> =
            ["manifest.json", "blobs/", "blobs/sha256/", "repos/"].into();
        let mut blobs = BTreeSet::new();
        for row in manifest["files"].as_array().unwrap() {
            let name = row["name"].as_str().unwrap();
            let sha256 = row["sha256"].as_str().unwrap();
            let (kind, bytes) = by_name[name];
            assert_eq!(
                (kind, bytes.len() as u64, BlobHash::of(bytes).to_string()),
                (b'0', row["size"].as_u64().unwrap(), sha256.to_owned()),
                "{name}"
            );
            owed.insert(name);
            if name != "orch.db" {
                assert_eq!(name[19..], *sha256, "{name}");
                owed.extend([&name[..16], &name[..19]]);
                blobs.insert(sha256);
            }
        }
        assert_eq!(by_name.keys().copied().collect::<BTreeSet<_>>(), owed);
        assert!(
            by_name
                .iter()
                .filter(|(name, _)| name.ends_with('/'))
                .all(|(_, (kind, bytes))| (*kind, bytes.len()) == (b'5', 0))
        );
        let stored: String = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .unwrap()
            .query_row(
                "SELECT coalesce(group_concat(sha256, ' '), '') FROM blobs",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!blobs.is_empty(), "the long description was not a blob");
        assert_eq!(blobs, stored.split_whitespace().collect::<BTreeSet<_>>());

        // A readback into a second scratch directory, never a restore: no owner
        // is started on this copy.
        let readback = root.path().join("readback");
        let copy = DataDir::acquire(&readback, &tests::holder()).unwrap();
        for (name, kind, bytes) in &members {
            if *kind != b'0' || name == "manifest.json" {
                continue;
            }
            let path = readback.join(name);
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(path.parent().unwrap())
                .unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .unwrap()
                .write_all(bytes)
                .unwrap();
        }
        let copy = SqliteStorage::open(Arc::new(copy), StorageOptions::default()).unwrap();
        assert_eq!(records(&copy).await, at_snapshot);
        assert_eq!(saved_dispatch(&copy).await, Some(false));
        let copied_session = copy
            .transaction(caller(), Lane::Maintenance, |unit| {
                unit.get_restart_session()
            })
            .await
            .unwrap();
        assert_eq!(copied_session, Some(session));
        assert!(run_ids(&copy, caller()).await.is_empty());
        assert_no_claim_or_intent(&copy, caller()).await;
        copy.close().await.unwrap();
    });
}

#[test]
fn a_joined_export_refuses_live_check_damage_and_keeps_seeded_evidence() {
    within_bound(EXPORT_BOUND, || async {
        const PROBE: &str = "tsk_export_probe";
        const CANARY: &[u8] = b"synthetic archive sibling";
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let storage = runtime.inner.storage.clone();
        save_off(&storage).await;
        seed_ready_work(&storage).await;
        let seeded = records(&storage).await;
        assert_eq!(seeded.len(), 2);
        assert_eq!(storage.failure_state().failure(), None);
        let status = runtime.db_status(caller(), Origin::Local).await.unwrap();
        assert_eq!(status.tasks, 1);
        assert_eq!(records(&storage).await, seeded);
        assert_eq!(saved_dispatch(&storage).await, Some(false));
        assert!(run_ids(&storage, caller()).await.is_empty());
        assert_no_claim_or_intent(&storage, caller()).await;

        let out = root.path().join("out");
        std::fs::DirBuilder::new().mode(0o700).create(&out).unwrap();
        let to = out.join("export.tar");
        let sibling = out.join("incumbent");
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&sibling)
            .unwrap()
            .write_all(CANARY)
            .unwrap();
        let sibling_mode = std::fs::metadata(&sibling).unwrap().mode() & 0o7777;
        let workspaces = root.path().join(".orchestry/workspaces");
        std::fs::create_dir_all(&workspaces).unwrap();
        let workspaces = ConfinedDir::open(&workspaces).unwrap();
        let data_path = root.path().join("data");
        let backups = data_path.join("backups");
        let initial_backups = entries(&backups);
        assert_eq!(entries(&out), ["incumbent"]);
        assert!(!to.exists());

        let durable_rows = |db: &ConnectionHandle<'_>| {
            let task = db
                .query_row(
                    "SELECT t.position,t.revision,d.detail
                       FROM tasks t JOIN task_details d
                         ON t.project_id=d.project_id AND t.id=d.task_id
                      WHERE t.project_id='synthetic-stop' AND t.id=?1",
                    [READY],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    },
                )
                .unwrap();
            let agent = db
                .query_row(
                    "SELECT position,revision,status,current_task FROM agents
                      WHERE project_id='synthetic-stop' AND id_form=0 AND id=?1",
                    [AGENT],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .unwrap();
            (task, agent)
        };
        let ttl = |db: &ConnectionHandle<'_>| {
            db.query_row(
                "SELECT ttl_ms FROM context_entries
                  WHERE project_id='synthetic-stop' AND key_form=0 AND key='row10_damage'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
        };
        let quick_check = |db: &ConnectionHandle<'_>| {
            db.query_row("PRAGMA main.quick_check(1)", [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap()
        };
        let directory = runtime.inner.directory.upgrade().expect("a live owner");
        let writer =
            open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        writer
            .execute(
                "INSERT INTO projects VALUES ('synthetic-stop','synthetic-stop','synthetic','active',0,1)",
                [],
            )
            .unwrap();
        assert_eq!(
            writer
                .execute(
                    "INSERT INTO context_entries
                        (project_id,key,value,set_by_kind,set_by_identity,ttl_ms,position,revision)
                     VALUES ('synthetic-stop','row10_damage','invented','owner','synthetic-owner',5,0,1)",
                    [],
                )
                .unwrap(),
            1
        );
        assert_eq!(ttl(&writer), 5);
        assert_eq!(quick_check(&writer), "ok");
        let durable_before = durable_rows(&writer);

        let (notice, noticed) = oneshot::channel();
        let (release, held) = std::sync::mpsc::sync_channel::<()>(1);
        let exporting = tokio::task::spawn_blocking({
            let storage = storage.clone();
            let to = to.clone();
            move || {
                storage.export_to(
                    caller(),
                    &DeletionExclusion::default(),
                    GENERATION,
                    &workspaces,
                    &to,
                    move |line| {
                        notice
                            .send(line.to_owned())
                            .map_err(|_| std::io::Error::other("export notice receiver dropped"))?;
                        held.recv_timeout(BOUND).map_err(std::io::Error::other)
                    },
                )
            }
        });
        let Ok(line) = noticed.await else {
            panic!("the export gave no notice: {:?}", exporting.await);
        };
        assert_eq!(line, EXPORT_NOTICE);
        assert_eq!(entries(&backups), initial_backups);
        assert_eq!(entries(&out), ["incumbent"]);

        // Commit one invalid CHECK value while the live source is still unpinned.
        writer
            .pragma_update(None, "ignore_check_constraints", true)
            .unwrap();
        let changed = writer.execute(
            "UPDATE context_entries SET ttl_ms=-1
              WHERE project_id='synthetic-stop' AND key_form=0 AND key='row10_damage' AND ttl_ms=5",
            [],
        );
        writer
            .pragma_update(None, "ignore_check_constraints", false)
            .unwrap();
        assert_eq!(changed.unwrap(), 1);
        assert_eq!(ttl(&writer), -1);
        assert_eq!(
            quick_check(&writer),
            "CHECK constraint failed in context_entries"
        );
        drop(writer);
        drop(directory);
        assert_eq!(storage.failure_state().failure(), None);
        release.send(()).unwrap();

        let refusal = exporting
            .await
            .unwrap()
            .expect_err("the live source is damaged");
        assert_eq!(
            refusal,
            ExportRefused {
                why: ExportRefusal::Unavailable,
                backup_removed: true,
                backup_name: None,
            }
        );
        assert_eq!(
            refusal.why.to_string(),
            "export refused: storage is unavailable"
        );
        let failure = storage
            .failure_state()
            .failure()
            .expect("export latched live damage");
        assert_eq!(failure.source, FailureSource::Tool);
        assert_eq!(
            failure.causes,
            [(Role::Operation, FatalCause::SqliteCorrupt)]
        );

        let denied = storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = PROBE.into();
                unit.create(Entity::Task(Box::new(task))).map(|_| ())
            })
            .await
            .expect_err("the damaged storage refused a benign write");
        assert!(
            matches!(&denied, StoreError::Backend(error) if error.to_string() == "storage_unavailable"),
            "{denied:?}"
        );
        assert_eq!(
            records(&storage).await,
            seeded,
            "including absence of the probe"
        );
        assert_eq!(saved_dispatch(&storage).await, Some(false));
        assert!(run_ids(&storage, caller()).await.is_empty());
        assert_no_claim_or_intent(&storage, caller()).await;
        // The live check precedes the first backup step. These inventories
        // separately check that the refusal leaves no staged or final output.
        assert_eq!(entries(&backups), initial_backups);
        assert_eq!(entries(&out), ["incumbent"]);
        assert!(!to.exists());
        assert_eq!(std::fs::read(&sibling).unwrap(), CANARY);
        assert_eq!(
            std::fs::metadata(&sibling).unwrap().mode() & 0o7777,
            sibling_mode
        );

        drop(storage);
        let mut stop = runtime.stop();
        let expected = Ok(NativeShutdown {
            completed: 0,
            failed: 0,
            restart_remaining: 0,
            workspace_outstanding: vec![],
        });
        assert_eq!(stop.wait().await, &expected);
        assert_eq!(stop.wait().await, &expected);
        let mut holder = tests::holder();
        holder.started_at = "synthetic-after-export".into();
        let data = DataDir::acquire(&data_path, &holder).expect("the stop released the directory");
        let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        assert_eq!(
            ttl(&reader),
            -1,
            "the refused export preserved the damaged source"
        );
        assert_eq!(durable_rows(&reader), durable_before);
    });
}

fn log_event(reason: &str) -> orch_domain::OrchestratorEvent {
    orch_domain::OrchestratorEvent::OrchestratorShutdown {
        reason: reason.into(),
    }
}

/// Observe from the already open Stop fixture, without a second runtime.
async fn live_log_follower(runtime: &NativeRuntime) -> NativeEvents {
    let bus = &runtime.inner.events;
    let before = bus.subscriber_count();
    let mut other = caller();
    other.project = "synthetic-other".into();
    assert!(matches!(
        runtime.follow_events(&other),
        Err(NativeReadError::NotPermitted)
    ));
    assert_eq!(bus.subscriber_count(), before);

    bus.emit(log_event("before the subscription"));
    let mut follower = runtime.follow_events(&caller()).expect("follower admitted");
    assert_eq!(bus.subscriber_count(), before + 1);
    let first = log_event("first live event");
    let second = log_event("second live event");
    bus.emit(first.clone());
    bus.emit(second.clone());
    assert_eq!(follower.next().await.as_deref(), Some(&first));
    assert_eq!(follower.next().await.as_deref(), Some(&second));
    follower
}

#[test]
fn native_idle_log_observation_ends_when_its_bus_is_dropped_without_a_seal() {
    with_stop_test_runtime(|| async {
        let root = tests::fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).expect("an invented project");
        let bus = EventBus::new();
        let work = Arc::new(SpawnWork::default());
        let mut follower = NativeEvents {
            events: bus.subscribe(),
            work: work.clone(),
        };
        drop(bus);
        assert!(follower.next().await.is_none());
        assert!(!work.is_sealed());
    });
}

fn verify_options() -> orch_infra::sqlite::VerifyOptions {
    orch_infra::sqlite::VerifyOptions {
        quick: true,
        blobs: false,
        deadline: std::time::Instant::now() + BOUND,
        rows_per_walk: 1_000_000,
    }
}

async fn assert_dropped_verify_reply_keeps_the_slot(runtime: &NativeRuntime) {
    let (entered, entry) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (settled, cancellation) = oneshot::channel();
    runtime
        .inner
        .storage
        .before_next_verified_facts_cancellable(move |cancel| {
            entered.send(()).unwrap();
            held.recv_timeout(BOUND).unwrap();
            settled.send(cancel.is_cancelled()).unwrap();
        });
    let first = runtime.verify_database(caller(), verify_options());
    entry.await.unwrap();
    drop(first);
    let (entered, later_entry) = oneshot::channel();
    runtime.inner.storage.before_next_verified_facts(move || {
        entered.send(()).unwrap();
    });
    let overloaded = runtime
        .verify_database(caller(), verify_options())
        .await
        .expect_err("the dropped reply still owns the verification slot");
    let NativeReadError::Store(StoreError::Backend(error)) = overloaded else {
        panic!("unexpected verification refusal: {overloaded:?}");
    };
    assert_eq!(error.to_string(), "overloaded");
    release.send(()).unwrap();
    assert!(
        !cancellation.await.unwrap(),
        "a dropped reply does not cancel the worker"
    );

    // Wait for the retained job to release the slot before asking again.
    drop(runtime.inner.database_walk.acquire().await.unwrap());
    runtime
        .verify_database(caller(), verify_options())
        .await
        .unwrap();
    later_entry
        .await
        .expect("only the recovered call reached the worker");
}

async fn stop_with_parked_verification(
    runtime: NativeRuntime,
    root: &Path,
    allow_drain: oneshot::Sender<()>,
    allow_transitions: impl Future<Output = ()>,
) -> NativeShutdown {
    use orch_core::store::wal::WalStore;

    let storage = runtime.inner.storage.clone();
    let handle = tokio::runtime::Handle::current();
    let (entered, entry) = oneshot::channel();
    let (signalled, cancelled) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    storage.before_next_verified_facts_cancellable(move |cancel| {
        entered.send(()).unwrap();
        handle.block_on(async {
            tokio::time::timeout(BOUND, cancel.cancelled())
                .await
                .unwrap();
        });
        signalled.send(()).unwrap();
        held.recv_timeout(BOUND).unwrap();
    });

    let read = runtime.verify_database(caller(), verify_options());
    entry.await.unwrap();
    let owner = Arc::downgrade(&runtime.inner);
    let admitted = tokio::time::Instant::now();
    runtime.seal(admitted);
    assert!(matches!(
        runtime.write(caller(), insert_task(AFTER)).await,
        Err(NativeReadError::Stopping)
    ));
    let mut stop = runtime.stop_admitted(admitted);
    allow_transitions.await;
    cancelled
        .await
        .expect("seal cancels a verification before storage close");
    storage
        .wal_backlog(caller())
        .expect("the drain is still parked before close");
    assert!(futures::poll!(Box::pin(stop.wait()).as_mut()).is_pending());
    allow_drain.send(()).unwrap();
    // The current-thread driver takes the read set only after close returns.
    // The held worker is still in that set until the driver takes ownership.
    loop {
        let reads_taken = owner
            .upgrade()
            .expect("Stop released its owner while the verification worker was held")
            .reads
            .lock()
            .expect("the read set is available")
            .is_empty();
        if reads_taken {
            break;
        }
        tokio::task::yield_now().await;
    }
    {
        let wait = stop.wait();
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
    }
    assert!(matches!(
        DataDir::acquire(&root.join("data"), &tests::holder()),
        Err(DataDirError::Held(_))
    ));

    release.send(()).unwrap();
    let verified = read.await.unwrap();
    assert_eq!(
        verified.verification.stop(),
        Some(orch_infra::sqlite::VerifyStop::Cancelled)
    );
    // The facts hook parks after the walk has finished.
    assert!(verified.verification.pending().is_empty());
    drop(storage);
    let report = stop.wait().await.as_ref().unwrap().clone();
    DataDir::acquire(&root.join("data"), &tests::holder()).unwrap();
    report
}

/// A running owner answers `None` until a tick is held, then a copy of it, to
/// its own project alone. Nothing records a tick yet, so the private field is
/// written here, and it stays written.
fn assert_last_tick_reads_the_held_sample(runtime: &NativeRuntime) {
    let read = runtime.last_tick(&caller()).expect("the owner is running");
    assert_eq!(read, None);

    let sample = TickSample {
        duration: Duration::from_millis(25),
        open_tasks: OpenTasks::count(&[]),
    };
    *runtime
        .inner
        .last_tick
        .lock()
        .expect("nothing else holds the sample") = Some(sample.clone());
    for _ in 0..2 {
        let read = runtime.last_tick(&caller()).expect("the owner is running");
        assert_eq!(read, Some(sample.clone()));
    }
    let other = Caller {
        project: "other-synthetic-project".into(),
        ..caller()
    };
    assert!(matches!(
        runtime.last_tick(&other),
        Err(NativeReadError::NotPermitted)
    ));
}

async fn assert_closed_store_error_parity(runtime: &NativeRuntime) {
    use orch_core::store::wal::WalStore;

    let storage = &runtime.inner.storage;
    storage.close().await.unwrap();
    let options = verify_options();
    let status = storage.wal_backlog(caller()).unwrap_err();
    #[cfg(target_os = "linux")]
    {
        let report = runtime
            .status_with_host(
                caller(),
                Origin::Local,
                Duration::from_secs(5),
                Instant::now,
                |_| -> std::future::Ready<()> {
                    panic!("closed storage cannot start the host supplier")
                },
            )
            .await;
        assert!(matches!(
            (report, &status),
            (
                Err(NativeReadError::Store(StoreError::Backend(actual))),
                StoreError::Backend(expected),
            ) if actual.to_string() == expected.to_string()
        ));
    }
    let verify = storage
        .verified_status(caller(), &caller().project, options)
        .await
        .unwrap_err();
    let wal = storage
        .wal_figures(caller())
        .expect_err("closed storage refuses WAL figures");

    for (joined, standalone) in [
        (
            runtime.database_records(caller()).await.unwrap_err(),
            status,
        ),
        (
            runtime
                .verify_database(caller(), options)
                .await
                .unwrap_err(),
            verify,
        ),
        (
            runtime
                .wal_figures(&caller())
                .expect_err("unsealed owner surfaces the closed storage error"),
            wal,
        ),
    ] {
        let (NativeReadError::Store(StoreError::Backend(joined)), StoreError::Backend(standalone)) =
            (joined, standalone)
        else {
            panic!("closure of storage must remain a backend error");
        };
        assert_eq!(joined.to_string(), standalone.to_string());
    }
    runtime.inner.work.seal();
    assert!(matches!(
        runtime.wal_figures(&caller()),
        Err(NativeReadError::Stopping)
    ));
    // The project is refused first: a sealed owner tells another one nothing.
    let other = Caller {
        project: "other-synthetic-project".into(),
        ..caller()
    };
    assert!(matches!(
        runtime.wal_figures(&other),
        Err(NativeReadError::NotPermitted)
    ));
}

impl Inactive {
    pub(crate) fn held_for_worker_stop_test(&self) -> &LinuxHeldProcessManager {
        &self.held
    }
}

// E846: what a stop owes the output of a run that is still being collected.
//
// The test is the collector. Its run is claimed in storage with no task or
// agent behind it, so nothing can be given out, and it is held in the
// storage's one event custody, which is what a retained collector wraps. The
// cases that need a worker of the engine's own are in `hosted_dispatch`.

const CUT_RUN: &str = "run_collected_at_stop";

async fn claimed_collector(storage: &SqliteStorage) -> CustodyClaim {
    let mut run = orch_core::test_support::make_run();
    run.id = CUT_RUN.into();
    run.task_id = format!("tsk_of_{CUT_RUN}");
    run.agent_id = format!("agt_of_{CUT_RUN}");
    run.status = RunStatus::Running;
    run.finished_at = None;
    let lease = storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("fresh invented claim is blocked");
            };
            Ok(lease)
        })
        .await
        .expect("claim the invented run");
    storage
        .custody_owner()
        .expect("the storage's event custody")
        .claim(&caller(), &lease, 0)
        .expect("take custody of the invented run")
}

/// Number the collector's next line, store its row and give the number back.
async fn keep_line(collector: &mut CustodyClaim, text: &str) -> u64 {
    let seq = collector.number().expect("custody still numbers output");
    collector
        .rows(vec![event(seq, text)])
        .expect("custody takes the numbered row");
    collector.settled().await.expect("the row is settled");
    seq
}

/// Every stored row of the run as its number and text, read page by page.
async fn stored_rows(storage: &SqliteStorage, run: &str) -> Vec<(u64, String)> {
    let view = storage.read(caller()).await.expect("read the stored run");
    let mut rows: Vec<(u64, String)> = Vec::new();
    loop {
        let after = rows.last().map_or(0, |(seq, _)| *seq);
        let page = view
            .read_events(run, after, 100)
            .await
            .expect("read the run's rows");
        if page.is_empty() {
            return rows;
        }
        rows.extend(page.into_iter().map(|row| {
            let data = &row.event.data;
            let text = data
                .as_str()
                .map_or_else(|| data.to_string(), str::to_owned);
            (row.seq, text)
        }));
    }
}

/// Every number that a row or a gap of the run covers, in order, each as often
/// as it is covered.
async fn covered(storage: &SqliteStorage, run: &str) -> Vec<u64> {
    let mut numbers: Vec<u64> = stored_rows(storage, run)
        .await
        .into_iter()
        .map(|(seq, _)| seq)
        .collect();
    let view = storage.read(caller()).await.expect("read the stored run");
    for gap in view
        .read_event_gaps(run)
        .await
        .expect("read the run's gaps")
    {
        numbers.extend(gap.after_seq + 1..=gap.after_seq + gap.dropped);
    }
    numbers.sort();
    numbers
}

fn stop_record_path(root: &Path) -> PathBuf {
    root.join("data/spool/events-at-stop")
}

/// What the next start does to a stopped folder before anything is numbered,
/// by the same call as the product's build: a stop record becomes gap rows.
async fn recovered(root: &Path) -> SqliteStorage {
    let data = Arc::new(
        DataDir::acquire(&root.join("data"), &tests::holder())
            .expect("the stop released the invented data directory"),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("reopen stopped storage");
    SqliteStorage::recover_startup_event_gaps(data)
        .await
        .expect("recover the stop record");
    storage
}

/// Occupy the storage writer with one admitted write until `release` is sent
/// or dropped.
async fn hold_writer(runtime: &NativeRuntime) -> std::sync::mpsc::Sender<()> {
    let (entered, entry) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    {
        let held = runtime.write(
            caller(),
            Box::new(move |_| {
                entered.send(()).expect("report that the writer entered");
                // A dropped sender also releases the writer, so a failed
                // test does not leave it held.
                let _ = released.recv_timeout(EXPORT_BOUND);
                Ok(())
            }),
        );
        tokio::pin!(held);
        assert!(futures::poll!(held.as_mut()).is_pending());
    }
    entry.await.expect("the writer enters its transaction");
    release
}

/// E846 a. This is also the control for the order of the stop: it fails when
/// custody is stopped before the owners that still run have ended.
#[test]
fn stop_numbers_and_stores_a_line_that_arrives_while_an_owner_still_runs() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().expect("create the invented project");
        let runtime = open_with_worker(root.path(), caller()).await;
        let storage = runtime.inner.storage.clone();
        let mut collector = claimed_collector(&storage).await;
        assert_eq!(keep_line(&mut collector, "before the stop").await, 1);
        let (release, receipt) = park_cancel(&runtime, TASK).await;
        drop(storage);

        let mut steps = watch_request_stop(&runtime);
        let admitted = tokio::time::Instant::now();
        let mut stop = runtime.stop_admitted(admitted);
        assert_eq!(steps.recv().await, Some(RequestStopStep::Quiescing));
        assert_eq!(
            steps.recv().await,
            Some(RequestStopStep::DrainingTransitions)
        );
        // Anything the stop started beside its wait has had its first poll.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        let late = collector.number();
        assert_eq!(
            late,
            Some(2),
            "custody stopped numbering while the stop still waited on an owner"
        );
        collector
            .rows(vec![event(2, "after the stop was asked")])
            .expect("custody takes the late row");
        collector
            .settled()
            .await
            .expect("the late row is settled before the cutoff");
        release.send(()).expect("end the parked owner");
        let _ = receipt.await;
        drop(collector);
        stop.wait().await.as_ref().expect("the stop completes");
        assert!(
            admitted.elapsed() < STOP_BOUND,
            "the stop ends in its bound"
        );
        assert!(
            !stop_record_path(root.path()).exists(),
            "a fully stored run needs no stop record"
        );

        let next = recovered(root.path()).await;
        let view = next.read(caller()).await.expect("read the stored run");
        let rows = view
            .read_events(CUT_RUN, 0, 100)
            .await
            .expect("read the run's rows");
        assert_eq!(
            rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
            [1, 2],
            "both lines are rows"
        );
        drop(view);
        next.close().await.expect("close the reopened storage");
    });
}

/// E846 c: rows or gaps for every number given before the cutoff, when every
/// owner ends in time.
#[test]
fn stop_leaves_a_gap_for_each_number_given_but_not_stored_before_the_cutoff() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().expect("create the invented project");
        let runtime = open_with_worker(root.path(), caller()).await;
        let storage = runtime.inner.storage.clone();
        let mut collector = claimed_collector(&storage).await;
        assert_eq!(keep_line(&mut collector, "stored").await, 1);
        assert_eq!(collector.number(), Some(2));
        assert_eq!(collector.number(), Some(3));
        drop(storage);

        let outcome = runtime.stop().wait().await.clone();
        drop(collector);
        outcome.expect("numbers that were recorded do not fail the stop");

        let next = recovered(root.path()).await;
        assert_eq!(
            covered(&next, CUT_RUN).await,
            [1, 2, 3],
            "every number given before the cutoff has one row or gap"
        );
        next.close().await.expect("close the reopened storage");
    });
}

/// E846 c: a line still on its way at the drain deadline, behind a writer that
/// ends before the stop's bound.
#[test]
fn stop_covers_a_line_still_pending_at_the_drain_deadline_once_the_writer_ends() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().expect("create the invented project");
        let runtime = open_with_worker(root.path(), caller()).await;
        let storage = runtime.inner.storage.clone();
        let mut collector = claimed_collector(&storage).await;
        assert_eq!(keep_line(&mut collector, "stored").await, 1);
        let release = hold_writer(&runtime).await;
        assert_eq!(collector.number(), Some(2));
        collector
            .rows(vec![event(2, "pending at the deadline")])
            .expect("custody takes the pending row");
        let pending = collector.admission_witness();
        while !pending() {
            tokio::task::yield_now().await;
        }
        drop(storage);

        // Two seconds are left before the drain deadline.
        let admitted = admitted_ago(STOP_DRAIN.as_secs() - 2);
        let mut stop = runtime.stop_admitted(admitted);
        // The deadline has passed; the writer then ends well inside the bound.
        tokio::time::sleep_until(admitted + STOP_DRAIN + Duration::from_millis(500)).await;
        release.send(()).expect("release the held writer");
        let outcome = stop.wait().await.clone();
        drop(collector);
        outcome.expect("a writer that ends in time leaves the stop complete");
        assert!(
            admitted.elapsed() < STOP_BOUND,
            "the stop ends in its bound"
        );

        let next = recovered(root.path()).await;
        assert_eq!(
            covered(&next, CUT_RUN).await,
            [1, 2],
            "the pending line has one row or gap"
        );
        next.close().await.expect("close the reopened storage");
    });
}

/// E868: another connection holds the database's write lock across the whole
/// stop, with one line of a collected run still on its way. The stop answers
/// inside its bound and does not call the line stored: its number is kept in the
/// stop's record, and the next start turns it into a row or a gap.
#[test]
fn stop_behind_a_held_write_lock_records_the_pending_line_and_the_next_start_recovers_it() {
    within_bound(EXPORT_BOUND * 2, || async {
        let root = tempfile::tempdir().expect("create the invented project");
        let runtime = open_with_worker(root.path(), caller()).await;
        let storage = runtime.inner.storage.clone();
        let mut collector = claimed_collector(&storage).await;
        assert_eq!(keep_line(&mut collector, "stored").await, 1);
        let data = runtime
            .inner
            .directory
            .upgrade()
            .expect("the runtime holds its directory");
        let lock = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a foreign writer");
        lock.execute_batch("BEGIN IMMEDIATE")
            .expect("take the write lock");
        assert_eq!(collector.number(), Some(2));
        collector
            .rows(vec![event(2, "behind the lock")])
            .expect("custody takes the pending row");
        drop(storage);

        let told = Told::default();
        let admitted = tokio::time::Instant::now();
        let (give_back, returned) = oneshot::channel();
        let mut stop = runtime.stop_admitted_reporting(admitted, give_back, told.reporter());
        let outcome = stop.wait().await.clone();
        let answered = admitted.elapsed();
        let recorded = stop_record_path(root.path()).exists();
        eprintln!(
            "T0-relative: held write lock: answered at +{answered:?}; stop record {recorded}; \
             parts {:?}; outcome {outcome:?}",
            told.parts()
        );
        drop(lock);
        // The stop gives its own share back; this one only opened the lock, and
        // is why the stop does not find the directory free.
        drop(data);
        drop(collector);
        drop(returned.await.expect("the stop returns the directory"));
        drop(freed(&root.path().join("data")).await);

        assert!(
            answered <= STOP_BOUND + Duration::from_millis(500),
            "the stop answers at its bound: +{answered:?}"
        );
        assert!(recorded, "the line behind the lock is in the stop's record");
        let failure = outcome.expect_err("the test still holds a share of the directory");
        assert_eq!(failure.storage, None, "nothing is lost unnamed or failed");
        assert!(!failure.directory_free);

        let next = recovered(root.path()).await;
        assert_eq!(
            covered(&next, CUT_RUN).await,
            [1, 2],
            "every number given has one row or gap"
        );
        next.close().await.expect("close the reopened storage");
    });
}

/// E846 b and c: with a writer that never ends in time nothing is proven, so
/// the stop says that it is incomplete, names the run and ends at its bound.
#[test]
fn stop_with_a_writer_stuck_to_its_bound_is_incomplete_and_names_the_run() {
    within_bound(EXPORT_BOUND, || async {
        let root = tempfile::tempdir().expect("create the invented project");
        let runtime = open_with_worker(root.path(), caller()).await;
        let storage = runtime.inner.storage.clone();
        let mut collector = claimed_collector(&storage).await;
        assert_eq!(keep_line(&mut collector, "stored").await, 1);
        let release = hold_writer(&runtime).await;
        assert_eq!(collector.number(), Some(2));
        drop(storage);

        let admitted = admitted_ago(STOP_DRAIN.as_secs() - 1);
        let (give_back, returned) = oneshot::channel();
        let mut stop = runtime.stop_admitted_giving_back(admitted, give_back);
        let outcome = stop.wait().await.clone();
        let answered = tokio::time::Instant::now();
        let recorded = stop_record_path(root.path()).exists();

        release.send(()).expect("release the stuck writer");
        drop(collector);
        drop(
            returned
                .await
                .expect("the settled stop returns the directory"),
        );
        drop(freed(&root.path().join("data")).await);

        let failure = outcome.expect_err("a stuck writer leaves the stop incomplete");
        assert!(
            answered <= admitted + STOP_BOUND + Duration::from_millis(500),
            "the stop answers at its bound"
        );
        assert!(!failure.directory_free);
        assert!(!recorded, "no range is proven while the writer may commit");
        assert!(
            failure
                .storage
                .as_deref()
                .is_some_and(|text| text.contains(CUT_RUN)),
            "the incomplete stop names the run whose output may be lost: {failure:?}"
        );
    });
}

/// Cases with a worker of the engine's own. They dispatch through the composed
/// runtime, so they run in hosted CI only (E696, E715). Leave them out of every
/// local run: `- test(/^container::assembly::stop_tests::hosted_dispatch::/)`.
mod hosted_dispatch {
    use super::*;
    use orch_infra::process::SystemProcessManager;

    const WORK: &str = "tsk_stop_worker";
    const WORKER: &str = "agt_stop_worker";

    /// Give one invented task to a shell agent that runs `script`, the test's
    /// own fake worker, and wait until the script has written `ready`.
    async fn start_worker(runtime: &NativeRuntime, root: &Path, script: &str) -> NativeJob {
        create_task(&runtime.inner.storage, WORK, "synthetic stop worker".into()).await;
        let mut agent = orch_core::test_support::make_agent();
        agent.id = WORKER.into();
        agent.adapter = "shell".into();
        agent.status = AgentStatus::Idle;
        agent.current_task = None;
        agent.config.command = Some(script.to_owned());
        runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.create(Entity::Agent(Box::new(agent))).map(|_| ())
            })
            .await
            .expect("store the fake worker");
        let job = runtime
            .dispatch_for_owner(
                &caller(),
                NativeDispatch {
                    task: WORK.into(),
                    agent: WORKER.into(),
                    key: "synthetic-stop-worker".into(),
                    explicit: true,
                },
            )
            .await
            .expect("dispatch to the fake worker");
        while !root.join("ready").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        job
    }

    async fn only_run(storage: &SqliteStorage) -> String {
        let runs = run_ids(storage, caller()).await;
        assert_eq!(runs.len(), 1, "one run was started");
        runs.into_iter().next().expect("the run")
    }

    /// The text of every stored row of the run, in number order, a line each.
    async fn lines(storage: &SqliteStorage, run: &str) -> String {
        stored_rows(storage, run)
            .await
            .into_iter()
            .map(|(_, text)| format!("{text}\n"))
            .collect()
    }

    fn worker_pid(root: &Path) -> u32 {
        std::fs::read_to_string(root.join("pid"))
            .expect("read the worker's pid")
            .trim()
            .parse()
            .expect("the worker wrote its pid")
    }

    /// E846 a and c: the collector reads on through the grace and the child
    /// is reaped as usual.
    #[test]
    fn stop_stores_the_line_a_worker_prints_on_term_and_reaps_the_worker() {
        within_bound(EXPORT_BOUND, || async {
            let root = tempfile::tempdir().expect("create the invented project");
            let runtime = open_with_worker(root.path(), caller()).await;
            let job = start_worker(
                &runtime,
                root.path(),
                "trap 'echo late-line; exit 0' TERM; echo first-line; echo $$ > pid; \
                 : > ready; while :; do /bin/sleep 0.05; done",
            )
            .await;

            let admitted = tokio::time::Instant::now();
            let outcome = runtime.stop_admitted(admitted).wait().await.clone();
            drop(job);
            outcome.expect("a worker that ends on TERM leaves the stop complete");
            assert!(
                admitted.elapsed() < STOP_BOUND,
                "the stop ends in its bound"
            );
            let pid = worker_pid(root.path());
            // An exited child that nobody has reaped still answers.
            assert!(!SystemProcessManager.is_alive(pid), "the worker was reaped");

            let storage = &recovered(root.path()).await;
            let run = only_run(storage).await;
            let stored = lines(storage, &run).await;
            assert!(stored.contains("first-line"), "{stored}");
            assert!(stored.contains("late-line"), "{stored}");
            let numbers = covered(storage, &run).await;
            let high = *numbers.last().expect("the run has numbered output");
            assert_eq!(
                numbers,
                (1..=high).collect::<Vec<_>>(),
                "every number has one row or gap"
            );
            storage.close().await.expect("close the reopened storage");
        });
    }

    /// E868: an agent that ignores TERM is killed 10 s after admission and the
    /// drain runs one second longer, so every line it printed up to its kill is
    /// stored, its finish commits, and the stop is clean and answers between the
    /// kill and the bound. Hosted CI only, like the cases around it.
    #[test]
    fn stop_stores_the_last_line_of_a_worker_that_ignores_term_and_is_killed_at_the_grace() {
        within_bound(EXPORT_BOUND, || async {
            let root = tempfile::tempdir().expect("create the invented project");
            let runtime = open_with_worker(root.path(), caller()).await;
            let job = start_worker(
                &runtime,
                root.path(),
                "trap '' TERM; echo first-line; echo $$ > pid; n=0; \
                 while :; do n=$((n+1)); echo tick-$n; echo $n >> last; : > ready; \
                 /bin/sleep 0.05; done",
            )
            .await;
            let run = only_run(&runtime.inner.storage).await;
            let pid = worker_pid(root.path());

            let admitted = tokio::time::Instant::now();
            let outcome = runtime.stop_admitted(admitted).wait().await.clone();
            let answered = tokio::time::Instant::now();
            drop(job);
            outcome
                .expect("a worker killed at the grace and read to its end leaves the stop clean");
            assert!(
                answered >= admitted + orch_core::process::DEFAULT_KILL_GRACE,
                "the worker ignored TERM, so the stop waited for the kill: +{:?}",
                answered - admitted
            );
            assert!(
                answered < admitted + STOP_BOUND,
                "the stop answers inside its bound: +{:?}",
                answered - admitted
            );
            assert!(!SystemProcessManager.is_alive(pid), "the worker was killed");

            let storage = &recovered(root.path()).await;
            let stored = lines(storage, &run).await;
            assert!(stored.contains("first-line"), "{stored}");
            // Appended, so a kill between two writes leaves the earlier lines.
            let last: u64 = std::fs::read_to_string(root.path().join("last"))
                .expect("the worker recorded its ticks")
                .split_inclusive('\n')
                .filter_map(|line| line.strip_suffix('\n'))
                .next_back()
                .expect("one whole tick line")
                .parse()
                .expect("a tick number");
            assert!(last > 0);
            for tick in 1..=last {
                assert!(
                    stored.contains(&format!("tick-{tick}\n")),
                    "tick {tick} of {last} is stored: {stored}"
                );
            }
            let numbers = covered(storage, &run).await;
            let high = *numbers.last().expect("the run has numbered output");
            assert_eq!(
                numbers,
                (1..=high).collect::<Vec<_>>(),
                "every number has one row or gap"
            );
            storage.close().await.expect("close the reopened storage");
        });
    }

    /// E846 b: the leader is already gone when Stop begins, but the descendant
    /// holds stdout past the reading deadline and the ordered writer cutoff.
    #[test]
    fn stop_names_the_run_whose_collector_is_still_open_at_the_drain_deadline() {
        within_bound(EXPORT_BOUND, || async {
            let root = tempfile::tempdir().expect("create the invented project");
            let runtime = open_with_worker(root.path(), caller()).await;
            let job = start_worker(
                &runtime,
                root.path(),
                r#"
printf 'first-line\n'
printf '%s' "$$" > pid
(
    : > ready
    while [ -d .orchestry ] && [ ! -f release-output ]; do /bin/sleep 0.02; done
    if [ -f release-output ]; then : > output-released; fi
) &
while [ ! -f exit-leader ]; do /bin/sleep 0.02; done
exit 0
"#,
            )
            .await;
            let run = only_run(&runtime.inner.storage).await;
            let pid = worker_pid(root.path());
            std::fs::write(root.path().join("exit-leader"), []).expect("let the leader exit");
            while SystemProcessManager.is_alive(pid) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }

            let admitted = tokio::time::Instant::now();
            let (give_back, returned) = oneshot::channel();
            let mut stop = runtime.stop_admitted_giving_back(admitted, give_back);
            let outcome = stop.wait().await.clone();
            let answered = tokio::time::Instant::now();
            tokio::time::sleep_until(admitted + STOP_DRAIN).await;
            std::fs::write(root.path().join("release-output"), [])
                .expect("release the descendant after both deadlines");
            while !root.path().join("output-released").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(job);
            drop(
                returned
                    .await
                    .expect("the settled stop returns the directory"),
            );
            drop(freed(&root.path().join("data")).await);

            assert!(
                answered <= admitted + STOP_BOUND + Duration::from_millis(500),
                "the stop answers in its bound"
            );
            let storage = recovered(root.path()).await;
            let stored = lines(&storage, &run).await;
            assert!(stored.contains("first-line"), "{stored}");
            storage.close().await.expect("close the reopened storage");
            let failure = outcome.expect_err("output may be missing after the cutoff");
            assert!(
                failure
                    .storage
                    .as_deref()
                    .is_some_and(|text| text.contains(&format!("(1 runs: {run})"))),
                "the stop names the run still collected at the cutoff: {failure:?}"
            );
        });
    }

    #[test]
    fn stop_does_not_name_a_killed_worker_drained_to_eof_before_cutoff() {
        within_bound(EXPORT_BOUND, || async {
            let root = tempfile::tempdir().expect("create the invented project");
            let runtime = open_with_worker(root.path(), caller()).await;
            let job = start_worker(
                &runtime,
                root.path(),
                "trap 'echo line-before-eof; kill -KILL $$' TERM; echo $$ > pid; \
                 : > ready; while :; do /bin/sleep 0.02; done",
            )
            .await;
            let run = only_run(&runtime.inner.storage).await;
            let pid = worker_pid(root.path());
            let admitted = tokio::time::Instant::now();
            let mut stop = runtime.stop_admitted(admitted);
            tokio::time::timeout_at(admitted + STOP_DRAIN, async {
                while SystemProcessManager.is_alive(pid) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the killed worker is reaped before the writer cutoff");
            stop.wait()
                .await
                .as_ref()
                .expect("a completed stream leaves a clean stop and names nobody");
            drop(job);
            let storage = recovered(root.path()).await;
            let stored = lines(&storage, &run).await;
            assert!(stored.contains("line-before-eof"), "{stored}");
            storage.close().await.expect("close the reopened storage");
        });
    }
}
