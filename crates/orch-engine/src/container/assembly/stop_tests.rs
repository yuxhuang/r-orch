use super::*;
use orch_core::store::{Entity, EntityKind, Lane, StorageExt};
use std::{
    os::unix::fs::PermissionsExt,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    path::Path,
    time::Duration,
};

const BOUND: Duration = Duration::from_secs(15);
const TASK: &str = "tsk_status";

pub(crate) fn with_stop_test_runtime<F: Future<Output = ()>>(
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
                tokio::time::timeout(BOUND, test())
                    .await
                    .expect("native stop test timed out");
            });
        }));
        runtime.shutdown_timeout(BOUND);
        let _ = finished.send(result);
    });
    let result = result
        .recv_timeout(BOUND * 3)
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
    std::fs::create_dir(root.join(".orchestry")).unwrap();
    let image = root.join("unused-held-image");
    std::fs::write(&image, b"#!/bin/sh\nexit 127\n").unwrap();
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    let data = Arc::new(DataDir::acquire(&root.join("data"), &tests::holder()).unwrap());
    NativeRuntime::build(
        root.to_path_buf(),
        data,
        caller(),
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), root.as_os_str().into())],
            forced: vec![],
        },
        super::tests::seams(root),
    )
    .await
    .unwrap()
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

#[test]
fn native_stop_reports_a_retained_owner() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let drain = runtime.shutdown().await;
        let owner = runtime.owner();
        let mut stop = runtime.stop();
        assert_eq!(
            stop.wait().await,
            &Err(NativeStopError {
                settled: Some(drain),
                storage: None,
                directory_free: false,
            })
        );
        let data = root.path().join("data");
        assert!(matches!(
            DataDir::acquire(&data, &tests::holder()),
            Err(DataDirError::Held(found)) if found.contains("synthetic")
        ));
        drop(owner);
        DataDir::acquire(&data, &tests::holder()).expect("retained owner released the directory");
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
        let mut stop = runtime.stop();
        entry.await.unwrap();
        tokio::task::yield_now().await;
        assert!(futures::poll!(Box::pin(stop.wait()).as_mut()).is_pending());
        release.send(()).unwrap();
        let report = stop.wait().await.as_ref().unwrap();
        assert_eq!(report.workspace_outstanding, ["synthetic retained report"]);
    });
}

#[test]
fn native_stop_closes_storage_even_when_the_retained_drain_panics() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let storage = runtime.inner.storage.clone();
        *runtime.retained_drain.lock().await = Some(tokio::spawn(async {
            panic!("synthetic retained drain failure");
        }));
        let mut stop = runtime.stop();
        assert_eq!(
            stop.wait().await,
            &Err(NativeStopError {
                settled: None,
                storage: None,
                directory_free: true,
            })
        );
        assert!(storage.read(caller()).await.is_err());
        DataDir::acquire(&root.path().join("data"), &tests::holder()).unwrap();
    });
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
        runtime.stop().wait().await.as_ref().unwrap();
    });
}

#[test]
fn native_stop_closes_open_snapshots_and_joins_owned_reads() {
    with_stop_test_runtime(|| async {
        let root = tempfile::tempdir().unwrap();
        let runtime = open(root.path()).await;
        let storage = runtime.inner.storage.clone();
        storage.fail_next_read();
        drop(runtime.db_status(caller(), Origin::Local));
        while storage.read_fault_pending() {
            tokio::task::yield_now().await;
        }
        let snapshot = storage.read(caller()).await.unwrap();
        let status = runtime.db_status(caller(), Origin::Local);

        // The engine has no parked db_status snapshot hook. Put a held reader
        // task into the same set to observe the actual join after SQLite closes.
        let (release, held) = oneshot::channel();
        let (finished, mut done) = oneshot::channel();
        runtime.inner.reads.lock().unwrap().spawn(async move {
            held.await.unwrap();
            finished.send(()).unwrap();
        });
        let mut stop = runtime.stop();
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
        assert!(stop.wait().await.is_ok());
        done.try_recv()
            .expect("owned reader ended before stop succeeded");
        match status.await {
            Ok(status) => assert_eq!(status.tasks, 0),
            Err(DbStatusError::Store(_)) => {}
            Err(error) => panic!("admitted read was refused: {error}"),
        }
    });
}
