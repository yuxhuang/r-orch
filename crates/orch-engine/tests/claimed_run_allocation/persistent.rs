//! Reopen through public constructors; all data belongs to a private TempDir.
use super::scenarios::*;
use orch_core::store::*;
use orch_core::test_support::assert_hermetic;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
    storage::v2::FileStorage,
};
use std::{path::Path, sync::Arc};

fn open(root: &Path, sqlite: bool) -> (Arc<dyn Storage>, Option<SqliteStorage>) {
    assert_hermetic(root);
    if sqlite {
        let data = Arc::new(
            DataDir::acquire(
                &root.join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        (Arc::new(storage.clone()), Some(storage))
    } else {
        (Arc::new(FileStorage::new(root)), None)
    }
}

async fn reopen_guard(sqlite: bool, task: bool, released: bool) {
    let root = tempfile::tempdir().unwrap();
    let (storage, closer) = open(root.path(), sqlite);
    let (lease, record) = allocate(storage.as_ref(), "p", run("r", "t", "a")).await;
    if released {
        release(storage.as_ref(), "p", &lease).await;
    }
    if let Some(closer) = closer {
        closer.close().await.unwrap();
    }
    drop(storage);
    let (storage, closer) = open(root.path(), sqlite);
    assert_eq!(read(storage.as_ref(), "p", "r").await, Some(record.clone()));
    check_guard(storage.as_ref(), record, task).await;
    if !released {
        release(storage.as_ref(), "p", &lease).await;
    }
    let (next, record) = allocate(storage.as_ref(), "p", run("r2", "t", "a")).await;
    assert_eq!((next.epoch, record.position), (2, 2));
    release(storage.as_ref(), "p", &next).await;
    // Empty history must retain its watermarks through another reopen.
    storage
        .transaction(owner("p"), Lane::Entities, |u| {
            for id in ["r", "r2"] {
                let record = u.get(EntityKind::Run, id)?.unwrap();
                u.delete(EntityKind::Run, id, record.revision)?;
            }
            Ok(())
        })
        .await
        .unwrap();
    if let Some(closer) = closer {
        closer.close().await.unwrap();
    }
    drop(storage);
    let (storage, closer) = open(root.path(), sqlite);
    let (next, record) = allocate(storage.as_ref(), "p", run("r3", "t", "a")).await;
    assert_eq!((next.epoch, record.position), (3, 3));
    if let Some(closer) = closer {
        closer.close().await.unwrap();
    }
}

macro_rules! reopen_tests {
    ($module:ident, $sqlite:expr) => {
        mod $module {
            #[tokio::test]
            async fn claimed_run_task_guard_survives_live_lease_reopen() {
                super::reopen_guard($sqlite, true, false).await;
            }
            #[tokio::test]
            async fn claimed_run_agent_guard_survives_live_lease_reopen() {
                super::reopen_guard($sqlite, false, false).await;
            }
            #[tokio::test]
            async fn claimed_run_task_guard_survives_released_lease_reopen() {
                super::reopen_guard($sqlite, true, true).await;
            }
            #[tokio::test]
            async fn claimed_run_agent_guard_survives_released_lease_reopen() {
                super::reopen_guard($sqlite, false, true).await;
            }
        }
    };
}
reopen_tests!(file, false);
reopen_tests!(sqlite, true);
