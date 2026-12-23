//! A fixture built on the SQLite adapter waits out a busy writer or a full reader pool, so a
//! loaded host does not fail it as `overloaded`. A fixture that proves the production limits
//! asks for them. A release build has no longer wait to give.
use orch_core::store::{Caller, Lane, Principal, ReadSnapshot, Storage, StorageExt};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};
use std::{sync::Arc, time::Duration};

/// Longer than the 50 ms of `Claims` and the 200 ms of `Entities` and of a snapshot.
const BUSY: Duration = Duration::from_millis(600);

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn open(root: &tempfile::TempDir, options: StorageOptions) -> SqliteStorage {
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data), options).unwrap()
}

/// Bounds the busy writer callback's wait for release and the contested reader's
/// wait for an admission result.
const WATCHDOG: Duration = Duration::from_secs(30);

/// The answer of a write in `lane` queued behind a transaction that stays open for
/// [`BUSY`] after the write has joined the queue.
async fn behind_a_busy_writer(storage: &SqliteStorage, lane: Lane) -> orch_core::store::Result<()> {
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = storage.clone();
    let busy = tokio::spawn(async move {
        holder
            .transaction(caller(), Lane::Maintenance, move |_| {
                started.send(()).unwrap();
                released.recv_timeout(WATCHDOG).unwrap();
                Ok(())
            })
            .await
    });
    running.await.unwrap();
    let mut answer = std::pin::pin!(storage.transaction(caller(), lane, |_| Ok(())));
    // The first poll queues the write and starts its admission deadline.
    assert!(futures::poll!(answer.as_mut()).is_pending());
    tokio::time::sleep(BUSY).await;
    release.send(()).unwrap();
    let answer = answer.await;
    busy.await.unwrap().unwrap();
    answer
}

/// Takes every reader of the pool.
async fn take_every_reader(storage: &SqliteStorage) -> Vec<Box<dyn ReadSnapshot>> {
    let mut held = Vec::new();
    for _ in 0..StorageOptions::default().read_connections {
        held.push(storage.read(caller()).await.unwrap());
    }
    held
}

#[tokio::test]
async fn default_admission_matches_the_compiled_fixture_option() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(&root, StorageOptions::default());
    let has_fixture_admission = StorageOptions::HAS_FIXTURE_ADMISSION;
    for lane in [Lane::Claims, Lane::Entities] {
        let result = behind_a_busy_writer(&storage, lane).await;
        if has_fixture_admission {
            result.unwrap_or_else(|error| panic!("{lane:?}: {error}"));
        } else {
            assert_eq!(result.unwrap_err().to_string(), "overloaded", "{lane:?}");
        }
    }
    let held = take_every_reader(&storage).await;
    let mut answer = std::pin::pin!(storage.read(caller()));
    assert!(futures::poll!(answer.as_mut()).is_pending());
    if has_fixture_admission {
        tokio::time::sleep(BUSY).await;
        drop(held);
        drop(
            tokio::time::timeout(WATCHDOG, answer)
                .await
                .unwrap()
                .unwrap(),
        );
    } else {
        let refused = tokio::time::timeout(WATCHDOG, answer).await;
        assert_eq!(
            refused.unwrap().map(drop).unwrap_err().to_string(),
            "overloaded"
        );
        drop(held);
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_fixture_that_asks_for_production_admission_is_refused_as_overloaded() {
    let root = tempfile::tempdir().unwrap();
    let storage = open(&root, StorageOptions::default().with_production_admission());
    for lane in [Lane::Claims, Lane::Entities] {
        let refused = behind_a_busy_writer(&storage, lane).await.unwrap_err();
        assert_eq!(refused.to_string(), "overloaded", "{lane:?}");
    }
    // Every reader stays taken until the refusal is in hand.
    let held = take_every_reader(&storage).await;
    let answer = tokio::time::timeout(WATCHDOG, storage.read(caller())).await;
    let refused = answer.unwrap().map(drop).unwrap_err();
    assert_eq!(refused.to_string(), "overloaded");
    drop(held);
    storage.close().await.unwrap();
}
