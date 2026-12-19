//! Whole retry diagnostics survive a change from multiple blob objects to inline text.

use orch_core::store::{Caller, Lane, Principal, Storage, StorageExt, retries::Retry};
use orch_core::test_support::assert_hermetic;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};
use std::{path::Path, sync::Arc};

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn open(root: &Path) -> SqliteStorage {
    assert_hermetic(root);
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data =
        DataDir::acquire(&root.join("data"), &holder).expect("acquire SQLite data directory");
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).expect("open SQLite storage")
}

#[tokio::test]
async fn a_chunked_retry_reopens_with_only_the_committed_short_diagnostic() {
    const CHUNK_BYTES: usize = 64 * 1024 * 1024;
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());

    // The rows share their first object and differ in the next one. The
    // first byte of the final character is at the end of the first chunk.
    let prefix = "x".repeat(CHUNK_BYTES - 1);
    let original = Retry {
        task: "tsk_target".into(),
        attempt: 1,
        due_at: 1_000,
        error: format!("{prefix}€"),
    };
    let unrelated = Retry {
        task: "tsk_neighbor".into(),
        attempt: 4,
        due_at: 1_500,
        error: format!("{prefix}™"),
    };
    drop(prefix);

    let other = unrelated.clone();
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            u.put_retry(&original)?;
            u.put_retry(&other)
        })
        .await
        .unwrap();

    let replacement = Retry {
        task: "tsk_target".into(),
        attempt: 2,
        due_at: 2_000,
        error: "short retry: déjà vu".into(),
    };
    let row = replacement.clone();
    storage
        .transaction(caller(), Lane::Entities, move |u| u.put_retry(&row))
        .await
        .unwrap();
    storage.close().await.unwrap();
    drop(storage);

    let storage = open(root.path());
    let snapshot = storage.read(caller()).await.unwrap();
    // Avoid formatting an entire oversized diagnostic on a mismatch.
    assert!(
        snapshot.read_retry("tsk_target").await.unwrap().as_ref() == Some(&replacement),
        "the reopened target must contain only the committed short diagnostic and updated fields"
    );
    assert!(
        snapshot.read_retry("tsk_neighbor").await.unwrap().as_ref() == Some(&unrelated),
        "the unrelated retry must retain its whole chunked diagnostic and metadata"
    );
    assert!(
        snapshot
            .read_due_retries(1_000, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let before_replacement_due = snapshot.read_due_retries(1_999, 10).await.unwrap();
    assert!(
        before_replacement_due.as_slice() == std::slice::from_ref(&unrelated),
        "only the unrelated retry is due before the new deadline"
    );
    drop(before_replacement_due);
    assert!(
        snapshot.read_due_retries(2_000, 10).await.unwrap() == [unrelated, replacement],
        "both complete rows must be due at the new deadline"
    );
    drop(snapshot);
    storage.close().await.unwrap();
}
