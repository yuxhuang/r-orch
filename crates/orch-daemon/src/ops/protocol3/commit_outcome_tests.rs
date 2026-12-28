//! A change whose COMMIT sync fails, from the retained receipt to the wire
//! (spec R51). At `synchronous = FULL` SQLite's rollback proves nothing.

use super::tests::{NOW, context, owner};
use super::*;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{StorageOptions, Synchronous, test_support};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn a_failed_sync_at_full_is_answered_unknown_and_at_normal_not_executed() {
    for (synchronous, execution) in [
        (Synchronous::Full, Execution::Unknown),
        (Synchronous::Normal, Execution::NotExecuted),
    ] {
        let root = tempfile::tempdir().expect("a temporary project");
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
        .expect("the invented data directory");
        let options = StorageOptions {
            synchronous,
            ..Default::default()
        };
        let (storage, control) =
            test_support::open(Arc::new(data), options).expect("synthetic storage");
        let request = RequestFrame3::parse(
            r#"{"id":1,"key":"synthetic-commit-sync-key","req":{"op":"task.create","args":{"title":"synthetic"}}}"#,
        )
        .expect("a valid frame");
        let runs = Arc::new(AtomicUsize::new(0));
        let ran = runs.clone();

        control.fail_next_sync();
        // The SQLite route of `execute_change`, without its 200 ms admission
        // deadline, which a busy host can miss.
        let outcome = execute_change_with(
            |caller, work| {
                let mut retained = storage.retained_write(caller, Lane::Entities, None);
                settle_sqlite_change(work, |work| async move { retained.attempt(work).await })
            },
            owner(),
            |_| Ok(()),
            &request,
            NOW,
            move |unit| {
                ran.fetch_add(1, Ordering::SeqCst);
                unit.create(context("uncertain", None))?;
                Ok("{}".into())
            },
        )
        .await;

        assert_eq!(runs.load(Ordering::SeqCst), 1, "{synchronous:?}");
        let line = change_reply(&request, outcome, 7);
        let frame: ErrFrame3 = ndjson::decode(&line[..line.len() - 1]).expect("an error frame");
        assert_eq!(
            frame.err,
            ErrorBody::new(ErrorCode::General, "storage operation failed", execution),
            "{synchronous:?}"
        );
        let stored = get_versioned(&storage, owner(), EntityKind::Context, "uncertain")
            .await
            .expect("read what is visible");
        assert!(stored.is_none(), "{synchronous:?}");
        storage.close().await.expect("close the storage");
    }
}
