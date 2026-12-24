use super::*;

fn open_sqlite(path: &std::path::Path) -> Arc<orch_infra::sqlite::SqliteStorage> {
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};

    let data = DataDir::acquire(
        path,
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    Arc::new(SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap())
}

#[tokio::test]
async fn sqlite_reopen_preserves_the_full_batch_and_expires_only_the_remainder() {
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    let path = root.path().join("data");
    let storage = open_sqlite(&path);
    let s = storage.as_ref();
    seed_resolved(s, PROJECT, CUTOFF - 1, MAX_ATTENTION_DELETE + 1).await;
    s.transaction(caller(PROJECT), Lane::Maintenance, |unit| {
        // Both were opened before the cutoff, but neither was resolved before it.
        for resolved_at in [CUTOFF, CUTOFF + 1] {
            let item = unit.open_attention(&waiting(), CUTOFF - 1)?;
            unit.resolve_attention(
                item.id,
                item.revision,
                ResolutionReason::DispatchEnabled,
                resolved_at,
            )?;
        }
        let seen = unit.open_attention(&stranded("run_acknowledged"), 1)?;
        unit.ack_attention(seen.id, seen.revision, 2)?;
        unit.open_attention(&stranded("run_open"), 1)?;
        Ok(())
    })
    .await
    .unwrap();
    seed_resolved(s, FOREIGN, CUTOFF - 1, 1).await;
    seed_resolved(s, DAEMON, CUTOFF - 1, 1).await;
    let (foreign, daemon) = (rows(s, FOREIGN).await, rows(s, DAEMON).await);
    let before = rows(s, PROJECT).await;
    assert_eq!(before.len(), MAX_ATTENTION_DELETE + 5);
    // SQLite expires eligible items in numeric ID order.
    let after_full = &before[MAX_ATTENTION_DELETE..];
    let survivors = &after_full[1..];
    let evaluator = Evaluator::new(storage.clone(), principal());
    let expire = async |evaluator: &Evaluator| {
        step(evaluator, PROJECT, &Ticking::at(NOW), RETENTION)
            .await
            .unwrap()
    };

    assert_eq!(
        expire(&evaluator).await,
        Completion {
            deleted: MAX_ATTENTION_DELETE,
            next_due_at: NOW + 1,
        },
    );
    drop(evaluator);
    storage.close().await.unwrap();
    drop(storage);

    let storage = open_sqlite(&path);
    let s = storage.as_ref();
    assert_eq!(rows(s, PROJECT).await, after_full, "after reopening");
    let evaluator = Evaluator::new(storage.clone(), principal());
    for deleted in [1, 0] {
        assert_eq!(
            expire(&evaluator).await,
            Completion {
                deleted,
                next_due_at: NOW + 1 + DAY,
            },
        );
        assert_eq!(rows(s, PROJECT).await, survivors);
        assert_eq!(rows(s, FOREIGN).await, foreign);
        assert_eq!(rows(s, DAEMON).await, daemon);
    }
    drop(evaluator);
    storage.close().await.unwrap();
}
