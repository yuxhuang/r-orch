//! Durable usage backfill after another writer has already ended a claimed run.

use std::{path::Path, sync::Arc};

use orch_core::{
    RunUsage,
    store::{
        Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt,
        finish::{FinishOutcome, ProjectTotals, RunFinish, RunOnlyWrite, RunOutcome, TotalsDelta},
        leases::ClaimedRunOutcome,
    },
    test_support::{assert_hermetic, make_run},
};
use orch_domain::RunStatus;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};

fn open(path: &Path) -> SqliteStorage {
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
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
}

async fn backfill(storage: &SqliteStorage, caller: &Caller, finish: &RunFinish) {
    let finish = finish.clone();
    let result = storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.finish_run(&finish, 30)
        })
        .await
        .unwrap();
    assert!(
        matches!(
            result,
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Usage,
                ..
            }
        ),
        "expected a usage-only write, got {result:?}"
    );
}

#[tokio::test]
async fn late_usage_after_sqlite_reopen_fills_unknown_fields_without_rewriting_the_finish() {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    let path = root.path().join("data");
    let caller = Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    };
    let storage = open(&path);
    let lease = storage
        .transaction(caller.clone(), Lane::Claims, |unit| {
            let ClaimedRunOutcome::Granted { lease, .. } =
                unit.allocate_claimed_run(make_run(), 10)?
            else {
                panic!("fresh run must be granted a lease");
            };
            Ok(lease)
        })
        .await
        .unwrap();

    let claim = lease.clone();
    let ended = storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, &claim.run)?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                panic!("expected the claimed run");
            };
            run.status = RunStatus::Cancelled;
            run.finished_at = Some("2026-01-01T00:00:01.000Z".into());
            run.error = Some("cancelled by another writer".into());
            let ended = Entity::Run(run);
            unit.update(ended.clone(), row.revision)?;
            unit.release_lease(&claim.task, &claim.lineage, claim.epoch)?;
            Ok(ended)
        })
        .await
        .unwrap();

    let partial = RunUsage {
        tokens_input: Some(0),
        model: Some("synthetic-first-model".into()),
        ..Default::default()
    };
    let mut finish = RunFinish {
        run: lease.run,
        lineage: lease.lineage,
        epoch: lease.epoch,
        outcome: RunOutcome {
            status: RunStatus::Failed,
            finished_at: "2026-01-01T00:00:02.000Z".into(),
            error: Some("late finish diagnostic".into()),
            error_kind: None,
            tokens: None,
        },
        usage: partial.clone(),
        result: None,
        task: None,
        agent: None,
        retry: None,
        totals: TotalsDelta {
            runs: 1,
            tasks_failed: 1,
            tokens_input: Some(0),
            ..Default::default()
        },
        remove_workspace: false,
    };
    backfill(&storage, &caller, &finish).await;
    storage.close().await.unwrap();
    drop(storage);

    let reopened = open(&path);
    let before = reopened.read(caller.clone()).await.unwrap();
    assert_eq!(
        before.read_run_usage(&finish.run).await.unwrap(),
        Some(partial.clone()),
        "SQLite must retain the explicit zero and the unreported output across reopen"
    );
    assert_eq!(
        before.read_totals().await.unwrap(),
        ProjectTotals::default()
    );
    drop(before);

    finish.usage = RunUsage {
        tokens_input: Some(99),
        tokens_output: Some(8),
        model: Some("synthetic-late-model".into()),
        ..Default::default()
    };
    finish.totals.tokens_input = Some(99);
    finish.totals.tokens_output = Some(8);
    backfill(&reopened, &caller, &finish).await;

    let after = reopened.read(caller).await.unwrap();
    assert_eq!(
        after.read_run_usage(&finish.run).await.unwrap(),
        Some(RunUsage {
            tokens_output: Some(8),
            ..partial
        }),
        "backfill must fill the unreported count and retain the first known count and model"
    );
    let row = after
        .get(EntityKind::Run, &finish.run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.entity, ended, "backfill must preserve the terminal run");
    assert_eq!(
        after.read_totals().await.unwrap(),
        ProjectTotals::default(),
        "run-only updates must leave project totals untouched"
    );
    drop(after);
    reopened.close().await.unwrap();
}
