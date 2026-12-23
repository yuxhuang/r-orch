//! Durable usage backfill after another writer has already ended a claimed run.

use std::{path::Path, sync::Arc};

use orch_core::{
    RunUsage,
    store::{
        Caller, Entity, EntityKind, Lane, Principal, Record, Storage, StorageExt,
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

/// Delivers `finish` to an already ended run and returns the run record it answers with.
async fn backfill(
    storage: &SqliteStorage,
    caller: &Caller,
    finish: &RunFinish,
    expected: RunOnlyWrite,
) -> Record {
    let finish = finish.clone();
    let result = storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.finish_run(&finish, 30)
        })
        .await
        .unwrap();
    match result {
        FinishOutcome::RunOnly { run, wrote } if wrote == expected => run,
        other => panic!("expected a run-only answer that wrote {expected:?}, got {other:?}"),
    }
}

/// Reads one fresh snapshot: the run's usage, its whole record and the project totals.
async fn assert_stored(
    storage: &SqliteStorage,
    caller: &Caller,
    usage: &RunUsage,
    record: &Record,
    when: &str,
) {
    let view = storage.read(caller.clone()).await.unwrap();
    let id = record.entity.id();
    assert_eq!(
        view.read_run_usage(id).await.unwrap().as_ref(),
        Some(usage),
        "usage {when}"
    );
    assert_eq!(
        view.get(EntityKind::Run, id).await.unwrap().as_ref(),
        Some(record),
        "terminal run record {when}"
    );
    assert_eq!(
        view.read_totals().await.unwrap(),
        ProjectTotals::default(),
        "project totals {when}"
    );
}

#[tokio::test]
async fn late_usage_across_two_sqlite_reopens_fills_each_unknown_field_once_and_keeps_the_finish() {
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
    backfill(&storage, &caller, &finish, RunOnlyWrite::Usage).await;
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
    let filled_record = backfill(&reopened, &caller, &finish, RunOnlyWrite::Usage).await;
    assert_eq!(
        filled_record.entity, ended,
        "backfill must preserve the terminal run"
    );
    let filled = RunUsage {
        tokens_output: Some(8),
        ..partial
    };
    assert_stored(
        &reopened,
        &caller,
        &filled,
        &filled_record,
        "after backfill",
    )
    .await;
    reopened.close().await.unwrap();
    drop(reopened);

    let reopened = open(&path);
    assert_stored(
        &reopened,
        &caller,
        &filled,
        &filled_record,
        "after the second reopen",
    )
    .await;

    // Both counts and the model now conflict with a stored value, the explicit zero included.
    finish.usage = RunUsage {
        tokens_input: Some(123),
        tokens_output: Some(77),
        model: Some("synthetic-third-model".into()),
        ..Default::default()
    };
    finish.totals.tokens_input = Some(123);
    finish.totals.tokens_output = Some(77);
    let repeated = backfill(&reopened, &caller, &finish, RunOnlyWrite::Nothing).await;
    assert_eq!(
        repeated, filled_record,
        "a repeat with nothing left to fill must answer with the record as stored"
    );
    assert_stored(
        &reopened,
        &caller,
        &filled,
        &filled_record,
        "after the repeated backfill",
    )
    .await;
    reopened.close().await.unwrap();
}
