//! Durable usage backfill after another writer has already ended a claimed run.

use std::{path::Path, sync::Arc};

use orch_core::{
    RunUsage, UsageFeed,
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
use serde_json::json;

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

fn owner() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    }
}

/// Claims a run, ends it as another writer would, and returns the finish its own
/// supervisor still has to deliver, with no usage in it yet, and the ended record.
async fn cancelled_run(storage: &SqliteStorage, caller: &Caller) -> (RunFinish, Entity) {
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

    let finish = RunFinish {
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
        usage: RunUsage::default(),
        result: None,
        task: None,
        agent: None,
        retry: None,
        totals: TotalsDelta {
            runs: 1,
            tasks_failed: 1,
            ..Default::default()
        },
        remove_workspace: false,
    };
    (finish, ended)
}

#[tokio::test]
async fn late_usage_across_two_sqlite_reopens_fills_each_unknown_field_once_and_keeps_the_finish() {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    let path = root.path().join("data");
    let caller = owner();
    let storage = open(&path);
    let (mut finish, ended) = cancelled_run(&storage, &caller).await;

    let partial = RunUsage {
        tokens_input: Some(0),
        model: Some("synthetic-first-model".into()),
        ..Default::default()
    };
    finish.usage = partial.clone();
    finish.totals.tokens_input = Some(0);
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

#[tokio::test]
async fn each_explicit_zero_survives_reopen_apart_from_absent_counts() {
    let usage = |counts: [Option<i64>; 5]| {
        let [
            tokens_input,
            tokens_output,
            tokens_reasoning,
            tokens_cache_read,
            tokens_cache_write,
        ] = counts;
        RunUsage {
            tokens_input,
            tokens_output,
            tokens_reasoning,
            tokens_cache_read,
            tokens_cache_write,
            ..Default::default()
        }
    };
    let late_counts = [Some(11), Some(12), Some(13), Some(14), Some(15)];
    for (index, counter) in ["input", "output", "reasoning", "cache read", "cache write"]
        .into_iter()
        .enumerate()
    {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let path = root.path().join("data");
        let caller = owner();
        let storage = open(&path);
        let (mut finish, _) = cancelled_run(&storage, &caller).await;

        let mut partial_counts = [None; 5];
        partial_counts[index] = Some(0);
        let partial = usage(partial_counts);
        finish.usage = partial.clone();
        backfill(&storage, &caller, &finish, RunOnlyWrite::Usage).await;
        storage.close().await.unwrap();
        drop(storage);

        let reopened = open(&path);
        let view = reopened.read(caller.clone()).await.unwrap();
        assert_eq!(
            view.read_run_usage(&finish.run).await.unwrap(),
            Some(partial),
            "only {counter} should be present after the first reopen"
        );
        drop(view);

        finish.usage = usage(late_counts);
        let filled_record = backfill(&reopened, &caller, &finish, RunOnlyWrite::Usage).await;
        let mut filled_counts = late_counts;
        filled_counts[index] = Some(0);
        let filled = usage(filled_counts);
        assert_stored(
            &reopened,
            &caller,
            &filled,
            &filled_record,
            &format!("after late backfill with zero {counter}"),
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
            &format!("after the second reopen with zero {counter}"),
        )
        .await;
        reopened.close().await.unwrap();
    }
}

/// Lifecycle records as an adapter drops them, in arrival order.
fn dropped_records() -> [serde_json::Value; 5] {
    [
        json!({"type": "thread.started", "model": "synthetic-first-model",
               "version": "synthetic-unprobed-version"}),
        json!({"type": "turn.started",
               "usage": {"input_tokens": 5, "cached_input_tokens": 3}}),
        // A later explicit zero replaces the earlier count.
        json!({"type": "turn.started", "usage": {"input_tokens": 0}}),
        // Neither an invalid count nor a nested one makes the output known.
        json!({"type": "turn.started", "usage": {"output_tokens": -1}}),
        json!({"type": "item.completed",
               "item": {"type": "agent_message", "usage": {"output_tokens": 9}}}),
    ]
}

#[tokio::test]
async fn partial_feed_usage_survives_late_backfill_and_fills_only_unknown_fields() {
    let feed = UsageFeed::new("codex");
    let mut raw = RunUsage::default();
    for record in dropped_records() {
        feed.observe_dropped(&record);
        raw.observe_output("codex", &record);
    }
    let mut partial = RunUsage::default();
    feed.drain_into(&mut partial);
    let expected = RunUsage {
        tokens_input: Some(0),
        tokens_cache_read: Some(3),
        model: Some("synthetic-first-model".into()),
        ..Default::default()
    };
    assert_eq!(partial, expected, "usage drained from the feed");
    assert_eq!(raw, expected, "raw fold of the same records");
    let mut drained_again = RunUsage::default();
    feed.drain_into(&mut drained_again);
    assert_eq!(drained_again, RunUsage::default(), "second drain");

    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    let path = root.path().join("data");
    let caller = owner();
    let storage = open(&path);
    let (mut finish, ended) = cancelled_run(&storage, &caller).await;
    finish.usage = partial.clone();
    finish.totals.tokens_input = Some(0);
    let partial_record = backfill(&storage, &caller, &finish, RunOnlyWrite::Usage).await;
    assert_eq!(
        partial_record.entity, ended,
        "the partial usage must preserve the terminal run"
    );
    storage.close().await.unwrap();
    drop(storage);

    let reopened = open(&path);
    assert_stored(
        &reopened,
        &caller,
        &partial,
        &partial_record,
        "after the reopen",
    )
    .await;

    // Late totals disagree with every known field and alone supply the output.
    finish.usage = RunUsage {
        tokens_input: Some(99),
        tokens_output: Some(8),
        tokens_cache_read: Some(77),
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

    finish.usage.tokens_output = Some(123);
    finish.totals.tokens_output = Some(123);
    let repeated = backfill(&reopened, &caller, &finish, RunOnlyWrite::Nothing).await;
    assert_eq!(repeated, filled_record, "the output fills once");
    assert_stored(
        &reopened,
        &caller,
        &filled,
        &filled_record,
        "after a different output arrives",
    )
    .await;
    reopened.close().await.unwrap();
}
