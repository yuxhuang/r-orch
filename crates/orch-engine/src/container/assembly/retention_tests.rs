use std::path::Path;

use orch_core::{
    RunUsage,
    clock::iso_from_epoch_ms,
    store::{
        Caller, EntityKind, Lane, Principal, Storage, StorageExt,
        events::SequencedEvent,
        finish::{RunFinish, RunOutcome, RunResult, TotalsDelta},
        leases::ClaimedRunOutcome,
    },
    test_support::{assert_hermetic, make_run},
};
use orch_domain::{RunEvent, RunEventType, RunStatus};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{
        StorageOptions,
        test_support::{self, CommitControl, CommitFault},
    },
};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::maintenance::{
    driver::{JobError, Jobs, Ran},
    prune::PruneError,
    timer::Job,
};

const PROJECT: &str = "served";
const FOREIGN: &str = "foreign";
const DAY: i64 = 86_400_000;
const NOW: i64 = 1_775_088_000_000;
const JOB: Job = Job::PruneEvents;

struct At;

impl Clock for At {
    fn now_ms(&self) -> i64 {
        NOW
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(NOW)
    }
}

struct Unused;

#[async_trait]
impl LeaseExpiry for Unused {
    async fn pass(&self) -> Result<i64, JobError> {
        panic!("the daily event job must not run lease expiry")
    }
}

#[async_trait]
impl DueTimes for Unused {
    async fn save(&self, _: Job, _: i64) -> store::Result<()> {
        panic!("the handler returns its next due time to its caller")
    }
}

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn open(path: &Path) -> (Arc<SqliteStorage>, CommitControl) {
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
    let (storage, control) = test_support::open(
        Arc::new(data),
        StorageOptions {
            clock: Arc::new(At),
            ..StorageOptions::default()
        },
    )
    .unwrap();
    (Arc::new(storage), control)
}

fn daily(storage: &Arc<SqliteStorage>, configured: Retention) -> Handlers {
    handlers(
        storage.clone(),
        owner(PROJECT),
        Arc::new(At),
        configured,
        Arc::new(Unused),
        WalCheckpoint::new(
            storage.clone(),
            owner(PROJECT),
            Arc::new(At),
            CancellationToken::new(),
            i64::MAX,
        ),
        Arc::new(Unused),
    )
}

fn event(project: &str, run: &str) -> SequencedEvent {
    SequencedEvent {
        seq: 1,
        event: RunEvent {
            timestamp: "2026-01-01T00:00:00Z".into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!({ "project": project, "run": run }),
        },
    }
}

fn result(project: &str, run: &str) -> RunResult {
    RunResult {
        summary: format!("result of {project}/{run}"),
    }
}

async fn seed(
    storage: &SqliteStorage,
    project: &'static str,
    id: &'static str,
    status: RunStatus,
    finished_at: i64,
) {
    let mut run = make_run();
    run.id = id.into();
    run.task_id = format!("tsk_{id}");
    run.agent_id = format!("agt_{id}");
    run.started_at = iso_from_epoch_ms(finished_at - 1_000);
    storage
        .transaction(owner(project), Lane::Claims, move |unit| {
            // Seed through storage. This never reaches an execution caller.
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("fresh fixture allocation held");
            };
            let append =
                unit.append_events(id, &lease.lineage, lease.epoch, &[event(project, id)])?;
            assert_eq!(append.stored, 1);
            unit.finish_run(
                &RunFinish {
                    run: id.into(),
                    lineage: lease.lineage,
                    epoch: lease.epoch,
                    outcome: RunOutcome {
                        status,
                        finished_at: iso_from_epoch_ms(finished_at),
                        error: None,
                        error_kind: None,
                        tokens: None,
                    },
                    usage: RunUsage::default(),
                    result: Some(result(project, id)),
                    task: None,
                    agent: None,
                    retry: None,
                    totals: TotalsDelta::default(),
                    remove_workspace: false,
                },
                0,
            )?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn assert_run(storage: &SqliteStorage, project: &str, run: &str, kept: bool) {
    let view = storage.read(owner(project)).await.unwrap();
    assert!(view.get(EntityKind::Run, run).await.unwrap().is_some());
    assert_eq!(
        view.read_run_result(run).await.unwrap(),
        Some(result(project, run))
    );
    let expected = if kept {
        vec![event(project, run)]
    } else {
        vec![]
    };
    assert_eq!(view.read_events(run, 0, 2).await.unwrap(), expected);
}

async fn completed(handlers: &Handlers) {
    assert_eq!(
        handlers.run(JOB).await.unwrap(),
        Ran::Completed {
            next_due_at: NOW + DAY,
        }
    );
}

#[tokio::test]
async fn daily_sqlite_retention_uses_both_strict_cutoffs_and_survives_reopen() {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    let path = root.path().join("data");
    let (storage, _) = open(&path);
    let cases = [
        ("run_old_ok", RunStatus::Succeeded, 7 * DAY + 1, false),
        ("run_at_ok", RunStatus::Succeeded, 7 * DAY, true),
        ("run_young_ok", RunStatus::Succeeded, 7 * DAY - 1, true),
        ("run_old_fail", RunStatus::Failed, 20 * DAY + 1, false),
        ("run_at_fail", RunStatus::Failed, 20 * DAY, true),
        ("run_young_fail", RunStatus::Failed, 20 * DAY - 1, true),
    ];
    for (id, status, age, _) in cases {
        seed(&storage, PROJECT, id, status, NOW - age).await;
        assert_run(&storage, PROJECT, id, true).await;
    }
    seed(
        &storage,
        FOREIGN,
        "run_old_ok",
        RunStatus::Succeeded,
        NOW - 30 * DAY,
    )
    .await;
    seed(
        &storage,
        FOREIGN,
        "run_old_fail",
        RunStatus::Failed,
        NOW - 30 * DAY,
    )
    .await;
    let policy = Retention {
        success_days: Some(7),
        failed_days: Some(20),
    };
    completed(&daily(&storage, policy)).await;
    for (id, _, _, kept) in cases {
        assert_run(&storage, PROJECT, id, kept).await;
    }
    assert_run(&storage, FOREIGN, "run_old_ok", true).await;
    assert_run(&storage, FOREIGN, "run_old_fail", true).await;
    storage.close().await.unwrap();
    drop(storage);

    let (storage, _) = open(&path);
    for (id, _, _, kept) in cases {
        assert_run(&storage, PROJECT, id, kept).await;
    }
    assert_run(&storage, FOREIGN, "run_old_ok", true).await;
    assert_run(&storage, FOREIGN, "run_old_fail", true).await;
    storage.close().await.unwrap();
}

#[tokio::test]
async fn daily_sqlite_retention_accepts_never_independently_for_each_class() {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    let (storage, _) = open(&root.path().join("data"));
    seed(
        &storage,
        PROJECT,
        "run_ok",
        RunStatus::Succeeded,
        NOW - 500 * DAY,
    )
    .await;
    seed(
        &storage,
        PROJECT,
        "run_fail",
        RunStatus::Failed,
        NOW - 500 * DAY,
    )
    .await;
    for failed_days in [None, Some(1)] {
        completed(&daily(
            &storage,
            Retention {
                success_days: None,
                failed_days,
            },
        ))
        .await;
        assert_run(&storage, PROJECT, "run_ok", true).await;
        assert_run(&storage, PROJECT, "run_fail", failed_days.is_none()).await;
    }
    seed(
        &storage,
        PROJECT,
        "run_fail_again",
        RunStatus::Failed,
        NOW - 500 * DAY,
    )
    .await;
    completed(&daily(
        &storage,
        Retention {
            success_days: Some(1),
            failed_days: None,
        },
    ))
    .await;
    assert_run(&storage, PROJECT, "run_ok", false).await;
    assert_run(&storage, PROJECT, "run_fail_again", true).await;
    storage.close().await.unwrap();
}

#[tokio::test]
async fn daily_sqlite_retention_propagates_a_rolled_back_write_and_can_retry() {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    let path = root.path().join("data");
    let (storage, fault) = open(&path);
    seed(
        &storage,
        PROJECT,
        "run_retry",
        RunStatus::Succeeded,
        NOW - 500 * DAY,
    )
    .await;
    fault.arm(CommitFault::RolledBackUnknown).unwrap();
    let error = daily(&storage, Retention::default())
        .run(JOB)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<PruneError>(),
            Some(PruneError::Store(error)) if error.to_string().contains("daemon write did not commit")
        ),
        "{error}"
    );
    assert_run(&storage, PROJECT, "run_retry", true).await;
    storage.close().await.unwrap();
    drop(storage);

    let (storage, _) = open(&path);
    assert_run(&storage, PROJECT, "run_retry", true).await;
    completed(&daily(&storage, Retention::default())).await;
    assert_run(&storage, PROJECT, "run_retry", false).await;
    storage.close().await.unwrap();
}
