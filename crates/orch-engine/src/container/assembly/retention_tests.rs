use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

use async_trait::async_trait;
use orch_core::{
    RunUsage,
    clock::{Clock, iso_from_epoch_ms},
    store::{
        self, Caller, ConfigEntry, Entity, EntityKind, Lane, Principal, Storage, StorageExt,
        events::SequencedEvent,
        finish::{RunFinish, RunOutcome, RunResult, TotalsDelta},
        leases::ClaimedRunOutcome,
    },
    test_support::{assert_hermetic, make_run},
};
use orch_domain::{RunEvent, RunEventType, RunStatus};
use orch_infra::{
    blob::{BlobHash, DiskBlobStore},
    data_dir::{DataDir, Holder, LockKind, confined::ConfinedDir},
    sqlite::{
        SqliteStorage, StorageOptions,
        test_support::{self, CommitControl, CommitFault},
    },
};
use tokio_util::sync::CancellationToken;

use super::{FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY, handlers};
use crate::container::assembly::timers::Timers;
use crate::maintenance::{
    driver::{Driver, JobError, Jobs, Ran},
    handlers::{DueTimes, Handlers, LeaseExpiry},
    jobs::wal::WalCheckpoint,
    prune::PruneError,
    timer::Job,
};

const PROJECT: &str = "served";
const FOREIGN: &str = "foreign";
const DAY: i64 = 86_400_000;
const NOW: i64 = 1_775_088_000_000;
const JOB: Job = Job::PruneEvents;
const BOUND: Duration = Duration::from_secs(5);
const PROMPT: &str = "synthetic retained run prompt";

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
    .expect("synthetic fixture operation succeeds");
    let (storage, control) = test_support::open(
        Arc::new(data),
        StorageOptions {
            clock: Arc::new(At),
            ..StorageOptions::default()
        },
    )
    .expect("synthetic fixture operation succeeds");
    (Arc::new(storage), control)
}

fn daily(storage: &Arc<SqliteStorage>, timers: &Timers) -> Handlers {
    handlers(
        storage.clone(),
        owner(PROJECT),
        Arc::new(At),
        timers.event_pruner(storage.clone()),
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

async fn policy(
    storage: &SqliteStorage,
    project: &str,
    success: &'static str,
    failed: &'static str,
) {
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            for (key, value) in [
                (SUCCESS_RETENTION_KEY, success),
                (FAILED_RETENTION_KEY, failed),
            ] {
                let row = Entity::Config(ConfigEntry {
                    key: key.into(),
                    value: value.into(),
                });
                if let Some(previous) = unit.get(EntityKind::Config, key)? {
                    unit.update(row, previous.revision)?;
                } else {
                    unit.create(row)?;
                }
            }
            Ok(())
        })
        .await
        .expect("store synthetic retention settings");
}

fn usage() -> RunUsage {
    RunUsage {
        tokens_input: Some(11),
        model: Some("synthetic-model".into()),
        ..RunUsage::default()
    }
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
    if id == "run_old_ok" {
        run.prompt = PROMPT.into();
    }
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
                    usage: usage(),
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
        .expect("synthetic fixture operation succeeds");
}

async fn assert_run(storage: &SqliteStorage, project: &str, run: &str, kept: bool) {
    let view = storage
        .read(owner(project))
        .await
        .expect("synthetic fixture operation succeeds");
    let record = view
        .get(EntityKind::Run, run)
        .await
        .expect("read the synthetic run")
        .expect("pruning preserves the run");
    if run == "run_old_ok" {
        let Entity::Run(stored) = record.entity else {
            panic!("expected a run");
        };
        assert_eq!(stored.prompt, PROMPT);
    }
    assert_eq!(
        view.read_run_usage(run)
            .await
            .expect("read preserved usage"),
        Some(usage())
    );
    assert_eq!(
        view.read_run_result(run)
            .await
            .expect("synthetic fixture operation succeeds"),
        Some(result(project, run))
    );
    let expected = if kept {
        vec![event(project, run)]
    } else {
        vec![]
    };
    assert_eq!(
        view.read_events(run, 0, 2)
            .await
            .expect("synthetic fixture operation succeeds"),
        expected
    );
}

async fn completed(handlers: &Handlers) {
    assert_eq!(
        handlers
            .run(JOB)
            .await
            .expect("synthetic fixture operation succeeds"),
        Ran::Completed {
            next_due_at: NOW + DAY,
        }
    );
}

#[tokio::test]
async fn daily_sqlite_retention_uses_both_strict_cutoffs_and_survives_reopen() {
    let root = tempfile::tempdir().expect("synthetic fixture operation succeeds");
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
    policy(&storage, PROJECT, "7", "20").await;
    policy(&storage, FOREIGN, r#""never""#, r#""never""#).await;
    let data_root = ConfinedDir::open(&path).expect("open the synthetic data root");
    let disk = DiskBlobStore::open(&data_root).expect("open the synthetic blob store");
    let bytes = PROMPT.as_bytes();
    let hash = BlobHash::of(bytes);
    assert_eq!(disk.get(&hash).expect("read the referenced blob"), bytes);
    let timers = Timers::new(Arc::new(At));
    completed(&daily(&storage, &timers)).await;
    assert_eq!(
        disk.get(&hash)
            .expect("the referenced blob survives pruning"),
        bytes
    );
    for (id, _, _, kept) in cases {
        assert_run(&storage, PROJECT, id, kept).await;
    }
    assert_run(&storage, FOREIGN, "run_old_ok", true).await;
    assert_run(&storage, FOREIGN, "run_old_fail", true).await;
    storage
        .close()
        .await
        .expect("synthetic fixture operation succeeds");
    drop(storage);

    let (storage, _) = open(&path);
    for (id, _, _, kept) in cases {
        assert_run(&storage, PROJECT, id, kept).await;
    }
    assert_run(&storage, FOREIGN, "run_old_ok", true).await;
    assert_run(&storage, FOREIGN, "run_old_fail", true).await;
    assert_eq!(disk.get(&hash).expect("the blob survives reopening"), bytes);
    storage
        .close()
        .await
        .expect("synthetic fixture operation succeeds");
}

#[tokio::test]
async fn daily_sqlite_retention_accepts_never_independently_for_each_class() {
    let root = tempfile::tempdir().expect("synthetic fixture operation succeeds");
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
    let timers = Timers::new(Arc::new(At));
    let daily = daily(&storage, &timers);
    for (failed_days, keeps_failed) in [(r#""never""#, true), ("1", false)] {
        policy(&storage, PROJECT, r#""never""#, failed_days).await;
        completed(&daily).await;
        assert_run(&storage, PROJECT, "run_ok", true).await;
        assert_run(&storage, PROJECT, "run_fail", keeps_failed).await;
    }
    seed(
        &storage,
        PROJECT,
        "run_fail_again",
        RunStatus::Failed,
        NOW - 500 * DAY,
    )
    .await;
    policy(&storage, PROJECT, "1", r#""never""#).await;
    completed(&daily).await;
    assert_run(&storage, PROJECT, "run_ok", false).await;
    assert_run(&storage, PROJECT, "run_fail_again", true).await;
    storage
        .close()
        .await
        .expect("synthetic fixture operation succeeds");
}

#[tokio::test]
async fn daily_sqlite_retention_propagates_a_rolled_back_write_and_can_retry() {
    let root = tempfile::tempdir().expect("synthetic fixture operation succeeds");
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
    fault
        .arm(CommitFault::RolledBackUnknown)
        .expect("synthetic fixture operation succeeds");
    let error = daily(&storage, &Timers::new(Arc::new(At)))
        .run(JOB)
        .await
        .expect_err("the rolled-back prune must fail");
    assert!(
        matches!(
            error.downcast_ref::<PruneError>(),
            Some(PruneError::Store(error)) if error.to_string().contains("daemon write did not commit")
        ),
        "{error}"
    );
    assert_run(&storage, PROJECT, "run_retry", true).await;
    storage
        .close()
        .await
        .expect("synthetic fixture operation succeeds");
    drop(storage);

    let (storage, _) = open(&path);
    assert_run(&storage, PROJECT, "run_retry", true).await;
    completed(&daily(&storage, &Timers::new(Arc::new(At)))).await;
    assert_run(&storage, PROJECT, "run_retry", false).await;
    storage
        .close()
        .await
        .expect("synthetic fixture operation succeeds");
}

#[tokio::test]
async fn invalid_daily_policy_preserves_events_from_both_classes() {
    let root = tempfile::tempdir().expect("create a synthetic project");
    assert_hermetic(root.path());
    let (storage, _) = open(&root.path().join("data"));
    for (id, status) in [
        ("run_ok", RunStatus::Succeeded),
        ("run_fail", RunStatus::Failed),
    ] {
        seed(&storage, PROJECT, id, status, NOW - 500 * DAY).await;
    }
    let timers = Timers::new(Arc::new(At));
    let daily = daily(&storage, &timers);
    for invalid in ["null", "-1", "1.0", "4294967296", r#""1""#, "never"] {
        policy(&storage, PROJECT, "1", invalid).await;
        let error = daily
            .run(JOB)
            .await
            .expect_err("invalid policy refuses the pass");
        assert!(
            matches!(
                error.downcast_ref::<PruneError>(),
                Some(PruneError::Store(_))
            ),
            "{error}"
        );
        assert!(error.to_string().contains(FAILED_RETENTION_KEY), "{error}");
        assert_run(&storage, PROJECT, "run_ok", true).await;
        assert_run(&storage, PROJECT, "run_fail", true).await;
    }
    storage.close().await.expect("close the synthetic store");
}

#[tokio::test]
async fn stopped_daily_pass_settles_its_batch_and_retries_after_reopen() {
    let root = tempfile::tempdir().expect("create a synthetic project");
    assert_hermetic(root.path());
    let path = root.path().join("data");
    let (storage, _) = open(&path);
    seed(
        &storage,
        PROJECT,
        "run_first",
        RunStatus::Succeeded,
        NOW - 500 * DAY,
    )
    .await;

    let timers = Timers::new(Arc::new(At));
    let jobs = daily(&storage, &timers);
    let (entered, release) = storage.hold_next_event_prune_receipt(PROJECT);
    let stop = CancellationToken::new();
    let driver_stop = stop.clone();
    let due = BTreeMap::from([(JOB, NOW - 1)]);
    let driver = tokio::spawn(async move {
        Driver::new(due)
            .run(&jobs, &At, driver_stop, Duration::ZERO)
            .await
    });

    tokio::time::timeout(BOUND, entered)
        .await
        .expect("the daily batch enters storage")
        .expect("the receipt rendezvous remains open");
    // This run appears after the first selection. Its events must remain
    // available for the next pass if the current one is interrupted.
    seed(
        &storage,
        PROJECT,
        "run_later",
        RunStatus::Succeeded,
        NOW - 500 * DAY,
    )
    .await;

    storage.seal_event_prune(PROJECT);
    timers.close();
    stop.cancel();
    let stopped = tokio::time::timeout(BOUND, driver)
        .await
        .expect("stop ends the timer driver without the held receipt")
        .expect("the synthetic driver returns");
    assert_eq!(stopped.due, BTreeMap::from([(JOB, NOW - 1)]));
    assert!(stopped.interrupted.contains(&JOB));

    {
        let drain = storage.drain_event_prune(PROJECT);
        tokio::pin!(drain);
        assert!(futures::poll!(&mut drain).is_pending());
        release.send(()).expect("release the admitted batch");
        tokio::time::timeout(BOUND, drain)
            .await
            .expect("the admitted batch settles")
            .expect("settlement is known");
    }
    assert_run(&storage, PROJECT, "run_first", false).await;
    assert_run(&storage, PROJECT, "run_later", true).await;
    storage.close().await.expect("close the synthetic store");
    drop(storage);

    let (storage, _) = open(&path);
    daily(&storage, &timers)
        .run(JOB)
        .await
        .expect_err("the closed timer refuses a pass even against the reopened store");
    assert_run(&storage, PROJECT, "run_later", true).await;
    completed(&daily(&storage, &Timers::new(Arc::new(At)))).await;
    assert_run(&storage, PROJECT, "run_first", false).await;
    assert_run(&storage, PROJECT, "run_later", false).await;
    storage
        .close()
        .await
        .expect("close the reopened synthetic store");
}
