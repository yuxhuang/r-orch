//! The daily `events.prune` job (R62) over the real SQLite adapter. Runs are
//! seeded and read back through the storage port only.

use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use orch_core::RunUsage;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::events::SequencedEvent;
use orch_core::store::finish::{RunFinish, RunOutcome, RunResult, TotalsDelta};
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::store::{Caller, EntityKind, Lane, Principal, Storage, StorageExt};
use orch_core::test_support::assert_hermetic;
use orch_domain::{Run, RunEvent, RunEventType, RunStatus};
use orch_engine::maintenance::prune::{self, EventPruner, Pruned, Retention};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{self, CommitControl, CommitFault};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};

const DAY: i64 = 86_400_000;
/// 2026-01-01T00:00:00Z, when every finished run of these tests finished.
const FINISH: i64 = 1_767_225_600_000;

/// The storage clock. It can also arm a COMMIT fault on a later reading.
#[derive(Default)]
struct TestClock {
    now: AtomicI64,
    fuse: AtomicUsize,
    control: OnceLock<CommitControl>,
    #[cfg(target_os = "linux")]
    preview_cancel: OnceLock<tokio_util::sync::CancellationToken>,
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        #[cfg(target_os = "linux")]
        if let Some(token) = self.preview_cancel.get() {
            token.cancel();
        }
        let armed = self
            .fuse
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if armed == Ok(1) {
            self.control
                .get()
                .unwrap()
                .arm(CommitFault::RolledBackUnknown)
                .unwrap();
        }
        self.now.load(Ordering::SeqCst)
    }
    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now.load(Ordering::SeqCst))
    }
}

/// What the composition root will do: hand the job the adapter's prune.
struct Sqlite(SqliteStorage);

#[async_trait]
impl EventPruner for Sqlite {
    async fn prune(
        &self,
        caller: Caller,
        retention: Retention,
    ) -> orch_core::store::Result<Pruned> {
        let (runs, events) = self
            .0
            .prune_retained_run_events(caller, retention.success_days, retention.failed_days)
            .await?;
        Ok(Pruned { runs, events })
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

fn open(root: &Path, clock: &Arc<TestClock>) -> Sqlite {
    assert_hermetic(root);
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let options = StorageOptions {
        clock: clock.clone(),
        ..StorageOptions::default()
    };
    let (storage, control) = test_support::open(Arc::new(data), options).unwrap();
    // Each instance has its own arm; a test that reopens does not use it again.
    let _ = clock.control.set(control);
    Sqlite(storage)
}

struct Fixture {
    root: tempfile::TempDir,
    clock: Arc<TestClock>,
    pruner: Sqlite,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let clock = Arc::new(TestClock::default());
        clock.now.store(FINISH, Ordering::SeqCst);
        let pruner = open(root.path(), &clock);
        Self {
            root,
            clock,
            pruner,
        }
    }

    fn at(&self, now: i64) {
        self.clock.now.store(now, Ordering::SeqCst);
    }

    /// A claimed run with `events` events, finished at [`FINISH`] unless
    /// `status` is `Running`, with a result that names the run.
    async fn run(&self, project: &str, id: &str, status: RunStatus, events: u64) {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id": id, "task_id": format!("t-{id}"), "agent_id": format!("a-{id}"),
            "attempt": 1, "status": "preparing", "started_at": "2025-12-31T00:00:00Z",
            "workspace_path": "/synthetic", "prompt": "synthetic"
        }))
        .unwrap();
        let batch: Vec<SequencedEvent> = (1..=events)
            .map(|seq| SequencedEvent {
                seq,
                event: RunEvent {
                    timestamp: "2026-01-01T00:00:00Z".into(),
                    event_type: RunEventType::AgentOutput,
                    data: serde_json::json!({ "seq": seq }),
                },
            })
            .collect();
        let id = id.to_owned();
        self.pruner
            .0
            .transaction(owner(project), Lane::Claims, move |unit| {
                let ClaimedRunOutcome::Granted { lease, .. } =
                    unit.allocate_claimed_run(run, FINISH)?
                else {
                    panic!("fresh allocation held");
                };
                unit.append_events(&id, &lease.lineage, lease.epoch, &batch)?;
                if status != RunStatus::Running {
                    unit.finish_run(
                        &RunFinish {
                            run: id.clone(),
                            lineage: lease.lineage,
                            epoch: lease.epoch,
                            outcome: RunOutcome {
                                status,
                                finished_at: "2026-01-01T00:00:00Z".into(),
                                error: None,
                                error_kind: None,
                                tokens: None,
                            },
                            usage: RunUsage::default(),
                            result: Some(RunResult {
                                summary: format!("result of {id}"),
                            }),
                            task: None,
                            agent: None,
                            retry: None,
                            totals: TotalsDelta::default(),
                            remove_workspace: false,
                        },
                        FINISH,
                    )?;
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn events(&self, project: &str, id: &str) -> u64 {
        let view = self.pruner.0.read(owner(project)).await.unwrap();
        let mut count = 0;
        let mut after = 0;
        loop {
            let page = view.read_events(id, after, 1_000).await.unwrap();
            let Some(last) = page.last() else {
                return count;
            };
            after = last.seq;
            count += page.len() as u64;
        }
    }

    async fn pass(&self, project: &str, retention: Retention) -> Pruned {
        let done = prune::run(&self.pruner, &*self.clock, owner(project), retention)
            .await
            .unwrap();
        assert_eq!(
            done.next_due_at,
            self.clock.now.load(Ordering::SeqCst) + DAY
        );
        done.pruned
    }
}

fn pruned(runs: u64, events: u64) -> Pruned {
    Pruned { runs, events }
}

const RUNS: [(&str, RunStatus); 5] = [
    ("succeeded", RunStatus::Succeeded),
    ("failed", RunStatus::Failed),
    ("timed-out", RunStatus::TimedOut),
    ("cancelled", RunStatus::Cancelled),
    ("running", RunStatus::Running),
];

#[tokio::test]
async fn events_are_pruned_by_outcome_and_age() {
    let fixture = Fixture::new();
    for (id, status) in RUNS {
        fixture.run("p", id, status, 2).await;
    }
    let retention = Retention::default();

    fixture.at(FINISH + 90 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(0, 0));
    fixture.at(FINISH + 90 * DAY + 1);
    assert_eq!(fixture.pass("p", retention).await, pruned(1, 2));
    assert_eq!(fixture.events("p", "succeeded").await, 0);
    assert_eq!(fixture.events("p", "failed").await, 2);

    fixture.at(FINISH + 365 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(0, 0));
    fixture.at(FINISH + 365 * DAY + 1);
    assert_eq!(fixture.pass("p", retention).await, pruned(3, 6));
    for id in ["failed", "timed-out", "cancelled"] {
        assert_eq!(fixture.events("p", id).await, 0, "{id}");
    }
    fixture.at(FINISH + 9_999 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(0, 0));
    assert_eq!(fixture.events("p", "running").await, 2);
}

#[tokio::test]
async fn configured_ages_replace_the_defaults() {
    let fixture = Fixture::new();
    fixture.run("p", "succeeded", RunStatus::Succeeded, 1).await;
    fixture.run("p", "failed", RunStatus::Failed, 1).await;
    let retention = Retention {
        success_days: Some(400),
        failed_days: Some(7),
    };
    fixture.at(FINISH + 366 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(1, 1));
    assert_eq!(fixture.events("p", "succeeded").await, 1);
    assert_eq!(fixture.events("p", "failed").await, 0);
}

#[tokio::test]
async fn never_disables_pruning() {
    for (retention, left) in [
        (
            Retention {
                success_days: None,
                ..Retention::default()
            },
            [1, 0],
        ),
        (
            Retention {
                failed_days: None,
                ..Retention::default()
            },
            [0, 1],
        ),
        (
            Retention {
                success_days: None,
                failed_days: None,
            },
            [1, 1],
        ),
    ] {
        let fixture = Fixture::new();
        fixture.run("p", "succeeded", RunStatus::Succeeded, 1).await;
        fixture.run("p", "failed", RunStatus::Failed, 1).await;
        fixture.at(FINISH + 9_999 * DAY);
        fixture.pass("p", retention).await;
        let got = [
            fixture.events("p", "succeeded").await,
            fixture.events("p", "failed").await,
        ];
        assert_eq!(got, left, "{retention:?}");
    }
}

#[tokio::test]
async fn results_survive_pruning() {
    let fixture = Fixture::new();
    fixture.run("p", "succeeded", RunStatus::Succeeded, 3).await;
    fixture.run("p", "failed", RunStatus::Failed, 3).await;
    fixture.at(FINISH + 9_999 * DAY);
    assert_eq!(fixture.pass("p", Retention::default()).await, pruned(2, 6));
    let view = fixture.pruner.0.read(owner("p")).await.unwrap();
    for id in ["succeeded", "failed"] {
        assert_eq!(
            view.read_run_result(id).await.unwrap(),
            Some(RunResult {
                summary: format!("result of {id}"),
            })
        );
        assert!(view.get(EntityKind::Run, id).await.unwrap().is_some());
        assert!(view.read_run_usage(id).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn pruning_stays_in_the_callers_project() {
    let fixture = Fixture::new();
    fixture.run("p", "r", RunStatus::Succeeded, 2).await;
    fixture.run("q", "r", RunStatus::Succeeded, 3).await;
    fixture.at(FINISH + 9_999 * DAY);
    assert_eq!(fixture.pass("p", Retention::default()).await, pruned(1, 2));
    assert_eq!(fixture.events("p", "r").await, 0);
    assert_eq!(fixture.events("q", "r").await, 3);
}

/// A pass that fails part way keeps what it committed, and after a restart the
/// next pass deletes the rest.
#[tokio::test]
async fn an_interrupted_prune_resumes() {
    const EVENTS: u64 = 2_003;
    let fixture = Fixture::new();
    fixture.run("p", "r", RunStatus::Succeeded, EVENTS).await;
    fixture.at(FINISH + 9_999 * DAY);
    // The pass reads the storage clock for its cutoff and then once for each
    // writer transaction, so the third reading faults the second transaction.
    fixture.clock.fuse.store(3, Ordering::SeqCst);
    let failed = prune::run(
        &fixture.pruner,
        &*fixture.clock,
        owner("p"),
        Retention::default(),
    )
    .await;
    assert!(failed.is_err(), "no new due time for a failed pass");
    let left = fixture.events("p", "r").await;
    // One transaction holds at most 1,000 rows, events and run updates alike.
    assert!(left < EVENTS && left > EVENTS - 1_000, "{left}");

    let Fixture {
        root,
        clock,
        pruner,
    } = fixture;
    pruner.0.close().await.unwrap();
    let pruner = open(root.path(), &clock);
    let fixture = Fixture {
        root,
        clock,
        pruner,
    };
    assert_eq!(
        fixture.pass("p", Retention::default()).await,
        pruned(1, left)
    );
    assert_eq!(fixture.events("p", "r").await, 0);
    assert_eq!(fixture.pass("p", Retention::default()).await, pruned(0, 0));
}

#[cfg(target_os = "linux")]
mod owner_preview {
    use super::*;
    use orch_engine::container::{
        PrunePreview, PrunePreviewError, PruneSession, preview_event_prune,
    };
    use tokio_util::sync::CancellationToken;

    async fn preview(
        fixture: &Fixture,
        policy: Retention,
        older_than: Option<u32>,
    ) -> PrunePreview {
        preview_event_prune(
            &fixture.pruner.0,
            "p",
            &owner("p"),
            PruneSession::LocalSocket,
            policy,
            older_than,
            &CancellationToken::new(),
        )
        .await
        .unwrap()
    }

    async fn reopen(fixture: Fixture) -> Fixture {
        let Fixture {
            root,
            clock,
            pruner,
        } = fixture;
        pruner.0.close().await.unwrap();
        let pruner = open(root.path(), &clock);
        Fixture {
            root,
            clock,
            pruner,
        }
    }

    #[tokio::test]
    async fn counts_multiple_pages_and_preserves_runs_events_and_results_on_reopen() {
        let fixture = Fixture::new();
        // Cross the 64-run snapshot bound and the 1,000-row writer limit.
        for index in 0..65 {
            let events = if index == 64 { 1_001 } else { 2 };
            fixture
                .run("p", &format!("r-{index:02}"), RunStatus::Succeeded, events)
                .await;
        }
        fixture.run("q", "r-64", RunStatus::Succeeded, 4).await;
        fixture.at(FINISH + 400 * DAY);
        let view = fixture.pruner.0.read(owner("p")).await.unwrap();
        let before = view.get(EntityKind::Run, "r-64").await.unwrap().unwrap();
        drop(view);

        assert_eq!(
            preview(&fixture, Retention::default(), None).await,
            PrunePreview {
                runs: 65,
                events: 1_129,
                explanations: vec![],
            }
        );

        let fixture = reopen(fixture).await;
        let view = fixture.pruner.0.read(owner("p")).await.unwrap();
        let after = view.get(EntityKind::Run, "r-64").await.unwrap().unwrap();
        assert_eq!(after, before);
        assert_eq!(
            view.read_run_result("r-64").await.unwrap(),
            Some(RunResult {
                summary: "result of r-64".into(),
            })
        );
        assert_eq!(fixture.events("p", "r-64").await, 1_001);
        assert_eq!(fixture.events("q", "r-64").await, 4);
        let again = preview(&fixture, Retention::default(), None).await;
        assert_eq!((again.runs, again.events), (65, 1_129));
    }

    #[tokio::test]
    async fn keeps_the_per_class_floors_and_explains_never() {
        let fixture = Fixture::new();
        fixture.run("p", "success", RunStatus::Succeeded, 2).await;
        fixture.run("p", "failure", RunStatus::Failed, 3).await;
        let policy = Retention {
            success_days: Some(90),
            failed_days: Some(365),
        };

        fixture.at(FINISH + 180 * DAY);
        let at_cutoff = preview(&fixture, policy, Some(180)).await;
        assert_eq!((at_cutoff.runs, at_cutoff.events), (0, 0));
        fixture.at(FINISH + 180 * DAY + 1);
        let after_cutoff = preview(&fixture, policy, Some(180)).await;
        assert_eq!((after_cutoff.runs, after_cutoff.events), (1, 2));
        assert_eq!(
            after_cutoff.explanations,
            [
                "failed runs: kept for 365 days by configuration; --older-than 180 has no effect. To prune sooner, change retention.events.failed_days.",
            ]
        );

        fixture.at(FINISH + 365 * DAY + 1);
        let policy = Retention {
            success_days: None,
            ..policy
        };
        let mixed = preview(&fixture, policy, Some(30)).await;
        assert_eq!((mixed.runs, mixed.events), (1, 3));
        assert_eq!(
            mixed.explanations,
            [
                "successful runs: events are kept forever by configuration (never); --older-than 30 has no effect. To prune sooner, change retention.events.success_days.",
                "failed runs: kept for 365 days by configuration; --older-than 30 has no effect. To prune sooner, change retention.events.failed_days.",
            ]
        );
        let max = preview(&fixture, policy, Some(u32::MAX)).await;
        assert_eq!((max.runs, max.events), (0, 0));
        assert_eq!(
            max.explanations,
            [format!(
                "successful runs: events are kept forever by configuration (never); --older-than {} has no effect. To prune sooner, change retention.events.success_days.",
                u32::MAX,
            )]
        );

        let never = Retention {
            success_days: None,
            failed_days: None,
        };
        let report = preview(&fixture, never, None).await;
        assert_eq!((report.runs, report.events), (0, 0));
        assert_eq!(
            report.explanations,
            [
                "successful runs: events are kept forever by configuration (never). To prune sooner, change retention.events.success_days.",
                "failed runs: events are kept forever by configuration (never). To prune sooner, change retention.events.failed_days.",
            ]
        );
    }

    #[tokio::test]
    async fn refuses_wrong_project_principal_and_session_before_reading() {
        let fixture = Fixture::new();
        fixture.pruner.0.close().await.unwrap();
        let worker = Caller {
            principal: Principal::Worker {
                identity: "synthetic".into(),
            },
            ..owner("p")
        };
        let task = Caller {
            principal: Principal::Task {
                identity: "synthetic".into(),
                task: "t".into(),
                run: "r".into(),
                lineage: "l".into(),
                epoch: 1,
            },
            ..owner("p")
        };
        let cancel = CancellationToken::new();
        for (caller, session) in [
            (worker, PruneSession::LocalSocket),
            (task, PruneSession::LocalSocket),
            (owner("q"), PruneSession::LocalSocket),
            (owner("p"), PruneSession::Remote),
            (owner("p"), PruneSession::Mcp),
            (owner("p"), PruneSession::Agent),
        ] {
            let result = preview_event_prune(
                &fixture.pruner.0,
                "p",
                &caller,
                session,
                Retention::default(),
                None,
                &cancel,
            )
            .await;
            assert!(
                matches!(result, Err(PrunePreviewError::NotPermitted)),
                "{caller:?} {session:?}: {result:?}"
            );
        }
        let result = preview_event_prune(
            &fixture.pruner.0,
            "p",
            &owner("p"),
            PruneSession::LocalSocket,
            Retention::default(),
            None,
            &cancel,
        )
        .await;
        assert!(
            matches!(result, Err(PrunePreviewError::Store(_))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn interruption_after_admission_leaves_a_fresh_preview_unchanged() {
        let fixture = Fixture::new();
        fixture.run("p", "r", RunStatus::Succeeded, 3).await;
        fixture.at(FINISH + 100 * DAY);
        let cancel = CancellationToken::new();
        // The storage cutoff sample cancels before the first snapshot replies.
        fixture.clock.preview_cancel.set(cancel.clone()).unwrap();
        let result = preview_event_prune(
            &fixture.pruner.0,
            "p",
            &owner("p"),
            PruneSession::LocalSocket,
            Retention::default(),
            None,
            &cancel,
        )
        .await;
        assert!(cancel.is_cancelled());
        assert!(
            matches!(result, Err(PrunePreviewError::Interrupted)),
            "{result:?}"
        );

        let fixture = reopen(fixture).await;
        assert_eq!(fixture.events("p", "r").await, 3);
        let report = preview(&fixture, Retention::default(), None).await;
        assert_eq!((report.runs, report.events), (1, 3));
    }
}
