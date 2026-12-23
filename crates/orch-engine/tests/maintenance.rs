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
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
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
