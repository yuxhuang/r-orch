//! R56/R57: stored decisions and their recorded samples across a claim
//! refusal, finish and reopen. The recorder lives across store instances.

mod file_ticks;

use file_ticks::FileTicks;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use orch_core::RunUsage;
use orch_core::scheduler::{Decision, Scheduler, SchedulerView};
use orch_core::store::finish::{
    AgentFinish, FinishOutcome, RunFinish, RunOutcome, TaskFinish, TotalsDelta,
};
use orch_core::store::leases::{ClaimOutcome, Lease, NewLease};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, ReadSnapshot, Storage, StorageExt,
};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::TaskStatus::{Cancelled, InProgress, Retrying, Review, Todo};
use orch_domain::{AgentStatus, RunStatus, Task};
use orch_engine::orchestrator::claim_v2::{self, ClaimRequest, ClaimResult, Refusal};
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::MonotonicClock;
use orch_engine::scheduler::stored::{MeasuredTick, TickSettings, TickSnapshot, TickStore};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};

const FIRST: &str = "tsk_first";
const NEXT: &str = "tsk_next";
const PROGRESS: &str = "tsk_progress";
const RETRY: &str = "tsk_retry";
const AGENT_B: &str = "agt_b";
const AGENT_A: &str = "agt_a";
const REFUSED_RUN: &str = "run_refused";
const FINISHED_RUN: &str = "run_finished";

fn caller() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "test".into(),
        },
        project: "synthetic".into(),
    }
}

async fn seed(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (id, status, attempts) in [
                (PROGRESS, InProgress, 1),
                (NEXT, Review, 0),
                (RETRY, Retrying, 1),
                (FIRST, Todo, 0),
            ] {
                unit.create(Entity::Task(Box::new(Task {
                    id: id.into(),
                    status,
                    attempts,
                    ..make_task()
                })))?;
            }
            unit.put_retry(&Retry {
                task: RETRY.into(),
                attempt: 1,
                due_at: 60_000,
                error: "synthetic retry".into(),
            })?;
            // Equal scores, with stored order opposite to id order.
            for id in [AGENT_B, AGENT_A] {
                let mut agent = make_agent();
                agent.id = id.into();
                agent.name = id.into();
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

#[derive(Default)]
struct DecisionClock {
    elapsed_ms: AtomicU64,
    decisions: AtomicU64,
}

impl MonotonicClock for &DecisionClock {
    fn now(&self) -> Duration {
        Duration::from_millis(self.elapsed_ms.load(Ordering::Relaxed))
    }
}

struct TimedScheduler<'a>(&'a DecisionClock);

impl Scheduler for TimedScheduler<'_> {
    fn decide(&self, view: &SchedulerView) -> Decision {
        let elapsed = self.0.decisions.fetch_add(1, Ordering::Relaxed) + 1;
        let decision = LegacyScheduler.decide(view);
        self.0.elapsed_ms.fetch_add(elapsed, Ordering::Relaxed);
        decision
    }
}

async fn tick(
    recorder: &mut MeasuredTick<TimedScheduler<'_>, &DecisionClock>,
    snapshot: &dyn TickSnapshot,
    expected_pair: Option<(&str, &str)>,
    counts: [u64; 4],
    duration_ms: u64,
) -> Decision {
    let decision = recorder
        .tick_snapshot(snapshot, 0, TickSettings::default())
        .await
        .unwrap();
    let pair = match decision.assignments.as_slice() {
        [] => None,
        [pair] => Some((pair.task_id.as_str(), pair.agent_id.as_str())),
        _ => panic!("expected at most one assignment: {decision:?}"),
    };
    assert_eq!(pair, expected_pair, "tick {duration_ms}");
    let sample = recorder.last().expect("the decision recorded a sample");
    assert_eq!(
        sample.open_tasks.iter().collect::<Vec<_>>(),
        [Todo, InProgress, Retrying, Review]
            .into_iter()
            .zip(counts)
            .collect::<Vec<_>>(),
        "tick {duration_ms}: open tasks by status",
    );
    assert_eq!(
        sample.duration,
        Duration::from_millis(duration_ms),
        "tick {duration_ms}: duration of this decision",
    );
    decision
}

async fn claim_request(
    snapshot: &dyn ReadSnapshot,
    decision: Decision,
    run_id: &str,
) -> ClaimRequest {
    let [pair] = decision.assignments.as_slice() else {
        panic!("expected one assignment: {decision:?}");
    };
    let revision = async |kind, id: &str| {
        snapshot
            .get(kind, id)
            .await
            .unwrap()
            .expect("chosen row")
            .revision
    };
    ClaimRequest {
        task_revision: revision(EntityKind::Task, &pair.task_id).await,
        agent_revision: revision(EntityKind::Agent, &pair.agent_id).await,
        task_id: pair.task_id.clone(),
        agent_id: pair.agent_id.clone(),
        run_id: run_id.into(),
        now_ms: 0,
    }
}

async fn take_rival_lease(storage: &dyn Storage) -> Lease {
    let outcome = storage
        .transaction(caller(), Lane::Claims, |unit| {
            unit.claim_lease(
                &NewLease {
                    task: PROGRESS.into(),
                    agent: AGENT_B.into(),
                    run: "run_rival".into(),
                },
                0,
            )
        })
        .await
        .unwrap();
    let ClaimOutcome::Granted(lease) = outcome else {
        panic!("expected a rival lease: {outcome:?}");
    };
    lease
}

async fn finish(storage: &dyn Storage, lease: Lease) {
    let outcome = storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let task = unit
                .get(EntityKind::Task, &lease.task)?
                .expect("claimed task");
            let agent = unit
                .get(EntityKind::Agent, &lease.agent)?
                .expect("claimed agent");
            let (Entity::Task(mut next_task), Entity::Agent(mut next_agent)) =
                (task.entity, agent.entity)
            else {
                panic!("expected task and agent records");
            };
            next_task.status = Cancelled;
            next_task.assignee = None;
            // A cancelled run increments neither score counter.
            next_agent.stats.total_runs += 1;
            unit.finish_run(
                &RunFinish {
                    run: lease.run,
                    lineage: lease.lineage,
                    epoch: lease.epoch,
                    outcome: RunOutcome {
                        status: RunStatus::Cancelled,
                        finished_at: "1970-01-01T00:00:00.001Z".into(),
                        error: None,
                        error_kind: None,
                        tokens: None,
                    },
                    usage: RunUsage::default(),
                    result: None,
                    task: Some(TaskFinish {
                        next: *next_task,
                        expected: task.revision,
                    }),
                    agent: Some(AgentFinish {
                        next: *next_agent,
                        expected: agent.revision,
                    }),
                    retry: None,
                    totals: TotalsDelta {
                        runs: 1,
                        ..Default::default()
                    },
                    remove_workspace: false,
                },
                1,
            )
        })
        .await
        .unwrap();
    assert!(matches!(outcome, FinishOutcome::Finished(_)), "{outcome:?}");
}

async fn change_open_statuses(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (id, status) in [(NEXT, Todo), (PROGRESS, Review), (RETRY, Review)] {
                let row = unit.get(EntityKind::Task, id)?.expect("task to update");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected task {id}");
                };
                task.status = status;
                unit.update(Entity::Task(task), row.revision)?;
            }
            unit.delete_retry(RETRY)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn scenario<S: TickStore>(open: impl Fn() -> S, close: impl AsyncFn(S)) {
    let storage = open();
    seed(&storage).await;
    let clock = DecisionClock::default();
    let mut recorder = MeasuredTick::new(TimedScheduler(&clock), &clock).with_page_limit(2);
    assert!(recorder.last().is_none());

    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    let decision = tick(
        &mut recorder,
        snapshot.as_ref(),
        Some((FIRST, AGENT_B)),
        [1, 1, 1, 1],
        1,
    )
    .await;
    let request = claim_request(snapshot.rows(), decision, REFUSED_RUN).await;
    let initial_sample = recorder.last().unwrap().clone();
    drop(snapshot);

    let rival = take_rival_lease(&storage).await;
    let refused = claim_v2::claim(&storage, caller(), request.clone())
        .await
        .unwrap();
    assert_eq!(refused, ClaimResult::Refused(Refusal::Held(rival.clone())));
    assert_eq!(recorder.last(), Some(&initial_sample));
    storage
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.release_lease(&rival.task, &rival.lineage, rival.epoch)
        })
        .await
        .unwrap();

    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    assert!(
        snapshot
            .rows()
            .get(EntityKind::Run, REFUSED_RUN)
            .await
            .unwrap()
            .is_none()
    );
    let decision = tick(
        &mut recorder,
        snapshot.as_ref(),
        Some((FIRST, AGENT_B)),
        [1, 1, 1, 1],
        2,
    )
    .await;
    let next_request = claim_request(snapshot.rows(), decision, FINISHED_RUN).await;
    assert_eq!(next_request.agent_revision, request.agent_revision);
    assert_eq!(next_request.task_revision, request.task_revision);
    drop(snapshot);

    let result = claim_v2::claim(&storage, caller(), next_request)
        .await
        .unwrap();
    let ClaimResult::Reserved { lease, .. } = result else {
        panic!("expected the reservation to succeed: {result:?}");
    };
    assert_eq!(
        (
            lease.task.as_str(),
            lease.agent.as_str(),
            lease.run.as_str()
        ),
        (FIRST, AGENT_B, FINISHED_RUN),
    );
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    tick(&mut recorder, snapshot.as_ref(), None, [0, 2, 1, 1], 3).await;
    drop(snapshot);

    finish(&storage, lease).await;
    change_open_statuses(&storage).await;
    close(storage).await;

    let storage = open();
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    assert!(snapshot.rows().read_leases().await.unwrap().is_empty());
    for id in [AGENT_B, AGENT_A] {
        let row = snapshot
            .rows()
            .get(EntityKind::Agent, id)
            .await
            .unwrap()
            .unwrap();
        let Entity::Agent(agent) = row.entity else {
            panic!("expected agent {id}");
        };
        assert_eq!(
            (
                agent.status,
                agent.current_task,
                agent.stats.tasks_completed,
                agent.stats.tasks_failed,
            ),
            (AgentStatus::Idle, None, 0, 0),
            "{id} is still eligible with its original score",
        );
    }
    tick(
        &mut recorder,
        snapshot.as_ref(),
        Some((NEXT, AGENT_A)),
        [1, 0, 0, 2],
        4,
    )
    .await;
    drop(snapshot);
    close(storage).await;
}

#[tokio::test]
async fn recorded_tick_tracks_tied_rotation_across_refusal_and_reopen_on_files() {
    let root = tempfile::tempdir().unwrap();
    scenario(
        || FileTicks::new(root.path()),
        async |storage| drop(storage),
    )
    .await;
}

fn sqlite(root: &Path) -> SqliteStorage {
    let data_dir = DataDir::acquire(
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
    SqliteStorage::open(Arc::new(data_dir), StorageOptions::default()).unwrap()
}

#[tokio::test]
async fn recorded_tick_tracks_tied_rotation_across_refusal_and_reopen_on_sqlite() {
    let root = tempfile::tempdir().unwrap();
    scenario(
        || sqlite(root.path()),
        async |storage| storage.close().await.unwrap(),
    )
    .await;
}
