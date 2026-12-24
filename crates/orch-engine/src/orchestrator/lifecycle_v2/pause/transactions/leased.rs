//! A selected task that still holds its run's lease. A claim moves its task to
//! `in_progress` in the same unit, so these rows are stored custody: the pause
//! settles each execution it can name, or refuses whole.

use orch_core::{
    store::{finish::FinishOutcome, leases::ClaimedRunOutcome},
    test_support::process::FakeHeldProcessManager,
};
use orch_domain::{AgentStatus, RunStatus};

use super::*;
use crate::{
    container::finish_spool::port::FinishRecord,
    orchestrator::lifecycle_v2::{
        evaluate_finish,
        finish::disposal_record_for,
        process_stop::{ReplayPage, replay_page},
    },
};

const START: &str = "synthetic-start";

/// A selected task and the run its lease stands for.
#[derive(Clone, Copy)]
struct Held {
    task: &'static str,
    agent: &'static str,
    run: &'static str,
    /// Recorded once the start committed; without it the run is `preparing`.
    pid: Option<u32>,
    claimed_at: i64,
}

/// Four of the seven selected tasks: the assignee's own, a `preparing` run, and
/// one whose lease expired long ago.
const HELD: [Held; 4] = [
    Held {
        task: "tsk_retrying",
        agent: AGENT,
        run: "run_retrying",
        pid: Some(4001),
        claimed_at: NOW,
    },
    Held {
        task: "tsk_todo",
        agent: "agt_preparing",
        run: "run_preparing",
        pid: None,
        claimed_at: NOW,
    },
    Held {
        task: "tsk_seven_1",
        agent: "agt_third",
        run: "run_third",
        pid: Some(4002),
        claimed_at: NOW,
    },
    Held {
        task: "tsk_seven_2",
        agent: "agt_expired",
        run: "run_expired",
        pid: Some(4003),
        claimed_at: 0,
    },
];
const UNHELD: [&str; 3] = ["tsk_seven_3", "tsk_seven_4", "tsk_seven_5"];
/// Running work of the same goal, which the pause does not select.
const RUNNING: Held = Held {
    task: "tsk_running",
    agent: "agt_running",
    run: "run_running",
    pid: Some(4009),
    claimed_at: NOW,
};

fn run(id: &str, task: &str, agent: &str, pid: Option<u32>) -> orch_domain::Run {
    let mut run = orch_core::test_support::make_run();
    run.id = id.into();
    run.task_id = task.into();
    run.agent_id = agent.into();
    run.status = if pid.is_some() {
        RunStatus::Running
    } else {
        RunStatus::Preparing
    };
    run.pid = pid;
    run.process_start = pid.map(|_| START.into());
    run
}

/// Binds the agent to the task and claims its run through the port.
fn hold(unit: &mut dyn UnitOfWork, held: Held) -> orch_core::store::Result<()> {
    let row = unit.get(EntityKind::Agent, held.agent)?.unwrap();
    let Entity::Agent(mut bound) = row.entity else {
        panic!("expected agent")
    };
    bound.status = AgentStatus::Running;
    bound.current_task = Some(held.task.into());
    unit.update(Entity::Agent(bound), row.revision)?;
    let claimed = unit.allocate_claimed_run(
        run(held.run, held.task, held.agent, held.pid),
        held.claimed_at,
    )?;
    assert!(matches!(claimed, ClaimedRunOutcome::Granted { .. }));
    Ok(())
}

/// Seven selected tasks, four of them held, beside running work and an earlier
/// run of a held task.
async fn seed_held(f: &Fixture) {
    f.seed().await;
    f.write(|unit| {
        for held in HELD.into_iter().skip(1).chain([RUNNING]) {
            unit.create(agent(held.agent))?;
        }
        for held in HELD.into_iter().skip(2) {
            unit.create(pending(held.task, "todo"))?;
        }
        for id in UNHELD {
            unit.create(pending(id, "todo"))?;
        }
        unit.create(pending(RUNNING.task, "in_progress"))?;
        let mut history = run("run_history", "tsk_retrying", AGENT, None);
        history.started_at = iso_from_epoch_ms(0);
        history.status = RunStatus::Failed;
        history.finished_at = Some(iso_from_epoch_ms(1));
        unit.create(Entity::Run(Box::new(history)))?;
        for held in HELD.into_iter().chain([RUNNING]) {
            hold(unit, held)?;
        }
        Ok(())
    })
    .await;
}

/// A listing's order follows the rows' statuses, so rows compare by id.
fn by_id(mut rows: Vec<Record>) -> Vec<Record> {
    rows.sort_by_key(|row| match &row.entity {
        Entity::Goal(goal) => goal.id.clone(),
        Entity::Task(task) => task.id.clone(),
        Entity::Agent(agent) => agent.id.clone(),
        Entity::Run(run) => run.id.clone(),
        other => panic!("unexpected row {other:?}"),
    });
    rows
}

fn updated(mut record: Record, change: impl FnOnce(&mut Entity)) -> Record {
    change(&mut record.entity);
    record.revision = record.revision.next().unwrap();
    record
}

/// `before` as the pause of [`seed_held`] leaves it, apart from its intents.
fn settled(before: &State) -> (Vec<Record>, Vec<Record>, Vec<Record>, Vec<Record>) {
    let at = iso_from_epoch_ms(NOW);
    let goals = before
        .goals
        .iter()
        .cloned()
        .map(|row| {
            updated(row, |entity| {
                let Entity::Goal(goal) = entity else {
                    panic!("expected goal")
                };
                goal.status = GoalStatus::Paused;
                goal.updated_at = Some(at.clone());
            })
        })
        .collect();
    let tasks = before
        .tasks
        .iter()
        .cloned()
        .map(|row| match &row.entity {
            Entity::Task(task) if task.id == RUNNING.task => row,
            _ => updated(row, |entity| {
                let Entity::Task(task) = entity else {
                    panic!("expected task")
                };
                task.status = TaskStatus::Cancelled;
                task.updated_at = at.clone();
            }),
        })
        .collect();
    let agents = before
        .agents
        .iter()
        .cloned()
        .map(|row| {
            let Entity::Agent(stored) = &row.entity else {
                panic!("expected agent")
            };
            if !HELD.iter().any(|held| held.agent == stored.id) {
                return row;
            }
            let assignee = stored.id == AGENT;
            let idle = updated(row, |entity| {
                let Entity::Agent(agent) = entity else {
                    panic!("expected agent")
                };
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
            });
            if !assignee {
                return idle;
            }
            // Its last active goal is paused, so it leaves autonomous mode too.
            updated(idle, |entity| {
                let Entity::Agent(agent) = entity else {
                    panic!("expected agent")
                };
                agent.autonomous = Some(false);
            })
        })
        .collect();
    let runs = before
        .runs
        .iter()
        .cloned()
        .map(|row| {
            let Entity::Run(stored) = &row.entity else {
                panic!("expected run")
            };
            if !HELD.iter().any(|held| held.run == stored.id) {
                return row;
            }
            updated(row, |entity| {
                let Entity::Run(run) = entity else {
                    panic!("expected run")
                };
                run.status = RunStatus::Cancelled;
                run.finished_at = Some(at.clone());
            })
        })
        .collect();
    (goals, tasks, agents, runs)
}

/// The runs the pause asked to stop, in no particular order.
fn stops(intents: &[Intent]) -> Vec<&str> {
    let mut runs: Vec<_> = intents
        .iter()
        .map(|intent| match &intent.payload {
            IntentPayload::ProcessStop { run } => {
                assert_eq!((intent.created_at, intent.done_at), (NOW, None));
                run.as_str()
            }
            other => panic!("unexpected intent {other:?}"),
        })
        .collect();
    runs.sort();
    runs
}

/// Every held execution ended, and nothing else moved.
fn assert_settled(before: &State, after: &State) {
    let (goals, tasks, agents, runs) = settled(before);
    assert_eq!(by_id(after.goals.clone()), by_id(goals));
    assert_eq!(by_id(after.tasks.clone()), by_id(tasks));
    assert_eq!(by_id(after.agents.clone()), by_id(agents));
    assert_eq!(by_id(after.runs.clone()), by_id(runs));
    assert!(after.retries.is_empty());
    let kept: Vec<_> = before
        .leases
        .iter()
        .filter(|lease| lease.run == RUNNING.run)
        .cloned()
        .collect();
    assert_eq!(after.leases, kept);
}

/// One R28 pass against processes that are all gone.
async fn replay(f: &Fixture) -> ReplayPage {
    replay_page(
        f.storage.as_ref(),
        &caller(),
        &FakeHeldProcessManager::new(),
        &FixedClock::at(NOW),
        0,
        100,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn pause_ends_the_run_of_every_leased_task_it_cancels() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        seed_held(&f).await;
        // A removal left from before this pause stays for the report (E451).
        f.write(|unit| {
            unit.add_intent(
                &IntentPayload::WorkspaceRemove {
                    task: "tsk_todo".into(),
                },
                0,
            )?;
            Ok(())
        })
        .await;
        let before = f.state().await;
        assert_eq!((before.leases.len(), before.intents.len()), (5, 1));

        assert_eq!(f.pause().await.unwrap(), Outcome::Paused);

        let mut after = f.state().await;
        assert_settled(&before, &after);
        assert_eq!(after.intents[0], before.intents[0], "sqlite={sqlite}");
        // One stop per recorded process. No removal is asked for, and the
        // earlier run of a cancelled task is not stopped.
        assert_eq!(
            stops(&after.intents[1..]),
            ["run_expired", "run_retrying", "run_third"],
            "sqlite={sqlite}"
        );

        assert_eq!(
            f.pause.apply(request(Revision::ONE)).await.unwrap(),
            Outcome::Replay
        );
        assert_eq!(f.state().await, after);
        assert_eq!(replay(&f).await.finished, 3);
        after.intents = before.intents;
        assert_eq!(f.state().await, after, "after stop replay, sqlite={sqlite}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leased_pause_is_all_or_nothing_and_signals_nothing_before_commit() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        seed_held(&f).await;
        let before = f.state().await;
        assert_eq!(before.task("tsk_todo").status, TaskStatus::Todo);
        assert_eq!(before.task("tsk_retrying").status, TaskStatus::Retrying);
        assert_eq!(before.retries, [retry("tsk_retrying")]);
        assert_eq!(before.task(RUNNING.task).status, TaskStatus::InProgress);
        assert!(before.leases.iter().any(|lease| lease.run == RUNNING.run));
        assert!(before.runs.iter().any(|row| matches!(
            &row.entity,
            Entity::Run(run) if run.id == "run_history" && run.task_id == "tsk_retrying"
        )));

        for commit in [false, true] {
            let (cut, staged, release) = WriterCut::new(f.storage.clone());
            let observe = async {
                tokio::time::timeout(Duration::from_secs(60), staged)
                    .await
                    .expect("the pause never staged a write")
                    .unwrap();
                assert_eq!(f.state().await, before);
                // The consumer finds nothing to stop before the commit.
                assert_eq!(replay(&f).await, ReplayPage::default());
                release.send(commit).unwrap();
            };
            let (outcome, ()) = tokio::join!(f.pause.commit(&cut, request(Revision::ONE)), observe);
            if commit {
                assert_eq!(outcome.unwrap(), Outcome::Paused);
            } else {
                assert!(matches!(outcome, Err(StoreError::Unrepresentable)));
                // Reread both selected tasks, the retry and the controls before
                // the next pause can mask any leaked write.
                assert_eq!(f.state().await, before, "after rollback, sqlite={sqlite}");
            }
        }

        assert_settled(&before, &f.state().await);
        assert_eq!(replay(&f).await.finished, 3, "sqlite={sqlite}");
    }
}

#[tokio::test]
async fn sqlite_commit_rollback_keeps_every_lease_and_leaves_no_stop_intent() {
    let f = Fixture::new(true).await;
    seed_held(&f).await;
    let before = f.state().await;
    recovery_fixture::roll_back_next_commit(f.fault.as_ref().unwrap());
    assert!(f.pause.apply(request(Revision::ONE)).await.is_err());
    assert_eq!(f.state().await, before);
    assert_eq!(
        f.pause.apply(request(Revision::ONE)).await.unwrap(),
        Outcome::Paused
    );
    assert_settled(&before, &f.state().await);
}

/// Stored rows that stop a lease from describing one execution.
#[derive(Debug, Clone, Copy)]
enum Broken {
    RunFinished,
    RunningWithoutPid,
    AgentOnNoTask,
    AgentAbsent,
}

fn damage(unit: &mut dyn UnitOfWork, broken: Broken, held: Held) -> orch_core::store::Result<()> {
    match broken {
        Broken::RunFinished | Broken::RunningWithoutPid => {
            let row = unit.get(EntityKind::Run, held.run)?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run")
            };
            if matches!(broken, Broken::RunFinished) {
                run.status = RunStatus::Succeeded;
            } else {
                run.pid = None;
                run.process_start = None;
            }
            unit.update(Entity::Run(run), row.revision)?;
        }
        Broken::AgentOnNoTask => {
            let row = unit.get(EntityKind::Agent, held.agent)?.unwrap();
            let Entity::Agent(mut agent) = row.entity else {
                panic!("expected agent")
            };
            agent.current_task = None;
            unit.update(Entity::Agent(agent), row.revision)?;
        }
        Broken::AgentAbsent => {
            let row = unit.get(EntityKind::Agent, held.agent)?.unwrap();
            unit.delete(EntityKind::Agent, held.agent, row.revision)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn one_lease_without_its_execution_refuses_every_settlement() {
    use Broken::*;
    for broken in [RunFinished, RunningWithoutPid, AgentOnNoTask, AgentAbsent] {
        for sqlite in [true, false] {
            let f = Fixture::new(sqlite).await;
            seed_held(&f).await;
            // Judged after every todo task and its lease.
            f.write(move |unit| damage(unit, broken, HELD[0])).await;
            let before = f.state().await;

            assert_eq!(
                f.pause().await.unwrap(),
                Outcome::ActiveExecution,
                "{broken:?} sqlite={sqlite}"
            );
            assert_eq!(f.state().await, before, "{broken:?} sqlite={sqlite}");
        }
    }
}

#[tokio::test]
async fn stale_restart_session_cannot_pause_a_leased_task() {
    for sqlite in [true, false] {
        let mut f = Fixture::new(sqlite).await;
        seed_held(&f).await;
        let before = f.state().await;
        Arc::get_mut(&mut f.pause.authority)
            .unwrap()
            .session
            .sequence += 1;
        assert!(matches!(
            f.pause.apply(request(Revision::ONE)).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(f.state().await, before);
    }
}

async fn finish(f: &Fixture, record: FinishRecord) -> Result<FinishOutcome, StoreError> {
    f.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let finish = evaluate_finish(unit, &record)?;
            unit.finish_run(&finish, record.policy.now_ms)
        })
        .await
}

/// A running task of the goal held by its assignee, with its supervisor's
/// finish record.
async fn finishing(f: &Fixture) -> FinishRecord {
    let mut record = disposal_record_for(
        f.storage.as_ref(),
        "synthetic",
        "run_finishing",
        "tsk_finishing",
        AGENT,
    )
    .await;
    f.write(|unit| {
        unit.create(goal(GOAL, "active", Some(AGENT)))?;
        let row = unit.get(EntityKind::Task, "tsk_finishing")?.unwrap();
        let Entity::Task(mut task) = row.entity else {
            panic!("expected task")
        };
        task.goal_id = Some(GOAL.into());
        task.labels = vec![AUTONOMOUS_LABEL.into()];
        unit.update(Entity::Task(task), row.revision)?;
        Ok(())
    })
    .await;
    record.policy.task_autonomous = true;
    record
}

/// True when both sides answered, so their order shows in the rows.
async fn contest(sqlite: bool, pause_first: bool) -> bool {
    let f = Fixture::new(sqlite).await;
    let record = finishing(&f).await;
    let request = request(Revision::ONE);
    let (pause, finished) = if pause_first {
        tokio::join!(f.pause.apply(request), finish(&f, record))
    } else {
        let (finished, pause) = tokio::join!(finish(&f, record), f.pause.apply(request));
        (pause, finished)
    };
    if pause.as_ref().is_err_and(refused) || finished.as_ref().is_err_and(refused) {
        assert!(sqlite, "only SQLite refuses admission");
        return false;
    }
    assert_eq!(pause.unwrap(), Outcome::Paused);
    assert!(matches!(finished.unwrap(), FinishOutcome::Finished(_)));
    let state = f.state().await;
    assert!(state.leases.is_empty() && state.intents.is_empty());
    let task = state.task("tsk_finishing");
    let retried = state
        .retries
        .iter()
        .any(|retry| retry.task == "tsk_finishing");
    // Finished first, the retry is pending work the pause cancels. Paused
    // first, running work keeps its run and its own outcome.
    assert!(
        matches!(
            (task.status, retried),
            (TaskStatus::Cancelled, false) | (TaskStatus::Retrying, true)
        ),
        "{:?} retried={retried}",
        task.status
    );
    true
}

#[tokio::test]
async fn pause_and_a_retrying_finish_serialize_either_way() {
    for sqlite in [true, false] {
        for pause_first in [true, false] {
            let mut answered = false;
            for _ in 0..SUBMISSIONS {
                answered = contest(sqlite, pause_first).await;
                if answered {
                    break;
                }
            }
            assert!(answered, "every contest was refused admission");
        }
    }
}

#[tokio::test]
async fn a_finish_after_the_pause_records_usage_and_changes_nothing_else() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let record = finishing(&f).await;
        // The stored custody the pause settles: the task returned to pending
        // with its lease still held.
        f.write(|unit| {
            let row = unit.get(EntityKind::Task, "tsk_finishing")?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                panic!("expected task")
            };
            task.status = TaskStatus::Retrying;
            unit.update(Entity::Task(task), row.revision)?;
            let row = unit.get(EntityKind::Run, "run_finishing")?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run")
            };
            run.pid = Some(4100);
            run.process_start = Some(START.into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await;
        assert_eq!(f.pause().await.unwrap(), Outcome::Paused);
        let paused = f.state().await;
        assert_eq!(stops(&paused.intents), ["run_finishing"]);

        assert!(matches!(
            finish(&f, record).await,
            Ok(FinishOutcome::RunOnly { .. })
        ));

        let after = f.state().await;
        assert_eq!(
            (after.tasks, after.agents, after.goals),
            (paused.tasks, paused.agents, paused.goals)
        );
        assert!(after.runs.iter().any(|row| matches!(
            &row.entity,
            Entity::Run(run) if run.id == "run_finishing" && run.status == RunStatus::Cancelled
        )));
        assert_eq!(after.intents, paused.intents);
        assert!(after.leases.is_empty() && after.retries.is_empty());
    }
}

#[tokio::test]
async fn sqlite_paused_goal_run_accepts_usage_from_original_claim() {
    let f = Fixture::new(true).await;
    let record = finishing(&f).await;
    // The stored custody the pause settles: the task returned to pending
    // with its lease still held.
    f.write(|unit| {
        let row = unit.get(EntityKind::Task, "tsk_finishing")?.unwrap();
        let Entity::Task(mut task) = row.entity else {
            panic!("expected task")
        };
        task.status = TaskStatus::Retrying;
        unit.update(Entity::Task(task), row.revision)?;
        let row = unit.get(EntityKind::Run, "run_finishing")?.unwrap();
        let Entity::Run(mut run) = row.entity else {
            panic!("expected run")
        };
        run.pid = Some(4100);
        run.process_start = Some(START.into());
        unit.update(Entity::Run(run), row.revision)?;
        Ok(())
    })
    .await;
    assert_eq!(f.pause().await.unwrap(), Outcome::Paused);
    let paused = f.state().await;
    assert_eq!(stops(&paused.intents), ["run_finishing"]);

    let ports = crate::container::diagnostic_fixture::native_runtime_ports(f._root.path()).await;
    use crate::orchestrator::lifecycle_v2::finish::owner::Owner;
    let owner = Owner::new_runtime(
        f.storage.clone(),
        ports.spool,
        caller(),
        record.lineage.clone(),
    );
    crate::orchestrator::lifecycle_v2::finish::tests::assert_original_claim_fills_only_missing_usage(
        f.storage.clone(),
        owner.clone(),
        caller(),
        record,
        None,
    )
    .await;
    owner.shutdown().await.unwrap();
    let after = f.state().await;
    assert_eq!(
        (
            after.goals,
            after.tasks,
            after.agents,
            after.leases,
            after.retries,
            after.intents
        ),
        (
            paused.goals,
            paused.tasks,
            paused.agents,
            paused.leases,
            paused.retries,
            paused.intents
        )
    );
}
