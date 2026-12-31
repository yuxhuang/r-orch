//! Stored scheduler order from the 1.0 inventory in
//! docs/storage-order-dependent-reads.md and the rotation vector in
//! docs/storage-v1-conformance.md.
//!
//! The paused-goal, retry and lease cases feed the read-only planner from the
//! store alone. Their expected orders are those of the 1.0 tick
//! (`daemon_tick_with_guard_inner` over the task list) and of
//! `daemon_task_eligible`. Nothing is claimed by the planner or started.

mod file_ticks;

use file_ticks::FileTicks;
use orch_core::scheduler::{
    Assignment, Decision, Held, HoldReason, Request, SchedAgent, SchedTask, Scheduler,
    SchedulerView,
};
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, ConfigEntry, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot,
    Record, Sort, StorageExt,
};
use orch_core::test_support::{make_agent, make_run, make_task};
use orch_domain::{Agent, Goal, GoalStatus, Run, RunStatus, Task, TaskStatus};
use orch_engine::joined_controls::Origin;
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::stored::{AdmissionPolicy, Pass, Planned, Provider, TickStore};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use std::collections::BTreeSet;
use std::sync::Arc;

fn caller() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "test".into(),
        },
        project: "synthetic".into(),
    }
}

fn agent(id: &str) -> Agent {
    Agent {
        id: id.into(),
        name: id.into(),
        ..make_agent()
    }
}

async fn seed(storage: &dyn TickStore, tasks: Vec<Task>, agents: Vec<Agent>) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for task in tasks {
                unit.create(Entity::Task(Box::new(task)))?;
            }
            for agent in agents {
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn records(
    snapshot: &dyn ReadSnapshot,
    filter: Filter,
    sort: Sort,
    expected_ids: &[&str],
) -> Vec<Record> {
    // Page by stored position so scheduler ties can span page boundaries.
    let mut request = PageRequest {
        limit: 2,
        sort,
        ..Default::default()
    };
    let first = snapshot.list(&filter, &request).await.unwrap();
    let mut records = first.items;
    let mut cursor = first.next_cursor;
    // The largest fixture has five records of one kind.
    for _ in 0..2 {
        let Some(next) = cursor else { break };
        request.cursor = Some(next);
        let page = snapshot.list(&filter, &request).await.unwrap();
        records.extend(page.items);
        cursor = page.next_cursor;
    }
    assert!(cursor.is_none(), "fixture fits in three pages");
    let mut ids = BTreeSet::new();
    for row in &records {
        let id = row.entity.id();
        assert!(ids.insert(id), "{filter:?} repeated row {id} across pages");
    }
    assert_eq!(
        ids,
        expected_ids.iter().copied().collect::<BTreeSet<_>>(),
        "{filter:?} page membership",
    );
    records
}

async fn assignments(
    storage: &dyn TickStore,
    expected_tasks: &[&str],
    expected_agents: &[&str],
) -> Vec<Assignment> {
    let snapshot = storage.read(caller()).await.unwrap();
    let tasks = records(
        snapshot.as_ref(),
        Filter::Tasks {
            status: None,
            goal: None,
        },
        Sort::Position,
        expected_tasks,
    )
    .await;
    let agents = records(
        snapshot.as_ref(),
        Filter::Agents,
        Sort::Default,
        expected_agents,
    )
    .await;
    LegacyScheduler
        .decide(&SchedulerView {
            request: Request::Tick,
            now_ms: 0,
            tasks: tasks
                .into_iter()
                .map(|row| SchedTask::from_record(row).expect("task record"))
                .collect(),
            agents: agents
                .into_iter()
                .map(|row| SchedAgent::from_record(row).expect("agent record"))
                .collect(),
            // These fixtures contain no claims, retries or paused goals.
            leases: Vec::new(),
            retries: Vec::new(),
            paused_goals: Default::default(),
            controller: None,
            max_local_runs: 5,
        })
        .assignments
}

async fn verify_rotation(storage: &dyn TickStore) {
    seed(
        storage,
        vec![make_task()],
        ["agt_b", "agt_a", "agt_c"].map(agent).into(),
    )
    .await;

    let mut selected = Vec::new();
    for _ in 0..6 {
        let decision = assignments(storage, &["tsk_test1"], &["agt_b", "agt_a", "agt_c"]).await;
        let [assignment] = decision.as_slice() else {
            panic!("expected one assignment, got {decision:?}");
        };
        let id = assignment.agent_id.clone();
        selected.push(id.clone());
        // Model the ordering effect of a 1.0 lifecycle save via the explicit
        // port operation. The payload and score stay equal. The scheduler
        // suite separately exercises rotation through the atomic finish.
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Agent, &id)?.expect("selected agent");
                unit.move_to_end(EntityKind::Agent, &id, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    assert_eq!(
        selected,
        ["agt_b", "agt_a", "agt_c", "agt_b", "agt_a", "agt_c"]
    );
}

/// A free `todo` task of the default priority, last updated on that day. Rows
/// of one day tie on every key but their place in the store.
fn row(id: &str, day: &str) -> Task {
    Task {
        id: id.into(),
        updated_at: format!("2025-01-{day}T00:00:00.000Z"),
        ..make_task()
    }
}

async fn verify_dispatch_order(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            row("tsk_z_tie", "01"),
            row("tsk_recent", "03"),
            row("tsk_a_tie", "01"),
            Task {
                goal_id: Some("goal_test".into()),
                labels: vec!["review".into()],
                ..row("tsk_goal", "01")
            },
            Task {
                priority: 1,
                assignee: Some("agt_pinned".into()),
                ..row("tsk_urgent", "01")
            },
        ],
        vec![
            agent("agt_z"),
            agent("agt_a"),
            agent("agt_pinned"),
            agent("agt_b"),
            Agent {
                role: Some("review".into()),
                ..agent("agt_review")
            },
        ],
    )
    .await;

    let decision = assignments(
        storage,
        &[
            "tsk_z_tie",
            "tsk_recent",
            "tsk_a_tie",
            "tsk_goal",
            "tsk_urgent",
        ],
        &["agt_z", "agt_a", "agt_pinned", "agt_b", "agt_review"],
    )
    .await;
    let pairs: Vec<_> = decision
        .iter()
        .map(|pair| (pair.task_id.as_str(), pair.agent_id.as_str()))
        .collect();
    assert_eq!(
        pairs,
        [
            ("tsk_urgent", "agt_pinned"),
            ("tsk_goal", "agt_review"),
            ("tsk_recent", "agt_z"),
            ("tsk_z_tie", "agt_a"),
            ("tsk_a_tie", "agt_b"),
        ]
    );
}

/// The clock of the retry cases.
const NOW: i64 = 1_000_000;

/// What the planner gives for `request` at `now_ms`. Tasks, agents, leases,
/// retries, paused goals and the run limit all come from the store, two rows a
/// page. The owner asks with the saved switch off, and nothing is written.
async fn planned(storage: &dyn TickStore, request: Request, now_ms: i64) -> Decision {
    let mut policy = AdmissionPolicy::new();
    policy.dispatch = false;
    let provider = Provider::bind(storage, caller(), policy).expect("an owner");
    let nothing = BTreeSet::new();
    let pass = Pass {
        origin: Origin::Owner,
        controller: None,
        below_disk_floor: false,
        skip_tasks: &nothing,
        skip_agents: &nothing,
    };
    match provider
        .plan(LegacyScheduler, 2, request, &pass, now_ms)
        .await
        .expect("complete stored inputs")
    {
        Planned::Decided(decision) => decision,
        Planned::NotAdmitted => panic!("the plan was not admitted"),
    }
}

fn pairs(decision: &Decision) -> Vec<(&str, &str)> {
    decision
        .assignments
        .iter()
        .map(|pair| (pair.task_id.as_str(), pair.agent_id.as_str()))
        .collect()
}

fn held(task_id: &str, reason: HoldReason) -> Held {
    Held {
        task_id: task_id.into(),
        reason,
    }
}

async fn put_goals(storage: &dyn TickStore, goals: &'static [(&str, GoalStatus)]) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for &(id, status) in goals {
                let goal = Entity::Goal(Box::new(Goal {
                    id: id.into(),
                    title: id.into(),
                    description: String::new(),
                    status,
                    assignee: None,
                    created_at: "2025-01-01T00:00:00.000Z".into(),
                    updated_at: None,
                }));
                match unit.get(EntityKind::Goal, id)? {
                    Some(stored) => unit.update(goal, stored.revision)?,
                    None => unit.create(goal)?,
                };
            }
            Ok(())
        })
        .await
        .expect("the goals are stored");
}

/// 1.0 passed over the tasks of a paused goal and left the order of the others
/// alone. A goal that is gone holds nothing and still counts as goal-bound.
async fn verify_paused_goals(storage: &dyn TickStore) {
    let bound = |id: &str, day: &str, goal: &str| Task {
        goal_id: Some(goal.into()),
        ..row(id, day)
    };
    seed(
        storage,
        vec![
            row("tsk_z_free", "01"),
            Task {
                priority: 1,
                ..bound("tsk_urgent", "01", "goal_one")
            },
            bound("tsk_z_held", "01", "goal_two"),
            bound("tsk_on", "01", "goal_on"),
            bound("tsk_recent", "03", "goal_three"),
            bound("tsk_gone", "01", "goal_gone"),
            row("tsk_a_free", "01"),
        ],
        ["g", "b", "f", "a", "e", "c", "d"]
            .map(|name| agent(&format!("agt_{name}")))
            .into(),
    )
    .await;
    // Seven tasks: above the default limit of six.
    set_run_cap(storage, "8").await;
    put_goals(
        storage,
        &[
            ("goal_one", GoalStatus::Paused),
            ("goal_two", GoalStatus::Paused),
            ("goal_three", GoalStatus::Paused),
            ("goal_on", GoalStatus::Active),
        ],
    )
    .await;

    let decision = planned(storage, Request::Tick, NOW).await;
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_on", "agt_g"),
            ("tsk_gone", "agt_b"),
            ("tsk_z_free", "agt_f"),
            ("tsk_a_free", "agt_a"),
        ]
    );
    assert_eq!(decision.held, []);

    // Control: with the same rows and no pause, the held tasks take their places.
    put_goals(
        storage,
        &[
            ("goal_one", GoalStatus::Active),
            ("goal_two", GoalStatus::Active),
            ("goal_three", GoalStatus::Active),
        ],
    )
    .await;
    let decision = planned(storage, Request::Tick, NOW).await;
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_urgent", "agt_g"),
            ("tsk_recent", "agt_b"),
            ("tsk_z_held", "agt_f"),
            ("tsk_on", "agt_a"),
            ("tsk_gone", "agt_e"),
            ("tsk_z_free", "agt_c"),
            ("tsk_a_free", "agt_d"),
        ]
    );
}

/// A `retrying` task that has spent one attempt.
fn retrying(id: &str, day: &str) -> Task {
    Task {
        status: TaskStatus::Retrying,
        attempts: 1,
        ..row(id, day)
    }
}

async fn put_retries(storage: &dyn TickStore, rows: &'static [(&str, i64)]) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for &(task, due_at) in rows {
                unit.put_retry(&Retry {
                    task: task.into(),
                    attempt: 2,
                    due_at,
                    error: "synthetic failure".into(),
                })?;
            }
            Ok(())
        })
        .await
        .expect("the retry rows are stored");
}

/// 1.0 held a `retrying` task until its deadline, took due retries that tie in
/// stored order and not by deadline, and ignored a row left on a `todo` task.
async fn verify_retries(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            retrying("tsk_waits", "02"),
            retrying("tsk_z_due", "02"),
            retrying("tsk_a_due", "02"),
            Task {
                attempts: 3,
                ..retrying("tsk_spent", "02")
            },
            row("tsk_stray", "01"),
            Task {
                priority: 1,
                ..retrying("tsk_urgent", "02")
            },
        ],
        ["c", "a", "b", "e", "d"]
            .map(|name| agent(&format!("agt_{name}")))
            .into(),
    )
    .await;
    put_retries(
        storage,
        &[
            ("tsk_waits", NOW + 1),
            ("tsk_z_due", NOW),
            ("tsk_a_due", NOW - 500),
            ("tsk_spent", NOW - 500),
            ("tsk_stray", NOW + 20_000),
            ("tsk_urgent", NOW + 10_000),
        ],
    )
    .await;
    let spent = [held("tsk_spent", HoldReason::FinalFailureUnrecorded)];

    let decision = planned(storage, Request::Tick, NOW).await;
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_z_due", "agt_c"),
            ("tsk_a_due", "agt_a"),
            ("tsk_stray", "agt_b"),
        ]
    );
    assert_eq!(decision.held, spent);

    // Controls: each later clock brings the waiting row back to its place.
    let decision = planned(storage, Request::Tick, NOW + 1).await;
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_waits", "agt_c"),
            ("tsk_z_due", "agt_a"),
            ("tsk_a_due", "agt_b"),
            ("tsk_stray", "agt_e"),
        ]
    );
    assert_eq!(decision.held, spent);
    let decision = planned(storage, Request::Tick, NOW + 10_000).await;
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_urgent", "agt_c"),
            ("tsk_waits", "agt_a"),
            ("tsk_z_due", "agt_b"),
            ("tsk_a_due", "agt_e"),
            ("tsk_stray", "agt_d"),
        ]
    );

    // An explicit 1.0 `run <id>` did not wait; a launch that keeps the wait does.
    for (override_retry_wait, expected) in [(true, &[("tsk_waits", "agt_c")][..]), (false, &[])] {
        let request = Request::Launch {
            task_id: "tsk_waits".into(),
            override_retry_wait,
        };
        let decision = planned(storage, request, NOW).await;
        assert_eq!(pairs(&decision), expected, "override {override_retry_wait}");
    }
}

/// Each claimed task with its agent and the run its lease names, if any.
const LEASED: [(&str, &str, Option<RunStatus>); 4] = [
    ("tsk_bare", "agt_bare", None),
    ("tsk_prep", "agt_prep", Some(RunStatus::Preparing)),
    ("tsk_run", "agt_run", Some(RunStatus::Running)),
    ("tsk_drain", "agt_drain", Some(RunStatus::Succeeded)),
];

async fn set_run_cap(storage: &dyn TickStore, value: &'static str) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let entry = Entity::Config(ConfigEntry {
                key: "run_cap".into(),
                value: value.into(),
            });
            match unit.get(EntityKind::Config, "run_cap")? {
                Some(stored) => unit.update(entry, stored.revision)?,
                None => unit.create(entry)?,
            };
            Ok(())
        })
        .await
        .expect("the limit is stored");
}

async fn release(storage: &dyn TickStore, tasks: &'static [&str]) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for &task in tasks {
                let lease = unit.get_lease(task)?.expect("a held task");
                unit.release_lease(task, &lease.lineage, lease.epoch)?;
            }
            Ok(())
        })
        .await
        .expect("the leases are released");
}

/// 1.0 did not start a claimed or running task again. A preparation or a run
/// also held its agent and a local slot, and its scope held overlapping work. A
/// bare claim, or a run whose output was still collected, held no agent or slot.
async fn verify_leases(storage: &dyn TickStore) {
    seed(
        storage,
        vec![
            row("tsk_bare", "01"),
            row("tsk_prep", "01"),
            Task {
                status: TaskStatus::InProgress,
                scope: Some(vec!["src/shared/**".into()]),
                ..row("tsk_run", "01")
            },
            row("tsk_drain", "01"),
            row("tsk_z_tie", "01"),
            Task {
                scope: Some(vec!["src/shared/a.rs".into()]),
                ..row("tsk_scoped", "01")
            },
            row("tsk_a_tie", "01"),
        ],
        ["bare", "prep", "run", "drain", "z", "a"]
            .map(|name| agent(&format!("agt_{name}")))
            .into(),
    )
    .await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (task, holder, status) in LEASED {
                let run = format!("run_{task}");
                if let Some(status) = status {
                    unit.create(Entity::Run(Box::new(Run {
                        id: run.clone(),
                        task_id: task.into(),
                        agent_id: holder.into(),
                        status,
                        finished_at: (status == RunStatus::Succeeded)
                            .then(|| "2025-01-01T00:00:01.000Z".into()),
                        ..make_run()
                    })))?;
                }
                let lease = NewLease {
                    task: task.into(),
                    agent: holder.into(),
                    run,
                };
                let outcome = unit.claim_lease(&lease, 0)?;
                assert!(
                    matches!(outcome, ClaimOutcome::Granted(_)),
                    "{task}: {outcome:?}"
                );
            }
            Ok(())
        })
        .await
        .expect("the runs and leases are stored");
    let overlap = [held(
        "tsk_scoped",
        HoldReason::ScopeOverlap {
            blocker: "tsk_run".into(),
        },
    )];

    set_run_cap(storage, "8").await;
    let decision = planned(storage, Request::Tick, NOW).await;
    assert_eq!(
        pairs(&decision),
        [("tsk_z_tie", "agt_bare"), ("tsk_a_tie", "agt_drain")]
    );
    assert_eq!(decision.held, overlap);

    // The limit, over the preparation and the run only. The stored planner also
    // counts a bare claim and a collected run, which 1.0 did not.
    release(storage, &["tsk_bare", "tsk_drain"]).await;
    for (limit, expected) in [
        (
            "8",
            &[
                ("tsk_bare", "agt_bare"),
                ("tsk_drain", "agt_drain"),
                ("tsk_z_tie", "agt_z"),
                ("tsk_a_tie", "agt_a"),
            ][..],
        ),
        ("3", &[("tsk_bare", "agt_bare")]),
        ("2", &[]),
    ] {
        set_run_cap(storage, limit).await;
        let decision = planned(storage, Request::Tick, NOW).await;
        assert_eq!(pairs(&decision), expected, "limit {limit}");
        assert_eq!(decision.held, overlap, "limit {limit}");
    }

    // Control: with the same rows and no lease, every waiting task and agent is
    // back in stored order.
    set_run_cap(storage, "8").await;
    release(storage, &["tsk_prep", "tsk_run"]).await;
    let decision = planned(storage, Request::Tick, NOW).await;
    assert_eq!(
        pairs(&decision),
        [
            ("tsk_bare", "agt_bare"),
            ("tsk_prep", "agt_prep"),
            ("tsk_drain", "agt_run"),
            ("tsk_z_tie", "agt_drain"),
            ("tsk_scoped", "agt_z"),
            ("tsk_a_tie", "agt_a"),
        ]
    );
    assert_eq!(decision.held, []);
}

/// 1.0 listed `retrying` before `todo` and its tick sorted that list stably, so
/// an exact tie of the two went to the retry wherever the store held it.
async fn verify_retry_tie(storage: &dyn TickStore, tasks: [Task; 2]) {
    seed(storage, tasks.into(), vec![agent("agt_only")]).await;
    put_retries(storage, &[("tsk_retry", NOW)]).await;
    let decision = planned(storage, Request::Tick, NOW).await;
    assert_eq!(pairs(&decision), [("tsk_retry", "agt_only")]);
}

fn retry_stored_first() -> [Task; 2] {
    [retrying("tsk_retry", "01"), row("tsk_todo", "01")]
}

fn todo_stored_first() -> [Task; 2] {
    [row("tsk_todo", "01"), retrying("tsk_retry", "01")]
}

mod on_files {
    use super::*;

    #[tokio::test]
    async fn tied_agents_rotate() {
        let root = tempfile::tempdir().unwrap();
        verify_rotation(&FileTicks::new(root.path())).await;
    }

    #[tokio::test]
    async fn dispatch_order_matches_1_0() {
        let root = tempfile::tempdir().unwrap();
        verify_dispatch_order(&FileTicks::new(root.path())).await;
    }

    #[tokio::test]
    async fn paused_goals_keep_the_1_0_order() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = FileTicks::new(root.path());
        verify_paused_goals(&storage).await;
    }

    #[tokio::test]
    async fn retries_keep_the_1_0_order() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = FileTicks::new(root.path());
        verify_retries(&storage).await;
    }

    #[tokio::test]
    async fn leases_keep_the_1_0_order() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = FileTicks::new(root.path());
        verify_leases(&storage).await;
    }

    #[tokio::test]
    async fn a_tied_retry_stored_first_goes_before_the_todo() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = FileTicks::new(root.path());
        verify_retry_tie(&storage, retry_stored_first()).await;
    }

    #[tokio::test]
    async fn a_tied_retry_stored_last_goes_before_the_todo() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = FileTicks::new(root.path());
        verify_retry_tie(&storage, todo_stored_first()).await;
    }
}

mod on_sqlite {
    use super::*;

    fn open(root: &std::path::Path) -> SqliteStorage {
        let dir = DataDir::acquire(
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
        SqliteStorage::open(Arc::new(dir), StorageOptions::default()).unwrap()
    }

    #[tokio::test]
    async fn tied_agents_rotate() {
        let root = tempfile::tempdir().unwrap();
        let storage = open(root.path());
        verify_rotation(&storage).await;
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn dispatch_order_matches_1_0() {
        let root = tempfile::tempdir().unwrap();
        let storage = open(root.path());
        verify_dispatch_order(&storage).await;
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn paused_goals_keep_the_1_0_order() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = open(root.path());
        verify_paused_goals(&storage).await;
        storage.close().await.expect("a clean close");
    }

    #[tokio::test]
    async fn retries_keep_the_1_0_order() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = open(root.path());
        verify_retries(&storage).await;
        storage.close().await.expect("a clean close");
    }

    #[tokio::test]
    async fn leases_keep_the_1_0_order() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = open(root.path());
        verify_leases(&storage).await;
        storage.close().await.expect("a clean close");
    }

    #[tokio::test]
    async fn a_tied_retry_stored_first_goes_before_the_todo() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = open(root.path());
        verify_retry_tie(&storage, retry_stored_first()).await;
        storage.close().await.expect("a clean close");
    }

    #[tokio::test]
    async fn a_tied_retry_stored_last_goes_before_the_todo() {
        let root = tempfile::tempdir().expect("a temp dir");
        let storage = open(root.path());
        verify_retry_tie(&storage, todo_stored_first()).await;
        storage.close().await.expect("a clean close");
    }
}
