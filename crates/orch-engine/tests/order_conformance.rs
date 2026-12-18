//! Stored scheduler order from the 1.0 inventory in
//! docs/storage-order-dependent-reads.md and the rotation vector in
//! docs/storage-v1-conformance.md.

use orch_core::scheduler::{Assignment, Request, SchedAgent, SchedTask, Scheduler, SchedulerView};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot, Record, Sort,
    Storage, StorageExt,
};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::{Agent, Task};
use orch_engine::scheduler::LegacyScheduler;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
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

async fn seed(storage: &dyn Storage, tasks: Vec<Task>, agents: Vec<Agent>) {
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
    storage: &dyn Storage,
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

async fn verify_rotation(storage: &dyn Storage) {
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

async fn verify_dispatch_order(storage: &dyn Storage) {
    let task = |id: &str, day: &str| Task {
        id: id.into(),
        updated_at: format!("2025-01-{day}T00:00:00.000Z"),
        ..make_task()
    };
    seed(
        storage,
        vec![
            task("tsk_z_tie", "01"),
            task("tsk_recent", "03"),
            task("tsk_a_tie", "01"),
            Task {
                goal_id: Some("goal_test".into()),
                labels: vec!["review".into()],
                ..task("tsk_goal", "01")
            },
            Task {
                priority: 1,
                assignee: Some("agt_pinned".into()),
                ..task("tsk_urgent", "01")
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

mod on_files {
    use super::*;

    #[tokio::test]
    async fn tied_agents_rotate() {
        let root = tempfile::tempdir().unwrap();
        verify_rotation(&FileStorage::new(root.path())).await;
    }

    #[tokio::test]
    async fn dispatch_order_matches_1_0() {
        let root = tempfile::tempdir().unwrap();
        verify_dispatch_order(&FileStorage::new(root.path())).await;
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
}
