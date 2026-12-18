//! R57 recorder coverage over paged snapshots from both storage adapters.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_core::scheduler::{Request, SchedAgent, SchedTask, Scheduler, SchedulerView};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot, Record, Sort,
    Storage, StorageExt,
};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::TaskStatus::{self, Cancelled, Done, Failed, InProgress, Retrying, Review, Todo};
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::{MonotonicClock, TickRecorder};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;

const PAGE_SIZE: usize = 2;
const TASKS: [(&str, TaskStatus); 9] = [
    ("tsk_z", Todo),
    ("tsk_done", Done),
    ("tsk_a", Todo),
    ("tsk_running", InProgress),
    ("tsk_failed", Failed),
    ("tsk_held", Todo),
    ("tsk_review", Review),
    ("tsk_cancelled", Cancelled),
    ("tsk_retry", Retrying),
];
const AGENTS: [&str; 3] = ["agt_z", "agt_a", "agt_b"];

struct ScriptedClock(Mutex<VecDeque<u64>>);

impl MonotonicClock for ScriptedClock {
    fn now(&self) -> Duration {
        Duration::from_millis(
            self.0
                .lock()
                .unwrap()
                .pop_front()
                .expect("extra clock read"),
        )
    }
}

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
            for (id, status) in TASKS {
                let mut task = make_task();
                task.id = id.into();
                task.status = status;
                if matches!(id, "tsk_held" | "tsk_retry") {
                    task.depends_on = vec!["tsk_running".into()];
                }
                unit.create(Entity::Task(Box::new(task)))?;
            }
            for id in AGENTS {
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

// As in order_conformance, walk stored position within one snapshot. Use a
// bounded page count so a repeated cursor turns into a failure.
async fn records(
    snapshot: &dyn ReadSnapshot,
    filter: Filter,
    sort: Sort,
    expected_len: usize,
) -> Vec<Record> {
    let pages = expected_len.div_ceil(PAGE_SIZE).max(1);
    let mut records = Vec::new();
    let mut request = PageRequest {
        limit: PAGE_SIZE,
        sort,
        ..Default::default()
    };
    for index in 0..pages {
        let page = snapshot.list(&filter, &request).await.unwrap();
        let remaining = expected_len - index * PAGE_SIZE;
        assert_eq!(
            page.items.len(),
            remaining.min(PAGE_SIZE),
            "{filter:?} page {index}"
        );
        assert_eq!(
            page.next_cursor.is_some(),
            index + 1 < pages,
            "{filter:?} cursor {index}"
        );
        records.extend(page.items);
        request.cursor = page.next_cursor;
    }
    records
}

async fn tick_view(storage: &dyn Storage, task_count: usize, now_ms: i64) -> SchedulerView {
    let snapshot = storage.read(caller()).await.unwrap();
    let tasks = records(
        snapshot.as_ref(),
        Filter::Tasks {
            status: None,
            goal: None,
        },
        Sort::Position,
        task_count,
    )
    .await
    .into_iter()
    .map(|row| SchedTask::from_record(row).expect("a task"))
    .collect();
    let agents: Vec<_> = records(
        snapshot.as_ref(),
        Filter::Agents,
        Sort::Default,
        AGENTS.len(),
    )
    .await
    .into_iter()
    .map(|row| SchedAgent::from_record(row).expect("an agent"))
    .collect();
    assert_eq!(
        agents
            .iter()
            .map(|row| row.agent.id.as_str())
            .collect::<Vec<_>>(),
        AGENTS,
        "agent page membership and order"
    );
    SchedulerView {
        request: Request::Tick,
        now_ms,
        tasks,
        agents,
        leases: Vec::new(),
        retries: Vec::new(),
        paused_goals: Default::default(),
        controller: None,
        max_local_runs: AGENTS.len(),
    }
}

fn task_ids(view: &SchedulerView) -> Vec<&str> {
    view.tasks.iter().map(|row| row.task.id.as_str()).collect()
}

async fn advance_statuses(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (id, status) in [
                ("tsk_z", InProgress),
                ("tsk_running", Review),
                ("tsk_retry", Failed),
                ("tsk_review", Done),
            ] {
                let row = unit.get(EntityKind::Task, id)?.expect("task to update");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected task {id}");
                };
                task.status = status;
                unit.update(Entity::Task(task), row.revision)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn remove_tasks(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (id, _) in TASKS {
                let row = unit.get(EntityKind::Task, id)?.expect("task to delete");
                unit.delete(EntityKind::Task, id, row.revision)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

fn assert_tick(
    recorder: &mut TickRecorder<ScriptedClock>,
    view: &SchedulerView,
    elapsed_ms: u64,
    counts: [u64; 4],
    expected_pairs: &[(&str, &str)],
) {
    let decision = recorder.decide(&LegacyScheduler, view);
    assert_eq!(decision, LegacyScheduler.decide(view), "recorded decision");
    let pairs: Vec<_> = decision
        .assignments
        .iter()
        .map(|pair| (pair.task_id.as_str(), pair.agent_id.as_str()))
        .collect();
    assert_eq!(pairs, expected_pairs, "ordered dispatch pairs");
    let sample = recorder.last().expect("tick was recorded");
    assert_eq!(sample.duration, Duration::from_millis(elapsed_ms));
    assert_eq!(
        sample.open_tasks.iter().collect::<Vec<_>>(),
        [Todo, InProgress, Retrying, Review]
            .into_iter()
            .zip(counts)
            .collect::<Vec<_>>(),
        "open status rows"
    );
}

async fn paged_ticks_replace_counts_and_preserve_dispatch(storage: &dyn Storage) {
    seed(storage).await;
    let mut recorder = TickRecorder::new(ScriptedClock(Mutex::new(
        [30, 37, 90, 101, 110, 112].into(),
    )));
    assert!(recorder.last().is_none());
    let expected_ids = TASKS.map(|(id, _)| id);

    let mut first = tick_view(storage, TASKS.len(), 9_000).await;
    assert_eq!(
        task_ids(&first),
        expected_ids,
        "initial task page membership"
    );
    assert_tick(
        &mut recorder,
        &first,
        7,
        [3, 1, 1, 1],
        &[("tsk_z", "agt_z"), ("tsk_a", "agt_a")],
    );

    let sample_before_launch = recorder.last().cloned();
    first.request = Request::Launch {
        task_id: "tsk_a".into(),
        override_retry_wait: false,
    };
    let launch = recorder.decide(&LegacyScheduler, &first);
    assert_eq!(launch, LegacyScheduler.decide(&first));
    assert_eq!(launch.assignments[0].task_id, "tsk_a");
    assert_eq!(
        recorder.last(),
        sample_before_launch.as_ref(),
        "launch preserves the last sample"
    );

    advance_statuses(storage).await;
    let second = tick_view(storage, TASKS.len(), 2_000).await;
    assert_eq!(
        task_ids(&second),
        expected_ids,
        "updated task page membership"
    );
    assert_tick(
        &mut recorder,
        &second,
        11,
        [2, 1, 0, 1],
        &[("tsk_a", "agt_z")],
    );

    remove_tasks(storage).await;
    let empty = tick_view(storage, 0, 2_000).await;
    assert!(task_ids(&empty).is_empty());
    assert_tick(&mut recorder, &empty, 2, [0, 0, 0, 0], &[]);
}

async fn membership_detects_missing_and_repeated_rows(storage: &dyn Storage) {
    seed(storage).await;
    let expected_ids = TASKS.map(|(id, _)| id);
    let complete = tick_view(storage, TASKS.len(), 0).await;
    assert_eq!(task_ids(&complete), expected_ids);

    let mut recorder = TickRecorder::new(ScriptedClock(Mutex::new([1, 2, 3, 4, 5, 6].into())));
    let complete_decision = recorder.decide(&LegacyScheduler, &complete);
    let complete_sample = recorder.last().cloned().unwrap();

    let mut truncated = complete.clone();
    truncated
        .tasks
        .pop()
        .expect("last page has one retrying task");
    recorder.decide(&LegacyScheduler, &truncated);
    assert_ne!(task_ids(&truncated), expected_ids);
    assert_eq!(recorder.last().unwrap().open_tasks.get(Retrying), 0);
    assert_eq!(complete_sample.open_tasks.get(Retrying), 1);

    // Replaying a row of the same status can leave both the metrics and the
    // decision identical. Exact membership still detects the substitution.
    let mut repeated = complete;
    repeated.tasks[5] = repeated.tasks[2].clone();
    assert_eq!(
        recorder.decide(&LegacyScheduler, &repeated),
        complete_decision
    );
    assert_eq!(recorder.last(), Some(&complete_sample));
    assert_ne!(task_ids(&repeated), expected_ids);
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

macro_rules! on_both_stores {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            use super::*;

            #[tokio::test]
            async fn on_files() {
                let root = tempfile::tempdir().unwrap();
                super::$scenario(&FileStorage::new(root.path())).await;
            }

            #[tokio::test]
            async fn on_sqlite() {
                let root = tempfile::tempdir().unwrap();
                let storage = sqlite(root.path());
                super::$scenario(&storage).await;
                storage.close().await.unwrap();
            }
        }
    )+};
}

on_both_stores!(
    paged_ticks_replace_counts_and_preserve_dispatch,
    membership_detects_missing_and_repeated_rows,
);
