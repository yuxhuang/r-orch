//! R57 recorder coverage over paged snapshots from both storage adapters.

mod file_ticks;

use file_ticks::FileTicks;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_core::scheduler::{Request, RetryWait, SchedAgent, SchedTask, Scheduler, SchedulerView};
use orch_core::store::retries::{Retry, RetryRead};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot, Record, Sort,
    StorageExt,
};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::TaskStatus::{self, Cancelled, Done, Failed, InProgress, Retrying, Review, Todo};
use orch_engine::scheduler::LegacyScheduler;
use orch_engine::scheduler::metrics::{MonotonicClock, TickRecorder};
use orch_engine::scheduler::stored::{TickSettings, TickStore, assemble_snapshot_view};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};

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

impl MonotonicClock for &ScriptedClock {
    fn now(&self) -> Duration {
        (*self).now()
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

async fn seed(storage: &dyn TickStore) {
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

async fn tick_view(storage: &dyn TickStore, task_count: usize, now_ms: i64) -> SchedulerView {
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

async fn advance_statuses(storage: &dyn TickStore) {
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

async fn remove_tasks(storage: &dyn TickStore) {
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

async fn paged_ticks_replace_counts_and_preserve_dispatch(storage: &dyn TickStore) {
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

async fn membership_detects_missing_and_repeated_rows(storage: &dyn TickStore) {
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

// Retry eligibility reads the view's wall clock; the recorded duration reads
// the monotonic one. The stored retries, and the deadlines in the view, come
// from the adapters in pages of two.
const RETRY_PAGE: usize = 2;
const DEADLINE: i64 = 5_000;

fn retry_rows() -> [Retry; 4] {
    [
        ("tsk_old_a", 1_000),
        ("tsk_old_b", 2_000),
        ("tsk_target", DEADLINE),
        ("tsk_far", 9_000),
    ]
    .map(|(task, due_at)| Retry {
        task: task.into(),
        attempt: 1,
        due_at,
        error: "synthetic".into(),
    })
}

async fn seed_retries(storage: &dyn TickStore) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (id, status) in [
                ("tsk_control", Todo),
                ("tsk_old_a", Retrying),
                ("tsk_old_b", Retrying),
                ("tsk_target", Retrying),
                ("tsk_far", Retrying),
            ] {
                let mut task = make_task();
                task.id = id.into();
                task.status = status;
                if status == Todo {
                    task.priority = 2;
                }
                task.attempts = u32::from(status == Retrying);
                unit.create(Entity::Task(Box::new(task)))?;
            }
            for id in ["agt_1", "agt_2", "agt_3", "agt_4", "agt_5"] {
                let mut agent = make_agent();
                agent.id = id.into();
                agent.name = id.into();
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            for row in retry_rows() {
                unit.put_retry(&row)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn stored_retries(storage: &dyn TickStore) -> Vec<Retry> {
    let snapshot = storage.read(caller()).await.unwrap();
    let mut rows = Vec::new();
    let mut after = None;
    // Allow one read per fixture row and one final read that ends the walk.
    let max_reads = retry_rows().len() + 1;
    for _ in 0..max_reads {
        let page = RetryRead::read_retries(snapshot.as_ref(), after.as_ref(), RETRY_PAGE)
            .await
            .unwrap();
        let has_rows = !page.rows.is_empty();
        rows.extend(page.rows);
        match page.next {
            Some(next) => {
                assert!(has_rows, "empty retry fixture page has a continuation");
                assert!(
                    after.as_ref().is_none_or(|previous| {
                        (previous.due_at, &previous.task) < (next.due_at, &next.task)
                    }),
                    "retry fixture continuation did not advance: {after:?} -> {next:?}"
                );
                after = Some(next);
            }
            None => return rows,
        }
    }
    panic!("retry fixture pagination exceeded {max_reads} reads");
}

async fn retry_tick_view(storage: &dyn TickStore, now_ms: i64) -> SchedulerView {
    let snapshot = storage.tick_snapshot(caller()).await.unwrap();
    assemble_snapshot_view(
        snapshot.as_ref(),
        RETRY_PAGE,
        now_ms,
        TickSettings::default(),
    )
    .await
    .unwrap()
}

// A retry is held back only while the tick time is earlier than its deadline.
// One unconsumed retry is ticked at its deadline, one millisecond before it
// after the wall clock stepped back, and at its deadline again. The todo
// control has higher priority. Due retries and agents follow their respective
// stored order.
async fn a_retry_deadline_decides_dispatch_across_a_wall_clock_rollback(storage: &dyn TickStore) {
    seed_retries(storage).await;
    let before = stored_retries(storage).await;
    assert_eq!(before, retry_rows(), "stored retries, in due order");
    let waits: Vec<_> = retry_rows()
        .iter()
        .map(|row| RetryWait {
            task_id: row.task.clone(),
            due_at_ms: row.due_at,
        })
        .collect();

    let at_deadline: &[(&str, &str)] = &[
        ("tsk_control", "agt_1"),
        ("tsk_old_a", "agt_2"),
        ("tsk_old_b", "agt_3"),
        ("tsk_target", "agt_4"),
    ];
    let one_before: &[(&str, &str)] = &[
        ("tsk_control", "agt_1"),
        ("tsk_old_a", "agt_2"),
        ("tsk_old_b", "agt_3"),
    ];
    // The monotonic clock only moves forward: ticks of 3, 9 and 26 ms.
    let clock = ScriptedClock(Mutex::new([100, 103, 200, 209, 300, 326].into()));
    let mut recorder = TickRecorder::new(&clock);
    let mut samples = Vec::new();
    for (now_ms, expected, elapsed_ms) in [
        (DEADLINE, at_deadline, 3),
        (DEADLINE - 1, one_before, 9),
        (DEADLINE, at_deadline, 26),
    ] {
        let view = retry_tick_view(storage, now_ms).await;
        assert_eq!(view.now_ms, now_ms);
        assert_eq!(view.retries, waits, "deadlines at {now_ms}");
        let decision = recorder.decide(&LegacyScheduler, &view);
        assert_eq!(
            decision,
            LegacyScheduler.decide(&view),
            "recorded decision at {now_ms}"
        );
        let pairs: Vec<_> = decision
            .assignments
            .iter()
            .map(|pair| (pair.task_id.as_str(), pair.agent_id.as_str()))
            .collect();
        assert_eq!(pairs, expected, "assignments at {now_ms}");
        let sample = recorder.last().cloned().expect("tick was recorded");
        assert_eq!(sample.duration, Duration::from_millis(elapsed_ms));
        assert_eq!(
            sample.open_tasks.iter().collect::<Vec<_>>(),
            [(Todo, 1), (InProgress, 0), (Retrying, 4), (Review, 0)],
            "open status rows at {now_ms}"
        );
        samples.push(sample);
    }
    assert!(
        samples
            .windows(2)
            .all(|pair| pair[0].duration < pair[1].duration),
        "one distinct, increasing elapsed time a tick: {samples:?}"
    );
    assert!(
        clock.0.lock().unwrap().is_empty(),
        "two clock reads a tick, none left"
    );
    assert_eq!(
        stored_retries(storage).await,
        before,
        "a decision consumes no retry"
    );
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
                super::$scenario(&FileTicks::new(root.path())).await;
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
    a_retry_deadline_decides_dispatch_across_a_wall_clock_rollback,
);
