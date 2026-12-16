//! Daemon scope scheduling through the **whole real stack**: file stores, the real
//! `AdapterRegistry` and `ShellAdapter`, the real `SystemProcessManager`, the
//! PID lock, and real child processes. The only external dependency is
//! `bash`, used as a deterministic short-lived workload.
//!
//! Explicit daemon startup under the PID lock and daemon ticks use the live
//! `in_progress` state on disk: an overlapping task waits for the run that
//! blocked it and a disjoint one fills the free slot in the same tick.
//! Trace order, run outcomes and persisted output events prove the scheduling.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orch_core::storage::ConfigStore;
use orch_domain::{
    CreateAgentInput, CreateTaskInput, OrchestratorEvent, RunStatus, TaskStatus, WorkspaceMode,
    default_config,
};
use orch_engine::events::{EventBus, Unsubscribe};
use orch_engine::{FullEngine, build_full};
use orch_infra::storage::{FileConfigStore, Paths};

/// Keep the shell workload short after any coordination with the test.
const WORKLOAD_MS: u64 = 350;

#[derive(Clone, Copy)]
struct ScopeEvent {
    task: usize,
    elapsed: Duration,
    completion_success: Option<bool>,
}

impl ScopeEvent {
    fn kind(self) -> &'static str {
        if self.completion_success.is_some() {
            "completed"
        } else {
            "started"
        }
    }
}

#[derive(Default)]
struct ScopeCapture {
    runs: HashMap<String, usize>,
    trace: Vec<ScopeEvent>,
}

fn capture_scope_events(
    bus: &EventBus,
    task_ids: [String; 4],
) -> (Arc<Mutex<ScopeCapture>>, Unsubscribe) {
    let capture = Arc::new(Mutex::new(ScopeCapture::default()));
    let sink = Arc::clone(&capture);
    let started_at = Instant::now();
    let subscription = bus.on_any(move |event| {
        if !matches!(
            event,
            OrchestratorEvent::AgentStarted { .. } | OrchestratorEvent::AgentCompleted { .. }
        ) {
            return;
        }
        let mut capture = sink.lock().unwrap();
        let (task, completion_success) = match event {
            OrchestratorEvent::AgentStarted {
                run_id, task_id, ..
            } => {
                let Some(task) = task_ids.iter().position(|id| id == task_id) else {
                    return;
                };
                capture.runs.insert(run_id.clone(), task);
                (task, None)
            }
            OrchestratorEvent::AgentCompleted {
                run_id, success, ..
            } => {
                let Some(&task) = capture.runs.get(run_id) else {
                    return;
                };
                (task, Some(*success))
            }
            _ => return,
        };
        capture.trace.push(ScopeEvent {
            task,
            elapsed: started_at.elapsed(),
            completion_success,
        });
    });
    (capture, subscription)
}

fn scope_progress(
    capture: &Mutex<ScopeCapture>,
    last_observed: [TaskStatus; 4],
    heads_released: bool,
    now: Instant,
    deadline: Instant,
) -> Result<bool, String> {
    if last_observed
        .iter()
        .all(|&status| status == TaskStatus::Done)
    {
        return Ok(true);
    }
    let terminal_failure = last_observed
        .iter()
        .any(|status| matches!(status, TaskStatus::Failed | TaskStatus::Cancelled));
    if !terminal_failure && now < deadline {
        return Ok(false);
    }
    // Trace and timing come from the same rows. Task statuses are separate
    // reads and a completion callback can arrive after one of those reads.
    let snapshot = capture.lock().unwrap().trace.clone();
    let tail = &snapshot[snapshot.len().saturating_sub(8)..];
    let trace_tail: Vec<_> = tail
        .iter()
        .map(|event| (event.task + 1, event.kind()))
        .collect();
    let reason = if terminal_failure {
        "scope task failed or was cancelled"
    } else {
        "tasks did not all finish"
    };
    let mut detail = format!(
        "{reason}; heads_released={heads_released}; events={}; trace_tail={trace_tail:?}",
        snapshot.len()
    );
    for (task, status) in last_observed.into_iter().enumerate() {
        use std::fmt::Write as _;
        let latest = |kind| {
            snapshot
                .iter()
                .rev()
                .find(|event| event.task == task && event.kind() == kind)
                .map(|event| event.elapsed.as_millis())
        };
        let success = snapshot
            .iter()
            .rev()
            .filter(|event| event.task == task)
            .find_map(|event| event.completion_success);
        write!(
            detail,
            "\ntask {} last_observed={status} start_ms={:?} completion_ms={:?} completion_success={success:?}",
            task + 1,
            latest("started"),
            latest("completed")
        )
        .unwrap();
    }
    Err(detail)
}

/// A project with a written `config.yml` and nothing else.
async fn project() -> (tempfile::TempDir, FullEngine) {
    let temp = tempfile::tempdir().expect("tempdir");
    orch_infra::storage::fs_utils::clear_ensured_dirs();

    let paths = Paths::new(temp.path());
    tokio::fs::create_dir_all(paths.root())
        .await
        .expect("create .orchestry");

    let mut config = default_config();
    config.project.name = "scope-e2e".into();
    // `shared` keeps every run in the project root: no git repository, no
    // worktrees, no merge-back — the scheduling is what is under test.
    config.defaults.agent.workspace_mode = WorkspaceMode::Shared;
    config.scheduling.max_concurrent_agents = 4;
    config.scheduling.poll_interval_ms = 25;
    ConfigStore::write(&FileConfigStore::new(paths.clone()), &config)
        .await
        .expect("write config.yml");

    let engine = build_full(temp.path()).await.expect("build_full");
    assert!(engine.lock.acquire().await.acquired, "acquire PID lock");
    (temp, engine)
}

#[tokio::test(flavor = "multi_thread")]
async fn overlapping_scopes_serialize_while_disjoint_work_fills_the_free_slots() {
    let (temp, runtime) = project().await;
    // Every child waits for the same marker in its shared project root. Only
    // observing both scope heads releases them: serial dispatch cannot make
    // progress by waiting for the first head to finish. Removing the project
    // on a failed test also releases the waiting children with an error.
    let release = temp.path().join("scope-heads-started");
    let command = format!(
        "while [ ! -f scope-heads-started ]; do [ -d .orchestry ] || exit 1; sleep 0.01; done; sleep {}; echo scope-e2e-done",
        WORKLOAD_MS as f64 / 1000.0
    );

    for index in 1..=4 {
        runtime
            .agent_service
            .create(CreateAgentInput {
                name: format!("scope-worker-{index}"),
                adapter: "shell".into(),
                command: Some(command.clone()),
                approval_policy: Some(orch_domain::ApprovalPolicy::Auto),
                workspace_mode: Some(WorkspaceMode::Shared),
                ..Default::default()
            })
            .await
            .expect("create agent");
    }

    // Priority fixes candidate order, which exercises both radix directions:
    // a shorter parent queried after a longer base, and a longer child queried
    // after its parent joined the same tick-scoped index.
    let create = |title: &str, priority: i64, scope: Vec<String>| {
        let runtime = &runtime;
        let title = title.to_owned();
        async move {
            runtime
                .task_service
                .create(CreateTaskInput {
                    title,
                    priority: Some(priority),
                    scope: Some(scope),
                    workspace_mode: Some(WorkspaceMode::Shared),
                    max_attempts: Some(1),
                    ..Default::default()
                })
                .await
                .expect("create task")
        }
    };
    let auth_child = create(
        "auth child first",
        1,
        vec!["src/auth/private/credentials/**".into()],
    )
    .await;
    let auth_parent = create("auth parent blocked", 2, vec!["src/auth/**".into()]).await;
    let db_parent = create("db parent first", 3, vec!["src/db/**".into()]).await;
    let db_child = create("db child blocked", 4, vec!["src/db/pool.ts".into()]).await;
    let task_ids = [
        auth_child.id.clone(),
        auth_parent.id.clone(),
        db_parent.id.clone(),
        db_child.id.clone(),
    ];

    // One ordered trace of starts and completions, keyed by task.
    let (capture, unsubscribe) = capture_scope_events(&runtime.events, task_ids.clone());

    let overlaps = Arc::new(Mutex::new(BTreeSet::new()));
    let overlap_sink = overlaps.clone();
    let overlap_subscription = runtime.events.on_any(move |event| {
        if let OrchestratorEvent::TaskScopeOverlap { task_id, .. } = event {
            overlap_sink.lock().unwrap().insert(task_id.clone());
        }
    });

    runtime
        .daemon_initialize()
        .await
        .expect("daemon initialize");

    // Every task reaches `done` (the agents are auto-approve).
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut heads_released = false;
    loop {
        runtime
            .orchestrator
            .daemon_tick(true)
            .await
            .expect("daemon tick");
        if !heads_released {
            let both_started = {
                let capture = capture.lock().unwrap();
                [0, 2].into_iter().all(|task| {
                    capture
                        .trace
                        .iter()
                        .any(|event| event.task == task && event.completion_success.is_none())
                })
            };
            if both_started {
                tokio::fs::write(&release, b"")
                    .await
                    .expect("release scope heads");
                heads_released = true;
            }
        }
        let mut last_observed = [TaskStatus::Todo; 4];
        for (id, status) in task_ids.iter().zip(&mut last_observed) {
            *status = runtime
                .task_service
                .get(id)
                .await
                .expect("read task")
                .status;
        }
        if scope_progress(
            &capture,
            last_observed,
            heads_released,
            Instant::now(),
            deadline,
        )
        .unwrap_or_else(|detail| panic!("{detail}"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    runtime
        .orchestrator
        .daemon_stop()
        .await
        .expect("daemon stop");
    runtime.lock.release().await;
    unsubscribe.unsubscribe();

    let trace: Vec<_> = capture
        .lock()
        .unwrap()
        .trace
        .iter()
        .map(|event| format!("{}:{}", event.kind(), task_ids[event.task]))
        .collect();
    let index_of = |entry: &str| {
        trace
            .iter()
            .position(|item| item == entry)
            .unwrap_or_else(|| panic!("{entry} never happened; trace={trace:?}"))
    };
    let first_completion = trace
        .iter()
        .position(|item| item.starts_with("completed:"))
        .expect("a completion");

    // The two heads of the scope families started before anything completed:
    // they ran concurrently, which is the point of the free-slot fill.
    let started_auth_child = index_of(&format!("started:{}", auth_child.id));
    let started_db_parent = index_of(&format!("started:{}", db_parent.id));
    assert!(started_auth_child < first_completion, "trace={trace:?}");
    assert!(started_db_parent < first_completion, "trace={trace:?}");

    // Each conflicting task started only after the run that blocked it ended.
    let completed_auth_child = index_of(&format!("completed:{}", auth_child.id));
    let started_auth_parent = index_of(&format!("started:{}", auth_parent.id));
    assert!(completed_auth_child > started_auth_child);
    assert!(
        started_auth_parent > completed_auth_child,
        "trace={trace:?}"
    );

    let completed_db_parent = index_of(&format!("completed:{}", db_parent.id));
    let started_db_child = index_of(&format!("started:{}", db_child.id));
    assert!(completed_db_parent > started_db_parent);
    assert!(started_db_child > completed_db_parent, "trace={trace:?}");

    overlap_subscription.unsubscribe();
    assert_eq!(
        *overlaps.lock().unwrap(),
        BTreeSet::from([auth_parent.id.clone(), db_child.id.clone()])
    );

    // Four runs, all succeeded, one per task, each with at least one output
    // event written to its JSONL file.
    let runs = runtime.run_service.list_all().await.expect("list runs");
    assert_eq!(runs.len(), 4);
    assert!(runs.iter().all(|run| run.status == RunStatus::Succeeded));
    assert_eq!(
        runs.iter()
            .map(|run| run.task_id.clone())
            .collect::<BTreeSet<_>>(),
        task_ids.iter().cloned().collect::<BTreeSet<_>>()
    );
    for run in &runs {
        let events = runtime
            .run_service
            .read_events(&run.id)
            .await
            .expect("read run events");
        assert!(
            events
                .iter()
                .any(|event| event.event_type == orch_domain::RunEventType::AgentOutput),
            "run {} produced no output",
            run.id
        );
    }

    // The on-disk tree matches: one YAML per task, one JSON + one JSONL per run.
    let count_with_extension = |dir: std::path::PathBuf, extension: &str| {
        let extension = extension.to_owned();
        async move {
            let mut entries = tokio::fs::read_dir(&dir).await.expect("read_dir");
            let mut count = 0;
            while let Some(entry) = entries.next_entry().await.expect("next entry") {
                if entry
                    .path()
                    .extension()
                    .is_some_and(|found| found == extension.as_str())
                {
                    count += 1;
                }
            }
            count
        }
    };
    assert_eq!(
        count_with_extension(runtime.paths.tasks_dir(), "yml").await,
        4
    );
    assert_eq!(
        count_with_extension(runtime.paths.runs_dir(), "json").await,
        4
    );
    assert_eq!(
        count_with_extension(runtime.paths.runs_dir(), "jsonl").await,
        4
    );

    orch_infra::storage::fs_utils::close_all_append_handles().await;
    drop(temp);
}

fn start_scope_control() -> (EventBus, Arc<Mutex<ScopeCapture>>, Unsubscribe) {
    let bus = EventBus::new();
    let task_ids = std::array::from_fn(|task| format!("control-task-{task}"));
    let event = OrchestratorEvent::AgentStarted {
        agent_id: "control-agent".into(),
        run_id: "control-run".into(),
        task_id: task_ids[0].clone(),
    };
    let (capture, subscription) = capture_scope_events(&bus, task_ids);
    bus.emit(event);
    (bus, capture, subscription)
}

fn scope_control_completion(success: bool) -> OrchestratorEvent {
    OrchestratorEvent::AgentCompleted {
        agent_id: "control-agent".into(),
        run_id: "control-run".into(),
        success,
    }
}

#[test]
fn scope_timeout_reports_missing_completion_for_started_task() {
    let (_bus, capture, subscription) = start_scope_control();
    let deadline = Instant::now();
    let mut states = [TaskStatus::Done; 4];
    states[0] = TaskStatus::InProgress;
    let report = scope_progress(&capture, states, true, deadline, deadline).unwrap_err();
    subscription.unsubscribe();

    assert!(report.contains("tasks did not all finish"), "{report}");
    assert!(report.contains("trace_tail=[(1, \"started\")]"), "{report}");
    let first_task = report.lines().nth(1).unwrap();
    assert!(
        first_task.starts_with("task 1 last_observed=in_progress start_ms=Some(")
            && first_task.ends_with("completion_ms=None completion_success=None"),
        "{report}"
    );
}

#[test]
fn scope_timeout_observes_delayed_success_as_one_event_at_the_capture_boundary() {
    use orch_domain::OrchestratorEventType;
    use std::sync::Barrier;

    let (bus, capture, subscription) = start_scope_control();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let gate = {
        let (entered, release) = (entered.clone(), release.clone());
        bus.on(OrchestratorEventType::AgentCompleted, move |_| {
            entered.wait();
            release.wait();
        })
    };
    let now = Instant::now();
    let deadline = now + Duration::from_secs(20);
    let mut states = [TaskStatus::Done; 4];
    states[0] = TaskStatus::InProgress;
    let pending = scope_progress(&capture, states, true, now, deadline);
    let before = std::thread::scope(|thread| {
        thread.spawn(|| bus.emit(scope_control_completion(true)));
        // The completion emit has entered the bus, but has yet to reach the
        // wildcard capture. A timeout here must see neither completion field.
        entered.wait();
        let before = scope_progress(&capture, states, true, deadline, deadline);
        release.wait();
        before
    })
    .unwrap_err();
    let after = scope_progress(&capture, states, true, deadline, deadline).unwrap_err();
    states[0] = TaskStatus::Done;
    let done = scope_progress(&capture, states, true, deadline, deadline);
    gate.unsubscribe();
    subscription.unsubscribe();

    assert_eq!(pending, Ok(false));
    assert_eq!(done, Ok(true));
    assert!(before.contains("trace_tail=[(1, \"started\")]"), "{before}");
    assert!(
        before
            .lines()
            .nth(1)
            .unwrap()
            .ends_with("completion_ms=None completion_success=None"),
        "{before}"
    );
    assert!(
        after.contains("trace_tail=[(1, \"started\"), (1, \"completed\")]"),
        "{after}"
    );
    let first_task = after.lines().nth(1).unwrap();
    assert!(
        first_task.contains("last_observed=in_progress")
            && first_task.contains("completion_ms=Some(")
            && first_task.ends_with("completion_success=Some(true)"),
        "{after}"
    );
}

#[test]
fn scope_progress_reports_terminal_failure_before_deadline() {
    let (bus, capture, subscription) = start_scope_control();
    bus.emit(scope_control_completion(false));
    let now = Instant::now();
    let mut states = [TaskStatus::Done; 4];
    states[0] = TaskStatus::Failed;
    let report =
        scope_progress(&capture, states, true, now, now + Duration::from_secs(20)).unwrap_err();
    subscription.unsubscribe();

    assert!(
        report.starts_with("scope task failed or was cancelled"),
        "{report}"
    );
    let first_task = report.lines().nth(1).unwrap();
    assert!(
        first_task.contains("last_observed=failed")
            && first_task.contains("completion_ms=Some(")
            && first_task.ends_with("completion_success=Some(false)"),
        "{report}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_task_with_no_scope_is_never_blocked_by_one_that_has_scope() {
    let (temp, runtime) = project().await;
    let command = format!("sleep {}; echo done", WORKLOAD_MS as f64 / 1000.0);

    for index in 1..=2 {
        runtime
            .agent_service
            .create(CreateAgentInput {
                name: format!("worker-{index}"),
                adapter: "shell".into(),
                command: Some(command.clone()),
                approval_policy: Some(orch_domain::ApprovalPolicy::Auto),
                workspace_mode: Some(WorkspaceMode::Shared),
                ..Default::default()
            })
            .await
            .expect("create agent");
    }

    let scoped = runtime
        .task_service
        .create(CreateTaskInput {
            title: "scoped".into(),
            priority: Some(1),
            scope: Some(vec!["src/auth/**".into()]),
            max_attempts: Some(1),
            ..Default::default()
        })
        .await
        .expect("create scoped task");
    let unscoped = runtime
        .task_service
        .create(CreateTaskInput {
            title: "unscoped".into(),
            priority: Some(2),
            max_attempts: Some(1),
            ..Default::default()
        })
        .await
        .expect("create unscoped task");

    let overlaps = Arc::new(Mutex::new(BTreeSet::new()));
    let overlap_sink = overlaps.clone();
    let overlap_subscription = runtime.events.on_any(move |event| {
        if let OrchestratorEvent::TaskScopeOverlap { task_id, .. } = event {
            overlap_sink.lock().unwrap().insert(task_id.clone());
        }
    });

    runtime
        .daemon_initialize()
        .await
        .expect("daemon initialize");

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        runtime
            .orchestrator
            .daemon_tick(true)
            .await
            .expect("daemon tick");
        let both_done = runtime
            .task_service
            .get(&scoped.id)
            .await
            .expect("read scoped")
            .status
            == TaskStatus::Done
            && runtime
                .task_service
                .get(&unscoped.id)
                .await
                .expect("read unscoped")
                .status
                == TaskStatus::Done;
        if both_done {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "tasks did not finish");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    runtime
        .orchestrator
        .daemon_stop()
        .await
        .expect("daemon stop");
    runtime.lock.release().await;

    overlap_subscription.unsubscribe();
    // Unscoped work is exempt from scope exclusion.
    assert!(overlaps.lock().unwrap().is_empty());

    // A task with no scope runs alongside the scoped task; both runs succeeded.
    let runs = runtime.run_service.list_all().await.expect("list runs");
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.status == RunStatus::Succeeded));

    orch_infra::storage::fs_utils::close_all_append_handles().await;
    drop(temp);
}
