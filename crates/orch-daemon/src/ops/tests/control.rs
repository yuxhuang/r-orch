//! Certainty of interrupted starts: once `dispatch.run_task` or
//! `dispatch.run_all` has started a run, its failure must not read as
//! `not_executed`, or a client could start the same work twice.
use super::*;
use crate::coordinator::ProjectCoordinator;
use crate::ops::Handler;
use orch_core::process::{
    ExitNotifier, ExitSignal, ProcessManager, Signal, SpawnOptions, SpawnedChild,
};
use orch_core::storage::ConfigStore;
use orch_domain::TaskStatus;
use orch_engine::container::{EngineSeams, FullEngine, build_full_with_processes};
use orch_infra::storage::{FileConfigStore, Paths};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, CallerKind, Session, SessionMode};
use orch_proto::ops::OpClass;
use std::num::NonZeroU64;
use tokio::task::JoinHandle;

const DEADLINE: Duration = Duration::from_secs(30);

/// Starts no program. Every launched "child" stays running for the rest of the
/// test, so there is no shell or inherited environment, and nothing is left
/// behind however the test ends.
#[derive(Default)]
struct HeldProcesses(Mutex<Vec<ExitNotifier>>);

impl HeldProcesses {
    fn started(&self) -> usize {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

#[async_trait::async_trait]
impl ProcessManager for HeldProcesses {
    fn is_alive(&self, _: u32) -> bool {
        true
    }
    fn kill(&self, _: u32, _: Signal) {}
    async fn kill_with_grace(&self, _: u32, _: Duration) {}
    fn spawn(&self, _: &str, _: &[String], _: SpawnOptions) -> orch_core::Result<SpawnedChild> {
        let (notifier, exit) = ExitSignal::channel();
        let mut held = self.0.lock().unwrap_or_else(|e| e.into_inner());
        held.push(notifier);
        Ok(SpawnedChild {
            pid: 50_000 + u32::try_from(held.len()).unwrap(),
            stdout: Some(Box::new(std::io::Cursor::new(Vec::new()))),
            stderr: None,
            stdin: None,
            exit,
        })
    }
}

/// A new project whose one shell agent has one slot.
struct Fixture {
    handler: ServiceHandler,
    engine: Arc<FullEngine>,
    processes: Arc<HeldProcesses>,
    tasks: Vec<String>,
    _temp: tempfile::TempDir,
}

fn owner() -> OpContext {
    OpContext::new(Session {
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    })
}

async fn fixture(task_count: usize) -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join(".orchestry")).unwrap();
    // A configured peer name keeps the build from asking the host for one.
    let mut config = orch_domain::default_config();
    config.peer.name = Some("fixture".into());
    FileConfigStore::new(Paths::new(temp.path()))
        .write(&config)
        .await
        .unwrap();
    let processes = Arc::new(HeldProcesses::default());
    let engine = Arc::new(
        build_full_with_processes(
            temp.path(),
            EngineSeams {
                global_config_path: Some(temp.path().join("global.yml")),
                ..Default::default()
            },
            orch_domain::PeerConfig::default(),
            processes.clone(),
        )
        .await
        .unwrap(),
    );
    let coordinator = Arc::new(ProjectCoordinator::new(engine.operation_boundary()));
    let handler = ServiceHandler::new(Arc::clone(&engine), coordinator);
    let ctx = owner();
    let agent = Handler::agent_create(
        &handler,
        &ctx,
        serde_json::from_value(serde_json::json!({
            "name":"held fixture","adapter":"shell","command":"never run",
            "approval_policy":"auto","workspace_mode":"shared"
        }))
        .unwrap(),
    )
    .await
    .unwrap()
    .agent
    .id;
    let mut tasks = Vec::new();
    for n in 0..task_count {
        let args = serde_json::from_value(
            serde_json::json!({"title":format!("held {n}"),"assignee":agent}),
        )
        .unwrap();
        tasks.push(Handler::task_create(&handler, &ctx, args).await.unwrap().id);
    }
    Fixture {
        handler,
        engine,
        processes,
        tasks,
        _temp: temp,
    }
}

impl Fixture {
    fn run_task(&self, ctx: &OpContext) -> JoinHandle<OpResult<RunOutcome>> {
        let (handler, ctx) = (self.handler.clone(), ctx.clone());
        let args = DispatchRunTaskArgs {
            task_id: self.tasks[0].clone().try_into().unwrap(),
        };
        tokio::spawn(async move { Handler::dispatch_run_task(&handler, &ctx, args).await })
    }

    fn run_all(&self, ctx: &OpContext) -> JoinHandle<OpResult<RunOutcome>> {
        let (handler, ctx) = (self.handler.clone(), ctx.clone());
        tokio::spawn(async move {
            Handler::dispatch_run_all(&handler, &ctx, DispatchRunAllArgs {}).await
        })
    }

    /// Waits until a launch is committed: the running entry is saved last.
    async fn started(&self) {
        tokio::time::timeout(DEADLINE, async {
            while self.engine.state.read().await.unwrap().running.is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a run must start");
    }

    /// After the next launch call, removes the run summary it wrote, so that
    /// the read looking for that run misses it, and then calls `then`.
    fn lose_summary_after_launch(&self, then: impl FnOnce() + Send + 'static) {
        let runs = self.engine.paths.runs_dir();
        let hook: AfterLaunchHook = Box::new(move || {
            for entry in std::fs::read_dir(runs).unwrap() {
                let path = entry.unwrap().path();
                if path
                    .extension()
                    .is_some_and(|extension| extension == "json")
                {
                    std::fs::remove_file(path).unwrap();
                }
            }
            then();
        });
        *self
            .handler
            .control
            .after_launch_hook
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(hook);
    }

    async fn run_count(&self) -> usize {
        self.engine
            .orchestrator
            .execution_history()
            .await
            .unwrap()
            .len()
    }

    async fn todo_count(&self) -> usize {
        let mut todo = 0;
        for id in &self.tasks {
            let task = self.engine.task_service.get(id).await.unwrap();
            todo += usize::from(task.status == TaskStatus::Todo);
        }
        todo
    }
}

async fn failure(request: JoinHandle<OpResult<RunOutcome>>) -> ErrorBody {
    tokio::time::timeout(DEADLINE, request)
        .await
        .expect("an interrupted request must answer")
        .unwrap()
        .unwrap_err()
}

#[track_caller]
fn assert_interrupted(error: &ErrorBody, execution: Execution) {
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(
        error.message.as_str(),
        "observation interrupted; runs continue in the daemon"
    );
    assert_eq!(error.hint, None);
    assert_eq!(error.exit_code, 1);
    assert_eq!(error.execution, execution);
}

#[track_caller]
fn assert_ineligible(error: &ErrorBody, execution: Execution) {
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(error.message.as_str(), "task is not eligible for launch");
    assert_eq!(error.hint, None);
    assert_eq!(error.exit_code, 1);
    assert_eq!(error.execution, execution);
}

#[tokio::test]
async fn run_task_is_unknown_after_its_own_start_but_not_for_a_second_observer() {
    let fixture = fixture(1).await;
    let ctx = owner();
    let first = fixture.run_task(&ctx);
    fixture.started().await;

    // This request finds the run already there and starts nothing.
    let second = owner();
    second.cancel_observation();
    assert_interrupted(
        &failure(fixture.run_task(&second)).await,
        Execution::NotExecuted,
    );
    assert_eq!(fixture.run_count().await, 1);

    ctx.cancel_observation();
    assert_interrupted(&failure(first).await, Execution::Unknown);
}

#[tokio::test]
async fn run_task_interrupted_by_a_stop_after_its_start_is_unknown() {
    let fixture = fixture(1).await;
    let request = fixture.run_task(&owner());
    fixture.started().await;
    fixture.handler.coordinator().stop_admission();
    assert_interrupted(&failure(request).await, Execution::Unknown);
}

#[tokio::test]
async fn a_request_interrupted_before_any_start_is_not_executed() {
    let fixture = fixture(1).await;
    let ctx = owner();
    ctx.cancel_observation();
    assert_interrupted(
        &failure(fixture.run_all(&ctx)).await,
        Execution::NotExecuted,
    );
    assert_ineligible(
        &failure(fixture.run_task(&ctx)).await,
        Execution::NotExecuted,
    );
    // A stopping daemon refuses a new request at admission.
    fixture.handler.coordinator().stop_admission();
    let error = failure(fixture.run_all(&owner())).await;
    assert_eq!(error.code, ErrorCode::ShuttingDown);
    assert_eq!(error.message.as_str(), "daemon is stopping");
    assert_eq!(error.hint, None);
    assert_eq!(error.exit_code, 7);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(fixture.processes.started(), 0);
    assert_eq!(fixture.run_count().await, 0);
}

#[tokio::test]
async fn run_all_is_unknown_after_one_start_and_after_a_partial_batch() {
    for task_count in [1, 2] {
        let fixture = fixture(task_count).await;
        let ctx = owner();
        let request = fixture.run_all(&ctx);
        fixture.started().await;
        ctx.cancel_observation();
        assert_interrupted(&failure(request).await, Execution::Unknown);
        // The one agent has one slot, so only one of the tasks started.
        assert_eq!(fixture.processes.started(), 1);
        assert_eq!(fixture.run_count().await, 1);
        assert_eq!(fixture.todo_count().await, task_count - 1);
    }
}

#[tokio::test]
async fn losing_the_observer_after_a_start_is_unknown() {
    for all in [false, true] {
        let fixture = fixture(1).await;
        // The first event part finds its reader gone.
        let (parts, reader) = tokio::sync::mpsc::channel(1);
        drop(reader);
        let ctx = owner().for_request(RequestId(NonZeroU64::MIN), OpClass::Control, Some(parts));
        let request = if all {
            fixture.run_all(&ctx)
        } else {
            fixture.run_task(&ctx)
        };
        assert_interrupted(&failure(request).await, Execution::Unknown);
        assert!(ctx.is_cancelled());
        assert_eq!(fixture.run_count().await, 1);
    }
}

#[tokio::test]
async fn run_task_is_unknown_when_the_first_read_omits_its_run() {
    let fixture = fixture(1).await;
    fixture.lose_summary_after_launch(|| {});
    assert_ineligible(
        &failure(fixture.run_task(&owner())).await,
        Execution::Unknown,
    );
    // The run did start, and history does not show it.
    assert_eq!(fixture.processes.started(), 1);
    assert_eq!(fixture.run_count().await, 0);
}

#[tokio::test]
async fn run_all_is_unknown_when_the_first_read_omits_a_run_of_a_partial_batch() {
    let fixture = fixture(2).await;
    let ctx = owner();
    let observer = ctx.clone();
    fixture.lose_summary_after_launch(move || observer.cancel_observation());
    assert_interrupted(&failure(fixture.run_all(&ctx)).await, Execution::Unknown);
    // One task started, unseen by history; the other never did.
    assert_eq!(fixture.processes.started(), 1);
    assert_eq!(fixture.run_count().await, 0);
    assert_eq!(fixture.todo_count().await, 1);
}
