//! The installed file-backed launch keeps `execute_observing` although the
//! OpenCode adapter now also pairs a model observation with a terminal event
//! (TRAITS-FROZEN Amendment 7, ADR 0040).
//!
//! Real adapter, real `Orchestrator`, real task and run files in a temporary
//! directory, and scripted pipes instead of a child. A spy names the launch
//! method used, and the files are compared byte for byte with those an adapter
//! overriding neither observation method leaves behind.

#[allow(
    dead_code,
    reason = "the shared scripted rig also serves other integration suites"
)]
mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{PassingCommandRunner, ScriptedProcessManager};
use futures::stream::BoxStream;
use orch_core::adapter::{
    Adapter, AdapterError, AdapterRegistry, AdapterTestResult, AgentEvent, EffortPreparation,
    ExecuteHandle, ExecuteParams,
};
use orch_core::clock::Clock;
use orch_core::process::ProcessManager;
use orch_core::storage::{AgentStore, RunStore, StateStore, TaskStore};
use orch_core::test_support::{
    FakeAgentStore, FakeStateStore, FakeTemplateEngine, FakeWorkspaceManager, FixedClock,
    SeqIdGenerator, make_agent, make_task,
};
use orch_core::usage::{RunUsage, RunUsageObserver, UsageFeed};
use orch_domain::{Agent, AgentConfig, AgentStatus, Task, TaskStatus, default_config};
use orch_engine::events::EventBus;
use orch_engine::lock::InMemoryLock;
use orch_engine::orchestrator::{Orchestrator, OrchestratorDeps};
use orch_engine::{AgentService, RunService, TaskService};
use orch_infra::adapters::OpenCodeAdapter;
use orch_infra::storage::{FileRunStore, FileTaskStore, Paths, fs_utils};
use serde_json::json;

const MODEL: &str = "synthetic-requested-model";
const WRAPPER: &str = "synthetic-wrapper-model";
const MARKER: &str = "synthetic-part-marker";

#[derive(Default)]
struct Calls(Mutex<Vec<&'static str>>);

impl Calls {
    fn push(&self, method: &'static str) {
        self.0.lock().unwrap().push(method);
    }
}

/// The installed adapter, naming each launch method it is asked for. Its item
/// method refuses, so a launch that moved to it could not pass unnoticed.
struct Spy {
    inner: OpenCodeAdapter,
    calls: Arc<Calls>,
}

#[async_trait]
impl Adapter for Spy {
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }

    async fn test(&self) -> AdapterTestResult {
        self.inner.test().await
    }

    async fn prepare_effort(
        &self,
        params: &ExecuteParams,
    ) -> Result<EffortPreparation, AdapterError> {
        self.inner.prepare_effort(params).await
    }

    fn execute(&self, params: ExecuteParams) -> Result<ExecuteHandle, AdapterError> {
        self.calls.push("execute");
        self.inner.execute(params)
    }

    fn execute_observing(
        &self,
        params: ExecuteParams,
        usage: UsageFeed,
    ) -> Result<ExecuteHandle, AdapterError> {
        self.calls.push("execute_observing");
        self.inner.execute_observing(params, usage)
    }

    fn execute_observing_items(
        &self,
        _params: ExecuteParams,
        _usage: UsageFeed,
    ) -> Result<
        (
            u32,
            BoxStream<'static, Result<(AgentEvent, Option<String>), AdapterError>>,
        ),
        AdapterError,
    > {
        self.calls.push("execute_observing_items");
        Err(AdapterError::new("the installed launch used items", None))
    }

    async fn stop(&self, pid: u32) -> orch_core::Result<()> {
        self.inner.stop(pid).await
    }
}

/// The adapter as it was before either observation method: `execute` only.
struct ExecuteOnly(OpenCodeAdapter);

#[async_trait]
impl Adapter for ExecuteOnly {
    fn kind(&self) -> &'static str {
        self.0.kind()
    }

    async fn test(&self) -> AdapterTestResult {
        self.0.test().await
    }

    async fn prepare_effort(
        &self,
        params: &ExecuteParams,
    ) -> Result<EffortPreparation, AdapterError> {
        self.0.prepare_effort(params).await
    }

    fn execute(&self, params: ExecuteParams) -> Result<ExecuteHandle, AdapterError> {
        self.0.execute(params)
    }

    async fn stop(&self, pid: u32) -> orch_core::Result<()> {
        self.0.stop(pid).await
    }
}

#[derive(Default)]
struct Observed(Mutex<Vec<RunUsage>>);

impl RunUsageObserver for Observed {
    fn run_usage_observed(&self, _run_id: &str, usage: &RunUsage) {
        self.0.lock().unwrap().push(usage.clone());
    }
}

/// Every file under `root`, by its relative path.
fn persisted(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                directories.push(path);
            } else {
                files.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    std::fs::read(&path).unwrap(),
                );
            }
        }
    }
    files
}

fn contains(files: &BTreeMap<PathBuf, Vec<u8>>, text: &str) -> bool {
    files.values().any(|bytes| {
        bytes
            .windows(text.len())
            .any(|window| window == text.as_bytes())
    })
}

/// One installed run of `line` to `status`, returning the files it left and the
/// usage it observed.
async fn run(
    adapter: impl FnOnce(OpenCodeAdapter) -> Arc<dyn Adapter>,
    line: &str,
    code: i32,
    status: TaskStatus,
) -> (BTreeMap<PathBuf, Vec<u8>>, RunUsage) {
    let temp = tempfile::tempdir().unwrap();
    fs_utils::clear_ensured_dirs();
    let paths = Paths::new(temp.path());
    let task_store = Arc::new(FileTaskStore::new(paths.clone())) as Arc<dyn TaskStore>;
    task_store
        .save(&Task {
            id: "tsk_usage".into(),
            title: "synthetic usage task".into(),
            status: TaskStatus::Todo,
            max_attempts: 1,
            ..make_task()
        })
        .await
        .unwrap();
    let agent_store = Arc::new(FakeAgentStore::with_agents(vec![Agent {
        id: "agt_usage".into(),
        name: "opencode-usage".into(),
        adapter: "opencode".into(),
        status: AgentStatus::Idle,
        config: AgentConfig {
            model: Some(MODEL.into()),
            ..make_agent().config
        },
        ..make_agent()
    }])) as Arc<dyn AgentStore>;
    let run_store = Arc::new(FileRunStore::new(paths.clone())) as Arc<dyn RunStore>;
    let state_store = Arc::new(FakeStateStore::new());
    let states = Arc::clone(&state_store) as Arc<dyn StateStore>;
    let processes = ScriptedProcessManager::new(4711);
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new());
    let ids: Arc<dyn orch_core::ids::IdGenerator> = Arc::new(SeqIdGenerator::new());
    let bus = Arc::new(EventBus::new());
    bus.set_max_listeners(0);
    let mut registry = AdapterRegistry::new();
    registry.register(adapter(
        OpenCodeAdapter::new(Arc::clone(&processes) as Arc<dyn ProcessManager>)
            .with_clock(Arc::clone(&clock)),
    ));
    let mut config = default_config();
    config.scheduling.poll_interval_ms = 100_000;
    let orchestrator = Orchestrator::new(OrchestratorDeps {
        task_store: Arc::clone(&task_store),
        agent_store: Arc::clone(&agent_store),
        run_store: Arc::clone(&run_store),
        state_store: Arc::clone(&states),
        adapters: Arc::new(registry),
        workspace: Arc::new(FakeWorkspaceManager::new()),
        templates: Arc::new(FakeTemplateEngine::new()),
        processes: Arc::clone(&processes) as Arc<dyn ProcessManager>,
        events: Arc::clone(&bus),
        task_service: Arc::new(TaskService::new(
            Arc::clone(&task_store),
            Arc::clone(&agent_store),
            Arc::clone(&bus),
            config.clone(),
            Arc::clone(&clock),
            Arc::clone(&ids),
            None,
        )),
        agent_service: Arc::new(AgentService::new(
            Arc::clone(&agent_store),
            Arc::clone(&states),
            Arc::clone(&bus),
            config.clone(),
            Arc::clone(&ids),
        )),
        run_service: Arc::new(RunService::new(
            Arc::clone(&run_store),
            Arc::clone(&bus),
            Arc::clone(&clock),
            Arc::clone(&ids),
        )),
        clock,
        lock: Arc::new(InMemoryLock::new()),
        command_runner: Arc::new(PassingCommandRunner),
        config,
        // Never written by this flow, and the same for both runs.
        project_root: PathBuf::from("/tmp/project"),
        context_store: None,
        message_service: None,
        goal_store: None,
        skill_loader: None,
    });
    orchestrator.enable_daemon_mode();
    let observed = Arc::new(Observed::default());
    orchestrator.set_run_usage_observer(observed.clone());

    orchestrator.daemon_tick(true).await.unwrap();
    processes.write_line(line).await;
    processes.close_stdout();
    processes.close_stderr();
    processes.exit(code);

    let mut settled = false;
    for _ in 0..2000 {
        let task = task_store.get("tsk_usage").await.unwrap().expect("task");
        if task.status == status && state_store.peek().running.is_empty() {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(settled, "the run did not reach {status}");
    fs_utils::close_all_append_handles().await;

    let observed = observed.0.lock().unwrap().clone();
    assert_eq!(observed.len(), 1, "one observation per run");
    (persisted(temp.path()), observed[0].clone())
}

#[tokio::test]
async fn the_installed_launch_keeps_the_old_method_and_its_persisted_bytes() {
    for (reason, code, status) in [
        ("stop", 0, TaskStatus::Done),
        ("error", 0, TaskStatus::Failed),
        ("error", 1, TaskStatus::Failed),
    ] {
        for part_model in [None, Some(" ")] {
            let mut record = json!({
                "type": "step_finish",
                "model": WRAPPER,
                "part": {
                    "reason": reason, "text": MARKER, "error": MARKER,
                    "tokens": {"input": 3, "output": 0},
                },
            });
            if let Some(model) = part_model {
                record["part"]["model"] = json!(model);
            }
            let line = record.to_string();
            let context = format!("{line} exit {code}");

            let calls = Arc::new(Calls::default());
            let spy_calls = Arc::clone(&calls);
            let (files, usage) = run(
                |inner| {
                    Arc::new(Spy {
                        inner,
                        calls: spy_calls,
                    })
                },
                &line,
                code,
                status,
            )
            .await;
            let (before, usage_before) =
                run(|inner| Arc::new(ExecuteOnly(inner)), &line, code, status).await;

            assert_eq!(*calls.0.lock().unwrap(), ["execute_observing"], "{context}");
            assert_eq!(files, before, "{context}");
            // The comparison is over real records of this run.
            assert!(
                files
                    .keys()
                    .any(|path| path.extension().is_some_and(|ext| ext == "jsonl")),
                "{context}: {:?}",
                files.keys()
            );
            assert!(contains(&files, MARKER), "{context}");
            assert!(!contains(&files, WRAPPER), "{context}");
            // The installed path applies no item observation.
            assert_eq!(usage, usage_before, "{context}");
            assert_eq!(usage.model.as_deref(), Some(MODEL), "{context}");
            assert_eq!(usage.tokens_input, Some(3), "{context}");
        }
    }
}
