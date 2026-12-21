//! What a run's usage looks like at the collector, before anything stores it
//! (spec R86 and R87, observation only: the durable finish is a later slice).
//!
//! Real adapter, real `Orchestrator`, real run-event path. Two kinds of child:
//! the executable stand-ins in `fixtures/fake-agents/` (a real process each, so
//! the adapter's own stream and exit handling run), and scripted pipes where a
//! case needs a stream no stand-in emits. Nothing here calls a real agent CLI.

#[allow(
    dead_code,
    reason = "the shared scripted rig also serves other integration suites"
)]
mod common;

use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Rig, ScriptedProcessManager, adapter_fixture};
use indexmap::IndexMap;
use orch_core::adapter::{Adapter, AdapterTestResult};
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::process::{ProcessManager, Signal, SpawnOptions, SpawnedChild};
use orch_core::storage::RunStore;
use orch_core::test_support::{FIXED_NOW_MS, FixedClock, SeqIdGenerator, make_agent, make_task};
use orch_core::usage::{RunUsage, RunUsageObserver};
use orch_domain::{
    Agent, AgentConfig, AgentStatus, OrchestratorEvent, RunEventType, RunStatus, Task, TaskStatus,
    TokenUsage,
};
use orch_engine::RunService;
use orch_engine::events::EventBus;
use orch_infra::adapters::{
    ClaudeAdapter, CodexAdapter, CursorAdapter, OpenCodeAdapter, PiAdapter,
};
use orch_infra::process::SystemProcessManager;

const MODEL: &str = "synthetic-requested-model";

/// Resolves a command to its stand-in in `fixtures/fake-agents/` and spawns it
/// for real. A command without a stand-in is refused, never looked up on
/// `PATH`, where it would find the real agent CLI.
struct FakeAgentProcessManager {
    inner: SystemProcessManager,
}

#[async_trait]
impl ProcessManager for FakeAgentProcessManager {
    fn is_alive(&self, pid: u32) -> bool {
        self.inner.is_alive(pid)
    }

    fn kill(&self, pid: u32, signal: Signal) {
        self.inner.kill(pid, signal);
    }

    async fn kill_with_grace(&self, pid: u32, grace: Duration) {
        self.inner.kill_with_grace(pid, grace).await;
    }

    fn spawn(
        &self,
        command: &str,
        args: &[String],
        opts: SpawnOptions,
    ) -> orch_core::Result<SpawnedChild> {
        let fake = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/fake-agents")
            .join(command);
        assert!(fake.is_file(), "no stand-in for `{command}`");
        let opts = SpawnOptions {
            cwd: std::env::temp_dir(),
            ..opts
        };
        self.inner.spawn(&fake.to_string_lossy(), args, opts)
    }
}

#[derive(Default)]
struct Recorder(Mutex<Vec<(String, RunUsage)>>);

impl RunUsageObserver for Recorder {
    fn run_usage_observed(&self, run_id: &str, usage: &RunUsage) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((run_id.to_owned(), usage.clone()));
    }
}

impl Recorder {
    /// The single observation of the single run, which proves one report per run.
    fn only(&self) -> (String, RunUsage) {
        let seen = self.0.lock().unwrap_or_else(|p| p.into_inner());
        assert_eq!(seen.len(), 1, "one observation per run: {seen:?}");
        seen[0].clone()
    }
}

fn counters(usage: &RunUsage) -> [Option<i64>; 5] {
    [
        usage.tokens_input,
        usage.tokens_output,
        usage.tokens_reasoning,
        usage.tokens_cache_read,
        usage.tokens_cache_write,
    ]
}

fn agent(adapter: &str, scenario: Option<&str>) -> Agent {
    let mut env = IndexMap::new();
    if let Some(scenario) = scenario {
        env.insert("ORCH_FAKE_SCENARIO".to_owned(), scenario.to_owned());
    }
    Agent {
        id: "agt_usage".into(),
        name: format!("{adapter}-usage"),
        adapter: adapter.into(),
        status: AgentStatus::Idle,
        config: AgentConfig {
            model: Some(MODEL.into()),
            env: Some(env),
            ..make_agent().config
        },
        ..make_agent()
    }
}

fn task() -> Task {
    Task {
        id: "tsk_usage".into(),
        title: "synthetic usage task".into(),
        status: TaskStatus::Todo,
        // One attempt, so a failed run ends the task instead of retrying.
        max_attempts: 1,
        ..make_task()
    }
}

fn adapter_for(kind: &str, pm: Arc<dyn ProcessManager>) -> Arc<dyn Adapter> {
    match kind {
        "claude" => Arc::new(ClaudeAdapter::new(pm)),
        "codex" => Arc::new(CodexAdapter::new(pm)),
        "cursor" => Arc::new(CursorAdapter::new(pm)),
        "opencode" => Arc::new(OpenCodeAdapter::new(pm)),
        "pi" => Arc::new(PiAdapter::new(pm)),
        other => panic!("no adapter {other}"),
    }
}

/// One run through a stand-in CLI to its final status. The rig's own scripted
/// process manager is never used: the adapter owns the real one.
async fn run_fake(
    kind: &str,
    scenario: Option<&str>,
    probe: Option<AdapterTestResult>,
    status: TaskStatus,
) -> (Rig, Arc<Recorder>) {
    let pm = Arc::new(FakeAgentProcessManager {
        inner: SystemProcessManager::new(),
    });
    let rig = Rig::new(
        vec![task()],
        vec![agent(kind, scenario)],
        adapter_for(kind, pm),
        ScriptedProcessManager::new(1),
    );
    let recorder = Arc::new(Recorder::default());
    rig.orchestrator.set_run_usage_observer(recorder.clone());
    if let Some(probe) = probe {
        rig.orchestrator.record_adapter_probe(kind, probe);
    }
    rig.orchestrator.daemon_tick(true).await.unwrap();
    rig.wait_for_status("tsk_usage", status).await;
    (rig, recorder)
}

#[tokio::test]
async fn a_normal_run_reports_exactly_the_counters_its_cli_supplied() {
    // Input and output only; the stand-ins say nothing else, so everything
    // else is unknown. OpenCode also reports an explicit reasoning zero.
    let expected: [(&str, [Option<i64>; 5]); 5] = [
        ("claude", [Some(11), Some(7), None, None, None]),
        ("cursor", [Some(11), Some(7), None, None, None]),
        ("codex", [Some(11), Some(7), None, None, None]),
        ("opencode", [Some(11), Some(7), Some(0), None, None]),
        ("pi", [Some(11), Some(7), None, None, None]),
    ];
    for (kind, counts) in expected {
        let (rig, recorder) = run_fake(kind, None, None, TaskStatus::Done).await;
        let (run_id, usage) = recorder.only();
        assert_eq!(counters(&usage), counts, "{kind}");
        assert_eq!(
            usage.model.as_deref(),
            Some(MODEL),
            "{kind}: requested model"
        );
        assert_eq!(usage.adapter_version, None, "{kind}: nothing was probed");
        assert_eq!(
            rig.runs.peek(&run_id).expect("run").status,
            RunStatus::Succeeded
        );
    }
}

#[tokio::test]
async fn a_failed_run_reports_unknown_counters_not_zeros() {
    // The `fail` scenario exits 1 with an error and no usage at all. The old
    // path would have recorded zeros; observation records nothing.
    for kind in ["claude", "cursor", "codex", "opencode", "pi"] {
        let (rig, recorder) = run_fake(kind, Some("fail"), None, TaskStatus::Failed).await;
        let (run_id, usage) = recorder.only();
        assert_eq!(counters(&usage), [None; 5], "{kind}");
        assert_eq!(
            usage.model.as_deref(),
            Some(MODEL),
            "{kind}: requested model"
        );
        assert_eq!(
            rig.runs.peek(&run_id).expect("run").status,
            RunStatus::Failed
        );
    }
}

#[tokio::test]
async fn the_cached_probe_version_reaches_normal_and_failed_runs() {
    for (scenario, status) in [(None, TaskStatus::Done), (Some("fail"), TaskStatus::Failed)] {
        let (_rig, recorder) = run_fake(
            "claude",
            scenario,
            Some(AdapterTestResult::ok("fake-cli 9.9.9")),
            status,
        )
        .await;
        let (_, usage) = recorder.only();
        assert_eq!(usage.adapter_version.as_deref(), Some("fake-cli 9.9.9"));
    }
}

#[tokio::test]
async fn a_failed_version_probe_neither_fails_the_run_nor_invents_a_version() {
    let unreachable = AdapterTestResult {
        ok: false,
        error: Some("cli unavailable".into()),
        ..Default::default()
    };
    let (_rig, recorder) = run_fake("claude", None, Some(unreachable), TaskStatus::Done).await;
    assert_eq!(recorder.only().1.adapter_version, None);

    // A probe that failed but still printed a version keeps it.
    let partial = AdapterTestResult {
        ok: false,
        version: Some("fake-cli 1.0.0".into()),
        error: Some("exit 2".into()),
        ..Default::default()
    };
    let (_rig, recorder) = run_fake("claude", None, Some(partial), TaskStatus::Done).await;
    assert_eq!(
        recorder.only().1.adapter_version.as_deref(),
        Some("fake-cli 1.0.0")
    );
}

/// A scripted run (no real child) of `kind` that writes `lines`, ends stdout
/// and exits with `code`.
async fn run_scripted(
    kind: &str,
    lines: &[&str],
    code: i32,
    status: TaskStatus,
) -> (Rig, Arc<Recorder>) {
    run_scripted_tapped(kind, lines, code, status, None).await
}

/// [`run_scripted`], with a run-event tap installed before the run starts.
async fn run_scripted_tapped(
    kind: &str,
    lines: &[&str],
    code: i32,
    status: TaskStatus,
    tap: Option<Arc<dyn orch_core::remote::RunEventTap>>,
) -> (Rig, Arc<Recorder>) {
    let processes = ScriptedProcessManager::new(4711);
    let rig = Rig::new(
        vec![task()],
        vec![agent(kind, None)],
        adapter_for(kind, Arc::clone(&processes) as Arc<dyn ProcessManager>),
        Arc::clone(&processes),
    );
    let recorder = Arc::new(Recorder::default());
    rig.orchestrator.set_run_usage_observer(recorder.clone());
    if let Some(tap) = tap {
        rig.orchestrator.set_run_event_tap(tap);
    }
    rig.orchestrator.daemon_tick(true).await.unwrap();
    for line in lines {
        rig.processes.write_line(line).await;
    }
    rig.processes.close_stdout();
    rig.processes.close_stderr();
    rig.processes.exit(code);
    rig.wait_for_status("tsk_usage", status).await;
    (rig, recorder)
}

#[tokio::test]
async fn a_run_that_fails_after_reporting_usage_keeps_it_including_zero() {
    let (rig, recorder) = run_scripted(
        "codex",
        &[
            r#"{"type":"turn.started"}"#,
            r#"{"type":"turn.failed","model":"synthetic-reported-model","usage":{"input_tokens":5,"output_tokens":0},"error":{"message":"synthetic provider failure"}}"#,
        ],
        1,
        TaskStatus::Failed,
    )
    .await;
    let (run_id, usage) = recorder.only();
    assert_eq!(
        rig.runs.peek(&run_id).expect("run").status,
        RunStatus::Failed
    );
    // Input known, output an explicit zero, the rest never reported.
    assert_eq!(counters(&usage), [Some(5), Some(0), None, None, None]);
    // The CLI's own model replaces the requested one.
    assert_eq!(usage.model.as_deref(), Some("synthetic-reported-model"));
}

#[tokio::test]
async fn codex_native_counters_reach_the_observer_without_double_counting() {
    let report = r#"{"type":"turn.completed","usage":{"input_tokens":100,"cached_input_tokens":60,"output_tokens":20,"reasoning_output_tokens":7,"total_tokens":120}}"#;
    let (rig, recorder) = run_scripted("codex", &[report, report], 0, TaskStatus::Done).await;
    let (run_id, usage) = recorder.only();
    assert_eq!(
        counters(&usage),
        [Some(100), Some(20), Some(7), Some(60), None]
    );
    // The legacy record still uses its existing extractor: the native detail
    // fields do not add a second copy of tokens already in input and output.
    assert_eq!(
        rig.runs.peek(&run_id).expect("run").tokens,
        Some(TokenUsage {
            input: 100,
            output: 20,
            reasoning: 0,
            cache_read: 0,
            cache_write: 0,
            total: 120
        })
    );
}

#[tokio::test]
async fn codex_native_zero_and_absence_reach_the_observer_on_success_and_failure() {
    for (kind, code, status) in [
        ("turn.completed", 0, TaskStatus::Done),
        ("turn.failed", 1, TaskStatus::Failed),
    ] {
        for (fields, expected) in [
            (
                r#""cached_input_tokens":0,"reasoning_output_tokens":0"#,
                [None, None, Some(0), Some(0), None],
            ),
            ("", [None; 5]),
        ] {
            let report = format!(
                r#"{{"type":"{kind}","usage":{{{fields}}},"error":{{"message":"synthetic failure"}}}}"#
            );
            let (rig, recorder) = run_scripted("codex", &[&report], code, status).await;
            let (run_id, usage) = recorder.only();
            assert_eq!(counters(&usage), expected, "{report}");
            assert_eq!(rig.runs.peek(&run_id).expect("run").tokens, None);
        }
    }
}

#[tokio::test]
async fn usage_survives_a_nonzero_exit_that_the_done_event_forgives() {
    // The adapter treats a `result` as completion whatever the exit code says,
    // so this run succeeds; the counts must be the same either way.
    let (rig, recorder) = run_scripted(
        "claude",
        &[
            r#"{"type":"assistant","message":{"role":"assistant","model":"synthetic-reported-model","content":[{"type":"text","text":"x"}]}}"#,
            r#"{"type":"result","usage":{"input_tokens":3}}"#,
        ],
        1,
        TaskStatus::Done,
    )
    .await;
    let (run_id, usage) = recorder.only();
    assert_eq!(
        rig.runs.peek(&run_id).expect("run").status,
        RunStatus::Succeeded
    );
    assert_eq!(counters(&usage), [Some(3), None, None, None, None]);
    assert_eq!(usage.model.as_deref(), Some("synthetic-reported-model"));
}

#[tokio::test]
async fn observation_leaves_the_legacy_token_record_unchanged() {
    // The recorded OpenCode session reports no cache counters. The run keeps
    // the 1.0 record, which fills them with zero; observation does not.
    let processes = ScriptedProcessManager::new(4712);
    let rig = Rig::new(
        vec![task()],
        vec![agent("opencode", None)],
        adapter_for(
            "opencode",
            Arc::clone(&processes) as Arc<dyn ProcessManager>,
        ),
        Arc::clone(&processes),
    );
    let recorder = Arc::new(Recorder::default());
    rig.orchestrator.set_run_usage_observer(recorder.clone());
    rig.orchestrator.daemon_tick(true).await.unwrap();
    rig.processes
        .write_stdout(adapter_fixture("opencode", "session.jsonl"))
        .await;
    rig.processes.close_stdout();
    rig.processes.exit(0);
    rig.wait_for_status("tsk_usage", TaskStatus::Done).await;

    let (run_id, usage) = recorder.only();
    let legacy: Option<TokenUsage> = rig.runs.peek(&run_id).expect("run").tokens;
    let legacy = legacy.expect("the 1.0 record");
    assert_eq!(legacy.cache_read, 0);
    assert_eq!(legacy.cache_write, 0);
    assert_eq!(usage.tokens_cache_read, None);
    assert_eq!(usage.tokens_cache_write, None);
    assert_eq!(usage.tokens_input, i64::try_from(legacy.input).ok());
    assert_eq!(usage.tokens_output, i64::try_from(legacy.output).ok());
}

#[tokio::test]
async fn opencode_tool_step_usage_reaches_the_observer_without_a_terminal_message() {
    let line = include_str!("../../../fixtures/adapters/opencode/interrupted-tool-step.jsonl");
    let (rig, recorder) = run_scripted("opencode", &[line.trim()], 1, TaskStatus::Failed).await;
    let (run_id, usage) = recorder.only();
    let run = rig.runs.peek(&run_id).expect("run");
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(run.tokens, None, "intermediate usage is not a legacy total");
    assert_eq!(
        counters(&usage),
        [Some(400), Some(100), Some(0), Some(40), Some(0)]
    );
    assert_eq!(usage.model.as_deref(), Some("synthetic/model"));
    assert_eq!(usage.adapter_version, None);
}

#[tokio::test]
async fn without_an_observer_a_run_is_recorded_exactly_as_before() {
    let processes = ScriptedProcessManager::new(4713);
    let rig = Rig::new(
        vec![task()],
        vec![agent("codex", None)],
        adapter_for("codex", Arc::clone(&processes) as Arc<dyn ProcessManager>),
        Arc::clone(&processes),
    );
    rig.orchestrator.daemon_tick(true).await.unwrap();
    rig.processes
        .write_stdout(adapter_fixture("codex", "session.jsonl"))
        .await;
    rig.processes.close_stdout();
    rig.processes.exit(0);
    rig.wait_for_status("tsk_usage", TaskStatus::Done).await;
    let run = rig.runs.snapshot().pop().expect("a run");
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(run.tokens.expect("tokens").input, 200);
}

#[tokio::test]
async fn pi_wrapper_usage_reaches_the_observer_before_an_interrupted_exit() {
    // Keep compatibility with the existing top-level Pi usage carrier.
    let (rig, recorder) = run_scripted(
        "pi",
        &[
            r#"{"type":"message_end","model":"synthetic-pi-model","usage":{"input":17,"output":0,"cacheRead":4}}"#,
            r#"{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"unfinished"}}"#,
        ],
        1,
        TaskStatus::Failed,
    ).await;
    let (run_id, usage) = recorder.only();
    let run = rig.runs.peek(&run_id).expect("run");
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(run.tokens, None, "metadata does not invent legacy tokens");
    assert_eq!(counters(&usage), [Some(17), Some(0), None, Some(4), None]);
    assert_eq!(usage.model.as_deref(), Some("synthetic-pi-model"));
}

#[tokio::test]
async fn pi_native_usage_survives_interruption_before_stored_event_truncation() {
    for kind in ["message_end", "turn_end"] {
        // The usage follows the oversized content in serialized key order.
        let report = serde_json::json!({"type":kind, "message":{"role":"assistant",
            "content":[{"type":"text", "text":"x".repeat(16 * 1024)}],
            "model":"synthetic-native-model", "stopReason":"aborted",
            "usage":{"input":17, "output":0, "cacheRead":4}}})
        .to_string();
        let (rig, recorder) = run_scripted("pi", &[
            &report,
            r#"{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"unfinished"}}"#,
        ], 1, TaskStatus::Failed).await;
        let (run_id, usage) = recorder.only();
        let run = rig.runs.peek(&run_id).expect("run");
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.tokens, None, "metadata is not a legacy terminal total");
        assert_eq!(counters(&usage), [Some(17), Some(0), None, Some(4), None]);
        assert_eq!(usage.model.as_deref(), Some("synthetic-native-model"));
        let stored = rig.runs.peek_events(&run_id);
        let metadata = stored
            .iter()
            .find(|event| {
                event
                    .data
                    .as_str()
                    .is_some_and(|data| data.contains("message"))
            })
            .expect("stored native metadata");
        let data = metadata.data.as_str().unwrap();
        assert!(
            data.ends_with('…'),
            "the stored native record was truncated"
        );
        assert!(!data.contains("synthetic-native-model"));
        assert!(!data.contains("cacheRead"));
    }
}

#[tokio::test]
async fn pi_native_repeated_reports_preserve_nullable_counts_and_legacy_terminal_totals() {
    let message = serde_json::json!({"role":"assistant", "model":"synthetic-native-model",
        "content":[{"type":"text", "text":"finished"}],
        "usage":{"input":3, "output":2, "cacheRead":0}});
    let message_end = serde_json::json!({"type":"message_end", "message":message}).to_string();
    let turn_end = serde_json::json!({"type":"turn_end", "message":message}).to_string();
    let agent_end = serde_json::json!({"type":"agent_end", "messages":[message]}).to_string();
    let (rig, recorder) = run_scripted(
        "pi",
        &[&message_end, &turn_end, &message_end, &agent_end],
        0,
        TaskStatus::Done,
    )
    .await;
    let (run_id, usage) = recorder.only();
    assert_eq!(counters(&usage), [Some(3), Some(2), None, Some(0), None]);
    assert_eq!(usage.model.as_deref(), Some("synthetic-native-model"));
    assert_eq!(
        rig.runs.peek(&run_id).unwrap().tokens,
        Some(TokenUsage {
            input: 3,
            output: 2,
            reasoning: 0,
            cache_read: 0,
            cache_write: 0,
            total: 5
        })
    );
}

#[tokio::test]
async fn pi_passive_usage_still_supplies_only_the_legacy_terminal_fallback() {
    let (rig, recorder) = run_scripted(
        "pi",
        &[
            r#"{"type":"turn_start","usage":{"input":3,"output":2}}"#,
            r#"{"type":"agent_end","messages":[]}"#,
        ],
        0,
        TaskStatus::Done,
    )
    .await;
    let (run_id, usage) = recorder.only();
    assert_eq!(
        counters(&usage),
        [None; 5],
        "legacy fallback cannot establish presence"
    );
    assert_eq!(
        rig.runs.peek(&run_id).unwrap().tokens,
        Some(TokenUsage {
            input: 3,
            output: 2,
            reasoning: 0,
            cache_read: 0,
            cache_write: 0,
            total: 5
        })
    );
    let events = rig.runs.peek_events(&run_id);
    assert_eq!(events.len(), 1, "passive usage emits no output event");
    assert_eq!(events[0].event_type, orch_domain::RunEventType::Done);
}

// ── Codex lifecycle starts at the collector (#123) ────────────────────────
//
// A `thread.started` or `turn.started` record may carry usage or a model that
// `RunUsage` reads. Whatever carries it must leave everything a run showed
// before unchanged: the one provider diagnostic, the first legacy token
// report, the stored output and the retry text built from it, the terminal
// outcome and the stall deadline. Each case below runs the same stream through
// the real Codex parser and the real collector twice, with and without the
// start, and compares the two.

/// A provider failure that reports input 3. The legacy extractor takes tokens
/// from the first such report.
const FAILURE_3: &str = r#"{"type":"turn.failed","error":{"message":"synthetic provider failure"},"usage":{"input_tokens":3,"output_tokens":1}}"#;
/// A start that reports input 8.
const START_8: &str = r#"{"type":"turn.started","usage":{"input_tokens":8,"output_tokens":4}}"#;
/// A start that only names a model.
const START_MODEL: &str =
    r#"{"type":"thread.started","thread_id":"synthetic-thread","model":"synthetic-start-model"}"#;

fn legacy_3() -> TokenUsage {
    TokenUsage {
        input: 3,
        output: 1,
        reasoning: 0,
        cache_read: 0,
        cache_write: 0,
        total: 4,
    }
}

/// What a finished scripted run left behind, as a user or the next attempt
/// could see it. Timestamps and the run id are removed; nothing else is.
struct Settled {
    task_and_run: serde_json::Value,
    stored: Vec<(RunEventType, serde_json::Value)>,
    diagnostics_published: usize,
    usage: RunUsage,
    retry_text: Option<(String, String)>,
}

fn without_clock_fields(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for key in [
                "started_at",
                "finished_at",
                "updated_at",
                "created_at",
                "timestamp",
            ] {
                map.remove(key);
            }
            map.values_mut().for_each(without_clock_fields);
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(without_clock_fields),
        _ => {}
    }
}

/// The retry text the next attempt would be given, read through the public
/// run service over the rig's own store.
async fn retry_text_of(rig: &Rig) -> Option<(String, String)> {
    let service = RunService::new(
        Arc::clone(&rig.runs) as Arc<dyn RunStore>,
        Arc::new(EventBus::new()),
        Arc::new(FixedClock::new()),
        Arc::new(SeqIdGenerator::new()),
    );
    service
        .get_last_failed_run_context("tsk_usage")
        .await
        .expect("retry context")
        .map(|context| (context.error, context.output))
}

async fn settle_codex(lines: &[&str], code: i32, status: TaskStatus) -> Settled {
    let (rig, recorder) = run_scripted("codex", lines, code, status).await;
    let (run_id, usage) = recorder.only();
    let mut task_and_run = serde_json::json!({
        "task": rig.tasks.peek("tsk_usage"),
        "run": rig.runs.peek(&run_id),
    });
    without_clock_fields(&mut task_and_run);
    task_and_run["run"]["id"] = serde_json::Value::Null;
    Settled {
        task_and_run,
        stored: rig
            .runs
            .peek_events(&run_id)
            .into_iter()
            .map(|event| (event.event_type, event.data))
            .collect(),
        diagnostics_published: rig
            .events()
            .iter()
            .filter(|event| matches!(event, OrchestratorEvent::AgentError { .. }))
            .count(),
        usage,
        retry_text: retry_text_of(&rig).await,
    }
}

/// A failed run over `lines` with and without a start spliced in after the
/// first `at` lines.
async fn failed_with_and_without(start: &str, at: usize, lines: &[&str]) -> (Settled, Settled) {
    let mut with = lines.to_vec();
    with.insert(at, start);
    (
        settle_codex(&with, 1, TaskStatus::Failed).await,
        settle_codex(lines, 1, TaskStatus::Failed).await,
    )
}

fn stored_diagnostics(settled: &Settled) -> usize {
    settled
        .stored
        .iter()
        .filter(|(kind, _)| *kind == RunEventType::Error)
        .count()
}

// Accounting: what the observer must see.

#[tokio::test]
async fn failure_3_then_start_8_then_the_same_failure_leaves_the_restored_counts() {
    let run = settle_codex(&[FAILURE_3, START_8, FAILURE_3], 1, TaskStatus::Failed).await;
    assert_eq!(
        counters(&run.usage),
        [Some(3), Some(1), None, None, None],
        "the last report, a repeat of the first, is the final one"
    );
}

#[tokio::test]
async fn a_stream_cut_off_after_a_start_reports_the_counts_of_that_start() {
    let run = settle_codex(&[FAILURE_3, START_8], 1, TaskStatus::Failed).await;
    assert_eq!(counters(&run.usage), [Some(8), Some(4), None, None, None]);
}

#[tokio::test]
async fn a_model_named_only_by_a_start_replaces_the_requested_model_in_usage() {
    let run = settle_codex(&[START_MODEL, FAILURE_3], 1, TaskStatus::Failed).await;
    assert_eq!(run.usage.model.as_deref(), Some("synthetic-start-model"));
}

// One diagnostic: the provider failure is reported once, with or without the
// start between its two copies.

#[tokio::test]
async fn failure_3_start_8_failure_3_publishes_one_diagnostic_as_without_the_start() {
    let (with, without) = failed_with_and_without(START_8, 1, &[FAILURE_3, FAILURE_3]).await;
    assert_eq!(
        [with.diagnostics_published, without.diagnostics_published],
        [1, 1]
    );
}

#[tokio::test]
async fn failure_3_start_8_failure_3_stores_one_diagnostic_as_without_the_start() {
    let (with, without) = failed_with_and_without(START_8, 1, &[FAILURE_3, FAILURE_3]).await;
    assert_eq!(
        [stored_diagnostics(&with), stored_diagnostics(&without)],
        [1, 1]
    );
}

#[tokio::test]
async fn the_first_legacy_token_report_is_unchanged_by_a_start_before_the_repeat() {
    let (with, without) = failed_with_and_without(START_8, 1, &[FAILURE_3, FAILURE_3]).await;
    let tokens = |settled: &Settled| settled.task_and_run["run"]["tokens"].clone();
    assert_eq!(
        [tokens(&with), tokens(&without)],
        [serde_json::json!(legacy_3()), serde_json::json!(legacy_3())]
    );
}

// Everything a run stored and finished with.

#[tokio::test]
async fn stored_run_events_are_identical_with_and_without_a_start() {
    let (with, without) = failed_with_and_without(START_8, 1, &[FAILURE_3, FAILURE_3]).await;
    assert_eq!(with.stored, without.stored);
}

/// Every event the collector offers the tap, in order. The tap carries no
/// sequence number of its own, so its order is the call order.
#[derive(Default)]
struct TapLog(Mutex<Vec<(String, orch_core::adapter::AgentEvent)>>);

impl orch_core::remote::RunEventTap for TapLog {
    fn record(&self, task_id: &str, _run_id: &str, event: &orch_core::adapter::AgentEvent) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((task_id.to_owned(), event.clone()));
    }
}

async fn tapped(lines: &[&str]) -> Vec<(String, orch_core::adapter::AgentEvent)> {
    let tap = Arc::new(TapLog::default());
    let (_rig, _recorder) =
        run_scripted_tapped("codex", lines, 1, TaskStatus::Failed, Some(tap.clone())).await;
    tap.0.lock().unwrap_or_else(|p| p.into_inner()).clone()
}

#[tokio::test]
async fn the_event_tap_sees_the_same_sequence_with_and_without_a_start() {
    // TV-10: a start is not an event, so the tap's records, their order and
    // everything in them are those of the stream without it. Timestamps come
    // from the adapter's clock, so they are compared by shape.
    fn shape(
        seen: Vec<(String, orch_core::adapter::AgentEvent)>,
    ) -> Vec<(
        String,
        orch_core::adapter::AgentEventKind,
        serde_json::Value,
    )> {
        seen.into_iter()
            .map(|(task, event)| (task, event.kind, event.data))
            .collect()
    }
    let without = shape(tapped(&[FAILURE_3, FAILURE_3]).await);
    let with = shape(tapped(&[FAILURE_3, START_8, FAILURE_3]).await);
    assert_eq!(without.len(), 1, "one diagnostic for the repeated failure");
    assert_eq!(with, without);
    let model_only = shape(tapped(&[START_MODEL, FAILURE_3, FAILURE_3]).await);
    assert_eq!(model_only, without);
}

#[tokio::test]
async fn a_model_only_start_stores_no_run_event() {
    let (with, without) = failed_with_and_without(START_MODEL, 0, &[FAILURE_3, FAILURE_3]).await;
    assert_eq!(with.stored, without.stored);
}

#[tokio::test]
async fn the_task_and_run_records_are_identical_with_and_without_a_start() {
    let (with, without) = failed_with_and_without(START_8, 1, &[FAILURE_3, FAILURE_3]).await;
    assert_eq!(with.task_and_run, without.task_and_run);
}

#[tokio::test]
async fn a_stream_cut_off_after_a_start_ends_as_the_stream_without_it_does() {
    let (with, without) = failed_with_and_without(START_8, 1, &[FAILURE_3]).await;
    assert_eq!(with.task_and_run, without.task_and_run);
}

#[tokio::test]
async fn a_start_after_a_message_leaves_a_successful_run_as_it_was() {
    let message = r#"{"type":"item.completed","item":{"id":"i0","type":"agent_message","text":"synthetic answer"}}"#;
    let with = settle_codex(&[message, START_8], 0, TaskStatus::Done).await;
    let without = settle_codex(&[message], 0, TaskStatus::Done).await;
    assert_eq!(with.task_and_run, without.task_and_run);
}

// Retry text: the next attempt reads the last 50 stored output and error
// events of a failed run.

#[tokio::test]
async fn retry_text_is_identical_with_and_without_a_start() {
    let (with, without) = failed_with_and_without(START_8, 1, &[FAILURE_3, FAILURE_3]).await;
    assert_eq!(with.retry_text, without.retry_text);
}

#[tokio::test]
async fn a_start_model_never_reaches_the_retry_text() {
    let run = settle_codex(&[START_MODEL, FAILURE_3], 1, TaskStatus::Failed).await;
    let (_, output) = run.retry_text.expect("a failed run has retry text");
    assert!(
        !output.contains("synthetic-start-model"),
        "the retry prompt would carry a metadata value: {output}"
    );
}

const FIRST_DIAGNOSTIC: &str = r#"{"type":"error","message":"synthetic first diagnostic"}"#;

/// The first diagnostic, `fill` messages, then a final failure: with 48
/// messages the stored run is exactly the 50 events a retry reads.
fn window_stream(fill: usize) -> Vec<String> {
    let mut lines = vec![FIRST_DIAGNOSTIC.to_owned()];
    lines.extend((0..fill).map(|n| {
        format!(
            r#"{{"type":"item.completed","item":{{"id":"i{n}","type":"agent_message","text":"synthetic message {n}"}}}}"#
        )
    }));
    lines
        .push(r#"{"type":"turn.failed","error":{"message":"synthetic final failure"}}"#.to_owned());
    lines
}

#[tokio::test]
async fn a_full_retry_window_still_holds_the_first_diagnostic_without_a_start() {
    // The control for the next test: the window really is full and its
    // oldest event is the diagnostic the start would push out.
    let lines = window_stream(48);
    let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
    let run = settle_codex(&refs, 1, TaskStatus::Failed).await;
    assert_eq!(run.stored.len(), 50);
    let (_, output) = run.retry_text.expect("retry text");
    assert!(output.contains("synthetic first diagnostic"), "{output}");
}

#[tokio::test]
async fn a_start_does_not_push_the_oldest_event_out_of_a_full_retry_window() {
    let lines = window_stream(48);
    let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
    let (with, without) = failed_with_and_without(START_8, 1, &refs).await;
    assert_eq!(with.retry_text, without.retry_text);
}

// The stall deadline. The adapter's clock is the test's: each event carries
// the time the test chose, and the orchestrator's own clock is fixed at
// `FIXED_NOW_MS`, so the age of the last event is exact and nothing sleeps.

const STALL_MS: i64 = 60_000;
const QUIET_MESSAGE: &str = r#"{"type":"item.completed","item":{"id":"q0","type":"agent_message","text":"synthetic progress"}}"#;
/// Silent in every parser and, unlike a blank line, it still reads the clock.
const SILENT: &str = r#"{"type":"item.started","item":{"id":"s0","type":"agent_message"}}"#;

/// A clock the test sets, which also counts how often the parser reads it:
/// the adapter reads it exactly once for each JSON line it parses.
struct ParserClock {
    now_ms: AtomicI64,
    reads: AtomicUsize,
}

impl Clock for ParserClock {
    fn now_ms(&self) -> i64 {
        self.now_ms.load(Ordering::SeqCst)
    }

    fn now_iso(&self) -> String {
        let at = self.now_ms();
        self.reads.fetch_add(1, Ordering::SeqCst);
        iso_from_epoch_ms(at)
    }
}

/// How many stalls one tick finds when a message arrives past the deadline,
/// then `after` arrives just before the tick. The parser has consumed every
/// line, and the collector every event, before the tick runs: the silent
/// line at the end is parsed only after the collector asked for it.
async fn stalls_found_after(after: &[&str]) -> usize {
    let clock = Arc::new(ParserClock {
        now_ms: AtomicI64::new(FIXED_NOW_MS - STALL_MS - 30_000),
        reads: AtomicUsize::new(0),
    });
    let processes = ScriptedProcessManager::new(4721);
    let adapter = CodexAdapter::new(Arc::clone(&processes) as Arc<dyn ProcessManager>)
        .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    let mut stalling = agent("codex", None);
    stalling.config.stall_timeout_ms = Some(STALL_MS as u64);
    let rig = Rig::new(
        vec![task()],
        vec![stalling],
        Arc::new(adapter),
        Arc::clone(&processes),
    );
    rig.orchestrator.daemon_tick(true).await.unwrap();

    rig.processes.write_line(QUIET_MESSAGE).await;
    rig.wait_for("the old message is stored", |rig| {
        rig.runs
            .snapshot()
            .first()
            .is_some_and(|run| rig.runs.peek_events(&run.id).len() == 1)
    })
    .await;

    clock.now_ms.store(FIXED_NOW_MS - 1_000, Ordering::SeqCst);
    let before = clock.reads.load(Ordering::SeqCst);
    for line in after {
        rig.processes.write_line(line).await;
    }
    rig.processes.write_line(SILENT).await;
    let parsed = after.len() + 1;
    rig.wait_for("every line is parsed", |_| {
        clock.reads.load(Ordering::SeqCst) >= before + parsed
    })
    .await;
    assert_eq!(
        clock.reads.load(Ordering::SeqCst),
        before + parsed,
        "the parser reads its clock once per JSON line"
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();
    rig.events()
        .iter()
        .filter(|event| matches!(event, OrchestratorEvent::OrchestratorStallDetected { .. }))
        .count()
}

#[tokio::test]
async fn a_run_silent_past_the_deadline_is_stalled_in_this_harness() {
    assert_eq!(stalls_found_after(&[]).await, 1);
}

#[tokio::test]
async fn a_message_just_before_the_tick_keeps_the_run_alive_in_this_harness() {
    assert_eq!(stalls_found_after(&[QUIET_MESSAGE]).await, 0);
}

#[tokio::test]
async fn a_start_just_before_the_tick_does_not_keep_a_silent_run_from_stalling() {
    // Without the start the run is stalled (the two controls above). A start
    // the parser used to drop must not change that.
    assert_eq!(stalls_found_after(&[START_8]).await, 1);
}

#[tokio::test]
async fn a_model_only_start_just_before_the_tick_does_not_keep_a_silent_run_from_stalling() {
    assert_eq!(stalls_found_after(&[START_MODEL]).await, 1);
}

// Cancellation after a silent start. The real Codex adapter, the real
// collector and the orchestrator's own `cancel_task` run over a scripted child.
// The parser's clock is the parse barrier: the adapter reads it once for each
// JSON line it parses, so the count says exactly which lines were parsed and
// when, with no sleep and no guess.

/// What one cancelled run left behind.
struct Cancelled {
    rig: Rig,
    recorder: Arc<Recorder>,
    /// JSON lines the adapter parsed over the whole run.
    parsed: usize,
    settled: Settled,
}

/// A Codex run that is cancelled after `before` was written and parsed, with
/// `after` (a report that would replace the counts if anything parsed it)
/// written only once the cancellation is complete.
///
/// `exit_first` is a code the child exits with before the cancellation. The
/// shared scripted manager exits 0 when the canceller kills the child, and the
/// first exit wins, so this is the way to reach a nonzero exit; the adapter
/// weighs the exit against the token when the stream ends, whichever came first.
async fn cancel_after(before: &[&str], exit_first: Option<i32>, after: &str) -> Cancelled {
    let clock = Arc::new(ParserClock {
        now_ms: AtomicI64::new(FIXED_NOW_MS),
        reads: AtomicUsize::new(0),
    });
    let processes = ScriptedProcessManager::new(4731);
    let adapter = CodexAdapter::new(Arc::clone(&processes) as Arc<dyn ProcessManager>)
        .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    let rig = Rig::new(
        // Two attempts, so a failure that leaked out of the cancellation
        // would show as a retry instead of ending the task.
        vec![Task {
            max_attempts: 2,
            ..task()
        }],
        vec![agent("codex", None)],
        Arc::new(adapter),
        Arc::clone(&processes),
    );
    let recorder = Arc::new(Recorder::default());
    rig.orchestrator.set_run_usage_observer(recorder.clone());
    rig.orchestrator.daemon_tick(true).await.unwrap();
    assert_eq!(clock.reads.load(Ordering::SeqCst), 0, "nothing parsed yet");

    for line in before {
        rig.processes.write_line(line).await;
    }
    rig.wait_for("every line before the cancellation is parsed", |_| {
        clock.reads.load(Ordering::SeqCst) >= before.len()
    })
    .await;
    assert_eq!(
        clock.reads.load(Ordering::SeqCst),
        before.len(),
        "the parser reads its clock once per JSON line"
    );

    if let Some(code) = exit_first {
        rig.processes.exit(code);
    }
    rig.orchestrator.cancel_task("tsk_usage").await.unwrap();
    // The child is dead, so its stderr is closed. Its stdout still holds the
    // line it wrote before dying: the token is cancelled and that is the next
    // line the adapter reads, the one it must not parse.
    rig.processes.close_stderr();
    rig.processes.write_line(after).await;
    rig.processes.close_stdout();
    rig.wait_for("the collector publishes its usage", |_| {
        !recorder
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty()
    })
    .await;

    let (run_id, usage) = recorder.only();
    let mut task_and_run = serde_json::json!({
        "task": rig.tasks.peek("tsk_usage"),
        "run": rig.runs.peek(&run_id),
    });
    without_clock_fields(&mut task_and_run);
    task_and_run["run"]["id"] = serde_json::Value::Null;
    let settled = Settled {
        task_and_run,
        stored: rig
            .runs
            .peek_events(&run_id)
            .into_iter()
            .map(|event| (event.event_type, event.data))
            .collect(),
        diagnostics_published: rig
            .events()
            .iter()
            .filter(|event| matches!(event, OrchestratorEvent::AgentError { .. }))
            .count(),
        usage,
        retry_text: retry_text_of(&rig).await,
    };
    Cancelled {
        parsed: clock.reads.load(Ordering::SeqCst),
        rig,
        recorder,
        settled,
    }
}

#[tokio::test]
async fn a_cancel_after_a_silent_start_publishes_the_counts_of_that_start() {
    let run = cancel_after(&[START_8], None, FAILURE_3).await;
    assert_eq!(
        counters(&run.settled.usage),
        [Some(8), Some(4), None, None, None],
        "the start was consumed before the cancellation, the report after it was not"
    );
}

#[tokio::test]
async fn a_cancel_after_a_silent_start_publishes_the_counts_of_that_start_when_the_child_exits_nonzero()
 {
    let run = cancel_after(&[START_8], Some(1), FAILURE_3).await;
    assert_eq!(
        counters(&run.settled.usage),
        [Some(8), Some(4), None, None, None]
    );
}

#[tokio::test]
async fn a_cancel_after_two_silent_starts_publishes_their_coalesced_prefix() {
    let run = cancel_after(&[START_MODEL, START_8], Some(1), FAILURE_3).await;
    assert_eq!(
        (counters(&run.settled.usage), run.settled.usage.model),
        (
            [Some(8), Some(4), None, None, None],
            Some("synthetic-start-model".to_owned())
        )
    );
}

#[tokio::test]
async fn a_report_written_after_the_cancellation_is_never_parsed() {
    let run = cancel_after(&[START_8], Some(1), FAILURE_3).await;
    assert_eq!(run.parsed, 1, "only the start was parsed");
}

#[tokio::test]
async fn a_report_written_after_the_cancellation_stores_and_publishes_no_diagnostic() {
    let run = cancel_after(&[START_8], Some(1), FAILURE_3).await;
    assert_eq!(
        (run.settled.stored.len(), run.settled.diagnostics_published),
        (0, 0)
    );
}

#[tokio::test]
async fn a_cancelled_run_ends_cancelled_without_an_error_when_the_child_exits_nonzero() {
    let run = cancel_after(&[START_8], Some(1), FAILURE_3).await;
    let stored = run.rig.runs.snapshot();
    assert_eq!(
        (
            run.rig.task("tsk_usage").status,
            stored.len(),
            stored[0].status,
            stored[0].error.clone(),
            run.rig.agent("agt_usage").last_error,
        ),
        (TaskStatus::Cancelled, 1, RunStatus::Cancelled, None, None)
    );
}

#[tokio::test]
async fn a_cancelled_run_starts_no_second_attempt() {
    let run = cancel_after(&[START_8], Some(1), FAILURE_3).await;
    run.rig.orchestrator.daemon_tick(true).await.unwrap();
    assert_eq!(
        (
            run.rig.processes.spawns().len(),
            run.rig.task("tsk_usage").status
        ),
        (1, TaskStatus::Cancelled)
    );
}

#[tokio::test]
async fn the_cancelled_outcome_is_the_same_with_and_without_the_start() {
    for exit_first in [None, Some(1)] {
        let with = cancel_after(&[START_8], exit_first, FAILURE_3).await;
        let without = cancel_after(&[], exit_first, FAILURE_3).await;
        assert_eq!(
            (
                &with.settled.task_and_run,
                &with.settled.stored,
                with.settled.diagnostics_published,
                &with.settled.retry_text,
            ),
            (
                &without.settled.task_and_run,
                &without.settled.stored,
                without.settled.diagnostics_published,
                &without.settled.retry_text,
            ),
            "exit before the cancellation: {exit_first:?}"
        );
    }
}

#[tokio::test]
async fn a_cancelled_run_without_a_start_publishes_no_counts() {
    let run = cancel_after(&[], Some(1), FAILURE_3).await;
    assert_eq!(
        counters(&run.settled.usage),
        [None; 5],
        "the report after the cancellation is not the run's usage"
    );
}

#[tokio::test]
async fn a_cancelled_run_publishes_its_usage_exactly_once() {
    let run = cancel_after(&[START_8], Some(1), FAILURE_3).await;
    // A further tick and the settled records must not publish again.
    run.rig.orchestrator.daemon_tick(true).await.unwrap();
    let published = run
        .recorder
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .len();
    assert_eq!(published, 1);
}

// The same cancellation one level down, at the adapter's own stream. The
// collector treats a cancelled task's late failure as a no-op, so the
// collector-level records above cannot tell an adapter that suppresses the
// nonzero exit of a cancelled run from one that does not. The stream can.

/// Every item the real Codex adapter yields for a run whose child wrote
/// `before`, exited with `code`, and, when `cancelled`, was cancelled before it
/// wrote `after`. Also returns how many lines the adapter parsed.
async fn codex_stream_items(
    before: &[&str],
    code: i32,
    cancelled: bool,
    after: Option<&str>,
) -> (
    Vec<Result<orch_core::adapter::AgentEvent, orch_core::adapter::AdapterError>>,
    usize,
) {
    use futures::{FutureExt, StreamExt};

    let clock = Arc::new(ParserClock {
        now_ms: AtomicI64::new(FIXED_NOW_MS),
        reads: AtomicUsize::new(0),
    });
    let processes = ScriptedProcessManager::new(4761);
    let adapter = CodexAdapter::new(Arc::clone(&processes) as Arc<dyn ProcessManager>)
        .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = adapter
        .execute_observing(
            orch_core::adapter::ExecuteParams {
                prompt: "synthetic prompt".to_owned(),
                system_prompt: None,
                workspace: std::env::temp_dir(),
                env: std::collections::BTreeMap::new(),
                inherit_env: Default::default(),
                config: agent("codex", None).config,
                cancel: cancel.clone(),
            },
            orch_core::usage::UsageFeed::new("codex"),
        )
        .expect("the scripted child spawns");
    let mut events = handle.events;

    for line in before {
        processes.write_line(line).await;
    }
    // The adapter parses a line only as the stream is polled. Poll it, and
    // nothing else, until the clock says every line before the exit is parsed:
    // a silent start yields no item, so each poll stays pending.
    let mut items = Vec::new();
    for _ in 0..1000 {
        if clock.reads.load(Ordering::SeqCst) >= before.len() {
            break;
        }
        assert!(
            events.next().now_or_never().is_none(),
            "a silent start yields no item"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(
        clock.reads.load(Ordering::SeqCst),
        before.len(),
        "the parser reads its clock once per JSON line"
    );
    processes.exit(code);
    if cancelled {
        cancel.cancel();
    }
    processes.close_stderr();
    if let Some(after) = after {
        processes.write_line(after).await;
    }
    processes.close_stdout();
    while let Some(item) = events.next().await {
        items.push(item);
    }
    (items, clock.reads.load(Ordering::SeqCst))
}

#[tokio::test]
async fn a_cancelled_codex_stream_ends_without_an_item_when_the_child_exited_nonzero() {
    let (items, _) = codex_stream_items(&[START_8], 1, true, Some(FAILURE_3)).await;
    assert!(
        items.is_empty(),
        "no event and no exit error for a cancelled run: {items:?}"
    );
}

#[tokio::test]
async fn a_cancelled_codex_stream_parses_nothing_after_the_cancellation() {
    let (_, parsed) = codex_stream_items(&[START_8], 1, true, Some(FAILURE_3)).await;
    assert_eq!(parsed, 1, "the start only");
}

#[tokio::test]
async fn an_uncancelled_codex_stream_reports_the_nonzero_exit_after_a_silent_start() {
    // The control for the two tests above: without the cancellation the same
    // child ends the stream with its exit error, so their empty stream is the
    // cancellation's doing.
    let (items, parsed) = codex_stream_items(&[START_8], 1, false, None).await;
    let errors: Vec<String> = items
        .iter()
        .filter_map(|item| item.as_ref().err().map(ToString::to_string))
        .collect();
    assert_eq!(
        (items.len(), parsed, errors.first().map(String::as_str)),
        (1, 1, Some("Codex process exited with code 1"))
    );
}

#[tokio::test]
async fn an_uncancelled_codex_stream_parses_the_report_written_after_the_start() {
    // The control for the parse count: the line the cancelled run left
    // unparsed is read when nothing cancelled the run.
    let (_, parsed) = codex_stream_items(&[START_8], 1, false, Some(FAILURE_3)).await;
    assert_eq!(parsed, 2);
}
