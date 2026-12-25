//! Real adapter, real `AdapterRegistry`, real `Orchestrator`, real state
//! machine and real run-event path, with scripted child processes. A fake
//! adapter injects a stream failure for the collector fallback case. Success
//! cases drive one task the whole way — `todo → in_progress → review → done`
//! (auto-approve, because the shared agent factory sets
//! `approval_policy: auto`) — and asserts on the argv, the parsed event
//! sequence, the run record and the agent's stats.

mod common;

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use common::{Rig, ScriptedProcessManager, adapter_fixture};
use orch_core::adapter::AdapterError;
use orch_core::process::{
    ChildReader, ExitOutcome, ExitSignal, GroupSignal, ProcessManager, Signal, SpawnOptions,
    SpawnedChild,
};
use orch_core::test_support::{FakeAdapter, done_event, error_event, make_agent, make_task};
use orch_domain::{
    AdapterErrorKind, Agent, AgentStatus, OrchestratorEvent, RunEventType, RunStatus, Task,
    TaskStatus, TokenUsage, default_config,
};
use orch_infra::adapters::{AntigravityAdapter, ClaudeAdapter, GrokAdapter, PiAdapter};
use tokio::io::{AsyncRead, ReadBuf};

fn agent(id: &str, name: &str, adapter: &str) -> Agent {
    Agent {
        id: id.into(),
        name: name.into(),
        adapter: adapter.into(),
        status: AgentStatus::Idle,
        ..make_agent()
    }
}

fn task(id: &str, title: &str) -> Task {
    Task {
        id: id.into(),
        title: title.into(),
        status: TaskStatus::Todo,
        ..make_task()
    }
}

fn run_event_types(rig: &Rig, run_id: &str) -> Vec<RunEventType> {
    rig.runs
        .peek_events(run_id)
        .into_iter()
        .map(|event| event.event_type)
        .collect()
}

fn only_run(rig: &Rig) -> orch_domain::Run {
    let runs = rig.runs.snapshot();
    assert_eq!(runs.len(), 1, "expected exactly one run");
    runs.into_iter().next().expect("a run")
}

// ── Claude ───────────────────────────────────────────────────────────────

const CLAUDE_TASK: &str = "tsk_claude";
const CLAUDE_DEPENDENT: &str = "tsk_claude_dependent";
const CLAUDE_RETRY_DELAY_MS: u64 = 1_234;
/// Appears only in provider free text and extra result fields, never in an
/// allowlisted marker, so it must stay out of every live sink.
const CLAUDE_CANARY: &str = "CANARY-8c41e7";
const CLAUDE_FAILURE: &str = "Claude reported a failed result \
    (terminal_reason: max_turns) (subtype: error_max_turns)";

async fn claude_rig(max_attempts: u32, retry_delay_ms: u64, prompt_root: &std::path::Path) -> Rig {
    claude_rig_over(max_attempts, retry_delay_ms, prompt_root, false).await
}

/// `claude_rig`, optionally over a child whose stdout fails with a read error
/// where it would have ended.
async fn claude_rig_over(
    max_attempts: u32,
    retry_delay_ms: u64,
    prompt_root: &std::path::Path,
    stdout_read_fails: bool,
) -> Rig {
    claude_rig_with(max_attempts, retry_delay_ms, prompt_root, |processes| {
        if stdout_read_fails {
            Arc::new(EioAtEof(processes.clone()))
        } else {
            processes.clone()
        }
    })
    .await
}

/// `claude_rig` over the child process manager `spawner` makes from the shared
/// scripted one.
async fn claude_rig_with(
    max_attempts: u32,
    retry_delay_ms: u64,
    prompt_root: &std::path::Path,
    spawner: impl FnOnce(&Arc<ScriptedProcessManager>) -> Arc<dyn ProcessManager>,
) -> Rig {
    let processes = ScriptedProcessManager::new(12345);
    let spawner = spawner(&processes);
    let mut config = default_config();
    config.scheduling.poll_interval_ms = 100_000;
    config.scheduling.retry_base_delay_ms = retry_delay_ms;
    let rig = Rig::with_config(
        vec![
            Task {
                max_attempts,
                ..task(CLAUDE_TASK, "Run Claude")
            },
            Task {
                depends_on: vec![CLAUDE_TASK.into()],
                ..task(CLAUDE_DEPENDENT, "Use the prerequisite result")
            },
        ],
        vec![agent("agt_claude", "claude-engineer", "claude")],
        Arc::new(
            // Claude creates this child with mode 0700. The existing temp
            // root's mode depends on the caller's umask.
            ClaudeAdapter::new(spawner)
                .with_system_prompt_directory(Some(prompt_root.join("prompts"))),
        ),
        processes,
        config,
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();
    assert_eq!(rig.task(CLAUDE_TASK).status, TaskStatus::InProgress);
    assert_eq!(rig.task(CLAUDE_DEPENDENT).status, TaskStatus::Todo);
    assert_eq!(rig.processes.spawns().len(), 1);
    rig
}

/// The scripted child, except that its stdout ends with EIO instead of EOF:
/// the failure of a pipe, not of the provider.
struct EioAtEof(Arc<ScriptedProcessManager>);

#[async_trait]
impl ProcessManager for EioAtEof {
    fn is_alive(&self, pid: u32) -> bool {
        self.0.is_alive(pid)
    }

    fn kill(&self, pid: u32, signal: Signal) {
        self.0.kill(pid, signal);
    }

    async fn kill_with_grace(&self, pid: u32, grace: Duration) {
        self.0.kill_with_grace(pid, grace).await;
    }

    fn spawn(
        &self,
        command: &str,
        args: &[String],
        opts: SpawnOptions,
    ) -> orch_core::error::Result<SpawnedChild> {
        let mut child = self.0.spawn(command, args, opts)?;
        child.stdout = child
            .stdout
            .take()
            .map(|inner| Box::new(EioReader { inner }) as ChildReader);
        Ok(child)
    }
}

struct EioReader {
    inner: ChildReader,
}

impl AsyncRead for EioReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            // EOF becomes EIO (errno 5), as on a failing device.
            Poll::Ready(Ok(())) if buf.filled().len() == before => {
                Poll::Ready(Err(io::Error::from_raw_os_error(5)))
            }
            other => other,
        }
    }
}

/// How the owner of a scripted child answers a request to signal it.
#[derive(Clone, Copy, Debug)]
enum Owner {
    /// SIGTERM is delivered and ends the child, as a child that obeys it does.
    Obeys,
    /// The request is held unanswered until the child ends some other way,
    /// as an owner whose answer is slow.
    Holds,
}

/// The scripted child, except that its exit is reaped by an owner, as the
/// system manager's is, which serves each request to signal the child and
/// records it. The shared fake gives its children no owner, so nothing could
/// be signalled through it. Whoever signals by pid still reaches the shared
/// fake's `kill_with_grace` record, which must stay empty for the run's own
/// stop.
struct OwnedChildren {
    inner: Arc<ScriptedProcessManager>,
    owner: Owner,
    requests: Arc<std::sync::Mutex<Vec<Signal>>>,
}

impl OwnedChildren {
    fn new(inner: &Arc<ScriptedProcessManager>, owner: Owner) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            owner,
            requests: Arc::default(),
        })
    }

    /// The signals the owner was asked to deliver, in order.
    fn requests(&self) -> Vec<Signal> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

#[async_trait]
impl ProcessManager for OwnedChildren {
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
    ) -> orch_core::error::Result<SpawnedChild> {
        let mut child = self.inner.spawn(command, args, opts)?;
        let (mut owner, exit) = ExitSignal::owned_channel();
        let scripted_exit = std::mem::replace(&mut child.exit, exit);
        let (mode, requests, inner) = (self.owner, self.requests.clone(), self.inner.clone());
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                tokio::select! {
                    biased;
                    // The scripted child ends (or the canceller ends it): the
                    // owner reaps it, so a request still held is dropped
                    // unserved and the published exit answers it.
                    outcome = scripted_exit.wait() => {
                        owner.notify(outcome);
                        return;
                    }
                    request = owner.next_request() => match request {
                        Some(request) => {
                            requests
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .push(request.signal());
                            match mode {
                                Owner::Obeys => {
                                    request.answer(GroupSignal::Delivered);
                                    let outcome = ExitOutcome { code: None, signal: Some(15) };
                                    inner.exit_with(outcome);
                                    owner.notify(outcome);
                                    return;
                                }
                                Owner::Holds => held.push(request),
                            }
                        }
                        None => {
                            owner.notify(scripted_exit.wait().await);
                            return;
                        }
                    },
                }
            }
        });
        Ok(child)
    }
}

/// `claude_rig` over children that have an owner, which the test can read.
async fn claude_rig_owned(
    max_attempts: u32,
    retry_delay_ms: u64,
    prompt_root: &std::path::Path,
    owner: Owner,
) -> (Rig, Arc<OwnedChildren>) {
    let slot = std::sync::Mutex::new(None);
    let rig = claude_rig_with(max_attempts, retry_delay_ms, prompt_root, |processes| {
        let owned = OwnedChildren::new(processes, owner);
        *slot.lock().unwrap() = Some(owned.clone());
        owned
    })
    .await;
    let owned = slot.into_inner().unwrap().expect("the spawner ran");
    (rig, owned)
}

async fn finish_claude(rig: &Rig, result: &serde_json::Value, exit_code: i32) {
    rig.processes.write_line(&result.to_string()).await;
    rig.processes.close_stdout();
    rig.processes.close_stderr();
    rig.processes.exit(exit_code);
}

fn claude_turn_limit_result() -> serde_json::Value {
    serde_json::json!({
        "type": "result",
        "subtype": "error_max_turns",
        "is_error": true,
        "terminal_reason": "max_turns",
        "stop_reason": "tool_use",
        "result": format!("{CLAUDE_CANARY}-result"),
        "errors": [format!("{CLAUDE_CANARY}-errors")],
        "session_id": format!("{CLAUDE_CANARY}-session"),
        "provider_extra": {"secret": format!("{CLAUDE_CANARY}-extra")},
        "usage": {"input_tokens": 11, "output_tokens": 7, "cache_read_input_tokens": 3}
    })
}

/// Everything a live consumer could read: the bus events, the task rows and
/// the run row. The stored run events are deliberately not in it.
fn live_surface(rig: &Rig) -> String {
    format!(
        "{:?}\n{:?}\n{:?}\n{:?}",
        rig.events(),
        rig.task(CLAUDE_TASK),
        rig.task(CLAUDE_DEPENDENT),
        rig.runs.snapshot(),
    )
}

fn assert_single_line_bounded(text: &str) {
    assert!(text.len() < 160, "{text}");
    assert!(!text.chars().any(char::is_control), "{text:?}");
}

async fn check_claude_turn_limit(exit_code: i32, max_attempts: u32) {
    check_claude_turn_limit_of_size(exit_code, max_attempts, 0).await;
}

/// `padding` extra bytes ride in the result frame, so the whole line is
/// larger than the shared reader's old 16 KiB cap.
async fn check_claude_turn_limit_of_size(exit_code: i32, max_attempts: u32, padding: usize) {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(max_attempts, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    let mut result = claude_turn_limit_result();
    if padding > 0 {
        result["padding"] = serde_json::json!("p".repeat(padding));
    }
    finish_claude(&rig, &result, exit_code).await;
    let retrying = max_attempts > 1;
    let expected = if retrying {
        TaskStatus::Retrying
    } else {
        TaskStatus::Failed
    };
    rig.wait_for_status(CLAUDE_TASK, expected).await;
    // Finish holds the state lock through retry enqueue or failure cascade.
    rig.orchestrator.daemon_tick(true).await.unwrap();

    let run = only_run(&rig);
    assert_eq!(run.attempt, 1);
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(run.error.as_deref(), Some(CLAUDE_FAILURE));
    let tokens = run.tokens.expect("persisted provider usage");
    assert_eq!((tokens.input, tokens.output, tokens.cache_read), (11, 7, 3));

    // The raw result is evidence of the run and nothing else: retrievable
    // byte for byte from the run's own events, absent from everything live.
    let events = rig.runs.peek_events(&run.id);
    let [event] = events.as_slice() else {
        panic!("expected one terminal event: {events:?}")
    };
    assert_eq!(event.event_type, RunEventType::Done);
    if padding == 0 {
        let data: serde_json::Value = serde_json::from_str(event.data.as_str().unwrap()).unwrap();
        assert_eq!(data, result);
    } else {
        // The stored copy is bounded like every run event, but it is still
        // the result frame, not raw text.
        let stored = event.data.as_str().unwrap();
        assert!(
            stored.starts_with(r#"{"type":"result","subtype":"error_max_turns""#),
            "the stored event is not the result frame"
        );
    }
    let live = live_surface(&rig);
    assert!(!live.contains(CLAUDE_CANARY), "{live}");
    assert!(live.contains(CLAUDE_FAILURE), "{live}");
    assert_eq!(rig.task(CLAUDE_TASK).status, expected);

    let retries: Vec<_> = rig
        .events()
        .into_iter()
        .filter_map(|event| match event {
            OrchestratorEvent::RunRetry {
                run_id,
                attempt,
                delay_ms,
            } => Some((run_id, attempt, delay_ms)),
            _ => None,
        })
        .collect();
    if retrying {
        assert_eq!(retries, [(run.id, 2, CLAUDE_RETRY_DELAY_MS)]);
        assert_eq!(rig.task(CLAUDE_DEPENDENT).status, TaskStatus::Todo);
        assert!(rig.transitions(CLAUDE_DEPENDENT).is_empty());
    } else {
        assert!(retries.is_empty());
        assert_eq!(rig.task(CLAUDE_DEPENDENT).status, TaskStatus::Failed);
        assert_eq!(rig.transitions(CLAUDE_DEPENDENT), ["todo→failed"]);
        // The cascade reason names the prerequisite's diagnostic, not its payload.
        let cascades: Vec<_> = rig
            .events()
            .into_iter()
            .filter_map(|event| match event {
                OrchestratorEvent::TaskCascadeFailed {
                    task_id,
                    failed_dependency_id,
                    reason,
                } => Some((task_id, failed_dependency_id, reason)),
                _ => None,
            })
            .collect();
        let [(dependent, prerequisite, reason)] = cascades.as_slice() else {
            panic!("expected one cascade: {cascades:?}")
        };
        assert_eq!(
            (dependent.as_str(), prerequisite.as_str()),
            (CLAUDE_DEPENDENT, CLAUDE_TASK)
        );
        assert!(reason.contains(CLAUDE_FAILURE), "{reason}");
        assert_single_line_bounded(reason);
    }
    assert_eq!(rig.processes.spawns().len(), 1);
}

#[tokio::test]
async fn claude_turn_limit_with_zero_exit_obeys_retry_budget() {
    check_claude_turn_limit(0, 2).await;
    check_claude_turn_limit(0, 1).await;
}

#[tokio::test]
async fn claude_turn_limit_with_nonzero_exit_obeys_retry_budget() {
    check_claude_turn_limit(1, 2).await;
    check_claude_turn_limit(1, 1).await;
}

/// A failed result past the old 16 KiB cap, up to the 1 MiB limit, is the same
/// failure: reason, usage, retry budget and blocked dependents are unchanged.
#[tokio::test]
async fn a_large_claude_failed_result_obeys_the_same_retry_budget_at_either_exit_code() {
    for padding in [20_000, 400_000, 1_040_000] {
        for exit_code in [0, 1] {
            check_claude_turn_limit_of_size(exit_code, 2, padding).await;
            check_claude_turn_limit_of_size(exit_code, 1, padding).await;
        }
    }
}

/// How the child ends relative to an oversized frame.
#[derive(Clone, Copy, Debug)]
enum ChildEnd {
    /// Still running when the frame is read: the run must stop it.
    Running,
    /// Already gone with this code, as a child that writes and exits is.
    Exited(i32),
}

const OVERFLOW_FAILURE: &str = "Claude stdout frame exceeded 1048576 bytes; the run was stopped";

/// One byte past the limit, shaped like a success: the frame that used to be
/// cut and released.
fn oversized_frame() -> String {
    let mut frame = serde_json::json!({
        "type": "result", "subtype": "success", "is_error": false,
        "result": "ready", "usage": {"input_tokens": 11, "output_tokens": 7},
        "padding": ""
    })
    .to_string();
    let fill = 1_048_577 - frame.len();
    frame = frame.replacen(
        r#""padding":"""#,
        &format!(r#""padding":"{}""#, "p".repeat(fill)),
        1,
    );
    assert_eq!(frame.len(), 1_048_577);
    frame
}

/// One byte past the limit: the run fails, whatever the exit code, and is
/// retried or cascades like any other failure.
async fn check_claude_overflow(end: ChildEnd, max_attempts: u32, terminated: bool) {
    let prompt_dir = tempfile::tempdir().unwrap();
    let (rig, owned) = claude_rig_owned(
        max_attempts,
        CLAUDE_RETRY_DELAY_MS,
        prompt_dir.path(),
        Owner::Obeys,
    )
    .await;
    let case = format!("{end:?}, {max_attempts} attempts, terminated: {terminated}");
    if let ChildEnd::Exited(code) = end {
        rig.processes.exit(code);
    }
    let frame = oversized_frame();
    if terminated {
        rig.processes.write_line(&frame).await;
    } else {
        rig.processes.write_stdout(&frame).await;
    }

    let expected = if max_attempts > 1 {
        TaskStatus::Retrying
    } else {
        TaskStatus::Failed
    };
    rig.wait_for_status(CLAUDE_TASK, expected).await;
    rig.orchestrator.daemon_tick(true).await.unwrap();

    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Failed, "{case}");
    assert_eq!(run.error.as_deref(), Some(OVERFLOW_FAILURE), "{case}");
    assert_eq!(run.attempt, 1, "{case}");
    // The frame never became an event, and is not echoed anywhere.
    assert!(rig.runs.peek_events(&run.id).is_empty(), "{case}");
    assert!(!live_surface(&rig).contains("pppppppp"), "{case}");
    assert_eq!(rig.task(CLAUDE_TASK).status, expected, "{case}");
    assert_ne!(rig.task(CLAUDE_TASK).status, TaskStatus::Done, "{case}");
    match expected {
        TaskStatus::Retrying => {
            assert_eq!(
                rig.task(CLAUDE_DEPENDENT).status,
                TaskStatus::Todo,
                "{case}"
            );
            assert!(rig.transitions(CLAUDE_DEPENDENT).is_empty(), "{case}");
        }
        _ => {
            assert_eq!(
                rig.task(CLAUDE_DEPENDENT).status,
                TaskStatus::Failed,
                "{case}"
            );
            assert_eq!(rig.transitions(CLAUDE_DEPENDENT), ["todo→failed"], "{case}");
        }
    }
    // Cleanup: a child still running is stopped once, by asking its owner, and
    // one that had already exited is not signalled at all. Neither goes by pid.
    assert!(
        rig.processes.killed_with_grace().is_empty(),
        "{case}: {:?}",
        rig.processes.killed_with_grace()
    );
    match end {
        ChildEnd::Running => assert_eq!(owned.requests(), [Signal::Term], "{case}"),
        ChildEnd::Exited(_) => assert!(owned.requests().is_empty(), "{case}"),
    }
    assert_eq!(rig.processes.spawns().len(), 1, "{case}");
}

#[tokio::test]
async fn a_claude_frame_over_the_limit_fails_the_run_and_stops_the_child() {
    for terminated in [true, false] {
        for max_attempts in [1, 2] {
            check_claude_overflow(ChildEnd::Running, max_attempts, terminated).await;
        }
    }
}

#[tokio::test]
async fn a_claude_frame_over_the_limit_fails_the_run_at_exit_zero_and_one() {
    for code in [0, 1] {
        for terminated in [true, false] {
            for max_attempts in [1, 2] {
                check_claude_overflow(ChildEnd::Exited(code), max_attempts, terminated).await;
            }
        }
    }
}

/// A large successful result still completes the task, with its usage and a
/// bounded summary, and releases the dependent.
#[tokio::test]
async fn a_large_claude_success_keeps_its_summary_and_usage_and_releases_the_dependent() {
    for exit_code in [0, 1] {
        let prompt_dir = tempfile::tempdir().unwrap();
        let rig = claude_rig(2, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
        let summary = format!("{}{}", "ready ", "s".repeat(600_000));
        finish_claude(
            &rig,
            &serde_json::json!({
                "type": "result", "subtype": "success", "is_error": false,
                "result": summary, "usage": {"input_tokens": 11, "output_tokens": 7}
            }),
            exit_code,
        )
        .await;
        rig.wait_for_status(CLAUDE_TASK, TaskStatus::Done).await;
        let run = only_run(&rig);
        assert_eq!(run.status, RunStatus::Succeeded);
        assert_eq!(run.tokens.expect("successful usage").total, 18);
        let agent_summary = rig.task(CLAUDE_TASK).proof.unwrap().agent_summary.unwrap();
        assert!(agent_summary.starts_with("ready ss"), "exit {exit_code}");
        assert_eq!(agent_summary.chars().count(), 2000, "exit {exit_code}");

        rig.orchestrator.daemon_tick(true).await.unwrap();
        assert_eq!(rig.task(CLAUDE_DEPENDENT).status, TaskStatus::InProgress);
        assert!(rig.processes.killed_with_grace().is_empty());
    }
}

/// The retry sees the sanitized error and the failed attempt's agent output,
/// never the raw result envelope.
#[tokio::test]
async fn claude_retry_context_excludes_the_failed_result_payload() {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(2, 0, prompt_dir.path()).await;
    rig.processes
        .write_line(r#"{"type":"assistant","message":{"text":"working on it"}}"#)
        .await;
    finish_claude(&rig, &claude_turn_limit_result(), 0).await;
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Retrying).await;
    rig.orchestrator.daemon_tick(true).await.unwrap();
    rig.wait_for("second attempt", |rig| rig.processes.spawns().len() == 2)
        .await;

    let contexts = rig.templates.contexts();
    let retry = contexts
        .iter()
        .find_map(|context| context.retry.as_ref())
        .expect("the second attempt carries a retry context");
    assert_eq!(retry.previous_error, CLAUDE_FAILURE);
    assert!(
        retry.previous_output.contains("working on it"),
        "{}",
        retry.previous_output
    );
    assert!(!retry.previous_output.contains(CLAUDE_CANARY));
    assert!(!format!("{contexts:?}").contains(CLAUDE_CANARY));
    // The eco retry prompt sends the agent to the run's `agent_output` and
    // `error` events for the full previous output; the raw result is neither.
    let first_run = rig
        .runs
        .snapshot()
        .into_iter()
        .find(|run| run.attempt == 1)
        .expect("the failed attempt");
    let recoverable: Vec<_> = rig
        .runs
        .peek_events(&first_run.id)
        .into_iter()
        .filter(|event| {
            matches!(
                event.event_type,
                RunEventType::AgentOutput | RunEventType::Error
            )
        })
        .collect();
    assert!(!format!("{recoverable:?}").contains(CLAUDE_CANARY));
}

/// Provider markers that are not plain identifiers are replaced, so a hostile
/// result cannot put control sequences or extra lines into logs.
#[tokio::test]
async fn claude_failure_with_hostile_markers_stays_one_clean_line() {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(1, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    let result = serde_json::json!({
        "type": "result",
        "is_error": true,
        "subtype": format!("error_\u{1b}[31m\nINJECTED {CLAUDE_CANARY}\u{202e}"),
        "terminal_reason": "x".repeat(8_000),
        "errors": [format!("\u{7}{CLAUDE_CANARY}\r\n")],
        "usage": {"input_tokens": 2, "output_tokens": 1}
    });
    finish_claude(&rig, &result, 1).await;
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Failed).await;
    rig.orchestrator.daemon_tick(true).await.unwrap();

    let run = only_run(&rig);
    let error = run.error.as_deref().expect("failure reason");
    assert_eq!(
        error,
        "Claude reported a failed result \
         (terminal_reason: unrecognized) (subtype: unrecognized)"
    );
    assert_single_line_bounded(error);
    let live = live_surface(&rig);
    assert!(!live.contains(CLAUDE_CANARY), "{live}");
    assert!(!live.contains("INJECTED"), "{live}");
    assert_eq!(run.tokens.expect("usage").total, 3);
    // Still all retrievable from the run itself.
    let events = rig.runs.peek_events(&run.id);
    let stored: serde_json::Value = serde_json::from_str(events[0].data.as_str().unwrap()).unwrap();
    assert_eq!(stored, result);
}

#[tokio::test]
async fn claude_success_releases_the_dependent() {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(2, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    finish_claude(
        &rig,
        &serde_json::json!({
            "type": "result",
            "subtype": "success",
            "is_error": false,
            "result": "ready",
            "usage": {"input_tokens": 11, "output_tokens": 7}
        }),
        0,
    )
    .await;
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Done).await;
    let run = rig
        .runs
        .snapshot()
        .into_iter()
        .find(|run| run.task_id == CLAUDE_TASK)
        .unwrap();
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(run.tokens.expect("successful usage").total, 18);
    assert_eq!(run_event_types(&rig, &run.id), [RunEventType::Done]);
    assert_eq!(
        rig.task(CLAUDE_TASK)
            .proof
            .unwrap()
            .agent_summary
            .as_deref(),
        Some("ready"),
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();
    assert_eq!(rig.task(CLAUDE_DEPENDENT).status, TaskStatus::InProgress);
    assert_eq!(rig.processes.spawns().len(), 2);
}

// ── Failed-run usage and terminal classification ──────────────────────────
//
// A failed run keeps the usage its provider reported and the error kind of the
// failure that ended it, whichever event carried them.

const FAILED_TASK: &str = "tsk_failed";

/// One single-attempt task on `adapter`, spawned and waiting for its child.
async fn failing_rig(
    adapter: Arc<dyn orch_core::adapter::Adapter>,
    kind: &str,
    processes: Arc<ScriptedProcessManager>,
) -> Rig {
    let rig = Rig::with_config(
        vec![Task {
            max_attempts: 1,
            ..task(FAILED_TASK, "Fail once")
        }],
        vec![agent("agt_failed", "failing-engineer", kind)],
        adapter,
        processes,
        default_config(),
    );
    rig.orchestrator.daemon_tick(true).await.unwrap();
    assert_eq!(rig.task(FAILED_TASK).status, TaskStatus::InProgress);
    rig
}

/// Write `lines` to the child's stdout, then end it with `exit_code`.
async fn script_child(rig: &Rig, lines: &[serde_json::Value], exit_code: i32) {
    let outcome = ExitOutcome {
        code: Some(exit_code),
        signal: None,
    };
    script_child_ending(rig, lines, outcome).await;
}

/// Write `lines` to the child's stdout, then end it with `outcome`.
async fn script_child_ending(rig: &Rig, lines: &[serde_json::Value], outcome: ExitOutcome) {
    for line in lines {
        rig.processes.write_line(&line.to_string()).await;
    }
    rig.processes.close_stdout();
    rig.processes.close_stderr();
    rig.processes.exit_with(outcome);
}

async fn failed_run(rig: &Rig) -> orch_domain::Run {
    rig.wait_for_status(FAILED_TASK, TaskStatus::Failed).await;
    let run = only_run(rig);
    assert_eq!(run.status, RunStatus::Failed);
    run
}

fn usage_of(run: &orch_domain::Run) -> Option<(u64, u64)> {
    run.tokens
        .as_ref()
        .map(|tokens| (tokens.input, tokens.output))
}

#[tokio::test]
async fn a_failed_codex_turn_keeps_its_usage_on_the_failed_run() {
    let processes = ScriptedProcessManager::new(12345);
    let rig = failing_rig(
        Arc::new(orch_infra::adapters::CodexAdapter::new(processes.clone())),
        "codex",
        processes,
    )
    .await;
    script_child(
        &rig,
        &[serde_json::json!({
            "type": "turn.failed",
            "error": "provider failed",
            "usage": {"input_tokens": 11, "output_tokens": 7}
        })],
        1,
    )
    .await;

    let run = failed_run(&rig).await;
    assert_eq!(run_event_types(&rig, &run.id), [RunEventType::Error]);
    assert_eq!(usage_of(&run), Some((11, 7)));
}

#[tokio::test]
async fn a_failed_opencode_step_keeps_its_usage_on_the_failed_run() {
    let processes = ScriptedProcessManager::new(12345);
    let rig = failing_rig(
        Arc::new(orch_infra::adapters::OpenCodeAdapter::new(
            processes.clone(),
        )),
        "opencode",
        processes,
    )
    .await;
    script_child(
        &rig,
        &[serde_json::json!({
            "type": "step_finish",
            "part": {
                "type": "step-finish",
                "reason": "error",
                "error": "model overloaded",
                "tokens": {"input": 5, "output": 1}
            }
        })],
        1,
    )
    .await;

    let run = failed_run(&rig).await;
    assert_eq!(run_event_types(&rig, &run.id), [RunEventType::Error]);
    assert_eq!(usage_of(&run), Some((5, 1)));
}

/// What a success reads is the terminal event's usage, never the usage of an
/// error the run recovered from.
#[tokio::test]
async fn a_recovered_error_does_not_replace_the_usage_of_a_successful_run() {
    let processes = ScriptedProcessManager::new(12345);
    let rig = failing_rig(
        Arc::new(orch_infra::adapters::CodexAdapter::new(processes.clone())),
        "codex",
        processes,
    )
    .await;
    script_child(
        &rig,
        &[
            serde_json::json!({
                "type": "turn.failed",
                "error": "transient",
                "usage": {"input_tokens": 90, "output_tokens": 80}
            }),
            serde_json::json!({
                "type": "turn.completed",
                "usage": {"input_tokens": 3, "output_tokens": 2}
            }),
        ],
        0,
    )
    .await;

    rig.wait_for_status(FAILED_TASK, TaskStatus::Done).await;
    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(usage_of(&run), Some((3, 2)));
}

/// The result a Claude run ends with decides its error kind, even after an
/// earlier event of the same run classified differently.
async fn check_claude_terminal_kind(exit_code: i32) {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(1, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    rig.processes
        .write_line(r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#)
        .await;
    finish_claude(
        &rig,
        &serde_json::json!({
            "type": "result",
            "is_error": true,
            "subtype": "error_during_execution",
            "errors": ["429 Too Many Requests"],
            "usage": {"input_tokens": 11, "output_tokens": 7}
        }),
        exit_code,
    )
    .await;
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Failed).await;

    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(run.error_kind, Some(AdapterErrorKind::RateLimit));
    assert_eq!(usage_of(&run), Some((11, 7)));
    assert_eq!(
        rig.agent("agt_claude")
            .last_error
            .expect("agent error")
            .kind,
        AdapterErrorKind::RateLimit.as_str(),
    );
}

#[tokio::test]
async fn a_claude_terminal_rate_limit_overrides_an_earlier_auth_error_at_exit_zero() {
    check_claude_terminal_kind(0).await;
}

#[tokio::test]
async fn a_claude_terminal_rate_limit_overrides_an_earlier_auth_error_at_exit_one() {
    check_claude_terminal_kind(1).await;
}

/// With no terminal result to classify, the exit code is only a fallback: an
/// earlier event's classification stands, and without one the exit decides.
#[tokio::test]
async fn a_generic_exit_failure_keeps_the_earlier_classification() {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(1, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    rig.processes
        .write_line(r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#)
        .await;
    rig.processes.close_stdout();
    rig.processes.close_stderr();
    rig.processes.exit(1);
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Failed).await;

    let run = only_run(&rig);
    assert_eq!(
        run.error.as_deref(),
        Some("Claude process exited with code 1")
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::AuthFailed));
}

#[tokio::test]
async fn a_generic_exit_failure_without_other_evidence_is_a_process_crash() {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(1, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    rig.processes.close_stdout();
    rig.processes.close_stderr();
    rig.processes.exit(1);
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Failed).await;

    let run = only_run(&rig);
    assert_eq!(
        run.error.as_deref(),
        Some("Claude process exited with code 1")
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::ProcessCrash));
    assert_eq!(run.tokens, None);
}

/// One Claude run whose child prints `lines` and exits with `exit_code`; the
/// run's error and kind must come from the same result.
async fn claude_failed_run(
    before: &[&str],
    lines: &[serde_json::Value],
    exit_code: i32,
) -> (orch_domain::Run, orch_domain::Agent) {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(1, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    for line in before {
        rig.processes.write_line(line).await;
    }
    script_child(&rig, lines, exit_code).await;
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Failed).await;
    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Failed);
    (run, rig.agent("agt_claude"))
}

fn failed_result(subtype: &str, error: &str) -> serde_json::Value {
    serde_json::json!({"type": "result", "is_error": true, "subtype": subtype, "errors": [error]})
}

fn diagnostic(subtype: &str) -> String {
    format!("Claude reported a failed result (subtype: {subtype})")
}

#[tokio::test]
async fn conflicting_failed_results_keep_the_first_classification_at_exit_zero() {
    let (run, agent) = claude_failed_run(
        &[],
        &[
            failed_result("error_first", "401 Unauthorized"),
            failed_result("error_second", "429 Too Many Requests"),
        ],
        0,
    )
    .await;
    assert_eq!(
        run.error.as_deref(),
        Some(diagnostic("error_first").as_str())
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::AuthFailed));
    assert_eq!(
        agent.last_error.expect("agent error").kind,
        AdapterErrorKind::AuthFailed.as_str()
    );
}

#[tokio::test]
async fn an_unclassified_first_result_is_not_replaced_by_a_later_classified_one() {
    let (run, _) = claude_failed_run(
        &[],
        &[
            failed_result("error_first", "something odd happened"),
            failed_result("error_second", "429 Too Many Requests"),
        ],
        0,
    )
    .await;
    assert_eq!(
        run.error.as_deref(),
        Some(diagnostic("error_first").as_str())
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::Unknown));
}

#[tokio::test]
async fn an_unclassified_first_result_outranks_an_earlier_event_and_a_later_result() {
    let (run, _) = claude_failed_run(
        &[r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#],
        &[
            failed_result("error_first", "something odd happened"),
            failed_result("error_second", "429 Too Many Requests"),
        ],
        1,
    )
    .await;
    assert_eq!(
        run.error.as_deref(),
        Some(diagnostic("error_first").as_str())
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::Unknown));
}

/// The matched control for the EIO cases below: the child's own failed result
/// raises the failure, so its unclassified kind stands over an earlier event.
#[tokio::test]
async fn an_unclassified_result_outranks_an_earlier_event_at_exit_zero() {
    let (run, agent) = claude_failed_run(
        &[r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#],
        &[failed_result("error_first", "something odd happened")],
        0,
    )
    .await;
    assert_eq!(
        run.error.as_deref(),
        Some(diagnostic("error_first").as_str())
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::Unknown));
    assert_eq!(
        agent.last_error.expect("agent error").kind,
        AdapterErrorKind::Unknown.as_str()
    );
}

#[tokio::test]
async fn a_classified_first_result_is_not_replaced_by_a_later_unclassified_one() {
    let (run, _) = claude_failed_run(
        &[],
        &[
            failed_result("error_first", "401 Unauthorized"),
            failed_result("error_second", "something odd happened"),
        ],
        0,
    )
    .await;
    assert_eq!(
        run.error.as_deref(),
        Some(diagnostic("error_first").as_str())
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::AuthFailed));
}

/// A result that is not a failure never claims the terminal slot, so the
/// failure after it still classifies its own run.
#[tokio::test]
async fn a_successful_result_before_the_failed_one_does_not_decide_the_kind() {
    let (run, _) = claude_failed_run(
        &[r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#],
        &[
            serde_json::json!({"type": "result", "is_error": false, "result": "partial"}),
            failed_result("error_late", "429 Too Many Requests"),
        ],
        0,
    )
    .await;
    assert_eq!(
        run.error.as_deref(),
        Some(diagnostic("error_late").as_str())
    );
    assert_eq!(run.error_kind, Some(AdapterErrorKind::RateLimit));
}

#[tokio::test]
async fn first_claude_failure_keeps_the_kind_of_its_diagnostic() {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig(1, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
    script_child(
        &rig,
        &[
            serde_json::json!({
                "type": "result",
                "is_error": true,
                "subtype": "error_first",
                "errors": ["429 Too Many Requests"]
            }),
            serde_json::json!({
                "type": "result",
                "is_error": true,
                "subtype": "error_second",
                "errors": ["401 Unauthorized"]
            }),
        ],
        1,
    )
    .await;
    rig.wait_for_status(CLAUDE_TASK, TaskStatus::Failed).await;

    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(
        (run.error.as_deref(), run.error_kind),
        (
            Some("Claude reported a failed result (subtype: error_first)"),
            Some(AdapterErrorKind::RateLimit),
        )
    );
}

/// A fake adapter that ends a run with `failure` after an optional classified
/// error event and a failed result of `result_kind`; the run's settled error
/// and kind.
async fn fake_failed_result_run(
    earlier_error: Option<AdapterErrorKind>,
    result_kind: AdapterErrorKind,
    failure: AdapterError,
) -> orch_domain::Run {
    const TIMESTAMP: &str = "2026-01-01T00:00:00.000Z";
    let mut result = done_event(TIMESTAMP);
    result.error_kind = Some(result_kind);
    let events = earlier_error
        .map(|kind| error_event(TIMESTAMP, "401 Unauthorized", kind))
        .into_iter()
        .chain([result]);
    let adapter = FakeAdapter::failing_after(events, failure)
        .with_kind("claude")
        .with_pid(12345);
    let rig = failing_rig(
        Arc::new(adapter),
        "claude",
        ScriptedProcessManager::new(12345),
    )
    .await;
    let run = failed_run(&rig).await;
    assert_eq!(
        rig.agent("agt_failed")
            .last_error
            .expect("agent error")
            .kind,
        run.error_kind.expect("run kind").as_str(),
    );
    run
}

/// A stream failure of another kind than the failed result's takes the last
/// error event's kind, else its own classification.
///
/// A bare stream error is attributed to the result only when it carries the
/// result's kind, and a fake adapter cannot say more. The stream an adapter
/// builds settles an independent failure before it gets here, so the
/// equal-kind read failures are driven through the real adapter below.
#[tokio::test]
async fn a_stream_failure_of_another_kind_than_the_failed_result_uses_the_nonresult_fallback() {
    use AdapterErrorKind::{AuthFailed, RateLimit, Unknown};

    const READ_FAILURE: &str = "could not read child stdout";
    // Classifies as `RateLimit`.
    const RATE_LIMITED_READ: &str = "429 Too Many Requests while reading stdout";

    for (earlier_error, result_kind, read_failure, expected) in [
        (None, RateLimit, READ_FAILURE, Unknown),
        (Some(AuthFailed), RateLimit, READ_FAILURE, AuthFailed),
        (None, Unknown, RATE_LIMITED_READ, RateLimit),
        (Some(AuthFailed), Unknown, RATE_LIMITED_READ, AuthFailed),
    ] {
        let failure = AdapterError::new(read_failure, None);
        assert_ne!(failure.kind, result_kind);
        let run = fake_failed_result_run(earlier_error, result_kind, failure).await;
        assert_eq!(
            (run.error.as_deref(), run.error_kind),
            (Some(read_failure), Some(expected)),
            "earlier {earlier_error:?}, result {result_kind:?}",
        );
    }
}

/// The failure the failed result raised after the child exited keeps the
/// result's kind over an earlier event's, in every kind pairing.
#[tokio::test]
async fn a_failed_results_own_failure_keeps_the_result_kind() {
    use AdapterErrorKind::{AuthFailed, RateLimit, Unknown};

    const DIAGNOSTIC: &str = "Claude reported a failed result (subtype: error_during_execution)";

    for earlier_error in [None, Some(AuthFailed)] {
        for result_kind in [Unknown, RateLimit, AuthFailed] {
            for exit_code in [0, 1] {
                let failure = AdapterError::with_kind(DIAGNOSTIC, result_kind, Some(exit_code));
                let run = fake_failed_result_run(earlier_error, result_kind, failure).await;
                assert_eq!(
                    (run.error.as_deref(), run.error_kind),
                    (Some(DIAGNOSTIC), Some(result_kind)),
                    "earlier {earlier_error:?}, exit {exit_code}",
                );
            }
        }
    }
}

/// An error raised after the exit, but of another kind than the result's, is
/// not the result's failure either.
#[tokio::test]
async fn an_exit_failure_of_another_kind_is_not_the_failed_results() {
    use AdapterErrorKind::{AuthFailed, RateLimit, Unknown};

    for (earlier_error, expected) in [(None, RateLimit), (Some(AuthFailed), AuthFailed)] {
        let failure = AdapterError::with_kind("agent exited with code 1", RateLimit, Some(1));
        let run = fake_failed_result_run(earlier_error, Unknown, failure).await;
        assert_eq!(run.error_kind, Some(expected), "earlier {earlier_error:?}");
    }
}

/// The task and its dependent once a Claude run has failed with `max_attempts`.
fn failed_with_budget(max_attempts: u32) -> (TaskStatus, TaskStatus) {
    if max_attempts == 1 {
        (TaskStatus::Failed, TaskStatus::Failed)
    } else {
        (TaskStatus::Retrying, TaskStatus::Todo)
    }
}

/// What a run that failed must look like whatever ended it: one spawn, the
/// failed result's usage and diagnostic, an idle agent, and the retry and
/// cascade of its budget. Returns the run and its agent.
async fn settled_claude_failure(
    rig: &Rig,
    max_attempts: u32,
    error: &str,
) -> (orch_domain::Run, orch_domain::Agent) {
    settled_claude_failure_with_usage(rig, max_attempts, error, (11, 7)).await
}

/// [`settled_claude_failure`], for a run whose recorded usage is `usage`
/// (input, output) rather than the 11 and 7 of the shared fixture.
async fn settled_claude_failure_with_usage(
    rig: &Rig,
    max_attempts: u32,
    error: &str,
    usage: (u64, u64),
) -> (orch_domain::Run, orch_domain::Agent) {
    let (task, dependent) = failed_with_budget(max_attempts);
    rig.wait_for_status(CLAUDE_TASK, task).await;
    rig.wait_for_status(CLAUDE_DEPENDENT, dependent).await;
    assert_eq!(rig.processes.spawns().len(), 1);
    let run = only_run(rig);
    let agent = rig.agent("agt_claude");
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(run.error.as_deref(), Some(error));
    assert_eq!(usage_of(&run), Some(usage));
    assert!(agent.current_task.is_none());
    assert_eq!(agent.status, AgentStatus::Idle);
    (run, agent)
}

/// Real adapter, stream and settlement: the child reports a failed result,
/// then its stdout fails with EIO. The read failure is not the result's, so
/// its kind comes from the earlier error event, else from its own text,
/// whatever kind the result had. `result_text` makes the result classify as
/// `result_kind`.
async fn claude_result_then_eio(
    earlier_error: bool,
    result_text: &str,
    max_attempts: u32,
) -> (orch_domain::Run, orch_domain::Agent) {
    let prompt_dir = tempfile::tempdir().unwrap();
    let rig = claude_rig_over(max_attempts, CLAUDE_RETRY_DELAY_MS, prompt_dir.path(), true).await;
    if earlier_error {
        rig.processes
            .write_line(r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#)
            .await;
    }
    script_child(
        &rig,
        &[serde_json::json!({
            "type": "result",
            "is_error": true,
            "subtype": "error_first",
            "errors": [result_text],
            "usage": {"input_tokens": 11, "output_tokens": 7}
        })],
        1,
    )
    .await;
    settled_claude_failure(&rig, max_attempts, "Input/output error (os error 5)").await
}

/// Independent read failures after a failed result, in both budgets, with and
/// without earlier telemetry, for a result the provider could not classify
/// (the read failure's own kind) and one it did (another kind).
#[tokio::test]
async fn an_eio_after_a_failed_result_takes_the_earlier_events_kind_else_its_own() {
    use AdapterErrorKind::{AuthFailed, Unknown};

    for max_attempts in [1, 2] {
        for result_text in ["something odd happened", "429 Too Many Requests"] {
            for (earlier_error, expected) in [(true, AuthFailed), (false, Unknown)] {
                let (run, agent) =
                    claude_result_then_eio(earlier_error, result_text, max_attempts).await;
                let case = format!(
                    "budget {max_attempts}, result {result_text:?}, earlier {earlier_error}"
                );
                assert_eq!(run.error_kind, Some(expected), "{case}");
                assert_eq!(
                    agent.last_error.expect("agent error").kind,
                    expected.as_str(),
                    "{case}"
                );
            }
        }
    }
}

#[tokio::test]
async fn an_eio_after_an_unclassified_result_takes_the_earlier_events_kind() {
    let (run, agent) = claude_result_then_eio(true, "something odd happened", 1).await;
    assert_eq!(run.error_kind, Some(AdapterErrorKind::AuthFailed));
    assert_eq!(
        agent.last_error.expect("agent error").kind,
        AdapterErrorKind::AuthFailed.as_str()
    );
}

#[tokio::test]
async fn an_eio_after_an_unclassified_result_without_other_evidence_is_unknown() {
    let (run, agent) = claude_result_then_eio(false, "something odd happened", 1).await;
    assert_eq!(run.error_kind, Some(AdapterErrorKind::Unknown));
    assert_eq!(
        agent.last_error.expect("agent error").kind,
        AdapterErrorKind::Unknown.as_str()
    );
}

/// How the scripted child ends after its last line.
#[derive(Clone, Copy, Debug)]
enum Ending {
    Exit(i32),
    /// Killed by a signal: no exit code.
    Signal(i32),
    /// The reap failed: neither a code nor a signal.
    Lost,
}

const ENDINGS: [Ending; 4] = [
    Ending::Exit(0),
    Ending::Exit(1),
    Ending::Signal(15),
    Ending::Lost,
];

impl Ending {
    fn end(self, rig: &Rig) {
        rig.processes.close_stdout();
        rig.processes.close_stderr();
        match self {
            Ending::Exit(code) => rig.processes.exit(code),
            Ending::Signal(signal) => rig.processes.exit_with(ExitOutcome {
                code: None,
                signal: Some(signal),
            }),
            Ending::Lost => rig.processes.exit_with(ExitOutcome {
                code: None,
                signal: None,
            }),
        }
    }
}

/// The failed result is the failure the run records, with its own kind, however
/// the child ended: a code, a signal, or nothing the reaper could report.
/// Telemetry before or after it, and a duplicate failed result, never decide.
#[tokio::test]
async fn a_failed_results_own_failure_keeps_its_kind_however_the_child_ended() {
    use AdapterErrorKind::RateLimit;

    const UNAUTHORIZED: &str = r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#;
    let rate_limited = serde_json::json!({
        "type": "result",
        "is_error": true,
        "subtype": "error_first",
        "errors": ["429 Too Many Requests"],
        "usage": {"input_tokens": 11, "output_tokens": 7}
    });
    let duplicate = serde_json::json!({
        "type": "result",
        "is_error": true,
        "subtype": "error_second",
        "errors": ["401 Unauthorized"],
        "usage": {"input_tokens": 11, "output_tokens": 7}
    });
    let unauthorized: serde_json::Value = serde_json::from_str(UNAUTHORIZED).unwrap();

    for (name, script) in [
        (
            "earlier 401 telemetry",
            vec![unauthorized.clone(), rate_limited.clone()],
        ),
        (
            "duplicate failed result",
            vec![rate_limited.clone(), duplicate],
        ),
        (
            "later 401 telemetry",
            vec![rate_limited.clone(), unauthorized],
        ),
    ] {
        for max_attempts in [1, 2] {
            for ending in ENDINGS {
                let prompt_dir = tempfile::tempdir().unwrap();
                let rig = claude_rig(max_attempts, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
                for line in &script {
                    rig.processes.write_line(&line.to_string()).await;
                }
                ending.end(&rig);
                let (run, agent) =
                    settled_claude_failure(&rig, max_attempts, &diagnostic("error_first")).await;
                let case = format!("{name}, budget {max_attempts}, {ending:?}");
                assert_eq!(run.error_kind, Some(RateLimit), "{case}");
                assert_eq!(
                    agent.last_error.expect("agent error").kind,
                    RateLimit.as_str(),
                    "{case}"
                );
            }
        }
    }
}

/// Real adapter, stream and settlement: duplicate failed results, then a frame
/// over the limit. The overflow is the run's failure, with the child stopped by
/// its owner, once. It is not the result's: its kind is the earlier error
/// event's, else its own, never the first result's.
///
/// The two results carry different token counts, which pins the collector's
/// existing usage rule: each token-bearing `done` replaces the usage before it,
/// so the run keeps the later result's counts. First-result attribution is for
/// the diagnostic and the kind only, and usage does not follow it. The
/// collector is as it was.
#[tokio::test]
async fn an_overflow_after_duplicate_failed_results_is_not_the_results_failure() {
    use AdapterErrorKind::{AuthFailed, ProcessCrash};

    const FIRST: (u64, u64) = (11, 7);
    const LATER: (u64, u64) = (13, 5);
    let rate_limited = serde_json::json!({
        "type": "result",
        "is_error": true,
        "subtype": "error_first",
        "errors": ["429 Too Many Requests"],
        "usage": {"input_tokens": FIRST.0, "output_tokens": FIRST.1}
    });
    let duplicate = serde_json::json!({
        "type": "result",
        "is_error": true,
        "subtype": "error_second",
        "errors": ["401 Unauthorized"],
        "usage": {"input_tokens": LATER.0, "output_tokens": LATER.1}
    });
    for max_attempts in [1, 2] {
        for (earlier_error, expected) in [(true, AuthFailed), (false, ProcessCrash)] {
            for terminated in [true, false] {
                let prompt_dir = tempfile::tempdir().unwrap();
                let (rig, owned) = claude_rig_owned(
                    max_attempts,
                    CLAUDE_RETRY_DELAY_MS,
                    prompt_dir.path(),
                    Owner::Obeys,
                )
                .await;
                if earlier_error {
                    rig.processes
                        .write_line(r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#)
                        .await;
                }
                for line in [&rate_limited, &duplicate] {
                    rig.processes.write_line(&line.to_string()).await;
                }
                if terminated {
                    rig.processes.write_line(&oversized_frame()).await;
                } else {
                    rig.processes.write_stdout(&oversized_frame()).await;
                }
                let (run, agent) =
                    settled_claude_failure_with_usage(&rig, max_attempts, OVERFLOW_FAILURE, LATER)
                        .await;
                let case = format!(
                    "budget {max_attempts}, earlier {earlier_error}, terminated {terminated}"
                );
                assert_eq!(run.error_kind, Some(expected), "{case}");
                assert_eq!(
                    agent.last_error.expect("agent error").kind,
                    expected.as_str(),
                    "{case}"
                );
                // The child was still running: the run stopped it, once, by
                // asking its owner and not by pid.
                assert_eq!(owned.requests(), [Signal::Term], "{case}");
                assert!(rig.processes.killed_with_grace().is_empty(), "{case}");
            }
        }
    }
}

/// An owner that cannot confirm the stop, or has no answer: the run still
/// fails, and says so in the same fixed text, without a pid signal. Both
/// budgets, so the failure is retried or cascades like any other.
#[tokio::test]
async fn an_overflow_whose_stop_cannot_be_confirmed_still_fails_the_run_with_fixed_text() {
    const UNCONFIRMED: &str =
        "Claude stdout frame exceeded 1048576 bytes; the child could not be confirmed stopped";
    for max_attempts in [1, 2] {
        // The shared fake's child has no owner: nothing is there to ask.
        let prompt_dir = tempfile::tempdir().unwrap();
        let rig = claude_rig(max_attempts, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
        rig.processes.write_stdout(&oversized_frame()).await;
        let (task, dependent) = failed_with_budget(max_attempts);
        rig.wait_for_status(CLAUDE_TASK, task).await;
        rig.wait_for_status(CLAUDE_DEPENDENT, dependent).await;
        let run = only_run(&rig);
        assert_eq!(run.status, RunStatus::Failed, "budget {max_attempts}");
        assert_eq!(
            run.error.as_deref(),
            Some(UNCONFIRMED),
            "budget {max_attempts}"
        );
        assert_eq!(run.error_kind, Some(AdapterErrorKind::ProcessCrash));
        assert!(!live_surface(&rig).contains("pppppppp"));
        assert!(rig.processes.killed_with_grace().is_empty());
    }
}

/// A run cancelled while the stop of an overflowed child is still pending ends
/// as cancelled: the overflow is neither recorded on the run nor on the agent,
/// and nothing retries or cascades from it.
///
/// The owner holds the request unanswered, so the stop is pending when the
/// task is cancelled. The canceller then ends the child, which is how it
/// stops one, and the owner reaps it and drops the request.
#[tokio::test]
async fn a_cancellation_while_the_overflow_stop_is_pending_is_not_recorded_as_the_overflow() {
    for terminated in [true, false] {
        for max_attempts in [1, 2] {
            let prompt_dir = tempfile::tempdir().unwrap();
            let (rig, owned) = claude_rig_owned(
                max_attempts,
                CLAUDE_RETRY_DELAY_MS,
                prompt_dir.path(),
                Owner::Holds,
            )
            .await;
            let case = format!("budget {max_attempts}, terminated {terminated}");
            if terminated {
                rig.processes.write_line(&oversized_frame()).await;
            } else {
                rig.processes.write_stdout(&oversized_frame()).await;
            }
            // The stop is pending: asked for, and not answered.
            for _ in 0..500 {
                if !owned.requests().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(owned.requests(), [Signal::Term], "{case}");
            assert_eq!(
                rig.task(CLAUDE_TASK).status,
                TaskStatus::InProgress,
                "{case}"
            );

            rig.orchestrator.cancel_task(CLAUDE_TASK).await.unwrap();
            rig.wait_for_status(CLAUDE_TASK, TaskStatus::Cancelled)
                .await;
            // The collector has seen the end of the stream by now, or sees it
            // on the next tick; neither may turn the cancellation into a failure.
            rig.orchestrator.daemon_tick(true).await.unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;

            let run = only_run(&rig);
            assert_eq!(run.status, RunStatus::Cancelled, "{case}");
            assert_eq!(run.error, None, "{case}");
            assert_eq!(
                rig.task(CLAUDE_TASK).status,
                TaskStatus::Cancelled,
                "{case}"
            );
            assert_ne!(rig.task(CLAUDE_TASK).status, TaskStatus::Retrying, "{case}");
            let agent = rig.agent("agt_claude");
            assert!(agent.last_error.is_none(), "{case}: {:?}", agent.last_error);
            assert_eq!(agent.status, AgentStatus::Idle, "{case}");
            assert_eq!(rig.processes.spawns().len(), 1, "{case}");
            // Only the canceller's own stop reached the child by pid.
            assert_eq!(rig.processes.killed_with_grace().len(), 1, "{case}");
            assert_eq!(owned.requests(), [Signal::Term], "{case}");
        }
    }
}

/// A successful result under earlier telemetry records no failure, however
/// the child ended.
#[tokio::test]
async fn a_successful_result_after_an_error_event_succeeds_however_the_child_ended() {
    for ending in [Ending::Exit(0), Ending::Signal(15), Ending::Lost] {
        let prompt_dir = tempfile::tempdir().unwrap();
        let rig = claude_rig(2, CLAUDE_RETRY_DELAY_MS, prompt_dir.path()).await;
        rig.processes
            .write_line(r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#)
            .await;
        rig.processes
            .write_line(
                &serde_json::json!({
                    "type": "result",
                    "subtype": "success",
                    "is_error": false,
                    "result": "ready",
                    "usage": {"input_tokens": 11, "output_tokens": 7}
                })
                .to_string(),
            )
            .await;
        ending.end(&rig);
        rig.wait_for_status(CLAUDE_TASK, TaskStatus::Done).await;
        let run = only_run(&rig);
        assert_eq!(run.status, RunStatus::Succeeded, "{ending:?}");
        assert_eq!(run.error, None, "{ending:?}");
        assert_eq!(run.error_kind, None, "{ending:?}");
        assert_eq!(usage_of(&run), Some((11, 7)), "{ending:?}");

        rig.orchestrator.daemon_tick(true).await.unwrap();
        assert_eq!(rig.task(CLAUDE_DEPENDENT).status, TaskStatus::InProgress);
    }
}

// ── Pi ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn pi_drives_a_task_from_todo_to_done() {
    let processes = ScriptedProcessManager::new(24601);
    let rig = Rig::new(
        vec![task("tsk_pi", "Implement feature X")],
        vec![agent("agt_pi", "pi-engineer", "pi")],
        Arc::new(PiAdapter::new(
            Arc::clone(&processes) as Arc<dyn orch_core::process::ProcessManager>
        )),
        Arc::clone(&processes),
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();

    // Dispatch: the adapter spawned `pi --mode rpc`.
    let spawns = rig.processes.spawns();
    assert_eq!(spawns.len(), 1);
    assert_eq!(spawns[0].command, "pi");
    assert!(spawns[0].has_flag("--mode"));
    assert_eq!(spawns[0].value_after("--mode"), Some("rpc"));

    // The prompt went out as one JSONL frame and stdin stayed open: closing it
    // stalls `--mode rpc` right after the user `message_end`.
    let written = rig.processes.read_stdin().await;
    assert!(written.contains("rendered prompt"), "stdin was {written:?}");
    assert!(written.ends_with('\n'));

    assert_eq!(rig.task("tsk_pi").status, TaskStatus::InProgress);
    let busy = rig.agent("agt_pi");
    assert_eq!(busy.status, AgentStatus::Running);
    assert_eq!(busy.current_task.as_deref(), Some("tsk_pi"));

    // Feed the recorded RPC session. `text_delta` frames aggregate and
    // `text_end` flushes one canonical `output`; the `extension_ui_request`
    // and `tool_execution_update` frames in the fixture are passive and
    // produce nothing.
    rig.processes
        .write_stdout(adapter_fixture("pi", "session.jsonl"))
        .await;

    rig.wait_for_status("tsk_pi", TaskStatus::Done).await;

    assert_eq!(
        rig.transitions("tsk_pi"),
        vec!["todo→in_progress", "in_progress→review", "review→done"]
    );

    let freed = rig.agent("agt_pi");
    assert_eq!(freed.status, AgentStatus::Idle);
    assert_eq!(freed.current_task, None);
    assert_eq!(freed.stats.tasks_completed, 1);
    assert_eq!(freed.stats.total_runs, 1);

    // The adapter reaps the long-lived Pi process itself, with its own grace.
    assert!(
        rig.processes
            .killed_with_grace()
            .contains(&(24601, Duration::from_millis(1_000))),
        "grace kills were {:?}",
        rig.processes.killed_with_grace()
    );

    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!(
        run_event_types(&rig, &run.id),
        vec![
            RunEventType::AgentOutput, // text_end
            RunEventType::ToolCall,    // tool_execution_start (read)
            RunEventType::CommandRun,  // tool_execution_end (bash)
            RunEventType::FileChanged, // tool_execution_end (write)
            RunEventType::Done,        // agent_end
        ]
    );
    // Cache tokens are informational and deliberately not in `total`.
    assert_eq!(
        run.tokens,
        Some(TokenUsage {
            input: 42,
            output: 17,
            reasoning: 3,
            total: 62,
            cache_read: 5,
            cache_write: 0,
        })
    );
    // The `write` tool's path reached the proof.
    assert!(
        rig.task("tsk_pi")
            .proof
            .expect("proof")
            .files_changed
            .contains(&"src/foo.ts".to_owned())
    );
}

#[tokio::test]
async fn a_rate_limited_pi_run_fails_and_never_reaches_done() {
    let processes = ScriptedProcessManager::new(24601);
    let rig = Rig::new(
        vec![Task {
            max_attempts: 1,
            ..task("tsk_pi_rate_limit", "Task that hits the provider limit")
        }],
        vec![agent("agt_pi_rate_limit", "pi-rate-limited", "pi")],
        Arc::new(PiAdapter::new(
            Arc::clone(&processes) as Arc<dyn orch_core::process::ProcessManager>
        )),
        Arc::clone(&processes),
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();

    let message = "Permission denied: Reached overall message rate limit. Please try again later.";
    rig.processes
        .write_line(&format!(
            r#"{{"type":"agent_end","willRetry":false,"messages":[{{"role":"assistant","content":[],"stopReason":"error","errorMessage":{}}}]}}"#,
            serde_json::to_string(message).unwrap()
        ))
        .await;
    rig.processes
        .write_line(r#"{"type":"agent_settled"}"#)
        .await;

    rig.wait_for_status("tsk_pi_rate_limit", TaskStatus::Failed)
        .await;

    // `max_attempts: 1` with one attempt spent means no retry: straight to
    // `failed`, and never through `done`.
    assert_eq!(
        rig.transitions("tsk_pi_rate_limit"),
        vec!["todo→in_progress", "in_progress→failed"]
    );

    let final_agent = rig.agent("agt_pi_rate_limit");
    assert_eq!(final_agent.status, AgentStatus::Idle);
    assert_eq!(final_agent.current_task, None);
    assert_eq!(final_agent.stats.tasks_completed, 0);
    assert_eq!(final_agent.stats.tasks_failed, 1);
    assert_eq!(final_agent.stats.total_runs, 1);
    let last_error = final_agent.last_error.expect("last_error");
    assert_eq!(last_error.message, message);
    assert_eq!(last_error.kind, AdapterErrorKind::RateLimit.as_str());

    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(run.error.as_deref(), Some(message));
    assert_eq!(run_event_types(&rig, &run.id), vec![RunEventType::Error]);
    assert!(
        rig.processes
            .killed_with_grace()
            .contains(&(24601, Duration::from_millis(1_000)))
    );
}

// ── Grok ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn grok_drives_a_task_from_todo_to_done() {
    let processes = ScriptedProcessManager::new(31337);
    let rig = Rig::new(
        vec![task("tsk_grok", "Grok work")],
        vec![agent("agt_grok", "grok-engineer", "grok")],
        Arc::new(GrokAdapter::new(
            Arc::clone(&processes) as Arc<dyn orch_core::process::ProcessManager>
        )),
        Arc::clone(&processes),
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();

    let spawns = rig.processes.spawns();
    assert_eq!(spawns.len(), 1);
    assert_eq!(spawns[0].command, "grok");
    assert_eq!(spawns[0].value_after("-p"), Some("rendered prompt"));
    assert_eq!(
        spawns[0].value_after("--output-format"),
        Some("streaming-json")
    );
    assert_eq!(
        spawns[0].value_after("--permission-mode"),
        Some("bypassPermissions")
    );

    rig.processes
        .write_stdout(adapter_fixture("grok", "session.jsonl"))
        .await;
    rig.processes.close_stdout();
    rig.processes.exit(0);

    rig.wait_for_status("tsk_grok", TaskStatus::Done).await;

    assert_eq!(
        rig.transitions("tsk_grok"),
        vec!["todo→in_progress", "in_progress→review", "review→done"]
    );
    let freed = rig.agent("agt_grok");
    assert_eq!(freed.status, AgentStatus::Idle);
    assert_eq!(freed.stats.tasks_completed, 1);

    let run = only_run(&rig);
    // The order in `fixtures/adapters/grok/session.expected.json`: the tool
    // call passes straight through, while the two `text` frames aggregate into
    // one `output` that only flushes at `end`.
    assert_eq!(
        run_event_types(&rig, &run.id),
        vec![
            RunEventType::ToolCall,
            RunEventType::AgentOutput,
            RunEventType::Done
        ]
    );
    // The `thought` frame is dropped, not forwarded as output.
    let output = rig
        .runs
        .peek_events(&run.id)
        .into_iter()
        .find(|event| event.event_type == RunEventType::AgentOutput)
        .expect("an output event");
    assert_eq!(
        output.data,
        serde_json::Value::String(r#"{"text":"ORCH_OK"}"#.into())
    );
}

// ── Antigravity ──────────────────────────────────────────────────────────

#[tokio::test]
async fn antigravity_drives_a_task_from_todo_to_done() {
    let processes = ScriptedProcessManager::new(4242);
    let rig = Rig::new(
        vec![task("tsk_antigravity", "Antigravity work")],
        vec![agent("agt_antigravity", "agy-engineer", "antigravity")],
        Arc::new(AntigravityAdapter::new(
            Arc::clone(&processes) as Arc<dyn orch_core::process::ProcessManager>
        )),
        Arc::clone(&processes),
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();

    let spawns = rig.processes.spawns();
    assert_eq!(spawns.len(), 1);
    assert_eq!(spawns[0].command, "agy");
    assert!(spawns[0].has_flag("--dangerously-skip-permissions"));
    assert!(
        spawns[0]
            .value_after("-p")
            .is_some_and(|prompt| prompt.contains("rendered prompt"))
    );

    rig.processes
        .write_stdout(adapter_fixture("antigravity", "session.txt"))
        .await;
    rig.processes.close_stdout();
    rig.processes.exit(0);

    rig.wait_for_status("tsk_antigravity", TaskStatus::Done)
        .await;

    assert_eq!(
        rig.transitions("tsk_antigravity"),
        vec!["todo→in_progress", "in_progress→review", "review→done"]
    );
    assert_eq!(rig.agent("agt_antigravity").stats.tasks_completed, 1);

    let run = only_run(&rig);
    assert_eq!(
        run_event_types(&rig, &run.id),
        vec![
            RunEventType::AgentOutput,
            RunEventType::AgentOutput,
            RunEventType::Done,
        ]
    );
    let events = rig.runs.peek_events(&run.id);
    assert_eq!(
        events[0].data,
        serde_json::Value::String(r#"{"text":"Antigravity line one"}"#.into())
    );
    // A plain-text adapter's `done` result is the whole transcript.
    assert_eq!(
        events[2].data,
        serde_json::Value::String(
            r#"{"result":"Antigravity line one\nAntigravity line two"}"#.into()
        )
    );
}

#[tokio::test]
async fn a_grok_child_that_floods_stderr_still_completes_and_leaks_nothing_into_the_error() {
    // grok and antigravity spawn with `stderr: 'pipe'` and never attach a
    // consumer, so a child writing past one pipe buffer would block forever
    // and only stall detection would clear it. The fix is to **drain and
    // discard** — attaching a tail capture instead would change the error text, the
    // classification and the persisted `agent.last_error`.
    //
    // So this asserts both halves: the flood does not deadlock, and the
    // stderr does not reach the error message.
    let processes = ScriptedProcessManager::new(31338);
    let rig = Rig::new(
        vec![Task {
            max_attempts: 1,
            ..task("tsk_grok_err", "Grok work that fails")
        }],
        vec![agent("agt_grok_err", "grok-broken", "grok")],
        Arc::new(GrokAdapter::new(
            Arc::clone(&processes) as Arc<dyn orch_core::process::ProcessManager>
        )),
        Arc::clone(&processes),
    );

    rig.orchestrator.daemon_tick(true).await.unwrap();

    // Well past a Linux pipe buffer, and a recognizable substring that would
    // flip `classify_adapter_error` if it ever reached the message.
    let flood = "error: rate limit reached\n".repeat(4_000);
    rig.processes.write_stderr(flood.as_bytes()).await;
    rig.processes.close_stdout();
    rig.processes.exit(1);

    rig.wait_for_status("tsk_grok_err", TaskStatus::Failed)
        .await;

    assert_eq!(
        rig.transitions("tsk_grok_err"),
        vec!["todo→in_progress", "in_progress→failed"]
    );
    let run = only_run(&rig);
    assert_eq!(run.status, RunStatus::Failed);
    let error = run.error.expect("an error on the run");
    assert_eq!(error, "Grok process exited with code 1");

    let last_error = rig.agent("agt_grok_err").last_error.expect("last_error");
    assert_eq!(last_error.message, "Grok process exited with code 1");
    // The classification came from the exit code, not from the stderr text.
    assert_eq!(last_error.kind, AdapterErrorKind::ProcessCrash.as_str());
}

#[tokio::test]
async fn reported_terminal_outcomes() {
    use orch_core::adapter::Adapter;
    use orch_core::usage::{RunUsage, RunUsageObserver};
    use orch_infra::adapters::{CodexAdapter, CursorAdapter, OpenCodeAdapter};

    #[derive(serde::Deserialize)]
    struct Case {
        name: String,
        adapter: String,
        reports: Vec<serde_json::Value>,
        diagnostic: serde_json::Value,
        kind: String,
        legacy_failed: bool,
        #[serde(default)]
        exit_code: i32,
        signal: Option<i32>,
        error: Option<String>,
        model: Option<String>,
        input: Option<i64>,
        output: Option<i64>,
        reasoning: Option<i64>,
        cache_read: Option<i64>,
        cache_write: Option<i64>,
    }

    #[derive(Default)]
    struct Usage(std::sync::Mutex<Option<RunUsage>>);
    impl RunUsageObserver for Usage {
        fn run_usage_observed(&self, _: &str, usage: &RunUsage) {
            assert!(self.0.lock().unwrap().replace(usage.clone()).is_none());
        }
    }

    for line in include_str!("../../../fixtures/adapters/terminal-outcomes.jsonl").lines() {
        let case: Case = serde_json::from_str(line).unwrap();
        let root = tempfile::tempdir().unwrap();
        let processes = ScriptedProcessManager::new(12345);
        let adapter: Arc<dyn Adapter> = match case.adapter.as_str() {
            "grok" => Arc::new(GrokAdapter::new(processes.clone())),
            "opencode" => Arc::new(OpenCodeAdapter::new(processes.clone())),
            "cursor" => Arc::new(CursorAdapter::new(processes.clone())),
            "claude" => Arc::new(
                ClaudeAdapter::new(processes.clone())
                    .with_system_prompt_directory(Some(root.path().join("prompts"))),
            ),
            "codex" => Arc::new(CodexAdapter::new(processes.clone())),
            other => panic!("unknown fixture adapter {other}"),
        };
        let mut config = default_config();
        config.scheduling.retry_base_delay_ms = 100_000;
        let rig = Rig::with_config(
            vec![Task {
                max_attempts: 2,
                ..task(FAILED_TASK, "Check the reported terminal outcome")
            }],
            vec![agent("agt_fixture", "fixture-agent", &case.adapter)],
            adapter,
            processes,
            config,
        );
        let observed = Arc::new(Usage::default());
        rig.orchestrator.set_run_usage_observer(observed.clone());
        rig.orchestrator.daemon_tick(true).await.unwrap();
        assert_eq!(rig.task(FAILED_TASK).status, TaskStatus::InProgress);
        // A signalled child has no exit code. This outcome is scripted; the
        // coordinator test of these rows kills a real child.
        let outcome = ExitOutcome {
            code: case.signal.is_none().then_some(case.exit_code),
            signal: case.signal,
        };
        script_child_ending(&rig, &case.reports, outcome).await;
        let (status, task_status) = if case.legacy_failed {
            (RunStatus::Failed, TaskStatus::Retrying)
        } else {
            (RunStatus::Succeeded, TaskStatus::Done)
        };
        rig.wait_for(&case.name, |rig| {
            rig.task(FAILED_TASK).status == task_status
        })
        .await;
        let run = only_run(&rig);
        assert_eq!(run.status, status, "{}", case.name);
        assert_eq!(rig.task(FAILED_TASK).status, task_status, "{}", case.name);
        // The run's summary is separate from the raw event checked below.
        assert_eq!(
            run.error.as_deref(),
            case.error.as_deref().filter(|_| case.legacy_failed),
            "{}: run summary",
            case.name
        );

        let expected = match case.diagnostic {
            serde_json::Value::String(text) => text,
            data => data.to_string(),
        };
        let diagnostics: Vec<_> = rig
            .runs
            .peek_events(&run.id)
            .into_iter()
            .filter(|event| event.event_type.as_str() == case.kind)
            .map(|event| event.data)
            .collect();
        assert_eq!(
            diagnostics.first(),
            Some(&serde_json::Value::String(expected)),
            "{}",
            case.name
        );
        let usage = observed.0.lock().unwrap();
        let usage = usage.as_ref().unwrap();
        assert_eq!(usage.model, case.model, "{}", case.name);
        assert_eq!(
            [
                usage.tokens_input,
                usage.tokens_output,
                usage.tokens_reasoning,
                usage.tokens_cache_read,
                usage.tokens_cache_write,
            ],
            [
                case.input,
                case.output,
                case.reasoning,
                case.cache_read,
                case.cache_write,
            ],
            "{}: input, output, reasoning, cache read, cache write",
            case.name
        );
    }
}
