//! Claude adapter tests.

mod support;

use std::sync::Arc;

use orch_core::adapter::{Adapter, AgentEventKind};
use orch_core::process::{DEFAULT_KILL_GRACE, ProcessManager, StdioMode};
use orch_domain::{AdapterErrorKind, AgentConfig, ReasoningEffort, TokenUsage};
use orch_infra::adapters::{ClaudeAdapter, CodexAdapter, CursorAdapter, PiAdapter};
use serde_json::json;
use support::{Script, ScriptedProcessManager, collect, fixed_clock, params, with_system_prompt};

fn adapter(pm: &Arc<ScriptedProcessManager>) -> ClaudeAdapter {
    ClaudeAdapter::new(Arc::clone(pm) as Arc<dyn orch_core::process::ProcessManager>)
        .with_clock(fixed_clock())
}

fn config() -> AgentConfig {
    AgentConfig {
        max_turns: Some(10),
        ..Default::default()
    }
}

fn run_params() -> orch_core::adapter::ExecuteParams {
    support::with_config(params("test prompt", "/tmp/workspace"), config())
}

async fn run(script: Script) -> support::Collected {
    let pm = ScriptedProcessManager::new(script);
    let handle = adapter(&pm).execute(run_params()).expect("execute");
    collect(handle).await
}

#[test]
fn the_kind_is_claude() {
    let pm = ScriptedProcessManager::silent();
    assert_eq!(adapter(&pm).kind(), "claude");
}

#[tokio::test]
async fn spawns_claude_with_the_contract_argv() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm).execute(run_params()).expect("execute");

    let record = pm.spawn_record();
    assert_eq!(record.command, "claude");
    assert_eq!(
        record.args,
        [
            "--print",
            "--output-format",
            "stream-json",
            "--input-format",
            "text",
            "--max-turns",
            "10",
            "--verbose",
            "--dangerously-skip-permissions",
        ]
    );
    assert_eq!(record.cwd, std::path::Path::new("/tmp/workspace"));
    assert_eq!(record.stdin, StdioMode::Pipe);
}

#[tokio::test]
async fn max_turns_defaults_to_fifty() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm)
        .execute(params("p", "/tmp/workspace"))
        .expect("execute");
    assert_eq!(pm.spawn_record().value_after("--max-turns"), Some("50"));
}

#[tokio::test]
async fn includes_the_model_when_configured() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm)
        .execute(support::with_config(
            params("p", "/tmp/workspace"),
            AgentConfig {
                model: Some("sonnet".to_owned()),
                ..Default::default()
            },
        ))
        .expect("execute");
    assert_eq!(pm.spawn_record().value_after("--model"), Some("sonnet"));
}

#[tokio::test]
async fn includes_the_effort_only_when_configured() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm)
        .execute(support::with_config(
            params("p", "/tmp/workspace"),
            AgentConfig {
                effort: Some(ReasoningEffort::High),
                ..Default::default()
            },
        ))
        .expect("execute");
    assert_eq!(pm.spawn_record().value_after("--effort"), Some("high"));

    let pm = ScriptedProcessManager::silent();
    adapter(&pm)
        .execute(params("p", "/tmp/workspace"))
        .expect("execute");
    assert!(!pm.spawn_record().has_flag("--effort"));
}

/// Spawn and keep the handle alive: the system-prompt file lives exactly as
/// long as the event stream.
fn execute_keeping(
    pm: &Arc<ScriptedProcessManager>,
    execute_params: orch_core::adapter::ExecuteParams,
) -> orch_core::adapter::ExecuteHandle {
    adapter(pm).execute(execute_params).expect("execute")
}

fn system_prompt_file_of(record: &support::SpawnRecord) -> std::path::PathBuf {
    record
        .value_after("--system-prompt-file")
        .expect("--system-prompt-file")
        .into()
}

#[tokio::test]
async fn the_orchestrator_system_prompt_wins_over_the_agent_one() {
    let pm = ScriptedProcessManager::silent();
    let _handle = execute_keeping(
        &pm,
        with_system_prompt(
            support::with_config(
                params("p", "/tmp/workspace"),
                AgentConfig {
                    system_prompt: Some("Agent config system prompt".to_owned()),
                    ..Default::default()
                },
            ),
            "Orchestrator system prompt",
        ),
    );
    let record = pm.spawn_record();
    assert!(!record.has_flag("--system-prompt"));
    assert_eq!(
        std::fs::read_to_string(system_prompt_file_of(&record)).expect("read"),
        "Orchestrator system prompt"
    );
}

#[tokio::test]
async fn falls_back_to_the_agent_system_prompt() {
    let pm = ScriptedProcessManager::silent();
    let _handle = execute_keeping(
        &pm,
        support::with_config(
            params("p", "/tmp/workspace"),
            AgentConfig {
                system_prompt: Some("Agent config prompt".to_owned()),
                ..Default::default()
            },
        ),
    );
    assert_eq!(
        std::fs::read_to_string(system_prompt_file_of(&pm.spawn_record())).expect("read"),
        "Agent config prompt"
    );
}

#[tokio::test]
async fn omits_the_system_prompt_when_there_is_none() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm)
        .execute(params("p", "/tmp/workspace"))
        .expect("execute");
    let record = pm.spawn_record();
    assert!(!record.has_flag("--system-prompt"));
    assert!(!record.has_flag("--system-prompt-file"));
}

#[tokio::test]
async fn an_empty_system_prompt_is_treated_as_none() {
    let pm = ScriptedProcessManager::silent();
    let _handle = execute_keeping(&pm, with_system_prompt(run_params(), ""));
    let record = pm.spawn_record();
    assert!(!record.has_flag("--system-prompt-file"));
    assert!(!record.has_flag("--system-prompt"));
}

fn run_with_prompts(
    orchestrator: &str,
    agent: Option<&str>,
) -> (
    Arc<ScriptedProcessManager>,
    orch_core::adapter::ExecuteHandle,
) {
    let pm = ScriptedProcessManager::silent();
    let handle = execute_keeping(
        &pm,
        with_system_prompt(
            support::with_config(
                params("p", "/tmp/workspace"),
                AgentConfig {
                    system_prompt: agent.map(str::to_owned),
                    ..Default::default()
                },
            ),
            orchestrator,
        ),
    );
    (pm, handle)
}

#[tokio::test]
async fn a_blank_orchestrator_prompt_falls_through_to_the_agent_one() {
    for blank in ["", "  \n\t "] {
        let (pm, _handle) = run_with_prompts(blank, Some("agent prompt"));
        assert_eq!(
            std::fs::read_to_string(system_prompt_file_of(&pm.spawn_record())).expect("read"),
            "agent prompt"
        );
    }
}

#[tokio::test]
async fn a_blank_agent_prompt_does_not_replace_the_orchestrator_one() {
    let (pm, _handle) = run_with_prompts("orchestrator prompt", Some(" "));
    assert_eq!(
        std::fs::read_to_string(system_prompt_file_of(&pm.spawn_record())).expect("read"),
        "orchestrator prompt"
    );
}

#[tokio::test]
async fn blank_prompts_everywhere_mean_no_system_prompt() {
    for agent in [None, Some(""), Some(" \n")] {
        let (pm, _handle) = run_with_prompts(" ", agent);
        assert!(!pm.spawn_record().has_flag("--system-prompt-file"));
    }
}

#[tokio::test]
async fn the_input_format_is_always_text() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm).execute(run_params()).expect("execute");
    assert_eq!(
        pm.spawn_record().value_after("--input-format"),
        Some("text")
    );
}

#[tokio::test]
async fn neither_prompt_is_in_argv() {
    let pm = ScriptedProcessManager::silent();
    let _handle = execute_keeping(
        &pm,
        with_system_prompt(
            params("user task prompt", "/tmp/workspace"),
            "system instructions",
        ),
    );

    let record = pm.spawn_record();
    assert!(record.has_flag("--system-prompt-file"));
    assert!(
        record
            .args
            .iter()
            .all(|arg| !arg.contains("user task prompt") && !arg.contains("system instructions")),
        "prompts leaked into argv: {:?}",
        record.args
    );
}

#[tokio::test]
async fn the_system_prompt_file_is_private_and_outside_the_workspace() {
    use std::os::unix::fs::PermissionsExt;

    let pm = ScriptedProcessManager::silent();
    let _handle = execute_keeping(&pm, with_system_prompt(run_params(), "secret"));
    let path = system_prompt_file_of(&pm.spawn_record());

    let mode = std::fs::metadata(&path)
        .expect("metadata")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    assert!(!path.starts_with("/tmp/workspace"));

    let dir = path.parent().expect("parent");
    let dir_meta = std::fs::symlink_metadata(dir).expect("dir metadata");
    assert!(dir_meta.is_dir());
    assert_eq!(dir_meta.permissions().mode() & 0o7777, 0o700);
}

#[tokio::test]
async fn the_prompt_is_written_to_stdin_and_stdin_is_closed() {
    let pm = ScriptedProcessManager::new(Script::new().capturing_stdin().sleep_ms(200).exit(0));
    let handle = execute_keeping(&pm, params("--user task\nprompt", "/tmp/workspace"));
    collect(handle).await.expect_ok();
    assert_eq!(
        pm.stdin_capture().await.expect("stdin was written"),
        format!("--user task\nprompt{}", support::STDIN_EOF_MARKER)
    );
}

#[tokio::test]
async fn the_system_prompt_file_is_removed_after_the_run() {
    let pm = ScriptedProcessManager::silent();
    let handle = execute_keeping(&pm, with_system_prompt(run_params(), "system"));
    let path = system_prompt_file_of(&pm.spawn_record());
    assert!(path.exists());
    collect(handle).await.expect_ok();
    assert!(!path.exists(), "{} was left behind", path.display());
}

#[tokio::test]
async fn the_system_prompt_file_is_removed_when_the_run_is_dropped() {
    let pm = ScriptedProcessManager::new(Script::new().sleep_ms(30_000));
    let handle = execute_keeping(&pm, with_system_prompt(run_params(), "system"));
    let path = system_prompt_file_of(&pm.spawn_record());
    assert!(path.exists());
    drop(handle);
    assert!(!path.exists(), "{} was left behind", path.display());
}

#[tokio::test]
async fn the_system_prompt_file_is_removed_when_spawning_fails() {
    let pm = ScriptedProcessManager::silent().without(&["claude"]);
    let result = adapter(&pm).execute(with_system_prompt(run_params(), "system"));
    assert!(result.is_err());
    let record = pm.spawn_record();
    assert!(!system_prompt_file_of(&record).exists());
}

#[tokio::test]
async fn the_handle_reports_the_pid_before_any_event_is_pulled() {
    let pm = ScriptedProcessManager::silent();
    let handle = adapter(&pm).execute(run_params()).expect("execute");
    assert!(handle.pid > 0, "the pid is available synchronously");
    assert_eq!(pm.spawns().len(), 1);
}

#[tokio::test]
async fn an_assistant_event_becomes_output() {
    let collected = run(Script::lines([
        json!({ "type": "assistant", "message": "hello" }).to_string(),
    ]))
    .await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data, json!("hello"));
    assert_eq!(
        collected.first().timestamp,
        orch_core::test_support::FIXED_NOW_ISO
    );
}

#[tokio::test]
async fn a_tool_use_event_becomes_a_tool_call_carrying_the_whole_record() {
    let collected = run(Script::lines([
        json!({ "type": "tool_use", "name": "read" }).to_string(),
    ]))
    .await;
    assert_eq!(collected.kinds(), [AgentEventKind::ToolCall]);
    assert_eq!(
        collected.first().data,
        json!({ "type": "tool_use", "name": "read" })
    );
}

#[tokio::test]
async fn a_tool_result_event_becomes_output() {
    let collected = run(Script::lines([
        json!({ "type": "tool_result", "content": "ok" }).to_string(),
    ]))
    .await;
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
}

#[tokio::test]
async fn an_error_event_carries_the_error_payload_and_its_classification() {
    let collected = run(Script::lines([
        json!({ "type": "error", "error": "something broke" }).to_string(),
    ]))
    .await;
    assert_eq!(collected.kinds(), [AgentEventKind::Error]);
    assert_eq!(collected.first().data, json!("something broke"));
    assert_eq!(
        collected.first().error_kind,
        Some(AdapterErrorKind::Unknown)
    );
}

#[tokio::test]
async fn an_unauthorized_error_classifies_as_auth_failed() {
    let collected = run(Script::lines([
        json!({ "type": "error", "error": "Request unauthorized" }).to_string(),
    ]))
    .await;
    assert_eq!(
        collected.first().error_kind,
        Some(AdapterErrorKind::AuthFailed)
    );
}

#[tokio::test]
async fn an_error_event_without_an_error_field_falls_back_to_the_whole_record() {
    let collected = run(Script::lines([json!({ "type": "error" }).to_string()])).await;
    assert_eq!(collected.first().data, json!({ "type": "error" }));
}

#[tokio::test]
async fn a_result_event_becomes_done_with_tokens() {
    let collected = run(Script::lines([
        json!({ "type": "result", "usage": { "input_tokens": 100, "output_tokens": 50 } })
            .to_string(),
    ]))
    .await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Done]);
    assert_eq!(
        collected.first().tokens,
        Some(TokenUsage {
            input: 100,
            output: 50,
            reasoning: 0,
            total: 150,
            cache_read: 0,
            cache_write: 0,
        })
    );
}

#[tokio::test]
async fn claude_is_the_only_adapter_that_reads_usage_out_of_stats() {
    let collected = run(Script::lines([
        json!({ "type": "result", "stats": { "usage": { "input_tokens": 7, "output_tokens": 1 } } })
            .to_string(),
    ]))
    .await;
    assert_eq!(collected.first().tokens.expect("tokens").total, 8);
}

#[tokio::test]
async fn an_unparseable_line_becomes_output_carrying_the_raw_line() {
    let collected = run(Script::new().stdout("not json at all\n")).await;
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data, json!("not json at all"));
}

#[tokio::test]
async fn empty_lines_are_skipped() {
    let collected = run(Script::new().stdout("\n\n").stdout(format!(
        "{}\n",
        json!({ "type": "assistant", "message": "hi" })
    )))
    .await;
    assert_eq!(collected.events.len(), 1);
}

#[tokio::test]
async fn an_unknown_event_type_becomes_output() {
    let collected = run(Script::lines([
        json!({ "type": "unknown_type", "info": "data" }).to_string(),
    ]))
    .await;
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
}

/// Each marker alone must fail the run, with either exit code: the exit status
/// never decides, and no other field is needed.
#[tokio::test]
async fn each_explicit_failure_marker_alone_fails_the_run_at_either_exit_code() {
    let cases = [
        (
            "is_error",
            json!({"type": "result", "is_error": true, "usage": {"input_tokens": 4, "output_tokens": 2}}),
            "Claude reported a failed result",
        ),
        (
            "subtype",
            json!({"type": "result", "subtype": "error_max_turns", "usage": {"input_tokens": 4, "output_tokens": 2}}),
            "(subtype: error_max_turns)",
        ),
        (
            "terminal_reason",
            json!({"type": "result", "terminal_reason": "max_turns", "usage": {"input_tokens": 4, "output_tokens": 2}}),
            "(terminal_reason: max_turns)",
        ),
    ];
    for (marker, result, expected) in cases {
        for exit in [0, 1] {
            let collected = run(Script::lines([result.to_string()]).exit(exit)).await;
            let case = format!("{marker} at exit {exit}");
            // The raw result stays a `done` event with its usage; the stream
            // error is what fails the run.
            assert_eq!(collected.kinds(), [AgentEventKind::Done], "{case}");
            assert_eq!(collected.first().data, result, "{case}");
            let tokens = collected.first().tokens.expect("usage on the result");
            assert_eq!((tokens.input, tokens.output), (4, 2), "{case}");
            assert!(collected.error_message().contains(expected), "{case}");
            assert_eq!(collected.error.as_ref().unwrap().exit_code, Some(exit));
        }
    }
}

/// The negative controls: a result with no failure marker completes whatever
/// words it contains.
#[tokio::test]
async fn a_successful_result_is_not_a_failure_even_when_it_mentions_one() {
    let result = json!({
        "type": "result",
        "subtype": "success",
        "is_error": false,
        "result": "max_turns error_max_turns is_error",
    });
    let collected = run(Script::lines([result.to_string()])).await;
    assert_eq!(collected.expect_ok().kinds(), [AgentEventKind::Done]);
}

const CANARY: &str = "CANARY-5f3a9c";

/// The failure the stream raises carries allowlisted markers only. Free text,
/// extra fields and control characters stay in the stored result event.
#[tokio::test]
async fn the_failure_message_repeats_only_allowlisted_markers() {
    let result = json!({
        "type": "result",
        "subtype": "error_max_turns",
        "is_error": true,
        "terminal_reason": "max_turns",
        "result": format!("{CANARY}-result"),
        "errors": [format!("{CANARY}-errors"), 7, {"nested": format!("{CANARY}-nested")}],
        "session_id": format!("{CANARY}-session"),
        "extra": {"token": format!("{CANARY}-extra")},
    });
    let collected = run(Script::lines([result.to_string()])).await;
    assert_eq!(
        collected.error_message(),
        "Claude reported a failed result (terminal_reason: max_turns) (subtype: error_max_turns)"
    );
    // Retrievable, byte for byte, with the run.
    assert_eq!(collected.first().data, result);
}

#[tokio::test]
async fn markers_that_are_not_plain_identifiers_are_never_repeated() {
    // JSON escape text, so the decoded marker carries real control characters.
    let hostile = [
        r"error_\u001b[31mred\u001b[0m".to_owned(),
        r"error_max_turns\nINJECTED: fake log line".to_owned(),
        r"error_max_turns\r\u202e\u2028\u0085\u0007\u0000".to_owned(),
        // Twice per line, so keep the whole frame under the 16 KiB reader cap.
        format!("error_{}", "x".repeat(5_000)),
        format!("Error {CANARY} with spaces"),
    ];
    for marker in hostile {
        let line = format!(
            r#"{{"type":"result","is_error":true,"terminal_reason":"{marker}","subtype":"{marker}"}}"#
        );
        let collected = run(Script::lines([line])).await;
        let message = collected.error_message();
        assert_eq!(
            message,
            "Claude reported a failed result (terminal_reason: unrecognized) (subtype: unrecognized)"
        );
        assert!(message.len() < 128, "{message}");
        assert!(!message.chars().any(char::is_control), "{message:?}");
        assert!(!message.contains(CANARY), "{message}");
    }
}

/// The retry policy still sees what the provider reported, though only the
/// allowlisted markers are displayed.
#[tokio::test]
async fn the_failure_kind_is_classified_from_the_provider_text() {
    let result = json!({
        "type": "result",
        "subtype": "error_during_execution",
        "is_error": true,
        "errors": ["429 Too Many Requests"],
    });
    let collected = run(Script::lines([result.to_string()])).await;
    let error = collected.error.as_ref().expect("failed");
    assert_eq!(error.kind, AdapterErrorKind::RateLimit);
    assert!(!error.message.contains("429"), "{}", error.message);
    // The stored result event carries the same kind, which is how the
    // collector ranks it above an earlier event's classification.
    assert_eq!(
        collected.first().error_kind,
        Some(AdapterErrorKind::RateLimit)
    );
}

/// The failure a failed result raises carries the result's kind however the
/// child ended, and the exit code only when it had one. Nothing in the error
/// but its kind says it came from the result, so the kind must not depend on
/// the ending, nor on an earlier event's.
#[tokio::test]
async fn the_failed_results_failure_keeps_its_kind_whatever_ended_the_child() {
    let result = json!({
        "type": "result",
        "subtype": "error_during_execution",
        "is_error": true,
        "errors": ["429 Too Many Requests"],
    });
    let earlier = r#"{"type":"error","error":{"message":"401 Unauthorized"}}"#;
    for (name, script, exit_code) in [
        (
            "exit 0",
            Script::lines([earlier.to_owned(), result.to_string()]).exit(0),
            Some(0),
        ),
        (
            "exit 1",
            Script::lines([earlier.to_owned(), result.to_string()]).exit(1),
            Some(1),
        ),
        (
            "signal",
            Script::lines([earlier.to_owned(), result.to_string()]).killed_by(15),
            None,
        ),
    ] {
        let collected = run(script).await;
        let error = collected.error.as_ref().expect(name);
        assert_eq!(error.kind, AdapterErrorKind::RateLimit, "{name}");
        assert_eq!(error.exit_code, exit_code, "{name}");
        assert_eq!(
            collected.kinds(),
            [AgentEventKind::Error, AgentEventKind::Done],
            "{name}"
        );
        assert_eq!(
            collected.last().error_kind,
            Some(AdapterErrorKind::RateLimit),
            "{name}"
        );
    }
}

/// A result that is not a failure never carries a kind.
#[tokio::test]
async fn a_successful_result_carries_no_error_kind() {
    let collected = run(Script::lines([
        json!({"type": "result", "subtype": "success", "result": "429 Too Many Requests"})
            .to_string(),
    ]))
    .await;
    assert_eq!(collected.expect_ok().first().error_kind, None);
}

/// Shared-parser control: the same marker-bearing result is still `done` for
/// the other adapters that parse stream-json, so only Claude changed.
#[test]
fn the_shared_stream_json_parser_still_reports_a_failed_result_as_done() {
    let line = r#"{"type":"result","subtype":"error_max_turns","is_error":true,"terminal_reason":"max_turns"}"#;
    let event =
        orch_infra::adapters::util::parse_stream_json_line(line, fixed_clock().as_ref(), false)
            .expect("an event");
    assert_eq!(event.kind, AgentEventKind::Done);
}

#[tokio::test]
async fn a_provider_error_at_exit_zero_fails_and_keeps_its_event() {
    let collected = run(Script::lines([
        r#"{"type":"error","error":"temporary diagnostic"}"#,
    ]))
    .await;
    assert_eq!(collected.error_message(), "Claude reported an error");
    assert_eq!(collected.kinds(), [AgentEventKind::Error]);
    assert_eq!(collected.first().data, json!("temporary diagnostic"));
}

#[tokio::test]
async fn a_non_zero_exit_without_a_done_event_fails_the_run() {
    let collected = run(Script::new().exit(1)).await;
    assert_eq!(
        collected.error_message(),
        "Claude process exited with code 1"
    );
    assert_eq!(
        collected.error.as_ref().expect("error").kind,
        AdapterErrorKind::ProcessCrash
    );
}

#[tokio::test]
async fn a_done_event_suppresses_the_exit_error() {
    let collected =
        run(Script::lines([json!({ "type": "result", "data": "ok" }).to_string()]).exit(1)).await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Done]);
}

#[tokio::test]
async fn a_signal_kill_is_not_an_exit_error() {
    // `exitCode === null` does not throw.
    let collected = run(Script::new().killed_by(9)).await;
    collected.expect_ok();
    assert!(collected.events.is_empty());
}

#[tokio::test]
async fn the_stderr_tail_is_appended_to_the_exit_error_and_then_classified() {
    let collected = run(Script::new().stderr("Error: rate limit exceeded\n").exit(1)).await;
    assert_eq!(
        collected.error_message(),
        "Claude process exited with code 1\n\
         --- Claude stderr (tail) ---\n\
         Error: rate limit exceeded"
    );
    // The tail is appended *before* classification, so stderr decides the
    // kind.
    assert_eq!(
        collected.error.as_ref().expect("error").kind,
        AdapterErrorKind::RateLimit
    );
}

#[tokio::test]
async fn a_cancelled_run_ends_without_an_exit_error() {
    let pm = ScriptedProcessManager::new(Script::new().sleep_ms(50).exit(1));
    let execute_params = run_params();
    execute_params.cancel.cancel();
    let handle = adapter(&pm).execute(execute_params).expect("execute");
    collect(handle).await.expect_ok();
}

#[tokio::test]
async fn cancelling_a_run_signals_the_child() {
    // The shared spawn path signals the child on abort, for every adapter,
    // rather than relying on the orchestrator to remember.
    let pm = ScriptedProcessManager::new(Script::new().sleep_ms(30_000));
    let execute_params = run_params();
    let cancel = execute_params.cancel.clone();
    let handle = adapter(&pm).execute(execute_params).expect("execute");
    let pid = handle.pid;

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    cancel.cancel();

    // The run ends because the child was signalled, not because it finished.
    collect(handle).await.expect_ok();
    assert_eq!(
        pm.killed(),
        [(pid, orch_core::process::Signal::Term)],
        "cancelling must reach the child"
    );
}

#[tokio::test]
async fn the_version_probe_reports_the_version() {
    let pm = ScriptedProcessManager::new(Script::new().stdout("claude/1.0.0\n"));
    let result = adapter(&pm).test().await;
    assert!(result.ok);
    assert_eq!(result.version.as_deref(), Some("claude/1.0.0"));
    assert_eq!(pm.spawn_record().args, ["--version"]);
}

#[tokio::test]
async fn the_version_probe_classifies_a_missing_binary() {
    let pm = ScriptedProcessManager::silent().without(&["claude"]);
    let result = adapter(&pm).test().await;
    assert!(!result.ok);
    assert_eq!(
        result.error.as_deref(),
        Some("Claude Code CLI not found. Install: npm i -g @anthropic-ai/claude-code")
    );
    assert_eq!(result.error_kind, Some(AdapterErrorKind::SpawnFailed));
}

#[tokio::test]
async fn stop_kills_with_the_default_grace() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm).stop(5555).await.expect("stop");
    assert_eq!(pm.killed_with_grace(), [(5555, DEFAULT_KILL_GRACE)]);
}

// ── Oversized stdout frames (#761) ───────────────────────────────────────
//
// The shared reader used to truncate any line at 16 KiB, which broke a valid
// result frame into text the parser could not read: a failed result became
// plain output and the run succeeded. Claude's stdout is now read whole up to
// a hard limit, and a frame over it fails the run.

/// 1 MiB, written out here so the tests check the number, not the constant.
const FRAME_LIMIT: usize = 1_048_576;
const OLD_CAP: usize = 16_384;
const OVERFLOW: &str = "Claude stdout frame exceeded 1048576 bytes; the run was stopped";

/// A line of exactly `len` bytes (LF excluded) that parses as `base` with an
/// added `padding` string.
fn frame_of(len: usize, mut base: serde_json::Value) -> String {
    base["padding"] = json!("");
    let bare = base.to_string();
    let fill = len.checked_sub(bare.len()).expect("base fits the frame");
    let line = bare.replacen(
        r#""padding":"""#,
        &format!(r#""padding":"{}""#, "p".repeat(fill)),
        1,
    );
    assert_eq!(line.len(), len);
    line
}

fn failed_result() -> serde_json::Value {
    json!({
        "type": "result",
        "subtype": "error_during_execution",
        "is_error": true,
        "errors": ["429 Too Many Requests"],
        "usage": {"input_tokens": 4, "output_tokens": 2},
    })
}

fn success_result() -> serde_json::Value {
    json!({
        "type": "result",
        "subtype": "success",
        "is_error": false,
        "result": "all done",
        "usage": {"input_tokens": 4, "output_tokens": 2},
    })
}

/// A failed result bigger than the old cap, up to exactly the limit, is still
/// the run's failure: reason, kind and usage all survive, at either exit code.
#[tokio::test]
async fn a_failed_result_from_above_the_old_cap_to_the_limit_still_fails_the_run() {
    for len in [OLD_CAP + 1, 100_000, FRAME_LIMIT] {
        for exit in [0, 1] {
            let line = frame_of(len, failed_result());
            let collected = run(Script::lines([&line]).exit(exit)).await;
            let case = format!("{len} bytes at exit {exit}");
            assert_eq!(collected.kinds(), [AgentEventKind::Done], "{case}");
            assert!(
                !collected.first().data["padding"]
                    .as_str()
                    .unwrap()
                    .is_empty()
            );
            let tokens = collected.first().tokens.expect("usage on the result");
            assert_eq!((tokens.input, tokens.output), (4, 2), "{case}");
            let error = collected.error.as_ref().expect("failed");
            assert_eq!(
                error.message, "Claude reported a failed result (subtype: error_during_execution)",
                "{case}"
            );
            assert_eq!(error.kind, AdapterErrorKind::RateLimit, "{case}");
            assert_eq!(error.exit_code, Some(exit), "{case}");
            assert_eq!(
                collected.first().error_kind,
                Some(AdapterErrorKind::RateLimit)
            );
        }
    }
}

/// The same sizes for a success: the summary and usage reach the run intact.
#[tokio::test]
async fn a_successful_result_from_above_the_old_cap_to_the_limit_keeps_its_summary_and_usage() {
    for len in [OLD_CAP + 1, 100_000, FRAME_LIMIT] {
        for exit in [0, 1] {
            let mut base = success_result();
            base["result"] = json!("s".repeat(len / 2));
            let line = frame_of(len, base.clone());
            let collected = run(Script::lines([&line]).exit(exit)).await;
            let case = format!("{len} bytes at exit {exit}");
            collected.expect_ok();
            assert_eq!(collected.kinds(), [AgentEventKind::Done], "{case}");
            assert_eq!(
                collected.first().data["result"].as_str(),
                base["result"].as_str(),
                "{case}"
            );
            let tokens = collected.first().tokens.expect("usage on the result");
            assert_eq!((tokens.input, tokens.output), (4, 2), "{case}");
        }
    }
}

/// Assistant and tool frames above the old cap are parsed, not turned into
/// raw text.
#[tokio::test]
async fn a_large_assistant_frame_is_parsed_whole() {
    let message =
        json!({"role": "assistant", "content": [{"type": "text", "text": "w".repeat(200_000)}]});
    let line = json!({"type": "assistant", "message": message}).to_string();
    let collected = run(Script::lines([line]).exit(0)).await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data, message);
}

/// One byte over: the frame is not parsed, so it cannot be mistaken for
/// anything, and the run fails at exit 0 and at exit 1. The failure is fixed
/// text that never repeats the frame.
#[tokio::test]
async fn a_frame_one_byte_over_the_limit_fails_the_run_at_either_exit_code() {
    for (name, base) in [("failed", failed_result()), ("success", success_result())] {
        for exit in [0, 1] {
            let line = frame_of(FRAME_LIMIT + 1, base.clone());
            let collected = run(Script::lines([&line]).exit(exit)).await;
            let case = format!("{name} result at exit {exit}");
            assert!(
                collected.events.is_empty(),
                "{case}: {:?}",
                collected.kinds()
            );
            let error = collected.error.as_ref().expect("failed");
            assert_eq!(error.message, OVERFLOW, "{case}");
            assert_eq!(error.kind, AdapterErrorKind::ProcessCrash, "{case}");
            assert_eq!(error.exit_code, None, "{case}");
        }
    }
}

/// A manager that runs a fixed `sh` script in place of `claude` through the
/// production `SystemProcessManager`, so the child is reaped, and can be
/// signalled, by the real owner of its exit. It records every call that reaches
/// a child by number: the overflow stop must make none.
struct OwnedShell {
    inner: orch_infra::process::SystemProcessManager,
    script: String,
    by_number: std::sync::Mutex<Vec<String>>,
}

impl OwnedShell {
    fn new(script: &str) -> Arc<Self> {
        Arc::new(OwnedShell {
            inner: orch_infra::process::SystemProcessManager::new(),
            script: script.to_owned(),
            by_number: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn by_number(&self) -> Vec<String> {
        self.by_number.lock().expect("calls").clone()
    }
}

#[async_trait::async_trait]
impl ProcessManager for OwnedShell {
    fn is_alive(&self, pid: u32) -> bool {
        self.inner.is_alive(pid)
    }

    fn kill(&self, pid: u32, signal: orch_core::process::Signal) {
        self.by_number
            .lock()
            .expect("calls")
            .push(format!("kill {pid} {signal:?}"));
        self.inner.kill(pid, signal);
    }

    async fn kill_with_grace(&self, pid: u32, grace: std::time::Duration) {
        self.by_number
            .lock()
            .expect("calls")
            .push(format!("kill_with_grace {pid}"));
        self.inner.kill_with_grace(pid, grace).await;
    }

    fn spawn(
        &self,
        _command: &str,
        _args: &[String],
        opts: orch_core::process::SpawnOptions,
    ) -> orch_core::Result<orch_core::process::SpawnedChild> {
        self.inner
            .spawn("/bin/sh", &["-c".to_owned(), self.script.clone()], opts)
    }
}

/// `sh` script text: `bytes` of `x` and no LF.
fn unterminated(bytes: usize) -> String {
    format!("head -c {bytes} /dev/zero | tr '\\0' x")
}

/// Run the adapter over `pm`, in a real directory, with its own cancellation.
fn execute_in(
    dir: &std::path::Path,
    pm: &Arc<dyn ProcessManager>,
) -> (
    orch_core::adapter::ExecuteHandle,
    tokio_util::sync::CancellationToken,
) {
    let execute_params = support::with_config(
        params("test prompt", dir.to_str().expect("utf-8 dir")),
        config(),
    );
    let cancel = execute_params.cancel.clone();
    let handle = ClaudeAdapter::new(Arc::clone(pm))
        .with_clock(fixed_clock())
        .execute(execute_params)
        .expect("execute");
    (handle, cancel)
}

/// No LF ever arrives, and the child neither exits nor closes stdout: the
/// failure is raised as soon as the frame is over the limit, and the child is
/// stopped by the task that owns it, not by a number that could have been
/// reused.
#[tokio::test]
async fn an_unterminated_overflow_fails_promptly_and_stops_the_child_through_its_owner() {
    let dir = tempfile::tempdir().expect("tempdir");
    let shell = OwnedShell::new(&format!("{}; exec sleep 60", unterminated(FRAME_LIMIT + 1)));
    let pm = Arc::clone(&shell) as Arc<dyn ProcessManager>;
    let (handle, _cancel) = execute_in(dir.path(), &pm);
    let pid = handle.pid;
    assert!(shell.is_alive(pid));

    let started = std::time::Instant::now();
    let collected = collect(handle).await;
    assert!(started.elapsed() < std::time::Duration::from_secs(15));

    assert!(collected.events.is_empty());
    assert_eq!(collected.error_message(), OVERFLOW);
    let error = collected.error.as_ref().expect("failed");
    assert_eq!(error.kind, AdapterErrorKind::ProcessCrash);
    assert_eq!(error.exit_code, None);
    assert_eq!(
        shell.by_number(),
        Vec::<String>::new(),
        "no signal by number"
    );
    assert!(!shell.is_alive(pid), "the child outlived its failed run");
}

/// A child that writes the oversized frame and exits is already gone, or goes
/// while the stop is asked for: either way it is reported stopped, with
/// nothing signalled by number.
#[tokio::test]
async fn an_overflow_from_a_child_that_exits_on_its_own_is_stopped_without_a_number() {
    for code in [0, 1] {
        let dir = tempfile::tempdir().expect("tempdir");
        let shell = OwnedShell::new(&format!("{}; exit {code}", unterminated(FRAME_LIMIT + 1)));
        let pm = Arc::clone(&shell) as Arc<dyn ProcessManager>;
        let (handle, _cancel) = execute_in(dir.path(), &pm);
        let collected = collect(handle).await;
        assert_eq!(collected.error_message(), OVERFLOW, "exit {code}");
        assert_eq!(shell.by_number(), Vec::<String>::new(), "exit {code}");
    }
}

/// A child with nobody to ask (an exit signal with no owner, as the fakes
/// give) cannot be stopped without a number, and none is tried: the run fails
/// with the unconfirmed text once the bounded wait for its exit has passed, and
/// the child is left alone.
#[tokio::test]
async fn an_unowned_live_child_is_not_signalled_by_number_and_the_failure_says_so() {
    let pm = ScriptedProcessManager::new(
        Script::new()
            .stdout(vec![b'x'; FRAME_LIMIT + 1])
            .sleep_ms(60_000),
    );
    let handle = adapter(&pm).execute(run_params()).expect("execute");
    let pid = handle.pid;

    let started = std::time::Instant::now();
    let collected = collect(handle).await;
    // Bounded by the production settle bound, nowhere near a hang.
    assert!(started.elapsed() < std::time::Duration::from_secs(15));

    assert!(collected.events.is_empty());
    assert_eq!(
        collected.error_message(),
        "Claude stdout frame exceeded 1048576 bytes; the child could not be confirmed stopped"
    );
    let error = collected.error.as_ref().expect("failed");
    assert_eq!(error.kind, AdapterErrorKind::ProcessCrash);
    assert_eq!(error.exit_code, None);
    assert!(pm.killed().is_empty(), "{:?}", pm.killed());
    assert!(pm.killed_with_grace().is_empty());
    assert!(pm.is_alive(pid), "nothing was entitled to stop it");
}

/// Exactly at the limit with no LF is a frame like any other: nothing fails
/// until a byte is over it.
#[tokio::test]
async fn an_unterminated_frame_at_the_limit_is_delivered_at_end_of_stream() {
    let line = frame_of(FRAME_LIMIT, success_result());
    let collected = run(Script::new().stdout(line.into_bytes())).await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Done]);
}

/// Frames read before the oversized one are kept; the failure is still the
/// overflow, because everything after it is unknown.
#[tokio::test]
async fn frames_before_an_overflow_are_kept_and_the_overflow_still_fails_the_run() {
    let script = Script::lines([failed_result().to_string()])
        .stdout(vec![b'x'; FRAME_LIMIT + 1])
        .exit(0);
    let collected = run(script).await;
    assert_eq!(collected.kinds(), [AgentEventKind::Done]);
    assert_eq!(collected.error_message(), OVERFLOW);
}

/// A cancelled run is not reported as an overflow failure.
#[tokio::test]
async fn a_cancelled_run_is_not_reported_as_an_overflow() {
    let pm = ScriptedProcessManager::new(Script::new().stdout(vec![b'x'; FRAME_LIMIT + 1]).exit(0));
    let execute_params = run_params();
    execute_params.cancel.cancel();
    let handle = adapter(&pm).execute(execute_params).expect("execute");
    collect(handle).await.expect_ok();
}

/// Only Claude moved to the hard limit. The other adapters that share the
/// reader still truncate at 16 KiB and still do not fail on an oversized frame.
#[tokio::test]
async fn other_adapters_keep_the_shared_reader_and_its_truncation() {
    let oversized = vec![b'x'; 2 * FRAME_LIMIT];
    let pm = ScriptedProcessManager::new(Script::new().stdout(oversized.clone()).exit(0));
    let handle = CursorAdapter::new(Arc::clone(&pm) as Arc<dyn ProcessManager>)
        .with_clock(fixed_clock())
        .execute(params("p", "/tmp/cursor-ws"))
        .expect("execute");
    let collected = collect(handle).await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data.as_str().unwrap().len(), OLD_CAP);

    let pm = ScriptedProcessManager::new(Script::new().stdout(oversized).exit(0));
    let handle = CodexAdapter::new(Arc::clone(&pm) as Arc<dyn ProcessManager>)
        .with_clock(fixed_clock())
        .execute(params("p", "/tmp/codex-ws"))
        .expect("execute");
    let collected = collect(handle).await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data.as_str().unwrap().len(), OLD_CAP);
    assert!(pm.killed_with_grace().is_empty());
}

/// A Cursor result of the size Claude now accepts is still cut at 16 KiB:
/// moving the limit is Claude's alone.
#[tokio::test]
async fn cursor_still_truncates_a_frame_that_claude_accepts() {
    let line = frame_of(100_000, success_result());
    let pm = ScriptedProcessManager::new(Script::lines([&line]).exit(0));
    let handle = CursorAdapter::new(Arc::clone(&pm) as Arc<dyn ProcessManager>)
        .with_clock(fixed_clock())
        .execute(params("p", "/tmp/cursor-ws"))
        .expect("execute");
    let collected = collect(handle).await;
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data.as_str().unwrap().len(), OLD_CAP);
}

/// Pi has no frame limit at all: its transcript frame can be larger than
/// Claude's limit and still arrives whole.
#[tokio::test]
async fn pi_still_reads_a_frame_larger_than_claudes_limit_whole() {
    let text = "x".repeat(FRAME_LIMIT + FRAME_LIMIT / 2);
    let line = json!({
        "type": "agent_end",
        "messages": [{
            "role": "assistant",
            "content": [{ "type": "text", "text": text }],
            "usage": { "input": 10, "output": 4 },
        }],
    })
    .to_string();
    let pm = ScriptedProcessManager::new(Script::lines([line]));
    let handle = PiAdapter::new(Arc::clone(&pm) as Arc<dyn ProcessManager>)
        .with_clock(fixed_clock())
        .execute(params("p", "/tmp/pi-ws"))
        .expect("execute");
    let collected = collect(handle).await;
    assert_eq!(collected.last().kind, AgentEventKind::Done);
    assert_eq!(
        collected.last().data["result"]
            .as_str()
            .expect("result")
            .len(),
        text.len()
    );
}
