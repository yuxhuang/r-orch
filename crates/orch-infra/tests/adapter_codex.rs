//! Codex adapter tests.

mod support;

use std::sync::Arc;

use orch_core::adapter::{Adapter, AgentEventKind, ExecuteParams};
use orch_core::process::{DEFAULT_KILL_GRACE, ProcessManager, StdioMode};
use orch_core::usage::RunUsage;
use orch_domain::{AdapterErrorKind, AgentConfig, TokenUsage};
use orch_infra::adapters::CodexAdapter;
use serde_json::json;
use support::{
    STDIN_EOF_MARKER, Script, ScriptedProcessManager, collect, fixed_clock, params,
    with_system_prompt,
};

fn adapter(pm: &Arc<ScriptedProcessManager>) -> CodexAdapter {
    CodexAdapter::new(Arc::clone(pm) as Arc<dyn ProcessManager>).with_clock(fixed_clock())
}

fn run_params() -> ExecuteParams {
    params("codex prompt", "/tmp/codex-ws")
}

async fn run(script: Script) -> support::Collected {
    let pm = ScriptedProcessManager::new(script);
    let handle = adapter(&pm).execute(run_params()).expect("execute");
    collect(handle).await
}

#[test]
fn the_kind_is_codex() {
    assert_eq!(adapter(&ScriptedProcessManager::silent()).kind(), "codex");
}

#[tokio::test]
async fn spawns_codex_with_the_contract_argv_and_a_piped_stdin() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm).execute(run_params()).expect("execute");

    let record = pm.spawn_record();
    assert_eq!(record.command, "codex");
    assert_eq!(
        record.args,
        ["exec", "--json", "--sandbox", "danger-full-access", "-"]
    );
    assert_eq!(record.cwd, std::path::Path::new("/tmp/codex-ws"));
    assert_eq!(record.stdin, StdioMode::Pipe);
}

#[tokio::test]
async fn the_model_comes_before_the_stdin_marker() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm)
        .execute(support::with_config(
            run_params(),
            AgentConfig {
                model: Some("gpt-4".to_owned()),
                ..Default::default()
            },
        ))
        .expect("execute");

    let record = pm.spawn_record();
    assert_eq!(record.value_after("--model"), Some("gpt-4"));
    assert_eq!(record.last_arg(), "-");
}

#[tokio::test]
async fn writes_the_prompt_to_stdin_and_closes_it() {
    let pm = ScriptedProcessManager::new(Script::new().capturing_stdin().sleep_ms(200).exit(0));
    let handle = adapter(&pm).execute(run_params()).expect("execute");

    let captured = pm.stdin_capture().await.expect("stdin was written");
    assert_eq!(captured, format!("codex prompt{STDIN_EOF_MARKER}"));
    collect(handle).await.expect_ok();
}

#[tokio::test]
async fn the_system_prompt_is_prepended_on_stdin() {
    let pm = ScriptedProcessManager::new(Script::new().capturing_stdin().sleep_ms(200).exit(0));
    let handle = adapter(&pm)
        .execute(with_system_prompt(
            params("user task", "/tmp/codex-ws"),
            "system instructions",
        ))
        .expect("execute");

    assert_eq!(
        pm.stdin_capture().await.expect("stdin"),
        format!("system instructions\n\nuser task{STDIN_EOF_MARKER}")
    );
    collect(handle).await.expect_ok();
}

#[tokio::test]
async fn turn_completed_becomes_done_with_tokens() {
    let collected = run(Script::lines([
        json!({ "type": "turn.completed", "usage": { "input_tokens": 200, "output_tokens": 80 } })
            .to_string(),
    ]))
    .await;
    collected.expect_ok();
    assert_eq!(collected.kinds(), [AgentEventKind::Done]);
    assert_eq!(
        collected.first().tokens,
        Some(TokenUsage {
            input: 200,
            output: 80,
            reasoning: 0,
            total: 280,
            cache_read: 0,
            cache_write: 0,
        })
    );
    // An absent (or empty) `result` is omitted from the payload.
    assert_eq!(collected.first().data.get("result"), None);
}

#[tokio::test]
async fn turn_completed_keeps_a_non_empty_result_before_raw() {
    let collected = run(Script::lines([
        json!({ "type": "turn.completed", "result": "all done" }).to_string(),
    ]))
    .await;
    assert_eq!(
        serde_json::to_string(&collected.first().data).expect("json"),
        r#"{"result":"all done","raw":{"type":"turn.completed","result":"all done"}}"#
    );
}

#[tokio::test]
async fn turn_failed_becomes_an_error() {
    let collected = run(Script::lines([
        json!({ "type": "turn.failed", "error": "bad" }).to_string(),
    ]))
    .await;
    assert_eq!(collected.kinds(), [AgentEventKind::Error]);
    assert_eq!(collected.first().data["message"], json!("bad"));
    assert!(collected.first().error_kind.is_some());
}

#[tokio::test]
async fn lifecycle_noise_is_dropped() {
    let collected = run(Script::lines([
        json!({ "type": "thread.started" }).to_string(),
        json!({ "type": "turn.started" }).to_string(),
    ]))
    .await;
    collected.expect_ok();
    assert!(collected.events.is_empty());
}

#[tokio::test]
async fn an_agent_message_item_becomes_canonical_output() {
    let item = json!({ "id": "item_0", "type": "agent_message", "text": "hello" });
    let collected = run(Script::lines([
        json!({ "type": "item.completed", "item": item }).to_string(),
    ]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data["text"], json!("hello"));
    assert_eq!(collected.first().data["raw"], item);
}

#[tokio::test]
async fn an_empty_agent_message_is_dropped() {
    let collected = run(Script::lines([
        json!({ "type": "item.completed", "item": { "type": "agent_message", "text": "" } })
            .to_string(),
    ]))
    .await;
    assert!(collected.events.is_empty());
}

#[tokio::test]
async fn a_reasoning_item_is_dropped() {
    let collected = run(Script::lines([
        json!({ "type": "item.completed", "item": { "type": "reasoning", "text": "thinking" } })
            .to_string(),
    ]))
    .await;
    assert!(collected.events.is_empty());
}

#[tokio::test]
async fn a_command_execution_is_normalized_and_its_started_event_dropped() {
    let collected = run(Script::lines([
        json!({
            "type": "item.started",
            "item": { "type": "command_execution", "command": "ls", "status": "in_progress" },
        })
        .to_string(),
        json!({
            "type": "item.completed",
            "item": {
                "type": "command_execution",
                "command": "ls",
                "aggregated_output": "file.txt\n",
                "exit_code": 0,
            },
        })
        .to_string(),
    ]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::Command]);
    assert_eq!(collected.first().data["command"], json!("ls"));
    assert_eq!(collected.first().data["result"], json!("file.txt\n"));
}

#[tokio::test]
async fn a_file_change_item_extracts_its_paths() {
    let collected = run(Script::lines([json!({
        "type": "item.completed",
        "item": { "type": "file_change", "changes": [{ "path": "a.ts" }, { "path": "b.ts" }] },
    })
    .to_string()]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::FileChange]);
    assert_eq!(collected.first().data["paths"], json!(["a.ts", "b.ts"]));
}

#[tokio::test]
async fn a_tool_use_item_becomes_a_canonical_tool_call() {
    let collected = run(Script::lines([json!({
        "type": "item.completed",
        "item": { "type": "tool_use", "name": "search", "input": { "query": "orch" } },
    })
    .to_string()]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::ToolCall]);
    assert_eq!(collected.first().data["name"], json!("search"));
    assert_eq!(collected.first().data["input"], json!({ "query": "orch" }));
}

#[tokio::test]
async fn a_tool_use_item_without_a_name_falls_back_to_tool_then_the_item_type() {
    let collected = run(Script::lines([
        json!({ "type": "item.completed", "item": { "type": "tool_use", "tool": "grep" } })
            .to_string(),
        json!({ "type": "item.completed", "item": { "type": "mcp_tool_call" } }).to_string(),
    ]))
    .await;

    assert_eq!(collected.data()[0]["name"], json!("grep"));
    assert_eq!(collected.data()[1]["name"], json!("mcp_tool_call"));
}

#[tokio::test]
async fn a_web_search_item_becomes_a_tool_call_rather_than_text() {
    let collected = run(Script::lines([json!({
        "type": "item.completed",
        "item": {
            "id": "call_1",
            "type": "web_search",
            "query": "privacy preserving AI",
            "action": { "type": "search", "queries": ["privacy preserving AI"] },
        },
    })
    .to_string()]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::ToolCall]);
    assert_eq!(collected.first().data["name"], json!("web_search"));
    assert_eq!(
        collected.first().data["input"]["query"],
        json!("privacy preserving AI")
    );
}

#[tokio::test]
async fn an_error_item_becomes_an_error_event() {
    let collected = run(Script::lines([
        json!({ "type": "item.completed", "item": { "type": "error", "message": "oops" } })
            .to_string(),
    ]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::Error]);
    assert_eq!(collected.first().data["message"], json!("oops"));
    assert_eq!(
        collected.first().error_kind,
        Some(AdapterErrorKind::Unknown)
    );
}

#[tokio::test]
async fn an_unknown_item_type_falls_back_to_its_text() {
    let collected = run(Script::lines([
        json!({ "type": "item.completed", "item": { "type": "whatever", "content": "body" } })
            .to_string(),
        json!({ "type": "item.completed", "item": { "type": "whatever" } }).to_string(),
    ]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data["text"], json!("body"));
}

#[tokio::test]
async fn a_top_level_error_becomes_an_error_event() {
    let collected = run(Script::lines([
        json!({ "type": "error", "error": "fatal" }).to_string(),
    ]))
    .await;
    assert_eq!(collected.kinds(), [AgentEventKind::Error]);
    assert_eq!(collected.first().data["message"], json!("fatal"));
}

#[tokio::test]
async fn a_401_in_the_message_classifies_as_auth_failed() {
    let collected = run(Script::lines([
        json!({ "type": "error", "error": "HTTP 401 unauthorized" }).to_string(),
    ]))
    .await;
    assert_eq!(
        collected.first().error_kind,
        Some(AdapterErrorKind::AuthFailed)
    );
}

#[tokio::test]
async fn nested_provider_json_is_unwrapped_and_the_duplicate_is_suppressed() {
    let provider_error = json!({
        "type": "error",
        "status": 400,
        "error": {
            "type": "invalid_request_error",
            "message": "The 'gpt-5.6' model is not supported when using Codex with a ChatGPT account.",
        },
    })
    .to_string();

    let collected = run(Script::lines([
        json!({ "type": "error", "message": provider_error }).to_string(),
        json!({ "type": "turn.failed", "error": { "message": provider_error } }).to_string(),
    ]))
    .await;

    assert_eq!(collected.events.len(), 1);
    assert_eq!(collected.kinds(), [AgentEventKind::Error]);
    assert_eq!(
        collected.first().data["message"],
        json!("The 'gpt-5.6' model is not supported when using Codex with a ChatGPT account.")
    );
}

#[tokio::test]
async fn nested_provider_errors_keep_usage_corrections_and_restart_legacy_tokens_after_output() {
    let message = "Synthetic provider failure";
    let reported = json!({"input_tokens": 12, "output_tokens": 3, "cached_input_tokens": 4});
    let corrected = json!({"input_tokens": 12, "output_tokens": 0, "cacheWriteTokens": 0});
    let diagnostic = json!({
        "type": "error",
        "message": json!({"error": {"message": message}}).to_string(),
        "usage": reported,
    });
    let failed_turn = json!({
        "type": "turn.failed",
        "error": {"detail": json!({"reason": message}).to_string()},
        "usage": reported,
    });
    let correction = json!({
        "type": "turn.failed",
        "error": {"message": {"detail": message}},
        "usage": corrected,
    });
    let output = json!({
        "type": "item.completed",
        "item": {"type": "agent_message", "text": "Retrying the request"},
    });

    // Replay the same correction on both sides of the public output event.
    let collected = run(Script::lines(
        [
            &diagnostic,
            &failed_turn,
            &correction,
            &correction,
            &output,
            &correction,
        ]
        .map(|record| record.to_string()),
    ))
    .await;
    assert_eq!(collected.error_message(), message);
    assert_eq!(
        collected.kinds(),
        [
            AgentEventKind::Error,
            AgentEventKind::Error,
            AgentEventKind::Error,
            AgentEventKind::Output,
            AgentEventKind::Error,
        ]
    );

    let first_tokens = TokenUsage {
        input: 12,
        output: 3,
        total: 15,
        ..TokenUsage::default()
    };
    let fresh_tokens = TokenUsage {
        input: 12,
        total: 12,
        ..TokenUsage::default()
    };
    for (index, record, tokens) in [
        (0, &diagnostic, None),
        (1, &failed_turn, Some(first_tokens)),
        (2, &correction, None),
        (4, &correction, Some(fresh_tokens)),
    ] {
        let event = &collected.events[index];
        assert_eq!(event.data["message"], json!(message), "event {index}");
        assert_eq!(event.data["raw"]["type"], record["type"], "event {index}");
        assert_eq!(event.data["raw"]["usage"], record["usage"], "event {index}");
        assert_eq!(event.tokens, tokens, "event {index}");
    }
    assert_eq!(collected.events[3].data["text"], output["item"]["text"]);
    assert_eq!(collected.events[3].tokens, None);
}

#[tokio::test]
async fn the_error_dedup_resets_on_any_non_error_event() {
    let collected = run(Script::lines([
        json!({ "type": "error", "error": "same" }).to_string(),
        json!({ "type": "item.completed", "item": { "type": "agent_message", "text": "hi" } })
            .to_string(),
        json!({ "type": "error", "error": "same" }).to_string(),
    ]))
    .await;

    assert_eq!(
        collected.kinds(),
        [
            AgentEventKind::Error,
            AgentEventKind::Output,
            AgentEventKind::Error
        ]
    );
}

#[tokio::test]
async fn a_model_metadata_warning_stays_out_of_the_error_stream() {
    let collected = run(Script::lines([
        json!({
            "type": "item.completed",
            "item": {
                "id": "item_0",
                "type": "error",
                "message": "Model metadata for `gpt-5.6` not found. Defaulting to fallback metadata; this can degrade performance and cause issues.",
            },
        })
        .to_string(),
    ]))
    .await;

    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert!(
        collected.first().data["text"]
            .as_str()
            .expect("text")
            .starts_with("⚠ Model metadata for `gpt-5.6` not found"),
        "{:?}",
        collected.first().data["text"]
    );
}

#[tokio::test]
async fn a_model_metadata_warning_restarts_failure_dedup_and_preserves_usage() {
    use AgentEventKind::{Error, Output};

    let failure = json!({
        "type": "turn.failed",
        "error": {"message": "Synthetic provider failure"},
        "model": "test-original",
        "usage": {"input_tokens": 12, "output_tokens": 3},
    });
    // A top-level error record can carry usage even when it becomes Output.
    let warning = json!({
        "type": "error",
        "message": "Model metadata for `test-fallback` not found. Defaulting to fallback metadata; this can degrade performance and cause issues.",
        "model": "test-fallback",
        "usage": {"input_tokens": 21, "output_tokens": 0},
    });
    let original = RunUsage {
        model: Some("test-original".to_owned()),
        tokens_input: Some(12),
        tokens_output: Some(3),
        tokens_reasoning: None,
        tokens_cache_read: None,
        tokens_cache_write: None,
        adapter_version: None,
    };
    let fallback = RunUsage {
        model: Some("test-fallback".to_owned()),
        tokens_input: Some(21),
        tokens_output: Some(0),
        ..original.clone()
    };
    let records = [&failure, &failure, &warning, &failure];
    let prefixes: [(&[AgentEventKind], &RunUsage); 4] = [
        (&[Error], &original),
        (&[Error], &original),
        (&[Error, Output], &fallback),
        (&[Error, Output, Error], &original),
    ];

    let mut raw_usage = RunUsage::default();
    for (index, (record, (expected_kinds, expected_usage))) in
        records.into_iter().zip(prefixes).enumerate()
    {
        let prefix = index + 1;
        raw_usage.observe_output("codex", record);

        let collected = run(Script::lines(
            records[..prefix].iter().map(|record| record.to_string()),
        ))
        .await;
        assert_eq!(collected.error_message(), "Synthetic provider failure");

        let mut emitted_usage = RunUsage::default();
        for event in &collected.events {
            emitted_usage.observe_event("codex", event);
        }
        assert_eq!(&raw_usage, expected_usage, "raw usage at prefix {prefix}");
        assert_eq!(
            (collected.kinds().as_slice(), &emitted_usage),
            (expected_kinds, expected_usage),
            "event kinds and emitted usage at prefix {prefix}"
        );
        assert_eq!(emitted_usage, raw_usage, "folds at prefix {prefix}");
    }
}

#[tokio::test]
async fn an_unparseable_line_becomes_output() {
    let collected = run(Script::new().stdout("garbage\n")).await;
    assert_eq!(collected.kinds(), [AgentEventKind::Output]);
    assert_eq!(collected.first().data, json!("garbage"));
}

#[tokio::test]
async fn a_non_zero_exit_without_a_done_event_fails_the_run() {
    let collected = run(Script::new().exit(1)).await;
    assert_eq!(
        collected.error_message(),
        "Codex process exited with code 1"
    );
}

#[tokio::test]
async fn stop_kills_with_the_default_grace() {
    let pm = ScriptedProcessManager::silent();
    adapter(&pm).stop(7777).await.expect("stop");
    assert_eq!(pm.killed_with_grace(), [(7777, DEFAULT_KILL_GRACE)]);
}

#[tokio::test]
async fn the_version_probe_classifies_a_missing_binary() {
    let pm = ScriptedProcessManager::silent().without(&["codex"]);
    let result = adapter(&pm).test().await;
    assert!(!result.ok);
    assert_eq!(
        result.error.as_deref(),
        Some("Codex CLI not found. Install: npm i -g @openai/codex")
    );
    assert_eq!(result.error_kind, Some(AdapterErrorKind::SpawnFailed));
}

// ── T28: `execute_observing` (Amendment 6, ADR 0033) ──────────────────────

const FAILURE_3: &str = r#"{"type":"turn.failed","error":{"message":"synthetic provider failure"},"usage":{"input_tokens":3,"output_tokens":1}}"#;
const START_8: &str = r#"{"type":"turn.started","thread_id":"synthetic-thread","usage":{"input_tokens":8,"output_tokens":4}}"#;
const NESTED_9: &str = r#"{"type":"item.completed","item":{"type":"error","message":"synthetic nested failure","usage":{"input_tokens":9}}}"#;

/// What the collector would hold once the stream ended: the seed with the
/// feed's one final drain applied.
fn drained(feed: &orch_core::UsageFeed) -> RunUsage {
    let mut usage = RunUsage::default();
    feed.drain_into(&mut usage);
    usage
}

/// Run `lines` through `execute` and through `execute_observing`, on separate
/// children and a fixed clock, and return what each stream produced and what
/// the feed held at the end.
async fn both_ways(
    lines: &[&str],
    exit: i32,
) -> (support::Collected, support::Collected, RunUsage) {
    let script = || Script::lines(lines).exit(exit);
    let plain = {
        let pm = ScriptedProcessManager::new(script());
        collect(adapter(&pm).execute(run_params()).expect("execute")).await
    };
    let feed = orch_core::UsageFeed::new("codex");
    let observed = {
        let pm = ScriptedProcessManager::new(script());
        let handle = adapter(&pm)
            .execute_observing(run_params(), feed.clone())
            .expect("execute_observing");
        collect(handle).await
    };
    (plain, observed, drained(&feed))
}

fn assert_same_stream(plain: &support::Collected, observed: &support::Collected, what: &str) {
    assert_eq!(plain.events, observed.events, "{what}: emitted events");
    assert_eq!(plain.error, observed.error, "{what}: terminal error");
}

#[tokio::test]
async fn the_observing_launch_emits_what_the_plain_launch_emits() {
    // TV-8: every emission, error, token and kind, in order.
    let fixtures = |name: &str| -> Vec<String> {
        std::fs::read_to_string(support::fixture_dir("codex").join(name))
            .unwrap_or_else(|err| panic!("read {name}: {err}"))
            .lines()
            .map(str::to_owned)
            .collect()
    };
    let mut corpus = vec![
        fixtures("session.jsonl"),
        fixtures("duplicate-error.jsonl"),
        vec![FAILURE_3.into(), START_8.into(), FAILURE_3.into()],
        vec![START_8.into()],
        vec![
            FAILURE_3.into(),
            START_8.into(),
            FAILURE_3.replace("\"input_tokens\":3", "\"input_tokens\":5"),
        ],
        vec![
            NESTED_9.into(),
            START_8.into(),
            NESTED_9.into(),
            "not json at all".into(),
            String::new(),
            r#"{"type":"thread.started","usage":{"input_tokens":"x"}}"#.into(),
            r#"{"type":"item.completed","item":{"type":"agent_message","text":"hello"}}"#.into(),
        ],
    ];
    corpus.push(corpus.iter().flatten().cloned().collect());
    for (index, lines) in corpus.iter().enumerate() {
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
        for exit in [0, 1] {
            let (plain, observed, _) = both_ways(&lines, exit).await;
            assert_same_stream(&plain, &observed, &format!("corpus {index}, exit {exit}"));
        }
    }
}

#[tokio::test]
async fn the_feed_holds_what_the_parser_dropped_and_nothing_it_emitted() {
    // TV-1: failure 3, silent start 8, the same failure suppressed.
    let (plain, observed, usage) = both_ways(&[FAILURE_3, START_8, FAILURE_3], 0).await;
    assert_same_stream(&plain, &observed, "TV-1");
    assert_eq!(observed.kinds(), [AgentEventKind::Error]);
    // The dropped start and then the suppressed repeat, in stream order.
    assert_eq!(
        (usage.tokens_input, usage.tokens_output),
        (Some(3), Some(1)),
        "the suppressed failure restores 3 after the start"
    );

    // A start-only stream is silent, and its usage is the feed's alone.
    let (plain, observed, usage) = both_ways(&[START_8], 1).await;
    assert_same_stream(&plain, &observed, "start only");
    assert!(observed.events.is_empty());
    assert_eq!(
        (usage.tokens_input, usage.tokens_output),
        (Some(8), Some(4))
    );
}

#[tokio::test]
async fn an_emitted_record_never_reaches_the_feed() {
    // Failure, a start and an emitted message: the feed holds only the start.
    let message = r#"{"type":"item.completed","item":{"type":"agent_message","text":"hello"}}"#;
    let done = r#"{"type":"turn.completed","usage":{"input_tokens":50}}"#;
    let (_, observed, usage) = both_ways(&[FAILURE_3, START_8, message, done], 0).await;
    assert_eq!(
        observed.kinds(),
        [
            AgentEventKind::Error,
            AgentEventKind::Output,
            AgentEventKind::Done
        ]
    );
    assert_eq!(usage.tokens_input, Some(8), "not the emitted 3 or 50");
}

#[tokio::test]
async fn a_nested_error_item_is_never_fed_whatever_the_suppressed_twin_reports() {
    // M-c: emitted nested error 9, silent start 8, the identical nested repeat
    // (suppressed), EOF. One emission, and the feed holds 8: the nested item
    // looks like a top-level error to the usage fold, so feeding it gives 9.
    let (plain, observed, usage) = both_ways(&[NESTED_9, START_8, NESTED_9], 0).await;
    assert_same_stream(&plain, &observed, "M-c");
    assert_eq!(observed.kinds(), [AgentEventKind::Error]);
    assert_eq!(usage.tokens_input, Some(8));
}

#[tokio::test]
async fn invalid_and_unsupported_starts_leave_the_feed_empty() {
    // TV-6.
    let long_model = "m".repeat(64 * 1024 + 1);
    for line in [
        r#"{"type":"turn.started"}"#.to_owned(),
        r#"{"type":"turn.started","usage":{"input_tokens":"x"}}"#.to_owned(),
        r#"{"type":"turn.started","item":{"usage":{"input_tokens":8}}}"#.to_owned(),
        r#"{"type":"item.started","usage":{"input_tokens":8},"model":"synthetic-model"}"#
            .to_owned(),
        r#"{"type":"turn.started","model":"   "}"#.to_owned(),
        r#"{"type":"turn.started","model":"bad\u0007model"}"#.to_owned(),
        json!({"type": "turn.started", "model": long_model}).to_string(),
    ] {
        let (plain, observed, usage) = both_ways(&[&line], 0).await;
        assert_same_stream(&plain, &observed, &line);
        assert_eq!(usage, RunUsage::default(), "{line}");
    }
}

#[tokio::test]
async fn the_feed_records_a_model_and_partial_counts_from_a_start() {
    let (_, _, usage) = both_ways(
        &[r#"{"type":"thread.started","model":"synthetic-model-x"}"#],
        0,
    )
    .await;
    assert_eq!(
        usage,
        RunUsage {
            model: Some("synthetic-model-x".into()),
            ..RunUsage::default()
        }
    );
    let (_, _, usage) = both_ways(
        &[r#"{"type":"turn.started","usage":{"output_tokens":0,"cached_input_tokens":2}}"#],
        0,
    )
    .await;
    assert_eq!(
        (
            usage.tokens_input,
            usage.tokens_output,
            usage.tokens_cache_read,
            usage.model
        ),
        (None, Some(0), Some(2), None)
    );
}

#[tokio::test]
async fn a_truncated_line_after_a_start_keeps_the_start_and_the_baseline_fallback() {
    // TV-4 with legacy framing: failure 3, silent start 8, then a line the
    // reader truncates inside a string, then EOF. The fallback `Output` is the
    // baseline's, byte for byte, and the prior usage of 8 stays intact.
    let oversized = format!(
        r#"{{"type":"turn.completed","usage":{{"input_tokens":999}},"result":"{}"}}"#,
        "x".repeat(40_000)
    );
    let (plain, observed, usage) = both_ways(&[FAILURE_3, START_8, &oversized], 0).await;
    assert_same_stream(&plain, &observed, "truncation");
    assert_eq!(
        observed.kinds(),
        [AgentEventKind::Error, AgentEventKind::Output]
    );
    assert!(observed.events[1].data.is_string(), "the fallback fragment");
    assert_eq!(usage.tokens_input, Some(8));
}

// ── The default method, for every adapter that does not override it ───────

#[derive(Default)]
struct DelegationSpy {
    executed: std::sync::atomic::AtomicUsize,
    fail: bool,
}

#[async_trait::async_trait]
impl Adapter for DelegationSpy {
    fn kind(&self) -> &'static str {
        "spy"
    }

    async fn test(&self) -> orch_core::adapter::AdapterTestResult {
        orch_core::adapter::AdapterTestResult::ok("1")
    }

    fn execute(
        &self,
        _params: ExecuteParams,
    ) -> Result<orch_core::adapter::ExecuteHandle, orch_core::adapter::AdapterError> {
        self.executed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.fail {
            return Err(orch_core::adapter::AdapterError::new("spy failure", None));
        }
        Ok(orch_core::adapter::ExecuteHandle {
            pid: 4242,
            events: Box::pin(futures::stream::empty()),
        })
    }

    async fn stop(&self, _pid: u32) -> orch_core::Result<()> {
        Ok(())
    }
}

#[test]
fn the_default_observing_launch_calls_execute_once_and_leaves_the_feed_empty() {
    // M-g: bypassing the default's delegation reaches no `execute` at all.
    for fail in [false, true] {
        let spy = DelegationSpy {
            fail,
            ..DelegationSpy::default()
        };
        let feed = orch_core::UsageFeed::new("spy");
        let result = spy.execute_observing(run_params(), feed.clone());
        assert_eq!(spy.executed.load(std::sync::atomic::Ordering::SeqCst), 1);
        match result {
            Ok(handle) => assert!(!fail && handle.pid == 4242),
            Err(error) => assert!(fail && error.message == "spy failure"),
        }
        assert_eq!(drained(&feed), RunUsage::default());
    }
}

#[tokio::test]
async fn every_registered_adapter_launches_the_same_either_way_and_only_codex_feeds() {
    // TV-9: eight kinds, the same stream and terminal error through both entry
    // points; none but Codex may have anything in its feed.
    let lines = [
        START_8,
        FAILURE_3,
        "plain text",
        r#"{"type":"result","usage":{"input_tokens":7}}"#,
    ];
    for kind in orch_infra::adapters::registry::REGISTRATION_ORDER {
        let feed = orch_core::UsageFeed::new(kind);
        let launch = |observing: bool| {
            let feed = feed.clone();
            let pm = ScriptedProcessManager::new(Script::lines(lines));
            let registry = orch_infra::adapters::registry::build_registry_with_clock(
                Arc::clone(&pm) as Arc<dyn ProcessManager>,
                fixed_clock(),
            );
            async move {
                let adapter = registry.require(kind).expect("registered");
                let launched = if observing {
                    adapter.execute_observing(run_params(), feed)
                } else {
                    adapter.execute(run_params())
                };
                match launched {
                    Ok(handle) => {
                        let pid_is_set = handle.pid != 0;
                        let collected = collect(handle).await;
                        (pid_is_set, Some(collected.events), collected.error)
                    }
                    Err(error) => (false, None, Some(error)),
                }
            }
        };
        let plain = launch(false).await;
        let observed = launch(true).await;
        assert_eq!(plain, observed, "{kind}");
        if kind != "codex" {
            assert_eq!(drained(&feed), RunUsage::default(), "{kind}");
        }
    }
}
