//! Partial usage reported by each remaining local adapter survives interruption
//! on the file and SQLite stores (R86, R87).

use super::*;

const ASSISTANT: &str = r#"{"type":"assistant","message":{"role":"assistant","content":[],"model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cache_read_input_tokens":4}}}"#;
const OPENCODE_STEP: &str = r#"{"type":"step_finish","part":{"reason":"tool-calls","model":"synthetic-reported-model","tokens":{"input":17,"output":0,"cache":{"read":4}}}}"#;
const CODEX_FAILURE: &str = r#"{"type":"turn.failed","error":{"message":"synthetic provider failure"},"model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cached_input_tokens":4}}"#;
const GROK_FAILURE: &str = r#"{"type":"error","data":"synthetic provider failure","model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cache_read_input_tokens":4}}"#;
const CODEX_START: &str = r#"{"type":"turn.started","model":"synthetic-ignored-model","usage":{"input_tokens":999,"output_tokens":999,"cached_input_tokens":999}}"#;
const CLAUDE_TOOL: &str = r#"{"type":"tool_use","name":"synthetic-tool","input":{},"usage":{"input_tokens":999,"output_tokens":999,"cache_read_input_tokens":999}}"#;
const COUNTS: [Option<i64>; 5] = [Some(17), Some(0), None, Some(4), None];

#[derive(Debug, PartialEq)]
struct Accounting {
    usage: Option<orch_core::RunUsage>,
    runs: u64,
    totals: [Option<u64>; 5],
}

fn expected(interrupt: Interrupt, model: &str, counts: [Option<i64>; 5]) -> Accounting {
    // R36 permits the finish after task cancel to update only the run.
    let (runs, totals) = if interrupt == Interrupt::Cancel {
        (0, [None; 5])
    } else {
        (1, counts.map(|count| count.map(i64::unsigned_abs)))
    };
    Accounting {
        usage: Some(orch_core::RunUsage {
            tokens_input: counts[0],
            tokens_output: counts[1],
            tokens_reasoning: counts[2],
            tokens_cache_read: counts[3],
            tokens_cache_write: counts[4],
            model: Some(model.to_owned()),
            adapter_version: None,
        }),
        runs,
        totals,
    }
}

async fn interrupt_child(
    kind: &str,
    interrupt: Interrupt,
    adapter: &str,
    records: &[&str],
) -> Accounting {
    let command = if adapter == "cursor" {
        "cursor-agent"
    } else {
        adapter
    };
    let mut body = match adapter {
        "claude" | "codex" => "/bin/cat >/dev/null\n".to_owned(),
        _ => String::new(),
    };
    for record in records {
        body.push_str(&format!("printf '%s\\n' '{record}'\n"));
    }
    let up = serde_json::json!({"type": "synthetic", "text": UP});
    // Keep the fixture alive until interrupted, with removal of its own
    // directory as a fallback.
    body.push_str(&format!(
        "printf '%s\\n' '{up}'\nwhile [ -f \"$0\" ]; do /bin/sleep 0.02; done"
    ));

    let label = format!("{kind} {interrupt:?} {adapter}");
    let Seen {
        settled,
        replayed,
        reopened,
        exit,
    } = run_with_attempts(kind, adapter, command, &body, 1, interrupt).await;
    assert!(
        settled.events.iter().any(is_up),
        "{label}: the child did not reach the marker after its report"
    );
    assert!(
        exit.signal.is_some(),
        "{label}: the child was not interrupted: {exit:?}"
    );
    let (status, error) = match interrupt {
        Interrupt::Stall => (RunStatus::Failed, Some("Agent stalled (no events)")),
        Interrupt::Timeout => (RunStatus::TimedOut, Some("Agent execution timed out")),
        Interrupt::Stop | Interrupt::Cancel => (RunStatus::Cancelled, None),
        _ => unreachable!("the adapter cases use stall, timeout, stop or task cancel"),
    };
    assert_eq!(settled.status, status, "{label}: {:?}", settled.error);
    if matches!(interrupt, Interrupt::Stop | Interrupt::Cancel)
        && (records.contains(&CODEX_FAILURE) || records.contains(&GROK_FAILURE))
    {
        eprintln!("{label}: stored error {:?}", settled.error);
    } else {
        assert_eq!(settled.error.as_deref(), error, "{label}");
    }
    assert_eq!(settled.leases, 0, "{label}");
    assert!(!settled.second_run, "{label}: replay created another run");
    assert_eq!(replayed, settled, "{label}: replay changed a record");
    assert_eq!(reopened, settled, "{label}: reopen changed a record");
    Accounting {
        usage: settled.usage,
        runs: settled.totals.runs,
        totals: charged(&settled.totals),
    }
}

async fn keeps_each_adapters_usage(kind: &str, interrupt: Interrupt) {
    let mut actual = Vec::new();
    for (adapter, report) in [
        ("claude", ASSISTANT),
        ("cursor", ASSISTANT),
        ("opencode", OPENCODE_STEP),
        ("codex", CODEX_FAILURE),
        ("grok", GROK_FAILURE),
    ] {
        actual.push((
            adapter,
            interrupt_child(kind, interrupt, adapter, &[report]).await,
        ));
    }
    // Read every adapter's accounting before asserting so a single failure
    // identifies all adapters affected by a changed usage rule.
    let expected: Vec<_> = actual
        .iter()
        .map(|(adapter, _)| (*adapter, expected(interrupt, REPORTED, COUNTS)))
        .collect();
    assert_eq!(actual, expected, "{kind} {interrupt:?}");
}

async fn keeps_usage_through_stop(kind: &str) {
    let stop = Interrupt::Stop;
    keeps_each_adapters_usage(kind, stop).await;
    assert_eq!(
        interrupt_child(kind, stop, "claude", &[]).await,
        expected(stop, REQUESTED, [None; 5]),
        "{kind}: no report leaves all counts unknown"
    );
    assert_eq!(
        interrupt_child(kind, stop, "codex", &[CODEX_START]).await,
        expected(stop, REQUESTED, [None; 5]),
        "{kind}: a silent Codex start supplies no usage"
    );
    assert_eq!(
        interrupt_child(kind, stop, "claude", &[ASSISTANT, CLAUDE_TOOL]).await,
        expected(stop, REPORTED, COUNTS),
        "{kind}: tool usage cannot replace the assistant's usage"
    );
}

#[tokio::test]
async fn a_stalled_run_keeps_each_adapters_usage_file() {
    keeps_each_adapters_usage("file", Interrupt::Stall).await;
}

#[tokio::test]
async fn a_stalled_run_keeps_each_adapters_usage_sqlite() {
    keeps_each_adapters_usage("sqlite", Interrupt::Stall).await;
}

#[tokio::test]
async fn a_timed_out_run_keeps_each_adapters_usage_file() {
    keeps_each_adapters_usage("file", Interrupt::Timeout).await;
}

#[tokio::test]
async fn a_timed_out_run_keeps_each_adapters_usage_sqlite() {
    keeps_each_adapters_usage("sqlite", Interrupt::Timeout).await;
}

#[tokio::test]
async fn a_stopped_run_keeps_each_adapters_usage_file() {
    keeps_usage_through_stop("file").await;
}

#[tokio::test]
async fn a_stopped_run_keeps_each_adapters_usage_sqlite() {
    keeps_usage_through_stop("sqlite").await;
}

#[tokio::test]
async fn a_cancelled_task_keeps_each_adapters_usage_file() {
    keeps_each_adapters_usage("file", Interrupt::Cancel).await;
}

#[tokio::test]
async fn a_cancelled_task_keeps_each_adapters_usage_sqlite() {
    keeps_each_adapters_usage("sqlite", Interrupt::Cancel).await;
}
