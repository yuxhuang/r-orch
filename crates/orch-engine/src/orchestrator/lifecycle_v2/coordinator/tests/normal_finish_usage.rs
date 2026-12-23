//! What a run durably keeps when it finishes normally: its CLI ran to its own
//! end and either succeeded or reported a failure (spec R86 and R87, issue
//! 123).
//!
//! Each case drives the real native coordinator over a synthetic executable
//! named after the adapter's CLI, on the file and the SQLite stores, and reads
//! the run back after the finish, after a replay of the same dispatch key and
//! from reopened storage. No finish is built by hand and no real agent CLI
//! runs.
//!
//! The CLI version is unknown in every case: run accounting starts no version
//! probe. Interrupted, cancelled, pre-spawn, remote and recovered runs are not
//! covered here.

use super::interrupted_usage::{BACKENDS, REPORTED, REQUESTED, Seen, charged, counters, run_once};
use super::*;

/// Counted, explicit zero and unknown stay three different things.
const COUNTS: [Option<i64>; 5] = [Some(17), Some(0), None, Some(4), None];
const CHARGED: [Option<u64>; 5] = [Some(17), Some(0), None, Some(4), None];

/// One synthetic CLI script and what its run must keep.
struct Case {
    adapter: &'static str,
    command: &'static str,
    body: String,
    error: Option<&'static str>,
    exit_code: i32,
    check_events: fn(&str, &[SequencedEvent]),
}

/// Prints each record on its own stdout line, then exits with `code`. A CLI
/// that takes its prompt on stdin drains it first.
fn script(adapter: &str, records: &[&str], code: i32) -> String {
    let mut body = match adapter {
        "claude" | "codex" => "/bin/cat >/dev/null\n".to_owned(),
        _ => String::new(),
    };
    for record in records {
        body.push_str(&format!("printf '%s\\n' '{record}'\n"));
    }
    body.push_str(&format!("exit {code}"));
    body
}

fn case(adapter: &'static str, records: &[&str], code: i32, error: Option<&'static str>) -> Case {
    Case {
        adapter,
        command: if adapter == "cursor" {
            "cursor-agent"
        } else {
            adapter
        },
        body: script(adapter, records, code),
        error,
        exit_code: code,
        check_events: |_, _| {},
    }
}

/// Runs `case` on both stores and checks everything but the counters and the
/// model, which the caller names.
async fn keeps(case: &Case, counts: [Option<i64>; 5], total: [Option<u64>; 5], model: &str) {
    for kind in BACKENDS {
        let at = format!("{kind}/{}/{:?}", case.adapter, case.error);
        let Seen {
            settled,
            replayed,
            reopened,
            exit,
        } = run_once(kind, case.adapter, case.command, &case.body).await;
        let status = match case.error {
            None => RunStatus::Succeeded,
            Some(_) => RunStatus::Failed,
        };
        assert_eq!(
            exit,
            orch_core::process::ExitOutcome {
                code: Some(case.exit_code),
                signal: None,
            },
            "{at}: child exit"
        );
        assert_eq!(settled.status, status, "{at}: {:?}", settled.error);
        assert_eq!(settled.error.as_deref(), case.error, "{at}: diagnostic");
        let usage = settled
            .usage
            .clone()
            .unwrap_or_else(|| panic!("{at}: no usage was recorded"));
        assert_eq!(counters(&usage), counts, "{at}");
        assert_eq!(usage.model.as_deref(), Some(model), "{at}");
        assert_eq!(usage.adapter_version, None, "{at}: nothing was probed");
        assert_eq!(settled.leases, 0, "{at}: the finish released the claim");
        assert!(!settled.second_run, "{at}: a second run appeared");
        assert_eq!(settled.totals.runs, 1, "{at}");
        assert_eq!(charged(&settled.totals), total, "{at}");
        assert_eq!(replayed, settled, "{at}: the replay changed a record");
        assert_eq!(reopened, settled, "{at}: the reopen changed a record");
        (case.check_events)(&at, &reopened.events);
    }
}

/// Every report is printed twice, and Claude and Cursor report a smaller
/// snapshot first: a later snapshot replaces, it never adds.
#[tokio::test]
async fn a_successful_run_keeps_the_reported_usage_once() {
    const EARLY: &str = r#"{"type":"assistant","message":{"role":"assistant","content":[],"model":"synthetic-reported-model","usage":{"input_tokens":3}}}"#;
    const RESULT: &str = r#"{"type":"result","subtype":"success","usage":{"input_tokens":17,"output_tokens":0,"cache_read_input_tokens":4}}"#;
    const CODEX: &str = r#"{"type":"turn.completed","model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cached_input_tokens":4}}"#;
    const OPENCODE: &str = r#"{"type":"step_finish","part":{"type":"step-finish","reason":"stop","model":"synthetic-reported-model","tokens":{"input":17,"output":0,"cache":{"read":4}}}}"#;
    const PI_MESSAGE: &str = r#"{"type":"message_end","message":{"role":"assistant","content":[],"model":"synthetic-reported-model","usage":{"input":17,"output":0,"cacheRead":4}}}"#;
    const PI_TURN: &str = r#"{"type":"turn_end","message":{"role":"assistant","content":[],"model":"synthetic-reported-model","usage":{"input":17,"output":0,"cacheRead":4}}}"#;
    const PI_END: &str = r#"{"type":"agent_end","messages":[{"role":"assistant","content":[],"model":"synthetic-reported-model","stopReason":"stop","usage":{"input":17,"output":0,"cacheRead":4}}]}"#;
    const GROK: &str = r#"{"type":"end","model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cache_read_input_tokens":4}}"#;
    for case in [
        case("claude", &[EARLY, RESULT, RESULT], 0, None),
        case("cursor", &[EARLY, RESULT, RESULT], 0, None),
        case("codex", &[CODEX, CODEX], 0, None),
        case("opencode", &[OPENCODE, OPENCODE], 0, None),
        case("pi", &[PI_MESSAGE, PI_TURN, PI_END], 0, None),
        case("grok", &[GROK, GROK], 0, None),
    ] {
        keeps(&case, COUNTS, CHARGED, REPORTED).await;
    }
}

const FIRST_CODEX_ERROR: &str = r#"{"type":"turn.failed","error":{"message":"synthetic failure","detail":"first provider diagnostic"},"model":"synthetic-reported-model","usage":{"input_tokens":3}}"#;
const REPEATED_CODEX_ERROR: &str = r#"{"type":"turn.failed","error":{"message":"synthetic failure","detail":"repeated provider diagnostic"},"model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cached_input_tokens":4}}"#;

fn keeps_first_codex_error(at: &str, events: &[SequencedEvent]) {
    let first = events
        .iter()
        .find(|row| row.event.event_type == orch_domain::RunEventType::Error)
        .unwrap_or_else(|| panic!("{at}: no retained error event"));
    assert_eq!(first.event.data["message"], "synthetic failure", "{at}");
    assert_eq!(
        first.event.data["raw"],
        serde_json::from_str::<serde_json::Value>(FIRST_CODEX_ERROR).unwrap(),
        "{at}: first raw provider diagnostic"
    );
}

/// Usage stays with the run when the CLI reports failure. OpenCode and Grok
/// also exit nonzero here, which exercises their exit fallback.
#[tokio::test]
async fn a_reported_failure_keeps_the_reported_usage_once() {
    const CLAUDE_EARLY: &str = r#"{"type":"assistant","message":{"role":"assistant","content":[],"model":"synthetic-reported-model","usage":{"input_tokens":3}}}"#;
    const CLAUDE: &str = r#"{"type":"result","subtype":"error_during_execution","is_error":true,"usage":{"input_tokens":17,"output_tokens":0,"cache_read_input_tokens":4}}"#;
    const CURSOR: &str = r#"{"type":"assistant","message":{"role":"assistant","content":[],"model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cache_read_input_tokens":4}}}"#;
    const CURSOR_ERROR: &str = r#"{"type":"error","error":{"message":"synthetic failure"}}"#;
    const OPENCODE: &str = r#"{"type":"step_finish","part":{"type":"step-finish","reason":"error","error":"synthetic failure","model":"synthetic-reported-model","tokens":{"input":17,"output":0,"cache":{"read":4}}}}"#;
    const PI: &str = r#"{"type":"agent_end","messages":[{"role":"assistant","content":[],"model":"synthetic-reported-model","stopReason":"error","errorMessage":"synthetic failure","usage":{"input":17,"output":0,"cacheRead":4}}]}"#;
    const GROK: &str = r#"{"type":"error","data":"synthetic failure","model":"synthetic-reported-model","usage":{"input_tokens":17,"output_tokens":0,"cache_read_input_tokens":4}}"#;
    let codex_errors = [
        FIRST_CODEX_ERROR,
        REPEATED_CODEX_ERROR,
        REPEATED_CODEX_ERROR,
    ];
    for case in [
        case(
            "claude",
            &[CLAUDE_EARLY, CLAUDE, CLAUDE],
            0,
            Some("Claude reported a failed result (subtype: error_during_execution)"),
        ),
        case(
            "cursor",
            &[CURSOR, CURSOR, CURSOR_ERROR],
            0,
            Some("synthetic failure"),
        ),
        Case {
            check_events: keeps_first_codex_error,
            ..case("codex", &codex_errors, 0, Some("synthetic failure"))
        },
        Case {
            check_events: keeps_first_codex_error,
            ..case(
                "codex",
                &codex_errors,
                1,
                Some("Codex process exited with code 1"),
            )
        },
        case(
            "opencode",
            &[OPENCODE, OPENCODE],
            1,
            Some("OpenCode process exited with code 1"),
        ),
        case("pi", &[PI], 0, Some("synthetic failure")),
        case(
            "grok",
            &[GROK, GROK],
            1,
            Some("Grok process exited with code 1"),
        ),
    ] {
        keeps(&case, COUNTS, CHARGED, REPORTED).await;
    }
}

fn keeps_codex_starts_silent(at: &str, events: &[SequencedEvent]) {
    fn provider_type(row: &SequencedEvent) -> Option<&str> {
        let data = &row.event.data;
        data["raw"]["type"].as_str().or(data["type"].as_str())
    }

    assert!(
        events.iter().any(|row| {
            row.event.event_type == orch_domain::RunEventType::Done
                && provider_type(row) == Some("turn.completed")
        }),
        "{at}: no retained Codex completion"
    );
    for start in ["thread.started", "turn.started"] {
        assert!(
            events.iter().all(|row| provider_type(row) != Some(start)),
            "{at}: retained Codex {start} event"
        );
    }
}

/// Nothing reported: the requested model stands, every counter is unknown and
/// no total appears. Codex names a model and counts only on its start records,
/// which this path does not read (issue 887).
#[tokio::test]
async fn an_unreported_usage_stays_unknown_and_charges_nothing() {
    const DONE: &str = r#"{"type":"result","subtype":"success"}"#;
    const THREAD: &str = r#"{"type":"thread.started","thread_id":"synthetic","model":"ignored-start","usage":{"input_tokens":999}}"#;
    const TURN: &str =
        r#"{"type":"turn.started","model":"ignored-start","usage":{"output_tokens":999}}"#;
    const CODEX: &str = r#"{"type":"turn.completed"}"#;
    const OPENCODE: &str =
        r#"{"type":"step_finish","part":{"type":"step-finish","reason":"stop"}}"#;
    const PI: &str = r#"{"type":"agent_end","messages":[{"role":"assistant","content":[],"stopReason":"stop"}]}"#;
    const GROK: &str = r#"{"type":"end"}"#;
    for case in [
        case("claude", &[DONE], 0, None),
        case("cursor", &[DONE], 0, None),
        Case {
            check_events: keeps_codex_starts_silent,
            ..case("codex", &[THREAD, TURN, CODEX], 0, None)
        },
        case("opencode", &[OPENCODE], 0, None),
        case("pi", &[PI], 0, None),
        case("grok", &[GROK], 0, None),
    ] {
        keeps(&case, [None; 5], [None; 5], REQUESTED).await;
    }
}
