//! D3-9 / D3-10 — retry-evidence recovery through the *real* `orch` binary.
//!
//! A failed run's stored event log is the only place the decisive clue lives
//! once eco mode clips the previous output. The failed runs and their event
//! logs are invented 1.0 records, imported into the database the daemon is
//! then given, since no operation of 1.1 stores a chosen event. These tests
//! check, end to end and with no real AI CLI, that:
//!
//! * `orch --json logs FAILED_RUN_ID` returns exactly the last 50 stored
//!   events, in stored order, whatever the file size or chunk boundaries;
//! * applying the documented extraction rules to *that CLI output* reproduces,
//!   byte for byte, the previous output the normal-mode prompt carries;
//! * the eco prompt names the same failed run the evidence came from (not a
//!   later or earlier one) and requires the fetch before acting;
//! * the task / list JSON views deliberately do not carry the clue.
//!
//! The oracle (`expected_previous_output`) is written from design-v3 D3, not
//! taken from the implementation.

mod e747_import;
mod token_eco_support;

use orch_core::test_support::make_task;
use orch_domain::{Run, RunStatus, Task, TaskStatus};
use orch_proto::{bounded::Id, ops::args::TaskGetArgs};
use serde_json::{Value, json};
use token_eco_support::{Reader, Sandbox, new_reader};

const CLUE: &str = "DECISIVE-CLUE-7f3a";
const EARLY_CLUE: &str = "EARLY-OUTSIDE-WINDOW-91bc";

/// Stored events, oldest first. 60 events, ~190 KiB: more than one 64 KiB read
/// chunk, so the tail reader crosses chunk boundaries with multi-byte text in
/// the window.
fn stored_events() -> Vec<Value> {
    let mut events = Vec::new();
    for i in 0..60usize {
        let ts = format!("2026-10-23T01:00:{i:02}.000Z");
        let (kind, data): (&str, Value) = match i {
            // Outside the 50-event window.
            3 => ("agent_output", json!(format!("{EARLY_CLUE} early line"))),
            // Inside the window, ~35 events from the tail, clue after char 80.
            25 => ("agent_output", json!(format!("{}{CLUE}", "x".repeat(100)))),
            // Non-string payloads are compact JSON in the previous output.
            30 => (
                "agent_output",
                json!({"tool": "read", "path": "a/b.rs", "n": 3}),
            ),
            33 => ("error", json!({"code": 17, "retryable": false})),
            34 => ("agent_output", json!(7)),
            35 => ("agent_output", json!(["a", 1, null, true])),
            36 => ("agent_output", Value::Null),
            // Types that never enter the previous output.
            40 => ("tool_call", json!("tool_call payload must not appear")),
            41 => (
                "file_changed",
                json!("file_changed payload must not appear"),
            ),
            50 => ("done", json!("done payload must not appear")),
            // Multi-byte text straddling chunk boundaries somewhere in the file.
            45 => ("agent_output", json!("héllo — 日本語 😀 end")),
            46 => ("error", json!("two\nlines and trailing space ")),
            // Bulk: 4 KiB of text per event so the file spans several chunks.
            _ => (
                "agent_output",
                json!(format!("bulk {i} {}", "é日😀".repeat(500))),
            ),
        };
        events.push(json!({"timestamp": ts, "type": kind, "data": data}));
    }
    events
}

/// design-v3 D3: from the last 50 stored events keep `agent_output` and
/// `error`; string data literal, anything else compact JSON; join with "\n".
fn expected_previous_output(window: &[Value]) -> String {
    window
        .iter()
        .filter(|e| matches!(e["type"].as_str(), Some("agent_output" | "error")))
        .map(|e| match &e["data"] {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// One event per line, as 1.0 appended them to `runs/<run>.jsonl`.
fn jsonl(events: &[Value]) -> String {
    events.iter().map(|e| format!("{e}\n")).collect()
}

struct Scenario {
    sb: Sandbox,
    task: String,
    /// Run ids of the failed runs, oldest first.
    failed: Vec<String>,
    retry_agent: String,
}

fn runs_of(sb: &Sandbox, reader: &Reader, task: &str) -> Vec<Value> {
    let out = sb.run(reader, &["--json", "logs", "--task", task], None);
    assert!(out.ok(), "logs --task failed: {}", out.all());
    let mut runs: Vec<Value> = serde_json::from_str(&out.stdout).expect("runs json");
    runs.sort_by(|a, b| a["started_at"].as_str().cmp(&b["started_at"].as_str()));
    runs
}

/// What `init` wrote that these cases depend on, with the back-off `new_owned`
/// set.
const CONFIG: &str = "project:\n  name: proj\nscheduling:\n  retry_base_delay_ms: 1\n";
const FAILING: &str = "agt_failing";
const RETRIER: &str = "agt_retrier";
const TASK: &str = "tsk_flaky";
const RUN_ERROR: &str = "Process exited with code 3";

/// `failures` failed runs of one task waiting for its retry, each with the
/// event log `body_for(index)` gives (none leaves the run without one). Then
/// the task is reassigned to a recording codex agent ready for that retry.
fn scenario_with(
    mode: &str,
    failures: u32,
    body_for: impl Fn(usize) -> Option<String>,
) -> Scenario {
    let new = new_reader();
    // Not `init`: the destination database has to be the import's own.
    let mut sb = Sandbox::new_with_init_args(&new, &["--version"]);
    let legacy = sb.root();
    let mut config = CONFIG.to_owned();
    if mode != "normal" {
        config.push_str(&format!("defaults:\n  agent:\n    prompt_mode: {mode}\n"));
    }
    e747_import::write_config(&legacy, &config);
    for agent in [
        e747_import::legacy_agent(FAILING, "Failing", "shell", None, None),
        e747_import::legacy_agent(RETRIER, "Retrier", "codex", Some("gpt-6.1-sol"), None),
    ] {
        e747_import::write_record(&legacy, "agents", &agent.id, &agent);
    }
    let task = Task {
        id: TASK.into(),
        title: "flaky job".into(),
        status: TaskStatus::Retrying,
        attempts: failures,
        max_attempts: failures + 2,
        assignee: Some(FAILING.into()),
        ..make_task()
    };
    e747_import::write_record(&legacy, "tasks", TASK, &task);
    let workspace = sb.project.to_str().expect("utf-8 project path").to_owned();
    let mut failed = Vec::new();
    for n in 0..failures {
        let id = format!("run_failed_{n:02}");
        let run = Run {
            id: id.clone(),
            task_id: TASK.into(),
            agent_id: FAILING.into(),
            attempt: n + 1,
            status: RunStatus::Failed,
            started_at: format!("2026-10-23T00:{n:02}:00.000Z"),
            finished_at: Some(format!("2026-10-23T00:{n:02}:30.000Z")),
            workspace_path: workspace.clone(),
            prompt: "invented".into(),
            pid: None,
            process_start: None,
            error: Some(RUN_ERROR.into()),
            error_kind: None,
            tokens: None,
        };
        e747_import::write_file(
            &legacy,
            &format!("runs/{id}.json"),
            serde_json::to_vec(&run).expect("an invented 1.0 run"),
        );
        if let Some(body) = body_for(n as usize) {
            e747_import::write_file(&legacy, &format!("runs/{id}.jsonl"), body);
        }
        failed.push(id);
    }
    let waiting = json!({
        "version": 1, "onboardingCompleted": true, "running": {}, "claimed": [],
        "retry_queue": [{
            "task_id": TASK, "attempt": failures,
            "due_at": "2025-01-01T00:00:00.000Z", "error": RUN_ERROR,
        }],
    });
    e747_import::write_file(&legacy, "state.json", waiting.to_string());
    let scratch = sb.project.parent().and_then(|dir| dir.to_str());
    let out = sb.run_env(
        &new,
        // `--yes`: the agents hold an automatic approval policy.
        &["--json", "import", "--from", &workspace, "--yes"],
        None,
        &[("TMPDIR", scratch.expect("a scratch directory"))],
    );
    e747_import::assert_import_complete(
        out.ok(),
        out.stdout.as_bytes(),
        e747_import::Completion::Preapproved,
        &out.all(),
    );
    sb.start_daemon("2.1.2");

    // The imported state, read back before anything acts on it.
    let waiting = sb.client(async |client| {
        client
            .task_get(TaskGetArgs {
                id: Id::new(TASK).expect("task id"),
            })
            .await
            .expect("versioned task")
    });
    assert_eq!(waiting.entity.status, TaskStatus::Retrying);
    assert_eq!(waiting.entity.attempts, failures);
    assert_eq!(waiting.entity.assignee.as_deref(), Some(FAILING));
    let stored: Vec<_> = runs_of(&sb, &new, TASK)
        .iter()
        .map(|run| (run["id"].clone(), run["status"].clone()))
        .collect();
    let written: Vec<_> = failed
        .iter()
        .map(|id| (json!(id), json!("failed")))
        .collect();
    assert_eq!(stored, written, "imported runs");

    let assign = sb.run(&new, &["task", "assign", TASK, RETRIER], None);
    assert!(assign.ok(), "assign: {}", assign.all());
    Scenario {
        sb,
        task: TASK.to_owned(),
        failed,
        retry_agent: RETRIER.to_owned(),
    }
}

fn scenario(mode: &str, failures: u32, events_for: impl Fn(usize) -> Vec<Value>) -> Scenario {
    scenario_with(mode, failures, |n| Some(jsonl(&events_for(n))))
}

fn dispatch_retry(s: &Scenario) -> String {
    let new = new_reader();
    let out = s.sb.run(&new, &["run", &s.task], None);
    assert!(out.ok(), "retry dispatch failed: {}", out.all());
    s.sb.recorded_stdin("codex", 0)
        .expect("the retry agent received a prompt")
}

/// The first `**Error:**` section of the prompt, the output fence that follows
/// and nothing else: what the agent actually sees as "previous output".
fn normal_previous_output(prompt: &str) -> String {
    let after = prompt
        .split("**Last output:**\n```\n")
        .nth(1)
        .expect("normal prompt has a Last output fence");
    let (output, _) = after.split_once("\n```\n").expect("fence closes");
    output.to_owned()
}

#[test]
fn logs_by_run_id_returns_exactly_the_last_fifty_stored_events_in_order() {
    let events = stored_events();
    let s = scenario("normal", 1, |_| events.clone());
    let out =
        s.sb.run(&new_reader(), &["--json", "logs", &s.failed[0]], None);
    assert!(out.ok(), "{}", out.all());
    let got: Vec<Value> = serde_json::from_str(&out.stdout).unwrap();
    assert_eq!(
        got,
        events[10..].to_vec(),
        "the window is not the last 50 stored events, in stored order"
    );
}

#[test]
fn the_documented_extraction_of_the_cli_output_equals_the_normal_mode_previous_output_byte_for_byte()
 {
    let events = stored_events();
    let s = scenario("normal", 1, |_| events.clone());
    let cli: Vec<Value> = serde_json::from_str(
        &s.sb
            .run(&new_reader(), &["--json", "logs", &s.failed[0]], None)
            .stdout,
    )
    .unwrap();
    let from_cli = expected_previous_output(&cli);

    let prompt = dispatch_retry(&s);
    let in_prompt = normal_previous_output(&prompt);
    assert_eq!(
        in_prompt, from_cli,
        "extraction from `orch --json logs` differs from the normal retry output"
    );
    assert_eq!(
        in_prompt,
        expected_previous_output(&events[10..]),
        "normal retry output differs from the independent oracle"
    );
    assert!(
        in_prompt.contains(CLUE),
        "the decisive clue must be in the normal previous output"
    );
    assert!(
        !in_prompt.contains(EARLY_CLUE),
        "an event outside the 50-event window leaked into the previous output"
    );
    for excluded in ["tool_call payload", "file_changed payload", "done payload"] {
        assert!(
            !in_prompt.contains(excluded),
            "{excluded} must not enter the previous output"
        );
    }
}

#[test]
fn eco_mode_names_the_failed_run_clips_the_preview_and_requires_the_logs_fetch() {
    let events = stored_events();
    let s = scenario("eco", 1, |_| events.clone());
    let full = expected_previous_output(&events[10..]);
    assert!(
        full.len() > 8192,
        "fixture must exceed the 8,192-byte bound"
    );
    let prompt = dispatch_retry(&s);
    let run_id = &s.failed[0];
    assert!(
        prompt.contains(&format!("orch --json logs {run_id}")),
        "eco prompt must name the logs command for the failed run"
    );
    assert!(
        prompt.contains(&format!("failed run `{run_id}`")),
        "preview heading must name the source run"
    );
    assert!(
        prompt.contains("Required before any retry diagnosis, plan or side effect"),
        "fetch must be mandatory before acting"
    );
    assert!(
        prompt.contains("bytes omitted from the middle"),
        "the clip must be disclosed"
    );
    assert!(
        full.find(CLUE)
            .is_some_and(|at| at > 2048 && at < full.len() - 8192),
        "fixture clue must sit in the omitted middle"
    );
    assert!(
        !prompt.contains(CLUE),
        "the decisive clue lies in the clipped middle and must not be in the preview"
    );
    let head: String = full.chars().take(200).collect();
    let tail: String = full
        .chars()
        .rev()
        .take(200)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    assert!(
        prompt.contains(&head),
        "the preview must start with the output's head"
    );
    assert!(
        prompt.contains(&tail),
        "the preview must end with the output's tail"
    );
    assert!(
        prompt.contains("**Error:** "),
        "the terminal error is carried in full separately"
    );
    // Whatever the preview omitted, the CLI window still carries it.
    let cli = s.sb.run(&new_reader(), &["--json", "logs", run_id], None);
    assert!(cli.stdout.contains(CLUE));
}

#[test]
fn eco_mode_names_the_most_recent_failed_run_not_an_earlier_one() {
    let s = scenario("eco", 2, |n| {
        let mut events = stored_events();
        // Make the two runs distinguishable by content as well as id.
        events[59]["data"] = json!(format!("final line of failure #{n}"));
        events
    });
    assert_eq!(s.failed.len(), 2);
    let prompt = dispatch_retry(&s);
    assert!(
        prompt.contains(&format!("orch --json logs {}", s.failed[1])),
        "must name the latest failed run"
    );
    assert!(
        !prompt.contains(&s.failed[0]),
        "the earlier failed run's id must not appear"
    );
    assert!(prompt.contains("final line of failure #1"));
    assert!(!prompt.contains("final line of failure #0"));
}

#[test]
fn a_failed_run_with_missing_events_is_visible_to_the_agent_and_to_the_logs_command() {
    let s = scenario_with("eco", 1, |_| None);
    let logs =
        s.sb.run(&new_reader(), &["--json", "logs", &s.failed[0]], None);
    let window: Value = serde_json::from_str(&logs.stdout).unwrap_or(Value::Null);
    assert!(
        !logs.ok() || window == json!([]),
        "missing events must be an error or an empty window, never invented data: {}",
        logs.all()
    );
    let prompt = dispatch_retry(&s);
    assert!(
        prompt.contains("Previous attempt failed"),
        "the retry section must still exist"
    );
    assert!(!prompt.contains(CLUE));
}

#[test]
fn task_and_list_json_views_do_not_carry_the_decisive_clue() {
    let s = scenario("normal", 1, |_| stored_events());
    let new = new_reader();
    for args in [
        vec!["--json", "task", "show", &s.task],
        vec!["--json", "task", "list"],
    ] {
        let out = s.sb.run(&new, &args, None);
        assert!(out.ok(), "{args:?}: {}", out.all());
        assert!(
            !out.all().contains(CLUE),
            "{args:?} must not be a substitute for the run events"
        );
    }
    // Keep `retry_agent` live so the scenario is fully exercised.
    assert!(!s.retry_agent.is_empty());
}

/// The tail reader once re-read overlapping bytes when the final (oldest)
/// chunk was short, returning duplicated and missing events for particular
/// file sizes. Sweep file sizes around every 64 KiB multiple, with and
/// without a trailing newline, and require exact ordered equality each time.
/// Every size is one imported run, so each file passes the importer's reader.
#[test]
fn logs_window_is_exact_for_file_sizes_across_chunk_boundaries_with_and_without_trailing_newline() {
    let new = new_reader();
    // 60 events; vary the per-event payload so sizes land on both sides of
    // 64 KiB, 128 KiB and 192 KiB.
    let sizes: Vec<(usize, bool)> = (200..5000)
        .step_by(331)
        .flat_map(|payload| [(payload, true), (payload, false)])
        .collect();
    let events_of = |payload: usize| -> Vec<Value> {
        (0..60)
            .map(|i| {
                json!({"timestamp": format!("2026-10-23T02:00:{i:02}.000Z"), "type": "agent_output",
                       "data": format!("event-{i:03}-{}", "é".repeat(payload / 2))})
            })
            .collect()
    };
    let body_of = |n: usize| {
        let (payload, trailing_newline) = sizes[n];
        let mut body = jsonl(&events_of(payload));
        if !trailing_newline {
            body.pop();
        }
        body
    };
    let count = u32::try_from(sizes.len()).expect("run count");
    let s = scenario_with("normal", count, |n| Some(body_of(n)));
    let mut checked = 0;
    for (n, run_id) in s.failed.iter().enumerate() {
        let (payload, trailing_newline) = sizes[n];
        let out = s.sb.run(&new, &["--json", "logs", run_id], None);
        assert!(out.ok(), "{}", out.all());
        let got: Vec<Value> = serde_json::from_str(&out.stdout).expect("events as JSON");
        assert_eq!(
            got,
            events_of(payload)[10..].to_vec(),
            "window differs at payload {payload} bytes/event, file {} bytes, trailing newline {trailing_newline}",
            body_of(n).len()
        );
        checked += 1;
    }
    assert!(checked >= 24, "swept only {checked} sizes");
}
