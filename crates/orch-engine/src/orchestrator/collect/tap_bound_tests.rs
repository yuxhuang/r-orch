//! The tap copy of a Claude event is bounded; nothing else changes.
//!
//! Every fixture is synthetic and in memory: no child, no real adapter CLI.

use std::borrow::Cow;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use orch_core::adapter::{AdapterError, AgentEvent, AgentEventKind};
use orch_core::remote::RunEventTap;
use orch_core::usage::{RunUsage, RunUsageObserver};
use orch_domain::{AdapterErrorKind, create_token_usage};
use serde_json::{Value, json};

use super::tap_bound::{CLAUDE_ADAPTER, MAX_TAP_DATA_BYTES, tap_copy};
use crate::orchestrator::tests::harness::{Harness, NOW_ISO, state_running};

const STRING_CAP: usize = MAX_TAP_DATA_BYTES / 8;
/// What Claude's reader admits for one frame (`MAX_STDOUT_FRAME_BYTES`).
const FRAME_LIMIT: usize = 1_048_576;

fn event(kind: AgentEventKind, data: Value) -> AgentEvent {
    AgentEvent::new(kind, NOW_ISO, data)
}

fn serialized(value: &Value) -> usize {
    serde_json::to_vec(value).unwrap().len()
}

/// A frame as large as the reader admits, with `text` as its one field.
fn near_limit_frame(filler: &str) -> AgentEvent {
    let envelope = serialized(&json!({"text": ""}));
    let text = filler.repeat((FRAME_LIMIT - envelope) / filler.len());
    let frame = event(AgentEventKind::Output, json!({ "text": text }));
    assert!(serialized(&frame.data) <= FRAME_LIMIT);
    assert!(serialized(&frame.data) > FRAME_LIMIT - 8);
    frame
}

#[test]
fn a_claude_event_within_the_bounds_is_passed_on_as_it_is() {
    let small = event(
        AgentEventKind::ToolCall,
        json!({"name": "Write", "input": {"file_path": "/w/a.rs", "content": "x".repeat(2_000)}}),
    );
    assert!(matches!(
        tap_copy(Some(CLAUDE_ADAPTER), &small),
        Cow::Borrowed(copy) if std::ptr::eq(copy, &small)
    ));
}

#[test]
fn the_data_cap_is_exact_in_serialized_bytes() {
    // Ten strings under the string cap, the last topped up to land on the cap.
    let strings = |count: usize, last: usize| {
        let mut fields = serde_json::Map::new();
        for n in 0..count {
            let len = if n + 1 == count { last } else { 3_000 };
            fields.insert(format!("k{n}"), Value::String("a".repeat(len)));
        }
        Value::Object(fields)
    };
    let spare = MAX_TAP_DATA_BYTES - serialized(&strings(10, 3_000));
    let at_cap = strings(10, 3_000 + spare);
    assert_eq!(serialized(&at_cap), MAX_TAP_DATA_BYTES);
    let exact = event(AgentEventKind::Output, at_cap);
    assert!(matches!(
        tap_copy(Some(CLAUDE_ADAPTER), &exact),
        Cow::Borrowed(_)
    ));

    let over = event(AgentEventKind::Output, strings(10, 3_000 + spare + 1));
    // The long string is cut to the string cap, which brings the whole under.
    let Cow::Owned(copy) = tap_copy(Some(CLAUDE_ADAPTER), &over) else {
        panic!("one byte over the cap is bounded");
    };
    assert!(serialized(&copy.data) <= MAX_TAP_DATA_BYTES);
    assert_eq!(
        copy.data["k0"], over.data["k0"],
        "short strings are kept whole"
    );
}

#[test]
fn the_documented_limits_are_these() {
    // The numbers the RUNBOOK and the draft state. A change to one is a change
    // to the retained-bytes guarantee, so it must change here too.
    assert_eq!(MAX_TAP_DATA_BYTES, 32_768);
    assert_eq!(STRING_CAP, 4_096);
    let values = |count: usize| event(AgentEventKind::Output, json!(vec![0; count]));
    // The array is one value, each element another: 1,024 values in all.
    assert!(matches!(
        tap_copy(Some(CLAUDE_ADAPTER), &values(1_023)),
        Cow::Borrowed(_)
    ));
    assert!(matches!(
        tap_copy(Some(CLAUDE_ADAPTER), &values(1_024)),
        Cow::Owned(_)
    ));
}

#[test]
fn another_adapters_event_or_an_unattributed_one_is_never_copied() {
    let frame = near_limit_frame("a");
    for source in [
        None,
        Some("codex"),
        Some("cursor"),
        Some("pi"),
        Some("shell"),
        Some("Claude"),
    ] {
        assert!(
            matches!(tap_copy(source, &frame), Cow::Borrowed(copy) if std::ptr::eq(copy, &frame)),
            "{source:?} is not bounded"
        );
    }
}

#[test]
fn a_frame_at_the_reader_limit_keeps_its_head_and_its_envelope() {
    let mut frame = near_limit_frame("a");
    frame.tokens = Some(create_token_usage(11, 7, None));
    frame.error_kind = Some(AdapterErrorKind::RateLimit);
    let Cow::Owned(copy) = tap_copy(Some(CLAUDE_ADAPTER), &frame) else {
        panic!("a frame this large is bounded");
    };
    assert_eq!(copy.kind, frame.kind);
    assert_eq!(copy.timestamp, frame.timestamp);
    assert_eq!(copy.tokens, frame.tokens);
    assert_eq!(copy.error_kind, frame.error_kind);
    let text = copy.data["text"].as_str().unwrap();
    assert_eq!(text, format!("{}…", "a".repeat(STRING_CAP)));
    assert!(serialized(&copy.data) <= MAX_TAP_DATA_BYTES);
}

#[test]
fn multibyte_text_is_cut_on_a_character_boundary_and_stays_within_the_bounds() {
    for filler in ["é", "€", "𝄞", "日本語"] {
        // One leading byte moves the cut point inside the first character
        // that straddles it, whatever the filler's width.
        for lead in ["", "a", "ab", "abc"] {
            let text = format!(
                "{lead}{}",
                filler.repeat(FRAME_LIMIT / 4 / filler.len() * 2)
            );
            let frame = event(AgentEventKind::Output, json!({ "text": text }));
            let Cow::Owned(copy) = tap_copy(Some(CLAUDE_ADAPTER), &frame) else {
                panic!("{filler:?} is bounded");
            };
            let kept = copy.data["text"].as_str().unwrap();
            let body = kept.strip_suffix('…').expect("marked as cut");
            assert!(body.len() <= STRING_CAP, "{filler:?}: {} bytes", body.len());
            assert!(
                body.len() > STRING_CAP - 4,
                "{filler:?}: cut no earlier than the last whole character"
            );
            assert!(text.starts_with(body), "{filler:?}: a prefix of the text");
            assert!(serialized(&copy.data) <= MAX_TAP_DATA_BYTES);
        }
    }
}

#[test]
fn a_write_tool_call_keeps_the_fields_a_controller_reads() {
    let call = event(
        AgentEventKind::ToolCall,
        json!({
            "id": "toolu_1",
            "name": "Write",
            "input": {"content": "x".repeat(FRAME_LIMIT / 2), "file_path": "/w/src/lib.rs"},
        }),
    );
    let Cow::Owned(copy) = tap_copy(Some(CLAUDE_ADAPTER), &call) else {
        panic!("a large write is bounded");
    };
    assert_eq!(copy.data["name"], "Write");
    assert_eq!(copy.data["input"]["file_path"], "/w/src/lib.rs");
    assert_eq!(
        super::write_tool_file_path(&copy.data).as_deref(),
        Some("/w/src/lib.rs"),
        "the controller still sees the file as written"
    );
    assert!(serialized(&copy.data) <= MAX_TAP_DATA_BYTES);
}

#[test]
fn what_still_does_not_fit_becomes_the_marker_a_peer_already_uses() {
    let marker = json!({"truncated": true, "message": "event too large for remote frame"});
    let mut cases: Vec<(&str, Value)> = Vec::new();
    // Nine strings each just under the string cap: nothing to cut, too long.
    cases.push((
        "wide",
        Value::Object(
            (0..9)
                .map(|n| (format!("k{n}"), Value::String("a".repeat(STRING_CAP))))
                .collect(),
        ),
    ));
    // Few bytes, many values.
    cases.push(("numbers", json!(vec![0; 5_000])));
    cases.push(("nested", {
        let mut value = json!("leaf");
        for _ in 0..200 {
            value = json!([value]);
        }
        value
    }));
    // A key as long as the frame.
    cases.push(("key", json!({ "k".repeat(FRAME_LIMIT / 2): 1 })));
    for (name, data) in cases {
        let frame = event(AgentEventKind::Output, data);
        let Cow::Owned(copy) = tap_copy(Some(CLAUDE_ADAPTER), &frame) else {
            panic!("{name} is bounded");
        };
        assert_eq!(copy.data, marker, "{name}");
        assert_eq!(copy.kind, frame.kind, "{name}");
    }
}

#[test]
fn a_thousand_near_limit_frames_retain_at_most_the_documented_bytes() {
    // The worker's replay ring keeps 1,000 events per execution.
    const RING: usize = 1_000;
    let frames = [
        near_limit_frame("a"),
        near_limit_frame("€"),
        near_limit_frame("𝄞"),
    ];
    let mut retained = 0;
    let mut worst = 0;
    for n in 0..RING {
        let copy = tap_copy(Some(CLAUDE_ADAPTER), &frames[n % frames.len()]).into_owned();
        let bytes = serialized(&copy.data);
        assert!(bytes <= MAX_TAP_DATA_BYTES);
        worst = worst.max(bytes);
        retained += bytes;
    }
    assert!(retained <= RING * MAX_TAP_DATA_BYTES);
    // About 1 GiB without the bound; a few MiB with it.
    assert!(retained < RING * FRAME_LIMIT / 100, "retained {retained}");
    eprintln!("1000 near-limit frames: retained {retained} bytes, worst event {worst} bytes");
}

// ── through the collector ───────────────────────────────────────────────

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<AgentEvent>>,
}

impl RunEventTap for Recorder {
    fn record(&self, _: &str, _: &str, event: &AgentEvent) {
        self.events.lock().unwrap().push(event.clone());
    }
}

#[derive(Default)]
struct Usage(Mutex<Vec<RunUsage>>);

impl RunUsageObserver for Usage {
    fn run_usage_observed(&self, _: &str, usage: &RunUsage) {
        self.0.lock().unwrap().push(usage.clone());
    }
}

/// What the collector decided and recorded locally, none of it the tap's.
#[derive(Debug, PartialEq)]
struct Local {
    run: String,
    task: String,
    agent: String,
    log: String,
    bus: String,
    usage: Vec<RunUsage>,
}

struct Drove {
    local: Local,
    tapped: Vec<AgentEvent>,
}

/// Run one collector over `stream` as `adapter`, with or without a tap.
async fn drive(
    adapter: &'static str,
    tap: bool,
    stream: Vec<Result<AgentEvent, AdapterError>>,
) -> Drove {
    let temp = tempfile::tempdir().unwrap();
    let h = Harness::builder()
        .project_root(temp.path().to_owned())
        .tasks([orch_domain::Task {
            id: "tsk_stream".into(),
            status: orch_domain::TaskStatus::InProgress,
            ..orch_core::test_support::make_task()
        }])
        .agents([orch_domain::Agent {
            id: "agent".into(),
            ..orch_core::test_support::make_agent()
        }])
        .state(state_running(
            "tsk_stream",
            "agent",
            "run_stream",
            0,
            NOW_ISO,
        ))
        .build();
    h.load_state().await.unwrap();
    h.runs.seed(orch_domain::Run {
        id: "run_stream".into(),
        ..orch_core::test_support::make_run()
    });
    let recorder = Arc::new(Recorder::default());
    if tap {
        h.orchestrator.set_run_event_tap(recorder.clone());
    }
    let usage = Arc::new(Usage::default());
    h.orchestrator.set_run_usage_observer(usage.clone());
    h.orchestrator
        .collect_events_observing(
            futures::stream::iter(stream).boxed(),
            "run_stream",
            "tsk_stream",
            "agent",
            Some(super::UsageSeed {
                adapter,
                requested_model: None,
                feed: orch_core::UsageFeed::new(adapter),
            }),
        )
        .await
        .unwrap();
    let local = Local {
        run: format!("{:?}", h.runs.peek("run_stream")),
        task: format!("{:?}", h.tasks.peek("tsk_stream")),
        agent: format!("{:?}", h.agents.peek("agent")),
        log: format!("{:?}", h.runs.peek_events("run_stream")),
        bus: format!("{:?}", h.events()),
        usage: usage.0.lock().unwrap().clone(),
    };
    let tapped = recorder.events.lock().unwrap().clone();
    Drove { local, tapped }
}

/// A Claude stream whose frames are all large: an assistant message, a write,
/// and a result with its usage after the oversize `result` text.
fn large_frames(extra_terminal: Option<AdapterErrorKind>) -> Vec<Result<AgentEvent, AdapterError>> {
    let big = "ü".repeat(FRAME_LIMIT / 4);
    let mut done = event(
        AgentEventKind::Done,
        json!({
            "type": "result",
            "result": big,
            "usage": {"input_tokens": 11, "output_tokens": 7},
            "model": "claude-test",
        }),
    );
    done.tokens = Some(create_token_usage(11, 7, None));
    done.error_kind = extra_terminal;
    vec![
        Ok(event(
            AgentEventKind::Output,
            json!({"text": big, "role": "assistant"}),
        )),
        Ok(event(
            AgentEventKind::ToolCall,
            json!({"name": "Edit", "input": {"file_path": "/w/a.rs", "new_string": big}}),
        )),
        Ok(done),
    ]
}

#[tokio::test]
async fn the_tap_gets_the_bounded_copy_only_for_claude() {
    let claude = drive("claude", true, large_frames(None)).await;
    let other = drive("codex", true, large_frames(None)).await;
    assert_eq!(claude.tapped.len(), 3);
    assert_eq!(other.tapped.len(), 3);
    for event in &claude.tapped {
        assert!(
            serialized(&event.data) <= MAX_TAP_DATA_BYTES,
            "{:?}",
            event.kind
        );
    }
    // Another adapter's frames reach the tap whole, as before.
    for event in &other.tapped {
        assert!(
            serialized(&event.data) > FRAME_LIMIT / 4,
            "{:?}",
            event.kind
        );
    }
    assert_eq!(claude.tapped[2].tokens, other.tapped[2].tokens);
    assert!(
        claude.tapped[2].data["result"]
            .as_str()
            .unwrap()
            .ends_with('…')
    );
    assert_eq!(claude.tapped[1].data["input"]["file_path"], "/w/a.rs");
}

#[tokio::test]
async fn local_parsing_usage_and_outcome_do_not_depend_on_the_tap() {
    for terminal in [
        None,
        Some(AdapterErrorKind::RateLimit),
        Some(AdapterErrorKind::Unknown),
    ] {
        let with_tap = drive("claude", true, large_frames(terminal)).await;
        let without = drive("claude", false, large_frames(terminal)).await;
        assert_eq!(with_tap.local, without.local, "terminal kind {terminal:?}");
        assert!(without.tapped.is_empty());
        // The full frame was parsed: usage came from after the oversize text,
        // and the written file was recovered from the full tool call.
        let usage = &with_tap.local.usage;
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].tokens_input, Some(11));
        assert_eq!(usage[0].tokens_output, Some(7));
        assert_eq!(usage[0].model.as_deref(), Some("claude-test"));
        assert!(with_tap.local.bus.contains("/w/a.rs"));
    }
}

#[tokio::test]
async fn a_failed_stream_settles_the_same_with_and_without_the_tap() {
    let failing = |kind| {
        let mut stream = large_frames(Some(kind));
        stream.push(Err(AdapterError::with_kind(
            "Claude reported a failed result",
            kind,
            Some(0),
        )));
        stream
    };
    for kind in [AdapterErrorKind::RateLimit, AdapterErrorKind::AuthFailed] {
        let with_tap = drive("claude", true, failing(kind)).await;
        let without = drive("claude", false, failing(kind)).await;
        assert_eq!(with_tap.local, without.local, "{kind:?}");
        assert!(
            with_tap.local.run.contains("Failed"),
            "{}",
            with_tap.local.run
        );
        assert!(with_tap.local.run.contains(&format!("{kind:?}")));
        assert_eq!(with_tap.tapped.len(), 3);
        assert_eq!(with_tap.tapped[2].error_kind, Some(kind));
    }
}
