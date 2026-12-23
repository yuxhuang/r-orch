//! Shared adapter machinery.

use std::sync::Arc;

use crate::process::line_reader::{DIAGNOSTIC_OUTPUT_BYTES, read_bounded_output};
use futures::stream::{BoxStream, Stream, StreamExt};
use orch_core::adapter::{AdapterError, AgentEvent, AgentEventKind};
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::process::{
    DEFAULT_KILL_GRACE, ExitSignal, GroupSignal, ProcessManager, Signal, SpawnOptions,
};
use orch_domain::{AdapterErrorKind, TokenUsage, TokenUsageOpts, create_token_usage};
use serde_json::Value;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::process::line_reader::{is_frame_too_long, read_bounded_lines, read_lines};
use crate::process::spawn::ChildIo;

/// The real clock. Adapters mint `AgentEvent.timestamp` at parse time.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        jiff::Timestamp::now().as_millisecond()
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

pub fn system_clock() -> Arc<dyn Clock> {
    Arc::new(SystemClock)
}

/// Combine the system and user prompts. Adapters without a native
/// system-prompt flag use this.
///
/// The separator is **exactly** two newlines, and an empty system prompt is
/// treated as absent, so it returns the user prompt unchanged.
pub fn build_full_prompt(system_prompt: Option<&str>, user_prompt: &str) -> String {
    match system_prompt {
        Some(system) if !system.is_empty() => format!("{system}\n\n{user_prompt}"),
        _ => user_prompt.to_owned(),
    }
}

/// Append a captured stderr tail to an adapter process error.
pub fn append_stderr_tail(message: &str, adapter_name: &str, tail: &str) -> String {
    if tail.is_empty() {
        return message.to_owned();
    }
    format!("{message}\n--- {adapter_name} stderr (tail) ---\n{tail}")
}

/// The first of the two keys whose value is a number.
fn usage_number(usage: &Value, primary: &str, fallback: &str) -> Option<u64> {
    number_field(usage, primary).or_else(|| number_field(usage, fallback))
}

/// `typeof value[key] === 'number'`, as a `u64`.
///
/// JSON numbers are arbitrary; [`TokenUsage`] counts are `u64`, so a negative
/// or fractional count is clamped at zero and truncated. No provider emits
/// either, and the alternative is a panic.
pub fn number_field(value: &Value, key: &str) -> Option<u64> {
    let Some(Value::Number(number)) = value.get(key) else {
        return None;
    };
    if let Some(exact) = number.as_u64() {
        return Some(exact);
    }
    let approx = number.as_f64().unwrap_or(0.0);
    Some(if approx.is_finite() && approx > 0.0 {
        approx as u64
    } else {
        0
    })
}

/// Extract token usage from a parsed JSON event.
///
/// `stats_fallback` also looks at `parsed.stats.usage`, and is claude-only.
/// A `usage` object without a numeric `input_tokens`/`inputTokens` is
/// **discarded whole** — `None` rather than defaulting the input to 0.
pub fn extract_tokens(parsed: &Value, stats_fallback: bool) -> Option<TokenUsage> {
    let mut usage = parsed.get("usage");
    if usage.is_none() && stats_fallback {
        usage = parsed.get("stats").and_then(|stats| stats.get("usage"));
    }
    // A `null` usage is treated as absent.
    let usage = usage.filter(|value| !value.is_null())?;

    let input = usage_number(usage, "input_tokens", "inputTokens")?;
    Some(create_token_usage(
        input,
        usage_number(usage, "output_tokens", "outputTokens").unwrap_or(0),
        Some(TokenUsageOpts {
            reasoning: usage_number(usage, "reasoning_tokens", "reasoningTokens").or(Some(0)),
            cache_read: usage_number(usage, "cache_read_input_tokens", "cacheReadTokens")
                .or(Some(0)),
            cache_write: usage_number(usage, "cache_creation_input_tokens", "cacheWriteTokens")
                .or(Some(0)),
        }),
    ))
}

/// `JSON.stringify(value)` for the error-message paths, applied to a
/// non-string payload.
pub fn stringify(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

/// The error-event message the claude/cursor/grok paths classify:
/// `typeof data === 'string' ? data : JSON.stringify(data)`.
pub fn error_message_of(value: &Value) -> String {
    stringify(value)
}

/// An opt-in bound on one stdout frame, for an adapter whose terminal frame
/// must arrive whole.
///
/// The shared reader truncates a line at 16 KiB, which turns a valid result
/// frame into unparseable text, so a failed result can be lost and the run
/// reported as a success. With this set the reader never truncates: a frame
/// longer than `max_bytes` (LF excluded) fails the run, and the child is
/// stopped through its owner (see [`stop_overflowed_child`]).
pub(super) struct FrameLimit {
    pub max_bytes: usize,
    /// How long the owner's answer, and then the leader's exit, may be waited
    /// for, per step.
    pub bounds: StopBounds,
}

impl FrameLimit {
    pub(super) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            bounds: StopBounds::default(),
        }
    }
}

/// The waits of [`stop_overflowed_child`]. Every one is a bound, never a
/// deadline the run depends on: when it passes, the run fails with the
/// unconfirmed diagnostic instead of waiting on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StopBounds {
    /// How long a leader that was sent SIGTERM may take to exit before it is
    /// sent SIGKILL.
    pub grace: Duration,
    /// How long one step may wait for the owner's answer, and, after a SIGKILL
    /// or when nothing could be signalled, for the leader's exit.
    pub settle: Duration,
}

impl Default for StopBounds {
    fn default() -> Self {
        Self {
            grace: DEFAULT_KILL_GRACE,
            settle: Duration::from_secs(5),
        }
    }
}

/// Stop the child whose stdout broke the frame limit, through its owner and
/// never by number, and say whether its leader's exit was affirmed.
///
/// A pid read from the spawn record, or an exit snapshot taken a moment ago,
/// is no authority to signal: the child can be reaped in between and its pid
/// reused. So this asks the one task that holds the unreaped child
/// ([`ExitSignal::signal_group`]), which signals only while the child is
/// unreaped and says what it did:
///
/// * `Delivered`: a signal was sent. After SIGTERM the leader gets `grace` to
///   exit before SIGKILL is requested.
/// * `Failed`: the owner held the child but could not signal it. SIGKILL is
///   still requested, because the owner's own handle may be able to kill it.
/// * `Reaped`: nothing was signalled because the child was already gone (it
///   exited while the frame was being read). Its exit is read below.
/// * `Unowned`, or no answer within `settle`: nothing was signalled, there is
///   no owner to ask or it is gone. There is no pid fallback; the leader's own
///   exit is all that is waited for.
///
/// Whatever was answered, the result is `true` only when an affirmed exit of
/// the leader is observed within the bounds
/// ([`orch_core::process::ExitOutcome::is_affirmed`]). A lost notifier or an
/// unaffirmed outcome (a failed reap) proves no exit and gives `false`. Even
/// `true` is the leader's exit alone: a descendant that inherited the pipe may
/// remain, and nothing here proves the group empty.
pub(super) async fn stop_overflowed_child(exit: &ExitSignal, bounds: StopBounds) -> bool {
    let answer = tokio::time::timeout(bounds.settle, exit.signal_group(Signal::Term).outcome())
        .await
        .ok();
    match answer {
        Some(GroupSignal::Delivered) => {
            if let Ok(outcome) = tokio::time::timeout(bounds.grace, exit.wait()).await {
                return outcome.is_affirmed();
            }
        }
        Some(GroupSignal::Failed) => {}
        // Nothing was signalled and nothing can be: only the exit evidence is
        // left to read.
        Some(GroupSignal::Reaped | GroupSignal::Unowned) | None => {
            return exited(exit, bounds).await;
        }
    }
    let _ = tokio::time::timeout(bounds.settle, exit.signal_group(Signal::Kill).outcome()).await;
    exited(exit, bounds).await
}

/// Whether an affirmed exit is published within `settle`.
async fn exited(exit: &ExitSignal, bounds: StopBounds) -> bool {
    tokio::time::timeout(bounds.settle, exit.wait())
        .await
        .is_ok_and(|outcome| outcome.is_affirmed())
}

/// The stream used by claude, codex, cursor and opencode.
///
/// Lifecycle listeners are attached before this is called — the stderr drain
/// in [`crate::process::spawn_child`] and the [`orch_core::process::ExitSignal`]
/// in the process manager — so a fast-failing child is not missed while the
/// orchestrator has yet to poll the stream.
pub fn streaming_events<P>(
    io: ChildIo,
    mut parse: P,
    adapter_name: &'static str,
    cancel: CancellationToken,
) -> BoxStream<'static, std::result::Result<AgentEvent, AdapterError>>
where
    P: FnMut(&str) -> Option<AgentEvent> + Send + 'static,
{
    streaming_events_with_reports(
        io,
        move |line, _| parse(line).map(|event| (event, None)),
        adapter_name,
        cancel,
        None,
    )
}

#[cfg(test)]
fn streaming_events_with_result_failure<P>(
    io: ChildIo,
    mut parse: P,
    adapter_name: &'static str,
    cancel: CancellationToken,
    frame_limit: Option<FrameLimit>,
) -> BoxStream<'static, Result<AgentEvent, AdapterError>>
where
    P: FnMut(&str) -> Option<(AgentEvent, Option<AdapterError>)> + Send + 'static,
{
    streaming_events_with_reports(
        io,
        move |line, report| {
            let parsed = parse(line)?;
            if report.is_none() {
                report.clone_from(&parsed.1);
            }
            Some(parsed)
        },
        adapter_name,
        cancel,
        frame_limit,
    )
}

/// Apply a provider's terminal failure only after an ordinary zero exit.
pub(super) fn streaming_events_with_terminal_reports<P>(
    io: ChildIo,
    mut parse: P,
    adapter_name: &'static str,
    cancel: CancellationToken,
) -> BoxStream<'static, Result<AgentEvent, AdapterError>>
where
    P: FnMut(&str, &mut Option<AdapterError>) -> Option<AgentEvent> + Send + 'static,
{
    streaming_events_with_reports(
        io,
        move |line, report| parse(line, report).map(|event| (event, None)),
        adapter_name,
        cancel,
        None,
    )
}

pub(super) fn reported_failure(event: &AgentEvent, message: String) -> AdapterError {
    let kind = event.error_kind.unwrap_or_else(|| classify(&message));
    AdapterError::with_kind(message, kind, Some(0))
}

/// Deliver the event before returning its failure so consumers can record
/// the provider payload and usage first.
pub(super) fn streaming_events_with_reports<P>(
    io: ChildIo,
    mut parse: P,
    adapter_name: &'static str,
    cancel: CancellationToken,
    frame_limit: Option<FrameLimit>,
) -> BoxStream<'static, Result<AgentEvent, AdapterError>>
where
    P: FnMut(&str, &mut Option<AdapterError>) -> Option<(AgentEvent, Option<AdapterError>)>
        + Send
        + 'static,
{
    let ChildIo {
        stdout,
        exit,
        stderr_tail,
        ..
    } = io;

    Box::pin(async_stream::try_stream! {
        let mut got_done_event = false;
        let mut result_failure = None;
        let mut terminal_report = None;
        // What a read error needs to be settled here, not by whoever consumes
        // the stream: the kind a failed result carries, and the last kind an
        // error event carried.
        let mut failed_result_seen = false;
        let mut last_error_kind = None;

        if let Some(stdout) = stdout {
            let mut lines: std::pin::Pin<Box<dyn Stream<Item = std::io::Result<String>> + Send>> =
                match &frame_limit {
                    Some(limit) => Box::pin(read_bounded_lines(stdout, limit.max_bytes)),
                    None => Box::pin(read_lines(stdout)),
                };
            let mut read_error = None;
            while let Some(line) = lines.next().await {
                if cancel.is_cancelled() {
                    break;
                }
                let line = match line {
                    Ok(line) => line,
                    Err(err) => {
                        read_error = Some(err);
                        break;
                    }
                };
                if let Some((event, failure)) = parse(&line, &mut terminal_report) {
                    if result_failure.is_none() {
                        result_failure = failure;
                    }
                    match event.kind {
                        AgentEventKind::Done => {
                            got_done_event = true;
                            failed_result_seen |= event.error_kind.is_some();
                        }
                        AgentEventKind::Error => {
                            last_error_kind = event.error_kind.or(last_error_kind);
                        }
                        _ => {}
                    }
                    yield event;
                }
            }
            // Release the fd immediately rather than waiting for the process
            // to die.
            drop(lines);

            if read_error.as_ref().is_some_and(is_frame_too_long)
                && let Some(limit) = &frame_limit
            {
                // The frame is lost, so nothing after it can be trusted, and
                // whatever exit the child then reports must not decide the
                // run. The failure is fixed text: the frame is never echoed.
                let stopped = stop_overflowed_child(&exit, limit.bounds).await;
                // Cancellation outranks the overflow, also when it arrives
                // while the stop is pending: the run was aborted, not failed,
                // as every other failure here is suppressed once cancelled.
                if cancel.is_cancelled() {
                    return;
                }
                let outcome = if stopped {
                    "the run was stopped"
                } else {
                    "the child could not be confirmed stopped"
                };
                Err(AdapterError::with_kind(
                    format!(
                        "{adapter_name} stdout frame exceeded {} bytes; {outcome}",
                        limit.max_bytes
                    ),
                    AdapterErrorKind::ProcessCrash,
                    None,
                ))?;
            }

            if let Some(err) = read_error {
                // A stdout read error propagates straight out of the
                // generator, with neither the stderr tail nor an `errorKind`;
                // `AdapterError::new` classifies it from the message, which is
                // what the orchestrator would otherwise do.
                let mut failure = AdapterError::new(err.to_string(), None);
                // After a failed result, a consumer takes a stream error of
                // the result's kind to be the result's own failure, and that
                // kind outranks an error event's. This failure is not the
                // result's, and the error alone cannot say so. Settling it as
                // an independent error is the last error event's kind, else
                // its own, which keeps it from passing for the result's
                // whenever that event's kind differs.
                if failed_result_seen && let Some(kind) = last_error_kind {
                    failure.kind = kind;
                }
                Err(failure)?;
            }
        }

        let outcome = exit.wait().await;

        let failure = if outcome.code == Some(0) { terminal_report } else { result_failure };
        if let Some(mut failure) = failure
            && !cancel.is_cancelled()
        {
            failure.exit_code = outcome.code;
            Err(failure)?;
        }

        // A `done` event suppresses every exit-code error, and so does an
        // aborted run. `code == None` (killed by a signal) does not throw.
        if let Some(code) = outcome.code
            && code != 0
            && !cancel.is_cancelled()
            && !got_done_event
        {
            let message = append_stderr_tail(
                &format!("{adapter_name} process exited with code {code}"),
                adapter_name,
                &stderr_tail.tail().await,
            );
            Err(AdapterError::new(message, Some(code)))?;
        }
    })
}

/// `execFileAsync(command, ['--version'])`, reproducing node's error messages
/// so [`orch_domain::classify_adapter_error`] sees the same strings.
///
/// It goes through the injected [`ProcessManager`] rather than spawning
/// directly, which is what makes `test()` assertable without depending on
/// which CLIs happen to be installed. The one invisible consequence is that
/// the probe child gets its own process group, where node's `execFile` would
/// leave it in ours.
pub async fn probe_version(
    process_manager: &dyn ProcessManager,
    command: &str,
) -> std::result::Result<String, String> {
    let reservation =
        crate::process::gate::reserve_spawn(crate::process::gate::SpawnSite::Version).await;
    let mut child = reservation.run(|| {
        process_manager
            .spawn(command, &["--version".to_owned()], SpawnOptions::default())
            .map_err(|err| spawn_failure_message(command, &err))
    })?;
    // An abandoned probe (doctor deadline, cancelled request) takes its group
    // with it.
    let mut guard = crate::process::GroupKillGuard::new(process_manager, child.pid);

    // Both pipes are drained together: reading them in sequence would deadlock
    // on a chatty `--version`.
    let (out, err) = (child.stdout.take(), child.stderr.take());
    let (stdout, stderr) = tokio::join!(
        async {
            match out {
                Some(out) => read_bounded_output(out, DIAGNOSTIC_OUTPUT_BYTES)
                    .await
                    .unwrap_or_default(),
                None => Vec::new(),
            }
        },
        async {
            match err {
                Some(err) => read_bounded_output(err, DIAGNOSTIC_OUTPUT_BYTES)
                    .await
                    .unwrap_or_default(),
                None => Vec::new(),
            }
        }
    );
    let stdout = String::from_utf8_lossy(&stdout);
    let stderr = String::from_utf8_lossy(&stderr);

    let outcome = child.exit.wait().await;
    guard.disarm();
    if outcome.success() {
        return Ok(stdout.trim().to_owned());
    }
    // node: `Command failed: <cmd> <args>\n<stderr>`.
    Err(format!("Command failed: {command} --version\n{stderr}"))
}

/// node's `spawn <cmd> <ERRNO>`, which is what makes a missing CLI classify as
/// `spawn_failed` rather than `unknown`.
fn spawn_failure_message(command: &str, err: &orch_core::error::Error) -> String {
    let errno = match err {
        orch_core::error::Error::Io { source, .. } => match source.kind() {
            std::io::ErrorKind::NotFound => "ENOENT",
            std::io::ErrorKind::PermissionDenied => "EACCES",
            _ => "EFAULT",
        },
        _ => "ENOENT",
    };
    format!("spawn {command} {errno}")
}

/// `{ ok: false, error: <fixed text>, errorKind: classifyAdapterError(msg) }`.
pub fn version_probe_failure(
    install_hint: &str,
    message: &str,
) -> orch_core::adapter::AdapterTestResult {
    orch_core::adapter::AdapterTestResult::failed(
        install_hint,
        orch_domain::classify_adapter_error(message, None),
    )
}

/// The `stream-json` line dispatch shared by claude and cursor.
///
/// Cursor stream-json uses the same format as Claude stream-json except for
/// claude's `stats_fallback`, so the two adapters share one implementation. `data` keeps each adapter's existing shape — the whole
/// `parsed.message`, not the canonical `{ text }` — because consumers are
/// defensive about it and it is not normalized.
pub fn parse_stream_json_line(
    line: &str,
    clock: &dyn Clock,
    stats_fallback: bool,
) -> Option<AgentEvent> {
    if line.trim().is_empty() {
        return None;
    }

    let Ok(parsed) = serde_json::from_str::<Value>(line) else {
        // An unparseable line (including one the 16 KB cap truncated) becomes
        // a raw `output` event carrying the line itself.
        return Some(AgentEvent::new(
            AgentEventKind::Output,
            clock.now_iso(),
            Value::String(line.to_owned()),
        ));
    };

    let timestamp = clock.now_iso();
    let event = match parsed.get("type").and_then(Value::as_str) {
        Some("assistant") => AgentEvent::new(
            AgentEventKind::Output,
            timestamp,
            coalesce(&parsed, "message"),
        ),
        Some("tool_use") => AgentEvent::new(AgentEventKind::ToolCall, timestamp, parsed),
        Some("tool_result") => AgentEvent::new(AgentEventKind::Output, timestamp, parsed),
        Some("error") => {
            // This value is also used as the diagnostic. Wrapping it can change
            // finish semantics and expose envelope metadata in the retry tail.
            let data = coalesce(&parsed, "error");
            let message = error_message_of(&data);
            error_event(timestamp, data, &message)
        }
        Some("result") => {
            let tokens = extract_tokens(&parsed, stats_fallback);
            let mut event = AgentEvent::new(AgentEventKind::Done, timestamp, parsed);
            event.tokens = tokens;
            event
        }
        _ => AgentEvent::new(AgentEventKind::Output, timestamp, parsed),
    };
    Some(event)
}

/// Copy `key` from `source` into `target` under `name`, only when it is
/// present — `JSON.stringify` drops `undefined` properties, so an absent
/// source field must stay absent rather than become an explicit `null`, and
/// the run-event payload is compared byte for byte.
pub fn copy_present(
    target: &mut serde_json::Map<String, Value>,
    name: &str,
    source: &Value,
    key: &str,
) {
    if let Some(value) = source.get(key) {
        target.insert(name.to_owned(), value.clone());
    }
}

/// `parsed.<key> ?? parsed` — falls back to the whole record.
pub fn coalesce(parsed: &Value, key: &str) -> Value {
    match parsed.get(key) {
        Some(value) if !value.is_null() => value.clone(),
        _ => parsed.clone(),
    }
}

/// `{ type: 'error', data: … , errorKind: classifyAdapterError(message) }`.
pub fn error_event(timestamp: String, data: Value, message: &str) -> AgentEvent {
    AgentEvent::new(AgentEventKind::Error, timestamp, data)
        .with_error_kind(orch_domain::classify_adapter_error(message, None))
}

/// Classification for a message with no exit code, for the adapters that
/// build their own error events.
pub fn classify(message: &str) -> AdapterErrorKind {
    orch_domain::classify_adapter_error(message, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn stream_event(raw: &Value, claude: bool) -> AgentEvent {
        let mut event = parse_stream_json_line(&raw.to_string(), system_clock().as_ref(), claude)
            .expect("stream event");
        event.timestamp.clear();
        event
    }

    #[test]
    fn nested_stream_errors_keep_original_observations_and_classification() {
        let nested = json!({
            "type": "error",
            "message": "HTTP 401 unauthorized",
            "usage": {"output_tokens": 0, "input_tokens": "invalid", "inputTokens": 3},
            "stats": {"usage": {"input_tokens": 8}},
            "model": "synthetic/inner",
        });
        for (adapter, claude) in [("claude", true), ("cursor", false)] {
            for model in [json!("synthetic/outer"), json!(" "), json!(3)] {
                let raw = json!({
                    "type": "error", "error": nested, "model": model,
                    "usage": {"output_tokens": 9, "unrelated": "outer-usage-marker"},
                });
                let event = stream_event(&raw, claude);
                assert_eq!(event.kind, AgentEventKind::Error);
                assert_eq!(event.error_kind, Some(AdapterErrorKind::AuthFailed));
                assert_eq!(event.data.to_string(), nested.to_string());
                assert!(event.tokens.is_none());

                let mut usage = orch_core::RunUsage::default();
                usage.observe_event(adapter, &event);
                assert_eq!(usage.tokens_output, Some(0));
                assert_eq!(usage.tokens_input, Some(3));
                assert_eq!(usage.tokens_reasoning, None);
                assert_eq!(usage.model.as_deref(), Some("synthetic/inner"));
            }

            for direct in [None, Some(Value::Null), Some(json!("invalid"))] {
                let mut detail = json!({
                    "type": "error", "stats": {"usage": {"input_tokens": 8, "output_tokens": 0}},
                });
                if let Some(direct) = &direct {
                    detail["usage"] = direct.clone();
                }
                let event = stream_event(
                    &json!({"type": "error", "error": detail, "model": "synthetic/outer"}),
                    claude,
                );
                assert_eq!(event.data.to_string(), detail.to_string());
                let mut usage = orch_core::RunUsage::default();
                usage.observe_event(adapter, &event);
                let stats_observed = claude && direct.is_none();
                assert_eq!(usage.tokens_input, stats_observed.then_some(8));
                assert_eq!(usage.tokens_output, stats_observed.then_some(0));
                assert_eq!(usage.model, None);
            }
        }
    }

    #[test]
    fn nested_stream_errors_keep_diagnostic_bytes_at_collector_caps() {
        for claude in [true, false] {
            for size in [4096, 4400, 8192] {
                let diagnostic = "x".repeat(size);
                let raw = json!({
                    "type": "error", "error": diagnostic, "model": "synthetic/outer",
                    "usage": {"output_tokens": 0, "unrelated": "outer-usage-marker"},
                });
                let event = stream_event(&raw, claude);
                assert_eq!(event.data.as_str(), Some(diagnostic.as_str()), "{size}");
                assert!(event.data.get("message").is_none());
                assert!(event.tokens.is_none());
            }
            for message in [Value::Null, json!(42), json!("HTTP 401 unauthorized")] {
                let detail = json!({"type": "authentication_error", "message": message});
                let plain = stream_event(&json!({"type": "error", "error": detail}), claude);
                let enriched = stream_event(
                    &json!({"type": "error", "error": detail, "usage": {"output_tokens": 0}}),
                    claude,
                );
                assert_eq!(plain, enriched);
                assert_eq!(enriched.data.to_string(), detail.to_string());
                assert_eq!(
                    enriched.data.get("message").and_then(Value::as_str),
                    message.as_str()
                );
            }
        }
    }

    #[test]
    fn stream_error_envelopes_without_a_detail_keep_existing_observations() {
        for (adapter, claude) in [("claude", true), ("cursor", false)] {
            for detail in [None, Some(Value::Null)] {
                let mut raw = json!({
                    "type": "error", "message": "synthetic", "model": "synthetic/model",
                    "usage": {"output_tokens": 0},
                });
                if let Some(detail) = detail {
                    raw["error"] = detail;
                }
                let event = stream_event(&raw, claude);
                assert_eq!(event.data.to_string(), raw.to_string());
                let mut usage = orch_core::RunUsage::default();
                usage.observe_event(adapter, &event);
                assert_eq!(usage.tokens_output, Some(0));
                assert_eq!(usage.model.as_deref(), Some("synthetic/model"));
            }
        }
    }

    #[test]
    fn assistant_snapshots_keep_original_identity_and_usage_bytes() {
        for (adapter, claude) in [("claude", true), ("cursor", false)] {
            for (id, parent, inner_parent, input) in [
                ("msg_a", Some(Value::Null), None, 0),
                ("msg_a", Some(Value::Null), None, 0),
                (
                    "msg_b",
                    Some(json!("wrapper-lineage-marker")),
                    Some(json!("inner")),
                    17,
                ),
                ("msg_c", Some(json!(3)), Some(Value::Null), 23),
                ("msg_d", None, None, 0),
            ] {
                let mut raw = json!({"type": "assistant", "message": {
                    "id": id, "role": "assistant", "usage": {"input_tokens": input},
                }});
                if let Some(parent) = parent {
                    raw["parent_tool_use_id"] = parent;
                }
                if let Some(parent) = inner_parent {
                    raw["message"]["parent_tool_use_id"] = parent;
                }
                let event = stream_event(&raw, claude);
                assert_eq!(event.kind, AgentEventKind::Output);
                assert_eq!(event.data.to_string(), raw["message"].to_string());
                let mut usage = orch_core::RunUsage::default();
                usage.observe_event(adapter, &event);
                assert_eq!(usage.tokens_input, Some(input));
                assert_eq!(usage.tokens_output, None);
            }
        }
    }

    #[test]
    fn returns_the_user_prompt_when_there_is_no_system_prompt() {
        assert_eq!(build_full_prompt(None, "do the task"), "do the task");
        assert_eq!(build_full_prompt(Some(""), "do the task"), "do the task");
    }

    #[test]
    fn prepends_the_system_prompt_with_a_double_newline_separator() {
        assert_eq!(
            build_full_prompt(Some("be helpful"), "do the task"),
            "be helpful\n\ndo the task"
        );
    }

    #[test]
    fn preserves_multi_line_prompts() {
        let system = "You are Backend A.\n## Rules\n- No any";
        let user = "## Task: Fix bug\nDescription: crash on startup";
        assert_eq!(
            build_full_prompt(Some(system), user),
            format!("{system}\n\n{user}")
        );
    }

    #[test]
    fn the_separator_is_exactly_two_newlines() {
        let joined = build_full_prompt(Some("sys"), "usr");
        assert_eq!(&joined["sys".len()..joined.len() - "usr".len()], "\n\n");
    }

    #[test]
    fn the_stderr_tail_is_only_appended_when_it_is_non_empty() {
        assert_eq!(append_stderr_tail("boom", "Claude", ""), "boom");
        assert_eq!(
            append_stderr_tail("boom", "Cursor agent", "detail"),
            "boom\n--- Cursor agent stderr (tail) ---\ndetail"
        );
    }

    #[test]
    fn extracts_snake_case_token_usage() {
        let tokens = extract_tokens(
            &json!({ "usage": { "input_tokens": 100, "output_tokens": 50 } }),
            false,
        )
        .expect("usage");
        assert_eq!(
            tokens,
            TokenUsage {
                input: 100,
                output: 50,
                reasoning: 0,
                total: 150,
                cache_read: 0,
                cache_write: 0,
            }
        );
    }

    #[test]
    fn extracts_camel_case_token_usage_including_cache_counters() {
        let tokens = extract_tokens(
            &json!({ "usage": {
                "inputTokens": 50,
                "outputTokens": 25,
                "cacheReadTokens": 10,
                "cacheWriteTokens": 5,
            }}),
            false,
        )
        .expect("usage");
        assert_eq!(
            tokens,
            TokenUsage {
                input: 50,
                output: 25,
                reasoning: 0,
                // Cache counters are informational and excluded from `total`.
                total: 75,
                cache_read: 10,
                cache_write: 5,
            }
        );
    }

    #[test]
    fn the_snake_case_key_wins_over_the_camel_case_one() {
        let tokens = extract_tokens(
            &json!({ "usage": { "input_tokens": 7, "inputTokens": 99 } }),
            false,
        )
        .expect("usage");
        assert_eq!(tokens.input, 7);
    }

    #[test]
    fn a_non_numeric_key_falls_through_to_the_camel_case_one() {
        let tokens = extract_tokens(
            &json!({ "usage": { "input_tokens": "7", "inputTokens": 99 } }),
            false,
        )
        .expect("usage");
        assert_eq!(tokens.input, 99);
    }

    #[test]
    fn usage_without_an_input_count_is_discarded_whole() {
        assert!(extract_tokens(&json!({ "usage": { "output_tokens": 50 } }), false).is_none());
        assert!(extract_tokens(&json!({ "usage": {} }), false).is_none());
        assert!(extract_tokens(&json!({}), false).is_none());
        assert!(extract_tokens(&json!({ "usage": null }), false).is_none());
    }

    #[test]
    fn the_stats_fallback_is_only_consulted_when_asked() {
        let event = json!({ "stats": { "usage": { "input_tokens": 3, "output_tokens": 4 } } });
        assert!(extract_tokens(&event, false).is_none());
        let tokens = extract_tokens(&event, true).expect("usage");
        assert_eq!((tokens.input, tokens.output, tokens.total), (3, 4, 7));
    }

    #[test]
    fn a_direct_usage_object_beats_the_stats_fallback() {
        let tokens = extract_tokens(
            &json!({
                "usage": { "input_tokens": 1 },
                "stats": { "usage": { "input_tokens": 999 } },
            }),
            true,
        )
        .expect("usage");
        assert_eq!(tokens.input, 1);
    }

    #[test]
    fn reasoning_tokens_are_part_of_the_total() {
        let tokens = extract_tokens(
            &json!({ "usage": { "input_tokens": 10, "output_tokens": 4, "reasoning_tokens": 3 } }),
            false,
        )
        .expect("usage");
        assert_eq!((tokens.reasoning, tokens.total), (3, 17));
    }

    #[test]
    fn a_provider_supplied_total_is_ignored_and_recomputed() {
        let tokens = extract_tokens(
            &json!({ "usage": { "input_tokens": 12_416, "output_tokens": 2, "total": 14_502 } }),
            false,
        )
        .expect("usage");
        assert_eq!(tokens.total, 12_418);
    }

    #[test]
    fn stringify_passes_strings_through_and_json_encodes_the_rest() {
        assert_eq!(stringify(&json!("plain")), "plain");
        assert_eq!(stringify(&json!({ "a": 1 })), r#"{"a":1}"#);
        assert_eq!(stringify(&Value::Null), "null");
    }

    #[tokio::test]
    async fn the_version_probe_reports_a_missing_binary_the_way_node_does() {
        let pm = crate::process::SystemProcessManager::new();
        let err = probe_version(&pm, "orch-definitely-not-a-binary")
            .await
            .expect_err("missing binary");
        assert_eq!(err, "spawn orch-definitely-not-a-binary ENOENT");
        assert_eq!(classify(&err), AdapterErrorKind::SpawnFailed);
    }

    #[tokio::test]
    async fn the_version_probe_trims_the_version() {
        // `cargo --version` is not a real adapter probe, but `cargo` is on the
        // PATH wherever this test runs. (`env --version` is GNU-only.)
        let pm = crate::process::SystemProcessManager::new();
        let version = probe_version(&pm, "cargo")
            .await
            .expect("cargo has --version");
        assert!(!version.is_empty());
        assert_eq!(version, version.trim());
    }

    #[tokio::test]
    async fn a_failing_version_probe_reports_the_command_and_its_stderr() {
        let pm = crate::process::SystemProcessManager::new();
        let err = probe_version(&pm, "false").await.expect_err("exit 1");
        assert_eq!(err, "Command failed: false --version\n");
    }

    #[test]
    fn the_system_clock_formats_an_iso_timestamp() {
        let iso = SystemClock.now_iso();
        assert_eq!(iso.len(), 24, "{iso}");
        assert!(iso.ends_with('Z'));
    }
    #[tokio::test]
    async fn version_probe_capture_bounds_both_streams_and_keeps_error_detail() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("probe");
        let pm = crate::process::SystemProcessManager::new();
        for code in [0, 2] {
            // Let a child write the script: a write descriptor in this process
            // could be inherited by another test's fork and cause ETXTBSY
            // (rust-lang/rust#114554). Waiting reaps the sole writer before exec.
            assert!(std::process::Command::new("/bin/sh")
                .env_clear()
                .args(["-c", "printf '%s' \"$1\" > \"$2\"", "sh"])
                .arg(format!(
                "#!/bin/sh\nprintf VERSION_CANARY\n/usr/bin/yes v | /usr/bin/head -c 12582912\nprintf STDERR_CANARY >&2\n/usr/bin/yes e | /usr/bin/head -c 12582912 >&2\nexit {code}\n"
                ))
                .arg(&path)
                .stdin(std::process::Stdio::null())
                .status()
                .unwrap()
                .success());
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
            let result = probe_version(&pm, path.to_str().unwrap()).await;
            if code == 0 {
                let version = result.unwrap();
                assert!(version.starts_with("VERSION_CANARY"));
                assert!(
                    version.len() <= 64 * 1024,
                    "retained {} bytes",
                    version.len()
                );
            } else {
                let error = result.unwrap_err();
                assert!(error.contains("STDERR_CANARY"));
                assert!(error.len() < 66 * 1024, "retained {} bytes", error.len());
            }
        }
    }

    /// A child's stdout that yields `lines`, then fails with EIO where it
    /// would have ended.
    struct EioAfter {
        bytes: std::io::Cursor<Vec<u8>>,
    }

    impl tokio::io::AsyncRead for EioAfter {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            let before = buf.filled().len();
            match std::pin::Pin::new(&mut self.bytes).poll_read(cx, buf) {
                std::task::Poll::Ready(Ok(())) if buf.filled().len() == before => {
                    std::task::Poll::Ready(Err(std::io::Error::from_raw_os_error(5)))
                }
                other => other,
            }
        }
    }

    /// The error a stream raises when its stdout fails with EIO after `lines`.
    /// A line `error:<kind>` is an error event of that kind, `failed:<kind>` a
    /// failed result's `done` event carrying it, `ok` a successful one.
    async fn read_failure_after(lines: &[&str]) -> AdapterError {
        let bytes = lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>();
        let (notifier, exit) = orch_core::process::ExitSignal::channel();
        notifier.notify(orch_core::process::ExitOutcome {
            code: Some(1),
            signal: None,
        });
        let io = ChildIo {
            pid: 1,
            stdout: Some(Box::new(EioAfter {
                bytes: std::io::Cursor::new(bytes.into_bytes()),
            })),
            stderr: None,
            stdin: None,
            exit,
            stderr_tail: Default::default(),
        };
        let kind = |name: &str| -> AdapterErrorKind {
            [
                AdapterErrorKind::AuthFailed,
                AdapterErrorKind::RateLimit,
                AdapterErrorKind::Unknown,
            ]
            .into_iter()
            .find(|kind| kind.as_str() == name)
            .expect("a kind")
        };
        let stream = streaming_events_with_result_failure(
            io,
            move |line| {
                let event = match line.split_once(':') {
                    Some(("error", name)) => {
                        AgentEvent::new(AgentEventKind::Error, "t", serde_json::json!({}))
                            .with_error_kind(kind(name))
                    }
                    Some(("failed", name)) => {
                        AgentEvent::new(AgentEventKind::Done, "t", serde_json::json!({}))
                            .with_error_kind(kind(name))
                    }
                    _ => AgentEvent::new(AgentEventKind::Done, "t", serde_json::json!({})),
                };
                Some((event, None))
            },
            "Test",
            CancellationToken::new(),
            None,
        );
        let mut stream = std::pin::pin!(stream);
        let mut error = None;
        while let Some(item) = stream.next().await {
            if let Err(err) = item {
                error = Some(err);
            }
        }
        error.expect("the stream fails")
    }

    /// A read error is not the failed result's, so its kind is settled from the
    /// error events, whatever the result's kind was and whichever came first.
    #[tokio::test]
    async fn a_read_error_after_a_failed_result_takes_the_last_error_events_kind() {
        for lines in [
            ["error:auth_failed", "failed:unknown"],
            ["error:auth_failed", "failed:rate_limit"],
            ["failed:unknown", "error:auth_failed"],
        ] {
            let failure = read_failure_after(&lines).await;
            assert_eq!(failure.kind, AdapterErrorKind::AuthFailed, "{lines:?}");
            assert_eq!(failure.exit_code, None, "{lines:?}");
            assert_eq!(failure.message, "Input/output error (os error 5)");
        }
        // The last error event wins.
        let failure =
            read_failure_after(&["error:rate_limit", "error:auth_failed", "failed:unknown"]).await;
        assert_eq!(failure.kind, AdapterErrorKind::AuthFailed);
    }

    #[tokio::test]
    async fn a_read_error_after_a_failed_result_without_an_error_event_keeps_its_own_kind() {
        for result in ["failed:unknown", "failed:rate_limit", "failed:auth_failed"] {
            let failure = read_failure_after(&[result]).await;
            assert_eq!(failure.kind, AdapterErrorKind::Unknown, "{result}");
        }
    }

    /// Shared behaviour for every adapter on this stream: with no failed
    /// result there is nothing to take the error for, so it keeps the kind it
    /// classified as. The consumer applies the earlier event's kind itself.
    #[tokio::test]
    async fn a_read_error_without_a_failed_result_keeps_its_own_kind() {
        for lines in [
            vec!["error:auth_failed"],
            vec!["error:auth_failed", "ok"],
            vec![],
        ] {
            let failure = read_failure_after(&lines).await;
            assert_eq!(failure.kind, AdapterErrorKind::Unknown, "{lines:?}");
        }
    }

    // ── Overflow cleanup (#761) ─────────────────────────────────────────────
    //
    // The child is stopped through its owner or not at all. These drive
    // `stop_overflowed_child` and the stream around it with owners scripted by
    // the test, and with one real child, under millisecond bounds. Nothing
    // here can reach a process by number, and no test waits on the production
    // bounds (10 s grace, 5 s settle).

    use orch_core::process::{ChildOwner, ExitOutcome, GroupSignal, SpawnOptions};
    use std::sync::Mutex;
    use tokio::io::AsyncWriteExt;

    const TIGHT: StopBounds = StopBounds {
        grace: Duration::from_millis(80),
        settle: Duration::from_millis(250),
    };
    /// Far above any bounded outcome here, far below a hang.
    const NO_HANG: Duration = Duration::from_secs(20);
    const TERMINATED: ExitOutcome = ExitOutcome {
        code: None,
        signal: Some(15),
    };
    const KILLED: ExitOutcome = ExitOutcome {
        code: None,
        signal: Some(9),
    };

    /// What a scripted owner does with one request.
    #[derive(Clone, Copy)]
    enum Reply {
        /// Answer, and publish the exit if there is one.
        Answer(GroupSignal, Option<ExitOutcome>),
        /// Keep the request unanswered, as an owner that is slow or stuck.
        Hold,
        /// Drop it unserved, publishing nothing.
        Drop,
        /// The leader exited first: publish its exit and drop the request
        /// unserved, as the owner does when it reaps before serving.
        Reaped(ExitOutcome),
    }

    /// An owner that records each requested signal and replies by `respond`.
    /// It runs until every sender is gone, holding what it was told to hold.
    fn scripted_owner(
        mut owner: ChildOwner,
        respond: impl Fn(Signal) -> Reply + Send + 'static,
    ) -> Arc<Mutex<Vec<Signal>>> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some(request) = owner.next_request().await {
                let signal = request.signal();
                record.lock().unwrap().push(signal);
                match respond(signal) {
                    Reply::Answer(answer, exit) => {
                        request.answer(answer);
                        if let Some(outcome) = exit {
                            owner.notify(outcome);
                        }
                    }
                    Reply::Hold => held.push(request),
                    Reply::Drop => {}
                    Reply::Reaped(outcome) => owner.notify(outcome),
                }
            }
        });
        seen
    }

    fn seen(signals: &Arc<Mutex<Vec<Signal>>>) -> Vec<Signal> {
        signals.lock().unwrap().clone()
    }

    async fn stopped_within(exit: &ExitSignal, bounds: StopBounds) -> (bool, Duration) {
        let started = std::time::Instant::now();
        let stopped = tokio::time::timeout(NO_HANG, stop_overflowed_child(exit, bounds))
            .await
            .expect("the stop is bounded");
        (stopped, started.elapsed())
    }

    #[tokio::test]
    async fn a_stop_signals_through_the_owner_and_confirms_the_leaders_exit() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| {
            Reply::Answer(GroupSignal::Delivered, Some(TERMINATED))
        });
        let (stopped, _) = stopped_within(&exit, TIGHT).await;
        assert!(stopped);
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    /// A leader that ignores SIGTERM gets exactly one SIGKILL after the grace,
    /// and the stop is confirmed only by the exit that follows it.
    #[tokio::test]
    async fn a_leader_that_ignores_sigterm_is_killed_after_the_grace() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |signal| match signal {
            Signal::Kill => Reply::Answer(GroupSignal::Delivered, Some(KILLED)),
            _ => Reply::Answer(GroupSignal::Delivered, None),
        });
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(stopped);
        assert_eq!(seen(&signals), [Signal::Term, Signal::Kill]);
        assert!(took >= TIGHT.grace, "{took:?}: killed before the grace");
        assert!(took < TIGHT.grace + TIGHT.settle, "{took:?}");
    }

    /// Refused SIGTERM is no reason to wait out the grace: the owner's own
    /// handle may still be able to kill the leader.
    #[tokio::test]
    async fn a_refused_sigterm_goes_straight_to_the_owners_kill() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |signal| match signal {
            Signal::Kill => Reply::Answer(GroupSignal::Delivered, Some(KILLED)),
            _ => Reply::Answer(GroupSignal::Failed, None),
        });
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(stopped);
        assert_eq!(seen(&signals), [Signal::Term, Signal::Kill]);
        assert!(took < TIGHT.grace, "{took:?}: waited out the grace");
    }

    /// The leader exits while the request is in flight: the owner reaps it and
    /// drops the request unserved. Nothing was signalled, and the exit it
    /// published is what confirms the stop. This is the pid-reuse window of the
    /// old path, where a number was signalled after the reap.
    #[tokio::test]
    async fn a_leader_that_exits_while_the_request_is_pending_is_confirmed_unsignalled() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| {
            Reply::Reaped(ExitOutcome {
                code: Some(0),
                signal: None,
            })
        });
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(stopped);
        assert!(took < TIGHT.settle, "{took:?}");
        // The request was made, and not served: it was never escalated.
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    /// A request the owner drops with no exit published says nothing about the
    /// child: it is not confirmed, and not signalled again by any other route.
    #[tokio::test]
    async fn a_request_dropped_with_no_exit_published_is_not_a_confirmed_stop() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| Reply::Drop);
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(!stopped);
        assert!(took < 4 * TIGHT.settle, "{took:?}");
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    /// Reaped before the request: the owner is gone, but its affirmed exit
    /// stays published.
    #[tokio::test]
    async fn an_already_reaped_leader_is_confirmed_without_any_signal() {
        let (owner, exit) = ExitSignal::owned_channel();
        owner.notify(ExitOutcome {
            code: Some(0),
            signal: None,
        });
        drop(owner);
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(stopped);
        assert!(took < TIGHT.settle, "{took:?}");
        // An owner that answers `Reaped` is the same case.
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| {
            Reply::Answer(
                GroupSignal::Reaped,
                Some(ExitOutcome {
                    code: Some(1),
                    signal: None,
                }),
            )
        });
        let (stopped, _) = stopped_within(&exit, TIGHT).await;
        assert!(stopped);
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    /// Without an owner nothing can be signalled and no number is tried: the
    /// leader's own exit is all that is waited for, within `settle`.
    #[tokio::test]
    async fn an_unowned_child_is_never_signalled_and_the_wait_is_bounded() {
        let (_notifier, exit) = ExitSignal::channel();
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(!stopped);
        assert!(took >= TIGHT.settle, "{took:?}");
        assert!(took < 4 * TIGHT.settle, "{took:?}: not bounded by `settle`");
    }

    #[tokio::test]
    async fn an_unowned_child_that_exits_within_the_bound_is_confirmed() {
        let (notifier, exit) = ExitSignal::channel();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            notifier.notify(ExitOutcome {
                code: Some(0),
                signal: None,
            });
        });
        let (stopped, _) = stopped_within(&exit, TIGHT).await;
        assert!(stopped);
    }

    /// An owner that vanished without publishing proves nothing, at once.
    #[tokio::test]
    async fn a_lost_exit_is_not_a_confirmed_stop() {
        let (owner, exit) = ExitSignal::owned_channel();
        drop(owner);
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(!stopped);
        assert!(took < TIGHT.settle, "{took:?}");
    }

    /// A failed reap publishes an outcome with neither a code nor a signal,
    /// which is not evidence that the child exited.
    #[tokio::test]
    async fn an_unaffirmed_outcome_is_not_a_confirmed_stop() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| {
            Reply::Answer(GroupSignal::Delivered, Some(ExitOutcome::default()))
        });
        let (stopped, _) = stopped_within(&exit, TIGHT).await;
        assert!(!stopped);
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    /// A signal that was delivered but never followed by an exit, and an owner
    /// that never answers: every wait is bounded and the answer is `false`.
    #[tokio::test]
    async fn a_stop_that_never_settles_is_bounded_and_unconfirmed() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| Reply::Answer(GroupSignal::Delivered, None));
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(!stopped);
        assert_eq!(seen(&signals), [Signal::Term, Signal::Kill]);
        assert!(took < TIGHT.grace + 3 * TIGHT.settle, "{took:?}");

        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| Reply::Hold);
        let (stopped, took) = stopped_within(&exit, TIGHT).await;
        assert!(!stopped);
        assert!(took < 4 * TIGHT.settle, "{took:?}");
        // A request nothing answers is unanswered for good: nothing was sent
        // by number to make up for it.
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    // The stream: the same stop, wrapped in a run that overflowed.

    const LIMIT: usize = 64;
    const STOPPED: &str = "Test stdout frame exceeded 64 bytes; the run was stopped";
    const UNCONFIRMED: &str =
        "Test stdout frame exceeded 64 bytes; the child could not be confirmed stopped";

    /// Run the stream over a child whose stdout is `LIMIT + 1` bytes with no
    /// LF and then stays open, as a live child's would. `cancel` may cancel
    /// the run, once `cancel_after` has elapsed.
    async fn overflow(
        exit: ExitSignal,
        cancel: CancellationToken,
        cancel_after: Option<Duration>,
    ) -> Result<Vec<AgentEvent>, AdapterError> {
        let (mut child_stdout, stdout) = tokio::io::duplex(4096);
        child_stdout.write_all(&[b'x'; LIMIT + 1]).await.unwrap();
        let io = ChildIo {
            pid: 1,
            stdout: Some(Box::new(stdout)),
            stderr: None,
            stdin: None,
            exit,
            stderr_tail: Default::default(),
        };
        let stream = streaming_events_with_result_failure(
            io,
            |_| None,
            "Test",
            cancel.clone(),
            Some(FrameLimit {
                max_bytes: LIMIT,
                bounds: TIGHT,
            }),
        );
        if let Some(delay) = cancel_after {
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                cancel.cancel();
            });
        }
        let mut stream = std::pin::pin!(stream);
        let mut events = Vec::new();
        let drained = tokio::time::timeout(NO_HANG, async {
            while let Some(item) = stream.next().await {
                events.push(item?);
            }
            Ok(())
        })
        .await
        .expect("the stream is bounded");
        // The child's end of stdout stayed open until the stream was done.
        drop(child_stdout);
        drained.map(|()| events)
    }

    #[tokio::test]
    async fn an_overflow_stops_the_child_through_its_owner_and_says_so() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| {
            Reply::Answer(GroupSignal::Delivered, Some(TERMINATED))
        });
        let failure = overflow(exit, CancellationToken::new(), None)
            .await
            .expect_err("the run fails");
        assert_eq!(failure.message, STOPPED);
        assert_eq!(failure.kind, AdapterErrorKind::ProcessCrash);
        assert_eq!(failure.exit_code, None);
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    /// Whatever the owner could not confirm, the public text says so, fixed and
    /// without anything the child or the owner reported.
    #[tokio::test]
    async fn an_unconfirmed_stop_is_reported_as_such_in_fixed_text() {
        // An owner that could not signal, one that is gone, and no owner at all
        // (what the fakes give).
        let (owner, refusing) = ExitSignal::owned_channel();
        let _signals = scripted_owner(owner, |_| Reply::Answer(GroupSignal::Failed, None));
        let (owner, lost) = ExitSignal::owned_channel();
        drop(owner);
        let (_notifier, unowned) = ExitSignal::channel();
        for (name, exit) in [("refused", refusing), ("lost", lost), ("unowned", unowned)] {
            let failure = overflow(exit, CancellationToken::new(), None)
                .await
                .expect_err("the run fails");
            assert_eq!(failure.message, UNCONFIRMED, "{name}");
            assert_eq!(failure.kind, AdapterErrorKind::ProcessCrash, "{name}");
            assert_eq!(failure.exit_code, None, "{name}");
        }
    }

    /// A child already gone, or gone while the frame was read, is stopped.
    #[tokio::test]
    async fn an_overflow_from_a_child_that_already_exited_is_reported_stopped_without_a_signal() {
        let (owner, exit) = ExitSignal::owned_channel();
        owner.notify(ExitOutcome {
            code: Some(0),
            signal: None,
        });
        // The owner is gone once it has reaped, so nothing can be asked of it.
        drop(owner);
        let failure = overflow(exit, CancellationToken::new(), None)
            .await
            .expect_err("the run fails");
        assert_eq!(failure.message, STOPPED);
        assert_eq!(failure.kind, AdapterErrorKind::ProcessCrash);
    }

    /// Cancelled while the owner's answer is pending: the run was aborted, not
    /// failed, so no error is delivered, and the stop still ran to the end.
    #[tokio::test]
    async fn a_cancellation_during_the_pending_stop_outranks_the_overflow() {
        let (owner, exit) = ExitSignal::owned_channel();
        // Answered only after the cancellation, so the stop is pending when
        // the token fires.
        let signals = scripted_owner(owner, |_| Reply::Hold);
        let cancel = CancellationToken::new();
        let events = overflow(exit, cancel.clone(), Some(Duration::from_millis(40)))
            .await
            .expect("a cancelled run reports no overflow");
        assert!(events.is_empty());
        assert!(cancel.is_cancelled());
        assert_eq!(seen(&signals), [Signal::Term]);
    }

    /// Cancelled during the grace: the stop is not cut short, it runs to its
    /// bound (the leader never exits here), and the run still reports nothing.
    #[tokio::test]
    async fn a_cancellation_during_the_grace_does_not_cut_the_stop_short() {
        let (owner, exit) = ExitSignal::owned_channel();
        let signals = scripted_owner(owner, |_| Reply::Answer(GroupSignal::Delivered, None));
        let cancel = CancellationToken::new();
        let events = overflow(exit, cancel.clone(), Some(Duration::from_millis(20)))
            .await
            .expect("a cancelled run reports no overflow");
        assert!(events.is_empty());
        assert!(cancel.is_cancelled());
        assert_eq!(seen(&signals), [Signal::Term, Signal::Kill]);
    }

    /// A cancellation that came before the overflow is read ends the run
    /// without stopping anything: that is the canceller's.
    #[tokio::test]
    async fn a_run_cancelled_before_the_overflow_stops_nothing() {
        let (owner, exit) = ExitSignal::owned_channel();
        // The canceller's own stop has ended the child, which is what the
        // stream's existing exit wait after a cancellation relies on.
        owner.notify(TERMINATED);
        let signals = scripted_owner(owner, |_| Reply::Answer(GroupSignal::Delivered, None));
        let cancel = CancellationToken::new();
        cancel.cancel();
        let events = overflow(exit, cancel, None).await.expect("no failure");
        assert!(events.is_empty());
        assert!(seen(&signals).is_empty(), "nothing was asked of the owner");
    }

    /// The real owner, with a real leader that ignores SIGTERM: the group is
    /// signalled by its owner, escalated to SIGKILL after the grace, and the
    /// run's failure says it was stopped. No pid is used by the adapter side.
    #[tokio::test]
    async fn a_real_child_that_ignores_sigterm_is_killed_through_its_owner() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Ignore SIGTERM before writing the overflow. Exec keeps the same
        // leader and trap disposition without leaving a sleeper descendant.
        // Natural exit must outlast the full test timeout, even if escalation fails.
        let leader_lifetime = NO_HANG.as_secs() + 10;
        let script = format!(
            "trap '' TERM; head -c {} /dev/zero | tr '\\0' x; exec sleep {leader_lifetime}",
            LIMIT + 1
        );
        let child = crate::process::SystemProcessManager::new()
            .spawn(
                "/bin/sh",
                &["-c".to_owned(), script],
                SpawnOptions {
                    cwd: dir.path().to_owned(),
                    ..SpawnOptions::default()
                },
            )
            .expect("spawn");
        let exit = child.exit.clone();
        let io = ChildIo {
            pid: child.pid,
            stdout: child.stdout,
            stderr: None,
            stdin: None,
            exit: child.exit,
            stderr_tail: Default::default(),
        };
        let stream = streaming_events_with_result_failure(
            io,
            |_| None,
            "Test",
            CancellationToken::new(),
            Some(FrameLimit {
                max_bytes: LIMIT,
                bounds: StopBounds {
                    grace: Duration::from_millis(300),
                    settle: Duration::from_secs(5),
                },
            }),
        );
        let mut stream = std::pin::pin!(stream);
        let failure = tokio::time::timeout(NO_HANG, async {
            while let Some(item) = stream.next().await {
                if let Err(err) = item {
                    return err;
                }
            }
            panic!("the run should fail");
        })
        .await
        .expect("bounded");
        assert_eq!(failure.message, STOPPED);
        let outcome = exit.try_get().expect("the leader was reaped");
        assert_eq!(outcome.signal, Some(9), "SIGTERM was ignored: {outcome:?}");
    }
}
