//! Codex CLI adapter for `kind = "codex"`.
//!
//! Spawns `codex exec --json -` and pipes the prompt on stdin, which avoids
//! `ARG_MAX` limits on long prompts.

use std::sync::Arc;

use async_trait::async_trait;
use orch_core::adapter::{
    Adapter, AdapterError, AdapterTestResult, AgentEvent, AgentEventKind, ExecuteHandle,
    ExecuteParams,
};
use orch_core::clock::Clock;
use orch_core::process::{DEFAULT_KILL_GRACE, ProcessManager, SpawnOptions, StdioMode};
use orch_core::{RunUsage, UsageFeed};
use orch_domain::{TokenUsage, extract_error_message, is_model_metadata_warning};
use serde_json::{Map, Value};
use tokio::io::AsyncWriteExt;

use super::util::{
    build_full_prompt, classify, extract_tokens, probe_version, reported_failure,
    streaming_events_with_terminal_reports, system_clock, version_probe_failure,
};
use crate::process::spawn::{ChildWriter, StderrPolicy, spawn_child};

const INSTALL_HINT: &str = "Codex CLI not found. Install: npm i -g @openai/codex";

pub struct CodexAdapter {
    process_manager: Arc<dyn ProcessManager>,
    clock: Arc<dyn Clock>,
}

impl CodexAdapter {
    pub fn new(process_manager: Arc<dyn ProcessManager>) -> Self {
        CodexAdapter {
            process_manager,
            clock: system_clock(),
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// The one launch behind [`Adapter::execute`] and
    /// [`Adapter::execute_observing`]: same child, same parser, with the feed
    /// attached only to the second.
    fn launch(
        &self,
        params: ExecuteParams,
        usage: Option<UsageFeed>,
    ) -> Result<ExecuteHandle, AdapterError> {
        let args = build_args(&params)?;
        let mut io = spawn_child(
            &self.process_manager,
            "codex",
            &args,
            SpawnOptions {
                cwd: params.workspace,
                env: params.env,
                // stdin must be a pipe to carry the prompt.
                stdin: StdioMode::Pipe,
                inherit_env: params.inherit_env,
            },
            StderrPolicy::Tail,
            &params.cancel,
        )?;

        // Codex has no native `--system-prompt`, so it is prepended.
        write_prompt(
            io.stdin.take(),
            build_full_prompt(params.system_prompt.as_deref(), &params.prompt),
        );

        let pid = io.pid;
        let clock = Arc::clone(&self.clock);
        let events = streaming_events_with_terminal_reports(
            io,
            observing_event_parser_with_reports(clock, usage),
            "Codex",
            params.cancel,
        );
        Ok(ExecuteHandle { pid, events })
    }
}

impl std::fmt::Debug for CodexAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodexAdapter").finish_non_exhaustive()
    }
}

fn build_args(params: &ExecuteParams) -> Result<Vec<String>, AdapterError> {
    let effort = super::effort::selection("codex", &params.config)?;
    let mut args = vec![
        "exec".to_owned(),
        "--json".to_owned(),
        "--sandbox".to_owned(),
        // Autonomous agents cannot answer an approval prompt.
        "danger-full-access".to_owned(),
    ];

    if let Some(model) = &effort.model {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    args.extend(effort.args);

    // Read the prompt from stdin.
    args.push("-".to_owned());
    Ok(args)
}

/// A single write of the combined prompt with **no trailing newline**, then
/// close stdin.
fn write_prompt(stdin: Option<ChildWriter>, prompt: String) {
    let Some(mut stdin) = stdin else {
        return;
    };
    tokio::spawn(async move {
        if let Err(err) = stdin.write_all(prompt.as_bytes()).await {
            tracing::warn!(error = %err, "failed to write the codex prompt to stdin");
            return;
        }
        // `proc.stdin.end()` — codex waits for EOF before it starts.
        if let Err(err) = stdin.shutdown().await {
            tracing::debug!(error = %err, "failed to close codex stdin");
        }
    });
}

/// Codex reports the same provider failure twice (once as an `error` record,
/// once inside `turn.failed`). Retain corrections to the usable observations
/// supplied for that message, including when different records carry them.
#[cfg(test)]
fn event_parser(clock: Arc<dyn Clock>) -> impl FnMut(&str) -> Option<AgentEvent> + Send + 'static {
    let mut parse = event_parser_with_reports(clock);
    move |line| parse(line, &mut None)
}

fn event_parser_with_reports(
    clock: Arc<dyn Clock>,
) -> impl FnMut(&str, &mut Option<AdapterError>) -> Option<AgentEvent> + Send + 'static {
    let mut last_error: Option<(String, ErrorObservation)> = None;

    move |line, report| {
        let mut event = parse_event(line, clock.as_ref())?;
        if event.kind == AgentEventKind::Done {
            *report = None;
        } else if event.data["raw"]["type"].as_str() == Some("turn.failed") {
            // A preceding generic error can make the terminal diagnostic a
            // duplicate. Settle the outcome before deduplicating the event.
            let message = event.data["message"]
                .as_str()
                .filter(|message| !message.is_empty())
                .unwrap_or("Codex reported a failed turn");
            *report = Some(reported_failure(&event, message.to_owned()));
        }
        if event.kind != AgentEventKind::Error {
            last_error = None;
            return Some(event);
        }

        let message = extract_error_message(&event.data);
        let observation = ErrorObservation::from_event(&event);
        if !message.is_empty()
            && let Some((previous, known)) = &mut last_error
            && previous == &message
        {
            let first_legacy_tokens = observation.has_legacy_tokens && !known.has_legacy_tokens;
            if !known.update(&observation) && !first_legacy_tokens {
                return None;
            }
            // The collector replaces its legacy snapshot on every error with
            // tokens. A nullable correction can be useful even when its legacy
            // snapshot is sparse or has defaulted counters.
            if first_legacy_tokens {
                known.has_legacy_tokens = true;
            } else {
                event.tokens = None;
            }
            // The first diagnostic already contains the original provider data.
            // Retain only the observed fields on a repeat the old parser dropped.
            event.data["raw"] = observation.into_raw(event.data["raw"]["type"].clone());
        } else {
            last_error = Some((message, observation));
        }
        Some(event)
    }
}

/// [`event_parser`], also offering `usage` the decoded top-level record of every
/// line the parser drops: lifecycle starts, items with nothing to show, and a
/// repeated failure it suppresses. What the parser emits is exactly what
/// [`event_parser`] emits, so nothing else changes (ADR 0033). An emitted
/// record never reaches the feed, and neither does anything nested in a
/// record: the collector reads emitted events itself.
#[cfg(test)]
fn observing_event_parser(
    clock: Arc<dyn Clock>,
    usage: UsageFeed,
) -> impl FnMut(&str) -> Option<AgentEvent> + Send + 'static {
    let mut parse = observing_event_parser_with_reports(clock, Some(usage));
    move |line| parse(line, &mut None)
}

fn observing_event_parser_with_reports(
    clock: Arc<dyn Clock>,
    usage: Option<UsageFeed>,
) -> impl FnMut(&str, &mut Option<AdapterError>) -> Option<AgentEvent> + Send + 'static {
    let mut parse = event_parser_with_reports(clock);

    move |line, report| {
        let event = parse(line, report);
        if event.is_none()
            && let Some(usage) = &usage
            && let Ok(record) = serde_json::from_str::<Value>(line)
        {
            usage.observe_dropped(&record);
        }
        event
    }
}

const ERROR_COUNTER_KEYS: [&str; 4] = [
    "input_tokens",
    "output_tokens",
    "reasoning_output_tokens",
    "cached_input_tokens",
];

struct ErrorObservation {
    /// What the record sent, per [`ERROR_COUNTER_KEYS`]: all `into_raw` re-emits.
    counters: [Option<i64>; ERROR_COUNTER_KEYS.len()],
    /// The count the record sent under each of [`RunUsage::CODEX_CACHE_WRITE_KEYS`],
    /// each valid one under its own spelling: all `into_raw` re-emits. Only the
    /// native count, the last, is compared; the others take part through
    /// `cache_write`.
    cache_write_keys: [Option<i64>; RunUsage::CODEX_CACHE_WRITE_KEYS.len()],
    /// The cache write `RunUsage` takes from the record: the first valid alias,
    /// else the native count. Compared in place of the alias keys, because an
    /// alias that is malformed or absent hands the count to the native key, and
    /// that move is a correction the alias keys alone cannot see. A record that
    /// only changes which key carries the count is no correction.
    cache_write: Option<i64>,
    model: Option<String>,
    has_legacy_tokens: bool,
}

impl ErrorObservation {
    fn from_event(event: &AgentEvent) -> Self {
        let mut usage = RunUsage::default();
        usage.observe_event("codex", event);
        Self {
            counters: [
                usage.tokens_input,
                usage.tokens_output,
                usage.tokens_reasoning,
                usage.tokens_cache_read,
            ],
            // The wire keys behind `usage.tokens_cache_write`, read in place.
            cache_write_keys: RunUsage::codex_cache_write_counts(&event.data["raw"]["usage"]),
            cache_write: usage.tokens_cache_write,
            model: usage
                .model
                .filter(|model| !model.chars().any(char::is_control)),
            has_legacy_tokens: event.tokens.is_some() && usage.tokens_input.is_some(),
        }
    }

    fn update(&mut self, supplied: &Self) -> bool {
        let mut changed = false;
        // The native count has a slot of its own: a changed native count behind
        // a winning alias is still a correction.
        let [.., known_native] = &mut self.cache_write_keys;
        let [.., supplied_native] = supplied.cache_write_keys;
        let counters = self.counters.iter_mut().zip(supplied.counters).chain([
            (&mut self.cache_write, supplied.cache_write),
            (known_native, supplied_native),
        ]);
        for (previous, current) in counters {
            if current.is_some() && *previous != current {
                *previous = current;
                changed = true;
            }
        }
        if supplied.model.is_some() && self.model != supplied.model {
            self.model.clone_from(&supplied.model);
            changed = true;
        }
        changed
    }

    fn into_raw(self, kind: Value) -> Value {
        let counters = ERROR_COUNTER_KEYS
            .into_iter()
            .zip(self.counters)
            .chain(
                RunUsage::CODEX_CACHE_WRITE_KEYS
                    .into_iter()
                    .zip(self.cache_write_keys),
            )
            .filter_map(|(key, count)| Some((key.to_owned(), Value::from(count?))))
            .collect::<Map<_, _>>();
        let mut raw = Map::from_iter([("type".to_owned(), kind)]);
        if !counters.is_empty() {
            raw.insert("usage".to_owned(), Value::Object(counters));
        }
        if let Some(model) = self.model {
            raw.insert("model".to_owned(), Value::String(model));
        }
        Value::Object(raw)
    }
}

fn parse_event(line: &str, clock: &dyn Clock) -> Option<AgentEvent> {
    if line.trim().is_empty() {
        return None;
    }

    let Ok(parsed) = serde_json::from_str::<Value>(line) else {
        return Some(AgentEvent::new(
            AgentEventKind::Output,
            clock.now_iso(),
            Value::String(line.to_owned()),
        ));
    };

    let timestamp = clock.now_iso();
    match parsed.get("type").and_then(Value::as_str).unwrap_or("") {
        // Provider lifecycle noise carries no user-facing information.
        "thread.started" | "turn.started" | "item.started" => None,

        "turn.completed" => {
            let tokens = extract_tokens(&parsed, false);
            let mut data = Map::new();
            // A falsy (empty) result is omitted, as `result ? { result } : {}`.
            if let Some(result) = parsed.get("result").and_then(Value::as_str)
                && !result.is_empty()
            {
                data.insert("result".to_owned(), Value::String(result.to_owned()));
            }
            data.insert("raw".to_owned(), parsed);
            let mut event = AgentEvent::new(AgentEventKind::Done, timestamp, Value::Object(data));
            event.tokens = tokens;
            Some(event)
        }

        "turn.failed" => {
            let tokens = extract_tokens(&parsed, false);
            let value = coalesce_error(&parsed);
            Some(error_or_warning(timestamp, parsed, &value, tokens))
        }

        "item.completed" => {
            let item = match parsed.get("item") {
                Some(item) if !item.is_null() => item.clone(),
                _ => Value::Object(Map::new()),
            };
            parse_item(timestamp, item)
        }

        "error" => {
            let value = coalesce_error(&parsed);
            Some(error_or_warning(timestamp, parsed, &value, None))
        }

        _ => text_output(timestamp, &parsed, parsed.clone()),
    }
}

fn parse_item(timestamp: String, item: Value) -> Option<AgentEvent> {
    let item_type = item
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    match item_type.as_str() {
        "agent_message" => {
            let text = item.get("text").and_then(Value::as_str).unwrap_or("");
            if text.is_empty() {
                return None;
            }
            Some(AgentEvent::new(
                AgentEventKind::Output,
                timestamp,
                json_with_raw([("text", Value::String(text.to_owned()))], &item),
            ))
        }

        "reasoning" => None,

        "command_execution" => {
            let command = item.get("command").and_then(Value::as_str).unwrap_or("");
            if command.is_empty() {
                return None;
            }
            let mut fields = vec![("command", Value::String(command.to_owned()))];
            if let Some(result) = item.get("aggregated_output").and_then(Value::as_str) {
                fields.push(("result", Value::String(result.to_owned())));
            }
            Some(AgentEvent::new(
                AgentEventKind::Command,
                timestamp,
                json_with_raw(fields, &item),
            ))
        }

        "file_change" => {
            let paths: Vec<Value> = item
                .get("changes")
                .and_then(Value::as_array)
                .map(|changes| {
                    changes
                        .iter()
                        .filter_map(|change| change.get("path").and_then(Value::as_str))
                        .filter(|path| !path.is_empty())
                        .map(|path| Value::String(path.to_owned()))
                        .collect()
                })
                .unwrap_or_default();
            Some(AgentEvent::new(
                AgentEventKind::FileChange,
                timestamp,
                json_with_raw([("paths", Value::Array(paths))], &item),
            ))
        }

        "tool_use" | "mcp_tool_call" => {
            let name = item
                .get("name")
                .and_then(Value::as_str)
                .or_else(|| item.get("tool").and_then(Value::as_str))
                .unwrap_or(&item_type)
                .to_owned();
            let mut fields = vec![("name", Value::String(name))];
            // `'input' in item` — presence, so an explicit null survives.
            if let Some(input) = item.get("input") {
                fields.push(("input", input.clone()));
            }
            Some(AgentEvent::new(
                AgentEventKind::ToolCall,
                timestamp,
                json_with_raw(fields, &item),
            ))
        }

        "web_search" => {
            let mut input = Map::new();
            if let Some(query) = item.get("query").and_then(Value::as_str) {
                input.insert("query".to_owned(), Value::String(query.to_owned()));
            }
            if let Some(action) = item.get("action") {
                input.insert("action".to_owned(), action.clone());
            }
            Some(AgentEvent::new(
                AgentEventKind::ToolCall,
                timestamp,
                json_with_raw(
                    [
                        ("name", Value::String("web_search".to_owned())),
                        ("input", Value::Object(input)),
                    ],
                    &item,
                ),
            ))
        }

        "tool_result" => text_output(timestamp, &item, item.clone()),

        "error" => Some(error_or_warning(timestamp, item.clone(), &item, None)),

        _ => text_output(timestamp, &item, item.clone()),
    }
}

/// `{ …fields, raw }` — `raw` last.
fn json_with_raw<I>(fields: I, raw: &Value) -> Value
where
    I: IntoIterator<Item = (&'static str, Value)>,
{
    let mut data = Map::new();
    for (key, value) in fields {
        data.insert(key.to_owned(), value);
    }
    data.insert("raw".to_owned(), raw.clone());
    Value::Object(data)
}

/// `parsed.error ?? parsed`.
fn coalesce_error(parsed: &Value) -> Value {
    match parsed.get("error") {
        Some(error) if !error.is_null() => error.clone(),
        _ => parsed.clone(),
    }
}

/// `item.text`, else `item.content`, else `item.message`, if a string.
fn extract_item_text(item: &Value) -> Option<&str> {
    for key in ["text", "content", "message"] {
        if let Some(Value::String(text)) = item.get(key) {
            return Some(text);
        }
    }
    None
}

fn text_output(timestamp: String, source: &Value, raw: Value) -> Option<AgentEvent> {
    let text = extract_item_text(source).filter(|text| !text.is_empty())?;
    Some(AgentEvent::new(
        AgentEventKind::Output,
        timestamp,
        json_with_raw([("text", Value::String(text.to_owned()))], &raw),
    ))
}

/// Codex reports a recoverable model-metadata cache miss as an error item;
/// that one case becomes an `output` event with a `⚠` prefix instead.
fn error_or_warning(
    timestamp: String,
    raw: Value,
    value: &Value,
    tokens: Option<TokenUsage>,
) -> AgentEvent {
    let message = extract_error_message(value);
    if is_model_metadata_warning(&message) {
        return AgentEvent::new(
            AgentEventKind::Output,
            timestamp,
            json_with_raw([("text", Value::String(format!("⚠ {message}")))], &raw),
        );
    }

    let mut event = AgentEvent::new(
        AgentEventKind::Error,
        timestamp,
        json_with_raw([("message", Value::String(message.clone()))], &raw),
    )
    .with_error_kind(classify(&message));
    event.tokens = tokens;
    event
}

#[async_trait]
impl Adapter for CodexAdapter {
    fn kind(&self) -> &'static str {
        "codex"
    }

    async fn test(&self) -> AdapterTestResult {
        match probe_version(self.process_manager.as_ref(), "codex").await {
            Ok(version) => AdapterTestResult::ok(version),
            Err(message) => version_probe_failure(INSTALL_HINT, &message),
        }
    }

    fn execute(&self, params: ExecuteParams) -> Result<ExecuteHandle, AdapterError> {
        self.launch(params, None)
    }

    fn execute_observing(
        &self,
        params: ExecuteParams,
        usage: UsageFeed,
    ) -> Result<ExecuteHandle, AdapterError> {
        self.launch(params, Some(usage))
    }

    async fn stop(&self, pid: u32) -> orch_core::Result<()> {
        self.process_manager
            .kill_with_grace(pid, DEFAULT_KILL_GRACE)
            .await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::util::streaming_events;
    use super::*;
    use crate::process::line_reader::MAX_LINE_LEN;
    use crate::process::spawn::ChildIo;
    use futures::StreamExt;
    use orch_core::RunUsage;
    use orch_core::process::{ExitOutcome, ExitSignal};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn duplicate_error_retains_new_usage_before_a_crash_and_truncation() {
        const ERROR: &str = r#"{"type":"error","message":"synthetic provider failure"}"#;
        const REPORT: &str = r#"{"type":"turn.failed","error":{"message":"synthetic provider failure"},"usage":{"input_tokens":100,"cached_input_tokens":40,"cache_write_input_tokens":60,"output_tokens":10,"reasoning_output_tokens":0}}"#;
        let oversized = serde_json::json!({
            "type": "turn.completed",
            "usage": {"input_tokens": 999},
            "result": "x".repeat(MAX_LINE_LEN),
        });
        let stdout = format!("{ERROR}\n{REPORT}\n{ERROR}\n{REPORT}\n{oversized}\n");
        let io = ChildIo {
            pid: 4242,
            stdout: Some(Box::new(std::io::Cursor::new(stdout.into_bytes()))),
            stderr: None,
            stdin: None,
            exit: ExitSignal::resolved(ExitOutcome {
                code: Some(1),
                signal: None,
            }),
            stderr_tail: Default::default(),
        };
        let mut stream = streaming_events(
            io,
            event_parser(system_clock()),
            "Codex",
            CancellationToken::new(),
        );
        let mut usage = RunUsage::default();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.kind, AgentEventKind::Error);
        usage.observe_event("codex", &first);
        assert_eq!(usage, RunUsage::default());

        let second = stream.next().await.unwrap().unwrap();
        assert_eq!(second.kind, AgentEventKind::Error);
        assert_eq!(second.data["raw"]["usage"]["cache_write_input_tokens"], 60);
        usage.observe_event("codex", &second);
        assert_eq!(usage.tokens_input, Some(100));
        assert_eq!(usage.tokens_output, Some(10));
        assert_eq!(usage.tokens_cache_read, Some(40));
        assert_eq!(usage.tokens_cache_write, Some(60));
        assert_eq!(usage.tokens_reasoning, Some(0));

        let fragment = stream.next().await.unwrap().unwrap();
        assert_eq!(fragment.kind, AgentEventKind::Output);
        assert_eq!(fragment.data.as_str().unwrap().len(), MAX_LINE_LEN);
        let before = usage.clone();
        usage.observe_event("codex", &fragment);
        assert_eq!(usage, before);
        assert!(stream.next().await.unwrap().is_err());
        assert!(stream.next().await.is_none());
    }

    #[test]
    fn duplicate_error_retains_sparse_observations_and_accepts_corrections_until_reset() {
        let mut parse = event_parser(system_clock());
        let model = r#"{"type":"error","message":"synthetic","model":"synthetic/model"}"#;
        let usage = r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"output_tokens":0,"provider_detail":"usage-marker"},"provider_detail":"wrapper-marker"}"#;
        let correction = r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"output_tokens":"bad","outputTokens":2,"cache_write_input_tokens":0}}"#;
        let alias = r#"{"type":"error","message":"synthetic","usage":{"output_tokens":2,"cache_write_input_tokens":0}}"#;
        let other = r#"{"type":"error","message":"different error"}"#;
        let done = r#"{"type":"turn.completed","result":"recovered"}"#;

        let mut observed = RunUsage::default();
        observed.observe_event("codex", &parse(model).unwrap());
        let event = parse(usage).unwrap();
        assert_eq!(event.kind, AgentEventKind::Error);
        assert_eq!(
            event.data,
            serde_json::json!({"message":"synthetic","raw":{"type":"turn.failed","usage":{"output_tokens":0}}})
        );
        observed.observe_event("codex", &event);
        assert_eq!(observed.model.as_deref(), Some("synthetic/model"));
        assert_eq!(observed.tokens_output, Some(0));
        assert!(parse(model).is_none());
        assert!(parse(usage).is_none());

        let event = parse(correction).unwrap();
        assert_eq!(event.data["raw"]["usage"]["cache_write_input_tokens"], 0);
        observed.observe_event("codex", &event);
        assert_eq!(observed.tokens_output, Some(2));
        assert!(parse(alias).is_none());
        assert!(parse(model).is_none());
        assert!(parse(correction).is_none());

        // A genuine correction can restore a value from before the latest report.
        assert!(parse(usage).is_some());
        assert_eq!(parse(done).unwrap().kind, AgentEventKind::Done);
        assert!(parse(usage).is_some());
        assert!(parse(other).is_some());
        assert!(parse(model).is_some());
    }

    #[test]
    fn duplicate_error_rejects_metadata_that_cannot_supply_an_observation() {
        let mut parse = event_parser(system_clock());
        const ERROR: &str = r#"{"type":"error","message":"synthetic"}"#;
        assert!(parse(ERROR).is_some());
        for raw in [
            r#"{"type":"error","message":"synthetic","usage":{}}"#,
            r#"{"type":"error","message":"synthetic","usage":[],"model":17}"#,
            r#"{"type":"error","message":"synthetic","usage":{"note":"usage-marker"},"model":" "}"#,
            r#"{"type":"error","message":"synthetic","usage":{"input_tokens":-1,"output_tokens":1.5,"cached_input_tokens":9223372036854775808},"model":"bad\u001bmodel"}"#,
            r#"{"type":"error","message":"synthetic","usage":{"output_tokens":"0","cache_write_input_tokens":-1},"model":null}"#,
        ] {
            assert!(parse(raw).is_none(), "{raw}");
        }
        let event = parse(
            r#"{"type":"error","message":"synthetic","usage":{"input_tokens":0,"note":"usage-marker"},"model":"bad\u001bmodel"}"#,
        )
        .unwrap();
        assert_eq!(
            event.data,
            serde_json::json!({"message":"synthetic","raw":{"type":"error","usage":{"input_tokens":0}}})
        );
    }

    #[test]
    fn consecutive_codex_failures_preserve_model_and_usage_at_each_prefix() {
        // Open with the legacy snapshot so later admissions depend on new
        // observations. Both record kinds repeat the same diagnostic.
        let prefixes = [
            (
                "malformed first model",
                r#"{"type":"turn.failed","error":{"message":"synthetic"},"model":"bad\u0085first","usage":{"input_tokens":11,"output_tokens":7,"reasoning_output_tokens":2,"cached_input_tokens":3,"cache_write_input_tokens":0}}"#,
                true,
                None,
                11,
            ),
            (
                "valid reported model",
                r#"{"type":"error","message":"synthetic","model":"synthetic/model-v1"}"#,
                true,
                Some("synthetic/model-v1"),
                11,
            ),
            (
                "malformed model with unchanged counters",
                r#"{"type":"turn.failed","error":{"message":"synthetic"},"model":"bad\u0085repeat","usage":{"input_tokens":11,"output_tokens":7}}"#,
                false,
                Some("synthetic/model-v1"),
                11,
            ),
            (
                "malformed model with changed counter",
                r#"{"type":"error","message":"synthetic","model":"bad\u0085correction","usage":{"input_tokens":12}}"#,
                true,
                Some("synthetic/model-v1"),
                12,
            ),
            (
                "valid model recovery",
                r#"{"type":"turn.failed","error":{"message":"synthetic"},"model":"synthetic/model-v2"}"#,
                true,
                Some("synthetic/model-v2"),
                12,
            ),
        ];

        for requested in [None, Some("synthetic/requested")] {
            let mut parse = event_parser(system_clock());
            let mut raw = RunUsage::new(requested, None);
            let mut emitted = raw.clone();
            for (label, line, should_emit, reported_model, input) in prefixes {
                raw.observe_output("codex", &serde_json::from_str(line).unwrap());
                let event = parse(line);
                let context = format!("{label}, requested model {requested:?}");
                assert_eq!(event.is_some(), should_emit, "emission: {context}");
                if let Some(event) = event {
                    emitted.observe_event("codex", &event);
                }
                let expected = RunUsage {
                    model: reported_model.or(requested).map(str::to_owned),
                    tokens_input: Some(input),
                    tokens_output: Some(7),
                    tokens_reasoning: Some(2),
                    tokens_cache_read: Some(3),
                    tokens_cache_write: Some(0),
                    adapter_version: None,
                };
                assert_eq!(raw, expected, "raw fold: {context}");
                assert_eq!(emitted, expected, "emitted fold: {context}");
            }
        }
    }

    fn accounted_codex_start(kind: &str) -> (Value, RunUsage) {
        let start = serde_json::json!({
            "type": kind,
            "model": "synthetic/start",
            "usage": {
                "input_tokens": 8, "output_tokens": 6, "reasoning_output_tokens": 4,
                "cached_input_tokens": 2, "cache_write_input_tokens": 0
            },
        });
        let expected_raw = RunUsage {
            model: Some("synthetic/start".to_owned()),
            tokens_input: Some(8),
            tokens_output: Some(6),
            tokens_reasoning: Some(4),
            tokens_cache_read: Some(2),
            tokens_cache_write: Some(0),
            ..RunUsage::default()
        };
        (start, expected_raw)
    }

    async fn codex_events_before_truncated_exit(lines: &[String]) -> Vec<AgentEvent> {
        let io = ChildIo {
            pid: 4242,
            stdout: Some(Box::new(std::io::Cursor::new(
                lines.join("\n").into_bytes(),
            ))),
            stderr: None,
            stdin: None,
            exit: ExitSignal::resolved(ExitOutcome {
                code: Some(1),
                signal: None,
            }),
            stderr_tail: Default::default(),
        };
        let mut stream = streaming_events(
            io,
            event_parser(system_clock()),
            "Codex",
            CancellationToken::new(),
        );
        let mut events = Vec::new();
        while let Some(item) = stream.next().await {
            match item {
                Ok(event) => events.push(event),
                Err(error) => {
                    assert_eq!(error.exit_code, Some(1));
                    assert_eq!(error.kind, orch_domain::AdapterErrorKind::ProcessCrash);
                    assert!(stream.next().await.is_none());
                    return events;
                }
            }
        }
        panic!("expected a process exit error at EOF");
    }

    #[tokio::test]
    async fn lifecycle_start_only_usage_is_silent_at_eof() {
        for kind in ["thread.started", "turn.started"] {
            let (start, expected_raw) = accounted_codex_start(kind);
            for requested in [None, Some("synthetic/requested")] {
                let seed = RunUsage::new(requested, None);
                let mut raw = seed.clone();
                raw.observe_output("codex", &start);
                assert_eq!(raw, expected_raw, "raw accounting: {kind}, {requested:?}");

                let events = codex_events_before_truncated_exit(&[start.to_string()]).await;
                let mut emitted = seed.clone();
                for event in &events {
                    emitted.observe_event("codex", event);
                }
                assert_eq!(emitted, seed, "emitted accounting: {kind}, {requested:?}");
                assert!(events.is_empty(), "legacy silence: {kind}, {requested:?}");
            }
        }
    }

    #[tokio::test]
    async fn silent_lifecycle_start_preserves_failure_snapshot_and_later_correction() {
        use orch_domain::AdapterErrorKind::RateLimit;
        use serde_json::json;

        let first = json!({
            "type": "turn.failed",
            "error": { "message": "synthetic rate limit" },
            "model": "synthetic/first",
            "usage": {
                "input_tokens": 3, "output_tokens": 2, "reasoning_output_tokens": 1,
                "cached_input_tokens": 0, "cache_write_input_tokens": 1
            },
        });
        let correction = json!({
            "type": "turn.failed",
            "error": { "message": "synthetic rate limit" },
            "model": "synthetic/corrected",
            "usage": { "input_tokens": 5 },
        });
        let first_usage = RunUsage {
            model: Some("synthetic/first".to_owned()),
            tokens_input: Some(3),
            tokens_output: Some(2),
            tokens_reasoning: Some(1),
            tokens_cache_read: Some(0),
            tokens_cache_write: Some(1),
            ..RunUsage::default()
        };
        let corrected_usage = RunUsage {
            model: Some("synthetic/corrected".to_owned()),
            tokens_input: Some(5),
            ..first_usage.clone()
        };
        let legacy = TokenUsage {
            input: 3,
            output: 2,
            total: 5,
            ..TokenUsage::default()
        };

        for kind in ["thread.started", "turn.started"] {
            let (start, start_usage) = accounted_codex_start(kind);
            // Raw accounting sees 8 at the start. The event fold stays at 3,
            // and the next identical failure still belongs to the same diagnostic.
            let prefixes = [
                (&first, &first_usage, &first_usage, 1),
                (&start, &start_usage, &first_usage, 1),
                (&first, &first_usage, &first_usage, 1),
                (&correction, &corrected_usage, &corrected_usage, 2),
                (&correction, &corrected_usage, &corrected_usage, 2),
            ];
            let mut lines = Vec::new();
            let mut lines_without_start = Vec::new();
            let mut raw = RunUsage::default();
            for (record, expected_raw, expected_emitted, event_count) in prefixes {
                lines.push(record.to_string());
                raw.observe_output("codex", record);
                let prefix = lines.len();
                assert_eq!(&raw, expected_raw, "raw {kind} at prefix {prefix}");

                let events = codex_events_before_truncated_exit(&lines).await;
                assert_eq!(events.len(), event_count, "{kind} at prefix {prefix}");
                if record != &start {
                    lines_without_start.push(record.to_string());
                }
                // The collector persists these payloads, which feed the retry tail.
                let baseline = codex_events_before_truncated_exit(&lines_without_start).await;
                assert_eq!(
                    events.len(),
                    baseline.len(),
                    "retry tail: {kind} at prefix {prefix}"
                );

                let mut emitted = RunUsage::default();
                for (index, (event, baseline_event)) in events.iter().zip(&baseline).enumerate() {
                    assert_eq!(
                        event.data.to_string(),
                        baseline_event.data.to_string(),
                        "retry payload: {kind} at prefix {prefix}"
                    );
                    assert_eq!(
                        event.kind,
                        AgentEventKind::Error,
                        "{kind} at prefix {prefix}"
                    );
                    assert_eq!(event.data["message"], "synthetic rate limit");
                    assert_eq!(
                        event.error_kind,
                        Some(RateLimit),
                        "{kind} at prefix {prefix}"
                    );
                    assert_eq!(event.tokens, (index == 0).then_some(legacy));
                    emitted.observe_event("codex", event);
                }
                assert_eq!(
                    &emitted, expected_emitted,
                    "emitted {kind} at prefix {prefix}"
                );
            }
        }
    }

    #[test]
    fn duplicate_failed_turn_preserves_first_legacy_token_report() {
        let mut parse = event_parser(system_clock());
        let diagnostic = r#"{"type":"error","message":"synthetic","usage":{"input_tokens":5,"output_tokens":2}}"#;
        let failed = r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"input_tokens":5,"output_tokens":2}}"#;
        let sparse =
            r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"input_tokens":5}}"#;
        assert!(parse(diagnostic).unwrap().tokens.is_none());
        let expected = parse_event(failed, system_clock().as_ref()).unwrap();
        let emitted = parse(failed).unwrap();
        assert!(emitted.tokens.is_some());
        assert_eq!(emitted.tokens, expected.tokens);
        assert_eq!(emitted.error_kind, expected.error_kind);
        assert_eq!(emitted.data["message"], expected.data["message"]);
        assert!(parse(failed).is_none());
        assert!(parse(sparse).is_none());
    }

    #[test]
    fn admitted_failure_corrections_keep_the_first_collector_snapshot() {
        const FIRST: &str = r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"input_tokens":5,"output_tokens":2}}"#;
        let clock = system_clock();
        let original = parse_event(FIRST, clock.as_ref()).unwrap();
        let mut parse = event_parser(clock);
        let first = parse(FIRST).unwrap();
        assert_eq!(first.data, original.data);
        assert_eq!(first.error_kind, original.error_kind);
        assert_eq!(first.tokens, original.tokens);

        let mut observed = RunUsage::default();
        observed.observe_event("codex", &first);
        let mut failure_tokens = first.tokens.unwrap();
        let corrections = [
            (
                "missing output",
                serde_json::json!({
                    "input_tokens": 5, "cache_creation_input_tokens": 3,
                    "cache_write_input_tokens": 4, "other": "synthetic-marker"
                }),
                None,
                Some(3),
                Some(4),
                (5, 2),
            ),
            (
                "malformed output",
                serde_json::json!({"input_tokens": 5, "output_tokens": "bad"}),
                Some("synthetic/model"),
                None,
                None,
                (5, 2),
            ),
            (
                "fractional input",
                serde_json::json!({"input_tokens": 1.5, "output_tokens": 6}),
                None,
                None,
                None,
                (5, 6),
            ),
            (
                "negative output",
                serde_json::json!({"input_tokens": 8, "output_tokens": -1}),
                None,
                None,
                None,
                (8, 6),
            ),
            (
                "explicit zero correction",
                serde_json::json!({"input_tokens": 0, "output_tokens": 0}),
                None,
                None,
                None,
                (0, 0),
            ),
        ];
        for (case, usage, model, cache_write, native_cache_write, (input, output)) in corrections {
            let line = serde_json::json!({
                "type": "turn.failed", "error": {"message": "synthetic"},
                "usage": usage, "model": model, "other": "synthetic-marker",
            })
            .to_string();
            let repeat = parse(&line).unwrap_or_else(|| panic!("{case} was suppressed"));
            assert_eq!(repeat.kind, AgentEventKind::Error, "{case}");
            assert_eq!(repeat.error_kind, first.error_kind, "{case}");
            assert_eq!(repeat.data["message"], first.data["message"], "{case}");
            assert!(
                !repeat.data.to_string().contains("synthetic-marker"),
                "{case}"
            );
            assert_eq!(
                repeat.data["raw"]["usage"]["cache_write_input_tokens"].as_i64(),
                native_cache_write,
                "{case}"
            );
            observed.observe_event("codex", &repeat);
            assert_eq!(observed.tokens_input, Some(input), "{case}");
            assert_eq!(observed.tokens_output, Some(output), "{case}");
            if let Some(cache_write) = cache_write {
                assert_eq!(observed.tokens_cache_write, Some(cache_write), "{case}");
            }
            if let Some(model) = model {
                assert_eq!(observed.model.as_deref(), Some(model), "{case}");
            }
            // The legacy collector replaces its snapshot on an Error with tokens.
            if let Some(tokens) = repeat.tokens {
                failure_tokens = tokens;
            }
            assert_eq!(
                (failure_tokens.input, failure_tokens.output),
                (5, 2),
                "{case}"
            );
            assert!(parse(&line).is_none(), "{case} replay");
        }
        assert_eq!(failure_tokens, original.tokens.unwrap());
    }

    #[test]
    fn first_zero_failure_snapshot_survives_observation_corrections_until_recovery() {
        let mut parse = event_parser(system_clock());
        let diagnostic = r#"{"type":"error","message":"synthetic"}"#;
        let invalid = r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"input_tokens":-1.5,"output_tokens":-2},"model":"synthetic/model"}"#;
        let zero = r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"input_tokens":0,"output_tokens":0}}"#;
        let correction = r#"{"type":"turn.failed","error":{"message":"synthetic"},"usage":{"input_tokens":5,"output_tokens":2}}"#;
        let recovered = r#"{"type":"turn.completed","result":"recovered","usage":{"input_tokens":9,"output_tokens":4}}"#;

        assert!(parse(diagnostic).unwrap().tokens.is_none());
        let invalid = parse(invalid).unwrap();
        assert_eq!(invalid.data["raw"]["model"], "synthetic/model");
        assert!(invalid.tokens.is_none());

        let zero = parse(zero).unwrap().tokens.unwrap();
        assert_eq!((zero.input, zero.output), (0, 0));
        assert!(parse(correction).unwrap().tokens.is_none());

        let done = parse(recovered).unwrap();
        assert_eq!(done.kind, AgentEventKind::Done);
        assert_eq!(done.data["result"], "recovered");
        let success = done.tokens.unwrap();
        assert_eq!((success.input, success.output), (9, 4));

        assert!(parse(diagnostic).unwrap().tokens.is_none());
        let next = parse(correction).unwrap().tokens.unwrap();
        assert_eq!((next.input, next.output), (5, 2));
    }

    /// Feed lines through the duplicate-error filter, folding every emitted
    /// event into one `RunUsage` as the collector does. `None` marks a suppressed line.
    fn replay(lines: &[&str]) -> (Vec<Option<AgentEvent>>, RunUsage) {
        let mut parse = event_parser(system_clock());
        let mut usage = RunUsage::default();
        let events = lines
            .iter()
            .map(|line| {
                let event = parse(line);
                if let Some(event) = &event {
                    usage.observe_event("codex", event);
                }
                event
            })
            .collect();
        (events, usage)
    }

    fn failed(usage: &str) -> String {
        format!(r#"{{"type":"turn.failed","error":{{"message":"synthetic"}},"usage":{usage}}}"#)
    }

    /// Replay `lines` and, after each one, require the usage folded from the
    /// emitted events to equal the usage the raw records give. A correction
    /// must also carry exactly the cache-write keys its own record supplied
    /// with a valid count, each under its own spelling and none invented. Returns
    /// the emitted events, `None` for a suppressed line.
    fn replay_checked(lines: &[&str]) -> Vec<Option<AgentEvent>> {
        const KEYS: [&str; 3] = [
            "cache_creation_input_tokens",
            "cacheWriteTokens",
            "cache_write_input_tokens",
        ];
        let mut parse = event_parser(system_clock());
        let (mut raw, mut emitted) = (RunUsage::default(), RunUsage::default());
        let mut first = true;
        lines
            .iter()
            .enumerate()
            .map(|(index, line)| {
                let record = serde_json::from_str::<Value>(line).unwrap();
                raw.observe_output("codex", &record);
                let event = parse(line);
                if let Some(event) = &event {
                    emitted.observe_event("codex", event);
                    let sent = &event.data["raw"]["usage"];
                    if first {
                        assert_eq!(sent, &record["usage"], "original at line {index}");
                    }
                    for key in KEYS {
                        let valid = record["usage"][key]
                            .as_u64()
                            .filter(|count| i64::try_from(*count).is_ok())
                            .map(Value::from);
                        let expected = if first {
                            record["usage"].get(key).cloned()
                        } else {
                            valid
                        };
                        assert_eq!(sent.get(key).cloned(), expected, "{key} at line {index}");
                    }
                    first = false;
                }
                assert_eq!(emitted, raw, "after line {index}: {line}");
                event
            })
            .collect()
    }

    fn replay_matching_the_raw_reports(lines: &[&str]) -> Vec<bool> {
        replay_checked(lines).iter().map(Option::is_some).collect()
    }

    fn assert_mixed_error_replay(
        lines: &[&str],
        expected: &[Option<(&str, Value)>],
        first_legacy_at: usize,
        first_snapshot: TokenUsage,
    ) {
        let events = replay_checked(lines);
        assert_eq!(events.len(), expected.len());
        let mut retained = None;
        for (index, (event, expected)) in events.iter().zip(expected).enumerate() {
            let first_legacy = (index == first_legacy_at).then_some(first_snapshot);
            assert_eq!(
                event.is_some(),
                expected.is_some(),
                "emission at line {index}"
            );
            if let (Some(event), Some((raw_type, usage))) = (event, expected) {
                assert_eq!(event.kind, AgentEventKind::Error, "kind at line {index}");
                assert_eq!(
                    event.data["message"], "synthetic",
                    "message at line {index}"
                );
                assert_eq!(event.data["raw"]["type"], *raw_type, "type at line {index}");
                assert_eq!(&event.data["raw"]["usage"], usage, "usage at line {index}");
                // The collector replaces its failure snapshot only when an Error has tokens.
                retained = event.tokens.or(retained);
            }
            assert_eq!(
                event.as_ref().and_then(|event| event.tokens),
                first_legacy,
                "legacy report at line {index}",
            );
            assert_eq!(
                retained,
                (index >= first_legacy_at).then_some(first_snapshot),
                "failure snapshot after line {index}",
            );
        }
    }

    #[test]
    fn mixed_error_and_failed_turn_correct_cache_write_in_both_directions() {
        use serde_json::json;

        let diagnostic = r#"{"type":"error","message":"synthetic","usage":{"input_tokens":8,"output_tokens":2,"cacheWriteTokens":5,"cache_write_input_tokens":4}}"#;
        let native = failed(r#"{"input_tokens":8,"cache_write_input_tokens":4}"#);
        let alias = failed(
            r#"{"input_tokens":8,"output_tokens":2,"cache_creation_input_tokens":"invalid","cacheWriteTokens":5,"cache_write_input_tokens":4}"#,
        );

        // Effective cache write goes 5 -> 4 -> 5 while the native count stays 4.
        assert_mixed_error_replay(
            &[
                diagnostic, diagnostic, &native, &native, &alias, &alias, diagnostic,
            ],
            &[
                Some((
                    "error",
                    json!({
                        "input_tokens": 8, "output_tokens": 2,
                        "cacheWriteTokens": 5, "cache_write_input_tokens": 4
                    }),
                )),
                None,
                Some((
                    "turn.failed",
                    json!({"input_tokens": 8, "cache_write_input_tokens": 4}),
                )),
                None,
                Some((
                    "turn.failed",
                    json!({
                        "input_tokens": 8, "output_tokens": 2,
                        "cacheWriteTokens": 5, "cache_write_input_tokens": 4
                    }),
                )),
                None,
                None,
            ],
            2,
            TokenUsage {
                input: 8,
                total: 8,
                ..TokenUsage::default()
            },
        );
    }

    #[test]
    fn mixed_error_and_failed_turn_emit_the_first_legacy_tokens_without_a_count_change() {
        use serde_json::json;

        let usage = json!({
            "input_tokens": 7, "output_tokens": 3,
            "cache_creation_input_tokens": 6, "cacheWriteTokens": 5, "cache_write_input_tokens": 4
        });
        let diagnostic =
            json!({"type": "error", "message": "synthetic", "usage": usage}).to_string();
        let failed_turn = failed(&usage.to_string());

        assert_mixed_error_replay(
            &[&diagnostic, &failed_turn, &diagnostic, &failed_turn],
            &[
                Some(("error", usage.clone())),
                Some(("turn.failed", usage)),
                None,
                None,
            ],
            1,
            TokenUsage {
                input: 7,
                output: 3,
                total: 10,
                cache_write: 6,
                ..TokenUsage::default()
            },
        );
    }

    /// A failed turn whose alias count (3) wins over its native count (4).
    fn alias_and_native_write() -> String {
        failed(r#"{"cache_creation_input_tokens":3,"cache_write_input_tokens":4}"#)
    }

    /// A failed turn carrying only the native count (4).
    fn native_write() -> String {
        failed(r#"{"cache_write_input_tokens":4}"#)
    }

    #[test]
    fn duplicate_error_follows_the_raw_cache_write_from_alias_to_native_and_back() {
        // The reported shape: a native-only record flips the effective count
        // from the alias's 3 to 4 and back, behind an unchanged native count.
        let (both, native) = (alias_and_native_write(), native_write());
        let flags =
            replay_matching_the_raw_reports(&[&both, &native, &both, &both, &native, &native]);
        assert_eq!(flags, [true, true, true, false, true, false]);
    }

    #[test]
    fn duplicate_error_follows_the_raw_cache_write_through_zero_and_the_camel_alias() {
        let native = native_write();
        // A zero is a count in either place, never an absence.
        let alias_zero =
            failed(r#"{"cache_creation_input_tokens":0,"cache_write_input_tokens":4}"#);
        let both_zero = failed(r#"{"cache_creation_input_tokens":3,"cache_write_input_tokens":0}"#);
        let native_zero = failed(r#"{"cache_write_input_tokens":0}"#);
        let flags = replay_matching_the_raw_reports(&[
            &both_zero,
            &native_zero,
            &both_zero,
            &native_zero,
            &native_zero,
        ]);
        assert_eq!(flags, [true, true, true, true, false], "native zero");
        let flags =
            replay_matching_the_raw_reports(&[&alias_zero, &native, &alias_zero, &alias_zero]);
        assert_eq!(flags, [true, true, true, false], "alias zero");

        // The camel-case alias wins over the native count the same way.
        let camel = failed(r#"{"cacheWriteTokens":5,"cache_write_input_tokens":4}"#);
        let flags = replay_matching_the_raw_reports(&[&camel, &native, &camel]);
        assert_eq!(flags, [true, true, true], "camel alias");
    }

    #[test]
    fn duplicate_error_follows_the_raw_cache_write_past_a_malformed_alias() {
        // A malformed alias leaves the native count open; an alias and a
        // native count that are both unusable leave the earlier count in place.
        let both = alias_and_native_write();
        let bad_alias =
            failed(r#"{"cache_creation_input_tokens":"bad","cache_write_input_tokens":4}"#);
        let null_alias =
            failed(r#"{"cache_creation_input_tokens":null,"cache_write_input_tokens":4}"#);
        let invalid =
            failed(r#"{"cache_creation_input_tokens":-1,"cache_write_input_tokens":"bad"}"#);
        let overflow = failed(
            r#"{"cache_creation_input_tokens":1.5,"cache_write_input_tokens":9223372036854775808}"#,
        );
        let flags = replay_matching_the_raw_reports(&[
            &both,
            &bad_alias,
            &both,
            &invalid,
            &overflow,
            &null_alias,
        ]);
        assert_eq!(flags, [true, true, true, false, false, true]);
    }

    #[test]
    fn duplicate_error_stays_quiet_for_missing_reports_and_genuine_repeats() {
        let (both, native) = (alias_and_native_write(), native_write());
        let alias_only = failed(r#"{"cache_creation_input_tokens":3}"#);
        let (empty, null, other) = (
            failed("{}"),
            failed("null"),
            failed(r#"{"output_tokens":9}"#),
        );
        let flags = replay_matching_the_raw_reports(&[&both, &empty, &null, &other, &both]);
        assert_eq!(flags, [true, false, false, true, false], "missing");
        let flags = replay_matching_the_raw_reports(&[&alias_only, &alias_only, &alias_only]);
        assert_eq!(flags, [true, false, false], "repeated alias");
        let flags = replay_matching_the_raw_reports(&[&native, &native, &native]);
        assert_eq!(flags, [true, false, false], "repeated native");
        // An alias that merely restates the count the native key filled in is
        // no new observation: the raw usage reads 3, then 4, then 4 again.
        let restated = failed(r#"{"cache_creation_input_tokens":4}"#);
        let flags = replay_matching_the_raw_reports(&[&alias_only, &native, &restated]);
        assert_eq!(flags, [true, true, false], "restated alias");
    }

    #[test]
    fn duplicate_error_re_emits_each_transition_under_the_keys_the_record_sent() {
        let both = failed(r#"{"cache_creation_input_tokens":3,"cache_write_input_tokens":4}"#);
        let native = failed(r#"{"cache_write_input_tokens":4}"#);
        let (events, usage) = replay(&[&both, &native, &both, &both, &native]);
        let emitted: Vec<bool> = events.iter().map(Option::is_some).collect();
        assert_eq!(emitted, [true, true, true, false, true]);
        let sent = |index: usize| events[index].as_ref().unwrap().data["raw"]["usage"].clone();
        // The native-only record is not re-emitted under a creation key it
        // never carried, and the alias record keeps both of its keys.
        assert_eq!(sent(1), serde_json::json!({"cache_write_input_tokens":4}));
        assert_eq!(
            sent(2),
            serde_json::json!({"cache_creation_input_tokens":3,"cache_write_input_tokens":4})
        );
        assert_eq!(sent(4), serde_json::json!({"cache_write_input_tokens":4}));
        assert_eq!(usage.tokens_cache_write, Some(4));
    }

    #[test]
    fn duplicate_error_re_emits_the_third_correction_with_the_keys_it_supplied() {
        // The reviewer's sequence: raw cache write 5, 4, 5. The last line is a
        // correction and must carry the camel-case key it came with, beside the
        // native key, and no creation key the provider never sent.
        let camel = failed(r#"{"cacheWriteTokens":5,"cache_write_input_tokens":4}"#);
        let native = native_write();
        let events = replay_checked(&[&camel, &native, &camel]);
        assert!(events.iter().all(Option::is_some));
        let sent = |index: usize| events[index].as_ref().unwrap().data["raw"]["usage"].clone();
        assert_eq!(sent(1), serde_json::json!({"cache_write_input_tokens":4}));
        assert_eq!(
            sent(2),
            serde_json::json!({"cacheWriteTokens":5,"cache_write_input_tokens":4})
        );
    }

    #[test]
    fn duplicate_error_re_emits_each_valid_cache_write_key_with_its_own_value() {
        // (the record sent first, the correction, the usage the correction must
        // carry exactly). Absent keys must stay absent; invalid ones are
        // rejected one by one and never replaced by a valid neighbour's count.
        let cases = [
            // A malformed creation count with a valid camel-case fallback.
            (
                r#"{"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":"bad","cacheWriteTokens":6}"#,
                r#"{"cacheWriteTokens":6}"#,
            ),
            (
                r#"{"cache_creation_input_tokens":3,"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":null,"cacheWriteTokens":6,"cache_write_input_tokens":4}"#,
                r#"{"cacheWriteTokens":6,"cache_write_input_tokens":4}"#,
            ),
            // Both aliases and the native key together.
            (
                r#"{"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":3,"cacheWriteTokens":5,"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":3,"cacheWriteTokens":5,"cache_write_input_tokens":4}"#,
            ),
            // Both aliases alone: the camel key stays a camel key.
            (
                r#"{"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":3,"cacheWriteTokens":5}"#,
                r#"{"cache_creation_input_tokens":3,"cacheWriteTokens":5}"#,
            ),
            // Zero is a count under either alias and beside the native key.
            (
                r#"{"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":0,"cacheWriteTokens":5}"#,
                r#"{"cache_creation_input_tokens":0,"cacheWriteTokens":5}"#,
            ),
            (
                r#"{"cache_creation_input_tokens":3}"#,
                r#"{"cacheWriteTokens":0,"cache_write_input_tokens":4}"#,
                r#"{"cacheWriteTokens":0,"cache_write_input_tokens":4}"#,
            ),
            // Overflow, negative and fractional values are each rejected alone.
            (
                r#"{"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":9223372036854775808,"cacheWriteTokens":6}"#,
                r#"{"cacheWriteTokens":6}"#,
            ),
            (
                r#"{"cache_write_input_tokens":4}"#,
                r#"{"cache_creation_input_tokens":3,"cacheWriteTokens":-1,"cache_write_input_tokens":1.5}"#,
                r#"{"cache_creation_input_tokens":3}"#,
            ),
            (
                r#"{"cache_creation_input_tokens":3}"#,
                r#"{"cache_creation_input_tokens":7,"cache_write_input_tokens":"bad"}"#,
                r#"{"cache_creation_input_tokens":7}"#,
            ),
            // A correction that supplies no cache write carries none.
            (
                r#"{"cache_creation_input_tokens":3,"input_tokens":1}"#,
                r#"{"input_tokens":2}"#,
                r#"{"input_tokens":2}"#,
            ),
        ];
        for (seed, correction, expected) in cases {
            let (seed, correction) = (failed(seed), failed(correction));
            let events = replay_checked(&[&seed, &correction]);
            let emitted = events[1].as_ref().unwrap_or_else(|| panic!("{correction}"));
            let expected: Value = serde_json::from_str(expected).unwrap();
            assert_eq!(emitted.data["raw"]["usage"], expected, "{correction}");
        }
    }

    #[test]
    fn duplicate_error_ignores_a_cache_write_spelling_or_a_losing_alias_that_changes() {
        let creation = failed(r#"{"cache_creation_input_tokens":3}"#);
        let camel = failed(r#"{"cacheWriteTokens":3}"#);
        // The same count under another key is a spelling, not a correction.
        let flags = replay_matching_the_raw_reports(&[&creation, &camel, &creation, &camel]);
        assert_eq!(flags, [true, false, false, false], "spelling only");
        let flags = replay_matching_the_raw_reports(&[&camel, &creation]);
        assert_eq!(flags, [true, false], "spelling only, camel first");
        let (with_native, camel_native) = (
            failed(r#"{"cache_creation_input_tokens":3,"cache_write_input_tokens":4}"#),
            failed(r#"{"cacheWriteTokens":3,"cache_write_input_tokens":4}"#),
        );
        let flags = replay_matching_the_raw_reports(&[&with_native, &camel_native]);
        assert_eq!(flags, [true, false], "spelling beside the native count");
        // A camel count the creation count outranks changes nothing the run reads.
        let (five, six) = (
            failed(r#"{"cache_creation_input_tokens":3,"cacheWriteTokens":5}"#),
            failed(r#"{"cache_creation_input_tokens":3,"cacheWriteTokens":6}"#),
        );
        let flags = replay_matching_the_raw_reports(&[&five, &six, &five]);
        assert_eq!(flags, [true, false, false], "losing camel alias");
    }

    #[test]
    fn duplicate_error_maps_a_changed_native_cache_write_and_keeps_zero_distinct() {
        let first = failed(r#"{"input_tokens":5,"cache_write_input_tokens":60}"#);
        let same = failed(r#"{"input_tokens":5,"cache_write_input_tokens":60}"#);
        let absent = failed(r#"{"input_tokens":5}"#);
        let invalid = failed(r#"{"cache_write_input_tokens":-1}"#);
        let overflow = failed(r#"{"cache_write_input_tokens":9223372036854775808}"#);
        let changed = failed(r#"{"cache_write_input_tokens":61}"#);
        let zero = failed(r#"{"cache_write_input_tokens":0}"#);
        let (events, usage) = replay(&[
            &first, &same, &absent, &invalid, &overflow, &changed, &changed, &zero, &zero,
        ]);
        let emitted: Vec<bool> = events.iter().map(Option::is_some).collect();
        assert_eq!(
            emitted,
            [true, false, false, false, false, true, false, true, false]
        );
        // The changed count is emitted under its native wire key alone: the
        // provider never sent `cache_creation_input_tokens`.
        let raw = &events[5].as_ref().unwrap().data["raw"];
        assert_eq!(
            raw["usage"],
            serde_json::json!({"cache_write_input_tokens":61})
        );
        assert_eq!(usage.tokens_cache_write, Some(0));
        assert_eq!(usage.tokens_input, Some(5));

        let (events, usage) = replay(&[&first, &changed]);
        assert!(events[1].is_some());
        assert_eq!(usage.tokens_cache_write, Some(61));
        assert_eq!(usage.tokens_cache_read, None);
    }

    #[test]
    fn duplicate_error_compares_the_native_count_apart_from_an_alias_that_wins() {
        // `cache_creation_input_tokens` keeps precedence in `RunUsage`, so a
        // changed native count alone must still be seen as a correction.
        let first = failed(r#"{"cache_creation_input_tokens":3,"cache_write_input_tokens":4}"#);
        let native = failed(r#"{"cache_creation_input_tokens":3,"cache_write_input_tokens":5}"#);
        let creation = failed(r#"{"cache_creation_input_tokens":7,"cache_write_input_tokens":5}"#);
        let (events, usage) = replay(&[&first, &first, &native, &native, &creation, &creation]);
        let emitted: Vec<bool> = events.iter().map(Option::is_some).collect();
        assert_eq!(emitted, [true, false, true, false, true, false]);
        let raw = |index: usize| events[index].as_ref().unwrap().data["raw"]["usage"].clone();
        assert_eq!(
            raw(2),
            serde_json::json!({"cache_creation_input_tokens":3,"cache_write_input_tokens":5})
        );
        assert_eq!(
            raw(4),
            serde_json::json!({"cache_creation_input_tokens":7,"cache_write_input_tokens":5})
        );
        assert_eq!(usage.tokens_cache_write, Some(7));
        let (_, usage) = replay(&[&first, &native]);
        assert_eq!(usage.tokens_cache_write, Some(3));
    }

    #[test]
    fn duplicate_error_maps_a_native_count_a_malformed_alias_leaves_open() {
        let first = failed(r#"{"cache_creation_input_tokens":"bad","cache_write_input_tokens":4}"#);
        let (_, usage) = replay(&[&first]);
        assert_eq!(usage.tokens_cache_write, Some(4));
    }

    #[test]
    fn completed_turn_keeps_native_cache_write_values_on_the_wire() {
        let clock = system_clock();
        for write in [None, Some(0), Some(60)] {
            let mut raw = serde_json::json!({
                "type": "turn.completed",
                "usage": {"input_tokens": 100, "cached_input_tokens": 40,
                    "output_tokens": 10, "reasoning_output_tokens": 5},
            });
            if let Some(write) = write {
                raw["usage"]["cache_write_input_tokens"] = serde_json::json!(write);
            }
            let event = parse_event(&raw.to_string(), clock.as_ref()).expect("turn completion");
            assert_eq!(event.kind, AgentEventKind::Done);
            assert_eq!(event.data["raw"], raw);
            let mut usage = RunUsage::default();
            usage.observe_event("codex", &event);
            assert_eq!(usage.tokens_cache_write, write, "{write:?}");
            assert_eq!(usage.tokens_cache_read, Some(40));
        }
    }

    // ── T28: the usage feed behind `execute_observing` (ADR 0033) ──────────

    const F3: &str = r#"{"type":"turn.failed","error":{"message":"synthetic provider failure"},"usage":{"input_tokens":3,"output_tokens":1}}"#;
    const S8: &str = r#"{"type":"turn.started","thread_id":"synthetic-thread","usage":{"input_tokens":8,"output_tokens":4}}"#;
    const T0: &str =
        r#"{"type":"thread.started","usage":{"output_tokens":0,"cached_input_tokens":2}}"#;

    fn frozen() -> Arc<dyn Clock> {
        Arc::new(orch_core::test_support::FixedClock::new())
    }

    /// What the legacy collector publishes if stdout ends after `lines`: each
    /// emitted event observed in order, the feed drained before each of them
    /// and once more at the end, as `collect.rs` does. Also the raw fold of the
    /// same lines, and each line's emission (the plain parser's must be the
    /// same).
    fn ended_after(lines: &[&str]) -> (RunUsage, RunUsage, Vec<Option<AgentEvent>>) {
        let feed = UsageFeed::new("codex");
        let mut observing = observing_event_parser(frozen(), feed.clone());
        let mut plain = event_parser(frozen());
        let (mut collected, mut raw) = (RunUsage::default(), RunUsage::default());
        let mut emitted = Vec::new();
        for line in lines {
            let event = observing(line);
            assert_eq!(event, plain(line), "emission differs for {line}");
            if let Ok(record) = serde_json::from_str::<Value>(line) {
                raw.observe_output("codex", &record);
            }
            if let Some(event) = &event {
                feed.drain_into(&mut collected);
                collected.observe_event("codex", event);
            }
            emitted.push(event);
        }
        feed.drain_into(&mut collected);
        (collected, raw, emitted)
    }

    fn counts(usage: &RunUsage) -> [Option<i64>; 5] {
        [
            usage.tokens_input,
            usage.tokens_output,
            usage.tokens_reasoning,
            usage.tokens_cache_read,
            usage.tokens_cache_write,
        ]
    }

    /// Check every prefix of `lines`: the published usage equals the raw
    /// fold, and the emission pattern is the expected one.
    fn assert_prefix_parity(lines: &[&str], emission: &[bool]) {
        assert_eq!(lines.len(), emission.len());
        for end in 1..=lines.len() {
            let (collected, raw, emitted) = ended_after(&lines[..end]);
            assert_eq!(collected, raw, "prefix of {end}: {:?}", &lines[..end]);
            assert_eq!(
                emitted.iter().map(Option::is_some).collect::<Vec<_>>(),
                emission[..end],
                "emission of prefix {end}"
            );
        }
    }

    #[test]
    fn failure_start_failure_is_observed_as_3_then_8_then_3_with_one_diagnostic() {
        // TV-1.
        let lines = [F3, S8, F3];
        assert_prefix_parity(&lines, &[true, false, false]);
        let published: Vec<_> = (1..=3)
            .map(|end| counts(&ended_after(&lines[..end]).0)[..2].to_vec())
            .collect();
        assert_eq!(
            published,
            [
                vec![Some(3), Some(1)],
                vec![Some(8), Some(4)],
                vec![Some(3), Some(1)]
            ]
        );
    }

    #[test]
    fn a_long_run_of_repeats_and_both_start_kinds_keeps_prefix_parity() {
        // TV-1b.
        let lines = [F3, F3, S8, F3, F3, T0, F3, F3];
        assert_prefix_parity(
            &lines,
            &[true, false, false, false, false, false, false, false],
        );
        let after_t0 = ended_after(&lines[..6]).0;
        assert_eq!(counts(&after_t0), [Some(3), Some(0), None, Some(2), None]);
        let last = ended_after(&lines).0;
        assert_eq!(counts(&last), [Some(3), Some(1), None, Some(2), None]);
    }

    #[test]
    fn a_start_only_stream_publishes_the_start() {
        // TV-4, without a framing loss.
        assert_prefix_parity(&[S8], &[false]);
        assert_eq!(
            counts(&ended_after(&[S8]).0),
            [Some(8), Some(4), None, None, None]
        );
    }

    #[test]
    fn a_real_correction_after_a_start_is_emitted_as_the_baseline_emits_it() {
        // TV-5: failure 3, start 8, the same failure now reporting 5.
        let five = F3.replace("\"input_tokens\":3", "\"input_tokens\":5");
        let lines = [F3, S8, five.as_str()];
        assert_prefix_parity(&lines, &[true, false, true]);
        assert_eq!(ended_after(&lines).0.tokens_input, Some(5));
    }

    #[test]
    fn a_model_restored_by_a_suppressed_repeat_is_observed_in_order() {
        // TV-5b: a model-only start between two identical failures.
        let model_only = r#"{"type":"turn.started","model":"synthetic-model-x"}"#;
        let lines = [F3, model_only, F3];
        assert_prefix_parity(&lines, &[true, false, false]);
        assert_eq!(
            ended_after(&lines[..2]).0.model.as_deref(),
            Some("synthetic-model-x")
        );
        // TV-5c: the failure's own model A, a start naming B, the failure again.
        let with_a = F3.replace(r#""usage""#, r#""model":"model-a","usage""#);
        let b = r#"{"type":"turn.started","model":"model-b"}"#;
        let lines = [with_a.as_str(), b, with_a.as_str()];
        assert_prefix_parity(&lines, &[true, false, false]);
        let models: Vec<_> = (1..=3)
            .map(|end| ended_after(&lines[..end]).0.model)
            .collect();
        assert_eq!(
            models,
            [
                Some("model-a".to_owned()),
                Some("model-b".to_owned()),
                Some("model-a".to_owned())
            ]
        );
    }

    #[test]
    fn items_and_starts_that_cannot_supply_usage_leave_the_prefix_unchanged() {
        // TV-6.
        let ignored = [
            r#"{"type":"turn.started"}"#,
            r#"{"type":"turn.started","usage":{"input_tokens":"x"}}"#,
            r#"{"type":"turn.started","item":{"usage":{"input_tokens":8}}}"#,
            r#"{"type":"item.started","usage":{"input_tokens":8},"model":"m"}"#,
            r#"{"type":"turn.started","model":"   "}"#,
            r#"{"type":"turn.started","model":"bad\u0007model"}"#,
            r#"{"type":"item.completed","item":{"type":"reasoning","usage":{"input_tokens":8}}}"#,
            "not json",
        ];
        let before = ended_after(&[F3]).0;
        for line in ignored {
            let (collected, raw, _) = ended_after(&[F3, line]);
            assert_eq!(collected, raw, "{line}");
            if line != "not json" {
                assert_eq!(collected, before, "{line}");
            }
        }
    }

    #[test]
    fn a_nested_error_is_never_fed_whatever_its_suppressed_repeat_carries() {
        // TV-7 and M-c: the emitted nested error reports 9 through the event
        // fold (a pre-existing carrier difference, E2). A silent start 8 and the
        // identical nested repeat follow. The repeat is suppressed, and feeding
        // its nested item would make it 9 again.
        let nested = r#"{"type":"item.completed","item":{"type":"error","message":"synthetic nested failure","usage":{"input_tokens":9}}}"#;
        let (collected, raw, emitted) = ended_after(&[nested, S8, nested]);
        assert_eq!(
            emitted.iter().map(Option::is_some).collect::<Vec<_>>(),
            [true, false, false]
        );
        assert_eq!(collected.tokens_input, Some(8));
        // The raw fold ignores `item.completed` entirely, so its 8 is the start's too.
        assert_eq!(raw.tokens_input, Some(8));
        // The emitted nested error itself keeps its E2 behaviour.
        assert_eq!(ended_after(&[nested]).0.tokens_input, Some(9));
    }

    #[test]
    fn a_start_between_events_is_applied_before_the_next_event_is_observed() {
        // TV-14: silent start 8, then failure 3, then EOF. The failure is the
        // later report, so the run ends at 3. Draining only at the end gives 8,
        // and draining after the event is observed gives 8 too.
        let lines = [S8, F3];
        assert_prefix_parity(&lines, &[false, true]);
        assert_eq!(ended_after(&lines).0.tokens_input, Some(3));
        // TV-11: and a message between does not move the order.
        let message = r#"{"type":"item.completed","item":{"type":"agent_message","text":"hello"}}"#;
        let lines = [F3, S8, message, F3];
        assert_prefix_parity(&lines, &[true, false, true, true]);
        let inputs: Vec<_> = (1..=4)
            .map(|end| ended_after(&lines[..end]).0.tokens_input)
            .collect();
        assert_eq!(inputs, [Some(3), Some(8), Some(8), Some(3)]);
    }

    #[tokio::test]
    async fn the_stream_parses_no_line_ahead_of_the_event_in_hand() {
        // A1: the collector holds event n while the parser has not yet read line
        // n+1, so what the feed holds at that point is what preceded the event.
        let later_start = r#"{"type":"turn.started","usage":{"input_tokens":5}}"#;
        let stdout = [S8, F3, later_start, ""].join("\n");
        let io = ChildIo {
            pid: 4242,
            stdout: Some(Box::new(std::io::Cursor::new(stdout.into_bytes()))),
            stderr: None,
            stdin: None,
            exit: ExitSignal::resolved(ExitOutcome {
                code: Some(0),
                signal: None,
            }),
            stderr_tail: Default::default(),
        };
        let feed = UsageFeed::new("codex");
        let mut stream = streaming_events(
            io,
            observing_event_parser(frozen(), feed.clone()),
            "Codex",
            CancellationToken::new(),
        );
        let pending = || {
            let mut usage = RunUsage::default();
            feed.drain_into(&mut usage);
            usage
        };
        let failure = stream.next().await.unwrap().unwrap();
        assert_eq!(failure.kind, AgentEventKind::Error);
        // The start before the failure is parsed; the one after is not.
        assert_eq!(pending().tokens_input, Some(8));
        assert_eq!(pending(), RunUsage::default());
        assert!(stream.next().await.is_none());
        assert_eq!(pending().tokens_input, Some(5));
    }

    /// A reader that fails as soon as it is polled.
    struct FailingRead;

    impl tokio::io::AsyncRead for FailingRead {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::other("synthetic read failure")))
        }
    }

    #[tokio::test]
    async fn a_read_error_after_a_start_ends_the_stream_with_the_start_in_the_feed() {
        // The run fails at the read, not at the start: the stream throws once and
        // ends, and the start parsed before the failure is still the feed's.
        let prefix = format!("{F3}\n{S8}\n");
        let io = ChildIo {
            pid: 4242,
            stdout: Some(Box::new(tokio::io::AsyncReadExt::chain(
                std::io::Cursor::new(prefix.into_bytes()),
                FailingRead,
            ))),
            stderr: None,
            stdin: None,
            exit: ExitSignal::resolved(ExitOutcome {
                code: Some(0),
                signal: None,
            }),
            stderr_tail: Default::default(),
        };
        let feed = UsageFeed::new("codex");
        let mut stream = streaming_events(
            io,
            observing_event_parser(frozen(), feed.clone()),
            "Codex",
            CancellationToken::new(),
        );
        assert_eq!(
            stream.next().await.unwrap().unwrap().kind,
            AgentEventKind::Error
        );
        let failure = stream.next().await.unwrap().unwrap_err();
        assert!(
            failure.message.contains("synthetic read failure"),
            "{failure}"
        );
        assert!(stream.next().await.is_none());
        let mut usage = RunUsage::default();
        feed.drain_into(&mut usage);
        assert_eq!(counts(&usage)[..2], [Some(8), Some(4)]);
    }

    #[test]
    fn the_observing_parser_equals_the_plain_parser_on_every_vector() {
        // TV-8 at the parser: `ended_after` already asserts equality per line.
        for lines in [
            vec![F3, S8, F3],
            vec![F3, F3, S8, F3, F3, T0, F3, F3],
            vec![S8, F3],
            vec![
                "",
                "  ",
                "not json",
                "{}",
                "null",
                "[]",
                "7",
                r#"{"type":7}"#,
            ],
        ] {
            ended_after(&lines);
        }
    }
}
