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
use orch_domain::{TokenUsage, extract_error_message, is_model_metadata_warning};
use serde_json::{Map, Value};
use tokio::io::AsyncWriteExt;

use super::util::{
    build_full_prompt, classify, extract_tokens, probe_version, streaming_events, system_clock,
    version_probe_failure,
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
/// once inside `turn.failed`). Compare the unwrapped message, but retain
/// a report that adds or changes usage metadata before the process exits.
fn event_parser(clock: Arc<dyn Clock>) -> impl FnMut(&str) -> Option<AgentEvent> + Send + 'static {
    let mut last_error = None;

    move |line| {
        let event = parse_event(line, clock.as_ref())?;
        if event.kind != AgentEventKind::Error {
            last_error = None;
            return Some(event);
        }

        let message = extract_error_message(&event.data);
        let raw = &event.data["raw"];
        let usage = raw.get("usage").filter(|value| value.is_object()).cloned();
        let model = raw.get("model").and_then(Value::as_str).map(str::to_owned);
        if !message.is_empty()
            && last_error
                .as_ref()
                .is_some_and(|(previous, old_usage, old_model)| {
                    *previous == message
                        && (usage.is_none() || usage == *old_usage)
                        && (model.is_none() || model == *old_model)
                })
        {
            return None;
        }
        last_error = Some((message, usage, model));
        Some(event)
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
        let events = streaming_events(
            io,
            event_parser(Arc::clone(&self.clock)),
            "Codex",
            params.cancel,
        );
        Ok(ExecuteHandle { pid, events })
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
        }
    }
}
