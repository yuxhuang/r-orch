//! OpenCode adapter for `kind = "opencode"`.
//!
//! Spawns `opencode run --format json`. There is **no workspace flag**: the
//! workspace reaches the child only through the spawn cwd.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use orch_core::adapter::{
    Adapter, AdapterError, AdapterTestResult, AgentEvent, AgentEventKind, ExecuteHandle,
    ExecuteParams,
};
use orch_core::clock::Clock;
use orch_core::process::{DEFAULT_KILL_GRACE, ProcessManager, SpawnOptions, StdioMode};
use orch_core::usage::{RunUsage, UsageFeed};
use orch_domain::{
    EffortDispatch, TokenUsage, TokenUsageOpts, create_token_usage, plan_after_wire_check_failure,
    plan_effort_dispatch,
};
use serde_json::{Map, Value};

use super::util::{
    build_full_prompt, copy_present, error_event, number_field, probe_version, reported_failure,
    streaming_events_with_terminal_reports, stringify, system_clock, version_probe_failure,
};
use crate::process::gate::SpawnDomain;
use crate::process::spawn::{StderrPolicy, spawn_child};

const INSTALL_HINT: &str = "OpenCode CLI not found. Install: npm i -g opencode";

pub struct OpenCodeAdapter {
    process_manager: Arc<dyn ProcessManager>,
    clock: Arc<dyn Clock>,
    spawn_domain: SpawnDomain,
}

impl OpenCodeAdapter {
    pub fn new(process_manager: Arc<dyn ProcessManager>) -> Self {
        OpenCodeAdapter {
            process_manager,
            clock: system_clock(),
            spawn_domain: SpawnDomain::default(),
        }
    }

    /// Use synthetic admission only with a ProcessManager that never forks.
    /// The fail-closed check covers crate-internal real builders only; external
    /// direct Command builders must never opt in. Only effort probes are scoped.
    pub fn with_spawn_domain(mut self, domain: SpawnDomain) -> Self {
        self.spawn_domain = domain;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Spawn one run and stream what `parse` makes of its stdout.
    fn launch<P>(&self, params: ExecuteParams, parse: P) -> Result<ExecuteHandle, AdapterError>
    where
        P: FnMut(&str, &mut Option<AdapterError>) -> Option<AgentEvent> + Send + 'static,
    {
        let args = build_args(&params)?;
        let io = spawn_child(
            &self.process_manager,
            "opencode",
            &args,
            SpawnOptions {
                cwd: params.workspace,
                env: params.env,
                stdin: StdioMode::Ignore,
                inherit_env: params.inherit_env,
            },
            StderrPolicy::Tail,
            &params.cancel,
        )?;

        let pid = io.pid;
        let events = streaming_events_with_terminal_reports(io, parse, "OpenCode", params.cancel);
        Ok(ExecuteHandle { pid, events })
    }
}

/// The record's outer model, when it is a terminal step whose part names no
/// usable one (TRAITS-FROZEN Amendment 7, ADR 0040). The run-usage metadata
/// rule decides what is usable, for the part and for the wrapper.
fn wrapper_model(line: &str) -> Option<String> {
    let record: Value = serde_json::from_str(line).ok()?;
    if record.get("type")?.as_str()? != "step_finish" {
        return None;
    }
    let part = record.get("part");
    if part.and_then(|part| part.get("reason")?.as_str()) == Some("tool-calls") {
        return None;
    }
    let usable = |carrier: &Value| -> Option<String> {
        RunUsage::new(carrier.get("model")?.as_str(), None).model
    };
    if part.and_then(usable).is_some() {
        return None;
    }
    usable(&record)
}

const PROBE_LIMIT: usize = 64 * 1024;
const PROBE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(2);

// Dropping preparation (including task cancellation) must not orphan a probe.
struct ProbeGuard {
    manager: Arc<dyn ProcessManager>,
    pid: u32,
    armed: bool,
}

impl Drop for ProbeGuard {
    fn drop(&mut self) {
        if self.armed {
            self.manager.kill(self.pid, orch_core::Signal::Kill);
        }
    }
}

impl OpenCodeAdapter {
    async fn check_effort_wire(&self, params: &ExecuteParams) -> Result<(), &'static str> {
        let version = self.probe(params, &["--version"]).await?;
        let version = version
            .trim()
            .strip_prefix("opencode ")
            .unwrap_or(version.trim());
        let version = version.strip_prefix('v').unwrap_or(version);
        let parts: Vec<_> = version.split('.').collect();
        if parts.len() != 3
            || parts[0] != "2"
            || !parts[1..]
                .iter()
                .all(|p| !p.is_empty() && p.bytes().all(|c| c.is_ascii_digit()))
        {
            return Err("OpenCode version is not recognized major 2");
        }
        let help = self.probe(params, &["run", "--help"]).await?;
        if !help.lines().any(|line| {
            line.split_whitespace()
                .any(|word| word == "--model" || word == "--model,")
                && line.contains("provider/model#variant")
        }) {
            return Err("OpenCode run help lacks the v2 model variant signature");
        }
        Ok(())
    }

    async fn probe(&self, params: &ExecuteParams, args: &[&str]) -> Result<String, &'static str> {
        use tokio::io::AsyncReadExt;
        let reservation = tokio::select! {
            biased;
            () = params.cancel.cancelled() => return Err("OpenCode syntax probe cancelled"),
            reservation = self.spawn_domain.reserve(crate::process::gate::SpawnSite::Version) => reservation,
        };
        let mut child = reservation.run(|| {
            self.process_manager
                .spawn(
                    "opencode",
                    &args.iter().map(|a| (*a).to_owned()).collect::<Vec<_>>(),
                    SpawnOptions {
                        cwd: params.workspace.clone(),
                        env: params.env.clone(),
                        stdin: StdioMode::Ignore,
                        inherit_env: params.inherit_env,
                    },
                )
                .map_err(|_| "OpenCode syntax probe could not spawn")
        })?;
        let mut guard = ProbeGuard {
            manager: Arc::clone(&self.process_manager),
            pid: child.pid,
            armed: true,
        };
        let collect = async {
            let mut stdout = child.stdout.take();
            let mut stderr = child.stderr.take();
            let mut out = Vec::new();
            let mut err = Vec::new();
            let mut out_buf = [0u8; 4096];
            let mut err_buf = [0u8; 4096];
            // Read both pipes concurrently. One noisy pipe cannot starve the other,
            // and no allocation can exceed the shared output budget.
            while stdout.is_some() || stderr.is_some() {
                tokio::select! {
                    result = async { stdout.as_mut().expect("guarded stdout").read(&mut out_buf).await }, if stdout.is_some() => {
                        let n = result.map_err(|_| "OpenCode syntax probe output read failed")?;
                        if n == 0 { stdout = None; }
                        else {
                            if out.len() + err.len() + n > PROBE_LIMIT { return Err("OpenCode syntax probe exceeded 64 KiB"); }
                            out.extend_from_slice(&out_buf[..n]);
                        }
                    }
                    result = async { stderr.as_mut().expect("guarded stderr").read(&mut err_buf).await }, if stderr.is_some() => {
                        let n = result.map_err(|_| "OpenCode syntax probe output read failed")?;
                        if n == 0 { stderr = None; }
                        else {
                            if out.len() + err.len() + n > PROBE_LIMIT { return Err("OpenCode syntax probe exceeded 64 KiB"); }
                            err.extend_from_slice(&err_buf[..n]);
                        }
                    }
                }
            }
            if !child.exit.wait().await.success() {
                return Err("OpenCode syntax probe exited unsuccessfully");
            }
            // Never include raw child output in diagnostics: help/errors can contain secrets.
            let bytes = if out.is_empty() { err } else { out };
            String::from_utf8(bytes).map_err(|_| "OpenCode syntax probe output is not UTF-8")
        };
        let result = tokio::select! {
            result = tokio::time::timeout(PROBE_DEADLINE, collect) => result.unwrap_or(Err("OpenCode syntax probe exceeded 2 s")),
            _ = params.cancel.cancelled() => Err("OpenCode syntax probe cancelled"),
        };
        if result.is_err() {
            // The process manager signals the entire group, even when the parent
            // has exited while a descendant holds a pipe. Its background waiter
            // reaps the child; await that acknowledgement within the kill grace.
            self.process_manager
                .kill(child.pid, orch_core::Signal::Kill);
            if tokio::time::timeout(DEFAULT_KILL_GRACE, child.exit.wait())
                .await
                .is_err()
            {
                return Err("OpenCode syntax probe reap did not complete within kill grace");
            }
        }
        guard.armed = false;
        result
    }
}

impl std::fmt::Debug for OpenCodeAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenCodeAdapter").finish_non_exhaustive()
    }
}

fn build_args(params: &ExecuteParams) -> Result<Vec<String>, AdapterError> {
    let effort = super::effort::selection("opencode", &params.config)?;
    let mut args = vec!["run".to_owned(), "--format".to_owned(), "json".to_owned()];

    if let Some(model) = &effort.model {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    args.extend(effort.args);

    // No native `--system-prompt`; it is prepended to the user prompt.
    args.push(build_full_prompt(
        params.system_prompt.as_deref(),
        &params.prompt,
    ));
    Ok(args)
}

/// `part.tokens` with a numeric `input`. Unlike the shared `extract_tokens`
/// this one has no camelCase aliases and no cache counters.
fn extract_opencode_tokens(part: &Value) -> Option<TokenUsage> {
    let tokens = part.get("tokens")?;
    let input = number_field(tokens, "input")?;
    Some(create_token_usage(
        input,
        number_field(tokens, "output").unwrap_or(0),
        Some(TokenUsageOpts {
            reasoning: Some(number_field(tokens, "reasoning").unwrap_or(0)),
            ..Default::default()
        }),
    ))
}

fn parse_event(
    line: &str,
    clock: &dyn Clock,
    report: &mut Option<AdapterError>,
) -> Option<AgentEvent> {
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
    let part = match parsed.get("part") {
        Some(part) if !part.is_null() => part.clone(),
        _ => Value::Object(Map::new()),
    };

    match parsed.get("type").and_then(Value::as_str).unwrap_or("") {
        // Lifecycle event — no user-visible content.
        "step_start" => None,

        "text" => Some(AgentEvent::new(
            AgentEventKind::Output,
            timestamp,
            match part.get("text") {
                Some(text) if !text.is_null() => text.clone(),
                _ => part,
            },
        )),

        "tool_use" => {
            let state = match part.get("state") {
                Some(state) if !state.is_null() => state.clone(),
                _ => Value::Object(Map::new()),
            };
            if state.get("status").and_then(Value::as_str) == Some("error") {
                let message = match state.get("error") {
                    Some(Value::String(error)) => error.clone(),
                    _ => stringify(&state),
                };
                return Some(error_event(timestamp, state, &message));
            }
            // The `{ name, input }` shape the TUI's `formatToolInput` expects.
            let mut data = Map::new();
            copy_present(&mut data, "name", &part, "tool");
            copy_present(&mut data, "input", &state, "input");
            Some(AgentEvent::new(
                AgentEventKind::ToolCall,
                timestamp,
                Value::Object(data),
            ))
        }

        "step_finish" => {
            let tokens = extract_opencode_tokens(&part);
            let reason = part.get("reason").and_then(Value::as_str);
            match reason {
                Some("error") => {
                    let message = match part.get("error") {
                        Some(Value::String(error)) => error.clone(),
                        _ => stringify(&part),
                    };
                    let mut event = error_event(timestamp, part, &message);
                    event.tokens = tokens;
                    *report = Some(reported_failure(
                        &event,
                        "OpenCode reported a failed step".into(),
                    ));
                    Some(event)
                }
                Some("tool-calls") => {
                    // Preserve nullable usage for the observer even when the
                    // process dies before a terminal message. This is neither
                    // completion nor a legacy token total. Keep lifecycle data
                    // out of the assistant text/result fields.
                    if !part.get("tokens").is_some_and(Value::is_object) {
                        return None;
                    }
                    let mut data = Map::new();
                    data.insert("text".to_owned(), Value::String(String::new()));
                    data.insert("type".to_owned(), Value::String("step_finish".to_owned()));
                    data.insert("part".to_owned(), part);
                    copy_present(&mut data, "model", &parsed, "model");
                    Some(AgentEvent::new(
                        AgentEventKind::Output,
                        timestamp,
                        Value::Object(data),
                    ))
                }
                // Terminal events keep the original part for diagnostics.
                // The outer model travels beside them, see `wrapper_model`.
                _ => {
                    if matches!(reason, Some("stop" | "length")) {
                        *report = None;
                    }
                    let mut event = AgentEvent::new(AgentEventKind::Done, timestamp, part);
                    event.tokens = tokens;
                    Some(event)
                }
            }
        }

        _ => Some(AgentEvent::new(AgentEventKind::Output, timestamp, parsed)),
    }
}

#[async_trait]
impl Adapter for OpenCodeAdapter {
    fn kind(&self) -> &'static str {
        "opencode"
    }

    async fn test(&self) -> AdapterTestResult {
        match probe_version(self.process_manager.as_ref(), "opencode").await {
            Ok(version) => AdapterTestResult::ok(version),
            Err(message) => version_probe_failure(INSTALL_HINT, &message),
        }
    }

    async fn prepare_effort(
        &self,
        params: &ExecuteParams,
    ) -> Result<orch_core::EffortPreparation, AdapterError> {
        let mut prepared = orch_core::EffortPreparation {
            config: params.config.clone(),
            diagnostics: Vec::new(),
        };
        let plan = plan_effort_dispatch(
            "opencode",
            params.config.model.as_deref(),
            params.config.effort,
        );
        match plan {
            EffortDispatch::Unset => return Ok(prepared),
            EffortDispatch::Reject(error) => {
                return Err(AdapterError::new(error.to_string(), None));
            }
            // Warnings only (lead ruling 20): the `request-only` note is not
            // reported at run start.
            EffortDispatch::IgnoreLegacy { diagnostics } => {
                prepared.config.effort = None;
                prepared.diagnostics = super::effort::warnings(diagnostics);
                return Ok(prepared);
            }
            EffortDispatch::Forward { diagnostics, .. } => {
                prepared.diagnostics = super::effort::warnings(diagnostics);
            }
        }
        if let Err(reason) = self.check_effort_wire(params).await {
            let level = params
                .config
                .effort
                .expect("forward has an explicit effort");
            match plan_after_wire_check_failure("opencode", params.config.model.as_deref(), level) {
                EffortDispatch::IgnoreLegacy { diagnostics } => {
                    prepared.config.effort = None;
                    prepared.diagnostics = diagnostics
                        .into_iter()
                        .filter(|d| d.is_warning())
                        .map(|d| format!("{d} ({reason})"))
                        .collect();
                }
                EffortDispatch::Reject(error) => {
                    return Err(AdapterError::new(format!("{error} ({reason})"), None));
                }
                _ => unreachable!("wire failure either ignores legacy or rejects"),
            }
        }
        Ok(prepared)
    }

    fn execute(&self, params: ExecuteParams) -> Result<ExecuteHandle, AdapterError> {
        let clock = Arc::clone(&self.clock);
        self.launch(params, move |line, report| {
            parse_event(line, clock.as_ref(), report)
        })
    }

    /// The same launch and events, with a terminal step's outer model beside
    /// its event. Suppressed records supply usage through the feed instead.
    fn execute_observing_items(
        &self,
        params: ExecuteParams,
        usage: UsageFeed,
    ) -> Result<
        (
            u32,
            BoxStream<'static, Result<(AgentEvent, Option<String>), AdapterError>>,
        ),
        AdapterError,
    > {
        let clock = Arc::clone(&self.clock);
        // The stream yields each event before it parses another line, so this
        // holds the observation of the event in hand and no other.
        let held = Arc::new(Mutex::new(None));
        let parsed = Arc::clone(&held);
        let ExecuteHandle { pid, events } = self.launch(params, move |line, report| {
            let Some(event) = parse_event(line, clock.as_ref(), report) else {
                // This entry point alone observes suppressed lifecycle reports.
                // The feed filters carriers and keeps only validated usage.
                if let Ok(record) = serde_json::from_str::<Value>(line) {
                    usage.observe_dropped(&record);
                }
                return None;
            };
            let model = matches!(event.kind, AgentEventKind::Done | AgentEventKind::Error)
                .then(|| wrapper_model(line))
                .flatten();
            *parsed.lock().unwrap_or_else(|e| e.into_inner()) = model;
            Some(event)
        })?;
        let items = events.map(move |item| {
            item.map(|event| {
                let model = held.lock().unwrap_or_else(|e| e.into_inner()).take();
                (event, model)
            })
        });
        Ok((pid, items.boxed()))
    }

    async fn stop(&self, pid: u32) -> orch_core::Result<()> {
        self.process_manager
            .kill_with_grace(pid, DEFAULT_KILL_GRACE)
            .await;
        Ok(())
    }
}

#[cfg(test)]
mod effort_tests {
    use super::*;
    use futures::StreamExt;
    use orch_core::process::{
        EnvInheritance, ExitNotifier, ExitOutcome, ExitSignal, Signal, SpawnedChild,
    };
    use orch_domain::{AgentConfig, ReasoningEffort as E};
    use std::sync::Mutex;

    #[derive(Default)]
    struct ProbeProcess {
        calls: Mutex<Vec<(Vec<String>, SpawnOptions)>>,
        failure: Option<&'static str>,
        exits: Mutex<Vec<(ExitNotifier, ExitSignal)>>,
        killed: Mutex<Vec<u32>>,
        spawned: tokio::sync::Notify,
    }

    #[async_trait]
    impl ProcessManager for ProbeProcess {
        fn is_alive(&self, _: u32) -> bool {
            true
        }
        fn kill(&self, pid: u32, _: Signal) {
            self.killed.lock().unwrap().push(pid);
            for (notifier, _) in self.exits.lock().unwrap().iter() {
                notifier.notify(ExitOutcome {
                    code: None,
                    signal: Some(9),
                });
            }
        }
        async fn kill_with_grace(&self, pid: u32, _: std::time::Duration) {
            self.kill(pid, Signal::Kill);
        }
        fn spawn(
            &self,
            _: &str,
            args: &[String],
            opts: SpawnOptions,
        ) -> orch_core::Result<SpawnedChild> {
            self.calls.lock().unwrap().push((args.to_vec(), opts));
            if self.failure == Some("spawn") {
                return Err(orch_core::Error::other("secret spawn details"));
            }
            let text = if args == ["--version"] {
                match self.failure {
                    Some("v1") => "1.9.0",
                    Some("v3") => "3.0.0",
                    Some("malformed") => "2.not.a.version",
                    _ => "opencode v2.1.2",
                }
            } else if self.failure == Some("signature") {
                "--model provider/model"
            } else {
                "  --model, -m string   Model in the format provider/model#variant"
            };
            let (out, err) = match self.failure {
                Some("overflow") => (vec![b'x'; PROBE_LIMIT / 2 + 1], vec![b'y'; PROBE_LIMIT / 2]),
                Some("limit") => {
                    let mut bytes = text.as_bytes().to_vec();
                    bytes.resize(PROBE_LIMIT, b' ');
                    (bytes, Vec::new())
                }
                Some("stderr") => (Vec::new(), text.as_bytes().to_vec()),
                Some("utf8") => (vec![0xff], Vec::new()),
                _ => (text.as_bytes().to_vec(), Vec::new()),
            };
            let exit = if self.failure == Some("exit-timeout") {
                let (notifier, exit) = ExitSignal::channel();
                self.exits.lock().unwrap().push((notifier, exit.clone()));
                exit
            } else {
                ExitSignal::resolved(ExitOutcome {
                    code: Some(if self.failure == Some("nonzero") {
                        1
                    } else {
                        0
                    }),
                    signal: None,
                })
            };
            let stdout: orch_core::process::ChildReader = if self.failure == Some("pipe-timeout") {
                Box::new(PendingReader)
            } else {
                Box::new(std::io::Cursor::new(out))
            };
            let child = SpawnedChild {
                pid: if args.iter().any(|a| a == "--format") {
                    456
                } else {
                    123
                },
                stdout: Some(stdout),
                stderr: Some(Box::new(std::io::Cursor::new(err))),
                stdin: None,
                exit,
            };
            self.spawned.notify_one();
            Ok(child)
        }
    }

    struct PendingReader;
    impl tokio::io::AsyncRead for PendingReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    fn params(effort: Option<E>) -> ExecuteParams {
        ExecuteParams {
            prompt: "task".into(),
            system_prompt: Some("system".into()),
            workspace: "/fake/workspace".into(),
            env: [("TEST_VALUE".into(), "private-value".into())].into(),
            inherit_env: EnvInheritance::WithoutSecrets,
            config: AgentConfig {
                model: Some("openrouter/anthropic/claude-opus-5.5".into()),
                effort,
                ..Default::default()
            },
            cancel: Default::default(),
        }
    }

    #[tokio::test]
    async fn unset_effort_does_no_io_and_preserves_opaque_model() {
        let pm = Arc::new(ProbeProcess::default());
        let mut p = params(None);
        p.config.model = Some("custom/model#thinking".into());
        let result = OpenCodeAdapter::new(pm.clone())
            .prepare_effort(&p)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(result.config).unwrap(),
            serde_json::to_value(p.config).unwrap()
        );
        assert!(result.diagnostics.is_empty());
        assert!(pm.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn successful_probe_preserves_config_and_emits_one_suffix_with_execution_environment() {
        for failure in [None, Some("stderr"), Some("limit")] {
            let pm = Arc::new(ProbeProcess {
                failure,
                ..Default::default()
            });
            let adapter = OpenCodeAdapter::new(pm.clone());
            let mut p = params(Some(E::Xhigh));
            let authored = serde_json::to_value(&p.config).unwrap();
            let prepared = adapter.prepare_effort(&p).await.unwrap();
            assert_eq!(serde_json::to_value(&prepared.config).unwrap(), authored);
            assert!(
                prepared
                    .diagnostics
                    .iter()
                    .any(|d| d.starts_with("local-override-possible"))
            );
            p.config = prepared.config;
            let argv = build_args(&p).unwrap();
            assert_eq!(
                argv,
                [
                    "run",
                    "--format",
                    "json",
                    "--model",
                    "openrouter/anthropic/claude-opus-5.5#xhigh",
                    "system\n\ntask"
                ]
            );
            let handle = adapter.execute(p.clone()).unwrap();
            assert_eq!(
                handle.pid, 456,
                "execute returns the model PID, never the probe PID"
            );
            let events = handle.events.collect::<Vec<_>>().await;
            assert!(
                events.into_iter().all(|event| {
                    let event = event.unwrap();
                    !event.data["text"].as_str().is_some_and(|text| {
                        text.starts_with("request-only:")
                            || text.starts_with("local-override-possible:")
                    })
                }),
                "preparation diagnostics must not be re-emitted by execute"
            );
            let calls = pm.calls.lock().unwrap();
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[2].0, argv);
            assert_eq!(calls[0].0, ["--version"]);
            assert_eq!(calls[1].0, ["run", "--help"]);
            for (_, opts) in calls.iter() {
                assert_eq!(opts.cwd, p.workspace);
                assert_eq!(opts.env, p.env);
                assert_eq!(opts.inherit_env, EnvInheritance::WithoutSecrets);
                assert_eq!(opts.stdin, StdioMode::Ignore);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failed_probes_ignore_legacy_but_reject_new_without_exposing_output() {
        for failure in [
            "spawn",
            "v1",
            "v3",
            "malformed",
            "signature",
            "overflow",
            "nonzero",
            "utf8",
            "pipe-timeout",
            "exit-timeout",
        ] {
            for level in [E::High, E::Xhigh] {
                let pm = Arc::new(ProbeProcess {
                    failure: Some(failure),
                    ..Default::default()
                });
                let p = params(Some(level));
                let started = tokio::time::Instant::now();
                let result = OpenCodeAdapter::new(pm.clone()).prepare_effort(&p).await;
                if ["pipe-timeout", "exit-timeout"].contains(&failure) {
                    assert_eq!(started.elapsed(), std::time::Duration::from_secs(2));
                }

                let message = if level.is_legacy() {
                    let result = result.unwrap();
                    assert_eq!(result.config.model, p.config.model, "{failure}");
                    assert_eq!(result.config.effort, None);
                    assert_eq!(p.config.effort, Some(level));
                    result.diagnostics.join("\n")
                } else {
                    result.unwrap_err().to_string()
                };
                assert!(!message.contains("private-value"));
                assert!(!message.contains("secret spawn details"));
                if [
                    "overflow",
                    "nonzero",
                    "utf8",
                    "pipe-timeout",
                    "exit-timeout",
                ]
                .contains(&failure)
                {
                    assert_eq!(*pm.killed.lock().unwrap(), [123]);
                    assert!(
                        pm.exits
                            .lock()
                            .unwrap()
                            .iter()
                            .all(|(_, exit)| exit.try_get().is_some())
                    );
                }
                assert!(
                    pm.calls
                        .lock()
                        .unwrap()
                        .iter()
                        .all(|(args, _)| args == &["--version"] || args == &["run", "--help"])
                );
            }
        }
    }

    #[tokio::test]
    async fn suffix_conflicts_never_probe_and_legacy_keeps_original_model() {
        let pm = Arc::new(ProbeProcess::default());
        let adapter = OpenCodeAdapter::new(pm.clone());
        let mut p = params(Some(E::Xhigh));
        p.config.model = Some("openrouter/anthropic/claude-opus-5.5#max".into());
        assert!(adapter.prepare_effort(&p).await.is_err());
        p.config.effort = Some(E::High);
        let result = adapter.prepare_effort(&p).await.unwrap();
        assert_eq!(result.config.model, p.config.model);
        assert_eq!(result.config.effort, None);
        assert!(result.diagnostics[0].starts_with("legacy-ignored"));
        assert!(pm.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn matching_suffix_is_forwarded_once() {
        let pm = Arc::new(ProbeProcess::default());
        let mut p = params(Some(E::High));
        p.config.model = Some("openrouter/anthropic/claude-opus-5.5#high".into());
        OpenCodeAdapter::new(pm).prepare_effort(&p).await.unwrap();
        assert_eq!(
            build_args(&p)
                .unwrap()
                .iter()
                .filter(|s| s.contains("#high"))
                .count(),
            1
        );
        assert!(!build_args(&p).unwrap().join(" ").contains("#high#"));
    }

    #[tokio::test]
    async fn already_cancelled_preparation_never_spawns_a_probe() {
        let pm = Arc::new(ProbeProcess {
            failure: Some("exit-timeout"),
            ..Default::default()
        });
        let p = params(Some(E::Max));
        p.cancel.cancel();
        assert!(
            OpenCodeAdapter::new(pm.clone())
                .prepare_effort(&p)
                .await
                .is_err()
        );
        assert!(pm.calls.lock().unwrap().is_empty());
        assert!(pm.exits.lock().unwrap().is_empty());
        assert!(pm.killed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_probe_is_killed_and_reaped() {
        let pm = Arc::new(ProbeProcess {
            failure: Some("exit-timeout"),
            ..Default::default()
        });
        let adapter = OpenCodeAdapter::new(pm.clone());
        let p = params(Some(E::Max));
        #[cfg(target_os = "macos")]
        let holder =
            crate::process::gate::reserve_spawn(crate::process::gate::SpawnSite::Discovery).await;
        let mut preparation = Box::pin(adapter.prepare_effort(&p));
        #[cfg(target_os = "macos")]
        {
            assert!(futures::poll!(&mut preparation).is_pending());
            assert!(pm.calls.lock().unwrap().is_empty());
            assert!(pm.exits.lock().unwrap().is_empty());
            drop(holder);
        }
        // Admission can yield before a child exists. Poll preparation through
        // fake spawn before cancelling so the kill/reap oracle has a live child.
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            tokio::select! {
                biased;
                result = &mut preparation => panic!("probe finished before child readiness: {result:?}"),
                () = pm.spawned.notified() => {}
            }
        })
        .await
        .expect("probe is admitted and the fake child is ready");
        assert_eq!(pm.exits.lock().unwrap().len(), 1);
        assert!(pm.exits.lock().unwrap()[0].1.try_get().is_none());
        p.cancel.cancel();
        assert!(preparation.await.is_err());
        assert_eq!(*pm.killed.lock().unwrap(), [123]);
        assert!(
            pm.exits
                .lock()
                .unwrap()
                .iter()
                .all(|(_, exit)| exit.try_get().is_some())
        );
    }
    #[tokio::test]
    async fn dropped_preparation_kills_the_probe_group() {
        let pm = Arc::new(ProbeProcess {
            failure: Some("exit-timeout"),
            ..Default::default()
        });
        let adapter = OpenCodeAdapter::new(pm.clone());
        let p = params(Some(E::Max));
        #[cfg(target_os = "macos")]
        let holder =
            crate::process::gate::reserve_spawn(crate::process::gate::SpawnSite::Discovery).await;
        let mut preparation = Box::pin(adapter.prepare_effort(&p));
        #[cfg(target_os = "macos")]
        {
            assert!(futures::poll!(&mut preparation).is_pending());
            assert!(pm.calls.lock().unwrap().is_empty());
            assert!(pm.exits.lock().unwrap().is_empty());
            drop(holder);
        }
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            tokio::select! {
                biased;
                result = &mut preparation => panic!("probe finished before child readiness: {result:?}"),
                () = pm.spawned.notified() => {}
            }
        })
        .await
        .expect("probe is admitted and the fake child is ready");
        assert_eq!(pm.exits.lock().unwrap().len(), 1);
        assert!(pm.exits.lock().unwrap()[0].1.try_get().is_none());
        drop(preparation);
        assert_eq!(*pm.killed.lock().unwrap(), [123]);
        assert!(
            pm.exits
                .lock()
                .unwrap()
                .iter()
                .all(|(_, exit)| exit.try_get().is_some())
        );
    }
}

/// The item stream (Amendment 7) against `execute`, over scripted children
/// that never fork.
#[cfg(test)]
mod item_tests {
    use super::*;
    use orch_core::process::{EnvInheritance, ExitOutcome};
    use orch_core::test_support::{FakeProcessManager, FixedClock};
    use orch_domain::{AgentConfig, ReasoningEffort};
    use serde_json::json;

    /// The inline-text ceiling of the run-usage metadata rule.
    const LIMIT: usize = 64 * 1024;
    const PRIOR: &str = "synthetic/prior";

    type Item = Result<(AgentEvent, Option<String>), AdapterError>;

    fn params() -> ExecuteParams {
        ExecuteParams {
            prompt: "synthetic".into(),
            system_prompt: None,
            workspace: "/synthetic/workspace".into(),
            env: Default::default(),
            inherit_env: EnvInheritance::WithoutSecrets,
            config: AgentConfig::default(),
            cancel: Default::default(),
        }
    }

    fn adapter(lines: &[String], code: i32) -> OpenCodeAdapter {
        let processes = FakeProcessManager::new()
            .with_pid(4242)
            .with_stdout_lines(lines)
            .with_exit(ExitOutcome {
                code: Some(code),
                signal: None,
            });
        OpenCodeAdapter::new(Arc::new(processes)).with_clock(Arc::new(FixedClock::new()))
    }

    /// Run one script through both methods and require the same PID, events
    /// (byte for byte) and stream errors. Returns the items.
    async fn items_matching_execute(
        lines: &[String],
        code: i32,
        expected_suppressed_model: Option<&str>,
    ) -> Vec<Item> {
        items_matching_execute_with_feed(
            lines,
            code,
            RunUsage::new(expected_suppressed_model, None),
        )
        .await
    }

    async fn items_matching_execute_with_feed(
        lines: &[String],
        code: i32,
        expected: RunUsage,
    ) -> Vec<Item> {
        let legacy_feed = UsageFeed::new("opencode");
        let before = adapter(lines, code)
            .execute_observing(params(), legacy_feed.clone())
            .unwrap();
        let feed = UsageFeed::new("opencode");
        let (pid, items) = adapter(lines, code)
            .execute_observing_items(params(), feed.clone())
            .unwrap();
        assert_eq!(pid, before.pid);
        let before = before.events.collect::<Vec<_>>().await;
        let items = items.collect::<Vec<_>>().await;
        assert_eq!(items.len(), before.len(), "{lines:?} exit {code}");
        for (item, event) in items.iter().zip(&before) {
            match (item, event) {
                (Ok((item, _)), Ok(event)) => {
                    assert_eq!(item, event);
                    assert_eq!(
                        serde_json::to_string(item).unwrap(),
                        serde_json::to_string(event).unwrap()
                    );
                }
                (Err(item), Err(event)) => assert_eq!(item, event),
                other => panic!("item and event diverged: {other:?}"),
            }
        }
        let mut fed = RunUsage::default();
        legacy_feed.drain_into(&mut fed);
        assert_eq!(
            fed,
            RunUsage::default(),
            "legacy observation stays unchanged"
        );
        feed.drain_into(&mut fed);
        assert_eq!(fed, expected, "only suppressed usage goes through the feed");
        items
    }

    fn step(reason: &str, part_model: Option<&Value>, wrapper: Option<&Value>) -> Value {
        let mut record = json!({
            "type": "step_finish",
            "part": {
                "reason": reason,
                "tokens": {"input": 3, "output": 0, "reasoning": 0, "cache": {"read": 0}},
            },
        });
        if let Some(model) = part_model {
            record["part"]["model"] = model.clone();
        }
        if let Some(model) = wrapper {
            record["model"] = model.clone();
        }
        record
    }

    struct Vector {
        name: &'static str,
        part: Option<Value>,
        wrapper: Option<Value>,
        /// The observation expected beside the event.
        beside: Option<String>,
        /// The model the record itself settles, by part then wrapper. `None`
        /// leaves the prior model, or unknown.
        settled: Option<String>,
    }

    fn vectors() -> Vec<Vector> {
        let wrapper = || Some(json!("synthetic/wrapper"));
        let from_wrapper = |name, part: Option<Value>| Vector {
            name,
            part,
            wrapper: wrapper(),
            beside: Some("synthetic/wrapper".into()),
            settled: Some("synthetic/wrapper".into()),
        };
        let from_part = |name, part: String, wrapper: Option<Value>| Vector {
            name,
            part: Some(json!(part)),
            wrapper,
            beside: None,
            settled: Some(part),
        };
        let neither = |name, part: Option<Value>, wrapper: Option<Value>| Vector {
            name,
            part,
            wrapper,
            beside: None,
            settled: None,
        };
        let exact = "x".repeat(LIMIT);
        let multibyte = "é".repeat(LIMIT / 2);
        let over = "x".repeat(LIMIT + 1);
        let mut vectors = vec![
            from_wrapper("wrapper only", None),
            from_wrapper("null part model", Some(Value::Null)),
            from_wrapper("empty part model", Some(json!(""))),
            from_wrapper("blank part model", Some(json!(" \n"))),
            from_wrapper("numeric part model", Some(json!(3))),
            from_wrapper("object part model", Some(json!({"id": "x"}))),
            from_wrapper("oversized part model", Some(json!(over))),
            from_part("competing valid", "synthetic/part".into(), wrapper()),
            from_part("part only", "synthetic/part".into(), None),
            from_part("part at the limit", exact.clone(), wrapper()),
            neither("both absent", None, None),
            neither("both blank", Some(json!(" ")), Some(json!(" "))),
            neither("wrapper numeric", None, Some(json!(3))),
            neither("wrapper over the limit", None, Some(json!(over))),
            neither(
                "wrapper one byte over",
                None,
                Some(json!(format!("{multibyte}x"))),
            ),
        ];
        for (name, model) in [("wrapper at the limit", exact), ("multibyte", multibyte)] {
            vectors.push(Vector {
                name,
                part: None,
                wrapper: Some(json!(model)),
                beside: Some(model.clone()),
                settled: Some(model),
            });
        }
        vectors
    }

    /// The model an item fold holds: the event, then what travelled with it.
    fn fold(prior: Option<&str>, items: &[Item]) -> RunUsage {
        let mut usage = RunUsage::new(prior, None);
        for (event, beside) in items.iter().flatten() {
            usage.observe_event("opencode", event);
            if let Some(model) = beside {
                usage.model = Some(model.clone());
            }
        }
        usage
    }

    #[tokio::test]
    async fn every_terminal_vector_keeps_the_event_and_adds_only_the_wrapper_model() {
        for (reason, kind) in [
            ("stop", AgentEventKind::Done),
            ("length", AgentEventKind::Done),
            ("error", AgentEventKind::Error),
        ] {
            for vector in vectors() {
                let context = format!("{reason}: {}", vector.name);
                let record = step(reason, vector.part.as_ref(), vector.wrapper.as_ref());
                let line = record.to_string();
                let wire_items = items_matching_execute(std::slice::from_ref(&line), 0, None).await;
                let wire_limit = crate::process::line_reader::MAX_LINE_LEN;
                let items = if line.encode_utf16().count() > wire_limit {
                    // The existing reader truncates these frames before JSON parsing.
                    // Check wire equivalence and exercise the metadata limit on the
                    // complete record directly, without changing stdout framing.
                    assert_eq!(wire_items.len(), 1, "{context}");
                    let (output, beside) = wire_items[0].as_ref().unwrap();
                    assert_eq!(output.kind, AgentEventKind::Output, "{context}");
                    assert_eq!(*beside, None, "{context}");
                    let event = parse_event(&line, &FixedClock::new(), &mut None).unwrap();
                    vec![Ok((event, wrapper_model(&line)))]
                } else {
                    assert_eq!(
                        wire_items.len(),
                        1 + usize::from(kind == AgentEventKind::Error)
                    );
                    wire_items
                };
                let (event, beside) = items[0].as_ref().unwrap();
                assert_eq!(event.kind, kind, "{context}");
                assert_eq!(event.data.to_string(), record["part"].to_string());
                assert_eq!(beside, &vector.beside, "{context}");
                for prior in [Some(PRIOR), None] {
                    let mut before = RunUsage::new(prior, None);
                    before.observe_event("opencode", event);
                    let after = fold(prior, &items);
                    // The record read whole, as the raw entry point reads it.
                    let mut whole = RunUsage::new(prior, None);
                    whole.observe_output("opencode", &record);
                    assert_eq!(after, whole, "{context}");
                    assert_eq!(
                        after.model.as_deref(),
                        vector.settled.as_deref().or(prior),
                        "{context}"
                    );
                    // Only the model differs from the fold without it.
                    assert_eq!(
                        RunUsage {
                            model: before.model.clone(),
                            ..after
                        },
                        before,
                        "{context}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn counters_legacy_tokens_and_exits_are_the_same_with_the_observation() {
        use orch_domain::AdapterErrorKind::{AuthFailed, ProcessCrash, Unknown};

        let cases = [
            (None, [None; 5], None),
            (
                Some(json!({"input": 0, "output": 0, "reasoning": 0,
                    "cache": {"read": 0, "write": 0}})),
                [Some(0); 5],
                Some(TokenUsage::default()),
            ),
            (
                Some(json!({"output": 5})),
                [None, Some(5), None, None, None],
                None,
            ),
            (
                Some(json!({"input": -1, "output": "x", "reasoning": 1.5,
                    "cache": {"read": null, "write": 7}})),
                [None, None, None, None, Some(7)],
                Some(TokenUsage {
                    reasoning: 1,
                    total: 1,
                    ..TokenUsage::default()
                }),
            ),
        ];
        for (reason, kind) in [
            ("stop", AgentEventKind::Done),
            ("error", AgentEventKind::Error),
        ] {
            for (tokens, nullable, legacy) in &cases {
                for error in [None, Some("HTTP 401 unauthorized")] {
                    for code in [0, 1] {
                        let mut record = step(reason, None, Some(&json!("synthetic/wrapper")));
                        match tokens {
                            Some(tokens) => record["part"]["tokens"] = tokens.clone(),
                            None => {
                                record["part"].as_object_mut().unwrap().remove("tokens");
                            }
                        }
                        if let Some(error) = error {
                            record["part"]["error"] = json!(error);
                        }
                        let items = items_matching_execute(&[record.to_string()], code, None).await;
                        let (event, beside) = items[0].as_ref().unwrap();
                        assert_eq!(event.kind, kind);
                        assert_eq!(event.data.to_string(), record["part"].to_string());
                        assert_eq!(&event.tokens, legacy);
                        assert_eq!(beside.as_deref(), Some("synthetic/wrapper"));
                        assert_eq!(
                            items.len(),
                            1 + usize::from(reason == "error"),
                            "{record} exit {code}"
                        );
                        let mut before = RunUsage::default();
                        before.observe_event("opencode", event);
                        let after = fold(None, &items);
                        assert_eq!(
                            [
                                after.tokens_input,
                                after.tokens_output,
                                after.tokens_reasoning,
                                after.tokens_cache_read,
                                after.tokens_cache_write,
                            ],
                            *nullable
                        );
                        if reason == "error" {
                            let failure = items[1].as_ref().unwrap_err();
                            let diagnostic_kind =
                                if error.is_some() { AuthFailed } else { Unknown };
                            assert_eq!(event.error_kind, Some(diagnostic_kind));
                            assert_eq!(failure.exit_code, Some(code));
                            assert_eq!(
                                failure.kind,
                                if code == 0 {
                                    diagnostic_kind
                                } else {
                                    ProcessCrash
                                }
                            );
                        }
                        assert_eq!(
                            RunUsage {
                                model: None,
                                ..after
                            },
                            before,
                            "{record}"
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn a_recovered_error_keeps_each_observation_with_its_own_event() {
        let wrapper = |name: &str| Some(json!(name));
        for error in [None, Some("HTTP 401 unauthorized")] {
            let mut failed = step("error", None, wrapper("synthetic/first").as_ref());
            if let Some(error) = error {
                failed["part"]["error"] = json!(error);
            }
            let lines = [
                failed.to_string(),
                step("stop", None, None).to_string(),
                step("stop", None, wrapper("synthetic/last").as_ref()).to_string(),
            ];
            for code in [0, 1] {
                let items = items_matching_execute(&lines, code, None).await;
                let events: Vec<_> = items
                    .iter()
                    .map(|item| {
                        let (event, model) = item.as_ref().unwrap();
                        (event.kind, model.as_deref())
                    })
                    .collect();
                assert_eq!(
                    events,
                    [
                        (AgentEventKind::Error, Some("synthetic/first")),
                        (AgentEventKind::Done, None),
                        (AgentEventKind::Done, Some("synthetic/last")),
                    ],
                    "exit {code}: {error:?}"
                );
                let (event, _) = items[0].as_ref().unwrap();
                assert_eq!(event.data.to_string(), failed["part"].to_string());
                if error.is_some() {
                    assert_eq!(
                        event.error_kind,
                        Some(orch_domain::AdapterErrorKind::AuthFailed)
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn suppressed_usage_is_available_at_eof_and_after_nonzero_exit() {
        let lines = [json!({
            "type": "step_start", "model": "synthetic/quiet",
            "part": {"tokens": {"input": 0, "output": -1, "reasoning": 3,
                                "cache": {"read": 5, "write": null}}}
        })
        .to_string()];
        for code in [0, 1] {
            let items = items_matching_execute_with_feed(
                &lines,
                code,
                RunUsage {
                    model: Some("synthetic/quiet".into()),
                    tokens_input: Some(0),
                    tokens_reasoning: Some(3),
                    tokens_cache_read: Some(5),
                    ..RunUsage::default()
                },
            )
            .await;
            if code == 0 {
                assert!(items.is_empty());
            } else {
                let [failure] = items.as_slice() else {
                    panic!("expected only a stream error, got {items:?}");
                };
                assert_eq!(failure.as_ref().unwrap_err().exit_code, Some(code));
            }
        }
    }

    #[tokio::test]
    async fn suppressed_prefix_preserves_terminal_and_recovered_streams() {
        use orch_domain::AdapterErrorKind::{AuthFailed, ProcessCrash, Unknown};

        let prefix = json!({"type": "step_start", "part": {
            "model": "synthetic/earlier",
            "tokens": {"input": 9, "reasoning": 0, "cache": {"write": 4}}
        }});
        for code in [0, 1] {
            for diagnostic in [None, Some("HTTP 401 unauthorized")] {
                for recovered in [false, true] {
                    let mut failed = json!({
                        "type": "step_finish", "model": "synthetic/failed-wrapper",
                        "part": {"reason": "error", "detail": "first provider diagnostic",
                                 "tokens": {"input": 3, "output": 0}}
                    });
                    if let Some(message) = diagnostic {
                        failed["part"]["message"] = json!(message);
                        failed["part"]["error"] = json!(message);
                    }
                    let done = json!({
                        "type": "step_finish", "model": "synthetic/unused-wrapper",
                        "part": {"reason": "stop", "model": "synthetic/recovered",
                                 "tokens": {"input": 7, "output": 0}}
                    });
                    let mut lines = vec![prefix.to_string(), failed.to_string()];
                    if recovered {
                        lines.push(done.to_string());
                    }
                    let items = items_matching_execute_with_feed(
                        &lines,
                        code,
                        RunUsage {
                            model: Some("synthetic/earlier".into()),
                            tokens_input: Some(9),
                            tokens_reasoning: Some(0),
                            tokens_cache_write: Some(4),
                            ..RunUsage::default()
                        },
                    )
                    .await;
                    let [first, second] = items.as_slice() else {
                        panic!("expected a provider error and its outcome, got {items:?}");
                    };
                    let (event, model) = first.as_ref().unwrap();
                    let diagnostic_kind = if diagnostic.is_some() {
                        AuthFailed
                    } else {
                        Unknown
                    };
                    assert_eq!(event.kind, AgentEventKind::Error);
                    assert_eq!(event.error_kind, Some(diagnostic_kind));
                    assert_eq!(event.data.to_string(), failed["part"].to_string());
                    assert_eq!(event.tokens.unwrap().total, 3);
                    assert_eq!(model.as_deref(), Some("synthetic/failed-wrapper"));

                    if recovered {
                        let (event, model) = second.as_ref().unwrap();
                        assert_eq!(event.kind, AgentEventKind::Done);
                        assert_eq!(event.data.to_string(), done["part"].to_string());
                        assert_eq!(event.tokens.unwrap().total, 7);
                        assert_eq!(model, &None);
                    } else {
                        let error = second.as_ref().unwrap_err();
                        assert_eq!(error.exit_code, Some(code));
                        if code == 0 {
                            assert_eq!(error.kind, diagnostic_kind);
                            assert_eq!(error.message, "OpenCode reported a failed step");
                        } else {
                            assert_eq!(error.kind, ProcessCrash);
                            assert_eq!(error.message, "OpenCode process exited with code 1");
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn first_terminal_item_yields_before_the_next_suppressed_record() {
        for (reason, kind) in [
            ("stop", AgentEventKind::Done),
            ("error", AgentEventKind::Error),
        ] {
            let lines = [
                json!({"type": "step_start", "model": "synthetic/quiet",
                    "part": {"tokens": {"input": 0, "cache": {"read": 2}}}})
                .to_string(),
                json!({"type": "step_finish", "model": "synthetic/discarded",
                    "part": {"reason": reason, "tokens": {"input": 9, "output": 8}}})
                .to_string(),
                json!({"type": "step_start", "part": {"tokens": {"reasoning": 3}}}).to_string(),
            ];
            let feed = UsageFeed::new("opencode");
            let (_, mut items) = adapter(&lines, 0)
                .execute_observing_items(params(), feed.clone())
                .unwrap();
            let (event, model) = items.next().await.unwrap().unwrap();
            assert_eq!(event.kind, kind);
            assert_eq!(model.as_deref(), Some("synthetic/discarded"));
            drop(items);
            let mut usage = RunUsage::default();
            feed.drain_into(&mut usage);
            assert_eq!(
                usage,
                RunUsage {
                    model: Some("synthetic/quiet".into()),
                    tokens_input: Some(0),
                    tokens_cache_read: Some(2),
                    ..RunUsage::default()
                }
            );
        }
    }

    #[tokio::test]
    async fn only_terminal_steps_carry_a_model_beside_the_event() {
        let lines = [
            json!({"type": "step_start", "model": "synthetic/start", "part": {}}).to_string(),
            json!({"type": "text", "model": "synthetic/text", "part": {"text": "hi"}}).to_string(),
            // An error event that is not a step.
            json!({"type": "tool_use", "model": "synthetic/tool",
                "part": {"tool": "x", "state": {"status": "error", "error": "failed"}}})
            .to_string(),
            step("tool-calls", None, Some(&json!("synthetic/calls"))).to_string(),
            json!({"type": "unknown", "model": "synthetic/unknown"}).to_string(),
            "not json".to_owned(),
        ];
        let items = items_matching_execute(&lines, 0, Some("synthetic/start")).await;
        assert_eq!(items.len(), 5);
        for item in &items {
            assert_eq!(item.as_ref().unwrap().1, None, "{item:?}");
        }
    }

    #[test]
    fn a_launch_error_is_the_one_execute_returns() {
        let mut refused = params();
        refused.config.effort = Some(ReasoningEffort::Xhigh);
        let before = adapter(&[], 0)
            .execute(refused.clone())
            .expect_err("refused");
        let items = adapter(&[], 0)
            .execute_observing_items(refused, UsageFeed::new("opencode"))
            .err()
            .expect("refused");
        assert_eq!(items, before);
    }
}

#[cfg(test)]
mod usage_tests {
    use super::*;
    use orch_domain::AdapterErrorKind;
    use serde_json::json;

    #[test]
    fn terminal_steps_keep_original_diagnostic_and_usage_bytes() {
        let clock = system_clock();
        for (reason, kind) in [
            ("stop", AgentEventKind::Done),
            ("error", AgentEventKind::Error),
        ] {
            for (part_model, expected) in [
                (None, None),
                (Some(json!(" ")), None),
                (Some(json!(3)), None),
                (
                    Some(json!("synthetic/part-model")),
                    Some("synthetic/part-model"),
                ),
            ] {
                for wrapper_model in [json!("wrapper-model-marker"), json!(" "), json!(3)] {
                    let mut raw = serde_json::json!({
                        "type": "step_finish",
                        "model": wrapper_model,
                        "part": {
                            "reason": reason, "error": "HTTP 401 unauthorized",
                            "tokens": {"output": 0, "cache": {"write": 2}},
                        },
                    });
                    if let Some(model) = &part_model {
                        raw["part"]["model"] = model.clone();
                    }
                    let event = parse_event(&raw.to_string(), clock.as_ref(), &mut None)
                        .expect("terminal step");
                    assert_eq!(event.kind, kind);
                    assert_eq!(event.data.to_string(), raw["part"].to_string());
                    assert!(event.data.get("message").is_none());
                    assert_eq!(
                        event.error_kind,
                        (kind == AgentEventKind::Error).then_some(AdapterErrorKind::AuthFailed)
                    );
                    assert!(event.tokens.is_none());

                    let mut usage = orch_core::RunUsage::default();
                    usage.observe_event("opencode", &event);
                    assert_eq!(usage.model.as_deref(), expected);
                    assert_eq!(usage.tokens_input, None);
                    assert_eq!(usage.tokens_output, Some(0));
                    assert_eq!(usage.tokens_cache_write, Some(2));

                    raw["part"]["tokens"]["input"] = serde_json::json!(12);
                    let event = parse_event(&raw.to_string(), clock.as_ref(), &mut None)
                        .expect("legacy tokens");
                    assert_eq!(event.tokens, extract_opencode_tokens(&raw["part"]));
                    assert!(event.tokens.is_some());
                }
            }
        }
    }
}
