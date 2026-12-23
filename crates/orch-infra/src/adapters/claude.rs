//! Claude Code adapter for `kind = "claude"`.
//!
//! Spawns `claude --print --output-format stream-json` in headless mode and
//! parses JSON lines from stdout.
//!
//! Neither prompt travels in argv: Linux caps a single argv string at 128 KiB
//! (`MAX_ARG_STRLEN`) and the orchestrator system prompt, which embeds every
//! agent's role, can exceed it, failing `exec` with `E2BIG`. The system prompt
//! goes through a private file (`--system-prompt-file`) in a 0700 per-user
//! directory, deleted when the event stream is dropped, and the task prompt
//! through stdin.

use std::ffi::OsStr;
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Once};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use orch_core::adapter::{
    Adapter, AdapterError, AdapterTestResult, AgentEvent, AgentEventKind, ExecuteHandle,
    ExecuteParams,
};
use orch_core::clock::Clock;
use orch_core::process::{DEFAULT_KILL_GRACE, ProcessManager, SpawnOptions, StdioMode};
use orch_domain::AdapterErrorKind;
use serde_json::Value;
use tempfile::TempPath;
use tokio::io::AsyncWriteExt;
use tokio::runtime::{Handle, RuntimeFlavor};

use super::util::{
    FrameLimit, classify, parse_stream_json_line, probe_version, reported_failure,
    streaming_events_with_reports, system_clock, version_probe_failure,
};
use crate::process::spawn::{ChildWriter, StderrPolicy, spawn_child};

/// Longest stdout frame, in bytes and without its LF, that Claude's stream is
/// read at. A chosen limit, not a measured provider maximum: a legitimate
/// larger frame fails the run explicitly rather than being truncated into a
/// line the parser cannot read (#761).
pub const MAX_STDOUT_FRAME_BYTES: usize = 1_048_576;

const INSTALL_HINT: &str = "Claude Code CLI not found. Install: npm i -g @anthropic-ai/claude-code";

pub struct ClaudeAdapter {
    process_manager: Arc<dyn ProcessManager>,
    clock: Arc<dyn Clock>,
    system_prompt_directory: Option<PathBuf>,
}

impl ClaudeAdapter {
    pub fn new(process_manager: Arc<dyn ProcessManager>) -> Self {
        ClaudeAdapter {
            process_manager,
            clock: system_clock(),
            system_prompt_directory: None,
        }
    }

    /// Use a supplied private directory instead of the ambient runtime/temp
    /// directory. It is validated at each write and never swept: its owner
    /// controls its lifetime independently of the process-wide default sweep.
    pub fn with_system_prompt_directory(mut self, directory: Option<PathBuf>) -> Self {
        self.system_prompt_directory = directory;
        self
    }

    /// Replace the timestamp source, so tests can assert on exact events.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }
}

impl std::fmt::Debug for ClaudeAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaudeAdapter").finish_non_exhaustive()
    }
}

const SYSTEM_PROMPT_FILE_PREFIX: &str = "orch-claude-system-prompt-";

/// Files older than this are leftovers of a run that never got to clean up.
/// Generous, so a sweep can never delete the file of a long-running agent
/// that another orch engine on the same machine is still using.
const STALE_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// `claude --print` gives up on stdin after 3 s without a first byte
/// ("proceeding without it"), so the first chunk is written before `execute`
/// returns instead of leaving it to a task the scheduler may delay. A fresh
/// pipe holds ~64 KiB; the rest follows from a spawned task.
const FIRST_CHUNK_BYTES: usize = 32 * 1024;
const FIRST_CHUNK_TIMEOUT: Duration = Duration::from_secs(1);

/// `--max-turns` is **always** passed, defaulting to 50. The prompt is not an
/// argument: `--print` reads it from stdin.
fn build_args(
    params: &ExecuteParams,
    system_prompt_file: Option<&Path>,
) -> Result<Vec<String>, AdapterError> {
    let effort = super::effort::selection("claude", &params.config)?;
    let mut args = vec![
        "--print".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        // Explicit, so the task prompt is always plain data: with
        // `stream-json` input claude would parse it as protocol messages.
        "--input-format".to_owned(),
        "text".to_owned(),
        "--max-turns".to_owned(),
        params.config.max_turns.unwrap_or(50).to_string(),
        "--verbose".to_owned(),
        // Agents run autonomously, so an interactive permission prompt would
        // hang forever.
        "--dangerously-skip-permissions".to_owned(),
    ];

    if let Some(model) = &effort.model {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    args.extend(effort.args);
    if let Some(path) = system_prompt_file {
        let path = path.to_str().ok_or_else(|| {
            AdapterError::new(
                format!(
                    "Failed to spawn Claude: the system prompt file path is not valid UTF-8: {}",
                    path.display()
                ),
                None,
            )
        })?;
        args.push("--system-prompt-file".to_owned());
        args.push(path.to_owned());
    }
    Ok(args)
}

/// The orchestrator-generated (cacheable) system prompt wins over the
/// per-agent one. A blank source (empty or whitespace) counts as absent and
/// falls through to the next; if both are blank there is no system prompt and
/// claude uses its default (the old `--system-prompt ""` replaced it with
/// nothing).
fn effective_system_prompt(params: &ExecuteParams) -> Option<&str> {
    let non_blank = |prompt: &&str| !prompt.trim().is_empty();
    params.system_prompt.as_deref().filter(non_blank).or(params
        .config
        .system_prompt
        .as_deref()
        .filter(non_blank))
}

fn io_failure(what: &str, err: &std::io::Error) -> AdapterError {
    tracing::error!(error = %err, "{what}");
    AdapterError::with_kind(
        format!("{what}: {err}"),
        AdapterErrorKind::SpawnFailed,
        None,
    )
}

/// Candidate private directories, most preferred first: an absolute
/// `$XDG_RUNTIME_DIR/orch` (per-user tmpfs), then `<temp dir>/orch-<uid>`.
/// A relative `XDG_RUNTIME_DIR` is ignored: it would resolve against the
/// process cwd, which may be a git-tracked directory.
fn private_dir_candidates(
    xdg_runtime_dir: Option<&OsStr>,
    temp_dir: &Path,
    uid: u32,
) -> Vec<PathBuf> {
    let mut candidates = Vec::with_capacity(2);
    if let Some(runtime) = xdg_runtime_dir.map(Path::new)
        && runtime.is_absolute()
    {
        candidates.push(runtime.join("orch"));
    }
    candidates.push(temp_dir.join(format!("orch-{uid}")));
    candidates
}

/// The first candidate that passes [`ensure_private_dir`]; the error of the
/// last one if none does. The XDG directory is a preference, not a
/// requirement, so its failures are only logged at debug.
fn resolve_private_dir(candidates: &[PathBuf]) -> Result<PathBuf, AdapterError> {
    let mut last_error = None;
    for (index, dir) in candidates.iter().enumerate() {
        match ensure_private_dir(dir) {
            Ok(()) => return Ok(dir.clone()),
            Err(err) => {
                if index + 1 < candidates.len() {
                    tracing::debug!(dir = %dir.display(), error = %err, "private directory unusable, trying the next");
                }
                last_error = Some(err);
            }
        }
    }
    Err(last_error.expect("at least one candidate"))
}

/// Create `dir` (mode 0700) if missing and refuse it unless it is a real
/// directory — not a symlink — owned by this user with exactly mode 0700. A
/// predictable path in a shared `/tmp` could otherwise have been pre-created
/// by someone else.
fn ensure_private_dir(dir: &Path) -> Result<(), AdapterError> {
    ensure_private_dir_created_with(dir, 0o700)
}

/// `create_mode` is a seam for tests simulating a restrictive umask, which
/// masks the mode given at creation.
fn ensure_private_dir_created_with(dir: &Path, create_mode: u32) -> Result<(), AdapterError> {
    let fail =
        |err: std::io::Error| io_failure("Failed to prepare the Claude private directory", &err);
    match std::fs::DirBuilder::new().mode(create_mode).create(dir) {
        // Only a directory we just created is repaired (a umask such as 0277
        // would otherwise leave it unusable forever); a pre-existing one with
        // the wrong mode is refused below, never chmod-ed.
        Ok(()) => {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).map_err(fail)?
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(fail(err)),
    }
    let meta = std::fs::symlink_metadata(dir).map_err(fail)?;
    let mode = meta.permissions().mode() & 0o7777;
    if !meta.is_dir() || meta.uid() != nix::unistd::Uid::current().as_raw() || mode != 0o700 {
        let message = format!(
            "Refusing to use {}: it must be a real directory owned by the current user with mode 0700",
            dir.display()
        );
        tracing::error!("{message}");
        return Err(AdapterError::with_kind(
            message,
            AdapterErrorKind::SpawnFailed,
            None,
        ));
    }
    Ok(())
}

/// Remove prompt files older than [`STALE_AFTER`] from `dir`. Only regular
/// files with our prefix are considered; fresh ones may belong to another
/// running engine. A file of a run that has lasted over 24 h can be removed
/// too, which is harmless: claude reads it once at startup.
fn sweep_stale_files(dir: &Path, now: SystemTime) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if !entry
            .file_name()
            .to_string_lossy()
            .starts_with(SYSTEM_PROMPT_FILE_PREFIX)
        {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        let stale = meta.is_file()
            && meta
                .modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok())
                .is_some_and(|age| age > STALE_AFTER);
        if stale {
            match std::fs::remove_file(entry.path()) {
                Ok(()) => {
                    tracing::debug!(path = %entry.path().display(), "removed a stale claude system prompt file")
                }
                Err(err) => {
                    tracing::warn!(path = %entry.path().display(), error = %err, "failed to remove a stale claude system prompt file")
                }
            }
        }
    }
}

/// Write the system prompt to a fresh file in the private directory: random
/// name, created exclusively with mode 0600. The directory is an absolute
/// `$XDG_RUNTIME_DIR` subdirectory or one under the OS temp dir, never under
/// the (possibly git-tracked) agent workspace, unless explicitly supplied at
/// assembly. The returned guard deletes the file when dropped.
fn write_system_prompt_file(
    system_prompt: &str,
    directory: Option<&Path>,
) -> Result<TempPath, AdapterError> {
    static SWEEP: Once = Once::new();

    let dir = match directory {
        Some(dir) => {
            ensure_private_dir(dir)?;
            dir.to_owned()
        }
        None => {
            let dir = resolve_private_dir(&private_dir_candidates(
                std::env::var_os("XDG_RUNTIME_DIR").as_deref(),
                &std::env::temp_dir(),
                nix::unistd::Uid::current().as_raw(),
            ))?;
            SWEEP.call_once(|| sweep_stale_files(&dir, SystemTime::now()));
            dir
        }
    };

    let fail =
        |err: std::io::Error| io_failure("Failed to write the Claude system prompt file", &err);
    let mut file = tempfile::Builder::new()
        .prefix(SYSTEM_PROMPT_FILE_PREFIX)
        .suffix(".txt")
        .tempfile_in(&dir)
        .map_err(fail)?;
    file.write_all(system_prompt.as_bytes()).map_err(fail)?;
    file.flush().map_err(fail)?;
    Ok(file.into_temp_path())
}

/// Write the first chunk before returning. Tokio pipes only report
/// writability after a reactor turn, so on a multi-thread runtime this blocks
/// briefly (in place) for that turn. `block_in_place` panics on a
/// current-thread runtime, and with no runtime there is nothing to block on;
/// in both cases nothing is written here and the spawned task delivers
/// everything.
fn write_first_chunk(stdin: &mut ChildWriter, bytes: &[u8]) -> std::io::Result<usize> {
    let Ok(handle) = Handle::try_current() else {
        return Ok(0);
    };
    if handle.runtime_flavor() != RuntimeFlavor::MultiThread {
        return Ok(0);
    }
    let chunk = &bytes[..bytes.len().min(FIRST_CHUNK_BYTES)];
    let written = tokio::task::block_in_place(|| {
        handle.block_on(tokio::time::timeout(
            FIRST_CHUNK_TIMEOUT,
            stdin.write(chunk),
        ))
    });
    // A timeout means the pipe was not writable yet; the task retries.
    written.unwrap_or(Ok(0))
}

/// Deliver the task prompt on stdin, then close it. `claude --print` waits up
/// to 3 s for the first byte, after which it proceeds without a prompt, and
/// then reads until EOF.
///
/// A failed write is logged at `warn` with the adapter name, but is not
/// surfaced as an event. A failure after the first chunk can leave claude with
/// a truncated prompt and a run that still succeeds; only the log shows it.
fn write_prompt(stdin: Option<ChildWriter>, prompt: String) {
    let Some(mut stdin) = stdin else {
        return;
    };
    let bytes = prompt.into_bytes();
    let first = match write_first_chunk(&mut stdin, &bytes) {
        Ok(written) => written,
        Err(err) => {
            tracing::warn!(adapter = "claude", error = %err, "failed to write the prompt to stdin");
            return;
        }
    };
    if first == bytes.len() {
        // Dropping the pipe is what delivers EOF.
        return;
    }
    tokio::spawn(async move {
        if let Err(err) = stdin.write_all(&bytes[first..]).await {
            tracing::warn!(
                adapter = "claude",
                error = %err,
                written = first,
                total = bytes.len(),
                "failed to write the rest of the prompt to stdin"
            );
            return;
        }
        if let Err(err) = stdin.shutdown().await {
            tracing::debug!(adapter = "claude", error = %err, "failed to close stdin");
        }
    });
}

/// Longest provider marker the live diagnostic repeats.
const MAX_REASON_LEN: usize = 64;

/// A short lowercase identifier for the terminal diagnostic. Other values
/// use the fixed label `unrecognized`.
fn reason_marker(value: &str) -> &str {
    let identifier = !value.is_empty()
        && value.len() <= MAX_REASON_LEN
        && value
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'));
    if identifier { value } else { "unrecognized" }
}

/// Parse one Claude stdout line, plus the failure a terminal result reports.
///
/// A failed result stays a `Done` event for run evidence and usage. The first
/// failed result supplies the diagnostic raised after the child exits. That
/// diagnostic uses only allowlisted markers. Selected provider text is used
/// to classify the failure, and the kind travels on the event so the collector
/// can apply it to the failure the result itself raises. The collector cannot
/// tell that failure from another one of the same kind, so the stream settles
/// an independent failure's kind first (see `streaming_events_with_reports`).
/// Explicit evidence views and peer streams can still carry the result payload.
fn parse_claude_line(line: &str, clock: &dyn Clock) -> Option<(AgentEvent, Option<AdapterError>)> {
    let mut event = parse_stream_json_line(line, clock, true)?;
    if event.kind != AgentEventKind::Done {
        return Some((event, None));
    }

    let result = &event.data;
    let terminal_reason = result.get("terminal_reason").and_then(Value::as_str);
    let subtype = result.get("subtype").and_then(Value::as_str);
    if result.get("is_error").and_then(Value::as_bool) != Some(true)
        && !subtype.is_some_and(|subtype| subtype.starts_with("error_"))
        && terminal_reason != Some("max_turns")
    {
        return Some((event, None));
    }

    let mut message = "Claude reported a failed result".to_owned();
    for (name, value) in [("terminal_reason", terminal_reason), ("subtype", subtype)] {
        if let Some(value) = value.filter(|value| !value.trim().is_empty()) {
            message.push_str(&format!(" ({name}: {})", reason_marker(value)));
        }
    }

    let provider_text = [
        terminal_reason,
        subtype,
        result.get("result").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
    .chain(
        result
            .get("errors")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str),
    )
    .collect::<Vec<_>>()
    .join(": ");
    let kind = classify(&provider_text);
    // The collector ranks this above an earlier event's classification, which
    // is only a fallback for a bare exit code.
    event.error_kind = Some(kind);
    Some((event, Some(AdapterError::with_kind(message, kind, None))))
}

#[async_trait]
impl Adapter for ClaudeAdapter {
    fn kind(&self) -> &'static str {
        "claude"
    }

    async fn test(&self) -> AdapterTestResult {
        match probe_version(self.process_manager.as_ref(), "claude").await {
            Ok(version) => AdapterTestResult::ok(version),
            Err(message) => version_probe_failure(INSTALL_HINT, &message),
        }
    }

    fn execute(&self, params: ExecuteParams) -> Result<ExecuteHandle, AdapterError> {
        super::effort::selection("claude", &params.config)?;
        // Dropped (deleting the file) on any early return, including a failed
        // spawn.
        let system_prompt_file = effective_system_prompt(&params)
            .map(|prompt| write_system_prompt_file(prompt, self.system_prompt_directory.as_deref()))
            .transpose()?;
        let args = build_args(&params, system_prompt_file.as_deref())?;
        let mut io = spawn_child(
            &self.process_manager,
            "claude",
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

        write_prompt(io.stdin.take(), params.prompt);

        let pid = io.pid;
        let clock = Arc::clone(&self.clock);
        // Keep the first failed result's detail within a failed sequence.
        // A normal result starts a new sequence.
        let mut failed_result = false;
        let events = streaming_events_with_reports(
            io,
            move |line, report| {
                // Owning the file here ties its deletion to the event stream
                // being dropped; `the_system_prompt_file_is_removed_after_the_run`
                // and `..._when_the_run_is_dropped` depend on this capture.
                let _keep_alive = &system_prompt_file;
                let (event, failure) = parse_claude_line(line, clock.as_ref())?;
                match event.kind {
                    AgentEventKind::Error if !failed_result => {
                        // Only top-level Claude errors use this event kind.
                        *report = Some(reported_failure(&event, "Claude reported an error".into()));
                    }
                    AgentEventKind::Done => {
                        if !failed_result || failure.is_none() {
                            report.clone_from(&failure);
                        }
                        failed_result = failure.is_some();
                    }
                    _ => {}
                }
                Some((event, failure))
            },
            "Claude",
            params.cancel,
            Some(FrameLimit::new(MAX_STDOUT_FRAME_BYTES)),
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
    use crate::adapters::util::system_clock;
    use orch_core::RunUsage;
    use serde_json::json;

    #[test]
    fn failed_result_usage_supersedes_partial_assistant_usage() {
        let clock = system_clock();
        let first = json!({
            "type": "assistant",
            "message": {
                "id": "msg_synthetic",
                "role": "assistant",
                "content": [{"type": "text", "text": "Partial output"}],
                "model": "synthetic/assistant",
                "usage": {
                    "input_tokens": 13, "output_tokens": 3,
                    "cache_read_input_tokens": 8, "cache_creation_input_tokens": 2
                }
            }
        });
        let mut later = first.clone();
        later["message"]["usage"] = json!({
            "input_tokens": 19, "output_tokens": 7,
            "cache_read_input_tokens": 11, "cache_creation_input_tokens": 4
        });

        let mut interrupted = RunUsage::new(Some("synthetic/requested"), None);
        for (record, [input, output, cache_read, cache_write]) in [
            (&first, [13, 3, 8, 2]),
            (&later, [19, 7, 11, 4]),
            (&later, [19, 7, 11, 4]),
        ] {
            let (event, error) =
                parse_claude_line(&record.to_string(), clock.as_ref()).expect("assistant event");
            assert_eq!(event.kind, AgentEventKind::Output);
            assert!(error.is_none());
            interrupted.observe_event("claude", &event);
            assert_eq!(
                interrupted,
                RunUsage {
                    tokens_input: Some(input),
                    tokens_output: Some(output),
                    tokens_cache_read: Some(cache_read),
                    tokens_cache_write: Some(cache_write),
                    model: Some("synthetic/assistant".into()),
                    ..RunUsage::default()
                }
            );
        }

        let result = json!({
            "type": "result",
            "is_error": true,
            "subtype": "error_during_execution",
            "errors": ["429 Too Many Requests"],
            "model": "synthetic/terminal",
            "usage": {
                "input_tokens": 31, "output_tokens": 17,
                "cache_read_input_tokens": 23, "cache_creation_input_tokens": 0
            },
            "stats": {"usage": {
                "input_tokens": 97, "output_tokens": 59,
                "cache_read_input_tokens": 53, "cache_creation_input_tokens": 47
            }}
        });
        let (event, error) =
            parse_claude_line(&result.to_string(), clock.as_ref()).expect("failed result event");
        assert_eq!(event.kind, AgentEventKind::Done);
        assert_eq!(event.error_kind, Some(AdapterErrorKind::RateLimit));
        assert_eq!(
            error.expect("failed result error").kind,
            AdapterErrorKind::RateLimit
        );

        let mut failed = interrupted.clone();
        failed.observe_event("claude", &event);
        assert_eq!(
            failed,
            RunUsage {
                tokens_input: Some(31),
                tokens_output: Some(17),
                tokens_cache_read: Some(23),
                tokens_cache_write: Some(0),
                model: Some("synthetic/terminal".into()),
                ..RunUsage::default()
            }
        );
        assert_eq!(event.data, result);
    }

    #[test]
    fn default_prompt_directory_and_once_sweep_preserve_production_behavior() {
        const CHILD_ROOT: &str = "ORCH_CLAUDE_DIRECTORY_TEST_ROOT";
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let root = PathBuf::from(root);
            let expected = if std::env::var_os("XDG_RUNTIME_DIR").is_some() {
                root.join("runtime/orch")
            } else {
                root.join(format!("tmp/orch-{}", nix::unistd::Uid::current()))
            };
            ensure_private_dir(&expected).unwrap();
            let old = touch(
                &expected,
                "orch-claude-system-prompt-old.txt",
                STALE_AFTER + Duration::from_secs(60),
            );
            let fresh = touch(
                &expected,
                "orch-claude-system-prompt-fresh.txt",
                Duration::ZERO,
            );
            let unrelated = touch(
                &expected,
                "unrelated.txt",
                STALE_AFTER + Duration::from_secs(60),
            );
            // A private harness directory must not consume the default sweep.
            let supplied = root.join("supplied");
            let private = write_system_prompt_file("private", Some(&supplied)).unwrap();
            assert_eq!(private.parent(), Some(supplied.as_path()));
            let first = write_system_prompt_file("production prompt", None).unwrap();
            assert_eq!(first.parent(), Some(expected.as_path()));
            assert_eq!(
                std::fs::read_to_string(&first).unwrap(),
                "production prompt"
            );
            let name = first.file_name().unwrap().to_str().unwrap();
            assert!(name.starts_with(SYSTEM_PROMPT_FILE_PREFIX) && name.ends_with(".txt"));
            assert_eq!(
                std::fs::metadata(&first).unwrap().permissions().mode() & 0o7777,
                0o600
            );
            assert!(!old.exists());
            assert!(fresh.exists() && unrelated.exists());
            let later = touch(
                &expected,
                "orch-claude-system-prompt-later.txt",
                STALE_AFTER + Duration::from_secs(60),
            );
            let second = write_system_prompt_file("second", None).unwrap();
            assert_eq!(second.parent(), Some(expected.as_path()));
            assert_ne!(first.to_path_buf(), second.to_path_buf());
            assert!(later.exists(), "default sweep runs only once per process");
            let path = first.to_path_buf();
            drop(first);
            assert!(!path.exists(), "the prompt guard still removes its file");
            return;
        }
        for xdg in [true, false] {
            let root = tempfile::tempdir().unwrap();
            for dir in ["home", "tmp", "runtime"] {
                std::fs::create_dir(root.path().join(dir)).unwrap();
            }
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command.env_clear()
                .args(["--exact", "adapters::claude::tests::default_prompt_directory_and_once_sweep_preserve_production_behavior", "--nocapture"])
                .env(CHILD_ROOT, root.path())
                .env("HOME", root.path().join("home"))
                .env("TMPDIR", root.path().join("tmp"));
            if xdg {
                command.env("XDG_RUNTIME_DIR", root.path().join("runtime"));
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "XDG={xdg}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn supplied_prompt_directory_is_private_and_is_not_swept() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("prompts");
        ensure_private_dir(&dir).unwrap();
        let old = touch(
            &dir,
            "orch-claude-system-prompt-old.txt",
            STALE_AFTER + Duration::from_secs(60),
        );
        let prompt = write_system_prompt_file("private prompt", Some(&dir)).unwrap();
        assert_eq!(prompt.parent(), Some(dir.as_path()));
        assert!(old.exists());
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o7777,
            0o700
        );
        let loose = root.path().join("loose");
        std::fs::create_dir(&loose).unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        let file = root.path().join("file");
        std::fs::write(&file, "untouched").unwrap();
        for invalid in [&loose, &link, &file] {
            assert!(write_system_prompt_file("refuse", Some(invalid)).is_err());
        }
        assert_eq!(std::fs::read_to_string(file).unwrap(), "untouched");
        assert_eq!(
            std::fs::metadata(loose).unwrap().permissions().mode() & 0o7777,
            0o755
        );
    }

    fn touch(dir: &Path, name: &str, age: Duration) -> PathBuf {
        let path = dir.join(name);
        let file = std::fs::File::create(&path).expect("create");
        file.set_modified(SystemTime::now() - age)
            .expect("set mtime");
        path
    }

    #[test]
    fn the_sweep_removes_only_old_prompt_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let old = touch(
            dir.path(),
            "orch-claude-system-prompt-old.txt",
            STALE_AFTER + Duration::from_secs(60),
        );
        let fresh = touch(
            dir.path(),
            "orch-claude-system-prompt-fresh.txt",
            Duration::from_secs(60),
        );
        let unrelated = touch(
            dir.path(),
            "unrelated.txt",
            STALE_AFTER + Duration::from_secs(60),
        );

        sweep_stale_files(dir.path(), SystemTime::now());

        assert!(!old.exists(), "the stale prompt file should be removed");
        assert!(fresh.exists(), "a fresh file may belong to a live run");
        assert!(unrelated.exists(), "only our own files are swept");
    }

    #[test]
    fn the_private_dir_is_created_with_mode_0700() {
        let parent = tempfile::tempdir().expect("tempdir");
        let dir = parent.path().join("orch");
        ensure_private_dir(&dir).expect("create");
        ensure_private_dir(&dir).expect("accept it again");
        let mode = std::fs::metadata(&dir).expect("meta").permissions().mode();
        assert_eq!(mode & 0o7777, 0o700);
    }

    #[test]
    fn a_loose_or_symlinked_private_dir_is_refused() {
        let parent = tempfile::tempdir().expect("tempdir");

        let loose = parent.path().join("loose");
        std::fs::create_dir(&loose).expect("mkdir");
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        assert!(ensure_private_dir(&loose).is_err());

        let target = parent.path().join("target");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&target)
            .expect("mkdir");
        let link = parent.path().join("link");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");
        assert!(ensure_private_dir(&link).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_first_chunk_is_written_before_returning() {
        let mut child = tokio::process::Command::new("sleep")
            .arg("5")
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn");
        let mut stdin: ChildWriter = Box::new(child.stdin.take().expect("stdin"));
        let bytes = vec![b'x'; 200 * 1024];
        let written = write_first_chunk(&mut stdin, &bytes).expect("write");
        assert_eq!(written, FIRST_CHUNK_BYTES);
    }

    #[test]
    fn a_missing_xdg_dir_falls_back_to_the_temp_dir() {
        let temp = tempfile::tempdir().expect("tempdir");
        let candidates = private_dir_candidates(
            Some(OsStr::new("/nonexistent-orch-test/run/user/1")),
            temp.path(),
            4242,
        );
        assert_eq!(candidates.len(), 2);
        let dir = resolve_private_dir(&candidates).expect("fallback");
        assert_eq!(dir, temp.path().join("orch-4242"));
    }

    #[test]
    fn it_errors_only_when_every_candidate_fails() {
        let candidates = [
            PathBuf::from("/nonexistent-orch-test/a/orch"),
            PathBuf::from("/nonexistent-orch-test/b/orch"),
        ];
        let err = resolve_private_dir(&candidates).expect_err("both fail");
        assert_eq!(err.kind, AdapterErrorKind::SpawnFailed);
    }

    #[test]
    fn a_relative_xdg_dir_is_ignored() {
        let candidates = private_dir_candidates(Some(OsStr::new("run/user")), Path::new("/tmp"), 7);
        assert_eq!(candidates, [PathBuf::from("/tmp/orch-7")]);
        let candidates = private_dir_candidates(Some(OsStr::new("")), Path::new("/tmp"), 7);
        assert_eq!(candidates, [PathBuf::from("/tmp/orch-7")]);
        let candidates =
            private_dir_candidates(Some(OsStr::new("/run/user/7")), Path::new("/tmp"), 7);
        assert_eq!(candidates[0], PathBuf::from("/run/user/7/orch"));
    }

    #[test]
    fn a_dir_created_under_a_restrictive_umask_is_repaired() {
        let parent = tempfile::tempdir().expect("tempdir");
        let dir = parent.path().join("orch");
        ensure_private_dir_created_with(&dir, 0o600).expect("repaired");
        let mode = std::fs::metadata(&dir).expect("meta").permissions().mode();
        assert_eq!(mode & 0o7777, 0o700);
    }

    #[test]
    fn a_pre_existing_dir_is_never_repaired() {
        let parent = tempfile::tempdir().expect("tempdir");
        let dir = parent.path().join("orch");
        std::fs::create_dir(&dir).expect("mkdir");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        assert!(ensure_private_dir_created_with(&dir, 0o700).is_err());
        let mode = std::fs::metadata(&dir).expect("meta").permissions().mode();
        assert_eq!(mode & 0o7777, 0o600, "its mode must be left alone");
    }

    #[test]
    fn no_runtime_means_no_synchronous_write() {
        // `tokio::process` needs a runtime to build the pipe, so use one only
        // for setup and call the function from outside it.
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let mut stdin: ChildWriter = rt.block_on(async {
            let mut child = tokio::process::Command::new("sleep")
                .arg("5")
                .stdin(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .expect("spawn");
            Box::new(child.stdin.take().expect("stdin")) as ChildWriter
        });
        assert_eq!(write_first_chunk(&mut stdin, b"hello").expect("ok"), 0);
    }
}
