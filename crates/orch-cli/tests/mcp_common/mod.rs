//! A hand-rolled, black-box MCP client for `orch mcp`.
//!
//! It speaks newline-delimited JSON-RPC 2.0 over the child's stdio with
//! `serde_json` and `std::process` only, deliberately *not* the `rmcp` crate the
//! server is built on: a test that shares the server's protocol library would
//! agree with its bugs. Every read has a deadline, so a hung server fails the
//! test instead of blocking CI.

#![allow(dead_code, reason = "each `mcp_*` test crate uses a different subset")]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

// The one shared test-daemon helper (`tests/common/daemon.rs`), compiled into
// this test crate. Every initialised project below owns an explicit daemon on
// an isolated short socket; see that file for the socket-path scheme.
#[path = "../common/daemon.rs"]
pub mod daemon;
use daemon::TestDaemon;

#[path = "../common/hang.rs"]
mod hang;

/// Deadline for every single read from, and wait on, the server.
pub const TIMEOUT: Duration = hang::HANG_LIMIT;

/// How long a finished process's pipes may stay open before a descendant
/// counts as leaked. A measurement, not a hang guard.
pub const LEAK_LIMIT: Duration = Duration::from_secs(5);

/// A separate, explicit budget for gathering fixture evidence once a response
/// read has already failed. It never extends [`TIMEOUT`]: the read has failed
/// by then, and when this budget runs out the original failure is reported
/// without the evidence.
pub const EVIDENCE_BUDGET: Duration = Duration::from_secs(1);

/// The most bytes of collected evidence text a failure message carries.
pub const EVIDENCE_MAX_BYTES: usize = 2048;

/// How long a whole `orch mcp` process may take to exit after EOF or a signal.
/// Distinct from [`TIMEOUT`]: shutdown drains the SDK (design D16, D21 bound).
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// The MCP revision the harness announces in `initialize`.
pub const PROTOCOL_VERSION: &str = "2025-11-25";

/// The previous revision, which the server must keep accepting (design D21).
pub const LEGACY_PROTOCOL_VERSION: &str = "2025-06-18";

/// Deadline for a one-shot CLI invocation the fixtures make (`orch init`,
/// `orch --json task add`, `mkfifo`, ...). Generous: they share the machine
/// with every other test thread, but finite, so a CLI regression fails a test
/// instead of hanging CI.
pub const CLI_TIMEOUT: Duration = Duration::from_secs(60);

// ── bounded blocking operations ───────────────────────────────────────────
//
// Nothing a fixture does may block without a deadline: a child that stops
// reading its stdin, a CLI that never returns, a peer thread that panicked
// before a rendezvous. Each helper below turns "waits forever" into a panic
// that says what it was waiting for.

/// SIGKILL the whole process group led by `leader`. Used only on failure or
/// timeout paths, before the leader is reaped, so the pgid cannot have been
/// recycled; children are spawned with their own group (`process_group(0)`).
#[cfg(unix)]
fn kill_group(leader: u32) {
    if let Ok(pid) = i32::try_from(leader) {
        let _ = nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
}

/// Put the child in a process group of its own, so a timeout can kill it and
/// every descendant it started.
#[cfg(unix)]
pub fn own_process_group(command: &mut Command) -> &mut Command {
    use std::os::unix::process::CommandExt;
    command.process_group(0)
}

/// Kill `child` and its whole process group, then reap it.
pub fn kill_and_reap(child: &mut Child) {
    #[cfg(unix)]
    kill_group(child.id());
    let _ = child.kill();
    let _ = child.wait();
}

/// A background thread whose completion can be awaited with a deadline.
pub struct Worker {
    handle: JoinHandle<()>,
    done: Receiver<()>,
}

impl Worker {
    pub fn spawn(work: impl FnOnce() + Send + 'static) -> Self {
        let (finished, done) = mpsc::channel();
        let handle = thread::spawn(move || {
            work();
            let _ = finished.send(());
        });
        Self { handle, done }
    }

    /// Whether the thread finished within `limit`. A thread that did not is
    /// left detached rather than joined, because joining is what blocks.
    pub fn finish_within(self, limit: Duration) -> bool {
        match self.done.recv_timeout(limit) {
            Err(RecvTimeoutError::Timeout) => false,
            // Finished, or died by panicking; either way it is over.
            Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                let _ = self.handle.join();
                true
            }
        }
    }
}

/// A thread that returns a value, joined with a deadline. A panic in the
/// thread is re-raised in the joiner, like `JoinHandle::join().unwrap()`.
pub struct Bounded<T> {
    result: Receiver<thread::Result<T>>,
    what: String,
}

/// Run `work` on a thread; [`Bounded::join`] collects it within a limit.
pub fn spawn_bounded<T: Send + 'static>(
    what: &str,
    work: impl FnOnce() -> T + Send + 'static,
) -> Bounded<T> {
    let (sender, result) = mpsc::channel();
    thread::spawn(move || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
        let _ = sender.send(outcome);
    });
    Bounded {
        result,
        what: what.to_owned(),
    }
}

impl<T> Bounded<T> {
    pub fn join(self, limit: Duration) -> T {
        match self.result.recv_timeout(limit) {
            Ok(Ok(value)) => value,
            Ok(Err(payload)) => std::panic::resume_unwind(payload),
            Err(_) => panic!("{} did not finish within {limit:?}", self.what),
        }
    }
}

/// A rendezvous of `parties` threads that a failing participant can cancel, so
/// its peers fail fast instead of waiting forever (`std::sync::Barrier` cannot
/// be cancelled). Every wait also has a deadline.
pub struct Rendezvous {
    parties: usize,
    state: Mutex<(usize, bool)>,
    changed: Condvar,
}

impl Rendezvous {
    pub fn new(parties: usize) -> Arc<Self> {
        Arc::new(Self {
            parties,
            state: Mutex::new((0, false)),
            changed: Condvar::new(),
        })
    }

    /// A guard to hold for the participant's whole life: if it unwinds before
    /// (or without) arriving, the rendezvous is cancelled for everyone.
    pub fn participant(self: &Arc<Self>) -> Participant {
        Participant {
            rendezvous: Arc::clone(self),
        }
    }

    /// Arrive and wait for every party. `Err` when cancelled or timed out.
    pub fn arrive(&self, limit: Duration) -> Result<(), &'static str> {
        let mut state = self.state.lock().expect("rendezvous lock");
        state.0 += 1;
        self.changed.notify_all();
        let deadline = Instant::now() + limit;
        while state.0 < self.parties {
            if state.1 {
                return Err("the rendezvous was cancelled by a failed peer");
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err("the rendezvous timed out waiting for a peer");
            }
            state = self
                .changed
                .wait_timeout(state, remaining)
                .expect("rendezvous wait")
                .0;
        }
        Ok(())
    }

    fn cancel(&self) {
        self.state.lock().expect("rendezvous lock").1 = true;
        self.changed.notify_all();
    }
}

/// See [`Rendezvous::participant`].
pub struct Participant {
    rendezvous: Arc<Rendezvous>,
}

impl Drop for Participant {
    fn drop(&mut self) {
        if thread::panicking() {
            self.rendezvous.cancel();
        }
    }
}

/// Run `command` to completion within `limit` and capture its output, like
/// `Command::output` but bounded: the child leads its own process group and,
/// on a timeout, that whole group is killed and reaped before this panics.
pub fn output_within(command: &mut Command, limit: Duration) -> Output {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    own_process_group(command);
    let described = format!("{command:?}");
    let mut child = command.spawn().expect("spawn a fixture command");
    let collect = |mut pipe: Box<dyn Read + Send>| {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&bytes);
        let worker = Worker::spawn(move || {
            let mut chunk = [0_u8; 4096];
            while let Ok(read) = pipe.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                sink.lock()
                    .expect("capture lock")
                    .extend_from_slice(&chunk[..read]);
            }
        });
        (bytes, worker)
    };
    let (stdout, stdout_worker) = collect(Box::new(child.stdout.take().expect("piped stdout")));
    let (stderr, stderr_worker) = collect(Box::new(child.stderr.take().expect("piped stderr")));

    let deadline = Instant::now() + limit;
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll a fixture command") {
            break status;
        }
        if Instant::now() >= deadline {
            kill_and_reap(&mut child);
            panic!("{described} did not finish within {limit:?}; its process group was killed");
        }
        thread::sleep(Duration::from_millis(5));
    };
    // The pipes close with the command; if a descendant still holds them, it
    // outlived its parent: kill the group (it still has members) and fail.
    let drained = stdout_worker.finish_within(LEAK_LIMIT) & stderr_worker.finish_within(LEAK_LIMIT);
    if !drained {
        #[cfg(unix)]
        kill_group(child.id());
        panic!("{described} exited but left a descendant holding its output pipes");
    }
    let take = |bytes: Arc<Mutex<Vec<u8>>>| std::mem::take(&mut *bytes.lock().expect("capture"));
    Output {
        status,
        stdout: take(stdout),
        stderr: take(stderr),
    }
}

/// [`output_within`] with the fixtures' standard [`CLI_TIMEOUT`].
pub fn output_of(command: &mut Command) -> Output {
    output_within(command, CLI_TIMEOUT)
}

/// Tool names the default mode must list, sorted, no more and no fewer
/// (design-v2 §9, "Exact EXPECTED list for mcp_stdio.rs"). This is an
/// independent oracle: it is never generated from production registration.
pub const EXPECTED: &[&str] = &[
    "agent_add",
    "agent_autonomous",
    "agent_disable",
    "agent_enable",
    "agent_list",
    "agent_patch",
    "agent_show",
    "agent_update",
    "config_get",
    "config_patch",
    "config_set",
    "config_update",
    "context_get",
    "context_list",
    "context_set",
    "doctor",
    "goal_add",
    "goal_list",
    "goal_show",
    "goal_status",
    "goal_update",
    "logs",
    "msg_broadcast",
    "msg_inbox",
    "msg_list",
    "msg_send",
    "remote_list",
    "remote_status",
    "status",
    "task_add",
    "task_approve",
    "task_assign",
    "task_list",
    "task_patch",
    "task_reject",
    "task_retry",
    "task_show",
    "task_update",
    "team_add_task",
    "team_create",
    "team_join",
    "team_leave",
    "team_list",
    "team_set_lead",
    "team_show",
];

/// The five tools only `--allow-destructive` adds.
pub const DESTRUCTIVE: &[&str] = &[
    "agent_remove",
    "context_delete",
    "goal_delete",
    "task_cancel",
    "team_disband",
];

/// What `--read-only` lists.
pub const READ_ONLY: &[&str] = &[
    "agent_list",
    "agent_show",
    "config_get",
    "context_get",
    "context_list",
    "doctor",
    "goal_list",
    "goal_show",
    "logs",
    "msg_inbox",
    "msg_list",
    "remote_list",
    "remote_status",
    "status",
    "task_list",
    "task_show",
    "team_list",
    "team_show",
];

/// A directory with no `.orchestry` anywhere above it, which is what makes the
/// exit-3 assertion mean anything — the project-root lookup walks up.
pub fn empty_project() -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix("orch-mcp-")
        .tempdir()
        .expect("tempdir");
    assert!(
        !dir.path()
            .ancestors()
            .any(|ancestor| ancestor.join(".orchestry").is_dir()),
        "the tmpdir has an .orchestry ancestor; point TMPDIR outside any ORCH project"
    );
    dir
}

/// An initialised project and the explicit test daemon that owns it. `path()`
/// is the project root, as for a `TempDir`.
pub struct ProjectDir {
    // Declared first: the daemon is stopped (and the process table checked)
    // before the directory it serves is removed.
    daemon: Option<TestDaemon>,
    dir: daemon::switch_fixture::ProjectDir,
}

impl ProjectDir {
    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn daemon(&self) -> &TestDaemon {
        self.daemon
            .as_ref()
            .expect("this project's daemon is not started")
    }

    /// Start the project's test daemon (for a project made by
    /// [`initialized_project_unowned`]). Call it once the fixture's seeding is
    /// done, so the daemon never races state the fixture writes by hand.
    pub fn start_daemon(&mut self) {
        self.start_daemon_with_env(&[]);
    }

    /// [`start_daemon`](Self::start_daemon) with extra daemon environment (for
    /// example a `PATH` that puts fake adapters first): agents and doctor
    /// probes are spawned by the daemon, so their environment is the daemon's.
    pub fn start_daemon_with_env(&mut self, extra: &[(&str, &Path)]) {
        assert!(self.daemon.is_none(), "daemon already started");
        let daemon =
            TestDaemon::start_with_env(self.dir.path(), &self.dir.path().join(".test-home"), extra);
        daemon::register_project(self.dir.path(), &daemon);
        self.daemon = Some(daemon);
    }

    /// Stop the project's test daemon cleanly (process-table checked), so a
    /// fixture can write owner-managed state by hand and start a fresh one.
    pub fn stop_daemon(&mut self) {
        self.daemon
            .take()
            .expect("this project's daemon is not started")
            .shutdown();
        daemon::unregister_project(self.dir.path());
    }
}

impl Drop for ProjectDir {
    fn drop(&mut self) {
        daemon::unregister_project(self.dir.path());
    }
}

/// `orch init` in a fresh directory, then an explicit test daemon, so the
/// initialized-project cases have something to run against.
pub fn initialized_project() -> ProjectDir {
    initialized_project_named("p")
}

/// [`initialized_project`] with a chosen project name, to tell two apart.
pub fn initialized_project_named(name: &str) -> ProjectDir {
    let mut project = initialized_project_unowned(name);
    project.start_daemon();
    project
}

/// An initialised project with **no daemon yet**: for fixtures that write
/// owner-managed state by hand (a cached peer snapshot) and must do so before
/// the daemon exists, because a running daemon's peer runtime rewrites it.
pub fn initialized_project_unowned(name: &str) -> ProjectDir {
    let dir = daemon::switch_fixture::ProjectDir::in_scratch(empty_project());
    let output =
        output_of(orch_command(dir.path()).args(["init", "--name", name, "--adapter", "shell"]));
    assert!(
        output.status.success(),
        "`orch init` failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    ProjectDir { daemon: None, dir }
}

/// A project imported from invented 1.0 files, with no daemon yet: the way to
/// seed what no operation of 1.1 makes, such as a finished run or a task that
/// waits for a retry. `seed` writes below the project's `.orchestry`.
pub fn imported_project_unowned(seed: impl FnOnce(&Path)) -> ProjectDir {
    daemon::switch_fixture::require_hosted_ci();
    let dir = daemon::switch_fixture::ProjectDir::in_scratch(empty_project());
    let root = dir.path();
    daemon::native::private_dir(&root.join(".test-home"));
    let state = root.join(".orchestry");
    daemon::native::private_dir(&state);
    std::fs::write(state.join("config.yml"), "project: {name: p}\n")
        .expect("write the invented 1.0 config");
    seed(&state);
    let output = output_of(
        orch_command(root)
            .env("TMPDIR", root.parent().expect("a scratch directory"))
            .stdin(Stdio::null())
            .args(["--json", "import", "--from"])
            .arg(root),
    );
    assert!(output.status.success(), "`orch import` failed: {output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).expect("the import report");
    assert_eq!(report["detail"], "import complete", "{report}");
    ProjectDir { daemon: None, dir }
}

/// The `orch` binary, isolated from the developer's machine: a private `HOME`,
/// a private global config (set per child, never in this process) and a `PATH`
/// with no agent CLIs on it (so nothing real is ever exec'd).
pub fn orch_command(cwd: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .current_dir(cwd)
        .env("HOME", cwd.join(".test-home"))
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            cwd.join(".test-home").join("global.yml"),
        )
        .env("NO_COLOR", "1")
        .env("PATH", "/usr/bin:/bin")
        .env_remove("ORCHESTRY_DEBUG")
        .env_remove("ORCH_AGENT_ID");
    daemon::switch_fixture::apply_paths(&mut command, cwd);
    daemon::apply_for(cwd, &mut command);
    command
}

/// How the server process ended, and everything it wrote on the way.
#[derive(Debug)]
pub struct Exit {
    pub status: ExitStatus,
    /// Every stdout line the server wrote, in order, whether or not a request
    /// was waiting for it.
    pub stdout_lines: Vec<String>,
    pub stderr: String,
}

/// What a failed read asks a fixture to collect as evidence. It runs on a
/// thread of its own and must not borrow from the test.
pub type Evidence = Box<dyn FnOnce() -> String + Send + 'static>;

/// How far the stdin writer had got when it was sampled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriterObservation {
    /// Frames handed to the writer thread.
    pub queued: usize,
    /// Frames it had written and flushed, as far as it had counted them.
    pub flushed: usize,
}

/// The stdin writer's flush count, for a thread that cannot borrow the server.
#[derive(Clone)]
pub struct WriterProgress(Arc<AtomicUsize>);

impl WriterProgress {
    pub fn flushed(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

/// Run `collect` on a thread of its own and wait for it at most `budget`.
///
/// What comes back is the collector's text (control characters replaced and
/// cut to [`EVIDENCE_MAX_BYTES`]), or a fixed statement that nothing could be
/// collected: the collector overran the budget, panicked, or could not start.
/// A collector that overruns is abandoned, never joined, because joining is
/// what would block on a stalled read.
pub fn collect_evidence(
    budget: Duration,
    collect: impl FnOnce() -> String + Send + 'static,
) -> String {
    let (done, collected) = mpsc::channel();
    let started = thread::Builder::new()
        .name("mcp-failure-evidence".to_owned())
        .spawn(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(collect));
            let _ = done.send(outcome);
        });
    if started.is_err() {
        return "unavailable: the evidence collector could not start".to_owned();
    }
    match collected.recv_timeout(budget) {
        Ok(Ok(text)) => bounded_text(&text, EVIDENCE_MAX_BYTES),
        Ok(Err(_)) => "unavailable: the evidence collector panicked".to_owned(),
        Err(RecvTimeoutError::Timeout) => {
            format!("unavailable: not collected within {budget:?}")
        }
        Err(RecvTimeoutError::Disconnected) => {
            "unavailable: the evidence collector ended without a result".to_owned()
        }
    }
}

/// `text` with control characters replaced by `?`. The byte limit includes
/// the truncation marker, and the retained prefix ends at a UTF-8 boundary.
fn bounded_text(text: &str, max: usize) -> String {
    const MARKER: &str = "...";
    let mut out = String::new();
    for ch in text.chars() {
        let ch = if ch.is_control() { '?' } else { ch };
        if out.len() + ch.len_utf8() > max {
            if max >= MARKER.len() {
                while out.len() > max - MARKER.len() {
                    out.pop();
                }
                out.push_str(MARKER);
            }
            break;
        }
        out.push(ch);
    }
    out
}

/// The end of a log file, read without reading the rest of it.
#[derive(Debug)]
pub struct LogTail {
    /// Whole lines only: a line the window cut through is dropped.
    pub bytes: Vec<u8>,
    /// The file's length when it was opened.
    pub file_len: u64,
}

/// Read at most `max_bytes` from the end of the file at `path`, plus one byte
/// of context to tell whether the window starts on a line boundary. The read
/// does not grow with the file.
pub fn read_tail(path: &Path, max_bytes: usize) -> std::io::Result<LogTail> {
    use std::io::{Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    let window_start = file_len.saturating_sub(max_bytes as u64);
    // One byte earlier, so a window that starts exactly after a newline keeps
    // its first line.
    let read_from = window_start.saturating_sub(1);
    file.seek(SeekFrom::Start(read_from))?;
    let mut bytes = Vec::new();
    // Never more than the length seen when the file was opened, so a log that
    // keeps growing cannot grow the read.
    file.take(file_len - read_from).read_to_end(&mut bytes)?;
    if read_from < window_start {
        // `bytes[0]` precedes the window.
        match bytes.iter().position(|byte| *byte == b'\n') {
            Some(newline) => {
                bytes.drain(..=newline);
            }
            None => bytes.clear(),
        }
    }
    Ok(LogTail { bytes, file_len })
}

/// A running `orch mcp` and the channels reading its output.
pub struct McpServer {
    child: Child,
    /// Lines for the writer thread; `None` once stdin is closed. Writes never
    /// run on the test thread, so a server that stops reading cannot block it.
    stdin: Option<Sender<Vec<u8>>>,
    /// Why the writer thread gave up, if it did (a broken pipe: the server is gone).
    write_failure: Arc<Mutex<Option<String>>>,
    /// Frames handed to the writer thread (counted on the test thread).
    queued_writes: usize,
    /// Frames the writer thread has finished writing and flushing.
    flushed_writes: Arc<AtomicUsize>,
    frames: Receiver<String>,
    stderr: Arc<Mutex<String>>,
    /// The two output readers and the stdin writer.
    threads: Vec<Worker>,
    seen: Vec<String>,
    /// Responses that arrived while another id was being waited for.
    pending: HashMap<u64, Value>,
    next_id: u64,
}

impl McpServer {
    /// Spawn `orch mcp` with `cwd` as the working directory.
    pub fn spawn(cwd: &Path) -> Self {
        Self::spawn_with_args(cwd, &[])
    }

    pub fn spawn_with_args(cwd: &Path, extra_args: &[&str]) -> Self {
        Self::spawn_with(cwd, extra_args, &[])
    }

    /// Spawn with extra environment for the child only. `None` removes a
    /// variable; `PATH` may be overridden to put fake adapters first.
    pub fn spawn_with(cwd: &Path, extra_args: &[&str], envs: &[(&str, Option<&str>)]) -> Self {
        let mut command = orch_command(cwd);
        command.arg("mcp").args(extra_args);
        for (key, value) in envs {
            match value {
                Some(value) => command.env(key, value),
                None => command.env_remove(key),
            };
        }
        Self::spawn_command(command)
    }

    /// Spawn `command` as the server: piped stdio, and its own process group,
    /// so a failed test can kill it and everything it started (a probe, an
    /// adapter) in one go. A test of the harness itself passes a stand-in
    /// child (`cat`, `sh -c ...`) here instead of `orch mcp`.
    pub fn spawn_command(mut command: Command) -> Self {
        #[cfg(unix)]
        own_process_group(&mut command);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn `orch mcp`");

        let mut stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut stderr_pipe = child.stderr.take().expect("piped stderr");

        // Reads happen on threads so the test thread can put a deadline on them.
        let (sender, frames) = mpsc::channel();
        let stdout_reader = Worker::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        let stderr = Arc::new(Mutex::new(String::new()));
        let sink = Arc::clone(&stderr);
        let stderr_reader = Worker::spawn(move || {
            let mut chunk = [0_u8; 4096];
            while let Ok(read) = stderr_pipe.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                sink.lock()
                    .expect("stderr lock")
                    .push_str(&String::from_utf8_lossy(&chunk[..read]));
            }
        });

        // Writes happen on a thread too: a full pipe blocks the writer, never
        // the test, and a dead server surfaces as a recorded failure.
        let (lines, queued) = mpsc::channel::<Vec<u8>>();
        let write_failure = Arc::new(Mutex::new(None));
        let failure = Arc::clone(&write_failure);
        let flushed_writes = Arc::new(AtomicUsize::new(0));
        let flushed = Arc::clone(&flushed_writes);
        let writer = Worker::spawn(move || {
            while let Ok(bytes) = queued.recv() {
                if let Err(err) = stdin.write_all(&bytes).and_then(|()| stdin.flush()) {
                    *failure.lock().expect("write failure lock") = Some(err.to_string());
                    break;
                }
                flushed.fetch_add(1, Ordering::Relaxed);
            }
            // Dropping `stdin` here is the EOF the server sees.
        });

        Self {
            child,
            stdin: Some(lines),
            write_failure,
            queued_writes: 0,
            flushed_writes,
            frames,
            stderr,
            threads: vec![stdout_reader, stderr_reader, writer],
            seen: Vec::new(),
            pending: HashMap::new(),
            next_id: 1,
        }
    }

    /// What the server has written to stderr so far.
    pub fn stderr(&self) -> String {
        self.stderr.lock().expect("stderr lock").clone()
    }

    /// Write one JSON-RPC message as a single line.
    pub fn send(&mut self, message: &Value) {
        let mut line = serde_json::to_string(message).expect("serialise request");
        line.push('\n');
        self.write_bytes(line.into_bytes());
    }

    /// Queue bytes for the writer thread; panics if an earlier write failed.
    fn write_bytes(&mut self, bytes: Vec<u8>) {
        let failure = self
            .write_failure
            .lock()
            .expect("write failure lock")
            .clone();
        let queued = self.stdin.as_ref().expect("stdin already closed");
        if failure.is_some() || queued.send(bytes).is_err() {
            panic!(
                "could not write to the server ({}); it has probably exited. stderr: {}",
                failure.unwrap_or_else(|| "the writer stopped".to_owned()),
                self.stderr()
            );
        }
        self.queued_writes += 1;
    }

    /// Send a request and return its whole response object (`result` or
    /// `error`), skipping any notification the server interleaves.
    pub fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.send_request(method, params);
        self.read_response(id)
    }

    /// Send a request without waiting; returns its id for [`Self::read_response`].
    pub fn send_request(&mut self, method: &str, params: Value) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        id
    }

    /// Send a request whose `params` carry no `arguments` key at all.
    pub fn send_bare_call(&mut self, name: &str) -> u64 {
        self.send_request("tools/call", json!({"name": name}))
    }

    /// `tools/call`, returning the whole response object.
    pub fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        self.request("tools/call", json!({"name": name, "arguments": arguments}))
    }

    /// The server's own pid, for signalling and leftover checks.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Send a signal to the server process.
    #[cfg(unix)]
    pub fn signal(&self, signal: nix::sys::signal::Signal) {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.pid()).expect("pid fits i32"));
        nix::sys::signal::kill(pid, signal).expect("signal the server");
    }

    /// Send a request and return its `result`, failing if it carried an `error`.
    pub fn expect_result(&mut self, method: &str, params: Value) -> Value {
        let response = self.request(method, params);
        match response.get("result") {
            Some(result) => result.clone(),
            None => panic!("`{method}` returned no result: {response}"),
        }
    }

    /// Write `line` plus a newline verbatim (for malformed-input cases).
    pub fn send_raw_line(&mut self, line: &str) {
        self.write_bytes(format!("{line}\n").into_bytes());
    }

    pub fn notify(&mut self, method: &str, params: Value) {
        self.send(&json!({"jsonrpc": "2.0", "method": method, "params": params}));
    }

    /// The handshake: `initialize`, then `notifications/initialized`. Returns
    /// the `initialize` result.
    pub fn initialize(&mut self) -> Value {
        self.initialize_with(PROTOCOL_VERSION)
    }

    /// The handshake announcing `protocol_version`.
    pub fn initialize_with(&mut self, protocol_version: &str) -> Value {
        let result = self.expect_result(
            "initialize",
            json!({
                "protocolVersion": protocol_version,
                "capabilities": {},
                "clientInfo": {"name": "orch-mcp-test-harness", "version": "0.0.0"},
            }),
        );
        self.notify("notifications/initialized", json!({}));
        result
    }

    /// Read lines until the response with `id` arrives, within [`TIMEOUT`].
    /// Responses to other ids are kept for their own `read_response`.
    pub fn read_response(&mut self, id: u64) -> Value {
        self.read_response_bounded(id, TIMEOUT, EVIDENCE_BUDGET, None)
    }

    /// [`Self::read_response`], and if the read fails (timeout or EOF) the
    /// failure message also carries what `evidence` collects, within
    /// [`EVIDENCE_BUDGET`]. See [`Self::read_response_bounded`].
    pub fn read_response_with_diagnostic(
        &mut self,
        id: u64,
        evidence: impl FnOnce() -> String + Send + 'static,
    ) -> Value {
        self.read_response_bounded(id, TIMEOUT, EVIDENCE_BUDGET, Some(Box::new(evidence)))
    }

    /// Wait up to `limit` for the response with `id`.
    ///
    /// When that fails, the stdin writer is sampled first, before any evidence
    /// work. `evidence` then runs on its own thread and is waited for at most
    /// `budget`: a collector that stalls (a hung filesystem read) or panics
    /// costs the failure message its evidence and nothing else, and the
    /// original timeout or EOF is still the failure raised. The two
    /// observations are labelled with when they were taken.
    pub fn read_response_bounded(
        &mut self,
        id: u64,
        limit: Duration,
        budget: Duration,
        evidence: Option<Evidence>,
    ) -> Value {
        if let Some(message) = self.pending.remove(&id) {
            return message;
        }
        let deadline = Instant::now() + limit;
        let mut evidence = evidence;
        loop {
            let (got, message) = match self.next_response_before(deadline) {
                Ok(response) => response,
                Err(err) => self.response_failure(
                    err,
                    &format!("the response to request {id}"),
                    limit,
                    budget,
                    evidence.take(),
                ),
            };
            if got == id {
                return message;
            }
            self.pending.insert(got, message);
        }
    }

    /// The next response to arrive, whichever request it answers.
    pub fn next_response(&mut self, waiting_for: &str) -> (u64, Value) {
        if let Some(&id) = self.pending.keys().min() {
            let message = self.pending.remove(&id).expect("pending id present");
            return (id, message);
        }
        self.next_response_before(Instant::now() + TIMEOUT)
            .unwrap_or_else(|err| {
                self.response_failure(err, waiting_for, TIMEOUT, EVIDENCE_BUDGET, None)
            })
    }

    fn next_response_before(
        &mut self,
        deadline: Instant,
    ) -> Result<(u64, Value), RecvTimeoutError> {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = self.frames.recv_timeout(remaining)?;
            self.seen.push(line.clone());
            // A non-JSON line is kept in `seen` for the stdout-discipline
            // assertion; it can never be a response, so keep looking.
            let Ok(message) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if message.get("method").is_some() {
                continue;
            }
            if let Some(id) = message.get("id").and_then(Value::as_u64) {
                return Ok((id, message));
            }
        }
    }

    /// The stdin writer as it is right now. Observational: the writer thread
    /// may complete a flush before it counts it, or after this returns.
    pub fn writer_observation(&self) -> WriterObservation {
        WriterObservation {
            queued: self.queued_writes,
            flushed: self.flushed_writes.load(Ordering::Relaxed),
        }
    }

    /// A handle on the writer's flush count that a collector thread can hold.
    pub fn writer_progress(&self) -> WriterProgress {
        WriterProgress(Arc::clone(&self.flushed_writes))
    }

    fn response_failure(
        &self,
        err: RecvTimeoutError,
        waiting_for: &str,
        limit: Duration,
        budget: Duration,
        evidence: Option<Evidence>,
    ) -> ! {
        // First, before any evidence work: what the writer had done *at the
        // failure*. Anything the writer does afterwards is not this sample.
        let writer = self.writer_observation();
        let evidence = evidence.map(|collect| collect_evidence(budget, collect));
        panic!(
            "{}",
            self.failure_report(err, waiting_for, limit, writer, budget, evidence)
        );
    }

    /// The failure message: the original reason, the writer sample taken at
    /// the failure, the output seen so far, and, labelled as taken after the
    /// failure, whatever evidence was collected.
    fn failure_report(
        &self,
        err: RecvTimeoutError,
        waiting_for: &str,
        limit: Duration,
        writer: WriterObservation,
        budget: Duration,
        evidence: Option<String>,
    ) -> String {
        let reason = match err {
            RecvTimeoutError::Timeout => format!("timed out after {limit:?} waiting for"),
            RecvTimeoutError::Disconnected => "the server closed stdout before".to_owned(),
        };
        let mut report = format!(
            "{reason} {waiting_for}. at the failure: stdin flushed {}/{} queued frames (a sample: a write can finish after it); stdout so far: {:?}; stderr: {}; write failure: {:?}",
            writer.flushed,
            writer.queued,
            self.seen,
            self.stderr(),
            self.write_failure.lock().expect("write failure lock"),
        );
        if let Some(evidence) = evidence {
            report.push_str(&format!(
                "; collected after the failure, within {budget:?}: {evidence}"
            ));
        }
        report
    }

    /// Close stdin (EOF) without waiting.
    pub fn close_stdin(&mut self) {
        self.stdin = None;
    }

    /// Wait for the process to exit within [`SHUTDOWN_TIMEOUT`], then collect
    /// all of its output. A process that does not exit is killed and the test
    /// fails.
    pub fn wait_for_exit(mut self) -> Exit {
        let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("poll the child") {
                break status;
            }
            if Instant::now() >= deadline {
                kill_and_reap(&mut self.child);
                panic!(
                    "the server did not exit within {SHUTDOWN_TIMEOUT:?}. stdout: {:?}; stderr: {}",
                    self.seen,
                    self.stderr()
                );
            }
            thread::sleep(Duration::from_millis(10));
        };

        // The pipes close with the process, so the threads finish promptly. A
        // descendant that outlived the server and still holds a pipe keeps a
        // reader alive: that is a leak, so kill its group and fail loudly
        // instead of blocking until the descendant happens to exit.
        self.stdin = None; // the server is gone; let the writer thread end
        let mut stuck = 0;
        for thread in self.threads.drain(..) {
            if !thread.finish_within(LEAK_LIMIT) {
                stuck += 1;
            }
        }
        if stuck > 0 {
            #[cfg(unix)]
            kill_group(self.child.id());
            panic!(
                "{stuck} of the server's pipe threads outlived it for {LEAK_LIMIT:?}: a descendant still holds its pipes. stderr: {}",
                self.stderr()
            );
        }
        let mut stdout_lines = std::mem::take(&mut self.seen);
        stdout_lines.extend(self.frames.try_iter());
        Exit {
            status,
            stdout_lines,
            stderr: self.stderr(),
        }
    }

    /// [`Self::close_stdin`] then [`Self::wait_for_exit`].
    pub fn shutdown(mut self) -> Exit {
        self.close_stdin();
        self.wait_for_exit()
    }
}

impl Drop for McpServer {
    /// Never leave a server behind when an assertion fails mid-test.
    fn drop(&mut self) {
        // Let the writer finish; only a server still running is killed (with
        // its process group). One that already exited and was reaped is left
        // alone, so a test can still look for descendants it leaked.
        self.stdin = None;
        if matches!(self.child.try_wait(), Ok(None)) {
            kill_and_reap(&mut self.child);
        }
    }
}

/// Run `orch mcp <args>` to completion with stdin closed, and return how it
/// ended. For startup failures, where no frame should ever be written.
pub fn run_mcp(cwd: &Path, args: &[&str], envs: &[(&str, Option<&str>)]) -> Exit {
    McpServer::spawn_with(cwd, args, envs).shutdown()
}

/// Poll `condition` until it holds or `limit` passes; returns whether it held.
/// For waiting on an external effect (a file appearing, a process dying), never
/// as an oracle for a race.
pub fn wait_until(limit: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// The JSON-RPC error code of a response, if it is an error.
pub fn error_code(response: &Value) -> Option<i64> {
    response["error"]["code"].as_i64()
}

/// The text of the first content block of a `tools/call` result.
pub fn tool_text(response: &Value) -> &str {
    response["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("no text content in {response}"))
}

/// A private socket in front of a project's test daemon. The hello and every
/// reply pass at once; a request frame waits while the gate is held, so a test
/// keeps calls in flight with no timing assumption. Point a client at it with
/// `ORCH_SOCKET`; it lies in the daemon's own test socket root.
#[cfg(unix)]
pub struct RequestGate {
    socket: std::path::PathBuf,
    state: GateState,
    accepting: Option<JoinHandle<()>>,
}

#[cfg(unix)]
type GateState = Arc<(Mutex<Gate>, Condvar)>;

#[cfg(unix)]
#[derive(Debug, Default)]
struct Gate {
    held: bool,
    stopped: bool,
    /// The operation of each request frame, in the order they arrived since the
    /// last [`RequestGate::hold`].
    received: Vec<String>,
    /// The operation of each request frame passed on to the daemon.
    forwarded: Vec<String>,
    /// The operation of each passed-on request whose client has since closed its
    /// connection, after that end of stream was passed on too.
    hung_up: Vec<String>,
}

#[cfg(unix)]
impl RequestGate {
    pub fn start(daemon: &TestDaemon) -> Self {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::net::{UnixListener, UnixStream};

        let socket = daemon.socket_dir().join("gate.sock");
        let listener = UnixListener::bind(&socket).expect("bind the gate socket");
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
            .expect("make the gate socket private");
        let state = GateState::default();
        let (shared, upstream) = (Arc::clone(&state), daemon.socket().to_path_buf());
        let accepting = thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { break };
                if shared.0.lock().expect("the gate state").stopped {
                    break;
                }
                let server = UnixStream::connect(&upstream).expect("the gate reaches the daemon");
                let shared = Arc::clone(&shared);
                thread::spawn(move || relay(client, server, &shared));
            }
        });
        Self {
            socket,
            state,
            accepting: Some(accepting),
        }
    }

    /// The value of `ORCH_SOCKET` for a client that goes through the gate.
    pub fn socket(&self) -> String {
        self.socket.display().to_string()
    }

    /// Keep every request that arrives from now on.
    pub fn hold(&self) {
        let mut gate = self.state.0.lock().expect("the gate state");
        gate.held = true;
        gate.received.clear();
    }

    /// Pass on the kept requests, and every later one at once.
    pub fn release(&self) {
        self.state.0.lock().expect("the gate state").held = false;
        self.state.1.notify_all();
    }

    /// Wait until `count` requests have arrived since [`Self::hold`].
    pub fn await_held(&self, count: usize) {
        self.await_state("held requests", |gate| gate.received.len() >= count);
    }

    /// Wait until `count` requests for `op` have been passed on.
    pub fn await_forwarded(&self, op: &str, count: usize) {
        self.await_state(op, |gate| {
            gate.forwarded.iter().filter(|seen| *seen == op).count() >= count
        });
    }

    /// Wait until the clients of `count` passed-on `op` requests have closed
    /// and the daemon's side has been told.
    pub fn await_hung_up(&self, op: &str, count: usize) {
        self.await_state(op, |gate| {
            gate.hung_up.iter().filter(|seen| *seen == op).count() >= count
        });
    }

    fn await_state(&self, what: &str, reached: impl Fn(&Gate) -> bool) {
        let gate = self.state.0.lock().expect("the gate state");
        let (gate, outcome) = self
            .state
            .1
            .wait_timeout_while(gate, TIMEOUT, |gate| !reached(gate))
            .expect("the gate state");
        assert!(
            !outcome.timed_out(),
            "the gate waited {TIMEOUT:?} for {what}: {gate:?}"
        );
    }
}

/// One connection through the gate, until its client closes.
#[cfg(unix)]
fn relay(
    client: std::os::unix::net::UnixStream,
    mut server: std::os::unix::net::UnixStream,
    state: &GateState,
) {
    use std::net::Shutdown;

    let mut replies = server.try_clone().expect("clone the daemon side");
    let mut answered = client.try_clone().expect("clone the client side");
    thread::spawn(move || {
        let _ = std::io::copy(&mut replies, &mut answered);
        let _ = answered.shutdown(Shutdown::Write);
    });
    let (lock, changed) = &**state;
    let mut requests = BufReader::new(client);
    let mut passed = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        match requests.read_until(b'\n', &mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        // The hello carries no operation and is never kept.
        let op = serde_json::from_slice::<Value>(&line)
            .ok()
            .and_then(|frame| frame["req"]["op"].as_str().map(str::to_owned));
        if let Some(op) = &op {
            let mut gate = lock.lock().expect("the gate state");
            gate.received.push(op.clone());
            changed.notify_all();
            let gate = changed
                .wait_while(gate, |gate| gate.held && !gate.stopped)
                .expect("the gate state");
            if gate.stopped {
                break;
            }
        }
        if server.write_all(&line).is_err() {
            break;
        }
        if let Some(op) = op {
            lock.lock()
                .expect("the gate state")
                .forwarded
                .push(op.clone());
            changed.notify_all();
            passed.push(op);
        }
    }
    let _ = server.shutdown(Shutdown::Write);
    lock.lock().expect("the gate state").hung_up.extend(passed);
    changed.notify_all();
}

#[cfg(unix)]
impl Drop for RequestGate {
    fn drop(&mut self) {
        self.state.0.lock().expect("the gate state").stopped = true;
        self.state.1.notify_all();
        // Wakes the accept loop, which then sees `stopped`.
        let woken = std::os::unix::net::UnixStream::connect(&self.socket).is_ok();
        if let Some(accepting) = self.accepting.take()
            && woken
        {
            let _ = accepting.join();
        }
        let _ = std::fs::remove_file(&self.socket);
    }
}

/// The database's write lock, held from outside the daemon: while it is held no
/// write commits and the daemon's writer keeps retrying. Reads go on.
#[cfg(unix)]
pub struct WriteLock(Child);

#[cfg(unix)]
impl WriteLock {
    pub fn hold(project: &Path) -> Self {
        const HOLDER: &str = "import sqlite3,sys\n\
            c=sqlite3.connect(sys.argv[1],isolation_level=None,timeout=30)\n\
            c.execute('BEGIN IMMEDIATE')\n\
            print('held',flush=True)\n\
            sys.stdin.readline()\n\
            c.execute('ROLLBACK')";
        let mut holder = Command::new("/usr/bin/python3")
            .env_clear()
            .env("HOME", project.join(".test-home"))
            .args(["-I", "-c", HOLDER])
            .arg(daemon::native::data_dir(project).join("orch.db"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the lock holder");
        let stdout = holder.stdout.take().expect("piped stdout");
        let lock = Self(holder);
        let line = spawn_bounded("the lock holder", move || {
            let mut line = String::new();
            let _ = BufReader::new(stdout).read_line(&mut line);
            line
        })
        .join(TIMEOUT);
        assert_eq!(line, "held\n", "the write lock was not taken");
        lock
    }

    pub fn release(mut self) {
        let mut stdin = self.0.stdin.take().expect("piped stdin");
        stdin.write_all(b"\n").expect("ask the holder to let go");
        drop(stdin);
        assert!(
            wait_until(TIMEOUT, || matches!(self.0.try_wait(), Ok(Some(_)))),
            "the lock holder did not exit"
        );
        let status = self.0.wait().expect("reap the lock holder");
        assert!(status.success(), "the lock holder failed: {status}");
    }
}

#[cfg(unix)]
impl Drop for WriteLock {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

/// Fake adapter CLIs that never answer `--version`: each records its pid and
/// then sleeps, so a `doctor` probe stalls until the test (or the server's
/// shutdown) ends it. Put [`Self::path`] first on the child's `PATH`. Dropping
/// kills every stalled process, so a failing test leaves nothing behind.
#[cfg(unix)]
pub struct StallingAdapters {
    bin: tempfile::TempDir,
    pids: tempfile::TempDir,
}

#[cfg(unix)]
impl StallingAdapters {
    /// Every adapter binary `doctor` probes.
    const BINARIES: &'static [&'static str] = &[
        "claude",
        "codex",
        "opencode",
        "cursor",
        "cursor-agent",
        "agy",
        "grok",
        "pi",
    ];

    pub fn new() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let bin = tempfile::Builder::new()
            .prefix("orch-fake-bin-")
            .tempdir()
            .expect("tempdir");
        let pids = tempfile::Builder::new()
            .prefix("orch-fake-pids-")
            .tempdir()
            .expect("tempdir");
        for name in Self::BINARIES {
            let script = format!(
                "#!/bin/sh\necho $$ > '{}'\nexec sleep 60\n",
                pids.path().join(name).display()
            );
            let path = bin.path().join(name);
            std::fs::write(&path, script).expect("write fake adapter");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake adapter");
        }
        Self { bin, pids }
    }

    /// A `PATH` with the fakes ahead of the system directories.
    pub fn path(&self) -> String {
        format!("{}:/usr/bin:/bin", self.bin.path().display())
    }

    /// Pids of the probes that have started so far.
    pub fn started(&self) -> Vec<u32> {
        let Ok(entries) = std::fs::read_dir(self.pids.path()) else {
            return Vec::new();
        };
        entries
            .filter_map(Result::ok)
            .filter_map(|entry| std::fs::read_to_string(entry.path()).ok())
            .filter_map(|text| text.trim().parse().ok())
            .collect()
    }

    /// Whether `pid` is still a live process.
    pub fn alive(pid: u32) -> bool {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(pid).expect("pid fits i32"));
        nix::sys::signal::kill(pid, None).is_ok()
    }
}

#[cfg(unix)]
impl Drop for StallingAdapters {
    fn drop(&mut self) {
        for pid in self.started() {
            let pid = nix::unistd::Pid::from_raw(i32::try_from(pid).expect("pid fits i32"));
            let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
        }
    }
}
