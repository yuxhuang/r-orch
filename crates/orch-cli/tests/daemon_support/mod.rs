//! Shared fixtures for the binary-level daemon lifecycle tests (T1b).
//!
//! Hermeticity rules this module enforces for every test that uses it:
//!
//! * every `orch` child gets an explicitly **cleared** environment plus an
//!   isolated `HOME`, `ORCHESTRY_GLOBAL_CONFIG_PATH` and a short
//!   `ORCH_SOCKET` (≤100 bytes, under a 0700 `/tmp/dl-*` dir), so it cannot
//!   reach a developer's daemon, `~/.orchestry` or a real project;
//! * agents are `sleep` stand-ins on `PATH=/usr/bin:/bin`, never a real AI CLI;
//! * every spawned daemon is owned by a [`DaemonChild`] whose `Drop` kills its
//!   process group, so a failed assertion cannot leak a daemon;
//! * every wait has a deadline and is driven by an observable event (the
//!   `listening <socket>` line, an exit status, a file), never a fixed sleep.
#![allow(dead_code, reason = "each daemon_lifecycle* test crate uses a subset")]

#[path = "../common/switch_fixture.rs"]
pub mod switch_fixture;

#[path = "../common/native.rs"]
pub mod native;

pub mod frontends;
#[cfg(target_os = "linux")]
mod orphans;

use orch_client::{
    Project,
    lane::paging::{Listed, list_all},
    protocol3::call::{CallRequest, Session},
};
use orch_domain::{Run, RunStatus};
use orch_proto::{
    bounded::Id,
    discovery::DaemonRecord,
    handshake::{Caller, CallerKind, SessionMode},
    ops::{Request, args::RunListArgs},
};
use serde_json::Value;
use std::ffi::OsStr;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const READY: Duration = Duration::from_secs(30);
pub const CALL: Duration = Duration::from_secs(30);
/// Slice between `try_wait` checks while waiting for a line (an upper bound
/// on exit-detection latency, not a pacing delay).
const EXIT_POLL: Duration = Duration::from_millis(50);

/// An isolated project dir + short socket dir.
pub struct Sandbox {
    project: native::Layout,
    short: tempfile::TempDir,
    #[cfg(target_os = "linux")]
    _watchdog: orphans::Watchdog,
    own: Option<frontends::Own>,
}

impl Sandbox {
    pub fn new() -> Sandbox {
        let project = native::Layout::in_scratch(native::scratch(".tmp"));
        let short = tempfile::Builder::new()
            .prefix("dl-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in("/tmp")
            .unwrap();
        #[cfg(target_os = "linux")]
        let watchdog = orphans::Watchdog::new(project.path(), short.path());
        Sandbox {
            project,
            short,
            #[cfg(target_os = "linux")]
            _watchdog: watchdog,
            own: None,
        }
    }

    /// Run every `orch` of this sandbox from a name of its own, so that its
    /// processes can be told from any other test's. Call it last: it records
    /// the project root and socket.
    pub fn with_own_binary(mut self) -> Self {
        self.own = Some(frontends::Own::new(&self.root(), &self.socket()));
        self
    }

    pub fn own(&self) -> &frontends::Own {
        self.own.as_ref().expect("Sandbox::with_own_binary")
    }

    pub fn own_mut(&mut self) -> &mut frontends::Own {
        self.own.as_mut().expect("Sandbox::with_own_binary")
    }

    /// Keep the default in-project socket short regardless of the ambient TMPDIR.
    pub fn with_short_project_root(mut self) -> Self {
        self.project = native::Layout::in_scratch(native::scratch_in(self.short_dir(), ".tmp"));
        self
    }

    /// An uninitialised project root (no `.orchestry`).
    pub fn raw_root(&self) -> PathBuf {
        self.project.path().canonicalize().unwrap()
    }

    pub fn root(&self) -> PathBuf {
        self.raw_root()
    }

    pub fn state_dir(&self) -> PathBuf {
        self.root().join(".orchestry")
    }

    pub fn short_dir(&self) -> &Path {
        self.short.path()
    }

    pub fn socket(&self) -> PathBuf {
        let socket = self.short.path().join("s");
        assert!(socket.as_os_str().len() <= 100);
        socket
    }

    /// The only constructor of an `orch` command in these tests.
    pub fn orch(&self) -> Command {
        let exe = self
            .own
            .as_ref()
            .map_or(Path::new(env!("CARGO_BIN_EXE_orch")), frontends::Own::exe);
        orch_command_with(exe, &self.root(), &self.socket(), self.short.path())
    }

    /// Run `orch <args>` to completion under a deadline.
    pub fn run(&self, args: &[&str]) -> Output {
        let mut cmd = self.orch();
        cmd.args(args);
        output_with_deadline(cmd, CALL)
    }

    /// A start command; `extra` follows `daemon start`.
    pub fn start_cmd(&self, extra: &[&str]) -> Command {
        switch_fixture::require_hosted_ci();
        let mut cmd = self.orch();
        cmd.args(["daemon", "start"]).args(extra);
        cmd
    }

    /// `orch init`. A native project keeps its settings in the database, which
    /// only a daemon writes, so the fast dispatch tick is set while seeding
    /// ([`Sandbox::seed_agent_task`]).
    pub fn init_project(&self) {
        let mut cmd = self.orch();
        cmd.args(["init", "--name", "proj", "--adapter", "shell"])
            .env("GIT_AUTHOR_NAME", "Bootstrap Test")
            .env("GIT_AUTHOR_EMAIL", "bootstrap@example.invalid")
            .env("GIT_COMMITTER_NAME", "Bootstrap Test")
            .env("GIT_COMMITTER_EMAIL", "bootstrap@example.invalid");
        let out = output_with_deadline(cmd, CALL);
        assert!(out.status.success(), "{}", text(&out.stderr));
    }

    /// Seed one task assigned to a `sleep 120` stand-in through a throwaway
    /// daemon (dispatch OFF), then stop it. The CLI is a daemon client, so
    /// seeding goes through a running daemon. Returns `(agent, task)` ids.
    pub fn seed_sleeper(&self) -> (String, String) {
        self.seed_agent_task("sleeper", "sleep 120", "long job")
    }

    /// Seed one shell agent running `command` plus one task assigned to it,
    /// through a throwaway daemon (dispatch OFF) that is stopped afterwards,
    /// and give the daemons started later a fast dispatch tick. Returns
    /// `(agent, task)` ids.
    pub fn seed_agent_task(&self, name: &str, command: &str, title: &str) -> (String, String) {
        let mut seeder = start_ready(self, &["--dispatch", "off"], "seed");
        let out = self.run(&["config", "set", "scheduling.poll_interval_ms", "300"]);
        assert!(out.status.success(), "{}", text(&out.stderr));
        let out = self.run(&[
            "agent",
            "add",
            name,
            "--adapter",
            "shell",
            "--command",
            command,
            "--json",
        ]);
        assert!(out.status.success(), "{}", text(&out.stderr));
        let agent: Value = serde_json::from_slice(&out.stdout).unwrap();
        let agent = agent["id"].as_str().unwrap().to_owned();
        let out = self.run(&["task", "add", title, "--assignee", &agent, "--quiet"]);
        assert!(out.status.success(), "{}", text(&out.stderr));
        let task = text(&out.stdout).trim().to_owned();
        let stop = self.run(&["daemon", "stop"]);
        assert!(stop.status.success(), "{}", text(&stop.stderr));
        assert_eq!(seeder.wait_exit(READY).code(), Some(0));
        (agent, task)
    }

    pub fn state_json(&self) -> Option<Value> {
        serde_json::from_str(&fs::read_to_string(self.state_dir().join("state.json")).ok()?).ok()
    }

    pub fn running_pid(&self, task: &str) -> Option<u32> {
        let state = self.state_json()?;
        u32::try_from(state["running"][task]["pid"].as_u64()?).ok()
    }

    pub fn run_status(&self, run_id: &str) -> Option<String> {
        let body = fs::read_to_string(self.state_dir().join(format!("runs/{run_id}.json"))).ok()?;
        let run: Value = serde_json::from_str(&body).ok()?;
        Some(run["status"].as_str()?.to_owned())
    }

    pub fn daemon_json(&self) -> Option<Value> {
        serde_json::from_str(&fs::read_to_string(self.state_dir().join("daemon.json")).ok()?).ok()
    }

    /// List persisted runs through the live daemon, optionally for one task.
    pub fn runs(&self, task: Option<&str>) -> Vec<Run> {
        let root = self.root();
        let project = Project::discover(&root, Some(&root)).expect("fixture project identity");
        let socket = self.socket();
        let record = DaemonRecord::decode(
            &fs::read(native::endpoint_record(&root)).expect("read fixture discovery record"),
        )
        .expect("decode fixture discovery record");
        assert_eq!(record.project_root.as_path(), root);
        assert_eq!(record.project_id, project.id);
        assert_eq!(record.socket.as_path(), socket);
        assert_eq!(record.protocol, orch_proto::v3::PROTOCOL);
        assert_eq!(record.binary.as_str(), orch_proto::BINARY_VERSION);

        // Project::discover gives us the state-directory identity, but it
        // does not mark the project as pointed. Select protocol 3 explicitly
        // as native::with_client does, and use the paged reader for run.list.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fixture client runtime")
            .block_on(async {
                tokio::time::timeout(CALL, async {
                    let stream = tokio::net::UnixStream::connect(socket)
                        .await
                        .expect("connect to fixture socket");
                    let mut client = Session::from_stream(
                        project,
                        stream,
                        Caller {
                            kind: CallerKind::Cli,
                            agent_id: None,
                            pid: None,
                        },
                        SessionMode::Normal,
                    )
                    .await
                    .expect("fixture protocol-3 handshake");
                    assert_eq!(client.welcome().instance, record.instance);
                    assert_eq!(client.welcome().pid, record.pid);
                    let request = Request::RunList(RunListArgs {
                        task_id: task.map(|id| Id::new(id).expect("fixture task ID")),
                        agent_id: None,
                        since_ms: None,
                        limit: None,
                    });
                    let listed = list_all(request, async |req, page| {
                        let mut call = CallRequest::new(req);
                        call.page = Some(page);
                        client.call(call).await
                    })
                    .await
                    .expect("fixture run.list reply");
                    let Listed::Runs(runs) = listed else {
                        panic!("fixture run.list returned another list type");
                    };
                    runs
                })
                .await
                .expect("fixture run.list deadline")
            })
    }

    /// The agent pid the daemon recorded for `task`, once it is running.
    pub fn native_running_pid(&self, task: &str) -> Option<u32> {
        self.running_run(task)?.pid
    }

    pub fn running_run_id(&self, task: &str) -> Option<String> {
        Some(self.running_run(task)?.id)
    }

    fn running_run(&self, task: &str) -> Option<Run> {
        self.runs(Some(task))
            .into_iter()
            .find(|run| run.status == RunStatus::Running && run.pid.is_some())
    }

    pub fn native_run_status(&self, run_id: &str) -> Option<RunStatus> {
        self.runs(None)
            .into_iter()
            .find(|run| run.id == run_id)
            .map(|run| run.status)
    }

    pub fn endpoint_record(&self) -> PathBuf {
        native::endpoint_record(&self.root())
    }

    pub fn endpoint_json(&self) -> Option<Value> {
        serde_json::from_slice(&fs::read(self.endpoint_record()).ok()?).ok()
    }

    /// `orch --json daemon status` as a typed result; `Err` is the output.
    pub fn status(&self) -> Result<orch_proto::ops::results::DaemonStatus, Output> {
        let out = self.run(&["--json", "daemon", "status"]);
        if out.status.success() {
            Ok(serde_json::from_slice(&out.stdout).unwrap())
        } else {
            Err(out)
        }
    }
}

/// An `orch` command with an explicit, cleared environment aimed at `socket`
/// and confined to `test_root`. `root` also receives `HOME`.
pub fn orch_command(root: &Path, socket: &Path, test_root: &Path) -> Command {
    orch_command_with(
        Path::new(env!("CARGO_BIN_EXE_orch")),
        root,
        socket,
        test_root,
    )
}

/// [`orch_command`] for another `orch` executable (the two-binary skew test).
pub fn orch_command_with(exe: &Path, root: &Path, socket: &Path, test_root: &Path) -> Command {
    let mut cmd = Command::new(exe);
    cmd.env_clear()
        .current_dir(root)
        .env("PATH", "/usr/bin:/bin")
        .env("NO_COLOR", "1")
        .env("TERM", "xterm-256color")
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_PROJECT_ROOT", root)
        .env("ORCH_SOCKET", socket)
        .env("ORCH_TEST_SOCKET_ROOT", test_root)
        .process_group(0);
    native::apply(&mut cmd, root, &root.join("home"));
    cmd
}

pub fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Run to completion; on timeout kill the whole group and panic.
pub fn output_with_deadline(cmd: Command, within: Duration) -> Output {
    output_and_pid(cmd, within).0
}

/// Like [`output_with_deadline`], also returning the (reaped) child's pid.
pub fn output_and_pid(mut cmd: Command, within: Duration) -> (Output, u32) {
    switch_fixture::check_launch(&cmd);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let pid = child.id();
    let (out, err) = (
        spawn_drain(child.stdout.take().unwrap()),
        spawn_drain(child.stderr.take().unwrap()),
    );
    let deadline = Instant::now() + within;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap()),
                nix::sys::signal::Signal::SIGKILL,
            );
            let _ = child.wait();
            panic!("command exceeded {within:?}");
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    // The child has exited, so everything it wrote is already in the pipe.
    // EOF can still be withheld: a process spawned concurrently by another
    // thread (an `orch mcp` bridge, a tmux server) may have inherited this
    // pipe's write end between its creation and its close-on-exec flag (the
    // pipe is not created atomically on macOS), and it holds it for as long
    // as it lives. Wait for EOF only briefly, then take what was read.
    let grace = Instant::now() + EOF_GRACE;
    while !(out.done.load(Ordering::SeqCst) && err.done.load(Ordering::SeqCst))
        && Instant::now() < grace
    {
        std::thread::sleep(Duration::from_millis(2));
    }
    (
        Output {
            status,
            stdout: std::mem::take(&mut out.buf.lock().unwrap()),
            stderr: std::mem::take(&mut err.buf.lock().unwrap()),
        },
        pid,
    )
}

/// How long a finished child's output pipes may stay open before the output
/// read so far is taken as complete.
const EOF_GRACE: Duration = Duration::from_secs(2);

/// A pipe being read to EOF on its own thread; `buf` is readable at any time.
struct Drain {
    buf: Arc<Mutex<Vec<u8>>>,
    done: Arc<AtomicBool>,
}

fn spawn_drain(mut pipe: impl Read + Send + 'static) -> Drain {
    let drain = Drain {
        buf: Arc::default(),
        done: Arc::default(),
    };
    let (buf, done) = (drain.buf.clone(), drain.done.clone());
    std::thread::spawn(move || {
        let mut chunk = [0_u8; 8192];
        while let Ok(n) = pipe.read(&mut chunk) {
            if n == 0 {
                break;
            }
            buf.lock().unwrap().extend_from_slice(&chunk[..n]);
        }
        done.store(true, Ordering::SeqCst);
    });
    drain
}

/// Poll `probe` until it yields a value (an external effect with no push
/// notification: file content, process death). Bounded, never a bare sleep.
pub fn wait_for<T>(within: Duration, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + within;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub fn is_alive(pid: u32) -> bool {
    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
}

pub fn wait_dead(pid: u32, what: &str) {
    wait_for(READY, what, || (!is_alive(pid)).then_some(()));
}

pub fn signal(pid: u32, signal: nix::sys::signal::Signal) {
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap()),
        signal,
    )
    .unwrap();
}

/// SIGKILL a pid we own the record of (best effort; used by guards only).
pub fn force_kill(pid: u32) {
    if let Ok(pid) = i32::try_from(pid) {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
}

/// What a start child did.
#[derive(Debug)]
pub enum Outcome {
    /// Printed `listening <socket>`.
    Ready(String),
    /// Exited before readiness.
    Exited(ExitStatus),
}

/// A foreground `orch daemon start` child: readiness by its `listening`
/// line, process group killed on drop unless the daemon has been reaped.
pub struct DaemonChild {
    child: Child,
    /// The daemon has been reaped, or cannot be waited for. Its number may then
    /// name another process, so no group is signalled by it again.
    released: bool,
    lines: Receiver<Option<String>>,
    stderr_path: PathBuf,
    pub pid: u32,
}

impl DaemonChild {
    pub fn spawn(mut cmd: Command, stderr_file: PathBuf) -> DaemonChild {
        switch_fixture::require_hosted_ci();
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(fs::File::create(&stderr_file).unwrap());
        DaemonChild::adopt(cmd.spawn().unwrap(), stderr_file)
    }

    /// Take over a running child that leads its own group and has its stdout
    /// piped. It starts nothing; [`spawn`](DaemonChild::spawn) is how a daemon
    /// is started.
    pub fn adopt(mut child: Child, stderr_path: PathBuf) -> DaemonChild {
        let pid = child.id();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                match line {
                    Ok(line) => {
                        if tx.send(Some(line)).is_err() {
                            return;
                        }
                    }
                    Err(_) => break,
                }
            }
            let _ = tx.send(None);
        });
        DaemonChild {
            child,
            released: false,
            lines,
            stderr_path,
            pid,
        }
    }

    /// The one place the daemon is reaped.
    fn try_reap(&mut self) -> Option<ExitStatus> {
        let looked = self.child.try_wait();
        // An error leaves the number in doubt, so it counts as given up.
        self.released |= !matches!(looked, Ok(None));
        looked.expect("wait for the daemon child")
    }

    /// Block until `listening ...` or exit, under a deadline.
    ///
    /// Exit is detected two ways: EOF on the stdout pipe, and `try_wait` on
    /// the child itself. The second matters when a concurrently spawned
    /// sibling inherited this child's pipe write end (macOS has no `pipe2`,
    /// so `FD_CLOEXEC` lands after `pipe()`): the pipe then stays open after
    /// this child exits and EOF never arrives.
    pub fn outcome(&mut self, within: Duration) -> Outcome {
        let deadline = Instant::now() + within;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(left.min(EXIT_POLL)) {
                Ok(Some(line)) if line.starts_with("listening ") => return Outcome::Ready(line),
                Ok(Some(_)) => {}
                Ok(None) | Err(RecvTimeoutError::Disconnected) => {
                    return Outcome::Exited(self.wait_exit(left.max(CALL)));
                }
                Err(RecvTimeoutError::Timeout) => {
                    if let Some(status) = self.try_reap() {
                        // Exited. A readiness line printed just before exit may
                        // still be queued: prefer it over the exit.
                        while let Ok(Some(line)) = self.lines.recv_timeout(EXIT_POLL) {
                            if line.starts_with("listening ") {
                                return Outcome::Ready(line);
                            }
                        }
                        return Outcome::Exited(status);
                    }
                    assert!(
                        left > Duration::ZERO,
                        "no readiness line or exit within {within:?}: {}",
                        self.stderr()
                    );
                }
            }
        }
    }

    pub fn expect_ready(&mut self, socket: &Path) {
        match self.outcome(READY) {
            Outcome::Ready(line) => assert_eq!(line, format!("listening {}", socket.display())),
            Outcome::Exited(status) => panic!("start exited early ({status}): {}", self.stderr()),
        }
    }

    pub fn wait_exit(&mut self, within: Duration) -> ExitStatus {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.try_reap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "daemon child did not exit in {within:?}: {}",
                self.stderr()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn signal(&self, sig: nix::sys::signal::Signal) {
        signal(self.pid, sig);
    }

    /// SIGKILL and reap: the "crash" of the crash tests.
    pub fn crash(&mut self) -> ExitStatus {
        self.signal(nix::sys::signal::Signal::SIGKILL);
        self.wait_exit(READY)
    }

    pub fn stderr(&self) -> String {
        fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }
}

impl Drop for DaemonChild {
    fn drop(&mut self) {
        // Own process group (`process_group(0)` in `Sandbox::orch`). The number
        // is ours only until the daemon is reaped. What a reaped daemon left
        // behind is for the sandbox's watchdog, which selects each process by
        // what it runs and where it works.
        if !self.released
            && let Ok(pgid) = i32::try_from(self.pid)
        {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pgid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Kills a bare pid (an orphaned agent stand-in) on drop.
pub struct KillOnDrop(pub u32);
impl Drop for KillOnDrop {
    fn drop(&mut self) {
        force_kill(self.0);
    }
}

/// Starts a foreground daemon and waits for readiness plus one successful
/// handshake (`daemon status`).
pub fn start_ready(sandbox: &Sandbox, extra: &[&str], tag: &str) -> DaemonChild {
    let mut daemon = DaemonChild::spawn(
        sandbox.start_cmd(extra),
        sandbox.short_dir().join(format!("{tag}.err")),
    );
    daemon.expect_ready(&sandbox.socket());
    let status = sandbox
        .status()
        .unwrap_or_else(|out| panic!("handshake failed: {}", text(&out.stderr)));
    assert_eq!(status.pid, daemon.pid);
    daemon
}

// ── process table ──────────────────────────────────────────────────────────

/// One row of the process table: numbers only. No command line or environment
/// is ever read; who a process is comes from its executable and working
/// directory links ([`runs`], [`works_in`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Proc {
    pub pid: u32,
    pub ppid: u32,
    pub pgid: u32,
}

/// The arguments of the only `ps` table these tests take.
pub const TABLE: [&str; 2] = ["-axo", "pid=,ppid=,pgid="];

/// The rows of `ps` [`TABLE`] output.
pub fn parse_table(out: &[u8]) -> Vec<Proc> {
    text(out)
        .lines()
        .filter_map(|line| {
            let mut numbers = line.split_whitespace().map(|field| field.parse().ok());
            Some(Proc {
                pid: numbers.next()??,
                ppid: numbers.next()??,
                pgid: numbers.next()??,
            })
        })
        .collect()
}

pub fn process_table() -> Vec<Proc> {
    let mut cmd = Command::new("/bin/ps");
    cmd.args(TABLE).process_group(0);
    let out = output_with_deadline(cmd, CALL);
    assert!(out.status.success());
    parse_table(&out.stdout)
}

/// `path` as the kernel spells it in a process link.
pub fn canonical(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// The binary under test, as a process link spells it.
pub fn orch_exe() -> PathBuf {
    canonical(Path::new(env!("CARGO_BIN_EXE_orch")))
}

/// What a live process executes (`txt`) or works in (`cwd`). Empty once it has
/// exited, or when the link is not ours to read.
#[cfg(target_os = "linux")]
fn process_links(pid: u32, which: &str) -> Vec<PathBuf> {
    let name = if which == "txt" { "exe" } else { which };
    fs::read_link(format!("/proc/{pid}/{name}"))
        .into_iter()
        .collect()
}

#[cfg(not(target_os = "linux"))]
fn process_links(pid: u32, which: &str) -> Vec<PathBuf> {
    let mut cmd = Command::new("/usr/sbin/lsof");
    cmd.args(["-a", "-p", &pid.to_string(), "-d", which, "-Fn"])
        .process_group(0);
    text(&output_with_deadline(cmd, CALL).stdout)
        .lines()
        .filter_map(|line| line.strip_prefix('n'))
        .map(PathBuf::from)
        .collect()
}

/// The path of the executable `pid` runs, for diagnostics.
pub fn executable(pid: u32) -> Option<PathBuf> {
    process_links(pid, "txt").into_iter().next()
}

/// `pid` runs the executable at the canonical path `exe`.
pub fn runs(pid: u32, exe: &Path) -> bool {
    process_links(pid, "txt").iter().any(|link| link == exe)
}

/// `pid` works inside one of the canonical `dirs`. A removed working directory
/// reads as `... (deleted)` and still counts.
pub fn works_in(pid: u32, dirs: &[PathBuf]) -> bool {
    process_links(pid, "cwd").iter().any(|link| {
        let bytes = link.as_os_str().as_bytes();
        let bytes = bytes.strip_suffix(b" (deleted)").unwrap_or(bytes);
        let cwd = Path::new(OsStr::from_bytes(bytes));
        dirs.iter().any(|dir| cwd.starts_with(dir))
    })
}

/// Processes of the `orch` binary under test.
pub fn orch_processes(table: &[Proc]) -> Vec<Proc> {
    let exe = orch_exe();
    table
        .iter()
        .filter(|p| runs(p.pid, &exe))
        .copied()
        .collect()
}

/// A process group with no members (ESRCH): the client left nothing behind.
pub fn process_group_empty(pgid: u32) -> bool {
    let Ok(pgid) = i32::try_from(pgid) else {
        return true;
    };
    matches!(
        nix::sys::signal::killpg(nix::unistd::Pid::from_raw(pgid), None),
        Err(nix::errno::Errno::ESRCH)
    )
}
