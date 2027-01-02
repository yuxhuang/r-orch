//! `run --watch` and `serve` must stop when they are signalled.
//!
//! Both block in `Orchestrator::wait_for_stop`, which is released by `stop()`
//! — and `stop()` runs *inside the watch task* when the trigger is a signal or
//! the tick circuit breaker. A `stop()` that cannot finish there leaves the
//! process alive: `Ctrl+C` appears to do nothing, and a service manager's
//! `SIGTERM` is followed by `SIGKILL`, leaving the discovery record behind and
//! the agents orphaned.
//!
//! Since S2a-cli both commands are a foreground daemon start. Each scenario
//! runs one on an isolated short socket (`tests/common/daemon.rs`), waits for
//! the child's flushed `listening <socket>` line, signals it, and requires: an
//! exit within the shutdown deadline, status 0, the data lock released and
//! the discovery record and socket file removed. The data directory's
//! `orch.lock` is never deleted: its holder record stands where 1.0 had a PID
//! lock, and the advisory lock on it where 1.0 had the owner guard. The legacy "Shutting
//! down" / `orchestrator:shutdown` progress lines are no longer printed by the
//! daemon; the shutdown is proved by what it leaves on disk instead.
//!
//! Readiness, not elapsed time, says when a signal means "stop a running
//! daemon": a fixed sleep before signalling can expire while the daemon is still
//! taking the owner guard and the PID lock, and a signal that lands there is a
//! start-up interruption, not a shutdown. `PreparedStart::run` installs its
//! signal handlers before bring-up (installed after, as they once were, the
//! signal met the default disposition and ended the process with the PID lock
//! left on disk). A signal during the stalled configuration read below must
//! end startup within the shutdown bound, before admission or readiness, and
//! release the paths the daemon already owns.
//!
//! That start-up interruption is exercised on a start that is provably stalled,
//! not one that merely happens to be slow. CHANGED CONTROL AND WINDOW (Linux
//! only; no conversion credit for the 1.0 cases): 1.0 held the daemon in its
//! read of a FIFO standing in for `config.yml`, which SQLite storage never
//! reads. Here an `LD_PRELOAD` library (`DATABASE_GATE`) holds the daemon's
//! first open of its database, the read-only binding check under the start
//! locks. A database lock cannot hold that check, which reads with no locks;
//! the later writer open only waits out its 5 s busy timeout and fails. The
//! test knows the daemon is inside the open because the library reports its PID
//! from there. Before the signal the test also requires the holder record to
//! name that PID, the data lock to be held, the endpoint to be unbound, no
//! discovery record and no `listening` line. The verdict is the steady-state
//! verdict while the open is still held.
//!
//! The discovery record's write-and-sync window is held the same way, in the
//! genuine daemon: an `LD_PRELOAD` library (`PUBLISH_GATE`) delays the `fsync`
//! of the record's private stage until the test releases it. The test knows the
//! daemon is inside that sync because the library reports its PID from within
//! it, the holder record names it, the data lock is held, the endpoint is bound and
//! no record exists. A signal then must end the start while the sync is still
//! held, remove the stage, and make a detached launcher report failure. The
//! process test launches an `orch daemon status` client before signalling and
//! checks that it fails. The daemon lifecycle tests witness a queued hello.
//! The control releases the same sync with no signal and requires the record,
//! `listening` and a served client.
//!
//! Negative controls prove the checks can fail: a SIGKILLed daemon, in steady
//! state and stalled, must be reported as killed; a refused start must read
//! as "never ready"; and the stall witness must reject a program that opens
//! another file.
//!
//! This is a binary-level test because that is the only level where it is
//! real: the in-memory fakes never make `stop()` wait for anything, so the
//! orchestrator's own tests cannot see it.

use std::fs;
#[cfg(target_os = "linux")]
use std::io::Write;
use std::io::{BufRead, BufReader, Read};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use nix::fcntl::{Flock, FlockArg};
use nix::sys::signal::{Signal, kill, killpg};
#[cfg(target_os = "linux")]
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};
use nix::unistd::Pid;

#[path = "common/daemon.rs"]
mod daemon;

/// The longest a child may take to print `listening`. Finite so a start-up
/// regression fails the test instead of hanging CI; generous because the whole
/// test binary shares the machine with other threads.
const READY: Duration = Duration::from_secs(60);
/// The shutdown deadline: how long a signalled daemon may take to exit.
const SHUTDOWN: Duration = Duration::from_secs(15);
/// The most child output a diagnostic keeps.
const KEPT: usize = 16 * 1024;
const OUTPUT_LIMIT: usize = 1024 * 1024;
const POLL: Duration = Duration::from_millis(10);

fn orch_binary() -> PathBuf {
    let mut path = std::env::current_exe().expect("test binary path");
    path.pop();
    if path.ends_with("deps") {
        path.pop();
    }
    path.join("orch")
}

/// `orch` with a cleared environment: nothing inherited from whoever runs the
/// suite (`ORCH_TASK_ID` / `ORCH_AGENT_ID` make a foreground start refuse
/// itself, `ORCH_PROJECT_ROOT` / `ORCH_SOCKET` aim it at someone else's
/// project) and a private `HOME`.
fn orch(home: &Path, dir: &Path) -> Command {
    fixture_command(&orch_binary(), home, dir)
}

fn fixture_command(executable: &Path, home: &Path, dir: &Path) -> Command {
    let mut command = Command::new(executable);
    command
        .env_clear()
        .current_dir(dir)
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .env("NO_COLOR", "1")
        .env("TERM", "xterm-256color")
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", home.join("global.yml"))
        .stdin(Stdio::null());
    daemon::switch_fixture::apply_paths(&mut command, dir);
    command
}

struct Project {
    dir: daemon::switch_fixture::ProjectDir,
}

impl Project {
    fn new() -> Project {
        let dir = daemon::switch_fixture::ProjectDir::new();
        let home = dir.path().join("home");
        fs::create_dir_all(&home).expect("home");
        let status = orch(&home, dir.path())
            .args(["init", "--name", "proj", "--adapter", "claude"])
            .stdout(Stdio::null())
            .status()
            .expect("init runs");
        assert!(status.success(), "init failed");
        Project { dir }
    }

    fn root(&self) -> &Path {
        self.dir.path()
    }

    /// The native data directory's lock file: holder record and advisory lock.
    fn lock(&self) -> PathBuf {
        daemon::native::data_dir(self.root()).join("orch.lock")
    }
}

/// The process the holder record names. It outlives its writer, so it says who
/// last took the lock; [`guard_held`] says whether anyone still holds it.
fn lock_holder(project: &Project) -> Option<i32> {
    let record = fs::read(project.lock()).ok()?;
    let record: serde_json::Value = serde_json::from_slice(&record).ok()?;
    i32::try_from(record["pid"].as_i64()?).ok()
}

#[derive(Default)]
struct Output {
    announced: bool,
    excerpt: Vec<u8>,
}

/// Keep a diagnostic excerpt, but judge every line through EOF. Reading one
/// byte past the scan limit distinguishes an exact-limit stream from overflow.
fn scan_stdout(
    pipe: impl Read,
    want: &[u8],
    output: &Mutex<Output>,
    listening: impl Fn(),
) -> Result<(), String> {
    let mut reader = BufReader::new(pipe.take((OUTPUT_LIMIT + 1) as u64));
    let mut bytes = 0;
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = reader
            .read_until(b'\n', &mut line)
            .map_err(|error| format!("cannot read child stdout: {error}"))?;
        if read == 0 {
            return Ok(());
        }
        bytes += read;
        if bytes > OUTPUT_LIMIT {
            return Err(format!("child stdout exceeded {OUTPUT_LIMIT} bytes"));
        }
        let mut output = output.lock().unwrap();
        let kept = (KEPT - output.excerpt.len()).min(read);
        output.excerpt.extend_from_slice(&line[..kept]);
        let line = line.strip_suffix(b"\n").unwrap_or(&line);
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        output.announced |= line.starts_with(b"listening ") || line.starts_with(b"dispatch ");
        if line == want {
            listening();
        }
    }
}

/// Owns a direct child from spawn through group cleanup and reaping. A
/// supervised launcher uses stdin EOF to ask its Linux subreaper to clean up
/// descendants that have left the group.
struct Foreground {
    child: Child,
    pid: Pid,
    control: Option<ChildStdin>,
    socket: PathBuf,
    stdout: Arc<Mutex<Output>>,
    listening: Receiver<()>,
    reader: Option<JoinHandle<Result<(), String>>>,
    observation: Option<Result<(), String>>,
    stderr_path: PathBuf,
    _short: tempfile::TempDir,
    reaped: Option<ExitStatus>,
}

impl Foreground {
    fn spawn(project: &Project, args: &[&str]) -> Foreground {
        Self::spawn_with(project, args, &[])
    }

    fn spawn_with(project: &Project, args: &[&str], env: &[(&str, &str)]) -> Foreground {
        let (short, socket) = daemon::short_socket();
        let mut command = orch(&project.root().join("home"), project.root());
        daemon::apply_env(&mut command, &socket, short.path());
        command.envs(env.iter().copied()).args(args);
        Self::from_command(command, short, socket)
    }

    /// A foreground start whose discovery record sync is held by `gate`.
    #[cfg(target_os = "linux")]
    fn spawn_gated(project: &Project, args: &[&str], gate: &Gate) -> Foreground {
        let (short, socket) = daemon::short_socket();
        let mut command = orch(&project.root().join("home"), project.root());
        daemon::apply_env(&mut command, &socket, short.path());
        gate.apply(&mut command);
        command.args(args);
        Self::from_command(command, short, socket)
    }

    /// Arm cleanup before taking the output pipe or starting its reader.
    fn from_command(mut command: Command, short: tempfile::TempDir, socket: PathBuf) -> Foreground {
        daemon::switch_fixture::require_hosted_ci();
        let stderr_path = short.path().join("child.err");
        let stdout = Arc::new(Mutex::new(Output::default()));
        let (tx, listening) = mpsc::sync_channel(1);
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(fs::File::create(&stderr_path).expect("stderr file"))
            .process_group(0)
            .spawn()
            .expect("spawn the observed child");
        let control = child.stdin.take();
        let mut observed = Foreground {
            pid: Pid::from_raw(i32::try_from(child.id()).expect("PID fits pid_t")),
            child,
            control,
            socket,
            stdout,
            listening,
            reader: None,
            observation: None,
            stderr_path,
            _short: short,
            reaped: None,
        };
        let pipe = observed.child.stdout.take().expect("piped stdout");
        let output = Arc::clone(&observed.stdout);
        let want = format!("listening {}", observed.socket.display());
        observed.reader = Some(std::thread::spawn(move || {
            scan_stdout(pipe, want.as_bytes(), &output, || {
                let _ = tx.try_send(());
            })
        }));
        observed
    }

    /// Wait for the flushed readiness line or a completed observation.
    fn await_listening(&mut self) -> Result<(), String> {
        let want = format!("listening {}", self.socket.display());
        let deadline = Instant::now() + READY;
        let mut exited: Option<(ExitStatus, Instant)> = None;
        loop {
            let limit = exited.map_or(deadline, |(_, by)| by);
            let left = limit.saturating_duration_since(Instant::now());
            match self.listening.recv_timeout(left.min(POLL)) {
                Ok(()) => return Ok(()),
                Err(RecvTimeoutError::Disconnected) => {
                    self.finish_stdout()?;
                    let status = exited
                        .map(|(status, _)| status)
                        .or_else(|| self.wait_exit(SHUTDOWN));
                    return Err(match status {
                        Some(status) => {
                            format!("exited ({}) before `{want}`", describe(Some(status)))
                        }
                        None => format!("stdout closed before `{want}`"),
                    });
                }
                Err(RecvTimeoutError::Timeout) => {
                    if exited.is_none()
                        && let Some(status) = self.poll_exit()
                    {
                        exited = Some((status, Instant::now() + SHUTDOWN));
                        continue;
                    }
                    if left.is_zero() {
                        return Err(match exited {
                            Some((status, _)) => format!(
                                "exited ({}) but stdout stayed open for {SHUTDOWN:?}; readiness is unknown",
                                describe(Some(status))
                            ),
                            None => format!("no `{want}` within {READY:?}"),
                        });
                    }
                }
            }
        }
    }

    fn poll_exit(&mut self) -> Option<ExitStatus> {
        if self.reaped.is_some() {
            return self.reaped;
        }
        // Keep the group number reserved by its unreaped leader until the
        // last possible group signal. The launcher supervisor performs its
        // own cleanup before it exits.
        #[cfg(target_os = "linux")]
        if self.control.is_none() {
            if self
                .child_state()
                .expect("observe direct child without reaping")
                == WaitStatus::StillAlive
            {
                return None;
            }
            self.kill_group();
        }
        self.reaped = self.child.try_wait().expect("poll the child");
        self.reaped
    }

    #[cfg(target_os = "linux")]
    fn child_state(&self) -> nix::Result<WaitStatus> {
        let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOWAIT | WaitPidFlag::WNOHANG;
        loop {
            match waitid(Id::Pid(self.pid), flags) {
                Err(nix::errno::Errno::EINTR) => continue,
                result => return result,
            }
        }
    }

    fn kill_group(&self) {
        let _ = killpg(self.pid, Signal::SIGKILL);
    }

    fn wait_exit(&mut self, within: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.poll_exit() {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(POLL);
        }
    }

    /// An absence assertion needs both the whole scan and confirmed EOF.
    fn finish_stdout(&mut self) -> Result<(), String> {
        let deadline = Instant::now() + SHUTDOWN;
        while self
            .reader
            .as_ref()
            .is_some_and(|reader| !reader.is_finished())
        {
            if Instant::now() >= deadline {
                return Err(format!("child stdout did not close within {SHUTDOWN:?}"));
            }
            std::thread::sleep(POLL);
        }
        if let Some(reader) = self.reader.take() {
            self.observation = Some(
                reader
                    .join()
                    .unwrap_or_else(|_| Err("stdout reader panicked".into())),
            );
        }
        self.observation.clone().expect("stdout reader was started")
    }

    fn assert_no_readiness(&mut self) {
        self.finish_stdout().unwrap_or_else(|why| panic!("{why}"));
        let announced = self.stdout.lock().unwrap().announced;
        assert!(
            !announced,
            "a stopped start announced readiness:\n{}",
            self.transcript()
        );
    }

    fn signal(&self, signal: Signal) {
        assert!(self.control.is_none() && self.reaped.is_none());
        #[cfg(target_os = "linux")]
        assert_eq!(self.child_state(), Ok(WaitStatus::StillAlive));
        kill(self.pid, signal)
            .unwrap_or_else(|why| panic!("{signal:?} was not delivered to {}: {why}", self.pid));
    }

    /// Bounded child output for a failure message.
    fn transcript(&self) -> String {
        let output = self.stdout.lock().unwrap();
        format!(
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.excerpt),
            self.stderr()
        )
    }

    fn stderr(&self) -> String {
        let mut stderr = Vec::new();
        if let Ok(file) = fs::File::open(&self.stderr_path) {
            let _ = file.take(KEPT as u64).read_to_end(&mut stderr);
        }
        String::from_utf8_lossy(&stderr).into_owned()
    }
}

impl Drop for Foreground {
    fn drop(&mut self) {
        if self.control.take().is_some() {
            // EOF wakes the supervisor; it reaps the launcher and any adopted
            // children before exiting. Killing its group would bypass this.
            if self.reaped.is_none()
                && let Err(error) = self.child.wait()
            {
                eprintln!("could not wait for the fixture supervisor: {error}");
            }
        } else if self.reaped.is_none() {
            #[cfg(target_os = "linux")]
            if let Err(error) = self.child_state() {
                eprintln!("cannot confirm fixture group ownership for cleanup: {error}");
                return;
            }
            self.kill_group();
            let _ = self.child.wait();
        }
    }
}

/// Whether some process holds the data lock: a non-blocking lock attempt
/// that is released again at once.
fn guard_held(project: &Project) -> Result<bool, String> {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(project.lock())
        .map_err(|error| format!("the data lock cannot be opened: {error}"))?;
    match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
        Ok(_released_on_drop) => Ok(false),
        Err((_, nix::errno::Errno::EWOULDBLOCK)) => Ok(true),
        Err((_, errno)) => Err(format!("the data lock cannot be probed: {errno}")),
    }
}

/// Whether `path` is present, treating only "not found" as absence: any other
/// error is reported rather than read as a removed file.
fn present(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("{} cannot be examined: {error}", path.display())),
    }
}

/// Everything wrong on disk once the child is gone: the socket, the discovery
/// record and the data lock are each judged on their own, so one failure never
/// hides the state of the others.
fn residue(project: &Project, socket: &Path) -> Vec<String> {
    let mut problems = Vec::new();
    match present(socket) {
        Ok(false) => {}
        Ok(true) => problems.push(format!(
            "the socket {} outlived the daemon",
            socket.display()
        )),
        Err(why) => problems.push(why),
    }
    match present(&daemon::native::endpoint_record(project.root())) {
        Ok(false) => {}
        Ok(true) => problems.push("the discovery record outlived the daemon".to_owned()),
        Err(why) => problems.push(why),
    }
    match guard_held(project) {
        Ok(false) => {}
        Ok(true) => problems.push("the data lock is still held".to_owned()),
        Err(why) => problems.push(why),
    }
    problems
}

fn describe(status: Option<ExitStatus>) -> String {
    match status {
        None => "still running".to_owned(),
        Some(status) => match (status.code(), status.signal()) {
            (Some(code), _) => format!("exit code {code}"),
            (None, Some(signal)) => format!("killed by signal {signal}"),
            (None, None) => format!("{status:?}"),
        },
    }
}

/// What a daemon that was signalled must have done: exited 0 within the
/// shutdown deadline and left nothing behind. Returns every way it did not.
fn stop_verdict(project: &Project, daemon: &mut Foreground, what: &str) -> Vec<String> {
    let status = daemon.wait_exit(SHUTDOWN);
    let mut problems = Vec::new();
    match status {
        None => problems.push(format!(
            "{what}: the daemon did not exit within {SHUTDOWN:?} and had to be killed"
        )),
        Some(status) if status.code() != Some(0) => problems.push(format!(
            "{what}: the daemon ended with {}, not a clean exit 0",
            describe(Some(status))
        )),
        Some(_) => {}
    }
    if status.is_some() {
        problems.extend(residue(project, &daemon.socket));
    }
    problems
}

fn assert_verdict(problems: &[String], daemon: &Foreground) {
    assert!(
        problems.is_empty(),
        "{}\n{}",
        problems.join("\n"),
        daemon.transcript()
    );
}

fn spawn_ready(project: &Project, args: &[&str]) -> Foreground {
    let mut daemon = Foreground::spawn(project, args);
    if let Err(why) = daemon.await_listening() {
        panic!(
            "`orch {}` never became ready: {why}\n{}",
            args.join(" "),
            daemon.transcript()
        );
    }
    daemon
}

/// The steady-state contract: a daemon that announced `listening` stops on
/// `signal` within the shutdown deadline, exits 0 and leaves nothing behind.
fn steady_state_stop(args: &[&str], signal: Signal) {
    let project = Project::new();
    let mut daemon = spawn_ready(&project, args);

    // What shutdown has to undo is really there: not a refusal that passes by
    // having created nothing.
    assert!(daemon.socket.exists(), "ready but the socket is absent");
    assert_eq!(
        lock_holder(&project),
        Some(daemon.pid.as_raw()),
        "ready but the holder record does not name the child"
    );
    assert_eq!(guard_held(&project), Ok(true), "ready but no data lock");

    daemon.signal(signal);
    let problems = stop_verdict(
        &project,
        &mut daemon,
        &format!("{signal:?} after readiness"),
    );
    assert_verdict(&problems, &daemon);
}

#[test]
fn run_watch_exits_on_sigint() {
    steady_state_stop(&["run", "--watch"], Signal::SIGINT);
}

#[test]
fn serve_exits_on_sigterm() {
    // The daemon case, and the one that matters most: a service manager sends
    // `SIGTERM` and escalates to `SIGKILL` if the process does not go, which
    // would leave the lock file behind for every later invocation.
    steady_state_stop(&["serve", "--log-format", "json"], Signal::SIGTERM);
}

#[test]
fn serve_exits_on_sighup() {
    steady_state_stop(&["serve", "--log-format", "json"], Signal::SIGHUP);
}

/// Wait until the child, started with its database open held by `gate`, is
/// provably inside bring-up and before both READY and the discovery write: the
/// library reports the PID inside the held open (the launcher's child when
/// `launcher`), the holder record names it, the data lock is held, the
/// endpoint is not bound, no record exists and nothing was announced. A child
/// that exits first or never gets there fails the test.
#[cfg(target_os = "linux")]
fn await_stalled(project: &Project, daemon: &mut Foreground, gate: &Gate, launcher: bool) -> Pid {
    let owner = gate.await_entered(daemon, "database open");
    assert_eq!(
        owner != daemon.pid,
        launcher,
        "the held open is in the wrong process"
    );
    assert_eq!(
        lock_holder(project),
        Some(owner.as_raw()),
        "the held open is not inside bring-up: the holder record does not name its process"
    );
    assert_eq!(
        guard_held(project),
        Ok(true),
        "the held open is not inside bring-up: no data lock"
    );
    assert_eq!(
        present(&daemon.socket),
        Ok(false),
        "the endpoint is already bound, so the stall is not in the window under test"
    );
    assert_eq!(
        present(&daemon::native::endpoint_record(project.root())),
        Ok(false),
        "a discovery record is already published"
    );
    assert!(
        !daemon.stdout.lock().expect("child output").announced,
        "readiness was announced before the held open:\n{}",
        daemon.transcript()
    );
    owner
}

/// A signal that arrives while the daemon is stalled in start-up wins: the
/// daemon exits 0 within the shutdown deadline although the open it was
/// stalled in never completes, announces nothing, and leaves no socket,
/// discovery record or held data lock.
#[cfg(target_os = "linux")]
fn stalled_start_stop(args: &[&str], signal: Signal) {
    let project = Project::new();
    let gate = Gate::database_open();
    let mut daemon = Foreground::spawn_gated(&project, args, &gate);
    await_stalled(&project, &mut daemon, &gate, false);

    daemon.signal(signal);
    let problems = stop_verdict(
        &project,
        &mut daemon,
        &format!("{signal:?} during a stalled start-up"),
    );
    assert_verdict(&problems, &daemon);
    // The stall was held to the end: the stop did not wait for it.
    assert_eq!(present(&gate.resume()), Ok(false), "the open was released");
    daemon.assert_no_readiness();
}

#[cfg(target_os = "linux")]
#[test]
fn run_watch_stops_when_sigint_arrives_during_a_stalled_start_up() {
    stalled_start_stop(&["run", "--watch"], Signal::SIGINT);
}

#[cfg(target_os = "linux")]
#[test]
fn serve_stops_when_sigterm_arrives_during_a_stalled_start_up() {
    stalled_start_stop(&["serve", "--log-format", "json"], Signal::SIGTERM);
}

#[cfg(target_os = "linux")]
#[test]
fn serve_stops_when_sighup_arrives_during_a_stalled_start_up() {
    stalled_start_stop(&["serve", "--log-format", "json"], Signal::SIGHUP);
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_start_stops_when_sigterm_arrives_during_a_stalled_start_up() {
    stalled_start_stop(&["daemon", "start"], Signal::SIGTERM);
}

// Python's standard library exposes pidfds without a new Rust dependency.
#[cfg(target_os = "linux")]
const DETACHED_SUPERVISOR: &str = r#"
import ctypes
import os
import select
import signal
import subprocess
import sys
import time

executable, root, *args = sys.argv[1:]
observe = os.WEXITED | os.WNOHANG | os.WNOWAIT

def detach_target(launcher, pid):
    if pid <= 0 or pid == launcher.pid:
        raise ValueError("invalid detached child PID")
    fd = os.pidfd_open(pid)
    try:
        parent = f"PPid:\t{launcher.pid}".encode()
        with open(f"/proc/{pid}/status", "rb") as status:
            if parent not in status.read(65537).splitlines():
                raise ValueError("detached target is not a child of the retained launcher")
        if not os.path.samefile(f"/proc/{pid}/exe", executable):
            raise ValueError("unexpected detached executable")
        if os.path.realpath(f"/proc/{pid}/cwd") != os.path.realpath(root):
            raise ValueError("detached target is outside the fixture project")
        # The detached child leads its own session before it takes any lock.
        if os.getsid(pid) != pid:
            raise ValueError("detached target does not lead its own session")
        signal.pidfd_send_signal(fd, signal.SIGTERM)
        return fd
    except BaseException:
        os.close(fd)
        raise

def reap_adopted(deadline):
    found = False
    while time.monotonic() < deadline:
        try:
            os.waitid(os.P_ALL, 0, observe)
        except ChildProcessError:
            return found

        # Only this single-threaded supervisor reaps its children. A child
        # that exits during this snapshot keeps its PID until waitpid below.
        with open("/proc/thread-self/children", "rb") as children:
            data = children.read(65537)
        if len(data) > 65536:
            raise RuntimeError("child list exceeded the fixture bound")
        if not data:
            time.sleep(0.01)
        for pid in map(int, data.split()):
            os.waitid(os.P_PID, pid, observe)  # confirm it is our child
            fd = os.pidfd_open(pid)
            try:
                try:
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
                except ProcessLookupError:  # exited after pidfd_open
                    pass
                if not select.select([fd], [], [], max(0, deadline - time.monotonic()))[0]:
                    raise TimeoutError("adopted child did not exit")
                os.waitpid(pid, 0)
                found = True
            finally:
                os.close(fd)
    raise TimeoutError("could not drain all adopted children")

def main():
    # PR_SET_CHILD_SUBREAPER, from Linux prctl.h. Set it before anything forks.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "cannot become fixture subreaper")
    probe = os.pidfd_open(os.getpid())
    try:
        signal.pidfd_send_signal(probe, 0)
        with open("/proc/thread-self/children", "rb") as children:
            if children.read(1):
                raise RuntimeError("fixture supervisor started with children")
    finally:
        os.close(probe)

    launcher = subprocess.Popen([executable, *args], stdin=subprocess.DEVNULL)
    target = None
    abandoned = False
    try:
        while launcher.poll() is None:
            if select.select([sys.stdin.buffer], [], [], 0.01)[0]:
                request = sys.stdin.buffer.readline(32)
                if not request:
                    abandoned = True
                    break
                if target is not None or not request.endswith(b"\n") or not request[:-1].isdigit():
                    raise ValueError("invalid detached signal request")
                target = detach_target(launcher, int(request))
                print("fixture sent TERM through pidfd", file=sys.stderr, flush=True)
    finally:
        try:
            launcher.kill()  # Popen owns its wait and skips signalling after exit.
            launcher.wait(timeout=5)
            orphaned = reap_adopted(time.monotonic() + 5)
            if not abandoned and (orphaned or (
                    target is not None and not select.select([target], [], [], 0)[0])):
                raise RuntimeError("launcher exited with a detached child still to clean up")
        finally:
            if target is not None:
                os.close(target)

    return 0 if abandoned else launcher.returncode

try:
    result = main()
except Exception as error:
    print(f"fixture supervisor failed: {error}", file=sys.stderr, flush=True)
    result = 125
sys.exit(result if result >= 0 else 128 - result)
"#;

#[cfg(target_os = "linux")]
fn supervisor_command(
    project: &Project,
    executable: &Path,
    args: &[&str],
    short: &Path,
    socket: &Path,
) -> Command {
    let mut command = fixture_command(
        Path::new("/usr/bin/python3"),
        &project.root().join("home"),
        project.root(),
    );
    // The subreaper is private to one fixture. When the launcher is stopped
    // and reaped, its children (including a child still before exec or PID
    // publication) can only reparent here, even if they called setsid.
    command
        .current_dir(project.root())
        .args(["-I", "-S", "-c", DETACHED_SUPERVISOR])
        .arg(executable)
        .arg(project.root())
        .args(args)
        .stdin(Stdio::piped());
    daemon::apply_env(&mut command, socket, short);
    command
}

#[cfg(target_os = "linux")]
fn supervised_launcher(
    project: &Project,
    executable: &Path,
    args: &[&str],
    short: tempfile::TempDir,
    socket: PathBuf,
) -> Foreground {
    let command = supervisor_command(project, executable, args, short.path(), &socket);
    Foreground::from_command(command, short, socket)
}

/// `orch daemon start --detach` returns success only once its child is READY.
/// A child stopped during bring-up must leave no held lock, record or endpoint.
#[cfg(target_os = "linux")]
#[test]
fn a_detached_start_that_is_stopped_before_ready_is_a_failed_start() {
    let project = Project::new();
    let gate = Gate::database_open();
    let (short, socket) = daemon::short_socket();
    let mut command = supervisor_command(
        &project,
        &orch_binary(),
        &["daemon", "start", "--detach"],
        short.path(),
        &socket,
    );
    gate.apply(&mut command);
    let mut launcher = Foreground::from_command(command, short, socket);
    let child = await_stalled(&project, &mut launcher, &gate, true);

    writeln!(
        launcher.control.as_mut().expect("supervisor input"),
        "{child}"
    )
    .expect("request TERM for the detached child");
    let status = launcher.wait_exit(SHUTDOWN);
    assert_eq!(
        status.and_then(|status| status.code()),
        Some(1),
        "expected a failed launch:\n{}",
        launcher.transcript()
    );
    launcher.assert_no_readiness();
    let stderr = launcher.stderr();
    assert!(
        stderr.contains("fixture sent TERM through pidfd")
            && stderr.contains("did not become ready"),
        "the stop or failed start was not witnessed:\n{}",
        launcher.transcript()
    );
    assert_eq!(present(&gate.resume()), Ok(false), "the open was released");
    let problems = residue(&project, &launcher.socket);
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// Unwind after a synthetic child has left the launcher group, before any
/// PID lock is written. Its private connection stays open until it exits.
#[cfg(target_os = "linux")]
#[test]
fn an_early_unwind_cleans_a_detached_child_before_pid_publication() {
    use std::os::unix::net::UnixListener;

    let project = Project {
        dir: daemon::switch_fixture::ProjectDir::new(),
    };
    fs::create_dir(project.root().join("home")).unwrap();
    let (short, socket) = daemon::short_socket();
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    let launcher = supervised_launcher(
        &project,
        Path::new("/usr/bin/python3"),
        &[
            "-I",
            "-S",
            "-c",
            r#"
import os
import signal
import socket
if os.fork() == 0:
    os.setsid()
    with socket.socket(socket.AF_UNIX) as witness:
        witness.connect(os.environ["ORCH_SOCKET"])
        witness.sendall(b"stalled")
        while True:
            signal.pause()
else:
    os.wait()
"#,
        ],
        short,
        socket,
    );
    let deadline = Instant::now() + SHUTDOWN;
    let mut witness = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "no early child:\n{}",
                    launcher.transcript()
                );
                std::thread::sleep(POLL);
            }
            Err(error) => panic!("cannot accept early child witness: {error}"),
        }
    };
    witness.set_read_timeout(Some(SHUTDOWN)).unwrap();
    let mut marker = [0; 7];
    witness.read_exact(&mut marker).unwrap();
    assert_eq!(&marker, b"stalled");
    assert_eq!(
        present(&project.root().join(".orchestry/orchestry.lock")),
        Ok(false)
    );

    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _launcher = launcher;
        std::panic::resume_unwind(Box::new("synthetic early unwind"));
    }));
    assert!(unwind.is_err());
    assert_eq!(
        witness
            .read(&mut [0])
            .expect("the detached child must exit"),
        0
    );
}

/// An `LD_PRELOAD` library that holds the `fsync` of the discovery record's
/// private stage (`run/daemon.json.*.tmp` in the data directory), once, until the
/// test creates its resume file. It delays the genuine daemon's own sync, so
/// the stall is the real write-and-sync window rather than a stand-in. Its
/// hold is long (two minutes), so a daemon that does not stop on a signal
/// fails the test's own bound instead of being rescued by the library. Like the
/// importer's read gate (`import_read_gate.c`), it models the lifetime of an
/// uninterruptible sync; it cannot reproduce a kernel D-state.
#[cfg(target_os = "linux")]
const PUBLISH_GATE: &str = r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int fsync(int fd) {
    int (*real)(int) = dlsym(RTLD_NEXT, "fsync");
    const char *entered = getenv("WATCH_SHUTDOWN_GATE_ENTERED");
    const char *resume = getenv("WATCH_SHUTDOWN_GATE_RESUME");
    char link[64], target[4096];
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    ssize_t size = readlink(link, target, sizeof(target) - 1);
    if (entered && resume && size > 4) {
        target[size] = '\0';
        const char *name = strrchr(target, '/');
        if (name && strncmp(name, "/daemon.json.", sizeof("/daemon.json.") - 1) == 0 &&
            strcmp(target + size - 4, ".tmp") == 0) {
            int note = open(entered, O_WRONLY | O_CREAT | O_EXCL, 0600);
            if (note >= 0) {
                dprintf(note, "%d\n", getpid());
                close(note);
                for (int i = 0; i < 12000 && access(resume, F_OK) != 0; ++i)
                    usleep(10000);
            }
        }
    }
    return real(fd);
}
"#;

/// An `LD_PRELOAD` library that holds the first `open` of a file named
/// `orch.db`, until the test creates its resume file, for two minutes at most.
/// `orch init` runs without it.
#[cfg(target_os = "linux")]
const DATABASE_GATE: &str = r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef int (*open_fn)(const char *, int, ...);

static void hold(const char *path, open_fn real) {
    const char *entered = getenv("WATCH_SHUTDOWN_GATE_ENTERED");
    const char *resume = getenv("WATCH_SHUTDOWN_GATE_RESUME");
    const char *name = strrchr(path, '/');
    if (!entered || !resume || !name || strcmp(name, "/orch.db") != 0)
        return;
    int note = real(entered, O_WRONLY | O_CREAT | O_EXCL, 0600);
    if (note < 0)
        return;
    dprintf(note, "%d\n", getpid());
    close(note);
    for (int i = 0; i < 12000 && access(resume, F_OK) != 0; ++i)
        usleep(10000);
}

#define GATED(symbol)                                                      \
    int symbol(const char *path, int flags, ...) {                         \
        open_fn real = (open_fn)dlsym(RTLD_NEXT, #symbol);                 \
        mode_t mode = 0;                                                   \
        if (flags & (O_CREAT | __O_TMPFILE)) {                             \
            va_list arguments;                                             \
            va_start(arguments, flags);                                    \
            mode = va_arg(arguments, mode_t);                              \
            va_end(arguments);                                             \
        }                                                                  \
        hold(path, real);                                                  \
        return real(path, flags, mode);                                    \
    }

GATED(open)
GATED(open64)
"#;

/// A compiled gate library and the two files that steer it.
#[cfg(target_os = "linux")]
struct Gate {
    dir: tempfile::TempDir,
    library: PathBuf,
}

#[cfg(target_os = "linux")]
impl Gate {
    fn discovery_sync() -> Gate {
        Gate::compile(PUBLISH_GATE)
    }

    fn database_open() -> Gate {
        Gate::compile(DATABASE_GATE)
    }

    fn compile(code: &str) -> Gate {
        let dir = tempfile::tempdir().expect("gate directory");
        let source = dir.path().join("gate.c");
        fs::write(&source, code).expect("write the gate source");
        let library = dir.path().join("gate.so");
        // Keep compiler and linker configuration inside this synthetic fixture.
        let compiled = Command::new("/usr/bin/cc")
            .env_clear()
            .current_dir(dir.path())
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", dir.path())
            .env("TMPDIR", dir.path())
            .stdin(Stdio::null())
            .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror"])
            .arg(&source)
            .args(["-ldl", "-o"])
            .arg(&library)
            .output()
            .expect("the stall regressions require cc");
        assert!(compiled.status.success(), "{compiled:?}");
        Gate { dir, library }
    }

    fn entered(&self) -> PathBuf {
        self.dir.path().join("entered")
    }

    fn resume(&self) -> PathBuf {
        self.dir.path().join("resume")
    }

    fn apply(&self, command: &mut Command) {
        command
            .env("LD_PRELOAD", &self.library)
            .env("WATCH_SHUTDOWN_GATE_ENTERED", self.entered())
            .env("WATCH_SHUTDOWN_GATE_RESUME", self.resume());
    }

    fn release(&self) {
        fs::write(self.resume(), b"").expect("release the gate");
    }

    /// The PID the library reported from inside the call it holds.
    fn await_entered(&self, daemon: &mut Foreground, what: &str) -> Pid {
        let deadline = Instant::now() + READY;
        loop {
            if let Ok(text) = fs::read_to_string(self.entered())
                && let Ok(pid) = text.trim().parse::<i32>()
                && pid > 0
            {
                return Pid::from_raw(pid);
            }
            assert!(
                Instant::now() < deadline,
                "no {what} was held within {READY:?}:\n{}",
                daemon.transcript()
            );
            if let Some(status) = daemon.poll_exit() {
                panic!(
                    "the child ended ({}) before its {what}:\n{}",
                    describe(Some(status)),
                    daemon.transcript()
                );
            }
            std::thread::sleep(POLL);
        }
    }
}

/// The daemon's private discovery stage names in a fresh synthetic project.
#[cfg(target_os = "linux")]
fn discovery_stages(project: &Project) -> Vec<PathBuf> {
    let data = daemon::native::data_dir(project.root());
    [data.join("run"), data]
        .into_iter()
        .flat_map(|dir| fs::read_dir(dir).expect("data or run directory"))
        .map(|entry| entry.expect("entry").path())
        .filter(|path| {
            let name = path.file_name().expect("file name").as_encoded_bytes();
            name.starts_with(b"daemon.json.") || name.starts_with(b".daemon.json.")
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn assert_no_held_discovery_stage_after_exit(project: &Project, gate: &Gate) {
    assert_eq!(present(&gate.resume()), Ok(false), "the sync was released");
    // A clean stop must remove the directory entry while the writer is still
    // blocked. Process exit can bypass the writer's destructors.
    let stages = discovery_stages(project);
    assert!(
        stages.is_empty(),
        "discovery stages survived a clean stop with sync held: {stages:?}"
    );
}

/// Wait until the daemon is provably stalled in the sync of its private
/// discovery stage, and return the PID that is. The library reports its own
/// PID from inside the held `fsync`; a daemon that exits first, or never gets
/// there, fails the test. Before anything is signalled, the test also requires
/// what makes the window the one under test: the holder record names that PID
/// (the launcher's child when `launcher`), the data lock is held, the endpoint is
/// bound but nothing is published, and nothing has been announced.
#[cfg(target_os = "linux")]
fn await_publication_stall(
    project: &Project,
    daemon: &mut Foreground,
    gate: &Gate,
    launcher: bool,
) -> Pid {
    use std::os::unix::fs::FileTypeExt;

    let owner = gate.await_entered(daemon, "discovery sync");
    assert_eq!(
        owner != daemon.pid,
        launcher,
        "the held sync is in the wrong process"
    );
    assert_eq!(
        lock_holder(project),
        Some(owner.as_raw()),
        "the held sync is not inside bring-up: the holder record does not name its process"
    );
    assert_eq!(
        guard_held(project),
        Ok(true),
        "no data lock during the held sync"
    );
    assert!(
        fs::symlink_metadata(&daemon.socket).is_ok_and(|meta| meta.file_type().is_socket()),
        "the endpoint is not bound, so a client has nothing to queue on"
    );
    assert_eq!(
        present(&daemon::native::endpoint_record(project.root())),
        Ok(false),
        "a discovery record is already published"
    );
    let stages = discovery_stages(project);
    assert_eq!(
        stages.len(),
        1,
        "expected one held discovery stage: {stages:?}"
    );
    assert_eq!(
        stages[0].parent(),
        Some(
            daemon::native::data_dir(project.root())
                .join("run")
                .as_path()
        ),
        "the held discovery stage is outside the private run directory"
    );
    assert!(
        !daemon.stdout.lock().unwrap().announced,
        "readiness was announced during the held sync:\n{}",
        daemon.transcript()
    );
    owner
}

/// A real `orch daemon status` client of the private endpoint. Its output goes
/// to files, so a client that is never answered cannot fill a pipe.
#[cfg(target_os = "linux")]
struct StatusClient {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
    _dir: tempfile::TempDir,
}

#[cfg(target_os = "linux")]
impl StatusClient {
    fn spawn(project: &Project, socket: &Path) -> StatusClient {
        let dir = tempfile::tempdir().expect("client directory");
        let (stdout, stderr) = (dir.path().join("out"), dir.path().join("err"));
        let mut command = orch(&project.root().join("home"), project.root());
        daemon::apply_env(
            &mut command,
            socket,
            socket.parent().expect("socket directory"),
        );
        let child = command
            .args(["daemon", "status"])
            .stdout(fs::File::create(&stdout).expect("client stdout"))
            .stderr(fs::File::create(&stderr).expect("client stderr"))
            .spawn()
            .expect("spawn the status client");
        StatusClient {
            child,
            stdout,
            stderr,
            _dir: dir,
        }
    }

    /// Whether the client succeeded and what it printed. A client that does
    /// not finish within the shutdown bound fails the test.
    fn finish(&mut self) -> (bool, String) {
        let deadline = Instant::now() + SHUTDOWN;
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("poll the status client") {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "the status client never finished"
            );
            std::thread::sleep(POLL);
        };
        let text = |path: &Path| fs::read_to_string(path).unwrap_or_default();
        (
            status.success(),
            format!("{}{}", text(&self.stdout), text(&self.stderr)),
        )
    }
}

#[cfg(target_os = "linux")]
impl Drop for StatusClient {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A stop that arrives while the daemon is held in the sync of its discovery
/// record wins, although that sync never returns: exit 0 within the shutdown
/// deadline with no `listening` line, no discovery stage or published record,
/// no socket, and the data lock released. The status client
/// launched before the signal must fail.
#[cfg(target_os = "linux")]
fn publication_stalled_start_stop(args: &[&str], signal: Signal) {
    let project = Project::new();
    let gate = Gate::discovery_sync();
    let mut daemon = Foreground::spawn_gated(&project, args, &gate);
    await_publication_stall(&project, &mut daemon, &gate, false);
    let mut client = StatusClient::spawn(&project, &daemon.socket);

    daemon.signal(signal);
    let problems = stop_verdict(
        &project,
        &mut daemon,
        &format!("{signal:?} during a stalled discovery publication"),
    );
    assert_verdict(&problems, &daemon);
    assert_no_held_discovery_stage_after_exit(&project, &gate);
    daemon.assert_no_readiness();
    assert_eq!(
        present(&daemon::native::endpoint_record(project.root())),
        Ok(false)
    );
    let (served, text) = client.finish();
    assert!(
        !served && !text.contains("dispatch"),
        "a client was served by a stopped start:\n{text}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn run_watch_stops_when_sigint_arrives_during_a_stalled_discovery_publication() {
    publication_stalled_start_stop(&["run", "--watch"], Signal::SIGINT);
}

#[cfg(target_os = "linux")]
#[test]
fn serve_stops_when_sigterm_arrives_during_a_stalled_discovery_publication() {
    publication_stalled_start_stop(&["serve", "--log-format", "json"], Signal::SIGTERM);
}

#[cfg(target_os = "linux")]
#[test]
fn serve_stops_when_sighup_arrives_during_a_stalled_discovery_publication() {
    publication_stalled_start_stop(&["serve", "--log-format", "json"], Signal::SIGHUP);
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_start_stops_when_sigterm_arrives_during_a_stalled_discovery_publication() {
    publication_stalled_start_stop(&["daemon", "start"], Signal::SIGTERM);
}

/// The control for the stop tests: the same held sync, released with no stop,
/// publishes the record, prints `listening` and serves a real client. It
/// fails when the gate never holds anything, or when nothing can be admitted.
#[cfg(target_os = "linux")]
#[test]
fn releasing_a_stalled_discovery_publication_without_a_stop_announces_and_admits() {
    let project = Project::new();
    let gate = Gate::discovery_sync();
    let mut daemon = Foreground::spawn_gated(&project, &["serve", "--log-format", "json"], &gate);
    await_publication_stall(&project, &mut daemon, &gate, false);

    gate.release();
    daemon.await_listening().unwrap_or_else(|why| {
        panic!(
            "a released start never became ready: {why}\n{}",
            daemon.transcript()
        )
    });
    assert_eq!(
        present(&daemon::native::endpoint_record(project.root())),
        Ok(true)
    );
    let (served, text) = StatusClient::spawn(&project, &daemon.socket).finish();
    assert!(
        served && text.contains("dispatch ON"),
        "not admitted:\n{text}"
    );

    daemon.signal(Signal::SIGTERM);
    let problems = stop_verdict(
        &project,
        &mut daemon,
        "SIGTERM after a released publication",
    );
    assert_verdict(&problems, &daemon);
    assert_eq!(
        present(&daemon::native::endpoint_record(project.root())),
        Ok(false)
    );
}

/// A detached start stopped during the held sync fails its launch: the
/// launcher exits 1 without readiness, nothing is served and nothing is left.
#[cfg(target_os = "linux")]
#[test]
fn a_detached_start_stopped_during_a_stalled_discovery_publication_is_a_failed_start() {
    let project = Project::new();
    let gate = Gate::discovery_sync();
    let (short, socket) = daemon::short_socket();
    let mut command = supervisor_command(
        &project,
        &orch_binary(),
        &["daemon", "start", "--detach"],
        short.path(),
        &socket,
    );
    gate.apply(&mut command);
    let mut launcher = Foreground::from_command(command, short, socket);
    let child = await_publication_stall(&project, &mut launcher, &gate, true);
    let mut client = StatusClient::spawn(&project, &launcher.socket);

    writeln!(
        launcher.control.as_mut().expect("supervisor input"),
        "{child}"
    )
    .expect("request TERM for the detached child");
    let status = launcher.wait_exit(SHUTDOWN);
    assert_eq!(
        status.and_then(|status| status.code()),
        Some(1),
        "expected a failed launch:\n{}",
        launcher.transcript()
    );
    assert_no_held_discovery_stage_after_exit(&project, &gate);
    launcher.assert_no_readiness();
    let stderr = launcher.stderr();
    assert!(
        stderr.contains("fixture sent TERM through pidfd")
            && stderr.contains("did not become ready"),
        "the stop or failed start was not witnessed:\n{}",
        launcher.transcript()
    );
    let problems = residue(&project, &launcher.socket);
    assert!(problems.is_empty(), "{}", problems.join("\n"));
    assert_eq!(
        present(&daemon::native::endpoint_record(project.root())),
        Ok(false)
    );
    let (served, text) = client.finish();
    assert!(
        !served && !text.contains("dispatch"),
        "a client was served by a stopped detached start:\n{text}"
    );
}

/// The leader exits first. Its inherited pipe stays open in a group member
/// until the fixture finishes group cleanup.
#[cfg(target_os = "linux")]
#[test]
fn foreground_exit_cleans_the_group_before_reaping_its_leader() {
    let (short, socket) = daemon::short_socket();
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .args(["-c", "/bin/sleep 60 & exit 2"])
        .stdin(Stdio::null());
    let mut child = Foreground::from_command(command, short, socket);
    assert_eq!(child.wait_exit(SHUTDOWN).and_then(|s| s.code()), Some(2));
    child
        .finish_stdout()
        .expect("group member must release stdout");
}

#[test]
fn readiness_after_the_diagnostic_excerpt_is_still_observed() {
    let want = b"listening fixture";
    for line in [want.as_slice(), b"dispatch off"] {
        let mut bytes = vec![b'x'; KEPT];
        bytes.push(b'\n');
        bytes.extend_from_slice(line);
        bytes.push(b'\n');
        let output = Mutex::new(Output::default());
        scan_stdout(bytes.as_slice(), want, &output, || {}).unwrap();
        let output = output.into_inner().unwrap();
        assert!(output.announced, "late readiness escaped the scan");
    }
}

#[test]
fn an_overflow_cannot_prove_readiness_was_absent() {
    let bytes = vec![b'x'; OUTPUT_LIMIT + 1];
    let output = Mutex::new(Output::default());
    assert!(
        scan_stdout(bytes.as_slice(), b"listening fixture", &output, || {})
            .unwrap_err()
            .contains("exceeded")
    );
}

#[test]
fn a_read_error_cannot_prove_readiness_was_absent() {
    struct BrokenPipe;
    impl Read for BrokenPipe {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("synthetic read failure"))
        }
    }

    let output = Mutex::new(Output::default());
    assert!(
        scan_stdout(BrokenPipe, b"listening fixture", &output, || {})
            .unwrap_err()
            .contains("synthetic read failure")
    );
}

/// Negative control: the verdict has to see the very symptoms CI reported. A
/// daemon killed outright leaves its record and socket and ends by a signal;
/// were the verdict blind to them, every test above would pass vacuously.
#[test]
fn the_verdict_reports_a_daemon_that_was_killed_instead_of_stopped() {
    let project = Project::new();
    let mut daemon = spawn_ready(&project, &["serve", "--log-format", "json"]);
    daemon.signal(Signal::SIGKILL);
    let problems = stop_verdict(&project, &mut daemon, "SIGKILL after readiness");
    let all = problems.join("\n");
    assert!(all.contains("killed by signal 9"), "{all}");
    assert!(all.contains("the socket"), "{all}");
    assert!(all.contains("the discovery record"), "{all}");
}

/// Negative control for the start-up scenarios: a stalled daemon that is
/// killed must be reported as killed. CHANGED: before bind a native start has
/// no socket or record to leave, and `orch.lock` stays after any exit, so the
/// 1.0 "PID lock outlived" report has no counterpart.
#[cfg(target_os = "linux")]
#[test]
fn the_verdict_reports_a_stalled_start_that_was_killed_instead_of_stopped() {
    let project = Project::new();
    let gate = Gate::database_open();
    let mut daemon = Foreground::spawn_gated(&project, &["serve", "--log-format", "json"], &gate);
    let owner = await_stalled(&project, &mut daemon, &gate, false);
    daemon.signal(Signal::SIGKILL);
    let problems = stop_verdict(&project, &mut daemon, "SIGKILL during a stalled start-up");
    let all = problems.join("\n");
    assert!(all.contains("killed by signal 9"), "{all}");
    assert_eq!(lock_holder(&project), Some(owner.as_raw()));
}

/// Negative control: a start that is refused before it ever listens (here by
/// the agent-context gate) must read as "never ready", not as a daemon that
/// stopped cleanly with nothing left behind.
#[test]
fn a_refused_start_is_not_mistaken_for_a_clean_stop() {
    let project = Project::new();
    let mut daemon = Foreground::spawn_with(
        &project,
        &["serve", "--log-format", "json"],
        &[("ORCH_TASK_ID", "tsk_fixture")],
    );
    let why = daemon.await_listening().unwrap_err();
    assert!(why.contains("exited"), "{why}");
    assert_eq!(daemon.wait_exit(SHUTDOWN).and_then(|s| s.code()), Some(2));
}

/// Negative control for the readiness wait: it judges "never ready" only once
/// the child's stdout is closed, so a line that is in the pipe when the child
/// exits is seen, and a child that exits without one is reported.
#[test]
fn the_readiness_wait_reads_the_pipe_to_its_end_before_it_judges() {
    let run = |script: &str| {
        let (short, socket) = daemon::short_socket();
        let mut command = Command::new("/bin/sh");
        command
            .env_clear()
            .args(["-c", script, "sh"])
            .arg(&socket)
            .stdin(Stdio::null());
        let mut child = Foreground::from_command(command, short, socket);
        child.await_listening()
    };
    assert_eq!(run(r#"printf 'listening %s\n' "$1"; exit 2"#), Ok(()));
    let never = run("exit 2").unwrap_err();
    assert!(
        never.contains("exit code 2") && never.contains("before `listening"),
        "{never}"
    );
}

/// Negative control for the stall witness: a program that opens another file is
/// not a stall, and one held inside its open of an `orch.db` is, until released.
#[cfg(target_os = "linux")]
#[test]
fn the_stall_witness_needs_a_reader_inside_the_read() {
    let files = tempfile::tempdir().expect("witness directory");
    let gate = Gate::database_open();
    let read = |name: &str| {
        let file = files.path().join(name);
        fs::write(&file, b"invented").expect("invented file");
        let (short, socket) = daemon::short_socket();
        let mut command = Command::new("/bin/cat");
        command.env_clear().arg(&file).stdin(Stdio::null());
        gate.apply(&mut command);
        Foreground::from_command(command, short, socket)
    };

    let mut other = read("orch.db-other");
    assert_eq!(other.wait_exit(SHUTDOWN).and_then(|s| s.code()), Some(0));
    assert_eq!(present(&gate.entered()), Ok(false), "another file was held");

    let mut held = read("orch.db");
    let owner = gate.await_entered(&mut held, "database open");
    assert_eq!(owner, held.pid);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(held.poll_exit(), None, "the open finished while held");
    gate.release();
    assert_eq!(held.wait_exit(SHUTDOWN).and_then(|s| s.code()), Some(0));
}
