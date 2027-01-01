//! The one place binary-level fixtures get an explicit test daemon (T2b).
//!
//! Every fixture that runs the `orch` binary against a throwaway project
//! starts its own daemon here, on an isolated socket, and stops it before the
//! test ends. No test may reach a real project's daemon or `~/.orchestry`.
//!
//! # Socket-path scheme
//!
//! * The socket lives at `<short>/s`, where `<short>` is a fresh `0700`
//!   directory under `TMPDIR`. If the full path would exceed 100 bytes,
//!   the fixture creates its private directory under `/tmp` instead.
//! * `ORCH_SOCKET=<short>/s` is the only endpoint the daemon binds and the
//!   clients dial. `ORCH_TEST_SOCKET_ROOT=<short>` makes the client refuse any
//!   socket outside that directory, so a stray environment cannot send a
//!   fixture to someone else's daemon.
//! * [`TestDaemon::apply`] gives child commands the fixture's socket and data
//!   home and clears an inherited data-directory override. The project,
//!   `HOME` and data home layout is [`native`]'s; a project is prepared by it
//!   before `orch init`, or the daemon here cannot find it.
//!
//! # Lifecycle
//!
//! [`TestDaemon::start`] spawns a **foreground** `orch daemon start` in its
//! own process group (dispatch stays OFF, the daemon default), waits for its
//! `listening <socket>` line, and fails fast if the child exits first. It
//! fails before that spawn if the project's record is not in the data home it
//! is about to pass, which means `init` ran with another one.
//! [`TestDaemon::shutdown`] (also run by `Drop`) sends SIGTERM (the daemon's
//! documented clean exit, ~0.1 s; `orch daemon stop` polls for ~1 s, which adds
//! minutes to fixtures that start hundreds of daemons), falls back to SIGKILL
//! of the process group, and then takes a **process-table** snapshot (pids,
//! parents and process groups only, never a command line): nothing in the
//! daemon's group may survive, and no escaped descendant, known by this build's
//! `orch` as its executable *and* a working directory inside the fixture's
//! private folders (Linux only). The test's own clients (`orch web`, `orch mcp`,
//! what they start) are not the daemon's: they still descend from the test
//! process, which nothing the dead daemon started can. A process whose parent
//! chain is incomplete is read again and, if it stays unknown, ignored. What is
//! left of the daemon's group is killed; an escaped descendant is only named,
//! never signalled. Either one makes the teardown panic (unless the test is
//! already unwinding).
//!
//! The group is signalled only while the daemon child is unreaped, which keeps
//! its pid and group number from naming anyone else. Its exit is therefore
//! watched without reaping it, and it is reaped last. If something else reaped
//! it, nothing is signalled and the teardown fails.
//!
//! # Using it from a fixture
//!
//! * Start the daemon **last**, after everything the fixture writes by hand
//!   (a cached peer snapshot, a `remotes.yml`): a running daemon owns the
//!   state and its peer runtime rewrites `remotes/<alias>.json`.
//! * Own it next to the project directory so it is dropped first
//!   ([`OwnedDir`], or a struct with the daemon declared before the `TempDir`).
//! * Fixtures keyed by working directory (`orch(cwd)`) call
//!   [`register_project`] once and [`apply_for`] in their command constructor;
//!   launchers that take an env list (tmux `-e`) use [`env_pairs_for`].
//! * Every command is a daemon client since S2a-cli (`orch run <id>`, `run
//!   --all`, `run --once`, `serve --once` dispatch through the socket), so a
//!   fixture that runs agents needs the daemon, and a fixture that runs
//!   `orch serve` / `run --watch` in the foreground *is* its own daemon and
//!   must not own a second one ("already running", exit 4).
//! * The socket directory **must** be `0700` (the daemon refuses a group- or
//!   world-accessible one, exit 7 "must be owned by uid … with no group or
//!   world access"): `tempfile::Builder::tempdir_in("/tmp")` alone creates
//!   `0755`, so fixtures that need their own directory use [`short_socket`]
//!   (or add `.permissions(0o700)`).
//! * Agents, doctor probes and agent-CLI version probes run **in the daemon**,
//!   so a fake agent `PATH`, a recording directory or `ORCH_FAKE_VERSION`
//!   belong in the daemon's environment ([`TestDaemon::start_with_env`]), not
//!   on the client command.
//! * State a fixture writes by hand under `.orchestry/` goes in while no
//!   daemon runs ([`OwnedDir::with_daemon_stopped`], or `stop_daemon` /
//!   `start_daemon` on the fixture's own wrapper); a running daemon neither
//!   sees nor keeps it. Corruption that must be planted under a running
//!   daemon (a directory replaced by a file) is done in place.
//! * A fixture that spawns a foreground `serve` / `run --watch` / `daemon
//!   start` by hand waits for `orch daemon status` to succeed before it
//!   issues a client command: the socket listens a moment after the PID lock
//!   is taken.
//! * A fixture that builds a command before it has a daemon uses
//!   [`apply_env`]; a fixture that wants "no daemon" simply does not apply
//!   the socket env.
#![allow(dead_code, reason = "each test crate uses a subset of this module")]

#[path = "switch_fixture.rs"]
pub mod switch_fixture;

#[path = "native.rs"]
pub mod native;

use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use orch_proto::error::{ErrorBody, ErrorCode};
use sha2::{Digest, Sha256};

/// Deliberately path-free: the startup report withholds paths.
const OTHER_DATA_HOME: &str = "fixture init used another data home";

/// A pointed project is found through its record in the data home, so `init`
/// must have been given the data home the daemon will get. A project without a
/// pointer keeps its state in `.orchestry/` and has no record.
fn check_project_record(root: &Path, data_home: &Path) -> Result<(), &'static str> {
    let Ok(pointer) = fs::read_to_string(root.join(".orch-project")) else {
        return Ok(());
    };
    let id = pointer.strip_suffix('\n').unwrap_or(&pointer);
    let record = data_home
        .join("projects")
        .join(format!("{:x}", Sha256::digest(id.as_bytes())));
    if record.is_file() {
        Ok(())
    } else {
        Err(OTHER_DATA_HOME)
    }
}

/// Upper bound on readiness, `daemon stop` and group exit. Finite so a daemon
/// regression fails the test instead of hanging CI; generous because the whole
/// test binary shares the machine with other threads.
const WAIT: Duration = Duration::from_secs(30);
/// Slice between `try_wait` checks (an upper bound on exit-detection latency,
/// not a pacing delay).
const POLL: Duration = Duration::from_millis(20);
/// The longest socket path the daemon accepts.
const MAX_SOCKET_BYTES: usize = 100;

/// A running foreground test daemon plus its isolated socket directory.
pub struct TestDaemon {
    child: Reaped,
    pgid: i32,
    root: PathBuf,
    home: PathBuf,
    socket: PathBuf,
    short: tempfile::TempDir,
    /// Set once [`TestDaemon::shutdown`] has run to completion.
    done: bool,
}

impl TestDaemon {
    /// Start `orch daemon start` for the initialised project at `root`.
    ///
    /// `home` is the fixture's private `HOME`; the daemon also gets
    /// `ORCHESTRY_GLOBAL_CONFIG_PATH=<home>/global.yml` so it cannot read the
    /// developer's global config. The environment is otherwise cleared, with a
    /// `PATH` that holds no agent CLI (dispatch is OFF, so none is run).
    pub fn start(root: &Path, home: &Path) -> TestDaemon {
        Self::start_with_env(root, home, &[])
    }

    /// [`start`](Self::start) with extra daemon environment, applied last (so
    /// it may override `PATH`): for fixtures whose agents are fakes on a
    /// private `PATH`, which a daemon-spawned agent will need to find.
    pub fn start_with_env(root: &Path, home: &Path, extra: &[(&str, &Path)]) -> TestDaemon {
        switch_fixture::require_hosted_ci();
        let root = root.canonicalize().expect("project root exists");
        if let Err(why) = check_project_record(&root, &switch_fixture::data_home(&root)) {
            panic!("{why}");
        }
        native::private_dir(home);
        let home = home.canonicalize().expect("fixture HOME exists");
        let (short, socket) = short_socket();
        let err_path = short.path().join("daemon.err");
        let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
        command
            .env_clear()
            .current_dir(&root)
            .env("HOME", &home)
            .env("PATH", "/usr/bin:/bin")
            .env("NO_COLOR", "1")
            .env("TERM", "xterm-256color")
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", home.join("global.yml"))
            .env("ORCH_PROJECT_ROOT", &root)
            .env("ORCH_SOCKET", &socket)
            .env("ORCH_TEST_SOCKET_ROOT", short.path())
            .envs(extra.iter().copied())
            .args(["daemon", "start"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(fs::File::create(&err_path).expect("daemon stderr file"))
            .process_group(0);
        switch_fixture::apply_paths(&mut command, &root);
        let child = command.spawn().expect("spawn `orch daemon start`");
        // The guard is in place before anything else can fail.
        let mut daemon = TestDaemon {
            pgid: child.id().cast_signed(),
            child: Reaped(child),
            root,
            home,
            socket,
            short,
            done: false,
        };
        let lines = read_lines(daemon.child.0.stdout.take().expect("piped stdout"));
        daemon.await_ready(&lines, &err_path);
        daemon
    }

    fn await_ready(&mut self, lines: &Receiver<Option<String>>, err_path: &Path) {
        let deadline = Instant::now() + WAIT;
        let want = format!("listening {}", self.socket.display());
        let mut stdout_closed = false;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if stdout_closed {
                // EOF and process exit are separate events.
                std::thread::sleep(left.min(POLL));
            } else {
                match lines.recv_timeout(left.min(POLL)) {
                    Ok(Some(line)) if line == want => return,
                    Ok(Some(_)) if left > Duration::ZERO => continue,
                    Ok(Some(_)) | Err(RecvTimeoutError::Timeout) => {}
                    Ok(None) | Err(RecvTimeoutError::Disconnected) => stdout_closed = true,
                }
            }
            if matches!(observe(&mut self.child.0), Leader::Exited | Leader::Lost) {
                // Keep custody of the group until teardown has checked it.
                self.kill_group();
                let status = self.teardown(false);
                let (code, line) = startup_error_from_file(err_path);
                match status {
                    Some(status) => {
                        panic!("{}", startup_exit_message(status, code, line.as_deref()));
                    }
                    None => panic!(
                        "could not check test daemon readiness (exit status: unavailable, error CODE: unavailable, first error: unavailable)"
                    ),
                }
            }
            assert!(
                left > Duration::ZERO,
                "test daemon not ready within {WAIT:?} (exit status: unavailable, error CODE: unavailable, first error: unavailable)"
            );
        }
    }

    /// The isolated socket every client of this daemon must dial.
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    /// The directory holding the socket (`ORCH_TEST_SOCKET_ROOT`).
    pub fn socket_dir(&self) -> &Path {
        self.short.path()
    }

    /// The canonical project root the daemon owns.
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn pid(&self) -> u32 {
        self.child.0.id()
    }

    /// Point `command` at this daemon's socket and private data home.
    pub fn apply(&self, command: &mut Command) {
        switch_fixture::apply_paths(command, &self.root);
        apply_env(command, &self.socket, self.short.path());
    }

    /// The variables [`apply`](Self::apply) sets, as `KEY=value` strings, for
    /// launchers that take an environment list (`tmux new-session -e`).
    pub fn env_pairs(&self) -> Vec<String> {
        vec![
            format!("ORCH_SOCKET={}", self.socket.display()),
            format!("ORCH_TEST_SOCKET_ROOT={}", self.short.path().display()),
            format!(
                "ORCH_DATA_HOME={}",
                switch_fixture::data_home(&self.root).display()
            ),
        ]
    }

    /// `orch <args>` against this daemon, with the same cleared environment
    /// the daemon runs in (for control calls such as `daemon status`).
    pub fn control(&self, args: &[&str]) -> std::process::Output {
        self.try_control(args).unwrap_or_else(|why| panic!("{why}"))
    }

    /// [`control`](Self::control) that reports a timeout instead of panicking
    /// (teardown must not panic while a test is already unwinding).
    fn try_control(&self, args: &[&str]) -> Result<std::process::Output, String> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
        command
            .env_clear()
            .current_dir(&self.root)
            .env("HOME", &self.home)
            .env("PATH", "/usr/bin:/bin")
            .env("NO_COLOR", "1")
            .env("TERM", "xterm-256color")
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", self.home.join("global.yml"))
            .env("ORCH_PROJECT_ROOT", &self.root)
            .args(args)
            .stdin(Stdio::null())
            .process_group(0);
        self.apply(&mut command);
        output_within(command, WAIT)
    }

    /// Stop the daemon and prove nothing survived. Panics on a survivor.
    pub fn shutdown(mut self) {
        self.teardown(true);
    }

    /// The daemon's exit status, from the call that reaped it.
    fn teardown(&mut self, may_panic: bool) -> Option<ExitStatus> {
        if self.done {
            return None;
        }
        self.done = true;
        // Polite stop first: SIGTERM is the documented clean exit (the same
        // path as `daemon stop`, without that command's ~1 s client poll, which
        // would add minutes to fixtures that start hundreds of daemons). A
        // daemon that already died (a test that crashed it on purpose) is a
        // valid end state; the process-table check below is the verdict.
        if observe(&mut self.child.0) == Leader::Running {
            let _ = nix::sys::signal::kill(Pid::from_raw(self.pgid), Signal::SIGTERM);
        }
        if !self.wait_exit(WAIT) {
            self.kill_group();
        }
        let Survivors { group, escaped } = self.survivors();
        let unowned = match observe(&mut self.child.0) {
            // Without `waitid` an exit is only seen by reaping it, so `Lost`
            // says nothing about another reaper there.
            Leader::Lost if cfg!(target_os = "linux") => {
                Some("; the daemon was reaped elsewhere, so its group was not signalled".to_owned())
            }
            Leader::Unknown(errno) => Some(format!(
                "; the daemon could not be observed ({errno}), so no signal was sent"
            )),
            _ => None,
        };
        if !group.is_empty() {
            self.kill_group();
        }
        // Last: until here the unreaped child kept the group number ours.
        // Bounded: nothing says an unobserved child will ever exit.
        let status = reap(&mut self.child.0, WAIT);
        if group.is_empty() && escaped.is_empty() && unowned.is_none() {
            return status;
        }
        // An escaped process is reported, never signalled: by now its number
        // may name another process.
        let survivors: Vec<i32> = group.iter().chain(&escaped).copied().collect();
        let report = format!(
            "processes survived the test daemon teardown (pids {survivors:?}, socket dir {}); \
             escaped and left running: {escaped:?}{}",
            self.short.path().display(),
            unowned.unwrap_or_default()
        );
        if may_panic && !std::thread::panicking() {
            panic!("{report}");
        }
        eprintln!("test daemon teardown: {report}");
        status
    }

    fn wait_exit(&mut self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            match observe(&mut self.child.0) {
                Leader::Running => {}
                Leader::Exited | Leader::Lost => return true,
                // Waiting longer would not make it observable.
                Leader::Unknown(_) => return false,
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(POLL);
        }
    }

    /// SIGKILL the daemon's group, only while the unreaped child keeps the
    /// number its own.
    fn kill_group(&mut self) {
        if matches!(observe(&mut self.child.0), Leader::Running | Leader::Exited) {
            let _ = killpg(Pid::from_raw(self.pgid), Signal::SIGKILL);
        }
    }

    /// What is left beside the exited leader: another pgid member is a real
    /// leak.
    fn survivors(&self) -> Survivors {
        let private = [
            self.root.clone(),
            self.home.clone(),
            canonical(self.short.path()),
        ];
        find_survivors(
            process_table,
            self.pgid,
            i32::try_from(std::process::id()).expect("pid fits i32"),
            |pid| is_escaped_descendant(pid, &private),
            Duration::from_secs(5),
        )
    }
}

impl Drop for TestDaemon {
    fn drop(&mut self) {
        self.teardown(true);
    }
}

/// The daemon child, reaped however the fixture ends, a panicking teardown
/// included, unless it does not exit in time.
struct Reaped(Child);

impl Drop for Reaped {
    fn drop(&mut self) {
        // Already reaped by teardown in the usual case: this answers at once.
        if reap(&mut self.0, WAIT).is_none() {
            eprintln!("test daemon teardown: pid {} was not reaped", self.0.id());
        }
    }
}

/// Reap `child` if it exits within `within`; `None` if it does not or cannot be
/// waited for.
pub fn reap(child: &mut Child, within: Duration) -> Option<ExitStatus> {
    let deadline = Instant::now() + within;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if Instant::now() < deadline => std::thread::sleep(POLL),
            Ok(None) | Err(_) => return None,
        }
    }
}

/// Where a child stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Leader {
    Running,
    /// Exited and unreaped: its pid and group number are still ours.
    Exited,
    /// Reaped, so the number may name someone else.
    Lost,
    /// It could not be looked at: the number may or may not still be ours.
    Unknown(Errno),
}

/// Look at `child` without reaping it.
#[cfg(target_os = "linux")]
pub fn observe(child: &mut Child) -> Leader {
    use nix::sys::wait::{Id, WaitPidFlag, waitid};
    let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
    leader_of(waitid(
        Id::Pid(Pid::from_raw(child.id().cast_signed())),
        flags,
    ))
}

/// What one `waitid` answer says. Only `ECHILD` confirms the child is gone.
#[cfg(target_os = "linux")]
pub fn leader_of(answer: Result<nix::sys::wait::WaitStatus, Errno>) -> Leader {
    match answer {
        Ok(nix::sys::wait::WaitStatus::StillAlive) => Leader::Running,
        Ok(_) => Leader::Exited,
        Err(Errno::ECHILD) => Leader::Lost,
        Err(errno) => Leader::Unknown(errno),
    }
}

/// Without `waitid` an exit is only seen by reaping it, which gives up the
/// number: a leftover group is then reported and left alone.
#[cfg(not(target_os = "linux"))]
pub fn observe(child: &mut Child) -> Leader {
    match child.try_wait() {
        Ok(None) => Leader::Running,
        Ok(Some(_)) => Leader::Lost,
        Err(err) => Leader::Unknown(Errno::from_raw(err.raw_os_error().unwrap_or(0))),
    }
}

// ── per-project registry ───────────────────────────────────────────────────
//
// Fixtures whose command constructors are keyed by the working directory
// (`orch(cwd)`, `orch_command(cwd)`) register their project's daemon here, so
// the constructors keep their signatures and still aim every child under that
// project at its own socket. Keys are unique temp roots, so concurrent tests
// never see each other's entries.

use std::sync::Mutex;

/// `(canonical project root, socket, socket dir)`.
static REGISTRY: Mutex<Vec<(PathBuf, PathBuf, PathBuf)>> = Mutex::new(Vec::new());

fn canonical(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// Make [`apply_for`] aim commands under `root` at `daemon`.
pub fn register_project(root: &Path, daemon: &TestDaemon) {
    REGISTRY.lock().unwrap().push((
        canonical(root),
        daemon.socket().to_path_buf(),
        daemon.socket_dir().to_path_buf(),
    ));
}

/// Forget `root` (call before its daemon is dropped).
pub fn unregister_project(root: &Path) {
    let root = canonical(root);
    REGISTRY.lock().unwrap().retain(|(r, _, _)| *r != root);
}

/// If `cwd` is inside a registered project, point `command` at its daemon.
pub fn apply_for(cwd: &Path, command: &mut Command) {
    let cwd = canonical(cwd);
    let found = REGISTRY
        .lock()
        .unwrap()
        .iter()
        .find(|(root, _, _)| cwd.starts_with(root))
        .cloned();
    if let Some((root, socket, dir)) = found {
        switch_fixture::apply_paths(command, &root);
        apply_env(command, &socket, &dir);
    }
}

/// [`TestDaemon::env_pairs`] for the registered project containing `cwd`
/// (empty if it has none), for launchers keyed by directory.
pub fn env_pairs_for(cwd: &Path) -> Vec<String> {
    let cwd = canonical(cwd);
    REGISTRY
        .lock()
        .unwrap()
        .iter()
        .find(|(root, _, _)| cwd.starts_with(root))
        .map(|(root, socket, dir)| {
            vec![
                format!("ORCH_SOCKET={}", socket.display()),
                format!("ORCH_TEST_SOCKET_ROOT={}", dir.display()),
                format!(
                    "ORCH_DATA_HOME={}",
                    switch_fixture::data_home(root).display()
                ),
            ]
        })
        .unwrap_or_default()
}

/// A throwaway project directory that owns its test daemon. `path()` is the
/// project root, as for a `TempDir`; the daemon is stopped (and the process
/// table checked) before the directory is removed.
///
/// Every `orch` command is a daemon client, so a fixture that seeds its
/// project with `orch goal add …` / `orch task add …` adopts the daemon right
/// after `orch init` and seeds through [`apply_for`]-aware commands. Files a
/// fixture writes **by hand** (run records, a cached peer snapshot) go in
/// through [`OwnedDir::with_daemon_stopped`]: a daemon owns the state and
/// would not see, or would overwrite, an edit made behind its back.
pub struct OwnedDir {
    // Declared first: dropped first.
    daemon: Option<TestDaemon>,
    home: PathBuf,
    root: PathBuf,
    _dir: tempfile::TempDir,
}

impl OwnedDir {
    /// Start a daemon for the already initialised project in `dir`, with
    /// `<dir>/home` as the fixture's HOME (created if absent).
    pub fn adopt(dir: tempfile::TempDir) -> OwnedDir {
        Self::adopt_with_home(dir, "home")
    }

    /// [`adopt`](Self::adopt) with the HOME at `<dir>/<home>`.
    pub fn adopt_with_home(dir: tempfile::TempDir, home: &str) -> OwnedDir {
        let root = dir.path().to_path_buf();
        Self::adopt_root(dir, root, home)
    }

    /// Adopt a switch fixture whose project and data home are siblings.
    pub fn adopt_switch(dir: switch_fixture::ProjectDir) -> OwnedDir {
        let (scratch, root) = dir.into_parts();
        Self::adopt_root(scratch, root, "home")
    }

    fn adopt_root(dir: tempfile::TempDir, root: PathBuf, home: &str) -> OwnedDir {
        let home = root.join(home);
        let daemon = TestDaemon::start(&root, &home);
        register_project(&root, &daemon);
        OwnedDir {
            daemon: Some(daemon),
            home,
            root,
            _dir: dir,
        }
    }

    pub fn path(&self) -> &Path {
        &self.root
    }

    pub fn daemon(&self) -> &TestDaemon {
        self.daemon.as_ref().expect("the daemon is running")
    }

    /// Stop the daemon (process table checked), run `edit` on the quiescent
    /// project, then start a fresh daemon on a new isolated socket and
    /// re-register it. The new daemon re-reads everything `edit` wrote.
    pub fn with_daemon_stopped(&mut self, edit: impl FnOnce(&Path)) {
        unregister_project(&self.root);
        self.daemon
            .take()
            .expect("the daemon is running")
            .shutdown();
        edit(&self.root);
        let daemon = TestDaemon::start(&self.root, &self.home);
        register_project(&self.root, &daemon);
        self.daemon = Some(daemon);
    }
}

impl Drop for OwnedDir {
    fn drop(&mut self) {
        unregister_project(&self.root);
    }
}

/// A fresh private directory and its socket path within the 100-byte budget.
///
/// For a fixture that starts its *own* foreground `orch serve` / `orch run
/// --watch` (itself a daemon start, so it must not go through
/// [`TestDaemon::start`], which would spawn a second, separate daemon): apply
/// the returned socket with [`apply_env`] to that one command instead.
pub fn short_socket() -> (tempfile::TempDir, PathBuf) {
    short_socket_in(&std::env::temp_dir()).expect("create the private test socket directory")
}

fn short_socket_in(tmp: &Path) -> std::io::Result<(tempfile::TempDir, PathBuf)> {
    let tmp = std::path::absolute(tmp)?;
    // The probe includes the random characters and the socket basename.
    let bytes = tmp.join("otd-XXXXXX").join("s").as_os_str().len();
    let root = if bytes > MAX_SOCKET_BYTES {
        eprintln!(
            "test socket under TMPDIR would use {bytes} bytes (limit {MAX_SOCKET_BYTES}); using a private directory under /tmp"
        );
        Path::new("/tmp")
    } else {
        &tmp
    };
    let short = tempfile::Builder::new()
        .prefix("otd-")
        .rand_bytes(6)
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(root)
        .map_err(|error| std::io::Error::from(error.kind()))?;
    let socket = short.path().join("s");
    assert!(socket.as_os_str().len() <= MAX_SOCKET_BYTES);
    Ok((short, socket))
}

#[cfg(test)]
mod socket_tests {
    use super::*;

    #[test]
    fn short_socket_uses_custom_root_until_full_path_exceeds_byte_limit() {
        let tmp = std::path::absolute(std::env::temp_dir()).unwrap();
        let root = if tmp.as_os_str().len() <= 60 {
            &tmp
        } else {
            Path::new("/tmp")
        };
        let test_root = tempfile::tempdir_in(root).unwrap();
        let root = test_root.path();
        let boundary_name_bytes = 100 - root.as_os_str().len() - "/".len() - "/otd-XXXXXX/s".len();
        let boundary = "a".repeat(boundary_name_bytes);
        for (name, in_custom_root) in [
            ("custom".into(), true),
            (boundary.clone(), true),
            (format!("{boundary}a"), false),
            (format!("{}é", &boundary[1..]), false),
        ] {
            let custom = root.join(name);
            fs::create_dir(&custom).unwrap();
            let (directory, socket) = short_socket_in(&custom).unwrap();
            let expected = if in_custom_root {
                &custom
            } else {
                Path::new("/tmp")
            };
            assert_eq!(
                directory.path().parent(),
                Some(expected),
                "socket scratch placement"
            );
            assert!(socket.as_os_str().len() <= 100);
            if custom.file_name().unwrap() == boundary.as_str() {
                assert_eq!(socket.as_os_str().len(), 100);
            }
            assert_eq!(
                directory.path().metadata().unwrap().permissions().mode() & 0o777,
                0o700
            );
            let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
            let scratch = directory.path().to_path_buf();
            drop(listener);
            drop(directory);
            assert!(!scratch.exists());
            assert!(custom.exists());
        }
    }
}

/// Set the two variables that aim a command at `socket`. Free-standing so a
/// fixture that builds its command before it has a daemon can still use it.
pub fn apply_env(command: &mut Command, socket: &Path, socket_dir: &Path) {
    command
        .env("ORCH_SOCKET", socket)
        .env("ORCH_TEST_SOCKET_ROOT", socket_dir);
}

pub fn read_lines(stdout: std::process::ChildStdout) -> Receiver<Option<String>> {
    let (tx, rx) = mpsc::channel();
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
    rx
}

fn startup_exit_message(status: ExitStatus, code: Option<ErrorCode>, line: Option<&str>) -> String {
    let code = code.map_or_else(|| "unavailable".to_owned(), |code| format!("{code:?}"));
    let line = line.unwrap_or("unavailable");
    format!(
        "test daemon exited before readiness ({status}, error CODE: {code}, first error: {line})"
    )
}

fn startup_error_from_file(path: &Path) -> (Option<ErrorCode>, Option<String>) {
    let Ok(file) = fs::OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)
    else {
        return (None, None);
    };
    if !file.metadata().is_ok_and(|metadata| metadata.is_file()) {
        return (None, None);
    }
    startup_error(file)
}

/// Read a bounded snapshot of the private stderr file without waiting for pipe EOF.
fn startup_error(stderr: impl Read) -> (Option<ErrorCode>, Option<String>) {
    const LIMIT: usize = 8 * 1024;
    let mut bytes = Vec::new();
    if stderr
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .is_err()
    {
        return (None, None);
    }
    let (first, complete_capture) = match bytes.iter().position(|&byte| byte == b'\n') {
        Some(end) if end < LIMIT => (&bytes[..end], bytes.len() <= LIMIT),
        _ if bytes.len() <= LIMIT => (&bytes[..], true),
        _ => return (None, None),
    };
    let line = std::str::from_utf8(first).ok().and_then(first_error_line);
    let code = complete_capture
        .then(|| startup_error_code(&bytes))
        .flatten();
    (code, line)
}

fn startup_error_code(bytes: &[u8]) -> Option<ErrorCode> {
    let mut bodies = bytes
        .split(|&byte| byte == b'\n')
        .filter_map(|line| serde_json::from_slice::<ErrorBody>(line).ok());
    let code = bodies.next()?.code;
    (bodies.next().is_none()).then_some(code)
}

fn first_error_line(text: &str) -> Option<String> {
    let line = text
        .split(['\r', '\u{85}', '\u{2028}', '\u{2029}'])
        .next()?;
    // The foreground CLI prints C0/C1 controls as \u{...}. Strip
    // those too, treating an escaped line break as the end of the detail.
    let mut clean = String::new();
    let mut chunks = line.split(r"\u{");
    clean.extend(chunks.next()?.chars().filter(|c| !c.is_control()));
    for chunk in chunks {
        let control = chunk.split_once('}').and_then(|(hex, rest)| {
            let c = char::from_u32(u32::from_str_radix(hex, 16).ok()?)?;
            (c.is_control() && hex == format!("{:x}", u32::from(c))).then_some((c, rest))
        });
        if matches!(control, Some(('\n' | '\r' | '\u{85}', _))) {
            break;
        }
        let rest = if let Some((_, rest)) = control {
            rest
        } else {
            clean.push_str(r"\u{");
            chunk
        };
        clean.extend(rest.chars().filter(|c| !c.is_control()));
    }
    let clean = clean.trim();
    let clean = clean.strip_prefix("✕ ").unwrap_or(clean).trim_start();
    // Structured records contribute only an allowlisted code.
    if clean.is_empty() || clean == "✕" || clean.starts_with(['{', '[']) {
        return None;
    }
    // A displayed Unix path can contain spaces and punctuation with no
    // delimiters. Redact through end of line when its end is ambiguous.
    let redacted = clean
        .split_once('/')
        .map_or_else(|| clean.to_owned(), |(prefix, _)| format!("{prefix}<path>"));
    Some(redacted.chars().take(160).collect())
}

/// Run to completion under a deadline; on timeout kill the whole group.
fn output_within(mut command: Command, within: Duration) -> Result<std::process::Output, String> {
    use std::io::Read;
    command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null());
    let mut child = command.spawn().expect("spawn orch");
    let pid = i32::try_from(child.id()).expect("pid fits i32");
    let mut out = child.stdout.take().expect("piped");
    let mut err = child.stderr.take().expect("piped");
    let out = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = out.read_to_end(&mut buf);
        buf
    });
    let err = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = err.read_to_end(&mut buf);
        buf
    });
    let deadline = Instant::now() + within;
    let status = loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
            let _ = child.wait();
            return Err(format!("orch control call exceeded {within:?}"));
        }
        std::thread::sleep(POLL);
    };
    Ok(std::process::Output {
        status,
        stdout: out.join().expect("stdout reader"),
        stderr: err.join().expect("stderr reader"),
    })
}

/// Pids that outlived a daemon.
#[derive(Debug, PartialEq, Eq)]
pub struct Survivors {
    /// Still in the daemon's process group, the leader's own row aside.
    pub group: Vec<i32>,
    /// Left the group, and confirmed to be the fixture's.
    pub escaped: Vec<i32>,
}

/// Read the table until nothing of the daemon is left, or `window` has passed.
/// `ours` says whether a process outside group `leader` runs as the fixture's;
/// it counts only once its ancestry is complete and does not reach `test`.
pub fn find_survivors(
    mut read: impl FnMut() -> Vec<Proc>,
    leader: i32,
    test: i32,
    ours: impl Fn(i32) -> bool,
    window: Duration,
) -> Survivors {
    let deadline = Instant::now() + window;
    loop {
        let table = read();
        let mut found = Survivors {
            group: Vec::new(),
            escaped: Vec::new(),
        };
        let mut unknown = false;
        for process in &table {
            if process.pgid == leader {
                // The leader stays in the table until it is reaped.
                if process.pid != leader {
                    found.group.push(process.pid);
                }
            } else if ours(process.pid) {
                match ancestry(&table, process.pid, test) {
                    Ancestry::Unrelated => found.escaped.push(process.pid),
                    Ancestry::Unknown => unknown = true,
                    Ancestry::Descends => {}
                }
            }
        }
        // Group members may still be mid-exit right after SIGKILL: give the
        // kernel a bounded window to reap them before calling it a leak.
        let clean = found.group.is_empty() && found.escaped.is_empty() && !unknown;
        if clean || Instant::now() >= deadline {
            return found;
        }
        std::thread::sleep(POLL);
    }
}

/// What one snapshot says about a process's parent chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ancestry {
    /// The ancestor is a parent, at some depth.
    Descends,
    /// The chain ends at the root without meeting the ancestor.
    Unrelated,
    /// A row is missing, or the chain loops.
    Unknown,
}

/// Where `pid` stands relative to `ancestor` in `table`.
pub fn ancestry(table: &[Proc], mut pid: i32, ancestor: i32) -> Ancestry {
    // Bounded: a snapshot taken while pids are reused could hold a cycle.
    for _ in 0..table.len() {
        let Some(process) = table.iter().find(|p| p.pid == pid) else {
            break;
        };
        if process.ppid == ancestor {
            return Ancestry::Descends;
        }
        if process.ppid == 0 {
            return Ancestry::Unrelated;
        }
        pid = process.ppid;
    }
    Ancestry::Unknown
}

/// Whether `pid` left the daemon's group but is still the fixture's: it runs
/// this build's `orch` **and** its working directory is inside one of the
/// `private` folders (canonical paths). A link that cannot be read or does not
/// match means the process is not ours. A replaced binary reads as
/// `... (deleted)` and does not match; a removed working directory reads the
/// same way, and still counts if it was below a private folder.
#[cfg(target_os = "linux")]
fn is_escaped_descendant(pid: i32, private: &[PathBuf]) -> bool {
    let binary = canonical(Path::new(env!("CARGO_BIN_EXE_orch")));
    fs::read_link(format!("/proc/{pid}/exe")).is_ok_and(|exe| exe == binary)
        && fs::read_link(format!("/proc/{pid}/cwd"))
            .is_ok_and(|cwd| private.iter().any(|dir| cwd.starts_with(dir)))
}

/// Without `/proc` ownership cannot be established, so only the daemon's
/// process group is checked.
#[cfg(not(target_os = "linux"))]
fn is_escaped_descendant(_pid: i32, _private: &[PathBuf]) -> bool {
    false
}

/// One row of `ps -axo pid=,ppid=,pgid=`.
#[derive(Debug, Clone)]
pub struct Proc {
    pub pid: i32,
    pub ppid: i32,
    pub pgid: i32,
}

/// The whole process table (`ps` is the portable macOS/Linux reader).
///
/// Retried: an emulated x86_64 `ps` (Rosetta under `cargo xtask linux`) traps
/// now and then while a process it is reading exits, about 1 in 750 scans
/// under churn. A real failure fails every attempt and is reported with stderr.
pub fn process_table() -> Vec<Proc> {
    let mut attempt = 0;
    let out = loop {
        attempt += 1;
        let out = Command::new("/bin/ps")
            .args(["-axo", "pid=,ppid=,pgid="])
            .output()
            .expect("ps runs");
        if out.status.success() || attempt == 3 {
            break out;
        }
        std::thread::sleep(POLL);
    };
    assert!(
        out.status.success(),
        "ps failed {attempt} times, last {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            let mut numbers = line.split_whitespace().map(|field| field.parse().ok());
            let pid = numbers.next()??;
            let ppid = numbers.next()??;
            let pgid = numbers.next()??;
            Some(Proc { pid, ppid, pgid })
        })
        .collect()
}

#[cfg(test)]
mod project_record_tests {
    use super::*;

    /// A pointed project whose record the product's own writer put in
    /// `<scratch>/<home>`. No `init` and no daemon.
    fn pointed_project(scratch: &Path, home: &str) -> PathBuf {
        let project = scratch.join("p");
        let data = scratch.join("data");
        native::private_dir(&project);
        native::private_dir(&data);
        fs::write(project.join(".orch-project"), "invented-1\n").expect("pointer");
        orch_infra::data_dir::paths::write_project_record(&scratch.join(home), "invented-1", &data)
            .expect("project record");
        project
    }

    #[test]
    fn a_record_in_the_passed_data_home_is_accepted() {
        let scratch = native::scratch("orch-record-");
        let project = pointed_project(scratch.path(), "p-data");

        let checked = check_project_record(&project, &scratch.path().join("p-data"));

        assert_eq!(checked, Ok(()));
    }

    #[test]
    fn a_record_in_another_data_home_is_refused_without_naming_a_path() {
        let scratch = native::scratch("orch-record-");
        let project = pointed_project(scratch.path(), "elsewhere");

        let checked = check_project_record(&project, &scratch.path().join("p-data"));

        assert_eq!(checked, Err("fixture init used another data home"));
    }

    #[test]
    fn a_project_without_a_pointer_needs_no_record() {
        let scratch = native::scratch("orch-record-");

        let checked = check_project_record(scratch.path(), &scratch.path().join("p-data"));

        assert_eq!(checked, Ok(()));
    }
}

#[cfg(test)]
mod startup_error_tests {
    use super::*;

    fn structured_error(code: ErrorCode) -> String {
        use orch_proto::error::Execution;
        serde_json::to_string(&ErrorBody::new(
            code,
            "private diagnostic",
            Execution::NotExecuted,
        ))
        .expect("serialize the synthetic daemon error")
    }

    #[test]
    fn startup_stderr_reports_only_the_structured_code() {
        let body = structured_error(ErrorCode::StorageUnavailable);
        let stderr = format!("unstructured warning\n{body}\n");
        assert_eq!(
            startup_error(stderr.as_bytes()).0,
            Some(ErrorCode::StorageUnavailable)
        );
    }

    #[test]
    fn startup_exit_message_keeps_status_and_code_on_one_line() {
        use std::os::unix::process::ExitStatusExt;
        let status = ExitStatus::from_raw(4 << 8);
        assert_eq!(
            startup_exit_message(status, Some(ErrorCode::LockConflict), None),
            "test daemon exited before readiness (exit status: 4, error CODE: LockConflict, first error: unavailable)"
        );
    }

    #[test]
    fn startup_exit_message_marks_a_missing_code_unavailable() {
        use std::os::unix::process::ExitStatusExt;
        let status = ExitStatus::from_raw(1 << 8);
        assert_eq!(
            startup_exit_message(status, None, None),
            "test daemon exited before readiness (exit status: 1, error CODE: unavailable, first error: unavailable)"
        );
    }

    #[test]
    fn startup_stderr_rejects_a_malformed_error() {
        let body = structured_error(ErrorCode::StorageUnavailable);
        assert_eq!(startup_error(body.trim_end_matches('}').as_bytes()).0, None);
    }

    #[test]
    fn startup_stderr_rejects_an_oversized_capture_with_a_valid_prefix() {
        let body = structured_error(ErrorCode::StorageUnavailable);
        let stderr = format!("{body}\n{}", "x".repeat(8 * 1024));
        assert_eq!(startup_error(stderr.as_bytes()).0, None);
    }

    #[test]
    fn startup_stderr_without_output_has_no_code() {
        assert_eq!(startup_error(&b""[..]).0, None);
    }

    #[test]
    fn startup_stderr_rejects_an_unlisted_code() {
        let body = structured_error(ErrorCode::StorageUnavailable)
            .replace("storage_unavailable", "arbitrary_token");
        assert_eq!(startup_error(body.as_bytes()).0, None);
    }

    #[test]
    fn startup_stderr_does_not_extract_codes_from_non_error_data() {
        let stderr = br#"StorageUnavailable
{"code":"storage_unavailable"}
{"message":"storage_unavailable"}"#;
        assert_eq!(startup_error(&stderr[..]).0, None);
    }

    #[test]
    fn startup_stderr_has_no_code_when_two_errors_are_present() {
        let first = structured_error(ErrorCode::StorageUnavailable);
        let second = structured_error(ErrorCode::InvalidArguments);
        let stderr = format!("{first}\n{second}\n");
        assert_eq!(startup_error(stderr.as_bytes()).0, None);
    }
    #[test]
    fn startup_panic_reports_plain_foreground_stderr() {
        use std::os::unix::process::ExitStatusExt;
        let (code, line) = startup_error("  ✕ database could not open\n".as_bytes());
        assert_eq!(
            startup_exit_message(ExitStatus::from_raw(1 << 8), code, line.as_deref()),
            "test daemon exited before readiness (exit status: 1, error CODE: unavailable, first error: database could not open)"
        );
    }

    #[test]
    fn startup_stderr_reports_only_the_first_line() {
        let stderr = "  ✕ first\u{2028}hidden\nsecond";
        assert_eq!(startup_error(stderr.as_bytes()).1.as_deref(), Some("first"));
    }

    #[test]
    fn startup_stderr_stops_at_a_foreground_escaped_newline() {
        let stderr = r"  ✕ first\u{a}hidden";
        assert_eq!(startup_error(stderr.as_bytes()).1.as_deref(), Some("first"));
    }

    #[test]
    fn startup_stderr_strips_controls() {
        assert_eq!(
            startup_error(b"da\x00ta\tba\\u{1b}se\x1b\x7f\r\n".as_slice())
                .1
                .as_deref(),
            Some("database")
        );
    }

    #[test]
    fn startup_stderr_redacts_the_entire_path_with_spaces() {
        let stderr = "could not open /invented/path with spaces/data.db: missing";
        assert_eq!(
            startup_error(stderr.as_bytes()).1.as_deref(),
            Some("could not open <path>")
        );
    }

    #[test]
    fn startup_stderr_truncates_unicode_after_path_redaction() {
        let prefix = "界".repeat(157);
        let stderr = format!("{prefix}/invented/path with spaces");
        assert_eq!(
            startup_error(stderr.as_bytes()).1,
            Some(format!("{prefix}<pa"))
        );
    }

    #[test]
    fn startup_stderr_does_not_skip_a_blank_first_line() {
        assert_eq!(startup_error(&b"\nsecond"[..]).1, None);
    }

    #[test]
    fn startup_stderr_does_not_fall_back_from_invalid_utf8() {
        assert_eq!(startup_error(&b"\xff\nsecond"[..]).1, None);
    }

    #[test]
    fn startup_stderr_does_not_print_a_malformed_record() {
        assert_eq!(startup_error(&b"{\"message\":\"private\""[..]).1, None);
    }

    #[test]
    fn startup_stderr_keeps_complete_first_line_with_an_oversized_tail() {
        let stderr = format!("first\n{}", "x".repeat(8 * 1024));
        assert_eq!(
            startup_error(stderr.as_bytes()),
            (None, Some("first".to_owned()))
        );
    }

    #[test]
    fn startup_stderr_does_not_print_a_partial_line_at_the_read_bound() {
        assert_eq!(
            startup_error("x".repeat(8 * 1024 + 1).as_bytes()),
            (None, None)
        );
    }
}
