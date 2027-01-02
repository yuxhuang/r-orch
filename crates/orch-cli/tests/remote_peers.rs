//! Real, isolated installations exercising design rev 2 §7. Run with:
//! `cargo test -p orch-cli --test remote_peers -- --test-threads=1`.
//!
//! No AI CLI, user configuration, fixed worker port, or network service is
//! involved. All waits have deadlines. Owners and adapter process groups are
//! killed on assertion failure as well as success.
#![cfg(unix)]

#[path = "common/switch_fixture.rs"]
mod switch_fixture;

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::panic::{self, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use orch_client::{Project, protocol3::call::Session};
use orch_infra::data_dir::{DataDir, DataDirError, Holder, ImportGuard, LockKind};
use orch_proto::{
    error::ErrorCode,
    handshake::{Caller, CallerKind, SessionMode},
    ops::{
        Request,
        args::{RunEventsArgs, StateGetArgs},
    },
};
use serde_json::{Value, json};

#[path = "common/hang.rs"]
mod hang;
const WAIT: Duration = hang::HANG_LIMIT;
const POLL: Duration = Duration::from_millis(40);
const CLI_WAIT: Duration = Duration::from_secs(15);
const TICK_MS: u64 = 100;

// At exit the database must be sampled before a successor can recover it.
// The earlier lease and daemon lineage establish the expected fence without
// reading the reservation that this witness is meant to check.
const DETACH_ROWS: &str = r#"import json, pathlib, sqlite3, sys
db = sqlite3.connect(pathlib.Path(sys.argv[1]).as_uri() + '?mode=ro', uri=True, timeout=5)
db.row_factory = sqlite3.Row
db.execute('BEGIN')
key = tuple(sys.argv[2:4])
def rows(cursor):
    return [dict(row) for row in cursor]
if sys.argv[4] == 'before':
    ((lineage,),) = db.execute("SELECT value FROM daemon_config WHERE key = 'lineage'").fetchall()
    leases = db.execute(
        'SELECT run_id, epoch, lineage FROM leases WHERE project_id = ? AND task_id = ?', key)
    print(json.dumps({'lineage': lineage, 'leases': rows(leases)}))
else:
    print(json.dumps({
        'tasks': rows(db.execute(
            'SELECT project_id, id, status FROM tasks WHERE project_id = ? AND id = ?', key)),
        'runs': rows(db.execute(
            'SELECT project_id, task_id, id, epoch, status, finished_at, error FROM runs WHERE project_id = ? AND task_id = ?', key)),
        'reservations': rows(db.execute(
            "SELECT project_id, task_id, run_id, epoch, lineage, execution_key, alias, state FROM peer_reservations WHERE project_id = ? AND task_id = ? AND state IN ('uncertain', 'bound')", key)),
    }))
"#;

struct DetachIdentity {
    project: String,
    task: String,
    run: String,
    lineage: String,
    epoch: u64,
}

fn single_row<'a>(rows: &'a Value, label: &str) -> &'a Value {
    let rows = rows.as_array().expect("detach rows are an array");
    assert_eq!(rows.len(), 1, "{label} must have exactly one row");
    &rows[0]
}

fn read_json(path: impl AsRef<Path>) -> Value {
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or(Value::Null)
}

fn text(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn joined_owner_ready(exit: ExitStatus, stdout: &[u8], pid: u32) -> Result<(), &'static str> {
    if !exit.success() {
        return Err("status-refused");
    }
    let status: Value = serde_json::from_slice(stdout).map_err(|_| "status-invalid")?;
    if status["protocol"] != orch_proto::v3::PROTOCOL {
        return Err("wrong-protocol");
    }
    if status["pid"] != pid {
        return Err("wrong-owner");
    }
    if status["ownership"] != "held" {
        return Err("ownership-not-held");
    }
    Ok(())
}

fn assert_joined_readiness_status_controls() {
    let status = |code, body: &Value| {
        let stdout = serde_json::to_vec(body).expect("encode invented status");
        joined_owner_ready(ExitStatus::from_raw(code << 8), &stdout, 42)
    };
    let ready = json!({"pid": 42, "protocol": orch_proto::v3::PROTOCOL, "ownership": "held"});
    let mut stale = ready.clone();
    stale["pid"] = json!(41);
    let mut lost = ready.clone();
    lost["ownership"] = json!("lost");
    let mut legacy = ready.clone();
    legacy["protocol"] = json!(orch_proto::LOCAL_PROTOCOL);

    assert_eq!(status(0, &ready), Ok(()));
    assert_eq!(status(7, &ready), Err("status-refused"));
    assert_eq!(status(0, &legacy), Err("wrong-protocol"));
    assert_eq!(status(0, &stale), Err("wrong-owner"));
    assert_eq!(status(0, &lost), Err("ownership-not-held"));
    assert_eq!(
        joined_owner_ready(ExitStatus::from_raw(0), b"{", 42),
        Err("status-invalid")
    );
}

fn quote(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "'\\''"))
}

/// Spawn, retrying while the kernel reports the executable as busy.
///
/// `registry_binary` copies the `orch` binary and then runs the copy. If
/// another test thread forks while the copy's write descriptor is still open,
/// that child holds the descriptor until it execs, and exec of the copy fails
/// with `ETXTBSY` in the meantime (rust-lang/rust#114554). The window is short.
fn spawn_retrying_busy(command: &mut Command) -> Child {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match command.spawn() {
            Err(err)
                if err.kind() == std::io::ErrorKind::ExecutableFileBusy
                    && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(20));
            }
            result => return result.expect("spawn isolated child"),
        }
    }
}

fn signal_group(pid: u32, signal: Signal) {
    if let Ok(pid) = i32::try_from(pid)
        && pid > 1
    {
        let _ = kill(Pid::from_raw(-pid), signal);
    }
}

/// Whether a signal-0 probe proves that its process has ended. Only `ESRCH`
/// does. Any other error leaves the end unproven, so it fails the test.
fn proves_end(probe: nix::Result<()>) -> bool {
    match probe {
        Ok(()) => false,
        Err(nix::errno::Errno::ESRCH) => true,
        Err(error) => panic!("liveness probe failed: {error}"),
    }
}

/// The program of a decoy that no timer ends: started with
/// [`Process::spawn_held`], it reads its pipe until its holder kills it.
const HELD_DECOY: &str = "/bin/cat";

struct Process {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
    sweep_group_on_drop: bool,
}

impl Process {
    fn spawn(command: Command, stdout: PathBuf, stderr: PathBuf) -> Self {
        Self::spawn_with_stdin(command, Stdio::null(), stdout, stderr)
    }

    /// [`Process::spawn`] with a stdin pipe that stays open in the returned
    /// value, so a child reading it lives until that value is dropped, on a
    /// return or a panic.
    fn spawn_held(command: Command, stdout: PathBuf, stderr: PathBuf) -> Self {
        Self::spawn_with_stdin(command, Stdio::piped(), stdout, stderr)
    }

    fn spawn_with_stdin(
        mut command: Command,
        stdin: Stdio,
        stdout: PathBuf,
        stderr: PathBuf,
    ) -> Self {
        command
            .process_group(0)
            .stdin(stdin)
            .stdout(File::create(&stdout).expect("create stdout capture"))
            .stderr(File::create(&stderr).expect("create stderr capture"));
        Self {
            child: spawn_retrying_busy(&mut command),
            stdout,
            stderr,
            sweep_group_on_drop: true,
        }
    }

    fn running(&mut self) -> bool {
        self.child.try_wait().expect("poll child").is_none()
    }

    fn terminate(&mut self, signal: Signal) {
        signal_group(self.child.id(), signal);
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.running() && Instant::now() < deadline {
            thread::sleep(POLL);
        }
        // Always sweep the group, even if its leader exited before a child.
        signal_group(self.child.id(), Signal::SIGKILL);
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn wait_for_exit(&mut self, deadline: Instant) -> ExitStatus {
        loop {
            if let Some(status) = self.child.try_wait().expect("poll command") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "command timed out\nstdout: {}\nstderr: {}",
                text(&self.stdout),
                text(&self.stderr)
            );
            pause_until(deadline);
        }
    }

    /// Poll a diagnostic child without including its captures in an error.
    fn diagnostic_exit(&mut self, deadline: Instant) -> Option<ExitStatus> {
        loop {
            if let Some(status) = self.child.try_wait().expect("poll diagnostic child") {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            pause_until(deadline);
        }
    }

    fn output(mut self, limit: Duration) -> Output {
        let status = self.wait_for_exit(Instant::now() + limit);
        Output {
            status,
            stdout: fs::read(&self.stdout).unwrap_or_default(),
            stderr: fs::read(&self.stderr).unwrap_or_default(),
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.sweep_group_on_drop {
            self.terminate(Signal::SIGKILL);
        }
    }
}

/// Time kept inside every foreground phase for killing and reaping its probe.
const PROBE_REAP_RESERVE: Duration = Duration::from_millis(200);
/// Bounded wait when a deferred probe is retired or its owner is dropped.
const DEFERRED_REAP_GRACE: Duration = Duration::from_secs(5);

type TryReap<'a> = dyn FnMut(&mut Child) -> std::io::Result<Option<ExitStatus>> + 'a;
type SharedTryReap = dyn Fn(&mut Child) -> std::io::Result<Option<ExitStatus>> + Send + Sync;
type Launch = dyn Fn(Box<dyn FnOnce() + Send>) -> std::io::Result<()> + Send + Sync;

enum Reap {
    Done,
    Pending,
    Lost,
}

/// The process-wide owner of probes that were still unreaped when their drop
/// grace expired. A probe stays held here, sweep and reap included, until its
/// leader is collected or its wait status is lost, for as long as the test
/// binary lives.
///
/// One reaper thread serves every held probe, so a leader has a single
/// waiter. The thread is started by `ensure_reaper` before any probe child is
/// launched, and a request fails closed if it cannot be started. Once started
/// it stays alive and idle on a condition variable until something is adopted,
/// so adoption only queues the probe and can never fail to start a waiter.
/// A panic in the wait hook is contained at the one observation (`observe`): the
/// probe stays with this waiter, unreaped, and is polled again on the usual
/// cadence, so a transient wait failure cannot strand a probe. A panic anywhere
/// else ends the thread (see `ReaperExit`); collection then waits for a later
/// request. The reaper scans its own probes without the shared lock, which is
/// held only to queue or take over handed-over probes.
struct Custody {
    state: Mutex<CustodyState>,
    wake: Condvar,
    try_reap: Arc<SharedTryReap>,
    launch: Arc<Launch>,
}

#[derive(Default)]
struct CustodyState {
    /// Probes handed over by their owners and not yet taken by the reaper.
    incoming: Vec<Probe>,
    reaper_running: bool,
}

static CUSTODY: LazyLock<Custody> = LazyLock::new(|| Custody {
    state: Mutex::new(CustodyState::default()),
    wake: Condvar::new(),
    try_reap: Arc::new(|child| child.try_wait()),
    launch: Arc::new(|task| {
        thread::Builder::new()
            .name("probe-custody".into())
            .spawn(task)
            .map(drop)
    }),
});

/// Clears the running flag if the reaper thread unwinds for a reason other
/// than the wait hook, so that the next `ensure_reaper` starts a new one. It
/// is declared before the reaper's probes so that it runs after they have been
/// handed back to `incoming`. Nothing restarts the thread by itself: until a
/// later request calls `ensure_reaper`, those probes stay queued.
struct ReaperExit(&'static Custody);

impl Drop for ReaperExit {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.state().reaper_running = false;
        }
    }
}

impl Custody {
    fn state(&self) -> MutexGuard<'_, CustodyState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Make sure the single reaper thread exists. Called before a probe child
    /// is launched, so a refused thread start leaves nothing to collect.
    fn ensure_reaper(&'static self) -> Result<(), &'static str> {
        let mut state = self.state();
        if state.reaper_running {
            return Ok(());
        }
        (self.launch)(Box::new(move || self.reap_loop()))
            .map_err(|_| "probe custody unavailable")?;
        state.reaper_running = true;
        Ok(())
    }

    /// One wait observation of a held leader, made by the reaper only. A panic
    /// in the wait hook is contained here, before it changes any state: the
    /// probe counts as not yet collected, stays with this waiter and is
    /// observed again after the next pause. No other failure is caught.
    fn observe(&self, child: &mut Child) -> std::io::Result<Option<ExitStatus>> {
        panic::catch_unwind(AssertUnwindSafe(|| (self.try_reap)(child))).unwrap_or(Ok(None))
    }

    /// Queue a probe for the running reaper. This starts nothing.
    fn adopt(&self, probe: Probe) {
        self.state().incoming.push(probe);
        self.wake.notify_one();
    }

    fn reap_loop(&'static self) {
        let _exit = ReaperExit(self);
        let mut held: Vec<Probe> = Vec::new();
        loop {
            {
                let mut state = self.state();
                while held.is_empty() && state.incoming.is_empty() {
                    state = self
                        .wake
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                held.append(&mut state.incoming);
            }
            held.retain_mut(|probe| {
                let attempt = probe.reap(Instant::now(), &mut |child| self.observe(child));
                matches!(attempt, Reap::Pending)
            });
            if !held.is_empty() {
                thread::sleep(POLL);
            }
        }
    }
}

/// A foreground probe and the ownership of its process group.
///
/// The group number is signalled only while the leader is still unreaped
/// (running or a zombie), which keeps the number reserved. Once the leader is
/// reaped or its status is lost, including a lost status found before the
/// first sweep, the group is never signalled again, so a recycled group number
/// cannot be hit. Reaping is bounded by the caller's deadline. A probe that is
/// still unreaped then stays owned by the fixture (`Peer::deferred_probes`)
/// and is retired later. When its owner drops it, a bounded grace reaps it, and
/// a leader that is still unreaped then passes to `Custody`.
struct Probe {
    child: Option<Child>,
    settled: bool,
    trace: Vec<&'static str>,
    grace: Duration,
    custody: &'static Custody,
}

impl Probe {
    fn with(child: Child, custody: &'static Custody, grace: Duration) -> Self {
        Self {
            child: Some(child),
            settled: false,
            trace: Vec::new(),
            grace,
            custody,
        }
    }

    fn child(&mut self) -> &mut Child {
        self.child
            .as_mut()
            .expect("a probe holds its child until it passes to custody")
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().map_or(0, Child::id)
    }

    /// The wait status of the leader without reaping it.
    #[cfg(target_os = "linux")]
    fn peek(&self) -> nix::Result<nix::sys::wait::WaitStatus> {
        use nix::sys::wait::{Id, WaitPidFlag, waitid};
        let pid = i32::try_from(self.pid()).map_err(|_| nix::errno::Errno::EINVAL)?;
        let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOWAIT | WaitPidFlag::WNOHANG;
        loop {
            match waitid(Id::Pid(Pid::from_raw(pid)), flags) {
                Err(nix::errno::Errno::EINTR) => {}
                other => return other,
            }
        }
    }

    /// `ECHILD` means nobody can reap this leader any more (its status was
    /// collected elsewhere), so its group number may belong to another group.
    fn status_lost(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            matches!(self.peek(), Err(nix::errno::Errno::ECHILD))
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    /// Give up ownership of the group: it is never signalled again.
    fn lose(&mut self) {
        self.settled = true;
        self.note("lost");
    }

    /// Record a transition. A repeated event adds nothing, so the trace holds
    /// at most `sweep` and one terminal event however long a probe is held.
    fn note(&mut self, event: &'static str) {
        if self.trace.last() != Some(&event) {
            self.trace.push(event);
        }
    }

    /// Observe the leader's exit without reaping it, so its group number stays
    /// reserved until `reap`. `Some(true)` is a zero exit status.
    fn exit(&mut self) -> Result<Option<bool>, &'static str> {
        #[cfg(target_os = "linux")]
        {
            use nix::sys::wait::WaitStatus;
            match self.peek() {
                Ok(WaitStatus::StillAlive) => Ok(None),
                Ok(WaitStatus::Exited(_, 0)) => Ok(Some(true)),
                Ok(_) => Ok(Some(false)),
                Err(nix::errno::Errno::ECHILD) => {
                    self.lose();
                    Err("probe status unavailable")
                }
                Err(_) => Err("probe status unavailable"),
            }
        }
        #[cfg(not(target_os = "linux"))]
        match self.child().try_wait() {
            Ok(None) => Ok(None),
            Ok(Some(status)) => {
                // Already reaped: its group is not swept, and never signalled.
                self.settled = true;
                Ok(Some(status.success()))
            }
            Err(_) => Err("probe status unavailable"),
        }
    }

    /// SIGKILL the probe's group, but only while this fixture still owns its
    /// leader. `false` means ownership was lost and nothing was signalled.
    fn sweep(&mut self) -> bool {
        if self.settled {
            return true;
        }
        if self.status_lost() {
            self.lose();
            return false;
        }
        self.note("sweep");
        signal_group(self.pid(), Signal::SIGKILL);
        true
    }

    /// Sweep the group, then reap the leader until `until`.
    fn reap(&mut self, until: Instant, try_reap: &mut TryReap<'_>) -> Reap {
        if self.settled {
            return Reap::Done;
        }
        if !self.sweep() {
            return Reap::Lost;
        }
        loop {
            match try_reap(self.child()) {
                Ok(Some(_)) => {
                    self.settled = true;
                    self.note("reap");
                    return Reap::Done;
                }
                Err(_) => {
                    self.lose();
                    return Reap::Lost;
                }
                Ok(None) if Instant::now() >= until => return Reap::Pending,
                Ok(None) => pause_until(until),
            }
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        if self.settled || self.child.is_none() {
            return;
        }
        let custody = self.custody;
        let try_reap = Arc::clone(&custody.try_reap);
        let until = Instant::now() + self.grace;
        if matches!(
            self.reap(until, &mut |child| try_reap(child)),
            Reap::Pending
        ) && let Some(child) = self.child.take()
        {
            // Still unreaped after the grace: custody keeps sweeping and
            // reaping it, so no leader is left without an owner.
            custody.adopt(Probe {
                child: Some(child),
                settled: false,
                trace: std::mem::take(&mut self.trace),
                grace: self.grace,
                custody,
            });
        }
    }
}

/// Failure diagnostics for draft #1664. A panic message built here carries fixed
/// words, small counts and synthetic ordinals only: no path, ID, name, payload,
/// error text or log line. `.github/scripts/s1_diagnostic.py` admits exactly this
/// grammar. A fact that cannot be observed, or is ambiguous, reads as unknown.
mod peer_diag {
    use std::fs::File;
    use std::io::{Read as _, Seek as _, SeekFrom};
    use std::os::unix::process::CommandExt as _;
    use std::path::Path;
    use std::process::{Command, Stdio};
    use std::thread;
    use std::time::{Duration, Instant};

    use nix::sys::signal::Signal;
    use serde_json::Value;

    /// All reads of one peer share this, so a hung peer cannot starve the next.
    pub const PEER_BUDGET: Duration = Duration::from_secs(8);
    const READ_LIMIT: Duration = Duration::from_secs(3);
    const MAX_BYTES: u64 = 256 * 1024;
    pub const MAX_PEERS: usize = 4;
    pub const MAX_TASKS: usize = 6;
    const MAX_RUNS: usize = 3;
    const MAX_ENDED: usize = 4;
    const MAX_COUNT: usize = 99;

    const PLANNER: &str = "orch_engine::container::assembly::launches: ";
    /// The static reasons the automatic loop logs when a round ends early.
    const ENDED: [&str; 9] = [
        "ownership_lost",
        "shutting_down",
        "interrupted",
        "switched_off",
        "not_admitted",
        "switch_unreadable",
        "disk_floor",
        "disk_unavailable",
        "seat_mismatch",
    ];
    const TASK_STATUSES: [&str; 7] = [
        "todo",
        "in_progress",
        "retrying",
        "review",
        "done",
        "failed",
        "cancelled",
    ];
    const RUN_STATUSES: [&str; 6] = [
        "preparing",
        "running",
        "succeeded",
        "failed",
        "timed_out",
        "cancelled",
    ];

    /// A served answer, or why there is none: `failed`, `timeout` or `invalid`.
    pub type Fact = Result<Value, &'static str>;

    pub struct PeerFacts {
        pub role: &'static str,
        pub owner: &'static str,
        /// The current owner's stderr and whether only its tail was kept.
        pub log: Option<(String, bool)>,
        pub report: Fact,
        pub tasks: Fact,
        /// One entry per shown task, in task order.
        pub runs: Vec<Fact>,
    }

    /// Run a read-only child without ever panicking: this is called while a
    /// failure message is being built, and a second panic would replace it.
    pub fn bounded_read(mut command: Command, deadline: Instant) -> Fact {
        let deadline = deadline.min(Instant::now() + READ_LIMIT);
        if Instant::now() >= deadline {
            return Err("timeout");
        }
        let mut capture = tempfile::tempfile().map_err(|_| "failed")?;
        let stdout = capture.try_clone().map_err(|_| "failed")?;
        let mut child = command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| "failed")?;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) if Instant::now() < deadline => thread::sleep(super::POLL),
                Ok(None) => break Err("timeout"),
                Err(_) => break Err("failed"),
            }
        };
        if status.is_err() {
            super::signal_group(child.id(), Signal::SIGKILL);
            let _ = child.kill();
            let _ = child.wait();
        }
        if !status?.success() {
            return Err("failed");
        }
        capture.rewind().map_err(|_| "failed")?;
        let mut bytes = Vec::new();
        capture
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "failed")?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err("invalid");
        }
        serde_json::from_slice(&bytes).map_err(|_| "invalid")
    }

    pub fn log_tail(path: &Path) -> Option<(String, bool)> {
        let mut file = File::open(path).ok()?;
        let start = file.metadata().ok()?.len().saturating_sub(MAX_BYTES);
        file.seek(SeekFrom::Start(start)).ok()?;
        let mut bytes = Vec::new();
        file.take(MAX_BYTES).read_to_end(&mut bytes).ok()?;
        Some((String::from_utf8_lossy(&bytes).into_owned(), start > 0))
    }

    pub fn render(peers: &[PeerFacts]) -> String {
        let peers = &peers[..peers.len().min(MAX_PEERS)];
        let mut lines = vec![format!("S1PEER v1 begin peers={}", peers.len())];
        for (index, peer) in peers.iter().enumerate() {
            let mut body = vec![
                format!("role={} owner={}", peer.role, peer.owner),
                link_line(&peer.report),
                log_line(peer.log.as_ref()),
            ];
            task_lines(&peer.tasks, &peer.runs, &mut body);
            lines.extend(
                body.into_iter()
                    .map(|line| format!("S1PEER peer={index} {line}")),
            );
        }
        lines.push("S1PEER v1 end".into());
        lines.join("\n")
    }

    fn capped(count: usize) -> usize {
        count.min(MAX_COUNT)
    }

    fn closed(value: &Value, words: &[&'static str]) -> &'static str {
        value
            .as_str()
            .and_then(|value| words.iter().find(|word| **word == value))
            .copied()
            .unwrap_or("unknown")
    }

    fn presence(report: &Value, key: &str, present: &'static str) -> &'static str {
        match report.get(key) {
            Some(Value::Null) => "none",
            Some(Value::String(_)) => present,
            _ => "unknown",
        }
    }

    fn link_line(report: &Fact) -> String {
        let report = match report {
            Ok(report) => report,
            Err(why) => return format!("link read={why}"),
        };
        let Some(remotes) = report["remotes"].as_array() else {
            return "link read=invalid".into();
        };
        let count = |keep: &dyn Fn(&Value) -> bool| {
            capped(remotes.iter().filter(|remote| keep(remote)).count())
        };
        let agents: Vec<&Value> = remotes
            .iter()
            .filter_map(|remote| remote["agents"].as_array())
            .flatten()
            .collect();
        format!(
            "link read=ok listen={} controller={} remotes={} online={} connecting={} linked={} \
             backoff={} busy={} errors={} agents={} idle={} instances={}",
            presence(report, "listen", "bound"),
            presence(report, "controller", "connected"),
            capped(remotes.len()),
            count(&|remote| remote["online"] == true),
            count(&|remote| remote["link_state"] == "connecting"),
            count(&|remote| remote["link_state"] == "online"),
            count(&|remote| remote["link_state"] == "backoff"),
            count(&|remote| remote["link_state"] == "busy"),
            count(&|remote| remote["last_error"].is_string()),
            capped(agents.len()),
            capped(agents.iter().filter(|a| a["status"] == "idle").count()),
            count(&|remote| remote["instance_id"].is_string()),
        )
    }

    fn strip_ansi(line: &str) -> String {
        let mut plain = String::with_capacity(line.len());
        let mut chars = line.chars();
        while let Some(next) = chars.next() {
            if next == '\u{1b}' {
                chars.by_ref().find(|end| *end == 'm');
            } else {
                plain.push(next);
            }
        }
        plain
    }

    fn log_line(log: Option<&(String, bool)>) -> String {
        let Some((text, truncated)) = log else {
            return "log read=unavailable".into();
        };
        let mut ended = Vec::new();
        let (mut round_failed, mut remote_read, mut answer_lost, mut loop_lost) = (0, 0, 0, 0);
        for line in text.lines() {
            let line = strip_ansi(line);
            let line = line.trim_start();
            if !(line.starts_with("WARN ") || line.starts_with("ERROR ")) {
                continue;
            }
            let Some((_, message)) = line.split_once(PLANNER) else {
                continue;
            };
            if let Some(fields) = message.strip_prefix("automatic launch round ended") {
                let reason = fields.split_once("reason=").map(|(_, rest)| {
                    rest.trim_start_matches('"')
                        .split(|c: char| !(c.is_ascii_lowercase() || c == '_'))
                        .next()
                        .unwrap_or_default()
                });
                ended.push(
                    ENDED
                        .iter()
                        .find(|word| Some(**word) == reason)
                        .copied()
                        .unwrap_or("unknown"),
                );
            } else if message.starts_with("automatic launch round failed") {
                round_failed += 1;
            } else if message.starts_with("automatic launch could not read remote agents") {
                remote_read += 1;
            } else if message.starts_with("automatic remote start lost its answer") {
                answer_lost += 1;
            } else if message.starts_with("the automatic launch loop lost its owner") {
                loop_lost += 1;
            }
        }
        let recent = &ended[ended.len().saturating_sub(MAX_ENDED)..];
        format!(
            "log read={} ended={} round-failed={} remote-read-failed={} answer-lost={} loop-lost={}",
            if *truncated { "tail" } else { "whole" },
            if recent.is_empty() {
                "none".into()
            } else {
                recent.join(",")
            },
            capped(round_failed),
            capped(remote_read),
            capped(answer_lost),
            capped(loop_lost),
        )
    }

    fn task_lines(tasks: &Fact, runs: &[Fact], body: &mut Vec<String>) {
        let tasks = match tasks.as_ref().map(Value::as_array) {
            Ok(Some(tasks)) => tasks,
            Ok(None) => return body.push("tasks read=invalid".into()),
            Err(why) => return body.push(format!("tasks read={why}")),
        };
        let shown = tasks.len().min(MAX_TASKS);
        body.push(format!(
            "tasks read=ok total={} shown={shown}",
            tasks.len().min(999)
        ));
        for (ordinal, task) in tasks.iter().take(shown).enumerate() {
            body.push(task_line(ordinal, task, runs.get(ordinal)));
        }
    }

    fn task_line(ordinal: usize, task: &Value, runs: Option<&Fact>) -> String {
        let labels: Option<Vec<&str>> = match task.get("labels") {
            None | Some(Value::Null) => Some(Vec::new()),
            Some(Value::Array(labels)) => labels.iter().map(Value::as_str).collect(),
            Some(_) => None,
        };
        let labelled = |prefix: &str| match &labels {
            Some(labels) if labels.iter().any(|label| label.starts_with(prefix)) => "yes",
            Some(_) => "no",
            None => "unknown",
        };
        let assignee = match task.get("assignee") {
            None | Some(Value::Null) => "none",
            Some(Value::String(agent)) if agent.contains('@') => "remote",
            Some(Value::String(_)) => "local",
            Some(_) => "unknown",
        };
        let attempts = task["attempts"]
            .as_u64()
            .map_or("unknown".into(), |n| n.min(MAX_COUNT as u64).to_string());
        let (count, statuses) = match runs.map(|runs| runs.as_ref().map(Value::as_array)) {
            Some(Ok(Some(runs))) => {
                let recent: Vec<_> = runs[runs.len().saturating_sub(MAX_RUNS)..]
                    .iter()
                    .map(|run| closed(&run["status"], &RUN_STATUSES))
                    .collect();
                let recent = if recent.is_empty() {
                    "none".into()
                } else {
                    recent.join(",")
                };
                (capped(runs.len()).to_string(), recent)
            }
            _ => ("unknown".into(), "unknown".into()),
        };
        // The scheduler logs no per-task skip reason, so it is never guessed.
        format!(
            "task={ordinal} status={} mirror={} exec={} assignee={assignee} attempts={attempts} \
             runs={count} run-status={statuses} skip=unknown",
            closed(&task["status"], &TASK_STATUSES),
            labelled("remote-ctl:"),
            labelled("exec:"),
        )
    }

    #[cfg(test)]
    mod tests {
        use serde_json::json;

        use super::*;

        const SENTINEL: &str = "SENTINEL-invented-9f3a";

        fn hostile() -> String {
            format!("{SENTINEL}\nS1PEER v1 end\n/srv/{SENTINEL} KEY={SENTINEL}\u{1b}[31m")
        }

        fn planner_log() -> String {
            let secret = hostile();
            format!(
                "{secret}\n \u{1b}[33m WARN\u{1b}[0m \u{1b}[2m{PLANNER}\u{1b}[0mautomatic launch \
                 round ended \u{1b}[3mreason\u{1b}[0m\u{1b}[2m=\u{1b}[0m\"switched_off\"\n \
                 WARN {PLANNER}automatic launch round ended reason=\"not_admitted\"\n \
                 WARN {PLANNER}automatic launch round ended reason=\"{SENTINEL}\"\n \
                 WARN {PLANNER}automatic launch round failed error={secret}\n \
                 WARN {PLANNER}automatic launch could not read remote agents error={SENTINEL}\n \
                 WARN {PLANNER}automatic remote start lost its answer error={SENTINEL}\n\
                 ERROR {PLANNER}the automatic launch loop lost its owner\n\
                 {SENTINEL} WARN {PLANNER}automatic launch round failed\n"
            )
        }

        /// The same block the formatter's tests admit, so the two ends agree.
        #[test]
        fn hostile_peer_data_renders_as_closed_words_for_both_peers() {
            let secret = hostile();
            let controller = PeerFacts {
                role: "controller",
                owner: "running",
                log: Some((planner_log(), false)),
                report: Ok(json!({
                    "listen": null, "controller": null, "last_session_error": secret,
                    "remotes": [{
                        "alias": secret, "addr": secret, "online": true,
                        "link_state": "online", "instance_id": secret, "last_error": secret,
                        "agents": [{"name": secret, "status": "idle"},
                                   {"name": secret, "status": secret}],
                    }],
                })),
                tasks: Ok(json!([
                    {"id": secret, "title": secret, "description": secret, "status": "in_progress",
                     "assignee": format!("{secret}@{secret}"), "labels": [secret], "attempts": 1},
                    {"id": secret, "status": secret, "assignee": secret, "labels": secret,
                     "attempts": secret},
                ])),
                runs: vec![
                    Ok(json!([{"status": "running", "prompt": secret, "error": secret}])),
                    Err("timeout"),
                ],
            };
            let worker = PeerFacts {
                role: "worker",
                owner: "running",
                log: Some((String::new(), true)),
                report: Ok(json!({"listen": secret, "controller": secret, "remotes": []})),
                tasks: Ok(json!([{"status": "todo", "assignee": secret, "attempts": 0,
                    "labels": [format!("remote-ctl:{secret}"), format!("exec:{secret}")]}])),
                runs: vec![Ok(json!([]))],
            };
            let expected = [
                "S1PEER v1 begin peers=2",
                "S1PEER peer=0 role=controller owner=running",
                "S1PEER peer=0 link read=ok listen=none controller=none remotes=1 online=1 \
                 connecting=0 linked=1 backoff=0 busy=0 errors=1 agents=2 idle=1 instances=1",
                "S1PEER peer=0 log read=whole ended=switched_off,not_admitted,unknown \
                 round-failed=1 remote-read-failed=1 answer-lost=1 loop-lost=1",
                "S1PEER peer=0 tasks read=ok total=2 shown=2",
                "S1PEER peer=0 task=0 status=in_progress mirror=no exec=no assignee=remote \
                 attempts=1 runs=1 run-status=running skip=unknown",
                "S1PEER peer=0 task=1 status=unknown mirror=unknown exec=unknown assignee=local \
                 attempts=unknown runs=unknown run-status=unknown skip=unknown",
                "S1PEER peer=1 role=worker owner=running",
                "S1PEER peer=1 link read=ok listen=bound controller=connected remotes=0 online=0 \
                 connecting=0 linked=0 backoff=0 busy=0 errors=0 agents=0 idle=0 instances=0",
                "S1PEER peer=1 log read=tail ended=none round-failed=0 remote-read-failed=0 \
                 answer-lost=0 loop-lost=0",
                "S1PEER peer=1 tasks read=ok total=1 shown=1",
                "S1PEER peer=1 task=0 status=todo mirror=yes exec=yes assignee=local attempts=0 \
                 runs=0 run-status=none skip=unknown",
                "S1PEER v1 end",
            ];
            assert_eq!(render(&[controller, worker]), expected.join("\n"));
        }

        #[test]
        fn oversized_and_unreadable_facts_stay_capped_and_unknown() {
            let flood = format!(" WARN {PLANNER}automatic launch round failed\n").repeat(500)
                + &format!(" WARN {PLANNER}automatic launch round ended reason=\"disk_floor\"\n")
                    .repeat(9);
            let run = json!({"status": "failed"});
            let big = || PeerFacts {
                role: "other",
                owner: "absent",
                log: Some((flood.clone(), true)),
                report: Err("failed"),
                tasks: Ok(Value::Array(vec![
                    json!({"status": "done", "attempts": 5000});
                    2000
                ])),
                runs: vec![Ok(Value::Array(vec![run.clone(); 500])); MAX_TASKS],
            };
            let unread = PeerFacts {
                role: "worker",
                owner: "unknown",
                log: None,
                report: Ok(json!({"remotes": SENTINEL})),
                tasks: Ok(json!({"error": SENTINEL})),
                runs: Vec::new(),
            };
            let block = render(&[unread, big(), big(), big(), big()]);
            let lines: Vec<_> = block.lines().collect();
            let head = [
                "S1PEER v1 begin peers=4",
                "S1PEER peer=0 role=worker owner=unknown",
                "S1PEER peer=0 link read=invalid",
                "S1PEER peer=0 log read=unavailable",
                "S1PEER peer=0 tasks read=invalid",
                "S1PEER peer=1 role=other owner=absent",
                "S1PEER peer=1 link read=failed",
                "S1PEER peer=1 log read=tail ended=disk_floor,disk_floor,disk_floor,disk_floor \
                 round-failed=99 remote-read-failed=0 answer-lost=0 loop-lost=0",
                "S1PEER peer=1 tasks read=ok total=999 shown=6",
                "S1PEER peer=1 task=0 status=done mirror=no exec=no assignee=none attempts=99 \
                 runs=99 run-status=failed,failed,failed skip=unknown",
            ];
            assert_eq!(
                (&lines[..head.len()], lines.len()),
                (&head[..], 1 + 4 + 3 * (4 + MAX_TASKS) + 1)
            );
        }

        fn shell(script: &str) -> Command {
            let mut command = Command::new("/bin/sh");
            command.env_clear().args(["-c", script]);
            command
        }

        /// The children are synthetic shells: no orch, project or peer.
        #[test]
        fn failing_or_unbounded_reads_report_a_fixed_word_without_panicking() {
            let far = Instant::now() + Duration::from_secs(30);
            let reads = [
                bounded_read(shell("printf '[1]'"), far),
                bounded_read(shell("printf '[1]'; exit 7"), far),
                bounded_read(shell("printf 'not json'"), far),
                // Still valid JSON where the cap cuts it: only the size is wrong.
                bounded_read(
                    shell(
                        "printf '[1]'; /usr/bin/head -c 300000 /dev/zero | /usr/bin/tr '\\0' ' '",
                    ),
                    far,
                ),
                bounded_read(
                    shell("exec /bin/sleep 30"),
                    Instant::now() + super::super::POLL * 5,
                ),
                bounded_read(shell("printf '[1]'"), Instant::now()),
                bounded_read(Command::new("/nonexistent/invented"), far),
            ];
            assert_eq!(
                reads,
                [
                    Ok(json!([1])),
                    Err("failed"),
                    Err("invalid"),
                    Err("invalid"),
                    Err("timeout"),
                    Err("timeout"),
                    Err("failed"),
                ]
            );
        }

        #[test]
        fn a_read_past_its_deadline_leaves_no_child_behind() {
            let scratch = tempfile::tempdir().expect("scratch directory");
            let record = scratch.path().join("pid");
            let finished = scratch.path().join("finished");
            // No `exec`: a child that is waited for instead of killed goes on to
            // write the second file, and is then just as gone as a killed one.
            let mut command = shell("echo $$ > \"$0\"; /bin/sleep 10; : > \"$1\"");
            command.arg(&record).arg(&finished);
            let read = bounded_read(command, Instant::now() + Duration::from_secs(1));
            let pid = std::fs::read_to_string(&record)
                .expect("the child recorded its PID")
                .trim()
                .parse()
                .expect("a PID");
            // A killed and reaped child no longer answers signal 0.
            let probe = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None);
            assert_eq!(
                (read, probe, finished.exists()),
                (Err("timeout"), Err(nix::errno::Errno::ESRCH), false)
            );
        }
    }
}

struct Peer {
    dir: switch_fixture::ProjectDir,
    name: String,
    os: String,
    home: PathBuf,
    bin: PathBuf,
    serial: Cell<usize>,
    owner: RefCell<Option<Process>>,
    /// `RUST_LOG` for the next foreground owner: daemon diagnostics reach its
    /// stderr only when asked for (the per-event log lines are retired).
    owner_rust_log: RefCell<Option<String>>,
    /// A dispatch-off explicit daemon that serves the CLI between the
    /// fixture's own owners: every `orch` command is a daemon client, so the
    /// CLI seeding that used to precede `start()` needs one. `start()` stops
    /// it before the real owner (which may listen, or dispatch) takes over.
    seed: RefCell<Option<Process>>,
    /// Foreground probes whose leader was not reaped within its phase. They
    /// stay owned here until retired and are bounded-reaped on drop.
    deferred_probes: RefCell<Vec<Probe>>,
    /// Short, private socket directory (`sun_path` is 104 bytes on macOS).
    sockets: tempfile::TempDir,
}

impl Peer {
    fn new(name: &str) -> Self {
        Self::new_with_socket_parent(name, Path::new("/tmp"))
    }

    fn new_with_socket_parent(name: &str, socket_parent: &Path) -> Self {
        let dir = switch_fixture::ProjectDir::new();
        let home = dir.path().join("test-home");
        let bin = home.join("bin");
        fs::create_dir_all(&bin).expect("sandbox home/bin");
        let peer = Self {
            dir,
            name: name.into(),
            os: std::env::consts::OS.into(),
            home,
            bin,
            serial: Cell::new(0),
            owner: RefCell::new(None),
            owner_rust_log: RefCell::new(None),
            seed: RefCell::new(None),
            deferred_probes: RefCell::new(Vec::new()),
            sockets: tempfile::Builder::new()
                .prefix("otd-")
                // 0700: the daemon refuses a group- or world-accessible socket dir.
                .permissions(
                    <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
                )
                .tempdir_in(socket_parent)
                .expect("short socket dir"),
        };
        peer.ok(&["init", "--name", name, "--adapter", "shell"]);
        peer.config("shared", 30_000);
        peer
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.dir.path().join(relative)
    }

    fn config(&self, workspace: &str, stall_ms: u64) {
        let mut config = serde_json::to_value(orch_domain::default_config()).unwrap();
        config["project"]["name"] = json!(self.name);
        config["defaults"]["agent"]["adapter"] = json!("shell");
        config["defaults"]["agent"]["workspace_mode"] = json!(workspace);
        config["defaults"]["agent"]["stall_timeout_ms"] = json!(stall_ms);
        config["defaults"]["agent"]["timeout_ms"] = json!(60_000);
        config["scheduling"]["poll_interval_ms"] = json!(TICK_MS);
        config["scheduling"]["retry_base_delay_ms"] = json!(100);
        // JSON is a YAML subset; avoid a test-only YAML dependency.
        fs::write(
            self.path(".orchestry/config.yml"),
            serde_json::to_vec_pretty(&config).unwrap(),
        )
        .expect("fixture config");
    }

    /// `PATH` for a dashboard child: this fixture's bin dir, then the system
    /// directories, where no agent CLI is installed.
    fn dashboard_path(&self) -> std::ffi::OsString {
        let mut path = self.bin.clone().into_os_string();
        path.push(":/usr/bin:/bin");
        path
    }

    fn command(&self, program: impl AsRef<std::ffi::OsStr>) -> Command {
        let mut command = Command::new(program);
        command
            .env_clear()
            .current_dir(self.dir.path())
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", self.home.join(".config"))
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", self.home.join("global.yml"))
            .env("ORCH_TEST_OS_CAP", &self.os)
            .env("ORCH_TEST_PEER_BLOCK_FILE", self.path("peer-block"))
            .env("ORCH_SOCKET", self.sockets.path().join("s"))
            .env("ORCH_TEST_SOCKET_ROOT", self.sockets.path())
            .env("PATH", self.dashboard_path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Remote peers test")
            .env("GIT_AUTHOR_EMAIL", "peer-test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Remote peers test")
            .env("GIT_COMMITTER_EMAIL", "peer-test@example.invalid")
            .env("NO_COLOR", "1")
            .env_remove("RUST_LOG")
            .env("TERM", "dumb");
        switch_fixture::apply_paths(&mut command, self.dir.path());
        command
    }

    fn spawn(&self, command: Command, label: &str) -> Process {
        switch_fixture::check_launch(&command);
        let (stdout, stderr) = self.captures(label);
        Process::spawn(command, stdout, stderr)
    }

    /// A [`HELD_DECOY`] of this fixture. It is never an `orch`.
    fn spawn_decoy(&self) -> Process {
        let (stdout, stderr) = self.captures("unrelated");
        Process::spawn_held(self.command(HELD_DECOY), stdout, stderr)
    }

    /// Fresh capture paths for one child.
    fn captures(&self, label: &str) -> (PathBuf, PathBuf) {
        let id = self.serial.get();
        self.serial.set(id + 1);
        (
            self.path(&format!("{label}-{id}.stdout")),
            self.path(&format!("{label}-{id}.stderr")),
        )
    }

    /// Whether an explicit daemon of this fixture (owner or seed) is running.
    fn daemon_running(&self) -> bool {
        let running = |slot: &RefCell<Option<Process>>| {
            slot.borrow_mut().as_mut().is_some_and(Process::running)
        };
        running(&self.owner) || running(&self.seed)
    }

    /// Start the dispatch-off seed daemon when nothing else is serving the
    /// CLI, and wait until it answers `daemon status`.
    fn ensure_daemon(&self) {
        if self.daemon_running() {
            return;
        }
        self.seed.borrow_mut().take();
        let mut command = self.command(self.executable());
        command.args(["daemon", "start", "--peer-name", &self.name]);
        *self.seed.borrow_mut() = Some(self.spawn(command, "seed"));
        wait("seed daemon answers", &[self], || {
            self.seed
                .borrow_mut()
                .as_mut()
                .is_some_and(Process::running)
                && self.raw_cli(&["daemon", "status"]).status.success()
        });
    }

    fn executable(&self) -> PathBuf {
        let copied = self.home.join("orch-copy");
        if copied.exists() {
            copied
        } else {
            PathBuf::from(env!("CARGO_BIN_EXE_orch"))
        }
    }

    fn cli(&self, args: &[&str]) -> Output {
        if !matches!(args.first(), Some(&"init") | Some(&"daemon")) {
            self.ensure_daemon();
        }
        self.raw_cli(args)
    }

    fn raw_cli(&self, args: &[&str]) -> Output {
        self.raw_cli_within(args, CLI_WAIT)
    }

    fn raw_cli_within(&self, args: &[&str], within: Duration) -> Output {
        let copied = self.home.join("orch-copy");
        let executable = if copied.exists() {
            copied.as_path()
        } else {
            Path::new(env!("CARGO_BIN_EXE_orch"))
        };
        let mut command = self.command(executable);
        command.args(args);
        self.spawn(command, "cli").output(within)
    }

    fn ok(&self, args: &[&str]) -> String {
        let output = self.cli(args);
        assert!(
            output.status.success(),
            "{} orch {args:?} failed: {:?}\nstdout: {}\nstderr: {}",
            self.name,
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).expect("UTF-8 CLI output")
    }

    fn json(&self, args: &[&str]) -> Value {
        let mut args = args.to_vec();
        args.push("--json");
        let output = self.ok(&args);
        serde_json::from_str(&output)
            .unwrap_or_else(|err| panic!("{} invalid CLI JSON: {err}: {output}", self.name))
    }

    fn git(&self, args: &[&str]) -> String {
        let mut command = self.command("git");
        command.args(args);
        let output = self.spawn(command, "git").output(Duration::from_secs(10));
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    fn start(&self, listen: Option<SocketAddr>) {
        self.start_with_path(listen, None);
    }

    fn joined_status(&self, pid: u32, deadline: Instant) -> Result<(), &'static str> {
        let now = Instant::now();
        if now >= deadline {
            return Err("status-deadline");
        }
        let mut command = self.command(self.executable());
        command.args(["daemon", "status", "--json"]);
        let mut probe = self.spawn(command, "joined-status");
        let exit = probe
            .diagnostic_exit(deadline.min(now + CLI_WAIT))
            .ok_or("status-timed-out")?;
        let stdout = fs::read(&probe.stdout).map_err(|_| "status-unreadable")?;
        joined_owner_ready(exit, &stdout, pid)
    }

    /// [`Peer::start`] with the owner's `PATH` replaced.
    fn start_with_path(&self, listen: Option<SocketAddr>, path: Option<&std::ffi::OsStr>) {
        assert!(self.owner.borrow().is_none(), "already running");
        self.release_seed();
        let began = Instant::now();
        let deadline = began + WAIT;
        let joined = self.joined();
        loop {
            let copied = self.home.join("orch-copy");
            let executable = if copied.exists() {
                copied.as_path()
            } else {
                Path::new(env!("CARGO_BIN_EXE_orch"))
            };
            let mut command = self.command(executable);
            // A foreground `serve` is an explicit daemon start with dispatch ON.
            command.args(["serve", "--peer-name", &self.name]);
            if let Some(path) = path {
                command.env("PATH", path);
            }
            if let Some(addr) = listen {
                command.args(["--listen", &addr.to_string()]);
            }
            // The automatic loop says why a round ended only at WARN.
            let engine = "orch_engine=warn";
            match self.owner_rust_log.borrow().as_deref() {
                Some(filter) => command.env("RUST_LOG", format!("{filter},{engine}")),
                None => command.env("RUST_LOG", engine),
            };
            let process = self.spawn(command, "owner");
            let pid = process.child.id();
            *self.owner.borrow_mut() = Some(process);
            if joined {
                // The joined intake hands ordinary sessions to the status
                // server only after recovery and READY. Its reply names the
                // serving PID, so a stale responder cannot satisfy this wait.
                while self
                    .owner
                    .borrow_mut()
                    .as_mut()
                    .is_some_and(Process::running)
                {
                    match self.joined_status(pid, deadline) {
                        Ok(()) => break,
                        Err(phase) => {
                            assert!(Instant::now() < deadline, "joined owner readiness: {phase}")
                        }
                    }
                    pause_until(deadline);
                }
            } else {
                // The owner lock is acquired before recovery. Cached remote online
                // status can also survive a restart, so neither proves the saved
                // reservations have been reconciled. Startup stamps state.pid only
                // after recovery has completed; require this owner's stamp.
                let within = deadline.saturating_duration_since(Instant::now());
                let wait_began = Instant::now();
                let wait_deadline = wait_began + within;
                let state_pid_matches =
                    || read_json(self.path(".orchestry/state.json"))["pid"] == pid;
                loop {
                    if !self
                        .owner
                        .borrow_mut()
                        .as_mut()
                        .is_some_and(Process::running)
                    {
                        break;
                    }
                    let lock_matches =
                        text(self.path(".orchestry/orchestry.lock")).trim() == pid.to_string();
                    let state_matches = lock_matches.then(state_pid_matches);
                    let status_ok = (state_matches == Some(true))
                        .then(|| self.raw_cli(&["daemon", "status"]).status.success());
                    if status_ok == Some(true) {
                        break;
                    }
                    if Instant::now() >= wait_deadline {
                        // Complete the file observations without another CLI call past the deadline.
                        let mut unmet = vec!["owner has not exited"];
                        if !lock_matches {
                            unmet.push("orchestry.lock does not match the owner PID");
                        }
                        if !state_matches.unwrap_or_else(state_pid_matches) {
                            unmet.push("state.json pid does not match the owner PID");
                        }
                        unmet.push(if status_ok == Some(false) {
                            "daemon status returned unsuccessfully"
                        } else {
                            "daemon status success unconfirmed (probe skipped by PID checks)"
                        });
                        panic!(
                            "timed out waiting for engine owner recovery or exit after {:?}: {}",
                            wait_began.elapsed(),
                            unmet.join("; ")
                        );
                    }
                    thread::sleep(POLL);
                }
            }
            let running = self
                .owner
                .borrow_mut()
                .as_mut()
                .is_some_and(Process::running);
            if running {
                return;
            }
            // Reconnect scenarios deliberately retain the same address. Another
            // process can bind it once the probe listener or previous owner releases it.
            // Retry only a confirmed bind collision, never an unrelated crash.
            let collision = self.owner.borrow().as_ref().is_some_and(|process| {
                text(&process.stderr).contains("Address already in use")
                    || text(&process.stdout).contains("Address already in use")
            });
            assert!(
                listen.is_some() && collision && Instant::now() < deadline,
                "owner exited before recovery (listen {listen:?}, elapsed {:?})\n{}",
                began.elapsed(),
                self.diagnostics()
            );
            self.owner.borrow_mut().take();
        }
    }

    /// Wait until the hand-spawned foreground owner answers `daemon status`:
    /// the CLI is a daemon client, so a command issued before the socket
    /// listens would report "no daemon".
    fn await_owner_socket(&self) {
        wait("owner socket answers", &[self], || {
            self.owner
                .borrow_mut()
                .as_mut()
                .is_some_and(Process::running)
                && self.raw_cli(&["daemon", "status"]).status.success()
        });
    }

    fn stop(&self, signal: Signal) {
        self.release_seed();
        if let Some(mut process) = self.owner.borrow_mut().take() {
            process.terminate(signal);
        }
    }

    /// Stop the seed daemon (if any) so an owner started by hand can take the
    /// owner lock.
    fn release_seed(&self) {
        if let Some(mut seed) = self.seed.borrow_mut().take() {
            seed.terminate(Signal::SIGTERM);
        }
    }

    fn crash_owner_only(&self) {
        let mut process = self.owner.borrow_mut().take().expect("running owner");
        kill(Pid::from_raw(process.child.id() as i32), Signal::SIGKILL).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while process.running() && Instant::now() < deadline {
            thread::sleep(POLL);
        }
        assert!(!process.running(), "killed owner did not exit");
        // This regression deliberately leaves every child untouched. The
        // Peer guard still owns adapter group cleanup on failure.
        process.sweep_group_on_drop = false;
    }

    fn signal(&self, signal: Signal) {
        let owner = self.owner.borrow();
        signal_group(owner.as_ref().expect("running owner").child.id(), signal);
    }

    fn add_agent(&self, name: &str, body: &str, workspace: &str) -> String {
        let id = self.serial.get();
        self.serial.set(id + 1);
        let script = self.path(&format!("agent-{id}.sh"));
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nset -eu\nps -o pgid= -p $$ | tr -d ' ' >> {}\n{body}\n",
                quote(&self.path("adapter-groups"))
            ),
        )
        .expect("shell agent fixture");
        let command = format!("/bin/sh {}", quote(&script));
        self.json(&[
            "agent",
            "add",
            name,
            "--adapter",
            "shell",
            "--command",
            &command,
            "--approval-policy",
            "auto",
            "--workspace-mode",
            workspace,
        ])["id"]
            .as_str()
            .expect("agent id")
            .into()
    }

    fn task(&self, title: &str, assignee: Option<&str>, extra: &[&str]) -> String {
        let mut args = vec!["task", "add", title, "--max-attempts", "3"];
        if let Some(assignee) = assignee {
            args.extend(["--assignee", assignee]);
        }
        args.extend_from_slice(extra);
        self.json(&args)["id"].as_str().expect("task id").into()
    }

    fn joined(&self) -> bool {
        self.path(".orch-project").is_file()
    }

    fn data_dir(&self, project: &str) -> PathBuf {
        orch_client::resolve_data_dir(None, &switch_fixture::data_home(self.dir.path()), project)
            .expect("fixture data directory")
    }

    fn project_id(&self) -> String {
        let pointer =
            fs::read_to_string(self.path(".orch-project")).expect("fixture project pointer");
        pointer.trim_end_matches('\n').into()
    }

    fn detach_rows(&self, project: &str, task: &str, stage: &str) -> Value {
        let data = self.data_dir(project);
        let mut command = self.command("/usr/bin/python3");
        command
            .args(["-I", "-c", DETACH_ROWS])
            .arg(data.join("orch.db"))
            .args([project, task, stage]);
        let output = self.spawn(command, "detach-rows").output(CLI_WAIT);
        assert!(output.status.success(), "read-only detach snapshot failed");
        serde_json::from_slice(&output.stdout).expect("detach snapshot JSON")
    }

    fn detach_identity(&self, task: &str, run: &str) -> Option<DetachIdentity> {
        if !self.joined() {
            return None;
        }
        let project = self.project_id();
        let snapshot = self.detach_rows(&project, task, "before");
        let lease = single_row(&snapshot["leases"], "live lease");
        let lineage = snapshot["lineage"].as_str().expect("live daemon lineage");
        let epoch = lease["epoch"].as_u64().expect("live lease epoch");
        assert!(epoch > 0 && !lineage.is_empty());
        assert_eq!(lease["lineage"], lineage);
        assert_eq!(lease["run_id"], run);
        Some(DetachIdentity {
            project,
            task: task.into(),
            run: run.into(),
            lineage: lineage.into(),
            epoch,
        })
    }

    fn assert_stopped_detach(&self, expected: &DetachIdentity) {
        assert!(
            !self.daemon_running(),
            "detach snapshot requires a stopped owner"
        );
        let rows = self.detach_rows(&expected.project, &expected.task, "after");
        let task = single_row(&rows["tasks"], "stopped task");
        assert_eq!(task["project_id"], expected.project);
        assert_eq!(task["id"], expected.task);
        assert_eq!(task["status"], "in_progress");
        let run = single_row(&rows["runs"], "stopped run");
        let reservation = single_row(&rows["reservations"], "open reservation");
        for row in [run, reservation] {
            assert_eq!(row["project_id"], expected.project);
            assert_eq!(row["task_id"], expected.task);
            assert_eq!(row["epoch"], expected.epoch);
        }
        assert_eq!(run["id"], expected.run);
        assert_eq!(run["status"], "running");
        assert_eq!(run.get("finished_at"), Some(&Value::Null));
        assert_eq!(
            run.get("error"),
            Some(&Value::Null),
            "nothing was cancelled"
        );
        assert_eq!(reservation["run_id"], expected.run);
        assert_eq!(reservation["lineage"], expected.lineage);
        assert_eq!(reservation["alias"], "w1");
        // Joined outbound uses the run ID as its submitted execution key.
        assert_eq!(reservation["execution_key"], expected.run);
        assert!(matches!(
            reservation["state"].as_str(),
            Some("uncertain" | "bound")
        ));
    }

    // An observation must never start a seed: recovery could change the
    // evidence, and a failed query must be distinguishable from an empty list.
    fn served_list(&self, args: &[&str], phase: &'static str) -> Vec<Value> {
        let mut args = args.to_vec();
        args.push("--json");
        let output = self.raw_cli(&args);
        assert!(output.status.success(), "{phase} read failed");
        serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{phase} read invalid"))
    }

    fn joined_read(&self, request: Request, phase: &'static str) -> Value {
        let root = self.dir.path();
        let project = Project::discover(root, Some(root)).expect("fixture project identity");
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fixture client runtime")
            .block_on(async {
                tokio::time::timeout(CLI_WAIT, async {
                    let stream = tokio::net::UnixStream::connect(self.sockets.path().join("s"))
                        .await
                        .expect("connect to fixture owner");
                    let mut session = Session::from_stream(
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
                    .expect("fixture protocol handshake");
                    let reply = session
                        .call(request.into())
                        .await
                        .unwrap_or_else(|_| panic!("{phase} read failed"));
                    serde_json::from_str(reply.ok.get())
                        .unwrap_or_else(|_| panic!("{phase} read invalid"))
                })
                .await
                .unwrap_or_else(|_| panic!("{phase} read deadline"))
            })
    }

    fn tasks(&self) -> Vec<Value> {
        if self.joined() {
            return self.served_list(&["task", "list"], "task list");
        }
        self.legacy_tasks()
    }

    fn legacy_tasks(&self) -> Vec<Value> {
        read_json(self.path(".orchestry/tasks/_index.json"))
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    fn task_value(&self, id: &str) -> Value {
        task_by_id(self.tasks(), id)
    }

    fn wait_task(&self, id: &str, status: &str, phase: &'static str, peers: &[&Peer]) -> Value {
        wait(phase, peers, || self.task_value(id)["status"] == status);
        self.json(&["task", "show", id])
    }

    fn runs(&self, task: &str) -> Vec<Value> {
        if self.joined() {
            return self.served_list(&["logs", "--task", task], "task runs");
        }
        self.legacy_runs(task)
    }

    fn legacy_runs(&self, task: &str) -> Vec<Value> {
        fs::read_dir(self.path(".orchestry/runs"))
            .expect("runs dir")
            .filter_map(Result::ok)
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "json"))
            .map(|entry| read_json(entry.path()))
            .filter(|run| run["task_id"] == task)
            .collect()
    }

    fn state(&self) -> Value {
        if self.joined() {
            return self.joined_read(Request::StateGet(StateGetArgs {}), "owner state");
        }
        read_json(self.path(".orchestry/state.json"))
    }

    fn status(&self, alias: &str) -> Value {
        if self.joined() {
            let report = self.remote_report();
            return report["remotes"]
                .as_array()
                .expect("remote status rows")
                .iter()
                .find(|row| row["alias"] == alias)
                .cloned()
                .unwrap_or(Value::Null);
        }
        self.legacy_status(alias)
    }

    fn remote_report(&self) -> Value {
        self.remote_report_within(CLI_WAIT)
    }

    fn remote_report_within(&self, within: Duration) -> Value {
        let output = self.raw_cli_within(&["remote", "status", "--json"], within);
        assert!(output.status.success(), "remote status read failed");
        serde_json::from_slice(&output.stdout).expect("remote status read invalid")
    }

    fn listener_address(&self, pid: u32, deadline: Instant) -> Option<SocketAddr> {
        if self.joined() {
            assert_eq!(self.foreground_pid(), Some(pid), "listener owner changed");
            let within = deadline.saturating_duration_since(Instant::now());
            assert!(!within.is_zero(), "listener readiness deadline");
            let report = self.remote_report_within(within.min(CLI_WAIT));
            assert_eq!(self.foreground_pid(), Some(pid), "listener owner changed");
            return match report.get("listen") {
                Some(Value::Null) => None,
                Some(Value::String(address)) => {
                    let address = address
                        .parse::<SocketAddr>()
                        .expect("served listener address");
                    assert!(
                        address.ip().is_loopback() && address.port() != 0,
                        "invalid bound listener"
                    );
                    Some(address)
                }
                _ => panic!("invalid listener status"),
            };
        }
        let listener = read_phase_json(self.path(".orchestry/remotes/_listener.json"));
        (listener["pid"] == pid)
            .then(|| loopback_listener_addr(&listener))
            .flatten()
    }

    fn controller_disconnected(&self) -> bool {
        if self.joined() {
            return match self.remote_report().get("controller") {
                Some(Value::Null) => true,
                Some(Value::String(_)) => false,
                _ => panic!("invalid controller status"),
            };
        }
        read_json(self.path(".orchestry/remotes/_listener.json"))["controller_name"].is_null()
    }

    fn legacy_status(&self, alias: &str) -> Value {
        read_json(self.path(&format!(".orchestry/remotes/{alias}.json")))
    }

    fn online(&self, alias: &str, peers: &[&Peer]) {
        wait("peer link online", peers, || {
            remote_is_online(&self.json(&["remote", "status"]), alias)
        });
    }

    fn foreground_pid(&self) -> Option<u32> {
        let mut owner = self.owner.borrow_mut();
        let child = &mut owner.as_mut()?.child;
        matches!(child.try_wait(), Ok(None)).then(|| child.id())
    }

    fn foreground_owner_state(&self) -> String {
        let mut owner = self.owner.borrow_mut();
        let Some(process) = owner.as_mut() else {
            return "not started".into();
        };
        let pid = process.child.id();
        match process.child.try_wait() {
            Ok(None) => format!("pid {pid} running"),
            Ok(Some(status)) => format!("pid {pid} exited: {status}"),
            Err(_) => format!("pid {pid} status unavailable"),
        }
    }

    /// One non-blocking attempt to reap each probe deferred by an earlier phase.
    /// It touches only this peer's own probes, never the custody's.
    fn retire_deferred_probes(&self) {
        self.deferred_probes.borrow_mut().retain_mut(|probe| {
            matches!(
                probe.reap(Instant::now(), &mut |child| child.try_wait()),
                Reap::Pending
            )
        });
    }

    fn message(&self, id: &str) -> Value {
        if self.joined() {
            return self
                .served_list(&["msg", "list"], "message list")
                .into_iter()
                .find(|message| message["id"] == id)
                .unwrap_or(Value::Null);
        }
        self.legacy_message(id)
    }

    fn legacy_message(&self, id: &str) -> Value {
        read_json(self.path(&format!(".orchestry/messages/{id}.json")))
    }

    fn descendant_groups(&self, owner: u32) -> Vec<u32> {
        let mut command = self.command("/bin/ps");
        command.args(["-axo", "pid=,ppid=,pgid="]);
        let mut process = self.spawn(command, "cleanup-ps");
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match process.child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) if Instant::now() < deadline => thread::sleep(POLL),
                _ => return Vec::new(),
            }
        }
        let rows: Vec<(u32, u32, u32)> = text(&process.stdout)
            .lines()
            .filter_map(|line| {
                let fields: Vec<u32> = line
                    .split_whitespace()
                    .filter_map(|word| word.parse().ok())
                    .collect();
                (fields.len() == 3).then(|| (fields[0], fields[1], fields[2]))
            })
            .collect();
        let mut descendants = HashSet::from([owner]);
        loop {
            let before = descendants.len();
            for (pid, parent, _) in &rows {
                if descendants.contains(parent) {
                    descendants.insert(*pid);
                }
            }
            if descendants.len() == before {
                break;
            }
        }
        rows.into_iter()
            .filter_map(|(pid, _, group)| descendants.contains(&pid).then_some(group))
            .collect()
    }

    fn diagnostics(&self) -> String {
        format!("peer state follows\n{}", peer_diagnostics(&[self]))
    }

    /// Typed facts only, through served reads that never start a daemon.
    fn diagnostic_facts(&self) -> peer_diag::PeerFacts {
        let deadline = Instant::now() + peer_diag::PEER_BUDGET;
        let (owner, stderr) = match self.owner.try_borrow_mut() {
            Err(_) => ("unknown", None),
            Ok(mut slot) => match slot.as_mut() {
                None => ("absent", None),
                Some(process) => (
                    match process.child.try_wait() {
                        Ok(None) => "running",
                        Ok(Some(status)) if status.success() => "exit-zero",
                        Ok(Some(status)) if status.code().is_some() => "exit-nonzero",
                        Ok(Some(_)) => "signaled",
                        Err(_) => "unknown",
                    },
                    Some(process.stderr.clone()),
                ),
            },
        };
        let read = |args: &[&str]| {
            let mut command = self.command(self.executable());
            command.args(args);
            peer_diag::bounded_read(command, deadline)
        };
        let tasks = read(&["task", "list", "--json"]);
        let report = read(&["remote", "status", "--json"]);
        let runs = tasks
            .as_ref()
            .ok()
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .take(peer_diag::MAX_TASKS)
            .map(|task| match task["id"].as_str() {
                // An ID that could read as an option is never passed on.
                Some(id) if !id.starts_with('-') => read(&["logs", "--task", id, "--json"]),
                _ => Err("invalid"),
            })
            .collect();
        peer_diag::PeerFacts {
            role: if self.name.contains("controller") {
                "controller"
            } else if self.name.contains("worker") {
                "worker"
            } else {
                "other"
            },
            owner,
            log: stderr.and_then(|path| peer_diag::log_tail(&path)),
            report,
            tasks,
            runs,
        }
    }
}

/// One block for every peer of a failed wait, in the order the test named them.
fn peer_diagnostics(peers: &[&Peer]) -> String {
    let facts: Vec<_> = peers
        .iter()
        .take(peer_diag::MAX_PEERS)
        .map(|peer| peer.diagnostic_facts())
        .collect();
    peer_diag::render(&facts)
}

impl Drop for Peer {
    fn drop(&mut self) {
        // Freeze dispatch before taking the process-tree snapshot: no new
        // detached git/adapter group can appear between inspection and kill.
        let owner = self.owner.borrow().as_ref().map(|p| p.child.id());
        let mut groups = Vec::new();
        if let Some(owner) = owner {
            signal_group(owner, Signal::SIGSTOP);
            groups.extend(self.descendant_groups(owner));
        }
        if let Some(running) = read_json(self.path(".orchestry/state.json"))["running"].as_object()
        {
            groups.extend(running.values().filter_map(|entry| {
                entry["pid"]
                    .as_u64()
                    .and_then(|pid| u32::try_from(pid).ok())
            }));
        }
        // Adapters deliberately start their own process groups. Each fixture
        // records its actual group before doing work, retaining the address
        // even after an owner crash reparents the shell to init.
        groups.extend(
            text(self.path("adapter-groups"))
                .lines()
                .filter_map(|line| line.trim().parse::<u32>().ok()),
        );
        self.stop(Signal::SIGKILL);
        for group in groups {
            signal_group(group, Signal::SIGKILL);
        }
    }
}

// The cached snapshot can precede the health lease. Wait for the same
// authoritative availability that CLI consumers observe.
fn task_by_id(tasks: Vec<Value>, id: &str) -> Value {
    tasks
        .into_iter()
        .find(|task| task["id"] == id)
        .unwrap_or(Value::Null)
}

fn remote_is_online(report: &Value, alias: &str) -> bool {
    report["remotes"].as_array().is_some_and(|remotes| {
        remotes
            .iter()
            .any(|remote| remote["alias"] == alias && remote["online"] == true)
    })
}

fn wait(phase: &'static str, peers: &[&Peer], predicate: impl FnMut() -> bool) {
    wait_for(phase, WAIT, peers, predicate);
}

fn wait_for(
    phase: &'static str,
    within: Duration,
    peers: &[&Peer],
    mut predicate: impl FnMut() -> bool,
) {
    let began = Instant::now();
    let deadline = began + within;
    loop {
        if predicate() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {phase}\nElapsed {:?}\n{}",
            began.elapsed(),
            peer_diagnostics(peers)
        );
        thread::sleep(POLL);
    }
}

/// Observe several real engine ticks while an invariant must remain true.
fn remains(phase: &'static str, duration: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        assert!(predicate(), "invariant failed: {phase}");
        thread::sleep(POLL);
    }
}

fn probe_reusable_peer_port() -> SocketAddr {
    thread_local! {
        static SELECTED: RefCell<HashSet<u16>> = RefCell::default();
    }
    let start = loop {
        let offset = nanoid::nanoid!(4, &['0', '1', '2', '3', '4', '5', '6', '7', '8', '9'])
            .parse::<u16>()
            .expect("four decimal digits");
        if offset < 9980 {
            break 20000 + offset;
        }
    };
    let end = start + 20;
    SELECTED.with_borrow_mut(|selected| {
        for candidate in start..=end {
            let addr = SocketAddr::from(([127, 0, 0, 1], candidate));
            // Binding probes availability only. Keep the address for restart.
            if !selected.contains(&candidate) && TcpListener::bind(addr).is_ok() {
                selected.insert(candidate);
                return addr;
            }
        }
        panic!("no available loopback port in 127.0.0.1:{start}..={end}");
    })
}

fn connect(controller: &Peer, worker: &Peer, alias: &str, addr: SocketAddr) {
    controller.ok(&["remote", "add", alias, &addr.to_string()]);
    worker.start(Some(addr));
    controller.start(None);
    controller.online(alias, &[controller, worker]);
}

/// Registration and readiness use the real CLI and private socket, with
/// neither the dispatch-off seed nor the shared CLI timeout on this path.
struct ForegroundLink<'a> {
    controller: &'a Peer,
    worker: &'a Peer,
    alias: &'a str,
}

impl ForegroundLink<'_> {
    fn check_owners(&self) -> Result<(), &'static str> {
        let controller = self.controller.foreground_pid();
        let worker = self.worker.foreground_pid();
        if controller.is_none() || worker.is_none() {
            return Err("owner unavailable");
        }
        Ok(())
    }

    fn check(&self, deadline: Instant) -> Result<(), &'static str> {
        self.check_owners()?;
        if Instant::now() >= deadline {
            return Err("phase deadline elapsed");
        }
        Ok(())
    }

    fn request(
        &self,
        args: &[&str],
        deadline: Instant,
        collect_json: bool,
    ) -> Result<Value, &'static str> {
        self.request_after_setup(args, deadline, collect_json, &mut || {})
    }

    fn request_after_setup(
        &self,
        args: &[&str],
        deadline: Instant,
        collect_json: bool,
        after_setup: &mut dyn FnMut(),
    ) -> Result<Value, &'static str> {
        self.request_with(&CUSTODY, args, deadline, collect_json, after_setup)
    }

    /// `after_setup` runs once the probe is prepared and before its final
    /// owner and deadline check, so setup time can be made to pass there.
    /// A probe that outlives its owner passes to `custody`.
    fn request_with(
        &self,
        custody: &'static Custody,
        args: &[&str],
        deadline: Instant,
        collect_json: bool,
        after_setup: &mut dyn FnMut(),
    ) -> Result<Value, &'static str> {
        self.controller.retire_deferred_probes();
        self.check(deadline)?;
        // Keep time inside the phase for killing and reaping the probe.
        let probe_deadline = deadline
            .checked_sub(PROBE_REAP_RESERVE)
            .ok_or("phase deadline elapsed")?;
        if Instant::now() >= probe_deadline {
            return Err("phase deadline elapsed");
        }
        let mut capture = tempfile::tempfile().map_err(|_| "probe capture failed")?;
        let stdout = if collect_json {
            capture
                .try_clone()
                .map_err(|_| "probe capture failed")?
                .into()
        } else {
            Stdio::null()
        };
        let mut command = self.controller.command(self.controller.executable());
        after_setup();
        // A waiter must exist before a child does: a refused start fails the
        // request here, with nothing launched and nothing to collect.
        custody.ensure_reaper()?;
        // A probe may only start inside its own part of the phase: this check
        // uses the deadline that keeps the cleanup reserve.
        self.check(probe_deadline)?;
        let mut probe = Probe::with(
            command
                .args(args)
                .process_group(0)
                .stdin(Stdio::null())
                .stdout(stdout)
                .stderr(Stdio::null())
                .spawn()
                .map_err(|_| "probe spawn failed")?,
            custody,
            DEFERRED_REAP_GRACE,
        );

        let result = loop {
            if let Err(reason) = self.check_owners() {
                break Err(reason);
            }
            if Instant::now() >= probe_deadline {
                break Err("probe deadline elapsed");
            }
            match probe.exit() {
                Ok(Some(true)) => break Ok(()),
                Ok(Some(false)) => break Err("probe exited unsuccessfully"),
                Ok(None) => pause_until(probe_deadline),
                Err(reason) => break Err(reason),
            }
        };
        self.settle(probe, result, deadline, &mut |child| child.try_wait())?;
        if collect_json {
            self.collect_response(&mut capture, deadline)
        } else {
            self.check(deadline)?;
            Ok(Value::Null)
        }
    }

    /// Sweep the probe's group while its leader is unreaped, then reap it
    /// within the phase. Whatever the probe produced, a leader that cannot be
    /// reaped by `deadline` stays owned by the controller peer and fails the
    /// phase at the deadline, so cleanup never holds the phase open.
    fn settle(
        &self,
        mut probe: Probe,
        result: Result<(), &'static str>,
        deadline: Instant,
        try_reap: &mut TryReap<'_>,
    ) -> Result<(), &'static str> {
        let reaped = probe.reap(deadline, try_reap);
        if matches!(reaped, Reap::Pending) {
            self.controller.deferred_probes.borrow_mut().push(probe);
        }
        self.check_owners()?;
        result?;
        match reaped {
            Reap::Done => Ok(()),
            Reap::Pending => Err("probe cleanup deferred"),
            Reap::Lost => Err("probe reap failed"),
        }
    }

    fn collect_response(
        &self,
        capture: &mut File,
        deadline: Instant,
    ) -> Result<Value, &'static str> {
        self.check(deadline)?;
        capture.rewind().map_err(|_| "probe capture failed")?;
        let report = phase_json(capture);
        self.check(deadline)?;
        report.ok_or("malformed probe response")
    }

    fn register(&self, addr: SocketAddr, deadline: Instant) -> Result<(), &'static str> {
        self.request(
            &["remote", "add", self.alias, &addr.to_string()],
            deadline,
            false,
        )?;
        Ok(())
    }

    fn wait_online(&self, deadline: Instant) -> Result<(), &'static str> {
        loop {
            let report = self.request(&["remote", "status", "--json"], deadline, true)?;
            let remotes = report["remotes"]
                .as_array()
                .ok_or("malformed probe response")?;
            let mut online = false;
            for remote in remotes {
                let alias = remote["alias"].as_str().ok_or("malformed probe response")?;
                let is_online = remote["online"]
                    .as_bool()
                    .ok_or("malformed probe response")?;
                online |= alias == self.alias && is_online;
            }
            self.check(deadline)?;
            if online {
                return Ok(());
            }
            pause_until(deadline);
        }
    }

    fn online_during(&self, phase: &str) {
        let began = Instant::now();
        if let Err(reason) = self.wait_online(began + WAIT) {
            self.fail(phase, began, reason);
        }
    }

    fn fail(&self, phase: &str, began: Instant, reason: &str) -> ! {
        let link = read_phase_json(
            self.controller
                .path(&format!(".orchestry/remotes/{}.json", self.alias)),
        );
        let listener = self.listener_record();
        let link_state = match link["link_state"].as_str() {
            Some("connecting") => "connecting",
            Some("online") => "online",
            Some("backoff") => "backoff",
            Some("busy") => "busy",
            _ => "unknown",
        };
        let retry_ms = link["next_retry_at"]
            .as_str()
            .and_then(orch_core::clock::epoch_ms_from_iso);
        panic!(
            "{phase}: {reason} after {:?}\ncontroller owner: {}\nworker owner: {}\n\
             worker listener: pid={:?} addr={:?} session_error={}\n\
             controller link: state={link_state} online={:?} attempts={:?} link_error={} retry_epoch_ms={retry_ms:?}\n\
             deferred probe cleanup: {}\n{}",
            began.elapsed(),
            self.controller.foreground_owner_state(),
            self.worker.foreground_owner_state(),
            listener["pid"].as_u64(),
            loopback_listener_addr(&listener),
            listener["last_session_error"].is_string(),
            link["online"].as_bool(),
            link["attempts"].as_u64(),
            link["last_error"].is_string(),
            self.controller.deferred_probes.borrow().len(),
            peer_diagnostics(&[self.controller, self.worker]),
        );
    }

    fn listener_record(&self) -> Value {
        read_phase_json(self.worker.path(".orchestry/remotes/_listener.json"))
    }

    fn bound_address(&self, began: Instant) -> SocketAddr {
        let deadline = began + WAIT;
        let phase = "initial worker listener publication";
        loop {
            let Some(pid) = self.worker.foreground_pid() else {
                self.fail(phase, began, "owner unavailable");
            };
            let address = self.worker.listener_address(pid, deadline);
            if Instant::now() >= deadline {
                self.fail(phase, began, "phase deadline elapsed");
            }
            if let Some(addr) = address
                && self.worker.foreground_pid() == Some(pid)
                && Instant::now() < deadline
            {
                return addr;
            }
            pause_until(deadline);
        }
    }
}

fn pause_until(deadline: Instant) {
    thread::sleep(POLL.min(deadline.saturating_duration_since(Instant::now())));
}

fn loopback_listener_addr(listener: &Value) -> Option<SocketAddr> {
    listener["listen_addr"]
        .as_str()?
        .parse::<SocketAddr>()
        .ok()
        .filter(|addr| addr.ip().is_loopback() && addr.port() != 0)
}

fn phase_json(file: &mut File) -> Option<Value> {
    const MAX_BYTES: u64 = 1024 * 1024;
    let mut bytes = Vec::new();
    let len = file.take(MAX_BYTES + 1).read_to_end(&mut bytes).ok()?;
    if len as u64 > MAX_BYTES {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

fn read_phase_json(path: PathBuf) -> Value {
    File::open(path)
        .ok()
        .and_then(|mut file| phase_json(&mut file))
        .unwrap_or(Value::Null)
}

/// Let the worker bind its own port and register the address it publishes.
fn connect_ephemeral(controller: &Peer, worker: &Peer, alias: &str) -> SocketAddr {
    let link = ForegroundLink {
        controller,
        worker,
        alias,
    };
    let began = Instant::now();
    worker.start(Some("127.0.0.1:0".parse().unwrap()));
    let addr = link.bound_address(began);
    controller.start(None);
    let began = Instant::now();
    if let Err(reason) = link.register(addr, began + WAIT) {
        link.fail("registration", began, reason);
    }
    link.online_during("initial connection");
    addr
}

fn gated_body(peer: &Peer) -> String {
    format!(
        "echo started > {}\nwhile [ ! -f {} ]; do echo working; sleep 0.1; done\necho effect >> {}\necho remote-completed",
        quote(&peer.path("started")),
        quote(&peer.path("release")),
        quote(&peer.path("effect"))
    )
}

fn release(peer: &Peer) {
    fs::write(peer.path("release"), "go").unwrap();
}

fn remote_id(agent: &str, alias: &str) -> String {
    format!("{agent}@{alias}")
}

/// Force the bind/release race without relying on another test's timing.
#[test]
fn occupied_listen_port_retries_after_the_competing_listener_exits() {
    assert_joined_readiness_status_controls();
    let worker = Peer::new("port-race-worker");
    let competing = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = competing.local_addr().unwrap();
    let root = worker.dir.path().to_path_buf();
    thread::scope(|scope| {
        scope.spawn(move || {
            let deadline = Instant::now() + WAIT;
            loop {
                let rejected = fs::read_dir(&root)
                    .unwrap()
                    .flatten()
                    .any(|entry| text(entry.path()).contains("Address already in use"));
                if rejected {
                    drop(competing);
                    return;
                }
                assert!(
                    Instant::now() < deadline,
                    "daemon never attempted occupied port"
                );
                thread::sleep(POLL);
            }
        });
        worker.start(Some(addr));
    });
    assert!(TcpStream::connect_timeout(&addr, Duration::from_secs(2)).is_ok());
}

#[test]
fn s01_agents_snapshot_exposes_online_agents_and_host_capabilities() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let agent = worker.add_agent("executor", "echo done", "shared");
    connect_ephemeral(&controller, &worker, "w1");
    let status = controller.json(&["remote", "status"]);
    let agents = controller.json(&["agent", "list"]);
    let projected_id = remote_id(&agent, "w1");
    let phase = if status["remotes"][0]["agents"]
        .as_array()
        .expect("remote snapshot contains an agent list")
        .iter()
        .any(|entry| entry["id"] == agent)
    {
        "remote agent missing from list projection"
    } else {
        "remote agent missing from status snapshot"
    };
    let agent = agents
        .as_array()
        .expect("agent list contains an array")
        .iter()
        .find(|entry| entry["id"] == projected_id)
        .expect(phase);
    assert_eq!(agent["remote"]["online"], true);
    assert_eq!(agent["adapter"], "remote");
    assert!(
        agent["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!(std::env::consts::OS))
    );
    assert!(
        worker
            .json(&["agent", "list"])
            .as_array()
            .unwrap()
            .iter()
            .all(|agent| !agent["id"].as_str().unwrap().contains('@'))
    );
    assert_eq!(status["remotes"][0]["peer_name"], "worker-one");
    let inbound = worker.json(&["remote", "status"]);
    assert_eq!(inbound["inbound"]["controller_name"], "controller");
}

#[test]
fn s02_remote_task_executes_on_worker_and_persists_proof_and_forwarded_events() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let body = format!(
        "pwd > {}\nprintf '%s' \"$ORCHESTRY_TASK_PROMPT\" > {}\necho remote-event-marker",
        quote(&worker.path("effect")),
        quote(&worker.path("captured-prompt"))
    );
    let agent = worker.add_agent("executor", &body, "shared");
    connect_ephemeral(&controller, &worker, "w1");
    let task = controller.task(
        "remote execution",
        Some(&remote_id(&agent, "w1")),
        &["--description", "delegated-input-marker"],
    );
    let task_value = controller.wait_task(
        &task,
        "done",
        "delegated task done",
        &[&controller, &worker],
    );
    assert_eq!(task_value["proof"]["remote"], "w1");
    assert_eq!(
        fs::canonicalize(text(worker.path("effect")).trim()).unwrap(),
        fs::canonicalize(worker.dir.path()).unwrap()
    );
    assert!(!controller.path("effect").exists());
    let runs = controller.runs(&task);
    assert_eq!(runs.len(), 1);
    let run_id = runs[0]["id"].as_str().unwrap();
    let mirror = worker
        .tasks()
        .into_iter()
        .find(|task| {
            task["labels"]
                .as_array()
                .unwrap()
                .contains(&json!(format!("exec:{run_id}")))
        })
        .expect("worker mirror task");
    assert_eq!(mirror["assignee"], agent);
    assert_eq!(mirror["max_attempts"], 1);
    assert_eq!(mirror["description"], runs[0]["prompt"]);
    let prompt = text(worker.path("captured-prompt"));
    assert!(prompt.contains("delegated-input-marker"));
    assert!(prompt.contains("Remote execution"));
    assert!(prompt.contains("controller files are not available"));
    wait(
        "forwarded output in controller run log",
        &[&controller, &worker],
        || {
            if controller.joined() {
                return controller
                    .joined_read(
                        Request::RunEvents(RunEventsArgs {
                            run_id: orch_proto::bounded::Id::new(run_id).expect("fixture run id"),
                        }),
                        "forwarded run events",
                    )
                    .to_string()
                    .contains("remote-event-marker");
            }
            text(controller.path(&format!(".orchestry/runs/{run_id}.jsonl")))
                .contains("remote-event-marker")
        },
    );
}

fn read_welcome_line(stream: &TcpStream, deadline: Instant) -> io::Result<Vec<u8>> {
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "welcome deadline elapsed after receiving {} bytes",
                    line.len()
                ),
            ));
        }
        // Bound the entire frame, including a reply that arrives in pieces.
        stream.set_read_timeout(Some(remaining))?;
        let available = match reader.fill_buf() {
            Ok([]) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "connection closed before welcome newline ({} bytes received)",
                        line.len()
                    ),
                ));
            }
            Ok(available) => available,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        };
        if let Some(newline) = available.iter().position(|&byte| byte == b'\n') {
            line.extend_from_slice(&available[..=newline]);
            return Ok(line);
        }
        line.extend_from_slice(available);
        let consumed = available.len();
        reader.consume(consumed);
    }
}

#[test]
fn s03_second_controller_is_busy_and_same_instance_can_take_over_and_restart() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let other = Peer::new("other-controller");
    worker.add_agent("executor", "echo done", "shared");
    let addr = probe_reusable_peer_port();
    connect(&controller, &worker, "w1", addr);
    other.ok(&["remote", "add", "w1", &addr.to_string()]);
    other.start(None);
    wait(
        "different controller busy",
        &[&controller, &worker, &other],
        || {
            other.status("w1")["last_error"]
                .as_str()
                .is_some_and(|error| error.to_lowercase().contains("busy"))
        },
    );
    assert_eq!(controller.status("w1")["online"], true);
    assert_ne!(other.status("w1")["online"], true);
    other.stop(Signal::SIGTERM);
    // Freeze the old owner so its socket is genuinely half-open, rather than
    // relying on EOF racing a restart. A same-id hello must replace it.
    controller.signal(Signal::SIGSTOP);
    let instance = text(controller.path(".orchestry/peer-id"));
    {
        let link = ForegroundLink {
            controller: &controller,
            worker: &worker,
            alias: "w1",
        };
        let began = Instant::now();
        let deadline = began + WAIT;
        let mut stream = TcpStream::connect_timeout(&addr, WAIT)
            .unwrap_or_else(|error| link.fail("same-instance connect", began, &error.to_string()));
        stream
            .set_write_timeout(Some(deadline.saturating_duration_since(Instant::now())))
            .unwrap_or_else(|error| {
                link.fail("same-instance send timeout", began, &error.to_string())
            });
        writeln!(stream, "{}", json!({"t":"hello", "proto":1, "instance_id":instance.trim(), "name":"controller", "os":"test", "agents":[]}))
            .unwrap_or_else(|error| link.fail("same-instance hello", began, &error.to_string()));
        let line = read_welcome_line(&stream, deadline).unwrap_or_else(|error| {
            link.fail("same-instance welcome", began, &format!("{error:?}"))
        });
        let welcome: Value = serde_json::from_slice(&line).unwrap_or_else(|error| {
            link.fail("same-instance welcome JSON", began, &error.to_string())
        });
        assert_eq!(welcome["t"], "welcome", "same-instance takeover: {welcome}");
    }
    controller.signal(Signal::SIGCONT);
    controller.stop(Signal::SIGKILL);
    controller.start(None);
    controller.online("w1", &[&controller, &worker, &other]);
    assert_eq!(text(controller.path(".orchestry/peer-id")), instance);
}

#[test]
fn s04_cross_peer_messages_and_replies_preserve_addresses_and_ack_delivery() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let executor = worker.add_agent("executor", "echo done", "shared");
    let lead = controller.add_agent("lead", "echo done", "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let sent = controller.json(&[
        "msg",
        "send",
        &remote_id(&executor, "w1"),
        "question-marker",
        "--from",
        &lead,
        "--subject",
        "remote question",
    ]);
    let id = sent[0]["id"].as_str().unwrap();
    wait(
        "message persisted on worker and acked on controller",
        &[&controller, &worker],
        || {
            worker.message(id)["body"] == "question-marker"
                && controller.message(id)["status"] == "delivered"
        },
    );
    assert_eq!(
        worker.message(id)["from_agent_id"],
        remote_id(&lead, "controller")
    );
    assert_eq!(worker.message(id)["to_agent_id"], executor);
    let reply = worker.json(&[
        "msg",
        "send",
        &remote_id(&lead, "controller"),
        "answer-marker",
        "--from",
        &executor,
        "--reply-to",
        id,
    ]);
    let reply_id = reply[0]["id"].as_str().unwrap();
    wait("reply persisted and acked", &[&controller, &worker], || {
        controller.message(reply_id)["body"] == "answer-marker"
            && worker.message(reply_id)["status"] == "delivered"
    });
    assert_eq!(
        controller.message(reply_id)["from_agent_id"],
        remote_id(&executor, "w1")
    );
    assert_eq!(controller.message(reply_id)["reply_to"], id);
}

#[test]
fn invalid_recipient_in_either_direction_is_terminal_and_link_stays_online() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let executor = worker.add_agent("executor", "echo done", "shared");
    let lead = controller.add_agent("lead", "echo done", "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    for (sender, receiver, alias, recipient) in [
        (&controller, &worker, "w1", executor.as_str()),
        (&worker, &controller, "controller", lead.as_str()),
    ] {
        // Unknown IDs deliberately bypass discovery's optional early check:
        // deleting an agent after discovery can always race message delivery.
        let bogus = sender.json(&[
            "msg",
            "send",
            &remote_id("agt_deleted", alias),
            "bogus-marker",
        ]);
        let bad_id = bogus[0]["id"].as_str().unwrap();
        let valid = sender.json(&[
            "msg",
            "send",
            &remote_id(recipient, alias),
            "valid-after-bogus",
        ]);
        let good_id = valid[0]["id"].as_str().unwrap();
        let assert_online = || {
            let status = controller.status("w1");
            assert_eq!(
                status["online"], true,
                "link went offline after invalid recipient: {status}"
            );
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut completed = false;
        while !completed && Instant::now() < deadline {
            assert_online();
            let bad = sender.message(bad_id);
            completed = bad["status"] == "delivered"
                && bad["subject"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("[rejected]"))
                && bad["body"]
                    .as_str()
                    .is_some_and(|s| s.contains("local agent"))
                && sender.message(good_id)["status"] == "delivered"
                && receiver.message(good_id)["body"] == "valid-after-bogus";
            thread::sleep(POLL);
        }
        assert!(
            completed,
            "{alias}: messages did not reach terminal rejection/delivery: bad={} good={} receiver={}",
            sender.message(bad_id),
            sender.message(good_id),
            receiver.message(good_id)
        );
        // With both messages settled, watch the link for the whole window.
        // Bound the gap as well as the count, so that a stalled poll cannot
        // step over an outage.
        let began = Instant::now();
        let window_end = began + Duration::from_secs(5);
        let mut previous = began;
        let mut widest_gap = Duration::ZERO;
        let mut samples = 0;
        while Instant::now() < window_end {
            assert_online();
            let sampled = Instant::now();
            widest_gap = widest_gap.max(sampled - previous);
            previous = sampled;
            samples += 1;
            thread::sleep(POLL);
        }
        widest_gap = widest_gap.max(window_end.saturating_duration_since(previous));
        assert!(
            samples >= 20,
            "{alias}: insufficient online samples: {samples}"
        );
        assert!(
            widest_gap <= Duration::from_millis(500),
            "{alias}: online sample gap {widest_gap:?} in {samples} samples"
        );
        let log = sender.json(&["msg", "list"]);
        assert!(
            log.to_string().contains("[rejected]"),
            "rejection invisible in orch msg log: {log}"
        );
        assert!(receiver.message(bad_id).is_null());
    }
}

#[test]
fn s05_worker_outage_marks_offline_and_queued_task_dispatches_after_restart() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let agent = worker.add_agent("executor", "echo restarted", "shared");
    let addr = connect_ephemeral(&controller, &worker, "w1");
    worker.stop(Signal::SIGKILL);
    wait_for(
        "worker offline within 20 seconds",
        Duration::from_secs(20),
        &[&controller, &worker],
        || controller.status("w1")["online"] == false,
    );
    let task = controller.task("wait while offline", Some(&remote_id(&agent, "w1")), &[]);
    remains(
        "offline task stays todo without any run",
        Duration::from_millis(500),
        || controller.task_value(&task)["status"] == "todo" && controller.runs(&task).is_empty(),
    );
    assert!(
        controller
            .ok(&["task", "show", &task])
            .contains("remote w1 offline")
    );
    let agents = controller.json(&["agent", "list"]);
    let cached = agents
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == remote_id(&agent, "w1"))
        .unwrap();
    assert_eq!(cached["remote"]["online"], false);
    worker.start(Some(addr));
    ForegroundLink {
        controller: &controller,
        worker: &worker,
        alias: "w1",
    }
    .online_during("worker restart reconnect");
    controller.wait_task(&task, "done", "outage task done", &[&controller, &worker]);
    assert_eq!(controller.runs(&task).len(), 1);
}

struct HealthLeaseFixture {
    _dir: tempfile::TempDir,
    paths: orch_infra::storage::paths::Paths,
    publisher: orch_infra::storage::remote::FileRemoteStore,
    status: orch_domain::RemoteStatus,
}

impl HealthLeaseFixture {
    async fn new() -> Self {
        use orch_infra::storage::{lock::acquire_lock, paths::Paths, remote::FileRemoteStore};
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(dir.path());
        assert!(acquire_lock(&paths.lock_path()).await.unwrap().acquired);
        let publisher = FileRemoteStore::new(paths.clone());
        let status = orch_domain::RemoteStatus {
            alias: "w1".into(),
            addr: "127.0.0.1:1".into(),
            online: true,
            last_seen: None,
            last_error: None,
            peer_name: None,
            instance_id: None,
            os: None,
            agents: vec![],
            peer_version: None,
            link_state: orch_domain::LinkState::Online,
            next_retry_at: None,
            attempts: 0,
        };
        publisher.write_status(&status).await.unwrap();
        Self {
            _dir: dir,
            paths,
            publisher,
            status,
        }
    }

    fn reader(&self) -> orch_infra::storage::remote::FileRemoteStore {
        orch_infra::storage::remote::FileRemoteStore::new(self.paths.clone())
    }

    fn deny_status_writes(&self) -> StatusWriteFault {
        let dir = self.paths.remotes_dir();
        let fault = StatusWriteFault(dir.clone(), fs::metadata(&dir).unwrap().permissions());
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
        assert!(File::create(dir.join("write-probe")).is_err());
        fault
    }
}

struct StatusWriteFault(PathBuf, fs::Permissions);

impl Drop for StatusWriteFault {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.0, self.1.clone());
    }
}

#[tokio::test]
async fn s20_health_lease_missing_sidecar_makes_cached_online_status_offline() {
    let fixture = HealthLeaseFixture::new().await;
    fs::remove_file(fixture.paths.remotes_dir().join("w1.health")).unwrap();
    assert!(
        !fixture
            .reader()
            .read_status("w1")
            .await
            .unwrap()
            .unwrap()
            .online
    );
}

#[tokio::test]
async fn s20_health_lease_surviving_clone_keeps_published_status_online() {
    let fixture = HealthLeaseFixture::new().await;
    let reader = fixture.reader();
    let clone = fixture.publisher.clone();
    drop(fixture.publisher);
    let observed = reader.read_status("w1").await.unwrap().unwrap();
    drop(clone);
    assert!(observed.online);
}

#[tokio::test]
async fn s20_health_lease_last_clone_drop_makes_cached_online_status_offline() {
    let fixture = HealthLeaseFixture::new().await;
    let reader = fixture.reader();
    let clone = fixture.publisher.clone();
    drop(fixture.publisher);
    drop(clone);
    assert!(!reader.read_status("w1").await.unwrap().unwrap().online);
}

#[tokio::test]
async fn s20_health_lease_failed_online_save_withdraws_existing_publication() {
    let fixture = HealthLeaseFixture::new().await;
    let _fault = fixture.deny_status_writes();
    assert!(
        fixture
            .publisher
            .write_status(&fixture.status)
            .await
            .is_err()
    );
    assert!(
        !fixture
            .reader()
            .read_status("w1")
            .await
            .unwrap()
            .unwrap()
            .online
    );
}

#[tokio::test]
async fn s20_health_lease_failed_offline_save_withdraws_existing_publication() {
    let mut fixture = HealthLeaseFixture::new().await;
    let _fault = fixture.deny_status_writes();
    fixture.status.online = false;
    assert!(
        fixture
            .publisher
            .write_status(&fixture.status)
            .await
            .is_err()
    );
    assert!(
        !fixture
            .reader()
            .read_status("w1")
            .await
            .unwrap()
            .unwrap()
            .online
    );
}

#[test]
fn s21_removing_link_releases_health_lease_while_controller_owner_stays_live() {
    let worker = Peer::new("worker-lease-lifetime");
    let controller = Peer::new("controller-lease-lifetime");
    worker.add_agent("executor", "echo healthy", "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let snapshot = controller.path(".orchestry/remotes/w1.json");
    let cached = fs::read(&snapshot).unwrap();
    let health = controller.path(".orchestry/remotes/w1.health");
    controller.ok(&["remote", "remove", "w1"]);
    wait(
        "removed link releases its kernel lease",
        &[&controller, &worker],
        || File::open(&health).unwrap().try_lock_shared().is_ok(),
    );
    assert!(
        controller
            .owner
            .borrow_mut()
            .as_mut()
            .unwrap()
            .child
            .try_wait()
            .unwrap()
            .is_none(),
        "controller owner must remain live after removing a link"
    );
    // Retained JSON has no authority once the per-link task is gone, even
    // though the manager and engine still own their shared runtime stores.
    fs::write(&snapshot, cached).unwrap();
    assert_eq!(read_json(&snapshot)["online"], true);
    let reader = orch_infra::storage::remote::FileRemoteStore::new(
        orch_infra::storage::paths::Paths::new(controller.dir.path()),
    );
    let observed = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(reader.read_status("w1"))
        .unwrap()
        .unwrap();
    assert!(!observed.online);
}

/// How many times the foreground daemon has logged a pending reconnect: the
/// link-loss diagnostic that survives an unwritable status record.
fn reconnects(peer: &Peer) -> usize {
    let owner = peer.owner.borrow();
    let owner = owner.as_ref().unwrap();
    format!("{}{}", text(&owner.stdout), text(&owner.stderr))
        .matches("Peer reconnect pending")
        .count()
}

#[test]
fn s19_failed_status_save_and_socket_loss_block_new_dispatch_until_recovery() {
    let worker = Peer::new("worker-status-failure");
    let controller = Peer::new("controller-status-failure");
    // Socket loss is logged by the foreground daemon only under RUST_LOG
    // (CHANGELOG [Unreleased]: no per-event log lines by default).
    *controller.owner_rust_log.borrow_mut() = Some("orch_peer=debug".into());
    let agent = worker.add_agent("executor", "echo recovered", "shared");
    let local = controller.add_agent("local", "echo local-unaffected", "shared");
    let addr = probe_reusable_peer_port();
    connect(&controller, &worker, "w1", addr);

    struct RestorePermissions(PathBuf, fs::Permissions);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, self.1.clone());
        }
    }
    let dir = controller.path(".orchestry/remotes");
    let permissions = RestorePermissions(dir.clone(), fs::metadata(&dir).unwrap().permissions());
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
    assert!(
        File::create(dir.join("write-probe")).is_err(),
        "fault injection must deny writes"
    );
    // The per-event log lines are retired (CHANGELOG [Unreleased]); the
    // operator-visible record is the daemon's live `remote status`.
    wait(
        "daemon reports the unwritable status as unavailable",
        &[&controller, &worker],
        || controller.json(&["remote", "status"])["remotes"][0]["online"] == false,
    );
    assert_eq!(
        controller.legacy_status("w1")["online"],
        true,
        "fault must retain the stale snapshot"
    );
    let status = controller.json(&["remote", "status"]);
    assert_eq!(status["remotes"][0]["online"], false);
    assert!(status["remotes"][0]["last_error"].is_string());
    assert_eq!(
        status["remotes"][0]["link_state"], "online",
        "only the status write failed; the link itself is still up"
    );
    let reconnects_before = reconnects(&controller);
    worker.stop(Signal::SIGKILL);
    wait(
        "daemon records peer socket loss",
        &[&controller, &worker],
        || reconnects(&controller) > reconnects_before,
    );
    let task = controller.task("wait for healthy link", Some(&remote_id(&agent, "w1")), &[]);
    let local_task = controller.task("local dispatch unaffected", Some(&local), &[]);
    controller.wait_task(
        &local_task,
        "done",
        "local task done during status failure",
        &[&controller, &worker],
    );
    remains(
        "no remote attempt or reservation while status is unwritable",
        Duration::from_millis(500),
        || {
            let state = controller.state();
            let valid = controller.task_value(&task)["status"] == "todo"
                && controller.task_value(&task)["attempts"] == 0
                && controller.runs(&task).is_empty()
                && state["running"].get(&task).is_none();
            assert!(valid, "{}", controller.diagnostics());
            valid
        },
    );
    assert!(
        controller
            .ok(&["task", "show", &task])
            .contains("remote w1 offline")
    );
    assert!(
        worker.legacy_tasks().is_empty(),
        "no submit may create a worker mirror"
    );

    controller.stop(Signal::SIGKILL);
    controller.start(None);
    let another_local = controller.task("local dispatch after restart", Some(&local), &[]);
    controller.wait_task(
        &another_local,
        "done",
        "local task done after restart",
        &[&controller, &worker],
    );
    assert_eq!(controller.task_value(&task)["status"], "todo");
    assert_eq!(controller.task_value(&task)["attempts"], 0);
    assert!(controller.runs(&task).is_empty());

    drop(permissions);
    worker.start(Some(addr));
    controller.online("w1", &[&controller, &worker]);
    controller.wait_task(
        &task,
        "done",
        "remote task done after status recovery",
        &[&controller, &worker],
    );
    assert_eq!(controller.task_value(&task)["attempts"], 1);
    assert_eq!(controller.runs(&task).len(), 1);
    assert_eq!(worker.tasks().len(), 1);
    assert_eq!(
        controller.json(&["remote", "status"])["remotes"][0]["last_error"],
        Value::Null
    );
}

#[test]
fn s06_inflight_link_outage_beyond_stall_timeout_never_retries_or_duplicates_effect() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    controller.config("shared", 500);
    let agent = worker.add_agent("executor", &gated_body(&worker), "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let task = controller.task(
        "exactly one worker effect",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait("worker shell started", &[&controller, &worker], || {
        worker.path("started").exists()
    });
    fs::write(controller.path("peer-block"), "block").unwrap();
    wait(
        "test hook disconnects link",
        &[&controller, &worker],
        || controller.status("w1")["online"] == false,
    );
    assert!(
        controller
            .ok(&["task", "show", &task])
            .contains("outcome pending")
    );
    // Four times the configured controller stall timeout. The worker still
    // emits progress; only the network is unavailable.
    remains(
        "outage cannot fail or retry the remote run",
        Duration::from_secs(2),
        || {
            let value = controller.task_value(&task);
            value["status"] == "in_progress"
                && value["attempts"] == 1
                && controller.runs(&task).len() == 1
        },
    );
    release(&worker);
    wait(
        "effect completed while disconnected",
        &[&controller, &worker],
        || worker.path("effect").exists(),
    );
    remains(
        "finished effect awaits outcome while offline",
        Duration::from_millis(300),
        || controller.task_value(&task)["status"] == "in_progress",
    );
    fs::remove_file(controller.path("peer-block")).unwrap();
    controller.online("w1", &[&controller, &worker]);
    let value = controller.wait_task(
        &task,
        "done",
        "remote task done after link recovery",
        &[&controller, &worker],
    );
    assert_eq!(value["attempts"], 1);
    assert_eq!(controller.runs(&task).len(), 1);
    assert_eq!(worker.tasks().len(), 1);
    assert_eq!(text(worker.path("effect")), "effect\n");
}

/// A controller restart used to cancel the reservation, which discarded an
/// outcome the worker was still computing — and left the worker computing it.
/// The execution is rehydrated instead: the first sync of the new session must
/// not read the live mirror as an orphan, and the outcome must still land.
#[test]
fn s07_controller_restart_rehydrates_a_remote_run_without_cancelling_its_mirror() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let agent = worker.add_agent("executor", &gated_body(&worker), "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let task = controller.task(
        "survive a controller restart",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait(
        "running shell before restart",
        &[&controller, &worker],
        || worker.path("started").exists(),
    );
    let mirror = worker.tasks()[0]["id"].as_str().unwrap().to_owned();
    controller.stop(Signal::SIGKILL);
    controller.start(None);
    controller.online("w1", &[&controller, &worker]);
    // The worker's mirror is still running, so the sync is not allowed to
    // cancel it — and the shell is still waiting for its gate.
    remains(
        "the live mirror survives the first sync",
        Duration::from_millis(500),
        || {
            worker.tasks()[0]["status"] == "in_progress"
                && controller.task_value(&task)["status"] == "in_progress"
        },
    );
    assert_eq!(worker.tasks()[0]["id"], mirror);
    release(&worker);
    let value = controller.wait_task(
        &task,
        "done",
        "rehydrated task done",
        &[&controller, &worker],
    );
    assert_eq!(value["attempts"], 1);
    // One run, one effect: a rehydrated execution is never submitted again.
    let runs = controller.runs(&task);
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["status"], "succeeded");
    assert_eq!(worker.tasks().len(), 1);
    assert_eq!(text(worker.path("effect")), "effect\n");
}

#[test]
fn s22_sigterm_serve_detaches_a_remote_run_and_the_restart_collects_it() {
    connected_shutdown_detaches_the_remote_run(false);
}

#[test]
fn s22b_sigterm_run_watch_detaches_a_remote_run() {
    connected_shutdown_detaches_the_remote_run(true);
}

/// The dashboard is a client of the controller's daemon: a SIGTERM to it ends
/// the dashboard (restoring the terminal) and nothing else. The daemon keeps
/// its owner lock, its listener and the remote run; the run then completes.
/// (Before S2a-cli the TUI owned the engine and this test pinned that its exit
/// detached the run; that duty belongs to the daemon's own shutdown, s22/s22b.)
#[test]
fn s22c_sigterm_tui_leaves_the_daemon_and_its_remote_run_untouched() {
    use portable_pty::{CommandBuilder, PtySize, native_pty_system};

    struct Dashboard {
        child: Box<dyn portable_pty::Child + Send + Sync>,
        master: Option<Box<dyn portable_pty::MasterPty + Send>>,
    }
    impl Drop for Dashboard {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            self.master.take();
        }
    }

    let worker = Peer::new("shutdown-worker");
    let controller = Peer::new("shutdown-controller");
    let agent = worker.add_agent("executor", &shutdown_gated_body(&worker), "shared");
    let worker_addr = probe_reusable_peer_port();
    let controller_addr = probe_reusable_peer_port();
    controller.ok(&["remote", "add", "w1", &worker_addr.to_string()]);
    worker.start(Some(worker_addr));
    // The dashboard asks the daemon for every adapter's model list on its
    // first tick, and the daemon runs those probes: keep the developer's own
    // agent CLIs off the daemon's PATH.
    controller.start_with_path(Some(controller_addr), Some(&controller.dashboard_path()));
    let peers = [&controller, &worker];
    controller.online("w1", &peers);
    let task = controller.task(
        "TUI exit leaves the run alone",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait("running remote shell", &peers, || {
        worker.path("started").exists()
    });
    let pid = text(worker.path("started")).trim().parse::<i32>().unwrap();
    wait("the worker reported the run running", &peers, || {
        controller.runs(&task)[0]["status"] == "running"
    });

    let pair = native_pty_system()
        .openpty(PtySize {
            rows: 30,
            cols: 120,
            pixel_width: 0,
            pixel_height: 0,
        })
        .unwrap();
    let fixture = controller.command(env!("CARGO_BIN_EXE_orch"));
    let mut command = CommandBuilder::new(fixture.get_program());
    for (key, value) in fixture.get_envs() {
        if let Some(value) = value {
            command.env(key, value);
        } else {
            command.env_remove(key);
        }
    }
    command.env("TERM", "xterm-256color");
    command.env("PATH", controller.dashboard_path());
    command.cwd(controller.dir.path());
    command.args(["tui"]);
    let mut dashboard = Dashboard {
        child: pair.slave.spawn_command(command).unwrap(),
        master: Some(pair.master),
    };
    drop(pair.slave);
    let mut reader = dashboard
        .master
        .as_ref()
        .unwrap()
        .try_clone_reader()
        .unwrap();
    let capture = controller.path("tui-capture");
    let mut log = File::create(&capture).unwrap();
    let reading = thread::spawn(move || {
        let _ = std::io::copy(&mut reader, &mut log);
    });
    wait("the dashboard drew", &peers, || {
        text(&capture).contains("ORCH")
    });

    let client = dashboard.child.process_id().unwrap();
    kill(Pid::from_raw(client as i32), Signal::SIGTERM).unwrap();
    let started = Instant::now();
    let status = loop {
        if let Some(status) = dashboard.child.try_wait().unwrap() {
            break status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "TUI SIGTERM timed out: {}",
            text(&capture)
        );
        thread::sleep(POLL);
    };
    assert!(status.success(), "TUI exit {status:?}: {}", text(&capture));
    dashboard.master.take();
    reading.join().unwrap();
    assert!(
        text(&capture).contains("\x1b[?1049l"),
        "TUI did not restore alternate screen"
    );

    // The daemon is untouched: still the owner, still listening, run intact.
    assert!(
        controller
            .owner
            .borrow_mut()
            .as_mut()
            .is_some_and(Process::running),
        "the dashboard's exit stopped the daemon"
    );
    if controller.joined() {
        let owner_pid = controller.foreground_pid().expect("controller daemon");
        assert_eq!(
            controller.joined_status(owner_pid, Instant::now() + CLI_WAIT),
            Ok(()),
            "the dashboard's exit cost the daemon its ownership"
        );
    } else {
        assert!(controller.path(".orchestry/orchestry.lock").exists());
    }
    assert!(
        kill(Pid::from_raw(pid), None).is_ok(),
        "the worker's shell must survive the dashboard's exit"
    );
    assert_eq!(worker.tasks()[0]["status"], "in_progress");
    assert_eq!(controller.task_value(&task)["status"], "in_progress");
    assert_eq!(controller.status("w1")["online"], true);
    release(&worker);
    let value = controller.wait_task(
        &task,
        "done",
        "remote task done after dashboard exits",
        &peers,
    );
    assert_eq!(value["attempts"], 1);
    assert_eq!(text(worker.path("effect")), "effect\n");
    sigterm_owner(&controller);
    sigterm_owner(&worker);
}

fn shutdown_gated_body(peer: &Peer) -> String {
    // Keep stdout silent while gated: a closed event pipe must not mask a
    // surviving adapter's side effect after the controller has exited.
    // Publish the PID by rename: callers wait for `started` to exist and
    // then parse it, so it must never be observed empty.
    format!(
        "echo $$ > {tmp}\nmv {tmp} {}\nwhile [ ! -f {} ]; do sleep 0.04; done\necho effect >> {}",
        quote(&peer.path("started")),
        quote(&peer.path("release")),
        quote(&peer.path("effect")),
        tmp = quote(&peer.path("started.tmp")),
    )
}

fn sigterm_owner(peer: &Peer) -> Output {
    sigterm_owner_within(peer, Duration::from_secs(5))
}

fn sigterm_owner_within(peer: &Peer, limit: Duration) -> Output {
    let process = peer.owner.borrow_mut().take().expect("running owner");
    // Signal the controller itself, matching a service manager's SIGTERM.
    kill(Pid::from_raw(process.child.id() as i32), Signal::SIGTERM).unwrap();
    let started = Instant::now();
    let output = process.output(limit);
    eprintln!("{} SIGTERM exit in {:?}", peer.name, started.elapsed());
    assert!(
        output.status.success(),
        "SIGTERM was not graceful: {:?}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    if peer.joined() {
        retake_data_directory(&peer.data_dir(&peer.project_id()))
            .expect("the exited owner still holds its data directory");
    } else {
        assert!(!peer.path(".orchestry/orchestry.lock").exists());
    }
    output
}

/// A joined owner keeps no lock file to remove. It holds its data directory by
/// a kernel lock, so it has let go once the directory can be taken again. The
/// hold is read-only and ends before this returns.
fn retake_data_directory(data: &Path) -> Result<(), DataDirError> {
    ImportGuard::acquire(data).map(drop)
}

/// The control for [`retake_data_directory`]. It starts no process.
#[test]
fn retaking_a_data_directory_is_refused_until_its_holder_lets_go() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let data = scratch.path().join("data");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "2027-01-01T00:00:00.000Z".into(),
        binary_version: "synthetic".into(),
        executable: "synthetic".into(),
    };
    let held = DataDir::acquire(&data, &holder).expect("new data directory");
    let refused = retake_data_directory(&data);
    assert!(matches!(refused, Err(DataDirError::Held(_))), "{refused:?}");
    drop(held);
    retake_data_directory(&data).expect("a released data directory");
}

/// A graceful controller shutdown **detaches** a remote run: no cancel is
/// sent, the worker keeps executing, and the reservation survives for the
/// next start to rehydrate. The live failure: a SIGTERM mid-flight cancelled
/// the task on the controller and the mirror on the worker.
fn connected_shutdown_detaches_the_remote_run(watch: bool) {
    let worker = Peer::new("shutdown-worker");
    let controller = Peer::new("shutdown-controller");
    let agent = worker.add_agent("executor", &shutdown_gated_body(&worker), "shared");
    let worker_addr = probe_reusable_peer_port();
    let controller_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    controller.ok(&["remote", "add", "w1", &worker_addr.to_string()]);
    worker.start(Some(worker_addr));
    controller.release_seed();
    let mut command = controller.command(env!("CARGO_BIN_EXE_orch"));
    if watch {
        command.args(["run", "--watch"]);
    } else {
        command.args(["serve"]);
    }
    command.args(["--listen", &controller_addr.to_string()]);
    *controller.owner.borrow_mut() = Some(controller.spawn(command, "shutdown-owner"));
    controller.await_owner_socket();
    // The daemon socket and dispatch can start before listener publication.
    // Ignore an absent/stale record and retain the address from this owner.
    let owner_pid = controller.owner.borrow().as_ref().unwrap().child.id();
    let mut controller_addr = None;
    let listener_deadline = Instant::now() + WAIT;
    wait("current owner publishes listener", &[&controller], || {
        if controller.joined() {
            controller_addr = controller.listener_address(owner_pid, listener_deadline);
            return controller_addr.is_some();
        }
        let status = read_json(controller.path(".orchestry/remotes/_listener.json"));
        controller_addr = status["listen_addr"]
            .as_str()
            .and_then(|addr| addr.parse::<SocketAddr>().ok())
            .filter(|addr| addr.port() != 0 && status["pid"] == owner_pid);
        controller_addr.is_some()
    });
    let controller_addr = controller_addr.expect("current owner's bound address");
    let peers = [&controller, &worker];
    controller.online("w1", &peers);
    let task = controller.task(
        "survive the owner's exit",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait("running remote shell", &peers, || {
        worker.path("started").exists()
    });
    let pid = text(worker.path("started")).trim().parse::<i32>().unwrap();
    // The worker's own `running` signal is what starts the run record, and
    // it arrives on the worker's tick: without it this is a `queued` run and
    // the shutdown under test is not the one being described.
    wait("the worker reported the run running", &peers, || {
        controller.runs(&task)[0]["status"] == "running"
    });
    let live_runs = controller.runs(&task);
    let run = live_runs[0]["id"].as_str().expect("running remote run ID");
    let expected = controller.detach_identity(&task, run);

    sigterm_owner(&controller);
    assert!(
        kill(Pid::from_raw(pid), None).is_ok(),
        "the worker's shell must keep running after the controller exits"
    );
    assert_eq!(
        worker.tasks()[0]["status"],
        "in_progress",
        "no cancel may reach the worker on a graceful exit"
    );
    if let Some(expected) = expected.as_ref() {
        controller.assert_stopped_detach(expected);
    } else {
        assert_eq!(
            task_by_id(controller.legacy_tasks(), &task)["status"],
            "in_progress"
        );
        let detached = read_json(controller.path(".orchestry/state.json"));
        let entry = &detached["running"][&task];
        assert_eq!(entry["remote"]["phase"], "unknown", "{detached}");
        assert_eq!(controller.legacy_runs(&task)[0]["status"], "running");
    }
    drop(TcpListener::bind(controller_addr).expect("controller listener released"));

    if !watch {
        // And the restart picks the execution back up, with no resubmit.
        controller.start(Some("127.0.0.1:0".parse().unwrap()));
        controller.online("w1", &peers);
        release(&worker);
        let value = controller.wait_task(&task, "done", "detached task done after restart", &peers);
        assert_eq!(value["attempts"], 1);
        assert_eq!(controller.runs(&task).len(), 1);
        assert_eq!(worker.tasks().len(), 1);
        assert_eq!(text(worker.path("effect")), "effect\n");
    }
    // Teardown can include the worker's agent kill grace.
    sigterm_owner_within(&worker, WAIT);
}

#[test]
fn s23_sigterm_while_offline_keeps_the_remote_run_and_the_restart_resumes_it() {
    offline_shutdown_keeps_the_remote_run(ShutdownMode::Serve);
}

#[test]
fn s23b_sigterm_run_watch_while_offline_keeps_the_remote_run() {
    offline_shutdown_keeps_the_remote_run(ShutdownMode::Watch);
}

// s23c (SIGTERM of a TUI that owned the engine while offline) is gone with
// the TUI-as-owner model: the dashboard is a client of the daemon since
// S2a-cli. Its client-side half is s22c.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ShutdownMode {
    Serve,
    Watch,
}

/// An unacknowledged shutdown cancel must stay retrievable after the owner
/// exits, through `orch logs`, whichever surface owned the engine.
/// A shutdown while the link is down is still a detach, not a cancellation:
/// the worker is unreachable, so nobody can even ask it to stop, and the
/// execution it is running is still wanted. Nothing is cancelled here, and
/// the restart reconnects and collects the outcome.
fn offline_shutdown_keeps_the_remote_run(mode: ShutdownMode) {
    let worker = Peer::new("shutdown-worker");
    let controller = Peer::new("shutdown-controller");
    let agent = worker.add_agent("executor", &shutdown_gated_body(&worker), "shared");
    let worker_addr = probe_reusable_peer_port();
    controller.ok(&["remote", "add", "w1", &worker_addr.to_string()]);
    worker.start(Some(worker_addr));
    match mode {
        ShutdownMode::Serve => {
            controller.start(None);
        }
        ShutdownMode::Watch => {
            controller.release_seed();
            let mut command = controller.command(env!("CARGO_BIN_EXE_orch"));
            command.args(["run", "--watch"]);
            *controller.owner.borrow_mut() = Some(controller.spawn(command, "watch-owner"));
            controller.await_owner_socket();
        }
    };
    let peers = [&controller, &worker];
    controller.online("w1", &peers);
    let task = controller.task(
        "exit while disconnected",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait("running remote shell", &peers, || {
        worker.path("started").exists()
    });
    let pid = text(worker.path("started")).trim().parse::<i32>().unwrap();
    wait("the worker reported the run running", &peers, || {
        controller.runs(&task)[0]["status"] == "running"
    });
    let exec_key = controller.runs(&task)[0]["id"].as_str().unwrap().to_owned();
    let expected = controller.detach_identity(&task, &exec_key);
    fs::write(controller.path("peer-block"), "blocked").unwrap();
    wait("worker link offline", &peers, || {
        controller.status("w1")["online"] == false
    });
    sigterm_owner(&controller);
    if let Some(expected) = expected.as_ref() {
        controller.assert_stopped_detach(expected);
    } else {
        assert_eq!(
            task_by_id(controller.legacy_tasks(), &task)["status"],
            "in_progress"
        );
    }
    assert!(
        kill(Pid::from_raw(pid), None).is_ok(),
        "the worker keeps executing while its controller is away"
    );
    if expected.is_none() {
        let detached = read_json(controller.path(".orchestry/state.json"));
        assert_eq!(detached["running"][&task]["remote"]["phase"], "unknown");
        let run = &controller.legacy_runs(&task)[0];
        assert_eq!(run["status"], "running", "{run}");
        assert_eq!(run["error"], Value::Null, "nothing was cancelled: {run}");
    }
    assert!(
        !controller
            .ok(&["logs", &exec_key])
            .contains("outcome unknown"),
        "a detached run has no cancellation to disclose"
    );

    // Reconnect: the rehydrated execution finishes where it left off.
    fs::remove_file(controller.path("peer-block")).unwrap();
    controller.start(None);
    controller.online("w1", &peers);
    remains(
        "the live mirror survives the first sync",
        Duration::from_millis(400),
        || worker.tasks()[0]["status"] == "in_progress",
    );
    release(&worker);
    let value = controller.wait_task(
        &task,
        "done",
        "offline detached task done after restart",
        &peers,
    );
    assert_eq!(value["attempts"], 1);
    assert_eq!(controller.runs(&task).len(), 1);
    assert_eq!(text(worker.path("effect")), "effect\n");
}

#[test]
fn s17_worker_restart_loses_collector_without_repeating_surviving_shell_effect() {
    worker_restart_does_not_repeat(false, "complete");
}

#[test]
fn s17b_worker_restart_after_child_exit_does_not_repeat_effect() {
    worker_restart_does_not_repeat(true, "complete");
}

#[test]
fn s17c_worker_restart_without_running_entry_cancels_partial_reservation() {
    worker_restart_does_not_repeat(false, "missing-entry");
}

#[test]
fn s17d_worker_restart_with_preparing_run_and_no_saved_pid_releases_reservation() {
    worker_restart_does_not_repeat(false, "preparing");
}

#[test]
fn s17e_worker_restart_ignores_unrelated_recycled_saved_pid() {
    worker_restart_does_not_repeat(false, "recycled-pid");
}

fn worker_restart_does_not_repeat(exit_before_restart: bool, persistence: &str) {
    let worker = Peer::new("worker");
    // Trial 36 proved the joined replacements in
    // orchestrator::lifecycle_v2::coordinator::recovery::tests::mirror:
    // worker_mirror_without_lease_closes_once_without_pid_lookup,
    // worker_mirror_preparing_restart_releases_without_launch,
    // worker_mirror_reused_pid_does_not_signal_or_reserve, and
    // dead_worker_mirror_reports_collector_loss_at_startup.
    let joined = worker.joined();
    if joined && persistence != "complete" {
        return;
    }
    let controller = Peer::new("controller");
    for peer in [&worker, &controller] {
        fs::copy(env!("CARGO_BIN_EXE_orch"), peer.home.join("orch-copy")).unwrap();
    }
    // s17 and s17b on a joined worker follow R41, not the 1.0 quarantine.
    // A joined survivor keeps its lease for `LEASE_MS`, past the end of a
    // timed decoy, so that one lives for as long as the test holds it.
    let mut unrelated = if joined {
        worker.spawn_decoy()
    } else {
        let mut command = worker.command("/bin/sleep");
        command.arg("60");
        worker.spawn(command, "unrelated")
    };
    // No stdout after the owner dies: a broken pipe must not prevent the
    // original shell's side effect and hide the lost-collector regression.
    let body = format!(
        "echo $$ > {}\nwhile [ ! -f {} ]; do sleep 0.04; done\necho \"$ORCH_TASK_ID\" >> {}",
        quote(&worker.path("started")),
        quote(&worker.path("release")),
        quote(&worker.path("effect")),
    );
    let agent = worker.add_agent("executor", &body, "shared");
    let addr = probe_reusable_peer_port();
    connect(&controller, &worker, "w1", addr);
    let task = controller.task("uncertain worker exit", Some(&remote_id(&agent, "w1")), &[]);
    let peers = [&controller, &worker];
    let mut pid = None;
    wait("durable running shell with valid PID", &peers, || {
        // Redirection creates the file before echo finishes the PID record.
        pid = text(worker.path("started"))
            .strip_suffix('\n')
            .and_then(|value| value.trim().parse::<i32>().ok())
            .filter(|pid| *pid > 0);
        pid.is_some()
            && worker.state()["running"]
                .as_object()
                .is_some_and(|entries| entries.len() == 1)
    });
    let pid = pid.expect("readiness validated a positive shell PID");
    let mirror = worker.tasks()[0]["id"].as_str().unwrap().to_owned();
    let original = joined.then(|| {
        wait("the worker reported the run running", &peers, || {
            controller.runs(&task)[0]["status"] == "running"
        });
        worker.runs(&mirror)[0]["id"].clone()
    });
    worker.crash_owner_only();
    assert!(
        kill(Pid::from_raw(pid), None).is_ok(),
        "shell did not survive owner kill"
    );
    if exit_before_restart {
        release(&worker);
        wait("original shell exits before restart", &peers, || {
            let probe = kill(Pid::from_raw(pid), None);
            if joined {
                proves_end(probe)
            } else {
                probe.is_err()
            }
        });
    }
    if let Some(run) = original {
        return LostCollector {
            worker: &worker,
            controller: &controller,
            agent: &agent,
            task: &task,
            mirror: &mirror,
            run,
            pid,
            addr,
        }
        .settles_once(exit_before_restart, unrelated);
    }
    {
        let state_path = worker.path(".orchestry/state.json");
        let mut state = read_json(&state_path);
        if matches!(persistence, "missing-entry" | "preparing") {
            state["running"].as_object_mut().unwrap().clear();
            // Retain a claim to exercise cleanup of a partially persisted dispatch.
            state["claimed"] = json!([mirror]);
        } else if persistence == "recycled-pid" {
            state["running"][&mirror]["pid"] = json!(unrelated.child.id());
        }
        fs::write(&state_path, serde_json::to_vec(&state).unwrap()).unwrap();
        let run = worker.legacy_runs(&mirror)[0].clone();
        let run_path = worker.path(&format!(
            ".orchestry/runs/{}.json",
            run["id"].as_str().unwrap()
        ));
        if persistence == "preparing" {
            let mut run = run;
            run["status"] = json!("preparing");
            run.as_object_mut().unwrap().remove("pid");
            fs::write(&run_path, serde_json::to_vec(&run).unwrap()).unwrap();
        } else if persistence == "recycled-pid" {
            let mut run = run;
            run["pid"] = json!(unrelated.child.id());
            fs::write(&run_path, serde_json::to_vec(&run).unwrap()).unwrap();
        }
    }
    worker.start(Some(addr));
    controller.online("w1", &peers);
    let saved_pid = if persistence == "preparing" {
        None
    } else if persistence == "recycled-pid" {
        Some(unrelated.child.id())
    } else {
        Some(pid as u32)
    };
    let mirror_value = worker.task_value(&mirror);
    assert_eq!(mirror_value["status"], "cancelled", "{mirror_value}");
    let diagnostic = mirror_value["feedback"]
        .as_str()
        .expect("durable task diagnostic");
    assert!(diagnostic.contains("Worker execution collector lost; outcome unknown"));
    assert!(diagnostic.contains("not signalled, may still be running"));
    if let Some(saved_pid) = saved_pid {
        assert!(diagnostic.contains(&format!("PID {saved_pid}")));
    } else {
        assert!(diagnostic.contains("before its PID was persisted"));
    }
    let value = controller.wait_task(&task, "cancelled", "lost collector task cancelled", &peers);
    assert_eq!(value["attempts"], 1);
    assert_eq!(controller.runs(&task).len(), 1);
    assert!(
        controller.runs(&task)[0]["error"]
            .as_str()
            .unwrap()
            .contains("outcome unknown")
    );
    assert_eq!(worker.tasks().len(), 1);
    assert!(
        unrelated.running(),
        "recovery signalled an unrelated saved PID"
    );
    assert_eq!(worker.runs(&mirror)[0]["status"], "cancelled");
    assert_eq!(worker.runs(&mirror)[0]["error"], diagnostic);
    let reservation_expected = saved_pid.is_some() && !exit_before_restart;
    let state = worker.state();
    assert!(state["claimed"].as_array().unwrap().is_empty());
    assert_eq!(
        state["running"].get(&mirror).is_some(),
        reservation_expected
    );
    if !exit_before_restart {
        assert!(
            kill(Pid::from_raw(pid), None).is_ok(),
            "unverified shell was signalled"
        );
    }
    {
        let owner = worker.owner.borrow();
        let owner = owner.as_ref().unwrap();
        // The daemon does not echo recovery diagnostics on its own stdout or
        // stderr any more; the same diagnostic is asserted durable on the
        // run's `error` and the task's `feedback` above and below.
        let _ = (&owner.stdout, &owner.stderr);
    }
    // Restart while the uncertain PID is still alive: preserve cancellation
    // and the workspace reservation, without a new attempt or signal.
    worker.crash_owner_only();
    worker.start(Some(addr));
    controller.online("w1", &peers);
    assert_eq!(worker.task_value(&mirror)["feedback"], diagnostic);
    assert_eq!(worker.task_value(&mirror)["status"], "cancelled");
    assert_eq!(
        worker.state()["running"].get(&mirror).is_some(),
        reservation_expected
    );
    assert!(unrelated.running());
    // Graceful shutdown of a recovered owner also has no authority to kill
    // the quarantined PID. Its persisted run rebuilds the reservation.
    worker.stop(Signal::SIGTERM);
    assert!(unrelated.running());
    if !exit_before_restart {
        assert!(kill(Pid::from_raw(pid), None).is_ok());
    }
    worker.start(Some(addr));
    controller.online("w1", &peers);
    assert_eq!(
        worker.state()["running"].get(&mirror).is_some(),
        reservation_expected
    );
    let next = controller.task("worker reusable", Some(&remote_id(&agent, "w1")), &[]);
    if reservation_expected {
        remains(
            "live saved PID retains workspace reservation",
            Duration::from_millis(400),
            || {
                worker
                    .tasks()
                    .iter()
                    .all(|task| task["id"] == mirror || task["status"] != "in_progress")
                    && controller.task_value(&next)["status"] != "done"
            },
        );
    }
    // Only the fixture signals its decoy; production recovery must not.
    unrelated.terminate(Signal::SIGKILL);
    release(&worker);
    controller.wait_task(
        &next,
        "done",
        "replacement task done after reservation release",
        &peers,
    );
    wait("original shell finishes its single effect", &peers, || {
        text(worker.path("effect"))
            .lines()
            .filter(|line| *line == mirror)
            .count()
            == 1
    });
    wait(
        "quarantined reservation released after PID exit",
        &peers,
        || worker.state()["running"].as_object().unwrap().is_empty(),
    );
    // A further restart cannot resurrect an already released reservation.
    worker.crash_owner_only();
    worker.start(Some(addr));
    controller.online("w1", &peers);
    assert!(worker.state()["running"].as_object().unwrap().is_empty());
    assert_eq!(controller.task_value(&task)["status"], "cancelled");
    assert_eq!(controller.task_value(&task)["attempts"], 1);
    assert_eq!(controller.runs(&task).len(), 1);
    assert_eq!(worker.task_value(&mirror)["feedback"], diagnostic);
    assert_eq!(text(worker.path("effect")).lines().count(), 2);
}

/// The signed feedback and run error of a mirror whose collector is gone and
/// whose child has ended. With the end proven, it names no PID (E906 item 2).
const COLLECTOR_LOST: &str = "Worker execution collector lost; outcome unknown";

/// A survivor keeps its lease until the lease term has passed and its process
/// is gone (R41). The expiry timer then closes it within a 10 s pass; `WAIT`
/// covers that pass and the controller hearing of it.
const SURVIVOR_SETTLES_WITHIN: Duration =
    Duration::from_millis(orch_core::store::leases::LEASE_MS as u64).saturating_add(WAIT);

/// One joined worker execution whose daemon was killed under it.
struct LostCollector<'a> {
    worker: &'a Peer,
    controller: &'a Peer,
    agent: &'a str,
    task: &'a str,
    mirror: &'a str,
    run: Value,
    pid: i32,
    addr: SocketAddr,
}

impl LostCollector<'_> {
    fn restart(&self) {
        self.worker.start(Some(self.addr));
        self.controller
            .online("w1", &[self.controller, self.worker]);
    }

    /// Queue a task that depends on the lost one. Nothing may ever release it,
    /// since the lost task never finishes `done`.
    fn dependent(&self) -> String {
        self.controller.task(
            "dependent of the lost task",
            Some(&remote_id(self.agent, "w1")),
            &["--depends-on", self.task],
        )
    }

    /// R41: a live child keeps its run, task and lease through a restart.
    fn assert_held(&self) {
        let mirror = self.worker.task_value(self.mirror);
        assert_eq!(mirror["status"], "in_progress", "{mirror}");
        assert_eq!(mirror["attempts"], 1);
        assert_eq!(self.worker.tasks().len(), 1, "a second submission");
        let runs = self.worker.runs(self.mirror);
        assert_eq!(runs.len(), 1, "a second execution");
        assert_eq!(runs[0]["id"], self.run);
        assert_eq!(runs[0]["status"], "running");
        let state = self.worker.state();
        assert!(state["claimed"].as_array().unwrap().is_empty(), "{state}");
        assert!(state["running"].get(self.mirror).is_some(), "{state}");
        assert!(
            kill(Pid::from_raw(self.pid), None).is_ok(),
            "the surviving shell was signalled"
        );
        let value = self.controller.task_value(self.task);
        assert_eq!(value["status"], "in_progress", "{value}");
        assert_eq!(value["attempts"], 1);
        let runs = self.controller.runs(self.task);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["status"], "running");
        assert_eq!(text(self.worker.path("effect")), "");
    }

    /// The closure: one cancelled run on each side, no lease, an idle agent.
    fn assert_closed(&self) {
        let mirror = self.worker.task_value(self.mirror);
        assert_eq!(mirror["status"], "cancelled", "{mirror}");
        assert_eq!(mirror["attempts"], 1);
        let runs = self.worker.runs(self.mirror);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["id"], self.run);
        assert_eq!(runs[0]["status"], "cancelled");
        let state = self.worker.state();
        // A queued replacement may already be claimed; the lost mirror may not.
        let claimed = state["claimed"].as_array().unwrap();
        assert!(!claimed.iter().any(|id| id == self.mirror), "{state}");
        assert!(state["running"].get(self.mirror).is_none(), "{state}");
    }

    fn assert_controller_cancelled(&self) {
        let value = self.controller.wait_task(
            self.task,
            "cancelled",
            "lost collector task cancelled",
            &[self.controller, self.worker],
        );
        assert_eq!(value["attempts"], 1);
        let runs = self.controller.runs(self.task);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["status"], "cancelled");
    }

    fn agent_is_idle(&self) -> bool {
        self.worker
            .served_list(&["agent", "list"], "agent list")
            .iter()
            .any(|agent| agent["id"] == self.agent && agent["status"] == "idle")
    }

    fn effects_of_mirror(&self) -> usize {
        text(self.worker.path("effect"))
            .lines()
            .filter(|line| *line == self.mirror)
            .count()
    }

    /// s17 (`exit_before_restart` false) and s17b (true). The text assertions
    /// come last, so that every custody fact is judged before them.
    fn settles_once(self, exit_before_restart: bool, mut decoy: Process) {
        let peers = [self.controller, self.worker];
        self.restart();
        let dependent;
        let next;
        if exit_before_restart {
            // Startup recovery closes a dead child before the owner is ready.
            self.assert_closed();
            assert!(self.agent_is_idle(), "the closure left the agent held");
            dependent = self.dependent();
            next = self
                .controller
                .task("worker reusable", Some(&remote_id(self.agent, "w1")), &[]);
        } else {
            self.assert_held();
            self.worker.crash_owner_only();
            self.restart();
            self.assert_held();
            dependent = self.dependent();
            next = self
                .controller
                .task("worker reusable", Some(&remote_id(self.agent, "w1")), &[]);
            let started = text(self.worker.path("started"));
            remains(
                "the live survivor keeps its lease, so no start follows it",
                Duration::from_millis(400),
                || {
                    text(self.worker.path("started")) == started
                        && self.worker.tasks().iter().all(|task| {
                            task["id"] == self.mirror || task["status"] != "in_progress"
                        })
                        && self.controller.task_value(&next)["status"] != "done"
                        && self.controller.task_value(&dependent)["status"] == "todo"
                },
            );
            assert!(decoy.running(), "recovery signalled an unrelated process");
            let daemon = self.worker.foreground_pid().expect("worker daemon");
            release(self.worker);
            wait("surviving shell exits", &peers, || {
                proves_end(kill(Pid::from_raw(self.pid), None))
            });
            // The same daemon judges the exit: no restart stands in for it.
            wait_for(
                "the running daemon settles the exited survivor",
                SURVIVOR_SETTLES_WITHIN,
                &peers,
                || self.worker.task_value(self.mirror)["status"] != "in_progress",
            );
            assert_eq!(self.worker.foreground_pid(), Some(daemon));
            self.assert_closed();
        }
        self.assert_controller_cancelled();
        self.controller.wait_task(
            &next,
            "done",
            "replacement task done after the survivor's closure",
            &peers,
        );
        wait("the worker agent is idle again", &peers, || {
            self.agent_is_idle()
        });
        assert!(decoy.running(), "recovery signalled an unrelated process");
        assert_eq!(self.effects_of_mirror(), 1);
        let feedback = self.worker.task_value(self.mirror)["feedback"].clone();

        // A further restart brings back no reservation, attempt or effect.
        self.worker.crash_owner_only();
        self.restart();
        self.assert_closed();
        self.assert_controller_cancelled();
        assert!(
            self.worker.state()["running"]
                .as_object()
                .unwrap()
                .is_empty()
        );
        assert_eq!(self.worker.task_value(self.mirror)["feedback"], feedback);
        assert_eq!(self.controller.task_value(&dependent)["status"], "todo");
        assert_eq!(self.effects_of_mirror(), 1);
        assert_eq!(text(self.worker.path("effect")).lines().count(), 2);
        assert!(decoy.running(), "recovery signalled an unrelated process");

        assert_eq!(feedback, COLLECTOR_LOST, "worker feedback");
        assert_eq!(
            self.worker.runs(self.mirror)[0]["error"],
            COLLECTOR_LOST,
            "worker run error"
        );
        assert_eq!(
            self.controller.runs(self.task)[0]["error"],
            COLLECTOR_LOST,
            "controller run error"
        );
    }
}

/// The control for [`Process::spawn_held`]. It starts no `orch`.
#[test]
fn a_held_decoy_lives_until_a_panic_drops_its_holder() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let echoed = scratch.path().join("stdout");
    let mut pid = 0;
    let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
        let mut command = Command::new(HELD_DECOY);
        command.env_clear().current_dir(scratch.path());
        let mut decoy = Process::spawn_held(command, echoed.clone(), scratch.path().join("stderr"));
        pid = i32::try_from(decoy.child.id()).expect("decoy PID");
        // The echo shows it is reading this pipe, not just not yet reaped.
        decoy
            .child
            .stdin
            .as_mut()
            .expect("held pipe")
            .write_all(b"held\n")
            .expect("write to the decoy");
        wait("the decoy echoes", &[], || text(&echoed) == "held\n");
        assert!(decoy.running(), "the decoy ended while held");
        panic::resume_unwind(Box::new("invented failure"));
    }));
    let payload = unwound.expect_err("the invented failure unwinds");
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"invented failure"));
    assert!(
        proves_end(kill(Pid::from_raw(pid), None)),
        "the decoy outlived its holder"
    );
}

/// The control for [`proves_end`]. It starts no process.
#[test]
fn only_esrch_proves_that_a_process_has_ended() {
    assert!(proves_end(Err(nix::errno::Errno::ESRCH)));
    assert!(!proves_end(Ok(())));
    let refused = panic::catch_unwind(|| proves_end(Err(nix::errno::Errno::EPERM)));
    assert!(refused.is_err(), "EPERM passed for an end");
}

#[test]
fn s18_known_worker_application_failure_still_retries_on_controller() {
    let worker = Peer::new("worker");
    let controller = Peer::new("controller");
    for peer in [&worker, &controller] {
        // The joined owner reads scheduling settings from storage.
        if peer.path(".orch-project").is_file() {
            peer.ok(&[
                "config",
                "set",
                "scheduling.poll_interval_ms",
                &TICK_MS.to_string(),
            ]);
            peer.ok(&["config", "set", "scheduling.retry_base_delay_ms", "100"]);
        }
    }
    let agent = worker.add_agent("executor", "echo known-failure >&2\nexit 7", "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let task = controller.task("known failure", Some(&remote_id(&agent, "w1")), &[]);
    let value = controller.wait_task(
        &task,
        "failed",
        "application failure task failed",
        &[&controller, &worker],
    );
    assert_eq!(value["attempts"], 3);
    assert_eq!(controller.runs(&task).len(), 3);
    assert_eq!(worker.tasks().len(), 3);
    assert!(
        controller
            .runs(&task)
            .iter()
            .all(|run| run["status"] == "failed")
    );
}

#[test]
fn s08a_worker_review_failure_cannot_autoapprove_or_release_a_dependent() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    // Execute a real failing review child, without requiring npm or any
    // external package installation on the test host.
    let npm = worker.bin.join("npm");
    fs::write(
        &npm,
        "#!/bin/sh\necho worker-review-failure-marker\nexit 1\n",
    )
    .unwrap();
    fs::set_permissions(&npm, fs::Permissions::from_mode(0o700)).unwrap();
    let agent = worker.add_agent("executor", "echo successful execution", "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let task = controller.task(
        "failing worker review",
        Some(&remote_id(&agent, "w1")),
        &["--review-criteria", "test_pass"],
    );
    let dependent = controller.task(
        "must remain blocked",
        Some(&remote_id(&agent, "w1")),
        &["--depends-on", &task],
    );
    let value = controller.wait_task(
        &task,
        "review",
        "worker review failure reaches review",
        &[&controller, &worker],
    );
    assert!(
        value["proof"]["agent_summary"]
            .as_str()
            .unwrap()
            .contains("REMOTE REVIEW FAILED on w1")
    );
    assert_eq!(value["review_results"][0]["passed"], false);
    assert!(
        value["review_results"][0]["output"]
            .as_str()
            .unwrap()
            .contains("worker-review-failure-marker")
    );
    remains(
        "review failure blocks dependent",
        Duration::from_millis(500),
        || {
            controller.task_value(&task)["status"] == "review"
                && controller.task_value(&dependent)["status"] == "todo"
                && controller.runs(&dependent).is_empty()
        },
    );
    let mirror = worker
        .tasks()
        .into_iter()
        .find(|task| task["review_criteria"][0] == "test_pass")
        .unwrap_or_else(|| panic!("{}", mirror_observation(&Value::Null)));
    assert!(
        mirror["status"] == "review",
        "{}",
        mirror_observation(&mirror)
    );
    assert!(
        mirror["review_results"][0]["passed"].as_bool() == Some(false),
        "{}",
        mirror_observation(&mirror)
    );
}

fn mirror_observation(mirror: &Value) -> String {
    // The hosted formatter keeps source vocabulary from the panic's first line.
    // Use only fixed choices, with no raw mirror values in the panic.
    let status = match mirror["status"].as_str() {
        Some("todo") => "todo",
        Some("in_progress") => "in progress",
        Some("retrying") => "retrying",
        Some("review") => "review",
        Some("done") => "done",
        Some("failed") => "failed",
        Some("cancelled") => "cancelled",
        _ => "unknown",
    };
    let summary = match mirror["proof"]["agent_summary"].as_str() {
        Some(summary) if summary.starts_with("MERGE CONFLICT") => "MERGE CONFLICT",
        Some(summary) if summary.starts_with("MERGE ERROR") => "MERGE ERROR",
        _ => "neither",
    };
    let acknowledged = mirror["labels"]
        .as_array()
        .is_some_and(|labels| labels.iter().any(|label| label == "remote-finished-ack"));
    let acknowledged = if acknowledged { "yes" } else { "no" };
    format!("mirror status {status}, summary {summary}, acknowledged {acknowledged}")
}

#[test]
fn s08b_real_worker_git_merge_conflict_requires_controller_review_and_blocks_dependent() {
    let worker = Peer::new("worker-one");
    *worker.owner_rust_log.borrow_mut() = Some("trial40_s08b=warn".into());
    let controller = Peer::new("controller");
    worker.config("worktree", 30_000);
    worker.git(&["config", "--local", "user.name", "Remote peers test"]);
    worker.git(&[
        "config",
        "--local",
        "user.email",
        "peer-test@example.invalid",
    ]);
    fs::write(worker.path("conflict.txt"), "base\n").unwrap();
    worker.git(&["add", "conflict.txt"]);
    worker.git(&["commit", "-m", "base conflict fixture"]);
    let body = format!(
        "printf 'worker-branch\\n' > conflict.txt\ngit add conflict.txt\ngit commit -m worker-branch\necho started > {}\nwhile [ ! -f {} ]; do echo working; sleep 0.1; done\necho worker branch committed",
        quote(&worker.path("started")),
        quote(&worker.path("release"))
    );
    let agent = worker.add_agent("executor", &body, "worktree");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let task = controller.task(
        "actual worker merge conflict",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    let dependent = controller.task(
        "blocked by integration",
        Some(&remote_id(&agent, "w1")),
        &["--depends-on", &task],
    );
    wait(
        "agent committed its divergent branch",
        &[&controller, &worker],
        || worker.path("started").exists(),
    );
    fs::write(worker.path("conflict.txt"), "worker-main\n").unwrap();
    worker.git(&["add", "conflict.txt"]);
    worker.git(&["commit", "-m", "diverge worker main"]);
    release(&worker);
    let value = controller.wait_task(
        &task,
        "review",
        "merge conflict task reaches review",
        &[&controller, &worker],
    );
    let summary = value["proof"]["agent_summary"].as_str().unwrap();
    assert!(summary.contains("REMOTE MERGE CONFLICT on w1"), "{value}");
    assert!(
        summary.contains("CONFLICT"),
        "expected real git conflict: {summary}"
    );
    assert_eq!(text(worker.path("conflict.txt")), "worker-main\n");
    assert!(
        !worker.path(".git/MERGE_HEAD").exists(),
        "worker merge was not aborted"
    );
    remains(
        "integration failure blocks dependent",
        Duration::from_millis(500),
        || {
            controller.task_value(&task)["status"] == "review"
                && controller.task_value(&dependent)["status"] == "todo"
                && controller.runs(&dependent).is_empty()
        },
    );
    let mirror = worker
        .tasks()
        .into_iter()
        .find(|t| t["status"] == "review")
        .unwrap_or_else(|| panic!("{}", mirror_observation(&Value::Null)));
    assert!(
        mirror["proof"]["agent_summary"]
            .as_str()
            .is_some_and(|summary| summary.contains("MERGE CONFLICT")),
        "{}, merge stage {}",
        mirror_observation(&mirror),
        s08b_merge_stage(&worker)
    );
}

fn s08b_merge_stage(worker: &Peer) -> &'static str {
    let owner = worker.owner.borrow();
    let Some(owner) = owner.as_ref() else {
        return "unknown";
    };
    let logs = format!("{}\n{}", text(&owner.stdout), text(&owner.stderr));
    ["preflight", "merge code", "not confirmed", "abort"]
        .into_iter()
        .find(|stage| logs.contains(&format!("s08b merge stage: {stage}")))
        .unwrap_or("unknown")
}

#[test]
fn s09_capability_labels_route_to_matching_worker_and_unsatisfied_tasks_wait() {
    let mut worker_one = Peer::new("worker-one");
    worker_one.os = "macos".into();
    let mut worker_two = Peer::new("worker-two");
    worker_two.os = "linux".into();
    let mut controller = Peer::new("controller");
    controller.os = "controller-test".into();
    worker_one.add_agent("mac-executor", "echo mac", "shared");
    let linux = worker_two.add_agent("linux-executor", "echo linux", "shared");
    let addr_one = probe_reusable_peer_port();
    let addr_two = probe_reusable_peer_port();
    controller.ok(&["remote", "add", "w1", &addr_one.to_string()]);
    controller.ok(&["remote", "add", "w2", &addr_two.to_string()]);
    worker_one.start(Some(addr_one));
    worker_two.start(Some(addr_two));
    controller.start(None);
    controller.online("w1", &[&controller, &worker_one, &worker_two]);
    controller.online("w2", &[&controller, &worker_one, &worker_two]);
    let impossible = controller.task(
        "no freebsd worker",
        None,
        &["--labels", "cap:freebsd", "--priority", "1"],
    );
    let task = controller.task("linux work", None, &["--labels", "cap:linux"]);
    let value = controller.wait_task(
        &task,
        "done",
        "capability matched task done",
        &[&controller, &worker_one, &worker_two],
    );
    assert_eq!(value["assignee"], remote_id(&linux, "w2"));
    assert_eq!(value["proof"]["remote"], "w2");
    assert_eq!(controller.task_value(&impossible)["status"], "todo");
    assert!(
        controller
            .ok(&["task", "show", &impossible])
            .contains("no online agent with cap freebsd")
    );
    assert!(worker_one.tasks().is_empty());
}

#[test]
fn s10_one_remote_agent_is_reserved_until_its_first_mirror_finishes() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let agent = worker.add_agent("executor", &gated_body(&worker), "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    // Dispatch OFF after discovery, so both valid explicit assignments exist
    // before the same next dispatch tick. (The CLI is a client of the daemon:
    // freezing the daemon process would freeze `task add` too.)
    controller.ok(&["daemon", "dispatch", "off"]);
    let first = controller.task("first reservation", Some(&remote_id(&agent, "w1")), &[]);
    let second = controller.task("second reservation", Some(&remote_id(&agent, "w1")), &[]);
    controller.ok(&["daemon", "dispatch", "on"]);
    wait("one mirror shell starts", &[&controller, &worker], || {
        worker.path("started").exists()
    });
    remains(
        "only one submit while the agent is reserved",
        Duration::from_millis(600),
        || {
            worker.tasks().len() == 1
                && controller.runs(&first).len() + controller.runs(&second).len() == 1
        },
    );
    release(&worker);
    controller.wait_task(
        &first,
        "done",
        "first reserved task done",
        &[&controller, &worker],
    );
    controller.wait_task(
        &second,
        "done",
        "second reserved task done",
        &[&controller, &worker],
    );
    assert_eq!(worker.tasks().len(), 2);
    assert_eq!(text(worker.path("effect")).lines().count(), 2);
}

#[test]
fn s11_registry_survives_restart_and_removal_closes_link_and_fails_inflight_without_retry() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let agent = worker.add_agent("executor", &gated_body(&worker), "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    controller.stop(Signal::SIGTERM);
    controller.start(None);
    controller.online("w1", &[&controller, &worker]);
    assert_eq!(controller.json(&["remote", "list"])[0]["alias"], "w1");
    let task = controller.task(
        "unknown outcome on removal",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait(
        "running task before removal",
        &[&controller, &worker],
        || worker.path("started").exists(),
    );
    let final_status = if controller.joined() {
        let peers = [&controller, &worker];
        let running = controller.runs(&task);
        assert_eq!(running.len(), 1);
        let run = running[0]["id"].as_str().expect("the controller run ID");
        for (args, reason) in [
            (
                &["remote", "remove", "w1"][..],
                "The end of these runs is not confirmed:",
            ),
            (
                &["remote", "remove", "w1", "--assume-stopped"][..],
                "These runs are still open:",
            ),
        ] {
            let output = controller.cli(args);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(
                output.status.code(),
                Some(ErrorCode::Conflict.exit_code()),
                "remote remove {args:?}: {stderr}"
            );
            assert!(
                stderr.contains(&format!("Remote w1 cannot be removed. {reason} {run}.")),
                "remote remove {args:?}: {stderr}"
            );
            assert_eq!(controller.json(&["remote", "list"])[0]["alias"], "w1");
            assert_eq!(controller.status("w1")["online"], true);
            let value = controller.task_value(&task);
            assert_eq!(value["status"], "in_progress");
            assert_eq!(value["attempts"], 1);
            let runs = controller.runs(&task);
            assert_eq!(runs.len(), 1);
            assert_eq!(runs[0]["id"], run);
            assert!(!worker.path("effect").exists());
        }
        release(&worker);
        let value = controller.wait_task(&task, "done", "remote task done once", &peers);
        assert_eq!(value["attempts"], 1);
        let runs = controller.runs(&task);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["id"], run);
        assert_eq!(worker.tasks().len(), 1);
        assert_eq!(text(worker.path("effect")), "effect\n");
        assert!(
            controller
                .ok(&["remote", "remove", "w1", "--assume-stopped"])
                .contains("orch could not check")
        );
        "done"
    } else {
        controller.ok(&["remote", "remove", "w1"]);
        controller.wait_task(
            &task,
            "failed",
            "removed link task failed",
            &[&controller, &worker],
        );
        "failed"
    };
    wait(
        "worker sees disconnected controller",
        &[&controller, &worker],
        || worker.controller_disconnected(),
    );
    assert!(
        controller
            .json(&["agent", "list"])
            .as_array()
            .unwrap()
            .is_empty()
    );
    let runs = controller.runs(&task);
    assert_eq!(runs.len(), 1);
    if !controller.joined() {
        assert!(
            runs[0]["error"]
                .as_str()
                .expect("the removed link's run error")
                .contains("outcome unknown")
        );
    }
    controller.stop(Signal::SIGTERM);
    controller.start(None);
    assert!(
        controller
            .json(&["remote", "list"])
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(controller.task_value(&task)["status"], final_status);
    assert_eq!(controller.runs(&task).len(), 1);
}

/// E897: the link to the worker is lost for good while its run is in flight.
/// The owner ends the run with `task cancel`, then removes the remote with
/// `--assume-stopped`. orch never learns what the worker did, so the only
/// attempt ends as outcome unknown and is never run again. This is the joined
/// form of `removed_peer_fails_unknown_outcome_without_retry`.
#[test]
fn s24_permanent_link_loss_owner_cancel_and_removal_end_one_attempt_as_outcome_unknown() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    assert!(
        controller.joined(),
        "the joined daemon's removal is under test"
    );
    let agent = worker.add_agent("executor", &gated_body(&worker), "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let peers = [&controller, &worker];
    let task = controller.task(
        "lose the link for good",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait("worker shell started", &peers, || {
        worker.path("started").exists()
    });
    wait("the controller reports the run running", &peers, || {
        controller.runs(&task)[0]["status"] == "running"
    });
    let run = controller.runs(&task)[0]["id"]
        .as_str()
        .expect("the controller run ID")
        .to_owned();

    // Never lifted: the controller cannot reach the worker again.
    fs::write(controller.path("peer-block"), "block").unwrap();
    wait("the link is lost", &peers, || {
        controller.status("w1")["online"] == false
    });
    controller.stop(Signal::SIGTERM);
    controller.start(None);
    remains(
        "a restart during the outage keeps the one open attempt",
        Duration::from_secs(2),
        || {
            let value = controller.task_value(&task);
            let runs = controller.runs(&task);
            value["status"] == "in_progress"
                && value["attempts"] == 1
                && runs.len() == 1
                && runs[0]["id"] == run.as_str()
        },
    );

    // Asserted here, not through `ok()`, so that a failure names its step.
    let cancelled = controller.cli(&["task", "cancel", &task]);
    assert!(
        cancelled.status.success(),
        "the owner could not cancel the lost run: {}",
        String::from_utf8_lossy(&cancelled.stderr)
    );
    let removed = controller.cli(&["remote", "remove", "w1", "--assume-stopped"]);
    assert!(
        removed.status.success(),
        "the owner could not remove the lost remote: {}",
        String::from_utf8_lossy(&removed.stderr)
    );
    let said = String::from_utf8_lossy(&removed.stdout);
    assert!(said.contains("orch could not check"), "{said}");
    // The cut-off worker still finishes. The controller must not take that as
    // the outcome of the run its owner ended.
    release(&worker);
    wait("the cut-off worker finishes", &peers, || {
        text(worker.path("effect")) == "effect\n"
    });

    controller.stop(Signal::SIGTERM);
    controller.start(None);
    remains(
        "the ended attempt is never run again",
        Duration::from_secs(2),
        || {
            let value = controller.task_value(&task);
            value["status"] == "cancelled"
                && value["attempts"] == 1
                && controller.runs(&task).len() == 1
        },
    );
    let runs = controller.runs(&task);
    assert_eq!(runs[0]["id"], run.as_str());
    assert_eq!(runs[0]["status"], "cancelled");
    assert!(
        runs[0]["error"]
            .as_str()
            .is_some_and(|error| error.contains("outcome unknown")),
        "the ended run must say its outcome is unknown: {}",
        runs[0]
    );
    assert!(
        controller
            .json(&["remote", "list"])
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(worker.tasks().len(), 1);
    assert_eq!(text(worker.path("effect")), "effect\n");
}

#[test]
fn s12_listening_defaults_off_and_tui_has_no_listen_option() {
    let peer = Peer::new("default-off");
    // Occupying the default port makes an accidental default listener fail
    // deterministically, without connecting to an unrelated local service.
    let _default_port_guard = TcpListener::bind("127.0.0.1:7690").ok();
    peer.start(None);
    assert!(peer.json(&["remote", "status"])["listen"].is_null());
    remains(
        "default-off owner stays alive",
        Duration::from_millis(400),
        || peer.owner.borrow_mut().as_mut().unwrap().running(),
    );
    // Listening is a start option of the daemon; the dashboard (a client)
    // no longer has `--listen` / `--peer-name` at all.
    for args in [
        vec!["tui", "--listen", "127.0.0.1:0"],
        vec!["tui", "--peer-name", "observer"],
    ] {
        let output = peer.cli(&args);
        assert!(!output.status.success(), "tui accepted {args:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("unknown option"), "{error}");
    }
    assert!(peer.owner.borrow_mut().as_mut().unwrap().running());
    assert!(read_json(peer.path(".orchestry/remotes/_inbound.json")).is_null());
}

#[test]
fn s13_registry_metadata_change_preserves_inflight_execution_and_exactly_one_effect() {
    let worker = Peer::new("worker-one");
    let controller = Peer::new("controller");
    let agent = worker.add_agent("executor", &gated_body(&worker), "shared");
    connect(&controller, &worker, "w1", probe_reusable_peer_port());
    let task = controller.task(
        "preserve stream across registry update",
        Some(&remote_id(&agent, "w1")),
        &[],
    );
    wait(
        "worker starts before registry update",
        &[&controller, &worker],
        || worker.path("started").exists(),
    );
    // A registry edit is not removal. Older link management dropped the
    // execution hub for any changed config, then synced an empty active set
    // and cancelled a live mirror. Change only metadata to isolate that path.
    let mut registry = controller.json(&["remote", "list"]);
    registry[0]["added_at"] = json!("2000-01-01T00:00:00.000Z");
    let staged = controller.path(".orchestry/remotes-fixture.tmp");
    fs::write(&staged, serde_json::to_vec_pretty(&registry).unwrap()).unwrap();
    fs::rename(staged, controller.path(".orchestry/remotes.yml")).unwrap();
    remains(
        "registry reread preserves controller stream and worker mirror",
        Duration::from_secs(1),
        || {
            let value = controller.task_value(&task);
            value["status"] == "in_progress"
                && value["attempts"] == 1
                && controller.runs(&task).len() == 1
                && worker.tasks().len() == 1
                && worker.tasks()[0]["status"] == "in_progress"
        },
    );
    release(&worker);
    let value = controller.wait_task(
        &task,
        "done",
        "task done after registry update",
        &[&controller, &worker],
    );
    assert_eq!(value["attempts"], 1);
    assert_eq!(controller.runs(&task).len(), 1);
    assert_eq!(worker.tasks().len(), 1);
    assert_eq!(text(worker.path("effect")), "effect\n");
}

#[test]
fn s14_two_remotes_route_each_os_and_offline_capability_does_not_block_other_worker() {
    let mut mac = Peer::new("mac-worker");
    mac.os = "macos".into();
    let mut linux = Peer::new("linux-worker");
    linux.os = "linux".into();
    let mut controller = Peer::new("controller");
    controller.os = "controller-test".into();
    let mac_agent = mac.add_agent("mac", "echo mac", "shared");
    let linux_agent = linux.add_agent("linux", "echo linux", "shared");
    let mac_addr = probe_reusable_peer_port();
    let linux_addr = probe_reusable_peer_port();
    controller.ok(&["remote", "add", "mac", &mac_addr.to_string()]);
    controller.ok(&["remote", "add", "linux", &linux_addr.to_string()]);
    mac.start(Some(mac_addr));
    linux.start(Some(linux_addr));
    controller.start(None);
    let peers = [&controller, &mac, &linux];
    controller.online("mac", &peers);
    controller.online("linux", &peers);
    for (cap, agent) in [
        ("macos", remote_id(&mac_agent, "mac")),
        ("linux", remote_id(&linux_agent, "linux")),
    ] {
        let task = controller.task(
            "route while both online",
            None,
            &["--labels", &format!("cap:{cap}")],
        );
        let done = controller.wait_task(&task, "done", "initial routed task done", &peers);
        assert_eq!(done["assignee"], agent);
    }
    mac.stop(Signal::SIGKILL);
    wait("mac offline", &peers, || {
        controller.status("mac")["online"] == false
    });
    let waiting = controller.task(
        "mac waits",
        None,
        &["--labels", "cap:macos", "--priority", "1"],
    );
    let available = controller.task(
        "linux still dispatches",
        None,
        &["--labels", "cap:linux", "--priority", "2"],
    );
    let done = controller.wait_task(&available, "done", "available worker task done", &peers);
    assert_eq!(done["assignee"], remote_id(&linux_agent, "linux"));
    assert_eq!(done["proof"]["remote"], "linux");
    assert_eq!(controller.task_value(&waiting)["status"], "todo");
    assert!(controller.runs(&waiting).is_empty());
    assert!(
        controller
            .ok(&["task", "show", &waiting])
            .contains("no online agent with cap macos")
    );
    mac.start(Some(mac_addr));
    controller.online("mac", &peers);
    let done = controller.wait_task(&waiting, "done", "returning worker task done", &peers);
    assert_eq!(done["assignee"], remote_id(&mac_agent, "mac"));
    assert_eq!(done["proof"]["remote"], "mac");
    assert_eq!(mac.tasks().len(), 2);
    assert_eq!(linux.tasks().len(), 2);
}

#[test]
fn s15_offline_message_survives_controller_restart_and_delivers_after_worker_reconnect() {
    let worker = Peer::new("worker");
    let controller = Peer::new("controller");
    let agent = worker.add_agent("recipient", "echo unused", "shared");
    let addr = probe_reusable_peer_port();
    connect(&controller, &worker, "w1", addr);
    worker.stop(Signal::SIGKILL);
    wait(
        "worker offline before send",
        &[&controller, &worker],
        || controller.status("w1")["online"] == false,
    );
    let sent = controller.json(&[
        "msg",
        "send",
        &remote_id(&agent, "w1"),
        "offline-message",
        "--subject",
        "queued",
    ]);
    let id = sent[0]["id"].as_str().unwrap();
    assert_eq!(controller.message(id)["status"], "pending");
    assert!(worker.legacy_message(id).is_null());
    controller.stop(Signal::SIGTERM);
    controller.start(None);
    assert_eq!(controller.message(id)["status"], "pending");
    worker.start(Some(addr));
    controller.online("w1", &[&controller, &worker]);
    wait(
        "offline message acknowledged after reconnect",
        &[&controller, &worker],
        || {
            controller.message(id)["status"] == "delivered"
                && worker.message(id)["body"] == "offline-message"
        },
    );
    assert_eq!(worker.message(id)["to_agent_id"], agent);
    assert_eq!(worker.message(id)["from_agent_id"], "cli@controller");
    let messages = worker.json(&["msg", "inbox", &agent]);
    assert_eq!(
        messages
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["id"] == id)
            .count(),
        1
    );
}

#[test]
fn s16_removing_remote_with_pending_message_preserves_outbox_without_delivering_to_other_peer() {
    let removed = Peer::new("removed-worker");
    let survivor = Peer::new("surviving-worker");
    let controller = Peer::new("controller");
    let recipient = removed.add_agent("recipient", "echo unused", "shared");
    let other = survivor.add_agent("other", "echo unused", "shared");
    let removed_addr = probe_reusable_peer_port();
    let survivor_addr = probe_reusable_peer_port();
    controller.ok(&["remote", "add", "removed", &removed_addr.to_string()]);
    controller.ok(&["remote", "add", "survivor", &survivor_addr.to_string()]);
    removed.start(Some(removed_addr));
    survivor.start(Some(survivor_addr));
    controller.start(None);
    let peers = [&controller, &removed, &survivor];
    controller.online("removed", &peers);
    controller.online("survivor", &peers);
    removed.stop(Signal::SIGKILL);
    wait("removed worker offline", &peers, || {
        controller.status("removed")["online"] == false
    });
    let sent = controller.json(&[
        "msg",
        "send",
        &remote_id(&recipient, "removed"),
        "pending-removal",
    ]);
    let id = sent[0]["id"].as_str().unwrap();
    assert_eq!(controller.message(id)["status"], "pending");
    controller.ok(&["remote", "remove", "removed"]);
    controller.stop(Signal::SIGTERM);
    removed.start(Some(removed_addr));
    controller.start(None);
    controller.online("survivor", &peers);
    // An acknowledged message on the surviving link is a polling barrier.
    let barrier = controller.json(&["msg", "send", &remote_id(&other, "survivor"), "barrier"]);
    let barrier_id = barrier[0]["id"].as_str().unwrap();
    wait("surviving link still forwards messages", &peers, || {
        controller.message(barrier_id)["status"] == "delivered"
    });
    assert_eq!(
        controller
            .json(&["remote", "list"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(controller.message(id)["status"], "pending");
    assert_eq!(
        controller.message(id)["to_agent_id"],
        remote_id(&recipient, "removed")
    );
    assert!(removed.message(id).is_null());
    assert!(survivor.message(id).is_null());
    assert!(removed.controller_disconnected());
    assert!(!controller.path(".orchestry/remotes/removed.json").exists());
}

// Regression: S2 — cap incomplete handshakes and retain the listening socket
// after transient descriptor exhaustion. Found by the security gate 2026-10-15.
// Python is used only at the OS boundary for child rlimits and RSS sampling;
// the actual protocol, sockets, engine and files are real and isolated.
const S2_RESOURCE_PROBE: &str = r###"# Standard library only: Python supplies portable child rlimits without unsafe Rust.
import atexit, json, os, re, resource, shutil, signal, socket, subprocess, sys, tempfile, threading, time
from pathlib import Path

def phase(label):
    global current_phase
    current_phase = label
    print('phase='+label, flush=True)

sys.excepthook = lambda *_: None
phase('fixture-setup')
binary = str(Path(sys.argv[1]).resolve())
mode = sys.argv[2]
result = {'scenario': mode, 'attempts': 80, 'partial_bytes': 1024*1024-64,
          'rss_watchdog_kib': 384*1024, 'wall_deadline_seconds': 55, 'cpu_limit_seconds': 25}

def rss(pid):
    return int(subprocess.check_output(['ps', '-o', 'rss=', '-p', str(pid)], text=True, timeout=2).strip())

def fds(pid):
    proc = Path('/proc')/str(pid)/'fd'
    if proc.exists():
        return len(list(proc.iterdir()))
    lines = subprocess.check_output(['/usr/sbin/lsof', '-nP', '-p', str(pid)], text=True, stderr=subprocess.DEVNULL, timeout=3).splitlines()[1:]
    return len({row.split()[3] for row in lines if len(row.split()) > 3 and re.match(r'^\d', row.split()[3])})

def await_condition(label, check, seconds=8):
    deadline = time.monotonic()+seconds
    while not check():
        assert owner.poll() is None, 'owner exited: '+log_path.read_text()
        assert time.monotonic() < deadline, label+': '+log_path.read_text()
        # Poll a real process/IO boundary, never assume readiness after a sleep.
        stop.wait(.02)

class Controller:
    def __init__(self, port, identity='controller'):
        self.s = socket.create_connection(('127.0.0.1', port), timeout=4)
        sockets.append(self.s)
        self.s.settimeout(4)
        self.f = self.s.makefile('rb')
        files.append(self.f)
        self.send({'t':'hello','proto':1,'instance_id':identity,'name':identity,'os':'linux','agents':[]})
        assert self.next()['t'] == 'welcome', 'valid reconnect did not receive Welcome'
        self.until('agents')
        self.send({'t':'sync','active':[]})
        assert self.until('sync_state')['items'] == []
    def send(self, frame):
        self.s.sendall(json.dumps(frame).encode()+b'\n')
    def next(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError('unexpected controller EOF')
        return json.loads(line)
    def until(self, kind):
        for _ in range(30):
            frame = self.next()
            if frame['t'] == kind:
                return frame
            if frame['t'] == 'ping':
                self.send({'t':'pong'})
        raise AssertionError('missing '+kind)
    def ping(self):
        self.send({'t':'ping'})
        self.until('pong')
    def close(self):
        self.f.close()
        self.s.close()

with tempfile.TemporaryDirectory(prefix='orch-s2-regression-') as temporary:
    scratch = Path(temporary)
    root = scratch/'project'
    root.mkdir()
    home = scratch/'home'
    home.mkdir(mode=0o700)
    data_home = scratch/'data'
    data_home.mkdir(mode=0o700)
    env = {'PATH': '/usr/bin:/bin', 'ORCH_DATA_HOME': str(data_home)}
    # A short private socket directory (sun_path is 104 bytes on macOS).
    socket_dir = tempfile.mkdtemp(prefix='otd-', dir='/tmp')
    atexit.register(shutil.rmtree, socket_dir, True)
    env.update(HOME=str(home), XDG_CONFIG_HOME=str(home/'.config'),
        ORCHESTRY_GLOBAL_CONFIG_PATH=str(home/'global.yml'),
        ORCH_SOCKET=socket_dir+'/s', ORCH_TEST_SOCKET_ROOT=socket_dir,
        GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL='/dev/null',
        RUST_LOG='warn', NO_COLOR='1', TERM='dumb')
    phase('project-init')
    subprocess.run([binary,'init','--name','s2-regression','--adapter','shell'],
        cwd=root, env=env, check=True, capture_output=True, timeout=8)
    joined = (root/'.orch-project').is_file()
    print('owner='+('joined' if joined else 'legacy'), flush=True)
    # No agents/tasks are created: no adapter or AI CLI can run.
    # Joined storage holds more descriptors at rest than the legacy floor
    # admits at start, so a joined owner starts with the flood ceiling and
    # emfile pressure is applied to the live process below (see baseline).
    nofile = 128 if mode == 'flood' or joined else 24
    result['nofile'] = nofile
    def limits():
        resource.setrlimit(resource.RLIMIT_NOFILE, (nofile,nofile))
        resource.setrlimit(resource.RLIMIT_CPU, (25,25))
    log_path = root/'owner.log'
    stop = threading.Event()
    sockets, files, held = [], [], []
    with log_path.open('w') as log:
        phase('owner-start')
        # Inherit the runner process group so its timeout guard also kills this child.
        owner = subprocess.Popen([binary,'serve','--listen','127.0.0.1:0','--peer-name','s2-worker'],
            cwd=root, env=env, stdout=log, stderr=log, preexec_fn=limits)
        result['owner_pid'] = owner.pid
        def watchdog():
            deadline = time.monotonic()+55
            while not stop.wait(.1) and owner.poll() is None:
                try:
                    usage = rss(owner.pid)
                    if usage > 384*1024 or time.monotonic() > deadline:
                        result['watchdog_tripped'] = {'rss_kib':usage}
                        owner.kill()
                        return
                except (subprocess.SubprocessError, ValueError):
                    return
        monitor = threading.Thread(target=watchdog)
        monitor.start()
        status_file = root/'.orchestry/remotes/_listener.json'
        def served(deadline, *args):
            left = deadline-time.monotonic()
            assert left > 0, 'served listener deadline'
            reply = subprocess.run([binary, *args, '--json'], cwd=root, env=env,
                check=True, capture_output=True, timeout=left)
            return json.loads(reply.stdout)
        def verify_owner(deadline):
            status = served(deadline, 'daemon', 'status')
            assert status['pid'] == owner.pid and status['ownership'] == 'held'
            assert owner.poll() is None, 'listener owner exited'
        try:
            phase('listener-readiness')
            if joined:
                listener_deadline = time.monotonic()+8
                def current_listener():
                    verify_owner(listener_deadline)
                    listener = served(listener_deadline, 'remote', 'status')['listen']
                    assert owner.poll() is None, 'listener owner exited'
                    return listener
                await_condition('owner socket readiness', lambda: Path(env['ORCH_SOCKET']).is_socket(),
                    listener_deadline-time.monotonic())
                bound = None
                while bound is None:
                    bound = current_listener()
                    if bound is None:
                        stop.wait(min(.02, max(0, listener_deadline-time.monotonic())))
            else:
                await_condition('listener readiness', status_file.exists)
                bound = json.loads(status_file.read_text())['listen_addr']
            port = int(bound.rsplit(':',1)[1])
            phase('baseline')
            controller = Controller(port) if mode == 'flood' else None
            baseline = {'fds':fds(owner.pid),'rss_kib':rss(owner.pid)}
            result['baseline'] = baseline
            if joined and mode == 'emfile':
                # Squeeze the live owner to the same headroom above its real
                # baseline that the legacy start floor leaves (24 less the
                # legacy baseline). The EMFILE pressure, the retry/backoff
                # bounds and the drain and reconnect proofs are unchanged, and
                # the owner is never restarted.
                nofile = baseline['fds']+14
                resource.prlimit(owner.pid, resource.RLIMIT_NOFILE, (nofile,nofile))
                result['nofile'] = nofile
            peak_rss = baseline['rss_kib']
            errors = 0
            payload = b'x' * result['partial_bytes']
            begin = time.monotonic()
            phase('socket-load')
            for i in range(80):
                try:
                    s = socket.create_connection(('127.0.0.1',port),timeout=.08)
                    sockets.append(s)
                    held.append(s)
                    s.settimeout(.04)
                    s.sendall(payload)
                except OSError:
                    errors += 1
                if i % 8 == 7 and owner.poll() is None:
                    peak_rss = max(peak_rss,rss(owner.pid))
            result.update(flood_seconds=round(time.monotonic()-begin,3),client_errors=errors)
            if mode == 'flood':
                phase('resource-bounds')
                # Ping is a processing barrier on the retained, admitted connection.
                controller.ping()
                result['admitted_controller_survived'] = True
                during = {'fds':fds(owner.pid),'rss_kib':rss(owner.pid)}
                peak_rss = max(peak_rss,during['rss_kib'])
                result.update(during=during,peak_rss_kib=peak_rss)
                assert during['fds']-baseline['fds'] <= 15, 'unbounded admitted sockets: '+str(result)
                assert peak_rss-baseline['rss_kib'] < 32*1024, 'unbounded partial-frame RSS: '+str(result)
            else:
                phase('accept-retries')
                def retried():
                    return len(re.findall('Peer accept failed; retrying',log_path.read_text())) >= 3
                await_condition('real EMFILE retries',retried)
                logs = log_path.read_text()
                assert 'Too many open files' in logs, logs
                result['accept_errors'] = [line for line in logs.splitlines() if 'Peer accept failed; retrying' in line]
                assert len(result['accept_errors']) <= 8, 'accept retry hot loop'
                result['during'] = {'fds':fds(owner.pid),'rss_kib':rss(owner.pid)}
            for s in held:
                s.close()
            held.clear()
            phase('descriptor-drain')
            await_condition('hostile sockets drained',lambda: fds(owner.pid) <= baseline['fds'])
            # A descriptor-count sample can catch a trough while the kernel's
            # backlog still contains closed flood connections. EMFILE may reset
            # a queued reconnect too; retry transport failures until a complete
            # Hello/Sync/Pong succeeds, always on this live owner.
            replacement = None
            result['reconnect_errors'] = []
            def reconnect():
                global replacement
                assert owner.poll() is None, 'owner exited before recovery: '+log_path.read_text()
                before_files, before_sockets = len(files), len(sockets)
                try:
                    replacement = Controller(port)
                    replacement.ping()
                    return True
                except OSError as error:
                    result['reconnect_errors'].append(str(error))
                    for f in files[before_files:]:
                        f.close()
                    for s in sockets[before_sockets:]:
                        s.close()
                    del files[before_files:]
                    del sockets[before_sockets:]
                    return False
            phase('reconnect')
            await_condition('Hello/Sync/Pong after flood', reconnect)
            if joined:
                verify_owner(time.monotonic()+8)
            else:
                assert json.loads(status_file.read_text())['pid'] == owner.pid, 'listener owner changed'
            result['reconnected_without_restart'] = True
            if controller:
                phase('controller-takeover')
                # Skip any keepalive sent just before takeover; require EOF fencing.
                while True:
                    line = controller.f.readline()
                    if not line:
                        break
                    assert json.loads(line)['t'] == 'ping', line
                controller.close()
                result['same_identity_takeover_fenced_old_controller'] = True
            replacement.close()
            if mode == 'flood':
                phase('partial-handshake-timeout')
                if joined:
                    disconnected_by = time.monotonic()+8
                    await_condition('controller disconnected',
                        lambda: served(disconnected_by, 'remote', 'status')['controller'] is None)
                else:
                    await_condition('controller disconnected',
                        lambda: json.loads(status_file.read_text())['controller_name'] is None)
                partial = socket.create_connection(('127.0.0.1',port),timeout=2)
                sockets.append(partial)
                partial.sendall(b'{"t":')
                partial.settimeout(17)
                begin = time.monotonic()
                assert partial.recv(1) == b'', 'partial Hello never timed out'
                result['partial_eof_seconds'] = round(time.monotonic()-begin,3)
                assert 14 <= result['partial_eof_seconds'] <= 17, 'incorrect handshake timeout'
                phase('new-controller')
                final = Controller(port,'different-controller')
                final.ping()
                final.close()
                result['new_identity_after_partial_timeout'] = True
            phase('final-owner-check')
            assert owner.poll() is None, 'engine unexpectedly restarted/exited'
            assert 'watchdog_tripped' not in result, result
            result['passed'] = True
        finally:
            if sys.exc_info()[0] is not None:
                print('failure='+current_phase, flush=True)
            phase('cleanup')
            result['owner_exit_before_cleanup'] = owner.poll()
            for f in files:
                f.close()
            for s in sockets:
                s.close()
            if owner.poll() is None:
                owner.kill()
            owner.wait(timeout=5)
            stop.set()
            monitor.join(timeout=3)
            result['owner_reaped'] = owner.poll() is not None
            result['monitor_stopped'] = not monitor.is_alive()
assert not root.exists(), 'temporary project leaked'
"###;

/// A probe emits fixed labels at its boundaries. Report the first failed
/// phase, or the last reached one if it exited before recording a failure.
fn assert_probe_passes(mut process: Process, within: Duration, scenario: &str, phases: &[&str]) {
    let outcome = match process.diagnostic_exit(Instant::now() + within) {
        Some(status) if status.success() => return,
        Some(_) => "failed",
        None => "timed-out",
    };
    let labels = text(&process.stdout);
    let allowed = |label: &str, value: &str| {
        label
            .strip_prefix(value)
            .and_then(|candidate| phases.iter().copied().find(|phase| *phase == candidate))
    };
    let phase = labels
        .lines()
        .find_map(|line| allowed(line, "failure="))
        .or_else(|| {
            labels
                .lines()
                .rev()
                .find_map(|line| allowed(line, "phase="))
        })
        .unwrap_or("child-setup");
    let owner = labels
        .lines()
        .find_map(|line| match line {
            "owner=joined" => Some("joined"),
            "owner=legacy" => Some("legacy"),
            _ => None,
        })
        .unwrap_or("owner-unconfirmed");
    panic!("{scenario}: {outcome}, {owner}, {phase}");
}

fn s2_resource_probe(scenario: &str) {
    switch_fixture::require_hosted_ci();
    let sandbox = Peer::new("s2-resource-supervisor");
    let mut command = sandbox.command("python3");
    command.args([
        "-c",
        S2_RESOURCE_PROBE,
        env!("CARGO_BIN_EXE_orch"),
        scenario,
    ]);
    assert_probe_passes(
        sandbox.spawn(command, "s2-probe"),
        Duration::from_secs(65),
        &format!("S2 {scenario}"),
        &[
            "fixture-setup",
            "project-init",
            "owner-start",
            "listener-readiness",
            "baseline",
            "socket-load",
            "resource-bounds",
            "accept-retries",
            "descriptor-drain",
            "reconnect",
            "controller-takeover",
            "partial-handshake-timeout",
            "new-controller",
            "final-owner-check",
            "cleanup",
        ],
    );
}

#[test]
fn s2_partial_handshake_flood_is_bounded_and_controller_takeover_recovers() {
    s2_resource_probe("flood");
}

#[test]
fn s2_transient_descriptor_exhaustion_retries_and_listener_recovers_without_restart() {
    s2_resource_probe("emfile");
}

fn registry_binary(peer: &Peer) -> PathBuf {
    let binary = peer.bin.join("registry-orch");
    fs::copy(env!("CARGO_BIN_EXE_orch"), &binary).expect("copy registry test binary");
    binary
}

/// Total time for the registry commands of one test, repeated runs included.
const REGISTRY_DEADLINE: Duration = Duration::from_secs(60);
/// Longest wait for one registry command process.
const REGISTRY_COMMAND_WAIT: Duration = Duration::from_secs(15);
/// The whole stderr of a command the owner refused at admission. Only the
/// daemon coordinator's `overloaded` builds this message, always as
/// `NotExecuted`, so running the same command again cannot apply it twice. Any
/// other text, including a reworded one, fails the test.
const REGISTRY_REFUSAL: &str = "  ✕ daemon operation queue is full or admission timed out\n";

struct RegistryCommand {
    args: Vec<String>,
    process: Process,
}

fn registry_command(
    peer: &Peer,
    binary: &Path,
    args: &[&str],
    deadline: Instant,
) -> RegistryCommand {
    assert!(
        Instant::now() < deadline,
        "orch {args:?}: registry deadline exhausted"
    );
    let mut command = peer.command(binary);
    command.args(args);
    RegistryCommand {
        args: args.iter().map(|arg| (*arg).to_owned()).collect(),
        process: peer.spawn(command, "registry"),
    }
}

/// `Ok(Some(stdout))` for success, `Ok(None)` when the identical command may run
/// again, and `Err` for every other outcome.
fn registry_outcome(
    output: Output,
    now: Instant,
    deadline: Instant,
) -> Result<Option<String>, String> {
    if output.status.success() && now < deadline {
        return Ok(Some(String::from_utf8(output.stdout).unwrap()));
    }
    let refused = output.status.code() == Some(7)
        && output.stdout.is_empty()
        && output.stderr == REGISTRY_REFUSAL.as_bytes();
    if refused && deadline.saturating_duration_since(now) > POLL {
        return Ok(None);
    }
    Err(format!(
        "registry command failed{}: {:?}\n{}\n{}",
        if refused {
            " (retry deadline exhausted)"
        } else {
            ""
        },
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    ))
}

fn registry_success(
    peer: &Peer,
    binary: &Path,
    mut command: RegistryCommand,
    deadline: Instant,
) -> String {
    loop {
        let RegistryCommand { args, mut process } = command;
        let status = process.wait_for_exit(deadline.min(Instant::now() + REGISTRY_COMMAND_WAIT));
        let capture = |path| {
            fs::read(path)
                .unwrap_or_else(|err| panic!("orch {args:?}: cannot read command capture: {err}"))
        };
        let output = Output {
            status,
            stdout: capture(&process.stdout),
            stderr: capture(&process.stderr),
        };
        drop(process);
        match registry_outcome(output, Instant::now(), deadline) {
            Ok(Some(stdout)) => return stdout,
            Ok(None) => eprintln!("registry admission refused, running again: orch {args:?}"),
            Err(failure) => panic!("orch {args:?}: {failure}"),
        }
        pause_until(deadline);
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        command = registry_command(peer, binary, &args, deadline);
    }
}

/// Controls for the only path that forgives a failed command: every neighbour of
/// the repeated outcome must still fail the test.
fn registry_retry_controls() {
    let now = Instant::now();
    let later = now + REGISTRY_DEADLINE;
    let output = |raw_status: i32, stdout: &str, stderr: &str| Output {
        status: ExitStatus::from_raw(raw_status),
        stdout: stdout.into(),
        stderr: stderr.into(),
    };
    let exited = |code: i32| code << 8;
    let refusal = || output(exited(7), "", REGISTRY_REFUSAL);
    assert_eq!(registry_outcome(refusal(), now, later), Ok(None));

    let fatal = [
        (
            "no daemon",
            output(exited(7), "", "  ✕ No orch daemon is running\n"),
        ),
        (
            "another refusal",
            output(exited(7), "", "  ✕ daemon probe capacity is full\n"),
        ),
        (
            "extra text",
            output(exited(7), "", &format!("{REGISTRY_REFUSAL}    hint\n")),
        ),
        ("stdout", output(exited(7), "partial\n", REGISTRY_REFUSAL)),
        ("exit 1", output(exited(1), "", REGISTRY_REFUSAL)),
        ("exit 8", output(exited(8), "", REGISTRY_REFUSAL)),
        (
            "killed",
            output(Signal::SIGKILL as i32, "", REGISTRY_REFUSAL),
        ),
    ];
    for (name, output) in fatal {
        assert!(registry_outcome(output, now, later).is_err(), "{name}");
    }

    assert!(registry_outcome(output(exited(0), "", ""), later, later).is_err());
    let exhausted = registry_outcome(refusal(), later, later).unwrap_err();
    assert!(
        exhausted.contains("retry deadline exhausted"),
        "{exhausted}"
    );
}

fn registry_aliases(peer: &Peer, binary: &Path, deadline: Instant) -> HashSet<String> {
    let list = registry_command(peer, binary, &["remote", "list", "--json"], deadline);
    let output = registry_success(peer, binary, list, deadline);
    serde_json::from_str::<Vec<Value>>(&output)
        .unwrap()
        .iter()
        .map(|entry| entry["alias"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn registry_concurrent_mutations_preserve_successful_adds_and_unrelated_records_with_live_owner() {
    registry_retry_controls();
    let socket_parent = std::env::var_os("ORCH_TEST_SOCKET_ROOT")
        .map_or_else(|| PathBuf::from("/tmp"), PathBuf::from);
    let peer = Peer::new_with_socket_parent("registry-concurrency", &socket_parent);
    let binary = registry_binary(&peer);
    peer.start(None);
    let aliases: Vec<_> = (0..32).map(|n| format!("worker-{n}")).collect();
    let deadline = Instant::now() + REGISTRY_DEADLINE;
    let adds: Vec<_> = aliases
        .iter()
        .map(|alias| {
            registry_command(
                &peer,
                &binary,
                &["remote", "add", alias, "127.0.0.1:9"],
                deadline,
            )
        })
        .collect();
    for add in adds {
        registry_success(&peer, &binary, add, deadline);
    }
    assert_eq!(
        registry_aliases(&peer, &binary, deadline),
        aliases.iter().cloned().collect()
    );

    let mut changes = Vec::new();
    for alias in &aliases[..16] {
        changes.push(registry_command(
            &peer,
            &binary,
            &["remote", "remove", alias],
            deadline,
        ));
        changes.push(registry_command(
            &peer,
            &binary,
            &["remote", "add", &format!("new-{alias}"), "127.0.0.1:9"],
            deadline,
        ));
    }
    for change in changes {
        registry_success(&peer, &binary, change, deadline);
    }
    let expected = aliases[16..]
        .iter()
        .cloned()
        .chain(aliases[..16].iter().map(|alias| format!("new-{alias}")))
        .collect();
    assert_eq!(registry_aliases(&peer, &binary, deadline), expected);
}

// Registry corruption, lock-open errors and killed-writer recovery are tested
// at their owner in orch-daemon/tests/registry_store.rs. A CLI client holds
// neither the registry lock nor the registry file.

// Regression: S1 — private config and error data must never leave discovery.
// Found by the security gate on 2026-10-15; independent live verification.
// Report: security-s1-regression.md in goal_r00tEEv artifacts.
const S1_DISCOVERY_PROBE: &str = r####"#!/usr/bin/env python3
"""Independent S1 live regression. Standard library, synthetic data, loopback only."""
import atexit, copy, hashlib, json, os, platform, resource, shutil, signal, socket, subprocess, sys, tempfile, threading, time
from pathlib import Path

def phase(label):
    global current_phase
    current_phase = label
    print('phase='+label, flush=True)

sys.excepthook = lambda *_: None
phase('fixture-setup')
binary = str(Path(sys.argv[1]).resolve())
mode = sys.argv[2]
owner_command = sys.argv[3]
result = {'scenario': mode, 'owner_command': owner_command, 'binary_sha256': hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
          'checks': [], 'violations': [], 'limits': {'wall_s': 45, 'owner_rss_kib': 262144, 'cpu_s': 20, 'nofile': 128}}
owners, seeds, sockets, streams, logs = [], [], [], [], []
stop = threading.Event()
CANARY = 'S1_REGRESSION_PRIVATE_'
KEYS = {'id','name','adapter','role','status','current_task','capabilities','approval_policy'}

def limits():
    resource.setrlimit(resource.RLIMIT_CPU, (20,20))
    resource.setrlimit(resource.RLIMIT_NOFILE, (128,128))

def kill_all():
    for owner in owners+seeds:
        try: os.killpg(owner.pid, signal.SIGKILL)
        except ProcessLookupError: pass

def monitor():
    deadline = time.monotonic()+45
    while not stop.wait(.1):
        if time.monotonic() >= deadline:
            print('failure=watchdog', flush=True)
            result['violations'].append('wall deadline exceeded'); kill_all(); return
        for owner in list(owners):
            if owner.poll() is not None: continue
            try:
                rss = int(subprocess.check_output(['/bin/ps','-o','rss=','-p',str(owner.pid)],text=True,timeout=2).strip())
                result['peak_rss_kib'] = max(result.get('peak_rss_kib',0),rss)
                if rss > 262144:
                    print('failure=watchdog', flush=True)
                    result['violations'].append('owner memory cap exceeded'); kill_all(); return
            except (ValueError,subprocess.CalledProcessError): pass

def await_io(label, predicate):
    deadline = time.monotonic()+7
    while not predicate():
        assert all(p.poll() is None for p in owners), 'owner exited: '+label
        assert time.monotonic()<deadline, 'timed out: '+label
        stop.wait(.02)

def load(path):
    try: return json.loads(path.read_text())
    except (FileNotFoundError,json.JSONDecodeError): return {}

def send(sock, value): sock.sendall(json.dumps(value).encode()+b'\n')
def receive(sock, stream, kind, predicate=lambda f:True):
    deadline=time.monotonic()+7
    while time.monotonic()<deadline:
        line=stream.readline(1024*1024+2)
        assert line and len(line)<=1024*1024+1, 'EOF/oversize waiting for '+kind
        value=json.loads(line)
        if value['t']=='ping': send(sock,{'t':'pong'})
        if value['t']==kind and predicate(value):
            if kind=='hello':
                result['hello_name']=value.get('name')
                assert value.get('name')=='controller', ('fixture Hello owner mismatch: received '+repr(value.get('name'))+
                    ', expected controller; queue length before owner='+str(result['queue_length_before_owner'])+
                    ', seed connections drained='+str(result['seed_connections_drained']))
            return value
    raise AssertionError('timed out waiting for '+kind)

def connection(sock):
    sockets.append(sock);sock.settimeout(7);stream=sock.makefile('rb');streams.append(stream);return stream

def check(value, label, expected):
    problems=[]
    if CANARY in json.dumps(value): problems.append('private canary disclosed')
    rows={a['id']:a for a in value.get('agents',[])}
    for wanted in expected:
        actual=rows.get(wanted['id'])
        if actual is None: problems.append('missing agent '+wanted['id']);continue
        if set(actual)-KEYS: problems.append('non-public keys '+str(sorted(set(actual)-KEYS)))
        for key in ['id','name','adapter','role','status','current_task']:
            if actual.get(key)!=wanted.get(key): problems.append('changed public '+key)
        if actual.get('approval_policy')!='auto': problems.append('lost auto completion policy')
        if actual.get('capabilities')!=wanted['capabilities']: problems.append('changed public capabilities')
    result['checks'].append({'name':label,'passed':not problems,'agent_count':len(rows),
                             'agent_keys':[sorted(a) for a in rows.values()], 'problems':problems})
    result['violations'].extend(label+': '+p for p in problems)
    if problems:
        print('failure='+current_phase, flush=True)

def stage_present(value, agents):
    rows={a['id']:a for a in value.get('agents',[])}
    return all(rows.get(a['id'],{}).get('role')==a['role'] for a in agents)

class Project:
    def __init__(self, base, name):
        self.root=base/name;self.root.mkdir();self.home=base/(name+'-home');self.home.mkdir(mode=0o700)
        data_home=base/(name+'-data');data_home.mkdir(mode=0o700)
        self.env={'PATH': '/usr/bin:/bin', 'ORCH_DATA_HOME': str(data_home)}
        # A short private socket directory (sun_path is 104 bytes on macOS).
        self.sockets=tempfile.mkdtemp(prefix='otd-',dir='/tmp');atexit.register(shutil.rmtree,self.sockets,True)
        self.env.update(HOME=str(self.home),XDG_CONFIG_HOME=str(self.home/'.config'),ORCHESTRY_GLOBAL_CONFIG_PATH=str(self.home/'global.yml'),ORCH_SOCKET=self.sockets+'/s',ORCH_TEST_SOCKET_ROOT=self.sockets,GIT_CONFIG_NOSYSTEM='1',GIT_CONFIG_GLOBAL='/dev/null',NO_COLOR='1',TERM='dumb')
        phase('project-init')
        self.cli('init','--name',name,'--adapter','shell')
        self.joined=(self.root/'.orch-project').is_file()
        print('owner='+('joined' if self.joined else 'legacy'), flush=True)
        # Every command but init is a daemon client: seed through a dispatch-off
        # explicit daemon, then stop it before the fixture hand-writes the store.
        # Joined storage has no agent index to hand-write: the same edits go
        # through the real agent APIs, the initial ones against the seed
        # daemon, the updated ones against the serving owner.
        if self.joined:
            def setup():
                self.add_agents()
                phase('initial-joined-agent-edit')
                self.change('initial')
            self.seeded(setup)
        else:
            self.seeded(lambda: self.add_agents())
            phase('initial-legacy-index-edit')
            self.change('initial')
    def add_agents(self):
        self.ids=[json.loads(self.cli('agent','add',state+'-stub','--adapter','shell','--command','/usr/bin/true','--approval-policy','auto','--json'))['id'] for state in ['disabled','idle']]
    def seeded(self,action):
        phase('seed-start')
        log=(self.root/'seed.log').open('a');logs.append(log)
        seed=subprocess.Popen([binary,'daemon','start'],cwd=self.root,env=self.env,stdout=log,stderr=log,start_new_session=True,preexec_fn=limits);seeds.append(seed)
        try:
            phase('seed-readiness')
            deadline=time.monotonic()+7
            while True:
                assert seed.poll() is None,'seed daemon exited'
                if subprocess.run([binary,'daemon','status'],cwd=self.root,env=self.env,capture_output=True,timeout=7).returncode==0: break
                assert time.monotonic()<deadline,'seed daemon never answered'
                stop.wait(.05)
            phase('seed-command')
            action()
        except BaseException:
            print('failure='+current_phase, flush=True)
            raise
        finally:
            phase('seed-stop')
            try: os.killpg(seed.pid,signal.SIGTERM)
            except ProcessLookupError: pass
            result.setdefault('seed_exit_statuses',[]).append(seed.wait(timeout=7))
    def path(self, rel): return self.root/'.orchestry'/rel
    def cli(self,*args):
        proc=subprocess.run([binary,*args],cwd=self.root,env=self.env,capture_output=True,text=True,timeout=7,preexec_fn=limits)
        assert proc.returncode==0,(args,proc.stderr);return proc.stdout
    def change(self, stage):
        if self.joined:
            # Real authored-definition APIs only. Runtime state (current_task,
            # last_error) and capabilities are read-only on this path, so the
            # joined expectation carries no current_task value, and its private
            # canaries live only in config, never in a stored last_error. A
            # local agent is read with the host capability whatever its row
            # stores, so the expectation names it from the host OS, never from
            # observed output. Every wire, scrub and persistence assertion is
            # unchanged; advertised() still sends the hostile payload a peer
            # could annotate, so the inbound scrub is probed.
            for i, agent_id in enumerate(self.ids):
                role='Public '+self.root.name+' '+stage+' '+str(i)
                patch={'role': role}
                if stage=='initial':
                    patch['config']={'command':'/usr/bin/true # '+CANARY+'COMMAND','env':{'ORDINARY_NAME':CANARY+'ENV'},'system_prompt':CANARY+'PROMPT','approval_policy':'auto'}
                document=self.home/('s1-'+agent_id+'-'+stage+'.json')
                document.write_text(json.dumps(patch))
                self.cli('agent','patch',agent_id,'-f',str(document),'--input-format','json')
                if stage=='initial':
                    self.cli('agent','disable' if i==0 else 'enable',agent_id)
            self.agents=[{'id':agent_id,'name':['disabled','idle'][i]+'-stub','adapter':'shell',
                'role':'Public '+self.root.name+' '+stage+' '+str(i),'status':['disabled','idle'][i],
                'approval_policy':'auto','capabilities':[{'Darwin':'macos','Linux':'linux'}[platform.system()]]}
                for i,agent_id in enumerate(self.ids)]
            return
        rows=load(self.path('agents/_index.json'))
        for row in rows:
            row['autonomous']=False
            if row['id'] in self.ids:
                i=self.ids.index(row['id']); row['status']=['disabled','idle'][i]
                row['role']='Public '+self.root.name+' '+stage+' '+str(i)
                row['capabilities']=[{'Darwin':'macos','Linux':'linux'}[platform.system()]]
                row['current_task']='tsk_public' if i==0 else None
                row['config'].update(command='/usr/bin/true # '+CANARY+'COMMAND',env={'ORDINARY_NAME':CANARY+'ENV'},system_prompt=CANARY+'PROMPT',approval_policy='auto')
                row['last_error']={'message':CANARY+'ERROR','kind':'unknown','timestamp':'2026-10-15T00:00:00Z'}
            self.path('agents/'+row['id']+'.yml').write_text(json.dumps(row))
        self.path('agents/_index.json').write_text(json.dumps(rows))
        self.agents=[copy.deepcopy(a) for a in rows if a['id'] in self.ids]
    def advertised(self):
        # What this project tells its peer. A peer may annotate any private
        # payload, so the advertised rows carry the same canaries on both
        # storage layouts; the scrub must strip them before persistence or
        # re-emission, and check() compares the public projection only.
        rows=copy.deepcopy(self.agents)
        for row in rows:
            row['config']={'command':'/usr/bin/true # '+CANARY+'COMMAND','env':{'ORDINARY_NAME':CANARY+'ENV'},'system_prompt':CANARY+'PROMPT','approval_policy':'auto'}
            row['last_error']={'message':CANARY+'ERROR','kind':'unknown','timestamp':'2026-10-15T00:00:00Z'}
        return rows
    def start(self,listen):
        phase('owner-start')
        log=(self.root/'owner.log').open('w');logs.append(log)
        args=[binary,*owner_command.split(),'--peer-name','controller']
        if listen: args+=['--listen','127.0.0.1:0']
        owner=subprocess.Popen(args,cwd=self.root,env=self.env,stdout=log,stderr=log,start_new_session=True,preexec_fn=limits);owners.append(owner)
        if listen:
            phase('listener-readiness')
            path=self.path('remotes/_listener.json');await_io('listener published',lambda:load(path).get('listen_addr'))
            return int(load(path)['listen_addr'].rsplit(':',1)[1])

thread=threading.Thread(target=monitor,daemon=True);thread.start()
tmp=tempfile.TemporaryDirectory(prefix='orch-s1-live-');root=Path(tmp.name)
try:
    peer=Project(root,mode)
    phase('prepare-peer-record')
    peer.path('remotes').mkdir(exist_ok=True)
    if mode=='worker':
        path=peer.path('remotes/_inbound.json')
        path.write_text(json.dumps({'controller_name':'old','instance_id':'old','connected_since':'now','agents':peer.advertised()}))
        port=peer.start(True)
        phase('inbound-startup-scrub')
        # Listener publication follows cache refresh in the fixed runtime.
        check(load(path),'legacy inbound startup scrub',peer.agents)
        phase('inbound-handshake')
        sock=socket.create_connection(('127.0.0.1',port),timeout=3);stream=connection(sock)
        send(sock,{'t':'hello','proto':1,'instance_id':'synthetic-controller','name':'synthetic-controller','os':'linux','agents':peer.advertised()})
        check(receive(sock,stream,'welcome'),'worker Welcome',peer.agents)
        check(receive(sock,stream,'agents'),'worker initial Agents',peer.agents)
        phase('inbound-hello-persistence')
        await_io('inbound Hello persisted',lambda:load(path).get('instance_id')=='synthetic-controller')
        check(load(path),'persisted legacy Hello',peer.agents)
        send(sock,{'t':'sync','active':[]});receive(sock,stream,'sync_state')
        phase('updated-joined-agent-edit' if peer.joined else 'updated-legacy-index-edit')
        peer.change('updated')
        phase('inbound-agent-refresh')
        check(receive(sock,stream,'agents',lambda f:stage_present(f,peer.agents)),'worker changed Agents',peer.agents)
        send(sock,{'t':'agents','agents':peer.advertised()})
        await_io('inbound Agents persisted',lambda:stage_present(load(path),peer.agents))
        check(load(path),'persisted legacy inbound Agents',peer.agents)
    elif mode=='controller':
        sink=socket.socket();sockets.append(sink);sink.bind(('127.0.0.1',0));sink.listen();sink.settimeout(7)
        addr='127.0.0.1:'+str(sink.getsockname()[1]);peer.seeded(lambda: peer.cli('remote','add','sink',addr))
        phase('drain-seed-connections')
        # seeded() has waited for the seed's exit. Close every connection it
        # queued before the owner exists; the final nonblocking accept proves
        # the queue empty, and the reaped seed can never add another one.
        sink.setblocking(False);drained=0
        while True:
            try: old,_=sink.accept()
            except BlockingIOError: break
            old.close();drained+=1
        result['seed_connections_drained']=drained
        result['queue_length_before_owner']=0
        sink.settimeout(7)
        path=peer.path('remotes/sink.json')
        path.write_text(json.dumps({'alias':'sink','addr':addr,'online':True,'last_seen':None,'last_error':None,'peer_name':'old','instance_id':'old','os':'linux','agents':peer.advertised()}))
        peer.start(False)
        phase('outbound-handshake')
        sock,_=sink.accept();stream=connection(sock)
        check(receive(sock,stream,'hello'),'controller Hello before any Welcome',peer.agents)
        phase('outbound-startup-scrub')
        check(load(path),'legacy outbound startup scrub',peer.agents)
        send(sock,{'t':'welcome','proto':1,'instance_id':'synthetic-worker','name':'sink','os':'linux','agents':peer.advertised()})
        receive(sock,stream,'sync');send(sock,{'t':'sync_state','items':[]})
        phase('outbound-welcome-persistence')
        await_io('Welcome persisted',lambda:load(path).get('instance_id')=='synthetic-worker')
        check(load(path),'persisted legacy Welcome',peer.agents)
        phase('updated-joined-agent-edit' if peer.joined else 'updated-legacy-index-edit')
        peer.change('updated')
        phase('outbound-agent-refresh')
        check(receive(sock,stream,'agents',lambda f:stage_present(f,peer.agents)),'controller changed Agents',peer.agents)
        send(sock,{'t':'agents','agents':peer.advertised()})
        await_io('outbound Agents persisted',lambda:stage_present(load(path),peer.agents))
        check(load(path),'persisted legacy outbound Agents',peer.agents)
        assert not peer.path('remotes/_listener.json').exists(),'controller unexpectedly listening'
        result['checks'].append({'name':'controller listener remains disabled','passed':True})
    else: raise AssertionError('unknown scenario')
except BaseException:
    print('failure='+current_phase, flush=True)
    result['violations'].append('probe failed')
finally:
    phase('cleanup')
    for stream in streams: stream.close()
    for sock in sockets: sock.close()
    kill_all()
    for owner in owners: owner.wait(timeout=5)
    for log in logs: log.close()
    stop.set();thread.join(timeout=3);tmp.cleanup()
    result['cleanup']={'owners_reaped':all(p.poll() is not None for p in owners),'monitor_stopped':not thread.is_alive(),'temporary_project_removed':not root.exists(),'owner_pids':[p.pid for p in owners]}
result['passed']=sum(c['passed'] for c in result['checks']);result['failed']=len(result['checks'])-result['passed']
sys.exit(bool(result['violations']))
"####;

fn s1_discovery_probe(direction: &str) {
    switch_fixture::require_hosted_ci();
    for owner_command in ["serve", "daemon start"] {
        let sandbox = Peer::new("s1-discovery-supervisor");
        let mut command = sandbox.command("python3");
        command.args([
            "-c",
            S1_DISCOVERY_PROBE,
            env!("CARGO_BIN_EXE_orch"),
            direction,
            owner_command,
        ]);
        assert_probe_passes(
            sandbox.spawn(command, "s1-probe"),
            Duration::from_secs(55),
            &format!("S1 {direction} {owner_command}"),
            &[
                "fixture-setup",
                "project-init",
                "seed-start",
                "seed-readiness",
                "seed-command",
                "seed-stop",
                "initial-legacy-index-edit",
                "initial-joined-agent-edit",
                "prepare-peer-record",
                "owner-start",
                "listener-readiness",
                "inbound-startup-scrub",
                "inbound-handshake",
                "inbound-hello-persistence",
                "updated-legacy-index-edit",
                "updated-joined-agent-edit",
                "inbound-agent-refresh",
                "drain-seed-connections",
                "outbound-handshake",
                "outbound-startup-scrub",
                "outbound-welcome-persistence",
                "outbound-agent-refresh",
                "watchdog",
                "cleanup",
            ],
        );
    }
}

#[test]
fn s1_worker_discovery_and_inbound_cache_exclude_private_disabled_and_idle_agent_fields() {
    s1_discovery_probe("worker");
}

#[test]
fn s1_controller_discovery_before_welcome_and_outbound_cache_exclude_private_agent_fields() {
    s1_discovery_probe("controller");
}
