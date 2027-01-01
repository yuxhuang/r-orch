//! Regression: a SIGTERM'd owner must not exit before its own shutdown ends.
//!
//! Originally (SRE H1 / code review I-1, measured 2026-10-15) the TUI's engine
//! signal arm owned `stop()` and the dashboard then called `stop()` again; the
//! second call returned at once, so the TUI exited mid-shutdown with the owner
//! lock left behind. Since S2a-cli the dashboard is a client and the engine
//! lives in the daemon, so the same property is pinned where it now lives: the
//! daemon's SIGTERM exit comes only after its wind-down (lock released, child
//! killed, task settled or its run's finish durably spooled for the next start),
//! not at the first return of any stop path.
//!
//! The lever is an agent whose child ignores SIGTERM, so the owner's own
//! wind-down sits in `kill_with_grace` for its full ten seconds — long
//! enough for an early exit to be unmistakable. It used to be a remote
//! cancellation, until a graceful shutdown stopped cancelling remote runs
//! and started detaching them instead.
//!
//! Real, isolated installations; no AI CLI, user configuration or fixed port.
//! Helpers are a minimal copy of `remote_peers.rs` so the two suites can be
//! edited independently. Run with:
//! `cargo test -p orch-cli --test remote_shutdown_race`.

#![cfg(unix)]

#[path = "common/native.rs"]
mod native;
#[path = "common/switch_fixture.rs"]
mod switch_fixture;

use std::cell::{Cell, RefCell};
use std::fs::{self, File};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use orch_domain::RunStatus;
use orch_infra::data_dir::confined::ConfinedDir;
use orch_infra::data_dir::spool::{FinishRecordV2, FinishSpool, StoredFinish};
use serde_json::{Value, json};

const WAIT: Duration = Duration::from_secs(25);
const POLL: Duration = Duration::from_millis(40);
/// The floor on a *completed* wind-down of a child that ignores SIGTERM.
/// Measured: the regression exits in ~1.5 s (the dashboard's own path) and a
/// shutdown that really waits for the kill grace takes ~5 s, so anything
/// above three seconds separates the two on a slow machine too.
const MIN_WIND_DOWN: Duration = Duration::from_secs(3);
/// One task's rows in the native database, read without writing to it.
const TASK_ROWS: &str = r#"import json, sqlite3, sys
db = sqlite3.connect('file:' + sys.argv[1] + '?mode=ro', uri=True, timeout=5)
db.row_factory = sqlite3.Row
task = (sys.argv[2],)
def rows(cursor):
    return [dict(row) for row in cursor]
print(json.dumps({
    'tasks': rows(db.execute('SELECT project_id, status FROM tasks WHERE id = ?', task)),
    'runs': rows(db.execute('SELECT id, agent_id, epoch FROM runs WHERE task_id = ?', task)),
    'leases': rows(db.execute('SELECT run_id, epoch, lineage FROM leases WHERE task_id = ?', task)),
}))
"#;

fn read_json(path: impl AsRef<Path>) -> Value {
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or(Value::Null)
}

fn text(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn quote(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "'\\''"))
}

fn signal_group(pid: u32, signal: Signal) {
    if let Ok(pid) = i32::try_from(pid)
        && pid > 1
    {
        let _ = kill(Pid::from_raw(-pid), signal);
    }
}

struct Process {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
}

impl Process {
    fn spawn(mut command: Command, stdout: PathBuf, stderr: PathBuf) -> Self {
        command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(File::create(&stdout).expect("create stdout capture"))
            .stderr(File::create(&stderr).expect("create stderr capture"));
        Self {
            child: command.spawn().expect("spawn isolated child"),
            stdout,
            stderr,
        }
    }

    fn output(mut self, limit: Duration) -> Output {
        let deadline = Instant::now() + limit;
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("poll command") {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "command timed out\nstdout: {}\nstderr: {}",
                text(&self.stdout),
                text(&self.stderr)
            );
            thread::sleep(POLL);
        };
        Output {
            status,
            stdout: fs::read(&self.stdout).unwrap_or_default(),
            stderr: fs::read(&self.stderr).unwrap_or_default(),
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        signal_group(self.child.id(), Signal::SIGKILL);
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Peer {
    dir: switch_fixture::ProjectDir,
    name: String,
    home: PathBuf,
    serial: Cell<usize>,
    owner: RefCell<Option<Process>>,
    /// Dispatch-off explicit daemon serving the CLI until the owner starts.
    seed: RefCell<Option<Process>>,
    /// Short, private socket directory (`sun_path` is 104 bytes on macOS).
    sockets: tempfile::TempDir,
}

impl Peer {
    fn new(name: &str) -> Self {
        let dir = switch_fixture::ProjectDir::new();
        let home = dir.path().join("test-home");
        fs::create_dir_all(&home).expect("sandbox home");
        let peer = Self {
            dir,
            name: name.into(),
            home,
            serial: Cell::new(0),
            owner: RefCell::new(None),
            seed: RefCell::new(None),
            sockets: tempfile::Builder::new()
                .prefix("otd-")
                // 0700: the daemon refuses a group- or world-accessible socket dir.
                .permissions(
                    <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
                )
                .tempdir_in("/tmp")
                .expect("short socket dir"),
        };
        peer.ok(&["init", "--name", name, "--adapter", "shell"]);
        let mut config = serde_json::to_value(orch_domain::default_config()).unwrap();
        config["project"]["name"] = json!(name);
        config["defaults"]["agent"]["adapter"] = json!("shell");
        config["defaults"]["agent"]["workspace_mode"] = json!("shared");
        config["defaults"]["agent"]["stall_timeout_ms"] = json!(30_000);
        config["defaults"]["agent"]["timeout_ms"] = json!(60_000);
        config["scheduling"]["poll_interval_ms"] = json!(100);
        config["scheduling"]["retry_base_delay_ms"] = json!(100);
        // JSON is a YAML subset.
        fs::write(
            peer.path(".orchestry/config.yml"),
            serde_json::to_vec_pretty(&config).unwrap(),
        )
        .expect("fixture config");
        peer
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.dir.path().join(relative)
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .current_dir(self.dir.path())
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", self.home.join(".config"))
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", self.home.join("global.yml"))
            .env("ORCH_TEST_OS_CAP", std::env::consts::OS)
            .env("ORCH_TEST_PEER_BLOCK_FILE", self.path("peer-block"))
            .env("ORCH_SOCKET", self.sockets.path().join("s"))
            .env("ORCH_TEST_SOCKET_ROOT", self.sockets.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("NO_COLOR", "1")
            .env_remove("RUST_LOG")
            .env("TERM", "dumb");
        switch_fixture::apply_paths(&mut command, self.dir.path());
        command
    }

    fn spawn(&self, command: Command, label: &str) -> Process {
        switch_fixture::check_launch(&command);
        let id = self.serial.get();
        self.serial.set(id + 1);
        Process::spawn(
            command,
            self.path(&format!("{label}-{id}.stdout")),
            self.path(&format!("{label}-{id}.stderr")),
        )
    }

    fn raw(&self, args: &[&str]) -> Output {
        let mut command = self.command();
        command.args(args);
        self.spawn(command, "cli").output(Duration::from_secs(15))
    }

    /// Every command but `init` is a daemon client: serve the CLI from a
    /// dispatch-off seed daemon until the fixture starts its own owner.
    fn ensure_daemon(&self) {
        let running = |slot: &RefCell<Option<Process>>| {
            slot.borrow_mut()
                .as_mut()
                .is_some_and(|process| process.child.try_wait().expect("poll").is_none())
        };
        if running(&self.owner) || running(&self.seed) {
            return;
        }
        let mut command = self.command();
        command.args(["daemon", "start"]);
        *self.seed.borrow_mut() = Some(self.spawn(command, "seed"));
        wait("seed daemon answers", &[self], || {
            running(&self.seed) && self.raw(&["daemon", "status"]).status.success()
        });
    }

    fn release_seed(&self) {
        if let Some(mut seed) = self.seed.borrow_mut().take() {
            signal_group(seed.child.id(), Signal::SIGTERM);
            let deadline = Instant::now() + Duration::from_secs(5);
            while seed.child.try_wait().expect("poll").is_none() && Instant::now() < deadline {
                thread::sleep(POLL);
            }
        }
    }

    fn ok(&self, args: &[&str]) -> String {
        if args.first() != Some(&"init") {
            self.ensure_daemon();
        }
        let mut command = self.command();
        command.args(args);
        let output = self.spawn(command, "cli").output(Duration::from_secs(15));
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

    fn add_agent(&self, name: &str, body: &str) -> String {
        let script = self.path(&format!("agent-{name}.sh"));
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
            "shared",
        ])["id"]
            .as_str()
            .expect("agent id")
            .into()
    }

    fn task(&self, title: &str, assignee: &str) -> String {
        self.json(&[
            "task",
            "add",
            title,
            "--max-attempts",
            "3",
            "--assignee",
            assignee,
        ])["id"]
            .as_str()
            .expect("task id")
            .into()
    }

    fn task_rows(&self, id: &str) -> Value {
        let mut command = Command::new("/usr/bin/python3");
        command
            .env_clear()
            .args(["-I", "-c", TASK_ROWS])
            .arg(native::data_dir(self.dir.path()).join("orch.db"))
            .arg(id);
        let output = self.spawn(command, "rows").output(Duration::from_secs(15));
        assert!(output.status.success(), "native task read: {output:?}");
        serde_json::from_slice(&output.stdout).expect("native task rows are JSON")
    }

    fn diagnostics(&self) -> String {
        format!("{} at {}", self.name, self.dir.path().display())
    }
}

/// The finish the product's checked reader selects from the spool, if any.
/// Only for the data directory of a stopped daemon.
fn spooled_finish(data: &Path) -> Option<FinishRecordV2> {
    let root = ConfinedDir::open(data).expect("open the fixture data directory");
    let spool = FinishSpool::open(&root).expect("open the finish spool");
    let selected = spool.select().expect("read the finish spool").selected?;
    match selected.finish() {
        StoredFinish::V2(finish) => Some(finish.as_ref().clone()),
        StoredFinish::V3(finish) => Some(finish.facts.clone()),
        StoredFinish::Legacy(_) | StoredFinish::Damaged => None,
    }
}

/// How the failure rule leaves a task. A missing task or status is neither.
fn settled(rows: &Value) -> bool {
    matches!(
        rows["tasks"][0]["status"].as_str(),
        Some("retrying" | "failed")
    )
}

/// Whether `finish` is the unapplied, unsuccessful end of the one leased run of
/// this task, which the next start applies. Any other finish proves nothing.
fn finishes_leased_run(rows: &Value, finish: &FinishRecordV2, task: &str, agent: &str) -> bool {
    let only = |table: &str| match rows[table].as_array().map(Vec::as_slice) {
        Some([row]) => Some(row),
        _ => None,
    };
    let (Some(stored), Some(run), Some(lease)) = (only("tasks"), only("runs"), only("leases"))
    else {
        return false;
    };
    matches!(finish.status, RunStatus::Failed | RunStatus::Cancelled)
        && stored["project_id"] == finish.project.as_str()
        && finish.task == task
        && finish.agent == agent
        && run["id"] == finish.run.as_str()
        && run["agent_id"] == agent
        && run["epoch"] == finish.epoch
        && lease["run_id"] == finish.run.as_str()
        && lease["epoch"] == finish.epoch
        && lease["lineage"] == finish.lineage.as_str()
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.owner.borrow_mut().take();
        self.seed.borrow_mut().take();
        // Adapters start their own process groups; each fixture records its
        // group before doing work.
        for group in text(self.path("adapter-groups"))
            .lines()
            .filter_map(|line| line.trim().parse::<u32>().ok())
        {
            signal_group(group, Signal::SIGKILL);
        }
    }
}

fn wait(label: &str, peers: &[&Peer], mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    loop {
        if predicate() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {label}\n{}",
            peers
                .iter()
                .map(|peer| peer.diagnostics())
                .collect::<Vec<_>>()
                .join("\n")
        );
        thread::sleep(POLL);
    }
}

/// Ignores SIGTERM, so the owner's wind-down sits in its full kill grace.
/// Publishes the PID by rename: the test waits for `started` to exist and
/// then parses it, so it must never be observed empty.
fn slow_ack_body(peer: &Peer) -> String {
    format!(
        "trap '' TERM\necho $$ > {tmp}\nmv {tmp} {}\nwhile [ ! -f {} ]; do sleep 0.04; done\necho effect >> {}",
        quote(&peer.path("started")),
        quote(&peer.path("release")),
        quote(&peer.path("effect")),
        tmp = quote(&peer.path("started.tmp")),
    )
}

fn stop_error_kind(stderr: &str) -> &'static str {
    // Classify the terminal CLI error, ignoring earlier tracing. The native
    // stop renders storage as a debug Option<String> and can combine causes.
    let Some(error) = stderr.trim_end().lines().last() else {
        return "other";
    };
    let Some(error) = error.strip_prefix("  ✕ native stop failed (drain settled: ") else {
        return "other";
    };
    let Some((settled, storage)) = error.split_once(", storage: Some(\"") else {
        return "other";
    };
    let Some((storage, directory)) = storage.rsplit_once("\"), directory free: ") else {
        return "other";
    };
    if !matches!(settled, "true" | "false") || !matches!(directory, "true)" | "false)") {
        return "other";
    }

    match storage {
        "storage_unavailable" => "prune",
        "SQLite worker panicked"
        | "SQLite close worker failed"
        | "SQLite close task did not finish" => "close",
        "staging is stopped" => "staging",
        reason if reason.starts_with("unrecorded run output (") => "output possibly incomplete",
        reason
            if directory == "false)"
                && reason.starts_with("stop incomplete at its bound, still waiting for ")
                && !reason.contains("; unrecorded run output (") =>
        {
            "bound reached"
        }
        _ => "other",
    }
}

#[test]
fn daemon_sigterm_exits_only_after_the_owners_own_shutdown() {
    let controller = Peer::new("race-controller");
    let agent = controller.add_agent("executor", &slow_ack_body(&controller));
    let task = controller.task("slow shutdown under the daemon", &agent);
    let controller_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();

    // The explicit owner: a foreground `serve` is a daemon start with dispatch
    // ON, so it picks the queued task up and runs the TERM-ignoring shell.
    controller.release_seed();
    let mut command = controller.command();
    command.args(["serve", "--listen", &controller_addr.to_string()]);
    let mut daemon = controller.spawn(command, "owner");
    let peers = [&controller];
    wait("running shell under the daemon", &peers, || {
        controller.path("started").exists()
    });
    // The daemon socket and dispatch can start before listener publication.
    // Ignore an absent/stale record and retain the address from this owner.
    let owner_pid = daemon.child.id();
    let mut controller_addr = None;
    wait("current owner publishes listener", &[&controller], || {
        let status = read_json(controller.path(".orchestry/remotes/_listener.json"));
        controller_addr = status["listen_addr"]
            .as_str()
            .and_then(|addr| addr.parse::<SocketAddr>().ok())
            .filter(|addr| addr.port() != 0 && status["pid"] == owner_pid);
        controller_addr.is_some()
    });
    let controller_addr = controller_addr.expect("current owner's bound address");
    let pid = text(controller.path("started"))
        .trim()
        .parse::<i32>()
        .unwrap();

    kill(Pid::from_raw(daemon.child.id() as i32), Signal::SIGTERM).unwrap();
    let started = Instant::now();
    let status = loop {
        if let Some(status) = daemon.child.try_wait().unwrap() {
            break status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(25),
            "daemon SIGTERM did not exit within 25 s"
        );
        thread::sleep(POLL);
    };
    let elapsed = started.elapsed();
    // Read the controller's state at the instant the process is gone, before
    // anything else can tidy it up.
    let lock_left = controller.path(".orchestry/orchestry.lock").exists();
    assert!(!native::lock_is_held(controller.dir.path()));
    let rows_at_exit = controller.task_rows(&task);
    let finish_at_exit = if settled(&rows_at_exit) {
        None
    } else {
        spooled_finish(&native::data_dir(controller.dir.path()))
    };
    assert!(
        status.success(),
        "daemon stop failure: {}",
        stop_error_kind(&text(&daemon.stderr))
    );
    assert!(
        !lock_left,
        "the daemon exited after {elapsed:?} with the owner lock still on disk"
    );
    // The wind-down cannot be quick: the child ignores TERM, so the owner
    // sits in its kill grace. Exiting sooner means the process left while
    // its shutdown was still running.
    assert!(
        elapsed >= MIN_WIND_DOWN,
        "the daemon exited after {elapsed:?}, before its wind-down could finish"
    );
    // The finish of a killed child may still be in the spool at the exit.
    assert!(
        settled(&rows_at_exit)
            || finish_at_exit
                .as_ref()
                .is_some_and(|finish| finishes_leased_run(&rows_at_exit, finish, &task, &agent)),
        "the owner neither settled its task nor spooled its finish"
    );
    // The grace ends with SIGKILL, so the child is gone and never ran on.
    wait("shell killed", &peers, || {
        kill(Pid::from_raw(pid), None).is_err()
    });
    fs::write(controller.path("release"), "go").unwrap();
    thread::sleep(Duration::from_millis(500));
    assert!(
        !controller.path("effect").exists(),
        "the shell produced its effect after the owner killed it"
    );

    drop(TcpListener::bind(controller_addr).expect("daemon listener released"));

    // The next start, with dispatch off, applies whatever was left spooled.
    controller.ensure_daemon();
    assert_eq!(
        controller.json(&["daemon", "status"])["dispatch"]["dispatch_on"],
        false,
        "the restarted daemon dispatches"
    );
    let deadline = Instant::now() + WAIT;
    loop {
        let row = controller.json(&["task", "show", &task]);
        if matches!(row["status"].as_str(), Some("retrying" | "failed")) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "after a dispatch-off restart the task is neither retrying nor failed"
        );
        thread::sleep(POLL);
    }
}
