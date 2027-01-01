//! Binary-level daemon lifecycle (T1b; spec R5, R15, R31, R35, R37; design
//! D3/D12/D13). Every test starts a real `orch daemon start` child on an
//! isolated short socket and judges it by exit status, files and the process
//! table; protocol detail belongs to the in-process harness tests.
//!
//! `orch daemon *` needs no gate or opt-in env since S2a-cli removed the PR 1
//! developmental gate.

mod daemon_support;

use daemon_support::frontends::{Mcp, Watch, mcp_failure, normalize, tree};
use daemon_support::*;
use nix::errno::Errno;
use nix::fcntl::{Flock, FlockArg};
use nix::sys::signal::Signal;
use orch_domain::RunStatus;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::time::Duration;

fn has_tmux() -> bool {
    Command::new("tmux")
        .arg("-V")
        .env_clear()
        .env("PATH", "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin")
        .output()
        .is_ok_and(|out| out.status.success())
}

/// Read the durable owner record that R30 requires a contender to report.
fn native_holder(sandbox: &Sandbox, pid: u32) -> String {
    let lock = native::data_dir(&sandbox.root()).join("orch.lock");
    let holder = fs::read_to_string(lock).expect("native owner lock record");
    let record: serde_json::Value = serde_json::from_str(&holder).expect("owner lock JSON");
    assert_eq!(record["pid"], pid);
    holder
}

// ── two explicit starts race ───────────────────────────────────────────────

/// Release two `orch daemon start` children at the same instant. Returns
/// `(winner, loser)`; the loser has exited with the lock-conflict code.
fn race_two_starts(sandbox: &Sandbox) -> (DaemonChild, DaemonChild) {
    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = ["a", "b"]
        .into_iter()
        .map(|tag| {
            let cmd = sandbox.start_cmd(&[]);
            let err = sandbox.short_dir().join(format!("race-{tag}.err"));
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                DaemonChild::spawn(cmd, err)
            })
        })
        .collect();
    let mut winner = None;
    let mut loser = None;
    for handle in handles {
        let mut child = handle.join().unwrap();
        match child.outcome(READY) {
            Outcome::Ready(_) => {
                assert!(winner.is_none(), "two daemons reached READY");
                winner = Some(child);
            }
            Outcome::Exited(status) => {
                assert_eq!(status.code(), Some(4), "loser: {}", child.stderr());
                assert!(loser.is_none(), "both starts failed");
                loser = Some(child);
            }
        }
    }
    (
        winner.expect("no start won the race"),
        loser.expect("both starts reported READY"),
    )
}

/// Exit is seen through the child's status, not only through EOF on its
/// stdout: a stray process that inherited the pipe write end (the macOS
/// spawn race behind `race_two_starts` flaking under load) must not hide it.
#[test]
fn outcome_reports_exit_while_a_stray_process_holds_the_stdout_pipe() {
    let sandbox = Sandbox::new();
    let mut cmd = Command::new("/bin/sh");
    // The backgrounded `sleep` inherits stdout, so the pipe outlives the shell.
    cmd.args(["-c", "sleep 600 & exit 4"]).process_group(0);
    let mut child = DaemonChild::spawn(cmd, sandbox.short_dir().join("stray.err"));
    match child.outcome(Duration::from_secs(20)) {
        Outcome::Exited(status) => assert_eq!(status.code(), Some(4)),
        Outcome::Ready(line) => panic!("unexpected readiness line: {line}"),
    }
}

#[test]
fn two_explicit_starts_one_owner() {
    for round in 0..3 {
        let sandbox = Sandbox::new();
        sandbox.init_project();
        let (winner, loser) = race_two_starts(&sandbox);
        let holder = native_holder(&sandbox, winner.pid);
        assert!(
            loser
                .stderr()
                .contains(&format!("data directory held by {holder:?}")),
            "round {round}: {}",
            loser.stderr()
        );
        // One listener, owned by the winner; the guard and discovery agree.
        let status = sandbox.status().unwrap();
        assert_eq!(status.pid, winner.pid, "round {round}");
        assert_eq!(sandbox.endpoint_json().unwrap()["pid"], winner.pid);
        assert!(native::lock_is_held(&sandbox.root()));
        assert!(!is_alive(loser.pid), "the loser must have exited");
    }
}

#[test]
fn two_explicit_starts_over_a_stale_socket_still_one_owner() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    // A crashed predecessor left a socket inode behind: bound, then dropped.
    drop(UnixListener::bind(sandbox.socket()).unwrap());
    fs::set_permissions(
        sandbox.socket(),
        std::os::unix::fs::PermissionsExt::from_mode(0o600),
    )
    .unwrap();
    let (winner, loser) = race_two_starts(&sandbox);
    let holder = native_holder(&sandbox, winner.pid);
    assert!(
        loser
            .stderr()
            .contains(&format!("data directory held by {holder:?}")),
        "{}",
        loser.stderr()
    );
    assert_eq!(sandbox.status().unwrap().pid, winner.pid);
}

#[test]
fn second_start_while_running_names_the_owner_and_changes_nothing() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let owner = start_ready(&sandbox, &[], "owner");
    let status = sandbox.status().expect("owner status before second start");
    let record = native::endpoint_record(&sandbox.root());
    let lock = native::data_dir(&sandbox.root()).join("orch.lock");
    let holder = fs::read_to_string(&lock).expect("native owner lock record");
    let holder_record: serde_json::Value = serde_json::from_str(&holder).expect("owner lock JSON");
    assert_eq!(holder_record["pid"], owner.pid);
    assert!(native::lock_is_held(&sandbox.root()));
    let before = (
        fs::metadata(sandbox.socket()).expect("owner socket").ino(),
        fs::read(&record).expect("owner endpoint record"),
    );
    let out = sandbox.run(&["daemon", "start"]);
    assert_eq!(out.status.code(), Some(4), "{}", text(&out.stderr));
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains(&format!("data directory held by {holder:?}")),
        "{stderr}"
    );
    let after = (
        fs::metadata(sandbox.socket()).expect("owner socket").ino(),
        fs::read(&record).expect("owner endpoint record"),
    );
    assert_eq!(before, after, "the loser touched the owner's endpoint");
    let after = sandbox.status().expect("owner status after refusal");
    assert_eq!(after.pid, owner.pid);
    assert_eq!(
        (after.pid, after.instance, after.socket),
        (status.pid, status.instance, status.socket)
    );
    assert_eq!(
        fs::read_to_string(&lock).expect("owner lock record"),
        holder
    );
    assert!(
        native::lock_is_held(&sandbox.root()),
        "owner lost its data lock"
    );
}

// ── ownership is not time-based ───────────────────────────────────────────

fn touch_ancient(path: &std::path::Path) {
    let out = Command::new("/usr/bin/touch")
        .args(["-t", "200001010000"])
        .arg(path)
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(fs::metadata(path).unwrap().mtime() < 1_000_000_000);
}

#[test]
fn live_owner_old_mtime_not_evicted() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let owner = start_ready(&sandbox, &[], "owner");
    let lock = native::data_dir(&sandbox.root()).join("orch.lock");
    touch_ancient(&lock);
    let inode = fs::metadata(&lock).expect("native lock metadata").ino();
    let holder = native_holder(&sandbox, owner.pid);

    let out = sandbox.run(&["daemon", "start"]);
    assert_eq!(out.status.code(), Some(4), "{}", text(&out.stderr));
    assert!(text(&out.stderr).contains(&format!("data directory held by {holder:?}")));
    assert_eq!(
        fs::metadata(&lock).expect("native lock metadata").ino(),
        inode,
        "lock replaced"
    );
    assert_eq!(native_holder(&sandbox, owner.pid), holder);
    assert!(native::lock_is_held(&sandbox.root()));
    assert_eq!(sandbox.status().unwrap().pid, owner.pid);
}

#[test]
fn live_legacy_pid_with_ancient_mtime_blocks_start_and_is_not_removed() {
    let sandbox = Sandbox::new();
    let file_orch = file_reference(&sandbox);
    // A live non-daemon process (a v0.13 `run --watch` stand-in) holds the
    // legacy PID lock, long stale by mtime.
    let mut holder = Command::new("/bin/sleep")
        .arg("120")
        .env_clear()
        .spawn()
        .expect("start the legacy PID holder");
    let _reap = KillOnDrop(holder.id());
    let lock = sandbox.state_dir().join("orchestry.lock");
    fs::write(&lock, holder.id().to_string()).expect("write the live PID");
    touch_ancient(&lock);

    let out = output_with_deadline(file_orch(&["daemon", "start", "--dispatch", "off"]), CALL);
    assert_eq!(out.status.code(), Some(4), "{}", text(&out.stderr));
    assert!(
        text(&out.stderr).contains(&format!("held by live PID {}", holder.id())),
        "{}",
        text(&out.stderr)
    );
    assert_eq!(
        fs::read_to_string(&lock).expect("read the live PID"),
        holder.id().to_string()
    );
    assert!(
        holder.try_wait().expect("check the PID holder").is_none(),
        "holder was killed"
    );
    assert!(!sandbox.socket().exists());
    assert!(!sandbox.state_dir().join("daemon.json").exists());
    let _ = holder.kill();
    let _ = holder.wait();
}

#[test]
fn dead_legacy_pid_does_not_block_start_and_is_replaced() {
    let sandbox = Sandbox::new();
    let file_orch = file_reference(&sandbox);
    let mut gone = Command::new("/usr/bin/true")
        .env_clear()
        .spawn()
        .expect("start the short-lived PID holder");
    let dead = gone.id();
    gone.wait().expect("reap the short-lived PID holder");
    let lock = sandbox.state_dir().join("orchestry.lock");
    fs::write(&lock, dead.to_string()).expect("write the dead PID");
    let mut daemon = DaemonChild::spawn(
        file_orch(&["daemon", "start", "--dispatch", "off"]),
        sandbox.short_dir().join("file-owner.err"),
    );
    daemon.expect_ready(&sandbox.socket());
    let status = output_with_deadline(file_orch(&["--json", "daemon", "status"]), CALL);
    assert!(status.status.success(), "{}", text(&status.stderr));
    let status: serde_json::Value =
        serde_json::from_slice(&status.stdout).expect("file daemon status");
    assert_eq!(status["pid"], daemon.pid);
    assert_eq!(
        fs::read_to_string(&lock)
            .expect("read the new owner PID")
            .trim(),
        daemon.pid.to_string()
    );
    let stop = output_with_deadline(file_orch(&["daemon", "stop"]), CALL);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    assert_eq!(daemon.wait_exit(READY).code(), Some(0));
}

/// Hosted CI supplies the binary built from the pinned v1.0.0 reference.
fn file_reference(sandbox: &Sandbox) -> impl Fn(&[&str]) -> Command + '_ {
    switch_fixture::require_hosted_ci();
    let binary = std::env::var_os("ORCH_E791_FILE_BIN").expect("hosted v1.0.0 reference binary");
    let binary = std::path::PathBuf::from(binary);
    assert!(
        binary.is_absolute() && binary.is_file(),
        "invalid file reference binary"
    );
    let orch = move |args: &[&str]| {
        let mut cmd = orch_command_with(
            &binary,
            &sandbox.root(),
            &sandbox.socket(),
            sandbox.short_dir(),
        );
        cmd.args(args);
        cmd
    };
    let mut init = orch(&["init", "--name", "proj", "--adapter", "shell"]);
    init.env("GIT_AUTHOR_NAME", "Bootstrap Test")
        .env("GIT_AUTHOR_EMAIL", "bootstrap@example.invalid")
        .env("GIT_COMMITTER_NAME", "Bootstrap Test")
        .env("GIT_COMMITTER_EMAIL", "bootstrap@example.invalid");
    let out = output_with_deadline(init, CALL);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(sandbox.state_dir().join("config.yml").is_file());
    assert!(!sandbox.root().join(".orch-project").exists());
    orch
}

#[derive(Debug, PartialEq, Eq)]
struct LockSnapshot {
    bytes: Vec<u8>,
    inode: u64,
    mode: u32,
    modified: (i64, i64),
    changed: (i64, i64),
}

fn lock_snapshot(path: &std::path::Path) -> LockSnapshot {
    let bytes = fs::read(path).expect("read lock bytes");
    let metadata = fs::symlink_metadata(path).expect("read lock metadata");
    LockSnapshot {
        bytes,
        inode: metadata.ino(),
        mode: metadata.mode(),
        modified: (metadata.mtime(), metadata.mtime_nsec()),
        changed: (metadata.ctime(), metadata.ctime_nsec()),
    }
}

fn write_legacy_lock(path: &std::path::Path) {
    fs::write(path, b"2147483647\n").expect("write invented legacy lock");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("set legacy lock mode");
    touch_ancient(path);
}

#[test]
fn native_start_refuses_a_held_legacy_owner_lock_without_changing_it() {
    switch_fixture::require_hosted_ci();
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let legacy = sandbox.state_dir().join(".daemon-owner.lock");
    write_legacy_lock(&legacy);
    let owner = Flock::lock(
        fs::File::open(&legacy).expect("open legacy owner lock"),
        FlockArg::LockExclusiveNonblock,
    )
    .expect("hold the legacy owner lock");
    let before = lock_snapshot(&legacy);
    let native_lock = native::data_dir(&sandbox.root()).join("orch.lock");
    let native_before = lock_snapshot(&native_lock);

    let out = output_with_deadline(sandbox.start_cmd(&["--dispatch", "off"]), CALL);
    assert_eq!(out.status.code(), Some(4), "{}", text(&out.stderr));
    assert!(text(&out.stderr).contains("legacy daemon holds the project owner lock"));
    assert!(!text(&out.stdout).contains("listening "));
    assert!(!sandbox.socket().exists());
    assert!(!sandbox.endpoint_record().exists());
    assert_eq!(lock_snapshot(&legacy), before);
    assert_eq!(lock_snapshot(&native_lock), native_before);
    assert!(!native::lock_is_held(&sandbox.root()));
    let contender = fs::File::open(&legacy).expect("open independent legacy contender");
    assert!(matches!(
        Flock::lock(contender, FlockArg::LockExclusiveNonblock),
        Err((_, Errno::EWOULDBLOCK))
    ));
    drop(owner);
    let contender = fs::File::open(&legacy).expect("reopen legacy contender after release");
    let _released = Flock::lock(contender, FlockArg::LockExclusiveNonblock)
        .expect("legacy owner released its lock");
}

#[test]
fn native_start_preserves_an_unheld_legacy_pid_file() {
    switch_fixture::require_hosted_ci();
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let legacy = sandbox.state_dir().join("orchestry.lock");
    write_legacy_lock(&legacy);
    let before = lock_snapshot(&legacy);
    let legacy_owner = sandbox.state_dir().join(".daemon-owner.lock");
    assert!(!legacy_owner.exists());

    let mut daemon = start_ready(&sandbox, &["--dispatch", "off"], "native-owner");
    native_holder(&sandbox, daemon.pid);
    let endpoint = sandbox.endpoint_json().expect("native endpoint record");
    assert_eq!(endpoint["pid"], daemon.pid);
    assert!(native::lock_is_held(&sandbox.root()));
    assert_eq!(lock_snapshot(&legacy), before);
    assert!(!legacy_owner.exists());

    let stop = sandbox.run(&["daemon", "stop"]);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    assert_eq!(daemon.wait_exit(READY).code(), Some(0));
    assert!(!native::lock_is_held(&sandbox.root()));
    assert!(!sandbox.socket().exists());
    assert!(!sandbox.endpoint_record().exists());
    assert_eq!(lock_snapshot(&legacy), before);
    assert!(!legacy_owner.exists());
}

// ── signals ────────────────────────────────────────────────────────────────

/// SIGTERM, SIGINT and SIGHUP all stop a foreground daemon cleanly: the
/// running agent is killed, its run is cancelled, the retry path owns the
/// task, only the daemon's own endpoint files go and the project can be
/// started again at once (guard and PID lock released).
fn signals_reconcile_and_release(sig: Signal) {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (_agent, task) = sandbox.seed_sleeper();
    let mut daemon = start_ready(&sandbox, &["--dispatch", "on"], "owner");
    let agent_pid = wait_for(READY, "the dispatched agent", || {
        sandbox.native_running_pid(&task)
    });
    let _reap = KillOnDrop(agent_pid);
    let run_id = sandbox.running_run_id(&task).expect("dispatched run ID");
    assert!(is_alive(agent_pid));
    assert!(native::lock_is_held(&sandbox.root()));

    daemon.signal(sig);
    let status = daemon.wait_exit(READY);
    assert_eq!(status.code(), Some(0), "{sig:?}: {}", daemon.stderr());

    wait_dead(agent_pid, "the agent stand-in to be killed");
    assert!(!sandbox.socket().exists(), "own socket left behind");
    assert!(!sandbox.endpoint_record().exists());
    assert!(!native::lock_is_held(&sandbox.root()));
    let successor = start_ready(&sandbox, &["--dispatch", "off"], "successor");
    assert_ne!(successor.pid, daemon.pid);
    assert_eq!(
        sandbox.native_run_status(&run_id),
        Some(RunStatus::Cancelled)
    );
    assert!(
        sandbox
            .runs(None)
            .iter()
            .all(|run| run.status != RunStatus::Running),
        "the run is still recorded as running"
    );
}

#[test]
fn signals_reconcile_and_release_sigterm() {
    signals_reconcile_and_release(Signal::SIGTERM);
}
#[test]
fn signals_reconcile_and_release_sigint() {
    signals_reconcile_and_release(Signal::SIGINT);
}
#[test]
fn foreground_sighup_stops() {
    signals_reconcile_and_release(Signal::SIGHUP);
}

#[test]
fn daemon_stop_command_ends_the_process_and_releases_the_project() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (_agent, task) = sandbox.seed_sleeper();
    let mut daemon = start_ready(&sandbox, &["--dispatch", "on"], "owner");
    let agent_pid = wait_for(READY, "the dispatched agent", || {
        sandbox.native_running_pid(&task)
    });
    let _reap = KillOnDrop(agent_pid);
    assert!(native::lock_is_held(&sandbox.root()));

    let out = sandbox.run(&["daemon", "stop"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        daemon.wait_exit(READY).code(),
        Some(0),
        "{}",
        daemon.stderr()
    );
    wait_dead(agent_pid, "the agent stand-in");
    assert!(!sandbox.socket().exists());
    assert!(!sandbox.endpoint_record().exists());
    assert!(!native::lock_is_held(&sandbox.root()));
}

// ── crash → NoDaemon → explicit restart ───────────────────────────────────

/// Read the stopped owner's state without opening SQLite or recovering its WAL.
fn stopped_native_state(sandbox: &Sandbox) -> (Vec<u8>, Option<Vec<u8>>) {
    let data = native::data_dir(&sandbox.root());
    let database = fs::read(data.join("orch.db")).expect("fixture database bytes");
    let wal = match fs::read(data.join("orch.db-wal")) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("cannot read fixture WAL: {error}"),
    };
    (database, wal)
}

#[test]
fn crash_requires_explicit_start() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (_agent, task) = sandbox.seed_sleeper();
    let mut daemon = start_ready(&sandbox, &["--dispatch", "on"], "first");
    let agent_pid = wait_for(READY, "the dispatched agent", || {
        sandbox.native_running_pid(&task)
    });
    let _reap = KillOnDrop(agent_pid);
    let run_id = sandbox.running_run_id(&task).expect("dispatched run ID");
    let first_pid = daemon.pid;

    daemon.crash();

    // SIGKILL runs no cleanup: the evidence of the crash is all still there.
    let socket_ino = fs::metadata(sandbox.socket()).unwrap().ino();
    let discovery = fs::read(sandbox.endpoint_record()).expect("stale native endpoint record");
    let state = stopped_native_state(&sandbox);

    // Every control verb reports "no daemon" (exit 7) and repairs nothing.
    for args in [
        vec!["daemon", "status"],
        vec!["daemon", "stop"],
        vec!["daemon", "dispatch", "on"],
    ] {
        let mut cmd = sandbox.orch();
        cmd.args(&args);
        let out = output_with_deadline(cmd, CALL);
        assert_eq!(
            out.status.code(),
            Some(7),
            "{args:?}: {}",
            text(&out.stderr)
        );
        assert!(
            text(&out.stderr).contains("No orch daemon is running for"),
            "{}",
            text(&out.stderr)
        );
        assert!(text(&out.stderr).contains("Start it with: orch daemon start"));
    }
    assert_eq!(fs::metadata(sandbox.socket()).unwrap().ino(), socket_ino);
    assert_eq!(
        fs::read(sandbox.endpoint_record()).expect("stale native endpoint record"),
        discovery,
        "a client rewrote the endpoint record"
    );
    assert_eq!(
        stopped_native_state(&sandbox),
        state,
        "a client changed daemon-owned state"
    );
    // Nothing restarted it: the recorded owner is still the dead one.
    assert_eq!(
        sandbox.endpoint_json().expect("native endpoint record")["pid"],
        first_pid
    );
    assert!(!is_alive(first_pid));

    // Explicit restart: replaces the stale endpoint and recovers per D13. The
    // crashed daemon's agent is still alive, so its recorded entry is kept
    // (live local entries retain their recovery reservation).
    let mut second = start_ready(&sandbox, &[], "second");
    assert_ne!(second.pid, first_pid);
    assert_eq!(
        sandbox.endpoint_json().expect("native endpoint record")["pid"],
        second.pid
    );
    assert!(is_alive(agent_pid), "startup killed a live recorded agent");
    assert_eq!(sandbox.native_running_pid(&task), Some(agent_pid));
    let runs = sandbox.runs(None);
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].id, run_id);
    assert_eq!(runs[0].status, RunStatus::Running);
    // The new owner now owns that agent: an explicit stop reaps it.
    let out = sandbox.run(&["daemon", "stop"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(second.wait_exit(READY).code(), Some(0));
    wait_dead(agent_pid, "the adopted agent stand-in after stop");
    // Read the settled row without starting a third daemon: startup recovery
    // could otherwise cancel a run that the second daemon failed to settle.
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    let data = DataDir::acquire_existing(
        &native::data_dir(&sandbox.root()),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "crash recovery fixture".into(),
        },
    )
    .expect("the stopped daemon released its data lock");
    let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open stopped fixture read-only");
    let status: String = reader
        .query_row(
            "SELECT status FROM runs WHERE id = ?1 AND id_form = 0",
            [run_id.as_str()],
            |row| row.get(0),
        )
        .expect("read the stopped fixture's run status");
    assert_eq!(status, "cancelled");
}

#[test]
fn restart_after_crash_cancels_runs_whose_agent_died_with_the_daemon() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (_agent, task) = sandbox.seed_sleeper();
    let mut daemon = start_ready(&sandbox, &["--dispatch", "on"], "first");
    let agent_pid = wait_for(READY, "the dispatched agent", || {
        sandbox.native_running_pid(&task)
    });
    let run_id = sandbox.running_run_id(&task).expect("dispatched run ID");
    daemon.crash();
    force_kill(agent_pid);
    wait_dead(agent_pid, "the agent stand-in");

    // Recovery runs with dispatch explicitly off.
    let second = start_ready(&sandbox, &["--dispatch", "off"], "second");
    assert!(!sandbox.status().unwrap().dispatch.dispatch_on);
    assert_eq!(
        sandbox.native_run_status(&run_id),
        Some(RunStatus::Cancelled)
    );
    assert!(
        sandbox
            .runs(None)
            .iter()
            .all(|run| run.status != RunStatus::Running)
    );
    assert!(is_alive(second.pid));
}

// ── kill -9 mid-run: every client reports it, nothing restarts (T2a) ──────

/// The central text every client prints when the owner is gone.
fn assert_no_daemon_text(who: &str, stderr: &str, root: &std::path::Path) {
    let seen = normalize(stderr);
    assert!(
        seen.contains(&format!(
            "No orch daemon is running for {} (",
            root.display()
        )),
        "{who}: {stderr}"
    );
    assert!(
        seen.contains("Start it with: orch daemon start"),
        "{who}: {stderr}"
    );
}

#[test]
fn daemon_killed_mid_run_next_cli_read_write_and_mcp_call_report_no_daemon_and_nothing_restarts() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let marker = sandbox.short_dir().join("agent-started");
    let quoted_marker = marker
        .to_str()
        .expect("shell fixture path is UTF-8")
        .replace('\'', "'\\''");
    let command = format!("printf '%s\\n' \"$$\" > '{quoted_marker}' && exec /bin/sleep 120");
    let (_agent, task) = sandbox.seed_agent_task("sleeper", &command, "long job");
    let mut daemon = start_ready(&sandbox, &["--dispatch", "on"], "first");
    let agent_pid = wait_for(READY, "the dispatched agent", || {
        sandbox.native_running_pid(&task)
    });
    let _reap = KillOnDrop(agent_pid);
    // A Running row can name the still-held bootstrap. The payload writes
    // the marker and execs the sleeper in the same PID.
    let sleep = canonical(std::path::Path::new("/bin/sleep"));
    let started_pid = wait_for(READY, "the released payload's start marker", || {
        runs(agent_pid, &sleep).then(|| {
            fs::read_to_string(&marker)
                .expect("released payload wrote its marker")
                .trim()
                .parse::<u32>()
                .expect("payload marker contains its PID")
        })
    });
    assert_eq!(
        started_pid, agent_pid,
        "payload PID matches the Running row"
    );
    assert!(is_alive(agent_pid), "released payload before owner SIGKILL");
    let dead_owner = daemon.pid;

    daemon.crash();
    assert!(
        runs(agent_pid, &sleep),
        "released payload died on owner SIGKILL before any client ran"
    );

    // From here on the process table and the tree must not move except by
    // an explicit owner act: take the baseline after the kill.
    let watch = Watch::begin();
    let before = tree(&sandbox.root());
    let discovery = fs::read(sandbox.endpoint_record()).expect("stale endpoint record");
    let state = stopped_native_state(&sandbox);
    let root = sandbox.root();
    let mut cli_pids = Vec::new();
    for args in [
        vec!["task", "list"],
        vec!["task", "show", task.as_str()],
        vec!["status"],
        vec!["task", "add", "added while the owner was down"],
        vec!["task", "cancel", task.as_str()],
    ] {
        let mut cmd = sandbox.orch();
        cmd.args(&args);
        let (out, pid) = output_and_pid(cmd, CALL);
        assert_eq!(
            out.status.code(),
            Some(7),
            "{args:?}: {}",
            text(&out.stderr)
        );
        assert!(
            out.stdout.is_empty(),
            "{args:?} wrote: {}",
            text(&out.stdout)
        );
        assert_no_daemon_text(&format!("{args:?}"), &text(&out.stderr), &root);
        cli_pids.push(pid);
    }

    let mut mcp = Mcp::spawn(sandbox.orch(), &[]);
    let response = mcp.initialize();
    let failure = mcp_failure("mcp initialize", &response);
    assert_no_daemon_text("mcp initialize", &failure, &root);
    assert_eq!(mcp.finish(), Some(0));

    // Nothing started anything, repaired anything, or wrote anything.
    assert!(
        watch.new_orch_of(&sandbox).is_empty(),
        "{:?}",
        watch.new_orch_of(&sandbox)
    );
    assert!(cli_pids.iter().all(|pid| process_group_empty(*pid)));
    assert_eq!(
        tree(&sandbox.root()),
        before,
        "a client changed the project"
    );
    assert_eq!(
        stopped_native_state(&sandbox),
        state,
        "a client changed daemon-owned state"
    );
    assert_eq!(
        fs::read(sandbox.endpoint_record()).expect("stale endpoint record after clients"),
        discovery,
        "a client changed the endpoint record"
    );
    assert_eq!(sandbox.endpoint_json().unwrap()["pid"], dead_owner);
    assert!(!is_alive(dead_owner));
    assert!(is_alive(agent_pid), "a client touched the orphaned agent");
    assert!(
        runs(agent_pid, &sleep),
        "the released payload disappeared during the CLI and MCP calls"
    );
    assert_eq!(
        fs::read_to_string(&marker).expect("payload marker after clients"),
        format!("{agent_pid}\n"),
        "the payload marker changed during the CLI and MCP calls"
    );
}

#[test]
fn explicit_restart_after_a_kill_lets_every_client_read_the_reconciled_run() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (_agent, task) = sandbox.seed_sleeper();
    let mut daemon = start_ready(&sandbox, &["--dispatch", "on"], "first");
    let agent_pid = wait_for(READY, "the dispatched agent", || {
        sandbox.native_running_pid(&task)
    });
    let run_id = sandbox.running_run_id(&task).expect("dispatched run ID");
    daemon.crash();
    force_kill(agent_pid);
    wait_dead(agent_pid, "the agent stand-in");
    let task_status = |sandbox: &Sandbox| {
        let out = sandbox.run(&["task", "show", &task, "--json"]);
        (
            out.status.code(),
            serde_json::from_slice::<serde_json::Value>(&out.stdout)
                .map(|task| task["status"].as_str().unwrap_or_default().to_owned())
                .unwrap_or_default(),
        )
    };
    // Down: the client cannot answer, so it cannot show a stale "in_progress".
    assert_eq!(task_status(&sandbox).0, Some(7));

    let second = start_ready(&sandbox, &["--dispatch", "off"], "second");

    // Reconciled by the explicit start, visible to a client call.
    assert_eq!(task_status(&sandbox), (Some(0), "cancelled".to_owned()));
    assert_eq!(
        sandbox.native_run_status(&run_id),
        Some(RunStatus::Cancelled)
    );
    let status = sandbox.status().unwrap();
    assert_eq!(status.pid, second.pid);
    assert!(
        !status.dispatch.dispatch_on,
        "the explicit dispatch-off restart resumed dispatch"
    );
    let out = sandbox.run(&["--json", "status"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(
        !sandbox.run(&["task", "list"]).stdout.is_empty(),
        "the restarted daemon serves reads"
    );
}

// ── stale / hostile socket paths ──────────────────────────────────────────

#[test]
fn stale_socket_is_replaced_on_start() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    drop(UnixListener::bind(sandbox.socket()).unwrap());
    assert!(sandbox.socket().exists());
    let daemon = start_ready(&sandbox, &[], "owner");
    assert_eq!(sandbox.status().unwrap().pid, daemon.pid);
    let mode = fs::metadata(sandbox.socket()).unwrap().mode() & 0o777;
    assert_eq!(mode, 0o600, "the replacement socket must be owner-only");
}

#[test]
fn start_refuses_a_regular_file_at_the_socket_path_and_leaves_it() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    fs::write(sandbox.socket(), "precious").unwrap();
    let out = sandbox.run(&["daemon", "start"]);
    assert_ne!(out.status.code(), Some(0), "{}", text(&out.stdout));
    assert!(!text(&out.stdout).contains("listening"));
    assert_eq!(fs::read_to_string(sandbox.socket()).unwrap(), "precious");
    assert!(!sandbox.endpoint_record().exists());
}

#[test]
fn start_refuses_a_symlink_at_the_socket_path_and_leaves_it() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let target = sandbox.short_dir().join("target");
    fs::write(&target, "target").unwrap();
    std::os::unix::fs::symlink(&target, sandbox.socket()).unwrap();
    let out = sandbox.run(&["daemon", "start"]);
    assert_ne!(out.status.code(), Some(0), "{}", text(&out.stdout));
    assert!(!text(&out.stdout).contains("listening"));
    assert!(
        fs::symlink_metadata(sandbox.socket())
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read_to_string(&target).unwrap(), "target");
}

#[test]
fn start_refuses_a_live_foreign_listener_at_the_socket_path_and_leaves_it() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let listener = UnixListener::bind(sandbox.socket()).unwrap();
    let ino = fs::metadata(sandbox.socket()).unwrap().ino();
    let out = sandbox.run(&["daemon", "start"]);
    assert_ne!(out.status.code(), Some(0), "{}", text(&out.stdout));
    assert!(!text(&out.stdout).contains("listening"));
    assert_eq!(fs::metadata(sandbox.socket()).unwrap().ino(), ino);
    drop(listener);
}

// ── agent context ──────────────────────────────────────────────────────────

#[test]
fn agent_context_cannot_start_daemon() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    // Every start spelling PR 1 has: bare, detached, dispatch-on.
    for identity in ["ORCH_TASK_ID", "ORCH_AGENT_ID"] {
        for extra in [vec![], vec!["--detach"], vec!["--dispatch", "on"]] {
            let mut cmd = sandbox.start_cmd(&extra);
            cmd.env(identity, "t-1");
            let out = output_with_deadline(cmd, CALL);
            assert_eq!(out.status.code(), Some(2), "{identity} {extra:?}");
            assert!(
                text(&out.stderr).contains(orch_proto::error::START_REFUSED_IN_AGENT_CONTEXT),
                "{}",
                text(&out.stderr)
            );
        }
    }
    assert!(!sandbox.socket().exists());
    assert!(!sandbox.endpoint_record().exists());
    assert!(!sandbox.state_dir().join(".daemon-owner.lock").exists());
    assert!(!sandbox.state_dir().join("orchestry.lock").exists());
}

#[test]
fn agent_context_with_from_agent_override_starts() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let mut cmd = sandbox.start_cmd(&["--from-agent"]);
    cmd.env("ORCH_TASK_ID", "t-1");
    let mut daemon = DaemonChild::spawn(cmd, sandbox.short_dir().join("agent.err"));
    daemon.expect_ready(&sandbox.socket());
}

// ── detach ─────────────────────────────────────────────────────────────────

/// The detached daemon's pid, from the discovery file; kills it on drop.
struct DetachedOwner(Sandbox, u32);
impl Drop for DetachedOwner {
    fn drop(&mut self) {
        force_kill(self.1);
    }
}

#[test]
fn detach_reports_ready_then_runs_in_its_own_session() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let out = sandbox.run(&["daemon", "start", "--detach"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(
        text(&out.stdout).contains(&format!("listening {}", sandbox.socket().display())),
        "{}",
        text(&out.stdout)
    );
    let pid = u32::try_from(sandbox.endpoint_json().unwrap()["pid"].as_u64().unwrap()).unwrap();
    let owner = DetachedOwner(sandbox, pid);
    let sandbox = &owner.0;
    assert_eq!(sandbox.status().unwrap().pid, pid);
    let table = process_table();
    let me = table.iter().find(|p| p.pid == pid).unwrap();
    assert_eq!(me.pgid, pid, "the detached daemon leads its own group");
    assert_ne!(me.ppid, std::process::id(), "reparented away from the test");
    let log = sandbox.state_dir().join("daemon.log");
    assert_eq!(fs::metadata(&log).unwrap().mode() & 0o777, 0o600);

    let stop = sandbox.run(&["daemon", "stop"]);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    wait_dead(pid, "the detached daemon");
}

#[test]
fn detach_failure_is_the_parents_failure() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let owner = start_ready(&sandbox, &[], "owner");
    let out = sandbox.run(&["daemon", "start", "--detach"]);
    assert_eq!(out.status.code(), Some(4), "{}", text(&out.stderr));
    // The child's own refusal is in the private log; the parent may also
    // echo its tail.
    let log = fs::read_to_string(sandbox.state_dir().join("daemon.log")).unwrap_or_default();
    let holder = native_holder(&sandbox, owner.pid);
    let needle = format!("data directory held by {holder:?}");
    assert!(
        log.contains(&needle) || text(&out.stderr).contains(&needle),
        "stderr: {} log: {log}",
        text(&out.stderr)
    );
    assert_eq!(sandbox.status().unwrap().pid, owner.pid);
}

#[test]
fn native_detach_reports_the_applied_dispatch_setting() {
    for (mode, enabled) in [("off", false), ("on", true)] {
        let sandbox = Sandbox::new();
        sandbox.init_project();
        let start = sandbox.start_cmd(&["--detach", "--dispatch", mode]);
        let out = output_with_deadline(start, READY);
        assert!(
            out.status.success(),
            "dispatch {mode}: {}",
            text(&out.stderr)
        );
        let record = sandbox.endpoint_json().expect("native discovery record");
        let pid =
            u32::try_from(record["pid"].as_u64().expect("detached pid")).expect("pid fits u32");
        let owner = DetachedOwner(sandbox, pid);
        let stdout = text(&out.stdout);
        let lines: Vec<_> = stdout.lines().collect();
        assert_eq!(
            lines,
            [
                format!("listening {}", owner.0.socket().display()),
                format!("dispatch {mode} (override)"),
                format!("log {}", owner.0.state_dir().join("daemon.log").display()),
            ]
        );
        let status = owner.0.status().expect("confirmed owner answers status");
        assert_eq!(status.pid, pid);
        assert_eq!(
            status.instance,
            record["instance"].as_str().expect("discovery instance")
        );
        assert_eq!(status.dispatch.dispatch_on, enabled);
        assert!(status.running_tasks.is_empty(), "empty synthetic project");
        stop_detached(&owner);
        assert!(!owner.0.endpoint_record().exists());
        assert!(!owner.0.socket().exists());
        assert!(!native::lock_is_held(&owner.0.root()));
    }
}

const LOG_CAP: u64 = 10 * 1024 * 1024;

/// A file of `len` bytes, mode 0600: a log left by an earlier daemon.
fn preseed_log(path: &std::path::Path, len: u64) {
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .unwrap()
        .set_len(len)
        .unwrap();
}

/// Start detached at debug level, send `calls` status requests on one
/// session, and return the owner (stopped by the caller).
fn detached_status_burst(sandbox: Sandbox, calls: usize) -> DetachedOwner {
    let mut start = sandbox.start_cmd(&["--detach"]);
    start.env("RUST_LOG", "orch_daemon=debug");
    let out = output_with_deadline(start, READY);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let record = sandbox.endpoint_json().expect("detached endpoint record");
    let pid = u32::try_from(record["pid"].as_u64().expect("detached pid")).expect("pid fits u32");
    let owner = DetachedOwner(sandbox, pid);
    native::with_client(&owner.0.root(), &owner.0.socket(), async |client| {
        for _ in 0..calls {
            client
                .daemon_status()
                .await
                .expect("detached daemon status reply");
        }
    });
    owner
}

fn stop_detached(owner: &DetachedOwner) {
    let stop = owner.0.run(&["daemon", "stop"]);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    wait_dead(owner.1, "the detached daemon");
}

fn size(path: &std::path::Path) -> u64 {
    fs::metadata(path).unwrap().len()
}

/// R20/R35: the detached log is capped as it is written, not by a periodic
/// check. Both files start just under 10 MiB; a burst of debug-level status
/// calls crosses the cap within seconds, and neither file may pass it.
#[test]
fn detached_log_stays_capped_under_live_writes() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let log = sandbox.state_dir().join("daemon.log");
    let backup = sandbox.state_dir().join("daemon.log.1");
    preseed_log(&log, LOG_CAP - 4096);
    preseed_log(&backup, LOG_CAP - 4096);

    let owner = detached_status_burst(sandbox, 1000);
    let (current, old) = (size(&log), size(&backup));
    assert!(current <= LOG_CAP, "daemon.log is {current} bytes");
    assert!(old <= LOG_CAP, "daemon.log.1 is {old} bytes");
    assert!(current < LOG_CAP / 2, "the burst must have rotated the log");
    for path in [&log, &backup] {
        assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, 0o600);
    }
    stop_detached(&owner);
    assert!(size(&log) <= LOG_CAP && size(&backup) <= LOG_CAP);
}

/// A rotation that cannot happen drops output with one fixed notice instead
/// of growing the log; the daemon keeps serving.
#[test]
fn detached_log_failed_rotation_stays_capped_and_says_so() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let log = sandbox.state_dir().join("daemon.log");
    preseed_log(&log, LOG_CAP - 4096);
    // rename(2) cannot replace a non-empty directory.
    let backup = sandbox.state_dir().join("daemon.log.1");
    fs::create_dir(&backup).unwrap();
    fs::write(backup.join("keep"), b"").unwrap();

    let owner = detached_status_burst(sandbox, 1000);
    assert!(size(&log) <= LOG_CAP, "daemon.log is {} bytes", size(&log));
    let tail = {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = fs::File::open(&log).unwrap();
        file.seek(SeekFrom::End(-8192)).unwrap();
        let mut tail = Vec::new();
        file.read_to_end(&mut tail).unwrap();
        text(&tail)
    };
    assert_eq!(
        tail.matches("orch daemon: cannot rotate daemon.log")
            .count(),
        1,
        "{tail}"
    );
    assert_eq!(owner.0.status().unwrap().pid, owner.1);
    stop_detached(&owner);
    assert!(size(&log) <= LOG_CAP);
}

// ── terminal hang-up (tmux) ───────────────────────────────────────────────

struct Tmux {
    sandbox: Sandbox,
    name: String,
}
impl Tmux {
    fn new(sandbox: Sandbox) -> Tmux {
        let name = format!("odl{}", std::process::id());
        Tmux { sandbox, name }
    }
    fn cmd(&self) -> Command {
        let mut cmd = Command::new("tmux");
        cmd.env_clear()
            .env("PATH", "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin")
            .env("TMUX_TMPDIR", self.sandbox.short_dir())
            .env("SHELL", "/bin/sh")
            .env("TERM", "xterm-256color")
            .args(["-L", &self.name, "-f", "/dev/null"]);
        cmd
    }
    fn run(&self, args: &[&str]) {
        let out = output_with_deadline(
            {
                let mut cmd = self.cmd();
                cmd.args(args);
                cmd
            },
            CALL,
        );
        assert!(out.status.success(), "tmux {args:?}: {}", text(&out.stderr));
    }
    /// A pane running `script` with the sandbox's child environment.
    fn spawn_pane(&self, script: &str) {
        switch_fixture::require_hosted_ci();
        let wrapper = self.sandbox.short_dir().join("pane.sh");
        let exe = env!("CARGO_BIN_EXE_orch");
        let root = self.sandbox.root();
        let script = script.replace("orch", &format!("'{exe}'"));
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\ncd '{root}'\nexec env -i HOME='{root}/home' PATH=/usr/bin:/bin NO_COLOR=1 \
                 ORCHESTRY_GLOBAL_CONFIG_PATH='{root}/global.yml' ORCH_PROJECT_ROOT='{root}' \
                 ORCH_DATA_HOME='{data_home}' ORCH_SOCKET='{sock}' \
                 ORCH_TEST_SOCKET_ROOT='{socket_root}' /bin/sh -c \"{script}\"\n",
                data_home = switch_fixture::data_home(&root).display(),
                root = root.display(),
                sock = self.sandbox.socket().display(),
                socket_root = self.sandbox.short_dir().display(),
            ),
        )
        .unwrap();
        fs::set_permissions(
            &wrapper,
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        self.run(&[
            "new-session",
            "-d",
            "-s",
            "t",
            "-x",
            "100",
            "-y",
            "30",
            wrapper.to_str().unwrap(),
        ]);
    }
}
impl Drop for Tmux {
    fn drop(&mut self) {
        let _ = self.cmd().arg("kill-server").output();
    }
}

#[test]
fn foreground_daemon_in_a_pane_stops_cleanly_when_the_pane_is_killed() {
    if !has_tmux() {
        eprintln!("SKIP: tmux is not installed on this runner");
        return;
    }
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (_agent, task) = sandbox.seed_sleeper();
    let tmux = Tmux::new(sandbox);
    tmux.spawn_pane("exec orch daemon start --dispatch on");
    let sandbox = &tmux.sandbox;
    let daemon_pid = wait_for(READY, "the pane's daemon", || {
        sandbox.status().ok().map(|s| s.pid)
    });
    let agent_pid = wait_for(READY, "the dispatched agent", || {
        sandbox.native_running_pid(&task)
    });
    let _reap = KillOnDrop(agent_pid);
    let _kill_daemon = KillOnDrop(daemon_pid);

    tmux.run(&["kill-pane", "-t", "t"]);

    wait_dead(daemon_pid, "the foreground daemon to stop on hang-up");
    wait_dead(agent_pid, "the agent stand-in");
    assert!(!sandbox.socket().exists(), "hang-up left a socket behind");
    assert!(!sandbox.endpoint_record().exists());
    assert!(!native::lock_is_held(&sandbox.root()));
}

#[test]
fn detached_survives_tmux_kill_pane() {
    if !has_tmux() {
        eprintln!("SKIP: tmux is not installed on this runner");
        return;
    }
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let tmux = Tmux::new(sandbox);
    // The parent exits once the child is READY; `sleep` keeps the pane open
    // so kill-pane really hangs up a live terminal.
    tmux.spawn_pane("orch daemon start --detach; exec sleep 120");
    let sandbox = &tmux.sandbox;
    let pid = wait_for(READY, "the detached daemon", || {
        sandbox.status().ok().map(|s| s.pid)
    });
    let _kill = KillOnDrop(pid);

    tmux.run(&["kill-pane", "-t", "t"]);

    // Hang-up of the terminal did not reach the daemon's own session.
    assert!(is_alive(pid));
    assert_eq!(sandbox.status().unwrap().pid, pid);
    let stop = sandbox.run(&["daemon", "stop"]);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    wait_dead(pid, "the detached daemon after stop");
}

// ── things this layer cannot do ───────────────────────────────────────────

#[test]
#[ignore = "needs two orch executables of different build versions; PR 1 builds one. \
            Covered with a skew-advertising harness daemon in daemon_cmd_control.rs \
            (protocol_skew_names_both_versions_and_frozen_stop_still_works)"]
fn two_executable_stale_dev_instance() {}

#[test]
#[ignore = "SIGSTOP of the owner for >60 s is too slow for the default suite; the same \
            invariant (old mtime never evicts a live owner) is live_owner_old_mtime_not_evicted"]
fn live_owner_suspended_over_sixty_seconds_not_evicted() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let owner = start_ready(&sandbox, &[], "owner");
    signal(owner.pid, Signal::SIGSTOP);
    std::thread::sleep(Duration::from_secs(70));
    let out = sandbox.run(&["daemon", "start"]);
    signal(owner.pid, Signal::SIGCONT);
    assert_eq!(out.status.code(), Some(4), "{}", text(&out.stderr));
}
