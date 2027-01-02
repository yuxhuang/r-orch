//! `serve --once` interrupted by a signal reports `interrupted`, not success.
//!
//! The verdict must not come from the task list alone: a run killed mid-flight
//! would then report `result="all_done"` and exit 0. With a `todo` task and no
//! agent to take it, `serve --once` waits for as long as it is left to, and on
//! SIGTERM it must not emit
//! `{"event":"serve:finished","result":"all_done","exit_code":0}`.
//!
//! Since S2a-cli `serve --once` is a client of the daemon (it runs one
//! dispatch pass over the socket), so each scenario starts an explicit test
//! daemon on an isolated socket (`tests/common/daemon.rs`). The signal goes to
//! the client; the daemon, which owns `orchestry.lock`, keeps running.
//!
//! This goes through the real binary rather than `run_once` directly, because
//! the three things that matter here are process-level: the exit code the shell
//! sees, the record on stdout, and whether `orchestry.lock` is released. A unit
//! test on `OnceResult` cannot speak to any of them.

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use assert_cmd::prelude::*;

#[path = "common/daemon.rs"]
mod daemon;
use daemon::TestDaemon;

/// `orch daemon status` against `daemon`: whether it is still serving.
fn status_of(daemon: &TestDaemon, dir: &Path) -> std::process::ExitStatus {
    let mut status = orch(dir);
    daemon.apply(&mut status);
    status
        .args(["daemon", "status"])
        .stdout(Stdio::null())
        .status()
        .expect("daemon status")
}

fn orch(dir: &Path) -> Command {
    let mut command = Command::cargo_bin("orch").expect("the orch binary");
    command
        .current_dir(dir)
        .env("NO_COLOR", "1")
        .env("HOME", dir.join(".test-home"))
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            dir.join(".test-home/global.yml"),
        )
        // No agent CLI on PATH: the gate forbids a test exec'ing a real one,
        // and nothing here needs an agent to run.
        .env("PATH", "/usr/bin:/bin")
        .env_remove("RUST_LOG")
        .env_remove("ORCHESTRY_DEBUG");
    daemon::switch_fixture::apply_paths(&mut command, dir);
    command
}

/// A project with one task that no agent can take.
///
/// `--adapter shell` seeds no agent, so the task stays `todo` and `serve --once`
/// waits for a terminal status that will never arrive — which is the state a
/// signal has to interrupt. Having no agent rather than inventing a slow one
/// keeps the test free of timing assumptions about an adapter.
fn project_with_outstanding_work() -> (TestDaemon, daemon::switch_fixture::ProjectDir, String) {
    let (dir, daemon) = initialised_project("shell");
    let mut add = orch(dir.path());
    daemon.apply(&mut add);
    let added = add
        .args(["task", "add", "a task", "--quiet"])
        .output()
        .expect("task add");
    assert!(
        added.status.success(),
        "fixture task add failed: {}",
        String::from_utf8_lossy(&added.stderr)
    );
    let id = String::from_utf8_lossy(&added.stdout).trim().to_string();
    assert!(id.starts_with("tsk_"), "expected a task id, got {id:?}");
    (daemon, dir, id)
}

/// The status the daemon reports for task `id`.
fn task_status(daemon: &TestDaemon, dir: &Path, id: &str) -> serde_json::Value {
    let mut show = orch(dir);
    daemon.apply(&mut show);
    let shown = show
        .args(["task", "show", id, "--json"])
        .output()
        .expect("task show");
    assert!(
        shown.status.success(),
        "fixture task show failed: {}",
        String::from_utf8_lossy(&shown.stderr)
    );
    let task: serde_json::Value = serde_json::from_slice(&shown.stdout).expect("task show JSON");
    task["status"].clone()
}

/// `orch init` in a fresh project, then its explicit test daemon (dispatch
/// off). The daemon is returned first so it is dropped (stopped, process
/// table checked) before the project directory is removed.
fn initialised_project(adapter: &str) -> (daemon::switch_fixture::ProjectDir, TestDaemon) {
    let dir = daemon::switch_fixture::ProjectDir::new();
    let initialized = orch(dir.path())
        .args(["init", "--name", "p", "--adapter", adapter])
        .output()
        .expect("init");
    assert!(
        initialized.status.success(),
        "fixture init failed: {}",
        String::from_utf8_lossy(&initialized.stderr)
    );
    let daemon = TestDaemon::start(dir.path(), &dir.path().join(".test-home"));
    (dir, daemon)
}

#[tokio::test]
async fn a_signal_with_work_outstanding_reports_interrupted_and_exits_one() {
    let (daemon, dir, task) = project_with_outstanding_work();
    assert_eq!(task_status(&daemon, dir.path(), &task), "todo");

    let mut serve = orch(dir.path());
    daemon.apply(&mut serve);
    let mut serve = tokio::process::Command::from(serve);
    let mut child = serve
        .args(["serve", "--once", "--log-format", "json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn serve --once");
    let pid = child.id().expect("serve process id").to_string();

    // Wait for admission rather than counting startup toward the batch wait.
    // With no eligible agent, there must still be a todo task at this point.
    let active = tokio::time::timeout(Duration::from_millis(1_200), async {
        loop {
            if child
                .try_wait()
                .expect("poll serve before SIGTERM")
                .is_some()
            {
                return false;
            }
            let mut status = orch(dir.path());
            daemon.apply(&mut status);
            let status = tokio::process::Command::from(status)
                .args(["daemon", "status", "--json"])
                .kill_on_drop(true)
                .output()
                .await
                .expect("read batch admission");
            assert!(
                status.status.success(),
                "fixture daemon status failed: {}",
                String::from_utf8_lossy(&status.stderr)
            );
            let snapshot: orch_proto::ops::results::DaemonStatus =
                serde_json::from_slice(&status.stdout).expect("daemon status JSON");
            if snapshot.dispatch.batch_active {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("serve batch admission within the original startup window");

    if !active {
        let output = child
            .wait_with_output()
            .await
            .expect("read early serve exit");
        panic!(
            "serve exited before batch admission with a todo task: {}; stdout: {}; stderr: {}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert_eq!(
        task_status(&daemon, dir.path(), &task),
        "todo",
        "work must be outstanding when the active batch is signalled"
    );
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("send SIGTERM")
            .success(),
        "the active serve client must receive SIGTERM"
    );

    let started = Instant::now();
    let output = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .expect("serve wound down within 30 seconds of SIGTERM")
        .expect("wait for serve");
    let elapsed = started.elapsed();
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(
        elapsed < Duration::from_secs(30),
        "serve did not wind down promptly after SIGTERM: {elapsed:?}"
    );
    assert!(
        stdout.contains(r#""result":"interrupted""#),
        "serve:finished must report `interrupted`, not a success it did not \
         achieve. stdout:\n{stdout}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout
            .lines()
            .any(|line| line.contains(r#""event":"serve:finished""#)
                && line.contains(r#""exit_code":1"#)),
        "serve:finished must record exit code 1 for an interrupted batch. stdout:\n{stdout}"
    );
    // The client dies of the signal it was sent (the conventional 128 + 15);
    // it no longer exits 1 as the in-process orchestrator did.
    assert_eq!(
        output.status.code(),
        Some(143),
        "an interrupted --once client exits 128 + the signal"
    );
    // The daemon, not the client, owns `orchestry.lock`: interrupting the
    // client must neither wedge the project nor stop the daemon.
    assert!(
        status_of(&daemon, dir.path()).success(),
        "the daemon stopped when its client was interrupted"
    );
    assert_eq!(
        task_status(&daemon, dir.path(), &task),
        "todo",
        "the work must still be outstanding after the interrupt"
    );
}

/// The other half, and the part that must *not* change: once every task is
/// terminal, a stop is an ordinary completion and the output is unchanged.
#[test]
fn a_finished_project_still_reports_all_done_and_exits_zero() {
    let (dir, daemon) = initialised_project("claude");

    // No tasks at all: `--once` takes its "empty project exits immediately"
    // path, which is the cheapest way to reach a genuine completion without an
    // agent. The interrupted path is unreachable here by construction.
    let mut serve = orch(dir.path());
    daemon.apply(&mut serve);
    let output = serve
        .args(["serve", "--once", "--log-format", "json"])
        .output()
        .expect("serve --once");
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(
        stdout.contains(r#""result":"all_done""#),
        "a completed run must still say all_done. stdout:\n{stdout}"
    );
    assert_eq!(output.status.code(), Some(0));
    assert!(
        status_of(&daemon, dir.path()).success(),
        "the daemon stopped when its client finished"
    );
}
