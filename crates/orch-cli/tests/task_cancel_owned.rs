//! `orch task cancel` through the daemon stops a live agent process.
//!
//! Before S2a-cli, `serve`, `run --watch` and the TUI held
//! `.orchestry/orchestry.lock` as a second, separate process from the one
//! running `orch task cancel`; the cancelling process could not take the
//! lock to kill the agent itself, so it cancelled the task in the store
//! instead and waited for the lock-holding owner's next reconcile tick to
//! notice and kill the child.
//!
//! Since S2a-cli every `orch` command — including `run <id>` — is a client
//! of the project's one daemon, and the daemon's own orchestrator is the
//! only thing that ever launches an agent. `task_service::cancel` reaching a
//! live run (`orch_engine::orchestrator::cancel_task_locked`) now kills the
//! agent's child process directly (`kill_with_grace`) as part of handling
//! the RPC. There is no second owning process any more, and so no
//! store-only fallback to fall back to: `task.cancel` and `dispatch_run_task`
//! run on separate coordinator lanes (`Lane::Control` vs `Lane::Ordinary`,
//! `crates/orch-daemon/src/ops/mod.rs`) precisely so a cancel can always get
//! through while a run is still being observed.
//!
//! Binary-level, because the live agent process and the daemon that owns it
//! need to be real: a test daemon (`tests/common/daemon.rs`) launches the
//! real task via a client `orch run <id>` call left running in the
//! background, then a second client issues `orch task cancel` against the
//! same daemon, and the test asserts the agent's child process dies promptly
//! and the run settles to `cancelled` — no reconcile tick, no second
//! process, no `poll_interval_ms` tuning required.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use orch_client::protocol3::ordinary::OrdinarySession;
use orch_domain::RunStatus;
use orch_proto::{
    bounded::Id,
    ops::args::{RunGetArgs, StateGetArgs},
};
use serde_json::Value;

#[path = "common/daemon.rs"]
mod daemon;
use daemon::TestDaemon;

fn orch_binary() -> PathBuf {
    let mut path = std::env::current_exe().expect("test binary path");
    path.pop();
    if path.ends_with("deps") {
        path.pop();
    }
    path.join("orch")
}

fn orch_command(daemon: &TestDaemon, dir: &Path) -> Command {
    let mut command = Command::new(orch_binary());
    command
        .env_clear()
        .current_dir(dir)
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", dir.join("home"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", dir.join("home/global.yml"))
        .env("NO_COLOR", "1");
    daemon.apply(&mut command);
    command
}

fn orch(daemon: &TestDaemon, dir: &Path, args: &[&str]) -> Output {
    orch_command(daemon, dir)
        .args(args)
        .output()
        .expect("orch runs")
}

fn stdout_of(output: &Output) -> String {
    assert!(
        output.status.success(),
        "orch failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn wait_for<T>(
    daemon: &TestDaemon,
    within: Duration,
    mut probe: impl AsyncFnMut(&mut OrdinarySession) -> Option<T>,
) -> Option<T> {
    daemon::native::with_client(daemon.root(), daemon.socket(), async |client| {
        tokio::time::timeout(within, async {
            loop {
                if let Some(value) = probe(client).await {
                    return value;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .ok()
    })
}

fn is_alive(pid: u32) -> bool {
    let pid = i32::try_from(pid).expect("native PID fits in pid_t");
    assert!(pid > 0, "liveness probe requires one process");
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
}

/// Reaps the background `orch run <id>` observer even when an assertion
/// fails, so no client outlives the test.
struct Observer(Child);

impl Drop for Observer {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

#[test]
fn cancel_through_the_daemon_kills_the_live_agent_process() {
    let temp = daemon::switch_fixture::ProjectDir::new();
    let dir = temp.path();
    daemon::native::init(dir, &dir.join("home"), "proj");

    let test_daemon = TestDaemon::start(dir, &dir.join("home"));

    let agent: Value = serde_json::from_str(&stdout_of(&orch(
        &test_daemon,
        dir,
        &[
            "agent",
            "add",
            "sleeper",
            "--adapter",
            "shell",
            "--command",
            "sleep 30",
            "--json",
        ],
    )))
    .expect("agent json");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let task_id = stdout_of(&orch(
        &test_daemon,
        dir,
        &[
            "task",
            "add",
            "long job",
            "--assignee",
            &agent_id,
            "--quiet",
        ],
    ));

    // `run <id>` is a daemon RPC that launches and observes the run until it
    // settles. Left running in the background so the test can cancel while
    // the agent is still alive.
    let observer_stderr = dir.join("observer.stderr");
    let stderr = std::fs::File::create(&observer_stderr).expect("observer diagnostics file");
    let mut run_command = orch_command(&test_daemon, dir);
    run_command
        .args(["run", &task_id])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr);
    let _observer = Observer(run_command.spawn().expect("spawn orch run"));

    let (run_id, pid) = wait_for(&test_daemon, Duration::from_secs(20), async |client| {
        let state = client
            .state_get(StateGetArgs {})
            .await
            .expect("state.get reply");
        let entry = state.running.get(&task_id)?;
        (entry.pid > 0).then(|| (entry.run_id.clone(), entry.pid))
    })
    .unwrap_or_else(|| {
        let stderr = std::fs::read_to_string(&observer_stderr).expect("observer diagnostics");
        panic!("the daemon never published a live local run: {stderr}");
    });
    assert!(is_alive(pid), "the agent child is not running");

    let cancel = orch(&test_daemon, dir, &["task", "cancel", &task_id]);
    assert!(
        cancel.status.success(),
        "cancel failed: {}{}",
        String::from_utf8_lossy(&cancel.stdout),
        String::from_utf8_lossy(&cancel.stderr)
    );
    assert!(String::from_utf8_lossy(&cancel.stdout).contains(&format!("Cancelled {task_id}")));

    let task: Value = serde_json::from_str(&stdout_of(&orch(
        &test_daemon,
        dir,
        &["task", "show", &task_id, "--json"],
    )))
    .expect("task json");
    assert_eq!(task["status"], "cancelled");

    // `cancel_task_locked` kills the agent itself as part of handling the
    // RPC: no second process, no reconcile tick to wait on.
    let run_id = Id::new(run_id).expect("valid run id");
    let settled = wait_for(&test_daemon, Duration::from_secs(10), async |client| {
        let run = client
            .run_get(RunGetArgs { id: run_id.clone() })
            .await
            .expect("run.get reply");
        let state = client
            .state_get(StateGetArgs {})
            .await
            .expect("state.get reply");
        (run.is_some_and(|run| run.entity.status == RunStatus::Cancelled)
            && !state.running.contains_key(&task_id)
            && !is_alive(pid))
        .then_some(())
    });
    assert!(
        settled.is_some(),
        "run {} did not settle to cancelled with no active claim and a dead child (alive={})",
        run_id.as_str(),
        is_alive(pid)
    );
}
