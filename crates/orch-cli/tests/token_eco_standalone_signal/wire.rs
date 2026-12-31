//! gate-resilience F1 / lead ruling 19 — a signal to a standalone `orch run`
//! leaves no OpenCode process behind.
//!
//! The native path takes the installed OpenCode as recent enough (owner
//! decision, 30 Dec): no `--version` or `run --help` helper runs before a run,
//! so the process a signal can find is the model child itself.
//!
//! Each scenario drives the real `orch` binary in a throwaway project, home
//! and `PATH` whose `opencode` is a fake that records its arguments and pid,
//! forks a sleeping descendant and waits (so the run never ends on its own).
//! SIGINT is sent once that descendant exists. The contract:
//!
//! * the one `opencode` invocation is the model run, with the level on its
//!   model argument exactly once;
//! * standalone `run <task>` and `run --all` are observers of a run the daemon
//!   owns: SIGINT ends the client without success, the run goes on, and
//!   `task cancel` leaves **zero** live model or descendant processes and the
//!   task recoverable (not `in_progress`);
//! * `run --watch` and `serve` keep their behaviour: exit 0, nothing alive.

use super::alive;
use super::token_eco_support::daemon;

use std::io::Read;
use std::path::Path;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use super::token_eco_support::{Sandbox, new_reader, stored_entity, stored_run_statuses};
use orch_core::store::{Entity, EntityKind};
use orch_domain::{RunStatus, TaskStatus};
use serde_json::Value;

const MODEL: &str = "openrouter/anthropic/claude-opus-5.5";
/// `DEFAULT_KILL_GRACE` (10 s) plus 2 s.
const EXIT_BOUND: Duration = Duration::from_secs(12);

/// A project with one OpenCode agent at a new effort spelling (which travels
/// only as a `#level` on the model) and one task for it. `opencode` is a fake
/// that never answers, whatever it is asked.
struct Rig {
    sb: Sandbox,
    task: String,
    marks: tempfile::TempDir,
}

impl Rig {
    fn opencode() -> Rig {
        let new = new_reader();
        let sb = Sandbox::new_owned(&new);
        let marks = tempfile::tempdir().unwrap();
        let agent = sb.seed_agent(&new, "Oc", "opencode", Some(MODEL), Some("xhigh"));
        let rig = Rig::with_task(sb, marks, &agent);
        // Every invocation records its first argument; the first one records
        // its arguments and pid, forks a descendant that holds the pipes, and
        // waits.
        write_script(
            &rig.sb.bin.path().join("opencode"),
            &hanging_script(rig.marks.path(), "model"),
        );
        rig
    }

    fn with_task(sb: Sandbox, marks: tempfile::TempDir, agent: &str) -> Rig {
        let out = sb.run(
            &new_reader(),
            &["task", "add", "signal", "--assignee", agent, "--quiet"],
            None,
        );
        assert!(out.ok(), "task add: {}", out.all());
        Rig {
            sb,
            task: out.stdout.trim().to_owned(),
            marks,
        }
    }

    fn spawn(&self, args: &[&str]) -> Running {
        let mut cmd = self.sb.command(&new_reader());
        let child = cmd
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn orch");
        Running::new(child)
    }

    /// Wait for the hanging script's descendant to exist: `<what>.desc.pid`.
    fn wait_for(&self, what: &str, running: &mut Running) -> (i32, i32) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let (Some(leader), Some(desc)) = (
                read_pid(&self.marks.path().join(format!("{what}.pid"))),
                read_pid(&self.marks.path().join(format!("{what}.desc.pid"))),
            ) {
                return (leader, desc);
            }
            if let Some(status) = running.child.try_wait().unwrap() {
                panic!(
                    "orch exited ({status}) before the {what} started: {}",
                    running.output()
                );
            }
            assert!(Instant::now() < deadline, "the {what} never started");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The only `opencode` invocation is the model run: a helper would be a
    /// line of its own in the call log, and `--version` or `--help` among the
    /// recorded arguments. The level is on the model argument once.
    fn assert_model_run_only(&self) {
        let calls = std::fs::read_to_string(self.marks.path().join("model.calls"))
            .expect("the invocations of the fake");
        assert_eq!(calls, "run\n", "an opencode helper process was started");
        let argv = std::fs::read(self.marks.path().join("model.argv"))
            .expect("the hanging invocation's arguments");
        // Each argument ends in a NUL, the last one too.
        let argv: Vec<String> = argv
            .strip_suffix(&[0])
            .expect("NUL-terminated arguments")
            .split(|b| *b == 0)
            .map(|part| String::from_utf8_lossy(part).into_owned())
            .collect();
        assert!(
            !argv.iter().any(|a| a == "--version" || a == "--help"),
            "an opencode helper process was started: {argv:?}"
        );
        let wire = format!("{MODEL}#xhigh");
        let at = argv
            .iter()
            .position(|a| a == "--model")
            .expect("a model argument");
        assert_eq!(argv.get(at + 1), Some(&wire), "{argv:?}");
        let suffixed = argv
            .iter()
            .filter(|a| a.starts_with(&format!("{MODEL}#")))
            .count();
        assert_eq!(suffixed, 1, "the level is on the model once");
    }

    fn json(&self, args: &[&str]) -> Value {
        let out = self.sb.run(&new_reader(), args, None);
        assert!(out.ok(), "{args:?}: {}", out.all());
        serde_json::from_str(&out.stdout).expect("json")
    }

    fn task_status(&self) -> String {
        self.json(&["--json", "task", "show", &self.task])["status"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn run_statuses(&self) -> Vec<String> {
        self.json(&["--json", "logs", "--task", &self.task])
            .as_array()
            .unwrap()
            .iter()
            .map(|run| run["status"].as_str().unwrap().to_owned())
            .collect()
    }

    /// Every pid the fakes ever recorded, for the final sweep.
    fn recorded_pids(&self) -> Vec<i32> {
        std::fs::read_dir(self.marks.path())
            .unwrap()
            .flat_map(|e| {
                let path = e.unwrap().path();
                if path.extension().is_some_and(|x| x == "pid") {
                    read_pids(&path)
                } else {
                    Vec::new()
                }
            })
            .collect()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        // Never leave a fake behind, whatever the test concluded: each
        // recorded pid, and the process group each leader heads.
        for pid in self.recorded_pids() {
            let pid = nix::unistd::Pid::from_raw(pid);
            let _ = nix::sys::signal::killpg(pid, nix::sys::signal::Signal::SIGKILL);
            let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
        }
    }
}

/// The script every hanging fake runs. `<what>.calls` lists the first
/// argument of every invocation, `<what>.argv` holds the first invocation's
/// arguments, `<what>.pid` is its leader (the model child itself) and
/// `<what>.desc.pid` a descendant in its group; a second invocation (a restart
/// re-dispatching the task) appends to `.all`.
fn hanging_script(marks: &Path, what: &str) -> String {
    let m = marks.display();
    format!(
        "#!/bin/sh\n\
         printf '%s\\n' \"$1\" >> '{m}/{what}.calls'\n\
         if [ -e '{m}/{what}.pid' ]; then echo $$ >> '{m}/{what}.again.pid'; else printf '%s\\0' \"$@\" > '{m}/{what}.argv'; echo $$ > '{m}/{what}.pid.tmp'; fi\n\
         sleep 60 &\n\
         if [ -e '{m}/{what}.pid' ]; then echo $! >> '{m}/{what}.again.pid'; else echo $! > '{m}/{what}.desc.pid'; mv '{m}/{what}.pid.tmp' '{m}/{what}.pid'; fi\n\
         wait\n"
    )
}

fn write_script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// The first pid in a marker file (a file may hold several lines).
fn read_pid(path: &Path) -> Option<i32> {
    std::fs::read_to_string(path)
        .ok()?
        .lines()
        .next()?
        .trim()
        .parse()
        .ok()
}

fn read_pids(path: &Path) -> Vec<i32> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect()
}

/// Every pid is gone (or a zombie awaiting its new parent) within `within`.
fn assert_all_dead(pids: &[i32], within: Duration, what: &str) {
    let deadline = Instant::now() + within;
    loop {
        let live: Vec<i32> = pids.iter().copied().filter(|p| alive(*p)).collect();
        if live.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: still alive: {live:?} of {pids:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn sigint(child: &Child) {
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(child.id() as i32),
        nix::sys::signal::Signal::SIGINT,
    )
    .expect("send SIGINT");
}

/// A running `orch` whose pipes are drained on threads, so it can never block
/// on a full pipe.
struct Running {
    child: Child,
    readers: Vec<std::thread::JoinHandle<String>>,
}

impl Running {
    fn new(mut child: Child) -> Running {
        let mut readers = Vec::new();
        for pipe in [
            child
                .stdout
                .take()
                .map(|p| Box::new(p) as Box<dyn Read + Send>),
            child
                .stderr
                .take()
                .map(|p| Box::new(p) as Box<dyn Read + Send>),
        ]
        .into_iter()
        .flatten()
        {
            readers.push(std::thread::spawn(move || {
                let mut pipe = pipe;
                let mut text = String::new();
                let _ = pipe.read_to_string(&mut text);
                text
            }));
        }
        Running { child, readers }
    }

    /// Wait for exit within `bound`; returns `(exit code, elapsed)`. A
    /// signal death has no code and reports `-signal`.
    fn wait(&mut self, bound: Duration) -> (i32, Duration) {
        use std::os::unix::process::ExitStatusExt;
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                let code = status
                    .code()
                    .unwrap_or_else(|| -status.signal().unwrap_or(0));
                return (code, started.elapsed());
            }
            if started.elapsed() > bound {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!("orch did not exit within {bound:?}: {}", self.output());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn output(&mut self) -> String {
        if self.child.try_wait().unwrap().is_none() {
            return "(still running)".into();
        }
        self.readers
            .drain(..)
            .map(|r| r.join().unwrap_or_default())
            .collect::<Vec<_>>()
            .join("")
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// SIGINT to a standalone command during its model run, then an explicit
/// cancel, which must leave no model process behind.
///
/// Since S2a-cli `orch run` is an observer of a run the daemon owns, so the
/// signal ends the *client* (exit 1, and it says that the run goes on) and
/// leaves the run; `task cancel` is what stops it.
fn interrupt_then_cancel(args: &[&str]) {
    let rig = Rig::opencode();
    let mut args = args.to_vec();
    if args == ["run"] {
        args.push(&rig.task);
    }
    let mut orch = rig.spawn(&args);
    let (model, desc) = rig.wait_for("model", &mut orch);
    rig.assert_model_run_only();
    sigint(&orch.child);
    let (code, took) = orch.wait(EXIT_BOUND);
    let output = orch.output();
    // One line, so that a CI failure summary shows the code with the output.
    assert_eq!(
        code,
        1,
        "{args:?}: SIGINT client exit code; output: {}",
        output.replace('\n', " | ")
    );
    assert!(took < EXIT_BOUND, "{args:?} took {took:?}");
    assert!(
        output.contains("runs continue in the daemon"),
        "{args:?}: the detach must be reported: {output}"
    );
    assert!(
        alive(model) && alive(desc),
        "{args:?}: the run stopped with its client: {output}"
    );
    assert_eq!(rig.task_status(), "in_progress", "{args:?}: {output}");
    let cancel = rig
        .sb
        .run(&new_reader(), &["task", "cancel", &rig.task], None);
    assert!(cancel.ok(), "task cancel: {}", cancel.all());
    assert_all_dead(&[model, desc], EXIT_BOUND, &format!("{args:?}: {output}"));
    assert_recoverable(&rig);
    assert_eq!(rig.run_statuses(), ["cancelled"], "{args:?}: {output}");
    assert_daemon_still_serving(&rig);
    rig.assert_model_run_only();
}

/// Poll until the task is recoverable (not `in_progress`) and no run is in
/// flight: the daemon settles the records after the client has gone.
fn assert_recoverable(rig: &Rig) {
    let deadline = Instant::now() + EXIT_BOUND;
    loop {
        let status = rig.task_status();
        let runs = rig.run_statuses();
        let settled = ["retrying", "failed", "todo", "cancelled"].contains(&status.as_str())
            && runs.iter().all(|s| s != "running" && s != "preparing");
        if settled {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the task must be recoverable: status {status}, runs {runs:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn assert_daemon_still_serving(rig: &Rig) {
    let out = rig.sb.run(&new_reader(), &["daemon", "status"], None);
    assert!(
        out.ok(),
        "the daemon must outlive its client: {}",
        out.all()
    );
}

#[test]
fn sigint_during_a_standalone_run_with_a_wire_level_starts_no_helper_and_cancel_leaves_nothing_alive()
 {
    interrupt_then_cancel(&["run"]);
}

#[test]
fn sigint_during_run_all_with_a_wire_level_starts_no_helper_and_cancel_leaves_nothing_alive() {
    interrupt_then_cancel(&["run", "--all"]);
}

/// A foreground daemon start (`run --watch` / `serve`) on its own isolated
/// socket: SIGINT during the model run stops it cleanly (exit 0) with nothing
/// left alive. The project is seeded through a daemon that is stopped first,
/// since the foreground command *is* the daemon.
fn watch_mode_regression(args: &[&str]) {
    daemon::switch_fixture::require_hosted_ci();
    let mut rig = Rig::opencode();
    rig.sb.stop_daemon();
    let (short, socket) = daemon::short_socket();
    let mut cmd = rig.sb.command(&new_reader());
    daemon::apply_env(&mut cmd, &socket, short.path());
    let child = cmd
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn orch");
    let mut orch = Running::new(child);
    let (model, desc) = rig.wait_for("model", &mut orch);
    rig.assert_model_run_only();
    sigint(&orch.child);
    let (code, _) = orch.wait(EXIT_BOUND + Duration::from_secs(10));
    let output = orch.output();
    assert_eq!(code, 0, "{args:?}: {output}");
    assert_all_dead(&[model, desc], Duration::from_secs(2), &output);
    rig.assert_model_run_only();
    // Read with no daemon: a fresh one would recover the task first.
    assert_eq!(
        stored_run_statuses(&rig.sb.project, &rig.task),
        [RunStatus::Cancelled],
        "{args:?}: the one run was not settled by the shutdown"
    );
    let Entity::Task(task) = stored_entity(&rig.sb.project, EntityKind::Task, &rig.task) else {
        panic!("{args:?}: the task row is not a task");
    };
    assert_ne!(
        task.status,
        TaskStatus::InProgress,
        "{args:?}: the task was left in progress\n{task:?}"
    );
}

#[test]
fn run_watch_and_serve_still_stop_cleanly_on_sigint_during_the_model_run() {
    std::thread::scope(|scope| {
        let watch = scope.spawn(|| watch_mode_regression(&["run", "--watch"]));
        let serve = scope.spawn(|| watch_mode_regression(&["serve"]));
        watch.join().expect("run --watch regression");
        serve.join().expect("serve regression");
    });
}
