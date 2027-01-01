//! A pointed project still reads YAML for host-wide preferences. A rejected
//! document must leave the owning daemon bounded and able to serve later calls.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use orch_domain::{GlobalConfig, TuiPaletteName, default_global_config};

#[path = "common/daemon.rs"]
mod daemon;
use daemon::{TestDaemon, native, switch_fixture};

/// `shapeD_6000_30` from gate-security-rereview.md §1: a 6,000-element leaf,
/// then 30 levels of `[*prev, *prev]`. 60 aliases — under any sane alias cap —
/// and 2^30 expansion from 84 KB of text.
fn shape_d() -> String {
    let mut doc = String::from("b0: &b0 [");
    for i in 0..6_000 {
        if i > 0 {
            doc.push(',');
        }
        doc.push_str("\"yyyyyyyyyy\"");
    }
    doc.push_str("]\n");
    for level in 1..=30 {
        doc.push_str(&format!(
            "b{level}: &b{level} [*b{}, *b{}]\n",
            level - 1,
            level - 1
        ));
    }
    doc
}

struct Project {
    // Stop the daemon before removing any of its fixture directories.
    daemon: TestDaemon,
    home: PathBuf,
    _scratch: tempfile::TempDir,
}

impl Project {
    fn global_path(&self) -> PathBuf {
        self.home.join("global.yml")
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
        command
            .env_clear()
            .current_dir(self.daemon.root())
            .env("HOME", &self.home)
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", self.global_path())
            .env("ORCH_PROJECT_ROOT", self.daemon.root())
            .env("NO_COLOR", "1")
            .env("PATH", "/usr/bin:/bin");
        self.daemon.apply(&mut command);
        command
    }
}

fn project() -> Project {
    let (scratch, root) = switch_fixture::ProjectDir::new().into_parts();
    let home = scratch.path().join("home");
    native::init(&root, &home, "p");
    let daemon = TestDaemon::start_with_env(&root, &home, &[("RUST_LOG", Path::new("warn"))]);
    Project {
        daemon,
        home,
        _scratch: scratch,
    }
}

/// Measure the owner that reads global.yml while the client waits for its reply.
fn run_sampling_daemon_rss(
    command: &mut Command,
    daemon_pid: u32,
    budget: Duration,
) -> (Output, Duration, u64) {
    let started = Instant::now();
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn orch");
    let mut peak_kib = 0u64;

    loop {
        if let Ok(status) = std::fs::read_to_string(format!("/proc/{daemon_pid}/status")) {
            for line in status.lines() {
                if let Some(kib) = line
                    .strip_prefix("VmRSS:")
                    .and_then(|rest| rest.split_whitespace().next())
                    .and_then(|value| value.parse::<u64>().ok())
                {
                    peak_kib = peak_kib.max(kib);
                }
            }
        }
        match child.try_wait().expect("try_wait") {
            Some(_) => {
                return (
                    child.wait_with_output().expect("read orch reply"),
                    started.elapsed(),
                    peak_kib,
                );
            }
            None => {
                if started.elapsed() > budget {
                    // The thing this test exists to catch. Kill the client so
                    // the suite does not hang; the daemon is cleaned up by
                    // `Project`'s drop, which will also flag it as a survivor
                    // if it cannot be stopped.
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!(
                        "the client never got a response within {budget:?} — daemon peak RSS \
                         {} MiB. A bomb read must finish and leave the daemon responsive \
                         to later requests.",
                        peak_kib / 1024
                    );
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

fn global_config(output: &Output) -> GlobalConfig {
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    serde_json::from_slice(&output.stdout).expect("decode the global settings reply")
}

#[test]
fn global_yaml_refusal_stays_bounded_and_keeps_the_same_daemon_responsive() {
    let project = project();
    let daemon_pid = project.daemon.pid();
    let path = project.global_path();
    let valid = "tui:\n  palette: ocean\n";
    let show = ["--json", "config", "global", "show"];

    std::fs::write(&path, valid).expect("seed non-default global settings");
    let before = global_config(&project.daemon.control(&show));
    assert_eq!(before.tui.palette, TuiPaletteName::Ocean);
    std::fs::write(&path, shape_d()).expect("plant the existing bounded YAML fixture");

    let (output, elapsed, peak_kib) = run_sampling_daemon_rss(
        project.command().args(show),
        daemon_pid,
        Duration::from_secs(20),
    );
    assert_eq!(global_config(&output), default_global_config());
    let log = std::fs::read_to_string(project.daemon.socket_dir().join("daemon.err"))
        .expect("read the fixture daemon's warning");
    assert!(
        log.lines().any(
            |line| line.contains("unreadable global config, using defaults")
                && line.contains(path.to_str().expect("UTF-8 fixture path"))
                && line.contains("over the limit")
                && line.contains("expands to at least")
        ),
        "expected the global YAML expansion refusal: {log}"
    );
    assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
    if cfg!(target_os = "linux") {
        assert!(peak_kib > 0, "the sampler never observed the daemon");
    }
    assert!(peak_kib < 200 * 1024, "peak daemon RSS {peak_kib} KiB");

    std::fs::write(&path, valid).expect("restore the valid global settings");
    let (restored, _, _) = run_sampling_daemon_rss(
        project.command().args(show),
        daemon_pid,
        Duration::from_secs(5),
    );
    assert_eq!(global_config(&restored), before);

    let added =
        project
            .daemon
            .control(&["task", "add", "created after refusing a bomb", "--quiet"]);
    assert!(added.status.success(), "{added:?}");
    let id = std::str::from_utf8(&added.stdout).expect("task ID").trim();
    assert!(id.starts_with("tsk_"), "expected task id, got {id:?}");
    let shown = project.daemon.control(&["--json", "task", "show", id]);
    assert!(shown.status.success(), "{shown:?}");
    let task: serde_json::Value = serde_json::from_slice(&shown.stdout).expect("decode task");
    assert_eq!(task["title"], "created after refusing a bomb");

    let status = project.daemon.control(&["--json", "daemon", "status"]);
    assert!(status.status.success(), "{status:?}");
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).expect("decode status");
    assert_eq!(status["pid"], daemon_pid, "the daemon must not restart");
}

/// T-E2E: Markdown stars in a task description survive native task storage.
#[test]
fn task_show_preserves_markdown_in_the_description() {
    let project = project();
    let body = (0..40)
        .map(|n| format!("- **Role {n}:** be *efficient*"))
        .collect::<Vec<_>>();
    let description = body.join("\n");
    // A Markdown list starts with a hyphen, so bind the value to the flag.
    let description_arg = format!("--description={description}");
    let added = project.daemon.control(&[
        "task",
        "add",
        "a markdown task",
        &description_arg,
        "--quiet",
    ]);
    assert!(added.status.success(), "{added:?}");
    let id = std::str::from_utf8(&added.stdout).expect("task ID").trim();
    assert!(id.starts_with("tsk_"), "expected task id, got {id:?}");

    let shown = project.daemon.control(&["task", "show", id]);
    assert!(shown.status.success(), "{shown:?}");
    let output = String::from_utf8(shown.stdout).expect("task show text");
    for line in body {
        assert!(output.contains(&line), "missing {line:?}: {output}");
    }

    let shown = project.daemon.control(&["--json", "task", "show", id]);
    assert!(shown.status.success(), "{shown:?}");
    let task: orch_domain::Task = serde_json::from_slice(&shown.stdout).expect("decode task");
    assert_eq!(task.description, description);
}
