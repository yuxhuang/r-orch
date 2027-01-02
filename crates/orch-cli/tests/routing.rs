//! The routing contract, exercised through the real binary.
//!
//! The binary is run rather than mocking the container builders, because the
//! property under test is *what happens before parsing*, and that is only
//! observable from outside.

use std::path::Path;
use std::process::Command;

use assert_cmd::prelude::*;

#[path = "common/daemon.rs"]
mod daemon;
use daemon::TestDaemon;

/// A directory with no `.orchestry` anywhere above it, which is what makes
/// the exit-3 assertions mean anything — the project-root lookup walks up.
fn empty_project() -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix("orch-routing-")
        .tempdir()
        .expect("tempdir");
    assert!(
        !has_orchestry_ancestor(dir.path()),
        "the tmpdir has an .orchestry ancestor; point TMPDIR outside any ORCH project"
    );
    dir
}

fn has_orchestry_ancestor(start: &Path) -> bool {
    start.ancestors().any(|dir| dir.join(".orchestry").is_dir())
}

fn orch(cwd: &Path) -> Command {
    let mut command = Command::cargo_bin("orch").expect("the orch binary");
    command
        .current_dir(cwd)
        // Private HOME and global config under the throwaway directory, so no
        // command here can read or write the developer's `~/.orchestry`.
        .env("HOME", cwd.join(".test-home"))
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            cwd.join(".test-home").join("global.yml"),
        )
        .env("NO_COLOR", "1")
        // Pin the terminal mode: the exact-glyph assertions expect the Unicode
        // `✕`, and an inherited `TERM=dumb` switches the CLI to its ASCII
        // fallback. Production glyph selection is unchanged.
        .env("TERM", "xterm-256color")
        // A `PATH` with no agent CLIs on it. `doctor` probes all eight by
        // exec'ing them, and on a developer's machine several resolve — which
        // made these tests spawn the real `claude`, `cursor-agent` and
        // `opencode` (they then wrote into `$HOME`, which is how the gate
        // caught it). The assertions here are about counts and headers, never
        // about an adapter being present, so an empty probe set is both
        // sufficient and machine-independent. `git` and `bash` stay reachable
        // because `doctor` reports on those too.
        .env("PATH", "/usr/bin:/bin")
        // The test runner can itself be an orchestrated agent: do not inherit
        // its identity (the daemon refuses an agent context; `msg send` uses
        // it as the sender).
        .env_remove("ORCH_AGENT_ID")
        .env_remove("ORCH_AGENT_NAME")
        .env_remove("ORCH_TASK_ID")
        .env_remove("ORCHESTRY_DEBUG");
    daemon::switch_fixture::apply_paths(&mut command, cwd);
    daemon::apply_for(cwd, &mut command);
    command
}

/// An initialised project and its explicit test daemon (isolated short
/// socket, `tests/common/daemon.rs`). `path()` is the project root.
struct ProjectDir {
    // Dropped first: the daemon stops before its directory is removed.
    daemon: Option<TestDaemon>,
    dir: daemon::switch_fixture::ProjectDir,
}

impl ProjectDir {
    fn path(&self) -> &Path {
        self.dir.path()
    }
}

impl Drop for ProjectDir {
    fn drop(&mut self) {
        daemon::unregister_project(self.dir.path());
    }
}

/// `orch init` in a fresh directory, then a test daemon, so the
/// initialized-project cases have something to run against.
fn initialized_project() -> ProjectDir {
    let mut project = initialized_project_unowned();
    let home = project.path().join(".test-home");
    let daemon = TestDaemon::start(project.path(), &home);
    daemon::register_project(project.path(), &daemon);
    project.daemon = Some(daemon);
    project
}

/// Initialised, **no daemon**: `orch init` only. For the cases about what a
/// client does when nobody answers (every other command is a daemon client).
fn initialized_project_unowned() -> ProjectDir {
    let dir = daemon::switch_fixture::ProjectDir::in_scratch(empty_project());
    orch(dir.path())
        .args(["init", "--name", "p", "--adapter", "shell"])
        .assert()
        .success();
    ProjectDir { daemon: None, dir }
}

fn stdout_of(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr_of(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Every regular file under `root`, by path, with its inode and length. An
/// exclusive-create replacement of any entry would show as a new inode.
fn tree_identities(root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, (u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_file() {
            files.insert(path, (meta.ino(), meta.len()));
        } else if meta.is_dir()
            && let Ok(listing) = std::fs::read_dir(&path)
        {
            pending.extend(listing.map(|entry| entry.expect("dir entry").path()));
        }
    }
    files
}

// ── Uninitialized: the container is built before parsing ───────────────────

#[test]
fn every_guarded_command_exits_three_in_an_uninitialized_directory() {
    let dir = empty_project();
    for argv in [
        vec!["task", "list"],
        vec!["agent", "list"],
        vec!["status"],
        vec!["logs", "--task", "tsk_1"],
        vec!["config", "get", "a.b"],
        vec!["context", "list"],
        vec!["msg", "list"],
        vec!["goal", "list"],
        vec!["team", "list"],
        vec!["org", "list"],
        vec!["run", "tsk_1"],
        vec!["serve", "--once"],
    ] {
        let output = orch(dir.path()).args(&argv).output().expect("run");
        assert_eq!(
            output.status.code(),
            Some(3),
            "orch {}: {}",
            argv.join(" "),
            stderr_of(&output)
        );
        assert_eq!(
            stderr_of(&output),
            "  ✕ Not initialized\n    Run: orch init\n",
            "orch {}",
            argv.join(" ")
        );
    }
}

#[test]
fn help_on_a_subcommand_also_exits_three_because_the_container_comes_first() {
    let dir = empty_project();
    for argv in [
        vec!["logs", "--help"],
        vec!["task", "--help"],
        vec!["task", "list", "--help"],
    ] {
        let output = orch(dir.path()).args(&argv).output().expect("run");
        assert_eq!(
            output.status.code(),
            Some(3),
            "orch {} should not print help",
            argv.join(" ")
        );
        assert!(stdout_of(&output).is_empty());
    }
}

#[test]
fn an_unknown_command_or_option_exits_three_before_the_usage_error() {
    let dir = empty_project();
    for argv in [vec!["frobnicate"], vec!["--nope"]] {
        let output = orch(dir.path()).args(&argv).output().expect("run");
        assert_eq!(
            output.status.code(),
            Some(3),
            "orch {}: {}",
            argv.join(" "),
            stderr_of(&output)
        );
        assert!(stderr_of(&output).contains("Not initialized"));
    }
}

#[test]
fn doctor_and_update_report_their_offline_outcomes_without_a_project() {
    let dir = empty_project();

    // Offline doctor returns the same diagnosis as every uninitialized client.
    let output = orch(dir.path()).arg("doctor").output().expect("run");
    assert_eq!(output.status.code(), Some(3), "{}", stderr_of(&output));
    assert!(stderr_of(&output).contains("Not initialized"));
    assert!(!stdout_of(&output).contains("adapters ready"));

    // `update` reports the version and exits 0.
    let output = orch(dir.path()).arg("update").output().expect("run");
    assert_eq!(output.status.code(), Some(0));
    assert!(stdout_of(&output).contains("orch update · version"));

    let output = orch(dir.path())
        .args(["update", "--check"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(0));
}

#[test]
fn help_and_version_work_without_a_project() {
    let dir = empty_project();

    let output = orch(dir.path()).arg("--help").output().expect("run");
    assert_eq!(output.status.code(), Some(0));
    let help = stdout_of(&output);
    // Every one of the seventeen commands is listed.
    for command in orch_cli::tree::ALL_KNOWN_COMMANDS {
        assert!(help.contains(command), "--help omits {command}");
    }

    let output = orch(dir.path()).arg("--version").output().expect("run");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(stdout_of(&output).trim(), env!("CARGO_PKG_VERSION"));

    let output = orch(dir.path()).arg("-V").output().expect("run");
    assert_eq!(stdout_of(&output).trim(), env!("CARGO_PKG_VERSION"));
}

// ── Initialized: usage failures ──────────────────────────────────

#[test]
fn a_group_with_no_subcommand_prints_help_to_stdout_and_exits_one() {
    let dir = initialized_project();
    for group in [
        "task", "agent", "config", "context", "msg", "goal", "team", "org",
    ] {
        let output = orch(dir.path()).arg(group).output().expect("run");
        assert_eq!(output.status.code(), Some(1), "orch {group}");
        assert!(
            stdout_of(&output).contains("Usage:"),
            "orch {group} must print help on stdout"
        );
        assert!(
            stderr_of(&output).is_empty(),
            "orch {group} must not print to stderr: {}",
            stderr_of(&output)
        );
    }
}

#[test]
fn the_nested_config_global_group_behaves_the_same() {
    let dir = initialized_project();
    let output = orch(dir.path())
        .args(["config", "global"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(1));
    assert!(stdout_of(&output).contains("Usage:"));
}

#[test]
fn usage_errors_exit_one_with_commanders_wording() {
    let dir = initialized_project();

    let output = orch(dir.path()).arg("frobnicate").output().expect("run");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(stderr_of(&output), "error: unknown command 'frobnicate'\n");

    let output = orch(dir.path()).arg("--nope").output().expect("run");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(stderr_of(&output), "error: unknown option '--nope'\n");

    let output = orch(dir.path())
        .args(["task", "list", "--bogus"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(stderr_of(&output), "error: unknown option '--bogus'\n");

    let output = orch(dir.path())
        .args(["agent", "add", "shelly"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        stderr_of(&output),
        "error: required option '--adapter <adapter>' not specified\n"
    );
}

#[test]
fn help_on_a_subcommand_works_once_the_project_exists() {
    let dir = initialized_project();
    let output = orch(dir.path())
        .args(["logs", "--help"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(0));
    let help = stdout_of(&output);
    for flag in ["--agent", "--task", "--follow", "--since"] {
        assert!(help.contains(flag), "logs --help omits {flag}");
    }
}

#[test]
fn remote_help_describes_every_subcommand_and_argument() {
    let dir = initialized_project();
    let help_of = |args: &[&str]| {
        let output = orch(dir.path()).args(args).output().expect("run");
        assert_eq!(output.status.code(), Some(0), "{args:?}");
        stdout_of(&output)
    };
    let parent = help_of(&["remote", "--help"]);
    for sub in ["add", "remove", "list", "status", "listen"] {
        let line = parent
            .lines()
            .find(|line| line.trim_start().starts_with(&format!("{sub} ")))
            .unwrap_or_else(|| panic!("remote --help omits {sub}:\n{parent}"));
        assert!(
            !line.trim_start()[sub.len()..].trim().is_empty(),
            "remote --help has no description for {sub}: {line:?}"
        );
    }
    let add = help_of(&["remote", "add", "--help"]);
    for needle in ["[a-z0-9][a-z0-9-]*", "7690", "host[:port]", "persist"] {
        assert!(
            add.contains(needle),
            "remote add --help omits {needle}:\n{add}"
        );
    }
    let remove = help_of(&["remote", "remove", "--help"]);
    assert!(
        remove.contains("<ALIAS>") && remove.contains("Alias"),
        "{remove}"
    );
    let listen = help_of(&["remote", "listen", "--help"]);
    for needle in [
        "next engine start",
        "127.0.0.1:7690",
        "0.0.0.0:7690",
        "no authentication",
        "--listen",
        "on, off",
    ] {
        assert!(
            listen.contains(needle),
            "remote listen --help omits {needle}:\n{listen}"
        );
    }
}

// ── Per-command exit codes ───────────────────────────────────────

#[test]
fn logs_with_no_selector_exits_two() {
    let dir = initialized_project();
    let output = orch(dir.path()).arg("logs").output().expect("run");
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        stderr_of(&output),
        "  ✕ Specify a run ID, --task, --agent, or --since <duration>\n"
    );
}

#[test]
fn logs_with_a_bad_since_exits_two() {
    let dir = initialized_project();
    let output = orch(dir.path())
        .args(["logs", "--since", "banana"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        stderr_of(&output),
        "  ✕ Invalid duration: \"banana\". Use format: 5m, 1h, 30s, 1d\n"
    );
}

#[test]
fn logs_for_a_missing_run_is_not_an_error() {
    let dir = initialized_project();
    let output = orch(dir.path())
        .args(["logs", "run_missing"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(stdout_of(&output), "\n  No events for run run_missing\n\n");
}

#[test]
fn logs_json_emits_an_empty_array_for_a_missing_run() {
    let dir = initialized_project();
    let output = orch(dir.path())
        .args(["--json", "logs", "run_missing"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(stdout_of(&output), "[]\n");
}

#[test]
fn logs_for_a_task_and_an_agent_report_no_runs() {
    let dir = initialized_project();

    let output = orch(dir.path())
        .args(["logs", "--task", "tsk_missing"])
        .output()
        .expect("run");
    assert_eq!(stdout_of(&output), "\n  No runs for task tsk_missing\n\n");

    let output = orch(dir.path())
        .args(["logs", "--agent", "agt_missing"])
        .output()
        .expect("run");
    assert_eq!(stdout_of(&output), "\n  No runs for agent agt_missing\n\n");

    let output = orch(dir.path())
        .args(["logs", "--since", "1h"])
        .output()
        .expect("run");
    assert_eq!(
        stdout_of(&output),
        "\n  No runs in the specified time window\n\n"
    );
}

#[test]
fn run_with_no_selector_exits_two() {
    let dir = initialized_project();
    let output = orch(dir.path()).arg("run").output().expect("run");
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        stderr_of(&output),
        "  ✕ Specify a task ID, --all, --once, or --watch\n"
    );
}

#[test]
fn serve_once_with_an_unknown_log_format_exits_two() {
    let dir = initialized_project();
    let output = orch(dir.path())
        .args(["serve", "--once", "--log-format", "yaml"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        stderr_of(&output),
        "  ✕ Unknown --log-format \"yaml\". Valid: json, text\n"
    );
}

/// S2a-cli decision 2: a foreground `serve` / `run --watch` *is* the daemon,
/// so the legacy logging and interval flags have nothing to apply to. They
/// are rejected before any socket is dialled (the project has no daemon, and
/// the exit is the usage code 2, not the no-daemon code 7), never ignored.
#[test]
fn foreground_serve_and_watch_reject_the_legacy_flags_before_dialling_the_daemon() {
    let dir = initialized_project_unowned();
    for (argv, flag) in [
        (vec!["serve", "--tick-interval", "250"], "--tick-interval"),
        (vec!["serve", "--log-file", "x.log"], "--log-file"),
        (vec!["serve", "--verbose"], "--verbose"),
        (vec!["serve", "--log-format", "text"], "--log-format"),
        (
            vec!["run", "--watch", "--tick-interval", "250"],
            "--tick-interval",
        ),
        (vec!["run", "--watch", "--verbose"], "--verbose"),
    ] {
        let output = orch(dir.path()).args(&argv).output().expect("run");
        let stderr = stderr_of(&output);
        assert_eq!(
            output.status.code(),
            Some(2),
            "orch {}: {stderr}",
            argv.join(" ")
        );
        assert!(
            stderr.contains(flag),
            "orch {}: the rejection must name the flag: {stderr}",
            argv.join(" ")
        );
    }
}

#[test]
fn serve_once_keeps_its_logging_flags_and_reports_no_daemon_when_nobody_answers() {
    let dir = initialized_project_unowned();
    let output = orch(dir.path())
        .args(["serve", "--once", "--log-format", "text", "--verbose"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(7), "{}", stderr_of(&output));
    assert!(
        stderr_of(&output).contains("orch daemon start"),
        "{}",
        stderr_of(&output)
    );
}

#[test]
fn init_with_an_unknown_adapter_exits_two_and_writes_nothing() {
    let dir = empty_project();
    let output = orch(dir.path())
        .args(["init", "--adapter", "banana"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr_of(&output).contains("Unknown adapter \"banana\""));
    assert!(
        !dir.path().join(".orchestry").exists(),
        "a rejected adapter must not leave a project behind"
    );
}

#[test]
fn init_is_idempotent_and_exits_zero_the_second_time() {
    // A repeat verifies the existing project under the data lock, which a
    // running daemon holds, so the repeat is proved with no daemon. It must
    // succeed, say so, and replace nothing the first init or the owner wrote.
    let dir = initialized_project_unowned();
    let scratch = dir
        .path()
        .parent()
        .expect("the fixture scratch holds the project and its data home")
        .to_path_buf();
    let before = tree_identities(&scratch);
    assert!(
        before.keys().any(|path| path.ends_with(".orch-project")),
        "the first init published no pointer"
    );
    let output = orch(dir.path()).arg("init").output().expect("run");
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert!(stdout_of(&output).contains("Already initialized"));
    assert_eq!(
        tree_identities(&scratch),
        before,
        "the repeat replaced, added or removed a file"
    );
}

#[test]
fn doctor_with_a_project_probes_eight_adapters_and_still_exits_zero() {
    let dir = initialized_project();
    let output = orch(dir.path()).arg("doctor").output().expect("run");
    assert_eq!(output.status.code(), Some(0));
    let text = stdout_of(&output);
    assert!(text.contains("of 8 adapters ready"), "{text}");
    assert!(text.contains(".orchestry/   exists ·"), "{text}");
}

#[test]
fn doctor_with_a_project_and_no_daemon_reports_discovery_only() {
    let dir = initialized_project_unowned();
    let output = orch(dir.path()).arg("doctor").output().expect("run");
    assert_eq!(output.status.code(), Some(7), "{}", stderr_of(&output));
    let error = stderr_of(&output);
    assert!(error.contains("No orch daemon is running for"), "{error}");
    assert!(error.contains("orch daemon start"), "{error}");
    assert!(!stdout_of(&output).contains("adapters ready"));
}

#[test]
fn doctor_json_prints_the_two_header_lines_before_the_json() {
    let dir = initialized_project();
    let output = orch(dir.path())
        .args(["--json", "doctor"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(0));

    let text = stdout_of(&output);
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some(""));
    assert_eq!(
        lines.next(),
        Some("  orch doctor · checking adapters and dependencies")
    );
    assert_eq!(lines.next(), Some(""));

    // The rest is the report, so `doctor --json` stdout is not pure JSON.
    let json_start = text.find('{').expect("a JSON object");
    let report: serde_json::Value =
        serde_json::from_str(&text[json_start..]).expect("the report parses");
    assert_eq!(report["adaptersTotal"], 8);
    assert!(report["checks"].as_array().expect("checks").len() >= 12);
}

#[test]
fn every_declared_command_is_wired() {
    // The ratchet that replaced `… is not wired yet`: there is no such
    // command any more, so the assertion is that no command *claims* to be
    // unwired. `orch tui` was the last one, and it needs a TTY, so it is
    // checked for the message rather than for success.
    // `run --all` is a daemon RPC since S2a-cli.
    let dir = initialized_project();
    for argv in [vec!["tui"], vec!["run", "--all"], vec!["org", "list"]] {
        let output = orch(dir.path()).args(&argv).output().expect("run");
        let stderr = stderr_of(&output);
        assert!(
            !stderr.contains("not wired yet"),
            "orch {}: {stderr}",
            argv.join(" ")
        );
    }
}

#[test]
fn status_reports_the_project_and_emits_claimed_as_an_array() {
    // From outside: `claimed` must be an array, not `{}`.
    let dir = initialized_project();

    let output = orch(dir.path()).arg("status").output().expect("run");
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    assert!(
        stdout_of(&output).starts_with("\norch · "),
        "{}",
        stdout_of(&output)
    );

    let output = orch(dir.path())
        .args(["--json", "status"])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(0));
    let report: serde_json::Value = serde_json::from_str(&stdout_of(&output)).expect("pure JSON");
    assert!(report["tasks"].is_array());
    assert!(report["agents"].is_array());
    assert!(
        report["state"]["claimed"].is_array(),
        "claimed must be an array, got {}",
        report["state"]["claimed"]
    );
}

// ── S2a-cli contracts: caller identity and the dashboard's flags ────────────

/// Add a shell agent and return its id.
fn add_agent(dir: &Path, name: &str) -> String {
    let output = orch(dir)
        .args([
            "--json",
            "agent",
            "add",
            name,
            "--adapter",
            "shell",
            "--command",
            "true",
        ])
        .output()
        .expect("run");
    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let value: serde_json::Value = serde_json::from_str(&stdout_of(&output)).expect("pure JSON");
    value["id"].as_str().expect("an agent id").to_owned()
}

/// Send `body` to `to` with the given extra root args/env and return the
/// sender the daemon recorded, read back from the recipient's inbox.
fn sender_of_a_message(
    dir: &Path,
    to: &str,
    root_args: &[&str],
    agent_env: Option<&str>,
) -> String {
    let mut send = orch(dir);
    send.args(root_args).args(["msg", "send", to, "hello"]);
    match agent_env {
        Some(id) => send.env("ORCH_AGENT_ID", id),
        None => send.env_remove("ORCH_AGENT_ID"),
    };
    let sent = send.output().expect("run");
    assert_eq!(sent.status.code(), Some(0), "{}", stderr_of(&sent));
    let inbox = orch(dir)
        .args(["--json", "msg", "inbox", to])
        .output()
        .expect("run");
    assert_eq!(inbox.status.code(), Some(0), "{}", stderr_of(&inbox));
    let messages: serde_json::Value = serde_json::from_str(&stdout_of(&inbox)).expect("pure JSON");
    messages
        .as_array()
        .and_then(|all| all.last())
        .and_then(|message| message["from_agent_id"].as_str())
        .expect("a delivered message")
        .to_owned()
}

#[test]
fn root_agent_flag_before_the_command_is_the_senders_identity() {
    let dir = initialized_project();
    let caller = add_agent(dir.path(), "caller");
    let target = add_agent(dir.path(), "target");

    let sender = sender_of_a_message(dir.path(), &target, &["--agent", &caller], None);

    assert_eq!(sender, caller);
}

#[test]
fn root_agent_flag_wins_over_orch_agent_id() {
    let dir = initialized_project();
    let flagged = add_agent(dir.path(), "flagged");
    let from_env = add_agent(dir.path(), "from-env");
    let target = add_agent(dir.path(), "target");

    let sender = sender_of_a_message(dir.path(), &target, &["--agent", &flagged], Some(&from_env));

    assert_eq!(sender, flagged);
}

#[test]
fn orch_agent_id_is_the_identity_when_no_flag_is_given() {
    let dir = initialized_project();
    let from_env = add_agent(dir.path(), "from-env");
    let target = add_agent(dir.path(), "target");

    let sender = sender_of_a_message(dir.path(), &target, &[], Some(&from_env));

    assert_eq!(sender, from_env);
}

#[test]
fn without_any_identity_a_message_is_sent_by_cli() {
    let dir = initialized_project();
    let target = add_agent(dir.path(), "target");

    let sender = sender_of_a_message(dir.path(), &target, &[], None);

    assert_eq!(sender, "cli");
}

#[test]
fn msg_list_agent_still_filters_instead_of_naming_the_caller() {
    // `--agent` after the command is the local filter, not an identity.
    let dir = initialized_project();
    let one = add_agent(dir.path(), "one");
    let two = add_agent(dir.path(), "two");
    for to in [&one, &two] {
        let sent = orch(dir.path())
            .args(["msg", "send", to, "for-me"])
            .output()
            .expect("run");
        assert_eq!(sent.status.code(), Some(0), "{}", stderr_of(&sent));
    }

    let output = orch(dir.path())
        .args(["--json", "msg", "list", "--agent", &one])
        .output()
        .expect("run");

    assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
    let listed: serde_json::Value = serde_json::from_str(&stdout_of(&output)).expect("pure JSON");
    let recipients: Vec<&str> = listed
        .as_array()
        .expect("an array")
        .iter()
        .filter_map(|message| message["to_agent_id"].as_str())
        .collect();
    assert_eq!(recipients, [one.as_str()]);
}

#[test]
fn tui_no_longer_accepts_the_owner_only_flags() {
    // The dashboard is a client: it neither observes instead of owning, nor
    // listens for peers, nor names a peer. Those moved to `orch daemon start`.
    let dir = initialized_project();
    for (argv, flag) in [
        (vec!["tui", "--observe"], "--observe"),
        (vec!["tui", "--listen", "127.0.0.1:0"], "--listen"),
        (vec!["tui", "--peer-name", "x"], "--peer-name"),
    ] {
        let output = orch(dir.path()).args(&argv).output().expect("run");
        assert_eq!(output.status.code(), Some(1), "orch {}", argv.join(" "));
        assert_eq!(
            stderr_of(&output),
            format!("error: unknown option '{flag}'\n"),
            "orch {}",
            argv.join(" ")
        );
    }
}

#[test]
fn the_three_binary_names_are_the_same_program() {
    let dir = empty_project();
    for binary in ["orch", "orchestry", "ao"] {
        let mut command = Command::cargo_bin(binary).expect("binary");
        daemon::switch_fixture::apply_paths(&mut command, dir.path());
        let output = command
            .current_dir(dir.path())
            .arg("--version")
            .output()
            .expect("run");
        assert_eq!(
            stdout_of(&output).trim(),
            env!("CARGO_PKG_VERSION"),
            "{binary}"
        );
    }
}
