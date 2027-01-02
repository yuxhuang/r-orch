//! Dispatch-level proof, through the real `orch` binary and a fake
//! `opencode`, of the native OpenCode contract (owner decision, 30 Dec): the
//! installed CLI is taken as recent enough.
//!
//! * No `--version` or `run --help` helper is started before a run, whatever
//!   version the fake would report.
//! * A level the table allows reaches the model argument exactly once, as
//!   `#level`.
//! * The table's refusals and warnings are unchanged: on a model the table
//!   does not know, a new spelling is refused before any model child, and a
//!   legacy spelling is ignored with a warning the operator sees.
//!
//! The wrapper installed by [`Sandbox`] keeps helper invocations apart, so
//! `recorded("opencode")` lists model children only.

mod token_eco_support;

use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

use orch_core::store::intents::IntentPayload;
use orch_core::store::{Caller, Lane, Principal, StorageExt};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use serde_json::Value;
use token_eco_support::daemon;
use token_eco_support::{Out, Sandbox, new_reader, store_agent_model};

const MODEL: &str = "openrouter/anthropic/claude-opus-5.5";
/// A model the effort table does not know.
const UNKNOWN: &str = "custom/unknown-model";

struct Dispatched {
    sb: Sandbox,
    agent: String,
    task: String,
    out: Out,
    model_argv: Vec<Vec<String>>,
}

/// A project holding one OpenCode agent with `effort` and one task for it,
/// not yet run.
///
/// **Without a daemon**: `run --watch` (through [`watch_output`]) is itself a
/// daemon start and must not find a second one already owning the project.
fn seeded(effort: &str) -> Dispatched {
    let mut d = seeded_owned(effort, "2.1.2");
    let configured = d.sb.run(
        &new_reader(),
        &["config", "set", "scheduling.poll_interval_ms", "100"],
        None,
    );
    assert!(configured.ok(), "{}", configured.all());
    d.sb.stop_daemon();
    d
}

/// [`seeded`], with the project's own test daemon: for [`dispatch`], which
/// sends `orch run` — a daemon RPC since S2a-cli — rather than starting one.
fn seeded_owned(effort: &str, version: &str) -> Dispatched {
    seeded_in(
        Sandbox::new_owned_with_version(&new_reader(), version),
        effort,
    )
}

fn seeded_in(sb: Sandbox, effort: &str) -> Dispatched {
    let new = new_reader();
    let id = sb.seed_agent(&new, "Oc", "opencode", Some(MODEL), Some(effort));
    let task = sb.run(
        &new,
        &["task", "add", "wire gate", "--assignee", &id, "--quiet"],
        None,
    );
    assert!(task.ok(), "{}", task.all());
    Dispatched {
        sb,
        agent: id,
        task: task.stdout.trim().to_owned(),
        out: Out {
            code: 0,
            stdout: String::new(),
            stderr: String::new(),
        },
        model_argv: Vec::new(),
    }
}

/// [`seeded`] with a stored legacy level on a model the table does not know:
/// the state in which the native path ignores the level and says so.
fn seeded_ignored() -> Dispatched {
    let d = seeded("high");
    store_agent_model(&d.sb.project, &d.agent, UNKNOWN);
    d
}

/// Run the task on a daemon whose fake `opencode` reports `version`.
fn dispatch(version: &str, effort: &str) -> Dispatched {
    run_task(seeded_owned(effort, version))
}

/// [`dispatch`] with the stored model replaced by [`UNKNOWN`].
fn dispatch_on_unknown_model(version: &str, effort: &str) -> Dispatched {
    let mut d = seeded_owned(effort, version);
    d.sb.stop_daemon();
    store_agent_model(&d.sb.project, &d.agent, UNKNOWN);
    d.sb.start_daemon(version);
    run_task(d)
}

/// `orch run`, with the helper log cleared right before it.
fn run_task(mut d: Dispatched) -> Dispatched {
    d.sb.clear_helpers();
    // `orch run` is a daemon RPC since S2a-cli.
    d.out = d.sb.run(&new_reader(), &["run", &d.task], None);
    d.model_argv = d.sb.recorded("opencode");
    d
}

/// Reap the foreground owner even when a fixture assertion fails.
struct Foreground {
    child: Child,
    reaped: bool,
}

impl Drop for Foreground {
    fn drop(&mut self) {
        if !self.reaped {
            let pid = nix::unistd::Pid::from_raw(self.child.id().try_into().unwrap());
            let _ = nix::sys::signal::killpg(pid, nix::sys::signal::Signal::SIGKILL);
            let _ = self.child.wait();
        }
    }
}

/// `run --watch` is a foreground daemon. Capture its stderr until the seeded
/// task is done, then stop it cleanly so the count includes shutdown output.
fn watch_output(d: &Dispatched, version: &str) -> String {
    daemon_output(d, version, &["run", "--watch"])
}

fn daemon_output(d: &Dispatched, version: &str, args: &[&str]) -> String {
    daemon::switch_fixture::require_hosted_ci();
    let new = new_reader();
    let (short, socket) = daemon::short_socket();
    let stderr_path = short.path().join("foreground.err");
    let mut cmd = d.sb.command(&new);
    daemon::apply_env(&mut cmd, &socket, short.path());
    d.sb.clear_helpers();
    let child = cmd
        .args(args)
        .env("ORCH_FAKE_VERSION", version)
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&stderr_path).unwrap())
        .stdin(Stdio::null())
        .process_group(0)
        .spawn()
        .expect("spawn daemon owner");
    let mut foreground = Foreground {
        child,
        reaped: false,
    };
    let detached = args.contains(&"--detach");
    if detached {
        let status = foreground.child.wait().unwrap();
        foreground.reaped = true;
        assert!(
            status.success(),
            "detached start failed: {}",
            std::fs::read_to_string(&stderr_path).unwrap()
        );
    }
    // Query through the same isolated endpoint; no direct state-file reads.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut done = false;
    while Instant::now() < deadline {
        if !detached && foreground.child.try_wait().unwrap().is_some() {
            break;
        }
        let mut query = d.sb.command(&new);
        daemon::apply_env(&mut query, &socket, short.path());
        let out = query
            .args(["--json", "task", "show", &d.task])
            .output()
            .unwrap();
        if out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).unwrap()["status"] == "done"
        {
            done = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut stop = d.sb.command(&new);
    daemon::apply_env(&mut stop, &socket, short.path());
    let stopped = stop.args(["daemon", "stop"]).output().unwrap();
    if !stopped.status.success() {
        let _ = foreground.child.kill();
    }
    let status = foreground.child.wait().unwrap();
    foreground.reaped = true;
    let seen = if detached {
        std::fs::read_to_string(d.sb.root().join("daemon.log")).unwrap()
    } else {
        std::fs::read_to_string(stderr_path).unwrap()
    };
    assert!(done, "foreground task never completed: {status}: {seen}");
    assert!(stopped.status.success(), "stop failed: {stopped:?}");
    assert!(status.success(), "foreground exit {status}: {seen}");
    let children = d.sb.recorded("opencode");
    assert_eq!(children.len(), 1, "one model child");
    assert_eq!(model_of(&children[0]), Some(UNKNOWN), "{:?}", children[0]);
    d.sb.assert_no_helper();
    seen
}

/// The value after `--model` / `-m` of one recorded invocation.
fn model_of(argv: &[String]) -> Option<&str> {
    argv.iter()
        .position(|a| a == "--model" || a == "-m")
        .and_then(|i| argv.get(i + 1))
        .map(String::as_str)
}

/// One model child, the level on its model argument exactly once, and no
/// helper process.
fn assert_level_once(d: &Dispatched, level: &str) {
    assert!(d.out.ok(), "orch run: {}", d.out.all());
    assert_eq!(d.model_argv.len(), 1, "one model child: {}", d.out.all());
    let argv = &d.model_argv[0];
    assert_eq!(model_of(argv), Some(format!("{MODEL}#{level}").as_str()));
    let suffixed = argv
        .iter()
        .filter(|a| a.starts_with(&format!("{MODEL}#")))
        .count();
    assert_eq!(suffixed, 1, "{argv:?}");
    d.sb.assert_no_helper();
}

#[test]
fn a_v2_install_receives_exactly_one_variant_suffix() {
    assert_level_once(&dispatch("2.1.2", "high"), "high");
}

#[test]
fn a_v1_install_receives_the_level_exactly_once_with_no_helper_process() {
    assert_level_once(&dispatch("1.9.0", "high"), "high");
}

#[test]
fn an_ignored_legacy_level_is_visible_to_the_operator() {
    let d = seeded_ignored();
    let watched = watch_output(&d, "1.9.0");
    assert!(
        watched.contains("legacy-ignored"),
        "the ignored legacy effort must be visible: {watched}"
    );
}

/// What `orch run` printed, plus the error of each run of the task.
fn refusal_text(d: &Dispatched) -> String {
    let runs =
        d.sb.run(&new_reader(), &["--json", "logs", "--task", &d.task], None);
    assert!(runs.ok(), "logs --task: {}", runs.all());
    let runs: Vec<Value> = serde_json::from_str(&runs.stdout).expect("runs json");
    let mut text = d.out.all();
    for run in &runs {
        text.push('\n');
        text.push_str(run["error"].as_str().unwrap_or_default());
    }
    text
}

#[test]
fn a_new_level_the_table_refuses_starts_no_model_child_and_no_helper() {
    let d = dispatch_on_unknown_model("1.9.0", "xhigh");
    assert!(
        d.model_argv.is_empty(),
        "a model child ran for a refused level: {:?}",
        d.model_argv
    );
    assert!(
        !d.out.ok() || d.out.all().to_lowercase().contains("fail"),
        "the refusal must be visible: {}",
        d.out.all()
    );
    let reported = refusal_text(&d);
    assert!(
        reported.contains("does not accept effort `xhigh`"),
        "not refused by the effort table: {reported}"
    );
    d.sb.assert_no_helper();
}

#[test]
fn an_unparseable_version_still_receives_the_level_once_with_no_helper_process() {
    assert_level_once(&dispatch("not-a-version", "high"), "high");
}

/// Every stored event of the task's only run, via the same CLI an operator or
/// the retry-recovery instructions use.
fn run_events(d: &Dispatched) -> Vec<Value> {
    let new = new_reader();
    let runs = d.sb.run(&new, &["--json", "logs", "--task", &d.task], None);
    assert!(runs.ok(), "logs --task: {}", runs.all());
    let runs: Vec<Value> = serde_json::from_str(&runs.stdout).expect("runs json");
    assert_eq!(runs.len(), 1, "{runs:?}");
    let id = runs[0]["id"].as_str().expect("run id");
    let events = d.sb.run(&new, &["--json", "logs", id], None);
    assert!(events.ok(), "logs RUN: {}", events.all());
    serde_json::from_str(&events.stdout).expect("events json")
}

/// decision-cp2 ruling 8 (contract test): OpenCode `legacy-ignored` is
/// surfaced exactly once on the operator surface and produces zero
/// `agent_output` events of diagnostic origin.
#[test]
fn the_legacy_ignore_is_never_stored_as_agent_output() {
    let d = dispatch_on_unknown_model("1.9.0", "high");
    // Without a warning there would be nothing that could leak.
    assert_eq!(d.model_argv.len(), 1, "one model child: {}", d.out.all());
    assert!(d.out.all().contains("legacy-ignored"), "{}", d.out.all());
    d.sb.assert_no_helper();
    let leaked: Vec<String> = run_events(&d)
        .iter()
        .filter(|e| e["type"] == "agent_output")
        .map(|e| e["data"].to_string())
        .filter(|t| t.contains("legacy-ignored") || t.contains("effort preparation"))
        .collect();
    assert!(
        leaked.is_empty(),
        "a diagnostic was stored as agent_output: {leaked:?}"
    );
}

#[test]
fn the_legacy_ignore_is_surfaced_to_the_operator_exactly_once() {
    let d = seeded_ignored();
    let watched = watch_output(&d, "1.9.0");
    assert_eq!(watched.matches("legacy-ignored").count(), 1, "{watched}");
}

#[test]
fn serve_and_explicit_start_surface_the_diagnostic_once() {
    for args in [&["serve"][..], &["daemon", "start", "--dispatch", "on"][..]] {
        let d = seeded_ignored();
        let watched = daemon_output(&d, "1.9.0", args);
        assert_eq!(
            watched.matches("legacy-ignored").count(),
            1,
            "{args:?}: {watched}"
        );
    }
}

#[test]
fn detached_start_writes_the_diagnostic_once_to_daemon_log() {
    let d = seeded_ignored();
    let logged = daemon_output(
        &d,
        "1.9.0",
        &["daemon", "start", "--detach", "--dispatch", "on"],
    );
    assert_eq!(logged.matches("legacy-ignored").count(), 1, "{logged}");
}

/// What one `orch daemon start --dispatch off` did before any client spoke to it.
struct Start {
    ready: bool,
    stderr: String,
}

/// Run one foreground start with dispatch off on a private socket. Its stderr
/// is read when it announces that it listens, or else once it has exited.
fn start_with_dispatch_off(mut command: Command) -> Start {
    daemon::switch_fixture::require_hosted_ci();
    let (short, socket) = daemon::short_socket();
    let stderr_path = short.path().join("start.err");
    daemon::apply_env(&mut command, &socket, short.path());
    let child = command
        .args(["daemon", "start", "--dispatch", "off"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(&stderr_path).expect("start stderr file"))
        .process_group(0)
        .spawn()
        .expect("spawn daemon start");
    let mut owner = Foreground {
        child,
        reaped: false,
    };
    let lines = daemon::read_lines(owner.child.stdout.take().expect("piped stdout"));
    let listening = format!("listening {}", socket.display());
    let deadline = Instant::now() + Duration::from_secs(60);
    let ready = loop {
        match lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(Some(line)) if line == listening => break true,
            Ok(Some(_)) => {}
            Ok(None) | Err(RecvTimeoutError::Disconnected) => break false,
            Err(RecvTimeoutError::Timeout) => panic!("the start neither listened nor exited"),
        }
    };
    let read = || std::fs::read_to_string(&stderr_path).expect("start stderr");
    let seen = ready.then(read);
    if ready {
        let pid = owner.child.id().try_into().expect("pid fits i32");
        nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGTERM,
        )
        .expect("stop the ready daemon");
    }
    daemon::reap(&mut owner.child, Duration::from_secs(30)).expect("the start exits");
    owner.reaped = true;
    Start {
        ready,
        stderr: seen.unwrap_or_else(read),
    }
}

/// The 1.0 binary hosted CI builds from v1.0.0, as `daemon_lifecycle.rs` uses.
fn file_reference() -> PathBuf {
    let binary = PathBuf::from(
        std::env::var_os("ORCH_E791_FILE_BIN").expect("hosted v1.0.0 reference binary"),
    );
    assert!(
        binary.is_absolute() && binary.is_file(),
        "invalid file reference binary"
    );
    binary
}

/// 1.0 rebuilds its context index from files at start. 1.1 has no such step, so
/// this diagnostic is proven on a FILE project served by 1.0.
#[test]
fn startup_recovery_diagnostic_is_visible_with_dispatch_off_without_raw_payload() {
    daemon::switch_fixture::require_hosted_ci();
    let binary = file_reference();
    let project = daemon::switch_fixture::ProjectDir::new();
    let root = project.path().canonicalize().expect("canonical project");
    let home = daemon::native::scratch(".tmp");
    let file_orch = || {
        let mut command = Command::new(&binary);
        command
            .current_dir(&root)
            .env_clear()
            .env("HOME", home.path())
            .env("PATH", "/usr/bin:/bin")
            .env("NO_COLOR", "1")
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                home.path().join("global.yml"),
            )
            .env("ORCH_PROJECT_ROOT", &root);
        command
    };
    let init = file_orch()
        .args(["init", "--name", "proj", "--adapter", "shell"])
        .env("GIT_AUTHOR_NAME", "Bootstrap Test")
        .env("GIT_AUTHOR_EMAIL", "bootstrap@example.invalid")
        .env("GIT_COMMITTER_NAME", "Bootstrap Test")
        .env("GIT_COMMITTER_EMAIL", "bootstrap@example.invalid")
        .stdin(Stdio::null())
        .output()
        .expect("run the 1.0 init");
    assert!(init.status.success(), "{init:?}");
    assert!(!root.join(".orch-project").exists(), "not a FILE project");
    let context = root.join(".orchestry/context");
    std::fs::create_dir_all(&context).expect("context directory");
    std::fs::write(context.join("broken.json"), "{SECRET=startup-canary").expect("broken context");

    let start = start_with_dispatch_off(file_orch());
    let seen = start.stderr;
    assert!(start.ready, "{seen}");
    assert_eq!(
        seen.matches("Context index rebuild skipped: invalid context entity")
            .count(),
        1,
        "{seen}"
    );
    assert!(!seen.contains("SECRET"), "{seen}");
    assert!(!seen.contains("startup-canary"), "{seen}");
}

/// Leave one pending intent in `project`'s database, written by the typed store.
/// The caller holds no daemon on the project.
fn add_pending_intent(project: &Path) {
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "synthetic intent writer".into(),
    };
    let data = DataDir::acquire(&daemon::native::data_dir(project), &holder)
        .expect("a database no daemon holds");
    let caller = Caller {
        project: std::fs::read_to_string(project.join(".orch-project"))
            .expect("project pointer")
            .trim_end_matches('\n')
            .to_owned(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("typed storage runtime");
    runtime.block_on(async {
        let storage =
            SqliteStorage::open(Arc::new(data), StorageOptions::default()).expect("typed storage");
        let payload = IntentPayload::BlobDelete {
            hash: "0".repeat(64),
        };
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                unit.add_intent(&payload, 0).map(drop)
            })
            .await
            .expect("add the intent");
        storage.close().await.expect("close storage");
    });
}

/// Replace the pending intent's payload while no daemon holds the database, and
/// return the one it had. Raw SQL: the typed store writes no damaged row.
fn replace_intent_payload(project: &Path, payload: &str) -> String {
    const SCRIPT: &str = r#"import sqlite3,sys
c=sqlite3.connect(sys.argv[1])
(old,),=c.execute("SELECT payload FROM intents WHERE done_at IS NULL").fetchall()
c.execute("UPDATE intents SET payload=? WHERE done_at IS NULL",(sys.argv[2],))
c.commit()
c.close()
print(old,end='')"#;
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .args(["-I", "-c", SCRIPT])
        .arg(daemon::native::data_dir(project).join("orch.db"))
        .arg(payload)
        .output()
        .expect("Python sqlite3");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).expect("payload text")
}

/// What a 1.1 start does recover from the database is its pending intents. One
/// damaged row is a real fault: the start refuses and says so once.
#[test]
fn a_damaged_pending_intent_is_reported_once_with_dispatch_off_without_raw_payload() {
    daemon::switch_fixture::require_hosted_ci();
    let sb = Sandbox::new(&new_reader());
    add_pending_intent(&sb.project);
    let whole = replace_intent_payload(&sb.project, "{SECRET=startup-canary");

    let refused = start_with_dispatch_off(sb.command(&new_reader()));
    let seen = refused.stderr;
    assert!(!refused.ready, "the start must refuse: {seen}");
    assert_eq!(
        seen.matches("finish failed: Storage; primary: None")
            .count(),
        1,
        "{seen}"
    );
    assert!(!seen.contains("SECRET"), "{seen}");
    assert!(!seen.contains("startup-canary"), "{seen}");

    // Nothing but the payload was wrong.
    replace_intent_payload(&sb.project, &whole);
    let started = start_with_dispatch_off(sb.command(&new_reader()));
    assert!(started.ready, "{}", started.stderr);
}
