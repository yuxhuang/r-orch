//! ARCHITECTURE A2: what happens when several `orch` processes add tasks to one
//! project at once.
//!
//! Up to 0.13.0 every one-shot `task add` wrote the index itself, so two of
//! them racing lost an update (D10). Since the daemon owns the project, each
//! `orch` process is a client and the daemon is the only writer, so
//! concurrent adds from separate processes now lose nothing. A project is a
//! SQLite project: `init` writes `.orch-project` and records, under the data
//! home, a data directory that must be disjoint from the project. The harness
//! starts an explicit foreground daemon on a private short socket, as every
//! binary-level test does; the stress test in orch-cli
//! (`tests/stress_single_writer.rs`) is the broader proof.
//!
//! Asserted:
//!
//! 1. Every add succeeds and returns its own id.
//! 2. `task list` names exactly those ids: no add is lost or invented.
//! 3. After a clean stop and a new start it names them again.
//!
//! A command the busy daemon did not admit ran nothing, so it is sent again
//! (`orch-cli/tests/common/admission.rs`) and counted.

#[path = "../../orch-cli/tests/common/admission.rs"]
mod admission;
#[path = "../../orch-cli/tests/common/hang.rs"]
mod hang;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::{BufRead, BufReader};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::AtomicU64;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const TASKS: usize = 12;
const ISOLATION_SCENARIOS_COMPLETED: &str = "concurrent-index isolation scenarios completed";

/// The switch draft's restriction, as `orch-cli/tests/common/switch_fixture.rs`
/// states it: this daemon starts only in this repository's CI workflow, on
/// Linux. That helper cannot be included here, because it names
/// `CARGO_BIN_EXE_orch`, which only orch-cli's own tests are given.
const WORKFLOW_IDENTITY: [&str; 3] = ["GITHUB_ACTIONS", "GITHUB_REPOSITORY", "GITHUB_WORKFLOW_REF"];

#[track_caller]
fn require_hosted_ci() {
    let [actions, repository, workflow] = WORKFLOW_IDENTITY.map(|key| std::env::var(key).ok());
    let workflow = workflow.as_deref().and_then(|workflow| {
        workflow.strip_prefix("yuxhuang/r-orch/.github/workflows/ci.yml@refs/")
    });
    assert!(
        cfg!(target_os = "linux")
            && actions.as_deref() == Some("true")
            && repository.as_deref() == Some("yuxhuang/r-orch")
            && workflow.is_some_and(|reference| {
                !reference.is_empty() && !reference.chars().any(char::is_whitespace)
            }),
        "S-1 switch-draft daemon fixtures require a Linux GitHub Actions job for yuxhuang/r-orch/.github/workflows/ci.yml"
    );
}

struct Harness {
    /// Holds the project, `HOME` and the data home side by side: `init`
    /// refuses a data directory inside the project.
    _scratch: tempfile::TempDir,
    project: PathBuf,
    home: PathBuf,
    data_home: PathBuf,
    rust: PathBuf,
    /// Short directory for `ORCH_SOCKET`: a temp project path can exceed the
    /// 104-byte Unix socket limit on macOS.
    socket_dir: tempfile::TempDir,
    /// Commands sent again after an admission refusal.
    resends: AtomicU64,
    /// The foreground daemon, while this fixture runs one.
    daemon: RefCell<Option<Child>>,
}

/// Where cargo put this build's binaries.
///
/// Derived rather than hard-coded as `<repo>/target`: the target directory
/// moves with `CARGO_TARGET_DIR`, and a stale or foreign `target/debug/orch`
/// is the dangerous failure here — the test would spawn a *different build*
/// and report green about code that was never exercised. Build artifacts from
/// two trees hash identically, so nothing else would notice.
fn target_dir(repo_root: &Path) -> PathBuf {
    match std::env::var_os("CARGO_TARGET_DIR") {
        Some(dir) => PathBuf::from(dir),
        None => repo_root.join("target"),
    }
}

// Both direct Git and Git launched inside the CLI must use the fixture's
// repository, index and config rather than an ambient hook's overrides.
fn scrub_git_env(command: &mut Command) {
    for name in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_CONFIG",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
    ] {
        command.env_remove(name);
    }
}

impl Harness {
    /// A missing binary fails loudly rather than skipping: cargo hides an
    /// `eprintln` for a passing test, so the whole file would report green
    /// while asserting nothing.
    fn new() -> Harness {
        let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let profile = if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        };
        let rust = target_dir(&repo_root).join(profile).join("orch");

        assert!(
            rust.exists(),
            "{} is missing — run `cargo build -p orch-cli`",
            rust.display()
        );

        let scratch = tempfile::Builder::new()
            .prefix("r-orch-a2-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("tempdir");
        let base = scratch.path().canonicalize().expect("scratch directory");
        let project = base.join("p");
        std::fs::create_dir(&project).expect("project directory");
        orch_core::test_support::assert_hermetic(&project);
        let home = base.join("home");
        std::fs::create_dir_all(home.join(".orchestry")).expect("harness home");
        let data_home = base.join("p-data");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&data_home)
            .expect("private data home");
        // A warm update-check cache, so no update check goes to the network.
        std::fs::write(
            home.join(".orchestry/update-check.json"),
            format!(
                "{{\"latest\":\"1.0.34\",\"checked_at\":{}}}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis())
                    .unwrap_or(0)
            ),
        )
        .expect("seed update cache");

        let socket_dir = tempfile::Builder::new()
            .prefix("a2")
            .tempdir()
            .expect("socket dir");
        // The daemon refuses a socket directory others can read.
        std::fs::set_permissions(socket_dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("socket dir mode");
        let harness = Harness {
            _scratch: scratch,
            project,
            home,
            data_home,
            rust,
            socket_dir,
            resends: AtomicU64::new(0),
            daemon: RefCell::new(None),
        };
        harness.git(&["init", "--initial-branch=main"]);
        harness.git(&["config", "user.email", "a2@r-orch.test"]);
        harness.git(&["config", "user.name", "A2"]);
        harness.git(&["commit", "--allow-empty", "-m", "Initial commit"]);
        let init = harness.run_rust(&["init", "--name", "a2", "--adapter", "shell"]);
        assert!(
            init.status.success(),
            "init failed: {}",
            String::from_utf8_lossy(&init.stderr)
        );
        harness
    }

    fn git(&self, args: &[&str]) {
        let mut git = Command::new("git");
        scrub_git_env(&mut git);
        let status = git
            .args(args)
            .current_dir(&self.project)
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.home)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", self.home.join(".gitconfig"))
            .output()
            .expect("git");
        assert!(status.status.success(), "git {args:?} failed");
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.rust);
        scrub_git_env(&mut command);
        command
            .current_dir(&self.project)
            .env("HOME", &self.home)
            .env("USERPROFILE", &self.home)
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                self.home.join(".orchestry/global.yml"),
            )
            .env("ORCH_PROJECT_ROOT", &self.project)
            .env("ORCH_SOCKET", self.socket())
            .env("ORCH_DATA_HOME", &self.data_home)
            .env_remove("ORCH_DATA_DIR")
            .env("CI", "1")
            .env("NO_COLOR", "1")
            .env_remove("ORCH_AGENT_ID")
            .env_remove("ORCH_AGENT_NAME")
            .env_remove("ORCH_TASK_ID")
            .stdin(std::process::Stdio::null());
        command
    }

    fn socket(&self) -> PathBuf {
        self.socket_dir.path().join("s")
    }

    /// The data directory `init` recorded for this project.
    fn data_dir(&self) -> PathBuf {
        let pointer = std::fs::read_to_string(self.project.join(".orch-project"))
            .expect("init wrote the project pointer");
        orch_infra::data_dir::paths::read_project_record(
            &self.data_home,
            pointer.trim_end_matches('\n'),
        )
        .expect("init recorded the data directory")
    }

    /// The discovery record a serving daemon keeps.
    fn endpoint_record(&self) -> PathBuf {
        self.data_dir().join("run/daemon.json")
    }

    /// Start the project's daemon explicitly (nothing starts one implicitly),
    /// in the foreground, and wait until it listens.
    fn start_daemon(&self) {
        require_hosted_ci();
        assert!(
            self.daemon.borrow().is_none(),
            "this fixture already runs a daemon"
        );
        let errors = self.socket_dir.path().join("daemon.err");
        let mut child = self
            .command()
            .args(["daemon", "start"])
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(&errors).expect("daemon stderr file"))
            .spawn()
            .expect("spawn `orch daemon start`");
        let stdout = child.stdout.take().expect("piped stdout");
        // In custody before anything else can fail.
        *self.daemon.borrow_mut() = Some(child);
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            // Read to the end, so a later line never meets a closed pipe.
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = send.send(line);
            }
        });
        let listening = format!("listening {}", self.socket().display());
        let deadline = Instant::now() + hang::HANG_LIMIT;
        loop {
            match lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(line) if line == listening => return,
                Ok(_) => {}
                Err(why) => panic!(
                    "daemon start did not report `{listening}` ({why}): {}",
                    std::fs::read_to_string(&errors).unwrap_or_default()
                ),
            }
        }
    }

    fn stop_daemon(&self) {
        let record = self.endpoint_record();
        let output = self.run_rust(&["daemon", "stop"]);
        assert!(
            output.status.success(),
            "daemon stop failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let child = self.daemon.borrow_mut().take().expect("a started daemon");
        assert!(
            reap(child).is_some_and(|status| status.success()),
            "the stopped daemon did not exit cleanly"
        );
        assert!(
            !record.exists(),
            "a stopped daemon left its endpoint record"
        );
    }

    fn restart_daemon(&self) {
        self.stop_daemon();
        self.start_daemon();
    }

    fn run_rust(&self, args: &[&str]) -> Output {
        self.admitted(args, None)
    }

    /// The output of `orch <args>`, sent again while refused at admission.
    /// `first` is the first attempt if the caller has already spawned it.
    fn admitted(&self, args: &[&str], mut first: Option<std::process::Child>) -> Output {
        admission::until_admitted(
            Instant::now() + hang::HANG_LIMIT,
            &self.resends,
            &args,
            |out: &Output| admission::cli_not_admitted(out.status.code(), &out.stderr),
            || match first.take() {
                Some(child) => child.wait_with_output().expect("wait"),
                None => self.command().args(args).output().expect("run orch"),
            },
        )
    }
}

/// The exit status of a child told to stop. One still running at the hang limit
/// is killed and reaped, and has none.
fn reap(mut child: Child) -> Option<ExitStatus> {
    let deadline = Instant::now() + hang::HANG_LIMIT;
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            return Some(status);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    None
}

impl Drop for Harness {
    /// Never leave a daemon behind, even when an assertion failed.
    fn drop(&mut self) {
        let Some(mut child) = self.daemon.get_mut().take() else {
            return;
        };
        if !self.run_rust(&["daemon", "stop"]).status.success() {
            let _ = child.kill();
        }
        let status = reap(child);
        // Do not hide a failed stop, or double-panic during another failure.
        if !std::thread::panicking() {
            assert!(
                status.is_some_and(|status| status.success()),
                "fixture daemon survived Drop"
            );
            assert!(
                !self.endpoint_record().exists(),
                "fixture daemon left its endpoint record"
            );
        }
    }
}

impl Harness {
    /// Ids reported by `task list --json`.
    fn listed_ids(&self) -> BTreeSet<String> {
        let output = self.run_rust(&["task", "list", "--json"]);
        assert!(
            output.status.success(),
            "task list failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: serde_json::Value =
            serde_json::from_slice(&output.stdout).expect("list emitted JSON");
        value
            .as_array()
            .expect("array")
            .iter()
            .map(|task| task["id"].as_str().expect("id").to_owned())
            .collect()
    }
}

/// The id a successful `task add --quiet` printed.
fn added_id(output: &Output) -> String {
    assert!(
        output.status.success(),
        "a `task add` failed outright: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let id = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    assert!(id.starts_with("tsk_"), "{id}");
    id
}

/// Fire `task add` from separate processes at once and check the three
/// invariants. Separate processes, so only the single daemon writer can keep
/// the index complete.
#[test]
fn concurrent_index_mutation_through_the_daemon_loses_nothing() {
    let harness = Harness::new();
    harness.start_daemon();

    let mut children = Vec::new();
    for n in 0..TASKS {
        let title = format!("task {n}");
        let child = harness
            .command()
            .args(["task", "add", &title, "--quiet"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn task add");
        children.push((title, child));
    }
    let mut added = BTreeSet::new();
    for (title, child) in children {
        let output = harness.admitted(&["task", "add", &title, "--quiet"], Some(child));
        // 1. Every add has its own id.
        assert!(added.insert(added_id(&output)), "two adds returned one id");
    }
    assert_eq!(added.len(), TASKS);

    // 2. One writer: nothing lost, nothing invented.
    assert_eq!(
        harness.listed_ids(),
        added,
        "a task add was lost or invented"
    );

    // 3. A clean stop and a new start keep every task.
    harness.restart_daemon();
    assert_eq!(
        harness.listed_ids(),
        added,
        "a restart must keep every added task"
    );
}

/// The same adds run strictly sequentially, as the control for the helpers
/// and the daemon start-up above.
#[test]
fn sequential_adds_lose_nothing() {
    let harness = Harness::new();
    harness.start_daemon();

    let mut added = BTreeSet::new();
    for n in 0..6 {
        let title = format!("task {n}");
        let output = harness.run_rust(&["task", "add", &title, "--quiet"]);
        assert!(added.insert(added_id(&output)), "two adds returned one id");
    }

    assert_eq!(added.len(), 6);
    assert_eq!(harness.listed_ids(), added);
    harness.restart_daemon();
    assert_eq!(harness.listed_ids(), added);
}

/// A sanity check on the helpers themselves, so a green result above cannot
/// come from reading the wrong directory.
#[test]
fn the_helpers_read_the_directory_they_claim_to() {
    let harness = Harness::new();
    let data = harness.data_dir();
    assert!(
        data.starts_with(&harness.data_home) && !data.starts_with(&harness.project),
        "{} is not this fixture's data directory",
        data.display()
    );
    assert!(data.join("orch.db").is_file(), "init created no database");
    // `init` starts no daemon.
    assert!(!harness.endpoint_record().exists());

    harness.start_daemon();
    assert!(
        harness.endpoint_record().is_file(),
        "the daemon serves another data directory"
    );
    assert!(
        harness.listed_ids().is_empty(),
        "a fresh project has no tasks"
    );

    let output = harness.run_rust(&["task", "add", "one", "--quiet"]);
    let id = added_id(&output);
    assert_eq!(harness.listed_ids(), BTreeSet::from([id.clone()]));
    harness.restart_daemon();
    assert_eq!(harness.listed_ids(), BTreeSet::from([id]));
}

/// Runs only in a subprocess whose ambient project is a synthetic decoy.
#[test]
fn project_isolation_child() {
    if std::env::var_os("CONCURRENT_INDEX_ISOLATION_CHILD").is_none() {
        return;
    }
    the_helpers_read_the_directory_they_claim_to();
    sequential_adds_lose_nothing();
    concurrent_index_mutation_through_the_daemon_loses_nothing();
    println!("{ISOLATION_SCENARIOS_COMPLETED}");
}

type Files = BTreeMap<PathBuf, Vec<u8>>;

fn project_contents(root: &Path) -> Files {
    fn visit(root: &Path, dir: &Path, files: &mut Files) {
        for entry in std::fs::read_dir(dir).expect("read decoy directory") {
            let entry = entry.expect("decoy entry");
            let kind = entry.file_type().expect("decoy file type");
            if kind.is_dir() {
                visit(root, &entry.path(), files);
            } else if kind.is_file() {
                files.insert(
                    entry.path().strip_prefix(root).unwrap().to_owned(),
                    std::fs::read(entry.path()).expect("read decoy file"),
                );
            }
        }
    }
    let mut files = Files::new();
    visit(root, root, &mut files);
    files
}

fn names(dir: &Path) -> BTreeSet<OsString> {
    std::fs::read_dir(dir)
        .expect("read decoy directory")
        .map(|entry| entry.expect("decoy entry").file_name())
        .collect()
}

/// What the decoy owns on disk. A running daemon may write its database at any
/// time, so then the data directory is compared by the names in it, beside the
/// project records and the daemon's own record; the tasks are compared through
/// `task list`. A stopped decoy is compared byte for byte.
#[derive(Debug, PartialEq)]
struct DecoyState {
    project: Files,
    home: Files,
    data_home_names: BTreeSet<OsString>,
    data_dir_names: BTreeSet<OsString>,
    data: Vec<Files>,
}

fn decoy_state(decoy: &Harness, running: bool) -> DecoyState {
    let data_dir = decoy.data_dir();
    let data = if running {
        vec![
            project_contents(&decoy.data_home.join("projects")),
            project_contents(&data_dir.join("run")),
        ]
    } else {
        vec![
            project_contents(&decoy.data_home),
            project_contents(&data_dir),
        ]
    };
    DecoyState {
        project: project_contents(&decoy.project),
        home: project_contents(&decoy.home),
        data_home_names: names(&decoy.data_home),
        data_dir_names: names(&data_dir),
        data,
    }
}

fn assert_inherited_project_is_untouched(running: bool) {
    // The child below starts daemons under this job's identity.
    require_hosted_ci();
    let decoy = Harness::new();
    // An unborn repository exposes init's first-commit path; a staged index
    // makes redirected index writes observable even when HEAD already exists.
    if !running {
        std::fs::remove_dir_all(decoy.project.join(".git")).expect("remove decoy git");
        decoy.git(&["init", "--initial-branch=main"]);
        decoy.git(&["config", "user.email", "a2@r-orch.test"]);
        decoy.git(&["config", "user.name", "A2"]);
    }
    std::fs::write(decoy.project.join("staged.txt"), "decoy staged sentinel\n")
        .expect("write staged decoy");
    decoy.git(&["add", "staged.txt"]);
    let mut sentinel = BTreeSet::new();
    if running {
        decoy.start_daemon();
        let output = decoy.run_rust(&["task", "add", "decoy sentinel", "--quiet"]);
        sentinel.insert(added_id(&output));
        assert_eq!(decoy.listed_ids(), sentinel);
    }
    let before = decoy_state(&decoy, running);
    let mut child = Command::new(std::env::current_exe().expect("test executable"));
    child
        .args(["--exact", "project_isolation_child", "--nocapture"])
        .env_clear()
        .envs(std::env::var_os("CARGO_TARGET_DIR").map(|dir| ("CARGO_TARGET_DIR", dir)))
        .envs(WORKFLOW_IDENTITY.map(|key| {
            (
                key,
                std::env::var_os(key).expect("checked workflow identity"),
            )
        }))
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", &decoy.home)
        .env("TMPDIR", std::env::temp_dir())
        .env("XDG_CONFIG_HOME", &decoy.home)
        .env("XDG_CACHE_HOME", &decoy.home)
        .env("XDG_DATA_HOME", &decoy.home)
        .env("XDG_RUNTIME_DIR", decoy.socket_dir.path())
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            decoy.home.join("global.yml"),
        )
        .env("ORCH_PROJECT_ROOT", &decoy.project)
        .env("ORCH_SOCKET", decoy.socket())
        .env("ORCH_DATA_HOME", &decoy.data_home)
        .env("ORCH_DATA_DIR", decoy.data_dir())
        // Git hooks can export these even when HOME and cwd are private.
        .env("GIT_DIR", decoy.project.join(".git"))
        .env("GIT_WORK_TREE", &decoy.project)
        .env("GIT_INDEX_FILE", decoy.project.join(".git/index"))
        .env("CONCURRENT_INDEX_ISOLATION_CHILD", "1")
        .current_dir(&decoy.project);
    let output = child.output().expect("run isolated regression child");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(ISOLATION_SCENARIOS_COMPLETED),
        "isolation child did not complete its scenario: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        decoy_state(&decoy, running),
        before,
        "fixture setup, commands and Drop must leave decoy files, data and daemon record unchanged"
    );
    if running {
        assert_eq!(
            decoy.listed_ids(),
            sentinel,
            "decoy daemon must still answer after fixture teardown"
        );
    } else {
        assert!(!decoy.project.join(".orchestry/daemon.json").exists());
        assert!(!decoy.endpoint_record().exists());
        assert!(!decoy.socket().exists());
    }
    assert!(
        output.status.success(),
        "isolation child failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn inherited_stopped_decoy_is_untouched_after_fixture_teardown() {
    assert_inherited_project_is_untouched(false);
}

#[test]
fn inherited_running_decoy_is_untouched_after_fixture_teardown() {
    assert_inherited_project_is_untouched(true);
}
