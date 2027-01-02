//! `orch init` started below the root of an existing Git repository.
//!
//! Git discovers the enclosing repository from the start directory. Init must
//! use it: no nested repository, a committed parent keeps its history, index and
//! working tree untouched outside the project. An unborn parent keeps its
//! index and has no first commit, because that would commit outside the project.
//! Inherited routing and inline Git configuration are covered by `init_git.rs`.
use orch_domain::WorkspaceMode;
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths::default_name};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

/// A synthetic parent repository with an outside sibling of the start directories.
///
/// ```text
/// parent/sentinel                  staged (committed when `committed`)
/// parent/staged-outside            staged, never committed by the fixture
/// parent/outside-sibling/file      untracked, beside `sub`
/// parent/sub/subfile               untracked
/// parent/sub/deeper/deepfile       untracked
/// ```
struct Fixture {
    temp: tempfile::TempDir,
    parent: PathBuf,
}

impl Fixture {
    fn new(committed: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        for name in ["home", "tmp", "parent"] {
            fs::create_dir(temp.path().join(name)).unwrap();
        }
        let parent = temp.path().join("parent");
        let fixture = Self { temp, parent };
        let parent = fixture.parent.clone();
        fixture.git(&parent, &["init"]);
        write(&parent.join("sentinel"), "synthetic content\n");
        fixture.git(&parent, &["add", "sentinel"]);
        if committed {
            fixture.git(&parent, &["commit", "-m", "Fixture"]);
        }
        write(&parent.join("staged-outside"), "staged, not committed\n");
        fixture.git(&parent, &["add", "staged-outside"]);
        write(&parent.join("outside-sibling/file"), "outside\n");
        write(&parent.join("sub/subfile"), "sub\n");
        write(&parent.join("sub/deeper/deepfile"), "deeper\n");
        fixture
    }

    fn command(&self, program: &str, cwd: &Path) -> Command {
        let mut cmd = Command::new(program);
        cmd.env_clear()
            .current_dir(cwd)
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.temp.path().join("home"))
            .env("TMPDIR", self.temp.path().join("tmp"))
            .env("XDG_CONFIG_HOME", self.temp.path().join("home"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Bootstrap Test")
            .env("GIT_AUTHOR_EMAIL", "bootstrap@example.invalid")
            .env("GIT_COMMITTER_NAME", "Bootstrap Test")
            .env("GIT_COMMITTER_EMAIL", "bootstrap@example.invalid")
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                self.temp.path().join("home/global.yml"),
            )
            .env("ORCH_PROJECT_ROOT", cwd)
            .env("ORCH_SOCKET", self.temp.path().join("unused.sock"));
        cmd
    }

    fn git(&self, cwd: &Path, args: &[&str]) -> String {
        let mut cmd = self.command("git", cwd);
        cmd.args(args);
        String::from_utf8(run(cmd).stdout).unwrap()
    }

    fn init(&self, cwd: &Path) -> Output {
        let mut cmd = self.command(env!("CARGO_BIN_EXE_orch"), cwd);
        cmd.args(["init", "--adapter", "shell"]);
        run(cmd)
    }

    fn start(&self, relative: &str) -> PathBuf {
        self.parent.join(relative)
    }

    fn head(&self) -> String {
        self.git(&self.parent, &["rev-parse", "--verify", "HEAD"])
            .trim()
            .to_owned()
    }

    fn commit_count(&self) -> u32 {
        self.git(&self.parent, &["rev-list", "--count", "HEAD"])
            .trim()
            .parse()
            .unwrap()
    }

    fn head_tree(&self) -> Vec<String> {
        self.git(&self.parent, &["ls-tree", "-r", "--name-only", "HEAD"])
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

fn write(path: &Path, content: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

fn run(mut cmd: Command) -> Output {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            child.kill().unwrap();
            let output = child.wait_with_output().unwrap();
            panic!(
                "command timed out: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

// Include directory entries, so creating an empty Git directory is observable.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn visit(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let directory = path.is_dir();
            out.insert(
                path.strip_prefix(root).unwrap().to_owned(),
                if directory {
                    None
                } else {
                    Some(fs::read(&path).unwrap())
                },
            );
            if directory {
                visit(root, &path, out);
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

fn assert_unchanged(root: &Path, before: &BTreeMap<PathBuf, Option<Vec<u8>>>) {
    let after = snapshot(root);
    let changed: BTreeSet<_> = before
        .keys()
        .chain(after.keys())
        .filter(|key| before.get(*key) != after.get(*key))
        .collect();
    assert!(changed.is_empty(), "parent repository changed: {changed:?}");
}

/// What every case shares: the parent stays the only repository and the project
/// files land in the start directory only.
fn assert_discovers_parent(fixture: &Fixture, start: &Path, relative: &str) {
    assert!(
        !start.join(".git").exists(),
        "{relative}: init created a nested repository"
    );
    let toplevel = fixture.git(start, &["rev-parse", "--show-toplevel"]);
    assert_eq!(
        fs::canonicalize(toplevel.trim()).unwrap(),
        fs::canonicalize(&fixture.parent).unwrap(),
        "{relative}: Git no longer resolves the parent as the repository"
    );
    let id = default_name(start).expect("derive the fixture project ID");
    assert_eq!(
        fs::read_to_string(start.join(".orch-project")).expect("read the native project pointer"),
        format!("{id}\n"),
        "{relative}: the pointer must name the project at the start directory"
    );
    for ancestor in start.ancestors().skip(1) {
        assert!(
            !ancestor.join(".orchestry").exists() && !ancestor.join(".orch-project").exists(),
            "{relative}: project state leaked into {}",
            ancestor.display()
        );
        if ancestor == fixture.parent {
            break;
        }
    }
}

fn committed_parent_is_preserved(relative: &str) {
    let fixture = Fixture::new(true);
    let start = fixture.start(relative);
    let head = fixture.head();
    let git_dir = fixture.parent.join(".git");
    let before = snapshot(&git_dir);
    fixture.init(&start);
    assert_discovers_parent(&fixture, &start, relative);
    assert_unchanged(&git_dir, &before);
    assert_eq!(fixture.head(), head, "{relative}: HEAD moved");
    assert_eq!(fixture.commit_count(), 1, "{relative}: history grew");
    assert_eq!(
        fixture.head_tree(),
        ["sentinel"],
        "{relative}: init committed more than the fixture did"
    );
    let status = fixture.git(&fixture.parent, &["status", "--porcelain", "-uall"]);
    assert!(
        status.contains("A  staged-outside\n"),
        "{relative}: staged file left the index: {status:?}"
    );
    assert!(
        status.contains("?? outside-sibling/file\n"),
        "{relative}: outside sibling was staged: {status:?}"
    );
}

fn unborn_parent_keeps_its_index_and_uses_shared_workspaces(relative: &str) {
    let fixture = Fixture::new(false);
    let start = fixture.start(relative);
    let head_is_unborn = || {
        fixture
            .command("git", &fixture.parent)
            .args(["rev-parse", "--verify", "--quiet", "HEAD"])
            .output()
            .expect("probe the parent HEAD")
            .status
            .code()
            == Some(1)
    };
    assert!(head_is_unborn(), "fixture parent must be unborn");
    let git_dir = fixture.parent.join(".git");
    let before = snapshot(&git_dir);
    let initialized = fixture.init(&start);
    assert_discovers_parent(&fixture, &start, relative);
    assert!(head_is_unborn(), "{relative}: init created a parent commit");
    assert_unchanged(&git_dir, &before);
    let status = fixture.git(&fixture.parent, &["status", "--porcelain", "-uall"]);
    assert!(
        status.contains("A  staged-outside\n"),
        "{relative}: staged file left the index: {status:?}"
    );
    assert!(
        status.contains("?? outside-sibling/file\n"),
        "{relative}: outside sibling was staged: {status:?}"
    );
    assert!(
        String::from_utf8_lossy(&initialized.stderr).contains(
            "no initial Git commit made because the repository root is outside the project; using shared workspaces"
        ),
        "{relative}: missing shared-workspace warning: {initialized:?}"
    );

    let id = default_name(&start).expect("derive the fixture project ID");
    let home = fixture.temp.path().join("home/.orchestry/daemons");
    let data = orch_client::resolve_data_dir(None, &home, &id).expect("locate the native database");
    let directory = DataDir::acquire_existing(
        &data,
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "2026-01-01T00:00:00Z".into(),
            binary_version: "fixture".into(),
            executable: "fixture".into(),
        },
    )
    .expect("lock the isolated data directory for a read-only check");
    let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the initialized fixture database");
    let stored: String = db
        .query_row(
            "SELECT value FROM project_config WHERE key = 'defaults.agent.workspace_mode'",
            [],
            |row| row.get(0),
        )
        .expect("read the seeded workspace mode");
    assert_eq!(
        serde_json::from_str::<WorkspaceMode>(&stored).expect("decode the stored workspace mode"),
        WorkspaceMode::Shared,
        "{relative}: the stored mode must agree with the warning"
    );
}

#[test]
fn init_one_level_below_committed_parent_preserves_history_and_index() {
    committed_parent_is_preserved("sub");
}

#[test]
fn init_two_levels_below_committed_parent_preserves_history_and_index() {
    committed_parent_is_preserved("sub/deeper");
}

#[test]
fn init_one_level_below_unborn_parent_preserves_index_and_uses_shared_workspaces() {
    unborn_parent_keeps_its_index_and_uses_shared_workspaces("sub");
}

#[test]
fn init_two_levels_below_unborn_parent_preserves_index_and_uses_shared_workspaces() {
    unborn_parent_keeps_its_index_and_uses_shared_workspaces("sub/deeper");
}
