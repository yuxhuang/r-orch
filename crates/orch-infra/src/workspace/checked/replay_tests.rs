//! R28 replay of `workspace.remove` through `cleanup_for_task`: the intent names
//! only the task, so a task that never had a directory must still finish, and
//! anything found at its name keeps every check of R106 and R118.
use super::super::CHECKED_UNBOUND;
use super::*;
use crate::process::manager::SystemProcessManager;
use crate::workspace::test_support::{Behavior, TestProcessManager};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::default_config;
use std::os::unix::fs::{MetadataExt, symlink};
use std::path::PathBuf;

const ID: &str = "tsk_case";

/// Path, inode, mode, change time and nanoseconds, and a file's bytes.
type Entry = (PathBuf, u64, u32, i64, i64, Vec<u8>);

/// A project root inside its own temporary directory, without a repository
/// until `init` makes one.
struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("project");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("canary"), b"canary\n").unwrap();
        Self { _temp: temp, root }
    }
    async fn git(&self, args: &[&str]) {
        // Legacy construction: the fixture's own Git joins no custody.
        let result = GitWorkspaceManager::new(
            self.root.clone(),
            self.root.join(".orchestry"),
            Arc::new(SystemProcessManager::new()),
        )
        .tool_unbracketed(
            &Arc::new(Custody::default()),
            WorkspaceTool::Git,
            &args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        assert_eq!(result.code, 0, "{args:?}: {}", result.combined);
    }
    async fn init(&self) {
        self.git(&["init", "-q", "-b", "main"]).await;
        self.git(&["config", "user.name", "fixture"]).await;
        self.git(&["config", "user.email", "fixture@example.invalid"])
            .await;
        self.git(&["add", "canary"]).await;
        self.git(&["commit", "-qm", "base"]).await;
    }
    /// A checked manager whose every spawn would fail, so a success proves that
    /// no tool was needed.
    fn toolless(&self) -> (GitWorkspaceManager, Arc<TestProcessManager>) {
        let process = Arc::new(TestProcessManager::with(|_, _| {
            Behavior::SpawnError("no subprocess allowed")
        }));
        let manager = GitWorkspaceManager::new_checked(
            self.root.clone(),
            self.root.join(".orchestry"),
            process.clone(),
        );
        (manager, process)
    }
    fn manager(&self) -> GitWorkspaceManager {
        GitWorkspaceManager::new_checked(
            self.root.clone(),
            self.root.join(".orchestry"),
            Arc::new(SystemProcessManager::new()),
        )
    }
    fn workspaces(&self) -> PathBuf {
        self.root.join(".orchestry/workspaces")
    }
    /// Every entry below the root with its identity, change time and bytes.
    fn snapshot(&self) -> Vec<Entry> {
        fn visit(path: &std::path::Path, out: &mut Vec<Entry>) {
            let meta = std::fs::symlink_metadata(path).unwrap();
            let bytes = if meta.is_file() {
                std::fs::read(path).unwrap()
            } else {
                Vec::new()
            };
            out.push((
                path.to_owned(),
                meta.ino(),
                meta.mode(),
                meta.ctime(),
                meta.ctime_nsec(),
                bytes,
            ));
            if meta.is_dir() {
                let mut children: Vec<_> = std::fs::read_dir(path)
                    .unwrap()
                    .map(|e| e.unwrap().path())
                    .collect();
                children.sort();
                for child in children {
                    visit(&child, out);
                }
            }
        }
        let mut out = Vec::new();
        visit(&self.root, &mut out);
        out
    }
}

/// How much of the prefix exists on the way to the missing task entry.
const PREFIXES: [&str; 3] = ["", ".orchestry", ".orchestry/workspaces"];

#[tokio::test]
async fn an_absent_workspace_without_a_branch_is_removed_without_a_repository() {
    // No repository at all, and a `.git` that the checked open does not bind.
    for git in ["absent", "link-file"] {
        for prefix in PREFIXES {
            let fixture = Fixture::new();
            if git == "link-file" {
                std::fs::write(fixture.root.join(".git"), "gitdir: elsewhere\n").unwrap();
            }
            std::fs::create_dir_all(fixture.root.join(prefix)).unwrap();
            let before = fixture.snapshot();
            // The second manager is the restarted daemon performing it again.
            for _ in 0..2 {
                let (manager, process) = fixture.toolless();
                assert!(manager.project().is_err(), "{git}: nothing is bound");
                manager
                    .cleanup_for_task(ID, None)
                    .await
                    .unwrap_or_else(|e| panic!("{git} {prefix:?}: {e}"));
                assert!(process.calls().is_empty());
            }
            assert_eq!(fixture.snapshot(), before, "{git} {prefix:?}");
        }
    }
}

#[tokio::test]
async fn without_a_repository_anything_uncertain_is_still_refused_untouched() {
    for kind in [
        "directory",
        "file",
        "link",
        "state-link",
        "workspaces-link",
        "state-file",
        "recorded-branch",
    ] {
        let fixture = Fixture::new();
        let elsewhere = fixture.root.join("elsewhere");
        std::fs::create_dir_all(elsewhere.join("workspaces")).unwrap();
        match kind {
            "directory" => {
                std::fs::create_dir_all(fixture.workspaces().join(ID)).unwrap();
                std::fs::write(fixture.workspaces().join(ID).join("kept"), "kept").unwrap();
            }
            "file" | "link" => {
                std::fs::create_dir_all(fixture.workspaces()).unwrap();
                if kind == "file" {
                    std::fs::write(fixture.workspaces().join(ID), "kept").unwrap();
                } else {
                    symlink(&elsewhere, fixture.workspaces().join(ID)).unwrap();
                }
            }
            "state-link" => symlink(&elsewhere, fixture.root.join(".orchestry")).unwrap(),
            "workspaces-link" => {
                std::fs::create_dir(fixture.root.join(".orchestry")).unwrap();
                symlink(&elsewhere, fixture.workspaces()).unwrap();
            }
            "state-file" => std::fs::write(fixture.root.join(".orchestry"), "kept").unwrap(),
            _ => {}
        }
        let before = fixture.snapshot();
        let (manager, process) = fixture.toolless();
        let branch = (kind == "recorded-branch").then_some("orchestry/tsk_case/old-title");
        assert!(
            manager.cleanup_for_task(ID, branch).await.is_err(),
            "{kind}"
        );
        assert!(process.calls().is_empty(), "{kind}");
        assert_eq!(fixture.snapshot(), before, "{kind}");
    }
}

#[tokio::test]
async fn without_a_repository_another_names_directory_is_left_alone() {
    let fixture = Fixture::new();
    let other = fixture.workspaces().join("tsk_Case");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("kept"), "another spelling\n").unwrap();
    let before = fixture.snapshot();
    let (manager, _) = fixture.toolless();
    manager.cleanup_for_task(ID, None).await.unwrap();
    assert_eq!(fixture.snapshot(), before);
    // The injected listing stands in for a folding filesystem: the entry opens
    // under the id and is listed under another name.
    std::fs::rename(&other, fixture.workspaces().join(ID)).unwrap();
    let renamed = fixture.snapshot();
    *manager.checked_listing.lock().unwrap() = Some(vec![OsString::from("tsk_Case")]);
    manager.cleanup_for_task(ID, None).await.unwrap();
    assert_eq!(fixture.snapshot(), renamed);
    // An unlisted entry that does not open as a directory is uncertain, not
    // another name's directory.
    std::fs::remove_dir_all(fixture.workspaces().join(ID)).unwrap();
    std::fs::write(fixture.workspaces().join(ID), "kept").unwrap();
    let file = fixture.snapshot();
    assert!(manager.cleanup_for_task(ID, None).await.is_err());
    assert_eq!(fixture.snapshot(), file);
}

#[tokio::test]
async fn unbound_absence_keeps_the_callers_and_constructors_refusals() {
    let fixture = Fixture::new();
    let (manager, _) = fixture.toolless();
    for id in ["..", ".", "", "a/b", "bad\0id"] {
        assert!(manager.cleanup_for_task(id, None).await.is_err(), "{id:?}");
    }
    // The legacy constructor still refuses every checked operation.
    let legacy = GitWorkspaceManager::new(
        fixture.root.clone(),
        fixture.root.join(".orchestry"),
        Arc::new(SystemProcessManager::new()),
    );
    let refusal = legacy.cleanup_for_task(ID, None).await.unwrap_err();
    assert!(refusal.to_string().contains(CHECKED_UNBOUND), "{refusal}");
    // Untrusted construction grants no observation either.
    let foreign_state = GitWorkspaceManager::new_checked(
        fixture.root.clone(),
        fixture.root.join("other-state"),
        Arc::new(SystemProcessManager::new()),
    );
    assert!(foreign_state.cleanup_for_task(ID, None).await.is_err());
    let missing_root = fixture.root.join("no such project");
    let gone = GitWorkspaceManager::new_checked(
        missing_root.clone(),
        missing_root.join(".orchestry"),
        Arc::new(SystemProcessManager::new()),
    );
    assert!(gone.cleanup_for_task(ID, None).await.is_err());
}

/// A repository that no removal may touch still has nothing to remove for a
/// task without a directory or a recorded branch.
#[tokio::test]
async fn a_bound_project_needs_no_usable_repository_for_an_absent_workspace() {
    for blocker in ["ref-lock", "reftable", "redirected-common"] {
        for prefix in PREFIXES {
            let fixture = Fixture::new();
            fixture.init().await;
            match blocker {
                "ref-lock" => {
                    std::fs::write(fixture.root.join(".git/refs/a.lock"), "not debris").unwrap()
                }
                "reftable" => std::fs::create_dir(fixture.root.join(".git/reftable")).unwrap(),
                _ => std::fs::write(fixture.root.join(".git/commondir"), "..\n").unwrap(),
            }
            std::fs::create_dir_all(fixture.root.join(prefix)).unwrap();
            let before = fixture.snapshot();
            let (manager, process) = fixture.toolless();
            assert!(manager.project().is_ok());
            let spawned = || process.calls().len();
            manager
                .cleanup_for_task(ID, None)
                .await
                .unwrap_or_else(|e| panic!("{blocker} {prefix:?}: {e}"));
            assert_eq!(spawned(), 0, "{blocker} {prefix:?}: no tool was needed");
            // A recorded branch still needs the repository's own listing.
            assert!(
                manager
                    .cleanup_for_task(ID, Some("orchestry/tsk_case/old-title"))
                    .await
                    .is_err(),
                "{blocker} {prefix:?}"
            );
            assert_eq!(fixture.snapshot(), before, "{blocker} {prefix:?}");
        }
    }
}

#[tokio::test]
async fn a_bound_project_still_refuses_an_absent_workspace_after_shutdown() {
    let fixture = Fixture::new();
    fixture.init().await;
    let (manager, process) = fixture.toolless();
    assert!(manager.shutdown_custody().await.is_empty());
    let error = manager.cleanup_for_task(ID, None).await.unwrap_err();
    assert!(error.to_string().contains("workspace shut down"), "{error}");
    assert!(process.calls().is_empty());
}

/// Characterisation: a removal that completed is a success when a restarted
/// daemon finds its intent still pending and performs it again.
#[tokio::test]
async fn a_completed_removal_repeats_on_a_new_manager_without_effects() {
    for mode in [WorkspaceMode::Worktree, WorkspaceMode::Isolated] {
        let fixture = Fixture::new();
        fixture.init().await;
        let task = Task {
            id: ID.into(),
            title: "Old Title".into(),
            workspace_mode: Some(mode),
            ..make_task()
        };
        let manager = fixture.manager();
        let branch = match manager
            .prepare_for_task(&task, &make_agent(), &default_config())
            .await
            .unwrap()
        {
            LocalWorkspace::TaskDirectory { branch, .. } => branch,
            other => panic!("task directory required: {other:?}"),
        };
        manager
            .cleanup_for_task(ID, branch.as_deref())
            .await
            .unwrap();
        drop(manager);
        let before = fixture.snapshot();
        fixture
            .manager()
            .cleanup_for_task(ID, branch.as_deref())
            .await
            .unwrap_or_else(|e| panic!("{mode:?}: {e}"));
        assert_eq!(fixture.snapshot(), before, "{mode:?}");
    }
}
