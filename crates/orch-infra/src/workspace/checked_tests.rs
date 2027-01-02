use super::*;

#[test]
fn folding_listing_is_an_independent_control() {
    let listed = vec![OsString::from("tsk_Case")];
    assert!(spelling(&listed, "tsk_case").is_err());
    assert!(!exact(&listed, "tsk_case"));
    assert!(spelling(&listed, "tsk_other").is_ok());
}

use super::super::CHECKED_UNBOUND;
use crate::process::manager::{EnvSnapshot, SnapshotEnvProcessManager, SystemProcessManager};
use crate::workspace::test_support::{Behavior, TestProcessManager};
use orch_core::process::ProcessManager;
use orch_core::test_support::{make_agent, make_task};
use orch_domain::default_config;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

struct Repo {
    temp: tempfile::TempDir,
    root: std::path::PathBuf,
}
impl Repo {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("project with spaces");
        std::fs::create_dir(&root).unwrap();
        let repo = Self { temp, root };
        std::fs::write(repo.temp.path().join("outside"), b"outside canary\n").unwrap();
        repo.git(&["init", "-q", "-b", "main"]).await;
        repo.git(&["config", "user.name", "fixture"]).await;
        repo.git(&["config", "user.email", "fixture@example.invalid"])
            .await;
        std::fs::write(repo.root.join("base.txt"), b"base\n").unwrap();
        repo.git(&["add", "base.txt"]).await;
        repo.git(&["commit", "-qm", "base"]).await;
        repo
    }
    fn manager(&self) -> GitWorkspaceManager {
        // Inert values only: producer tests/static inspection prove exact
        // membership. Here the normal port must work with a differing snapshot.
        let snapshot = EnvSnapshot {
            base: vec![
                (
                    "HOME".into(),
                    self.temp.path().join("absent-home").into_os_string(),
                ),
                ("GIT_DIR".into(), "inert-unused".into()),
            ],
            forced: vec![
                ("GIT_WORK_TREE".into(), "inert-unused".into()),
                ("GIT_CONFIG_COUNT".into(), "0".into()),
            ],
        };
        self.manager_with_snapshot(snapshot)
    }
    fn manager_with_snapshot(&self, snapshot: EnvSnapshot) -> GitWorkspaceManager {
        GitWorkspaceManager::new_checked(
            self.root.clone(),
            self.root.join(".orchestry"),
            Arc::new(SnapshotEnvProcessManager::new(snapshot)),
        )
    }
    async fn git(&self, args: &[&str]) -> String {
        // Legacy construction: the fixture's own Git runs must not register the
        // root's custody, which the construction tests below observe.
        let manager = GitWorkspaceManager::new(
            self.root.clone(),
            self.root.join(".orchestry"),
            Arc::new(SystemProcessManager::new()),
        );
        let result = manager
            .tool_unbracketed(
                &Arc::new(Custody::default()),
                WorkspaceTool::Git,
                &args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
            )
            .await
            .unwrap();
        assert_eq!(result.code, 0, "{args:?}: {}", result.combined);
        result.stdout.trim_end().to_owned()
    }
    fn task(&self, mode: WorkspaceMode) -> Task {
        Task {
            id: "tsk_case".into(),
            title: "Old Title".into(),
            workspace_mode: Some(mode),
            ..make_task()
        }
    }
    fn path(&self) -> std::path::PathBuf {
        self.root.join(".orchestry/workspaces/tsk_case")
    }
    fn canary(&self) -> Vec<TreeEntry> {
        snapshot_tree(&self.temp.path().join("outside"))
    }
    async fn prepare(&self, manager: &GitWorkspaceManager, mode: WorkspaceMode) -> LocalWorkspace {
        manager
            .prepare_for_task(&self.task(mode), &make_agent(), &default_config())
            .await
            .unwrap()
    }
    fn prefix(&self) {
        std::fs::create_dir_all(self.path().parent().unwrap()).unwrap();
    }
}
fn branch(workspace: &LocalWorkspace) -> Option<&str> {
    match workspace {
        LocalWorkspace::TaskDirectory { branch, .. } => branch.as_deref(),
        _ => panic!("task directory required"),
    }
}

#[tokio::test]
async fn real_git_new_restart_entry_diff_merge_and_four_phase_cleanup() {
    let repo = Repo::new().await;
    let sentinel = repo.canary();
    let manager = repo.manager();
    let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).unwrap().to_owned();
    assert_eq!(owned, "orchestry/tsk_case/old-title");
    if let LocalWorkspace::TaskDirectory { directory, .. } = prepared {
        directory.recheck().unwrap();
        assert_eq!(
            directory.checked_file().unwrap().metadata().unwrap().ino(),
            std::fs::metadata(repo.path()).unwrap().ino()
        );
    }
    std::fs::write(repo.path().join("owned.txt"), "owned\n").unwrap();
    repo.git(&["-C", repo.path().to_str().unwrap(), "add", "owned.txt"])
        .await;
    repo.git(&[
        "-C",
        repo.path().to_str().unwrap(),
        "commit",
        "-qm",
        "owned",
    ])
    .await;
    drop(manager);
    let manager = repo.manager();
    let mut task = repo.task(WorkspaceMode::Worktree);
    task.title = "A new title after restart".into();
    let reused = manager
        .prepare_for_task(&task, &make_agent(), &default_config())
        .await
        .unwrap();
    assert_eq!(branch(&reused), Some(owned.as_str()));
    assert_eq!(
        manager
            .changed_files_for_task(&task.id, &owned)
            .await
            .unwrap(),
        ["owned.txt"]
    );
    assert!(
        manager
            .merge_back_for_task(&task.id, &owned)
            .await
            .unwrap()
            .success()
    );
    assert_eq!(
        std::fs::read(repo.root.join("owned.txt")).unwrap(),
        b"owned\n"
    );
    manager
        .cleanup_for_task(&task.id, Some(&owned))
        .await
        .unwrap();
    assert!(!repo.path().exists());
    assert!(
        !repo
            .git(&["for-each-ref", "--format=%(refname)"])
            .await
            .contains(&owned)
    );
    assert!(
        std::fs::read_dir(repo.root.join(".git/worktrees"))
            .unwrap()
            .next()
            .is_none()
    );
    manager
        .cleanup_for_task(&task.id, Some(&owned))
        .await
        .unwrap();
    assert_eq!(repo.canary(), sentinel);
    eprintln!("WV30 native Linux worktree, restart, entry, diff, merge and cleanup");
}

#[tokio::test]
async fn real_git_isolated_marker_restart_and_cleanup() {
    let repo = Repo::new().await;
    let sentinel = repo.canary();
    let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Isolated).await;
    assert_eq!(branch(&prepared), None);
    assert!(repo.path().join(".git/orch-task").exists());
    let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Isolated).await;
    if let LocalWorkspace::TaskDirectory { directory, .. } = prepared {
        directory.recheck().unwrap();
    }
    repo.manager()
        .cleanup_for_task("tsk_case", None)
        .await
        .unwrap();
    assert!(!repo.path().exists());
    assert_eq!(repo.canary(), sentinel);
    eprintln!("WV30 native Linux isolated clone/reuse/cleanup");
}

#[tokio::test]
async fn full_ref_survivor_attach_is_not_detached_or_redirected_by_tag() {
    let repo = Repo::new().await;
    let sentinel = repo.canary();
    let owned = "orchestry/tsk_case/old-title";
    repo.git(&["branch", owned]).await;
    repo.git(&["tag", owned]).await;
    let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
    assert_eq!(branch(&prepared), Some(owned));
    assert_eq!(
        repo.git(&["-C", repo.path().to_str().unwrap(), "symbolic-ref", "HEAD"])
            .await,
        format!("refs/heads/{owned}")
    );
    repo.manager()
        .cleanup_for_task("tsk_case", Some(owned))
        .await
        .unwrap();
    assert_eq!(repo.git(&["tag", "--list", owned]).await, owned);
    assert_eq!(repo.canary(), sentinel);
    eprintln!("H6 native full-ref detached initialization + explicit symbolic-ref attach");
}

#[tokio::test]
async fn ordinary_failed_checkout_leaves_branch_then_attaches_full_ref() {
    let repo = Repo::new().await;
    // A benign required filter which always fails. No substitution, alternate
    // directory, startup payload or known vulnerability is exercised.
    std::fs::write(
        repo.root.join(".gitattributes"),
        "base.txt filter=fixture\n",
    )
    .unwrap();
    repo.git(&["add", ".gitattributes"]).await;
    repo.git(&["commit", "-qm", "ordinary failing checkout fixture"])
        .await;
    repo.git(&["config", "filter.fixture.smudge", "/usr/bin/false"])
        .await;
    repo.git(&["config", "filter.fixture.required", "true"])
        .await;
    let sentinel = repo.canary();
    let manager = repo.manager();
    let error = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("failed fill"));
    assert!(message.contains("command exit 128"), "{message}");
    assert!(
        message.contains("smudge filter fixture failed"),
        "{message}"
    );
    assert!(
        message.contains("expected absence after failed initialization"),
        "{message}"
    );
    assert!(message.contains("no disposal needed"), "{message}");
    assert!(!message.contains("tool postcheck"), "{message}");
    assert!(!message.contains("task identity"), "{message}");
    assert!(!repo.path().exists());
    assert_eq!(repo.canary(), sentinel);
    let owned = "orchestry/tsk_case/old-title";
    assert!(
        repo.git(&["for-each-ref", "--format=%(refname)"])
            .await
            .contains(owned)
    );
    assert!(
        manager
            .cleanup_for_task("tsk_case", Some(owned))
            .await
            .is_err()
    );
    assert!(
        std::fs::read_dir(repo.root.join(".git/worktrees"))
            .unwrap()
            .next()
            .is_none()
    );
    assert_eq!(repo.canary(), sentinel);
    repo.git(&["config", "--unset", "filter.fixture.required"])
        .await;
    repo.git(&["config", "--unset", "filter.fixture.smudge"])
        .await;
    let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
    assert_eq!(branch(&prepared), Some(owned));
    assert_eq!(
        repo.git(&["-C", repo.path().to_str().unwrap(), "symbolic-ref", "HEAD"])
            .await,
        format!("refs/heads/{owned}")
    );
    repo.manager()
        .cleanup_for_task("tsk_case", Some(owned))
        .await
        .unwrap();
    assert_eq!(repo.canary(), sentinel);
    eprintln!(
        "WV31 native ordinary failed checkout; Git removed its directory/admin, branch survived; no substitution"
    );
}

#[tokio::test]
async fn existing_empty_partial_foreign_and_unsafe_entries_are_read_only_refusals() {
    for kind in [
        "empty", "partial", "foreign", "mode", "file", "link", "hardlink", "oversize",
    ] {
        let repo = Repo::new().await;
        repo.prefix();
        match kind {
            "file" => std::fs::write(repo.path(), b"unowned").unwrap(),
            "link" => symlink(repo.temp.path(), repo.path()).unwrap(),
            "foreign" | "hardlink" | "oversize" | "mode" => {
                repo.prepare(&repo.manager(), WorkspaceMode::Isolated).await;
                let marker = repo.path().join(".git/orch-task");
                if kind == "mode" {
                    std::fs::set_permissions(repo.path(), std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                } else if kind == "foreign" {
                    std::fs::write(marker, "another task").unwrap();
                } else if kind == "oversize" {
                    std::fs::write(marker, vec![b'a'; METADATA_LIMIT as usize + 1]).unwrap();
                } else {
                    std::fs::hard_link(marker, repo.temp.path().join("marker-link")).unwrap();
                }
            }
            _ => {
                std::fs::create_dir(repo.path()).unwrap();
                std::fs::set_permissions(
                    repo.path(),
                    std::fs::Permissions::from_mode(if kind == "mode" { 0o755 } else { 0o700 }),
                )
                .unwrap();
                if kind == "partial" {
                    std::fs::write(repo.path().join("partial"), "leave intact").unwrap();
                }
            }
        }
        let sentinel = repo.canary();
        let before = std::fs::symlink_metadata(repo.path()).unwrap();
        let manager = repo.manager();
        assert!(
            manager
                .prepare_for_task(
                    &repo.task(WorkspaceMode::Isolated),
                    &make_agent(),
                    &default_config()
                )
                .await
                .is_err(),
            "{kind}"
        );
        assert!(
            manager.cleanup_for_task("tsk_case", None).await.is_err(),
            "{kind}"
        );
        let after = std::fs::symlink_metadata(repo.path()).unwrap();
        assert_eq!(
            (
                before.ino(),
                before.mode(),
                before.ctime(),
                before.ctime_nsec()
            ),
            (after.ino(), after.mode(), after.ctime(), after.ctime_nsec()),
            "{kind}"
        );
        if kind == "partial" {
            assert_eq!(
                std::fs::read(repo.path().join("partial")).unwrap(),
                b"leave intact"
            );
        }
        assert_eq!(repo.canary(), sentinel, "{kind}");
    }
}

#[tokio::test]
async fn invalid_caller_and_recorded_branch_refuse_before_process_or_changes() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::with(|_, _| {
        Behavior::SpawnError("no subprocess allowed")
    }));
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let sentinel = repo.canary();
    for id in ["..", ".", "", "a/b", "bad\0id"] {
        let mut task = repo.task(WorkspaceMode::Worktree);
        task.id = id.into();
        assert!(
            manager
                .prepare_for_task(&task, &make_agent(), &default_config())
                .await
                .is_err()
        );
        assert!(manager.cleanup_for_task(id, None).await.is_err());
    }
    for recorded in ["main", "refs/heads/main", "orchestry/tsk_other/title"] {
        assert!(
            manager
                .cleanup_for_task("tsk_case", Some(recorded))
                .await
                .is_err()
        );
        assert!(
            manager
                .changed_files_for_task("tsk_case", recorded)
                .await
                .is_err()
        );
        assert!(
            manager
                .merge_back_for_task("tsk_case", recorded)
                .await
                .is_err()
        );
    }
    assert!(pm.calls().is_empty());
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn git_locks_reftable_and_project_git_link_refuse_before_mutation() {
    for kind in [
        "locked",
        "HEAD.lock",
        "index.lock",
        "refs-lock",
        "reftable",
        "project-link",
    ] {
        let repo = Repo::new().await;
        let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
        let owned = branch(&prepared).unwrap().to_owned();
        let dotgit = std::fs::read_to_string(repo.path().join(".git")).unwrap();
        let admin = Path::new(dotgit.trim().strip_prefix("gitdir: ").unwrap());
        let state = std::fs::read(admin.join("HEAD")).unwrap();
        match kind {
            "refs-lock" => {
                std::fs::write(repo.root.join(".git/refs/a.lock"), "not debris").unwrap()
            }
            "reftable" => {
                repo.git(&["config", "extensions.refStorage", "reftable"])
                    .await;
            }
            "project-link" => {
                std::fs::rename(repo.root.join(".git"), repo.root.join("original-git")).unwrap();
                std::fs::write(repo.root.join(".git"), "gitdir: original-git\n").unwrap();
            }
            _ => std::fs::write(admin.join(kind), "not debris").unwrap(),
        }
        let sentinel = repo.canary();
        let tree_before = snapshot_tree(&repo.root);
        let manager = repo.manager();
        assert!(
            manager
                .prepare_for_task(
                    &repo.task(WorkspaceMode::Worktree),
                    &make_agent(),
                    &default_config()
                )
                .await
                .is_err(),
            "{kind}"
        );
        assert!(
            manager
                .cleanup_for_task("tsk_case", Some(&owned))
                .await
                .is_err(),
            "{kind}"
        );
        assert!(repo.path().join("base.txt").exists());
        if kind != "project-link" {
            assert_eq!(std::fs::read(admin.join("HEAD")).unwrap(), state);
        }
        assert_eq!(snapshot_tree(&repo.root), tree_before);
        assert_eq!(repo.canary(), sentinel);
    }
}

#[tokio::test]
async fn switched_detached_and_foreign_checkout_are_not_reused_or_removed() {
    for kind in [
        "switched",
        "detached",
        "foreign-head",
        "backlink",
        "commondir",
    ] {
        let repo = Repo::new().await;
        let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
        let owned = branch(&prepared).unwrap().to_owned();
        let dotgit = std::fs::read_to_string(repo.path().join(".git")).unwrap();
        let admin = Path::new(dotgit.trim().strip_prefix("gitdir: ").unwrap());
        match kind {
            "switched" => {
                repo.git(&["-C", repo.path().to_str().unwrap(), "switch", "-c", "other"])
                    .await;
            }
            "detached" => {
                repo.git(&["-C", repo.path().to_str().unwrap(), "checkout", "--detach"])
                    .await;
            }
            "foreign-head" => std::fs::write(
                admin.join("HEAD"),
                "ref: refs/heads/orchestry/tsk_other/old-title\n",
            )
            .unwrap(),
            "backlink" => std::fs::write(admin.join("gitdir"), "/foreign/.git\n").unwrap(),
            _ => std::fs::write(admin.join("commondir"), "../../../foreign\n").unwrap(),
        }
        let sentinel = repo.canary();
        let tree_before = snapshot_tree(&repo.root);
        let manager = repo.manager();
        assert!(
            manager
                .prepare_for_task(
                    &repo.task(WorkspaceMode::Worktree),
                    &make_agent(),
                    &default_config()
                )
                .await
                .is_err(),
            "{kind}"
        );
        assert!(
            manager
                .cleanup_for_task("tsk_case", Some(&owned))
                .await
                .is_err(),
            "{kind}"
        );
        assert!(repo.path().join("base.txt").exists());
        assert_eq!(snapshot_tree(&repo.root), tree_before);
        assert_eq!(repo.canary(), sentinel);
    }
}

#[tokio::test]
async fn cleanup_stops_at_each_injected_phase_and_repeat_never_resumes() {
    for phase in [
        "phase 1 contents",
        "phase 1 reached",
        "phase 2 name",
        "phase 2 reached",
        "phase 3 reached",
    ] {
        let repo = Repo::new().await;
        let manager = repo.manager();
        let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
        let owned = branch(&prepared).unwrap().to_owned();
        let dotgit = std::fs::read_to_string(repo.path().join(".git")).unwrap();
        let admin = Path::new(dotgit.trim().strip_prefix("gitdir: ").unwrap());
        let sentinel = repo.canary();
        *manager.checked_failure.lock().unwrap() = Some(phase);
        let error = manager
            .cleanup_for_task("tsk_case", Some(&owned))
            .await
            .unwrap_err();
        assert!(error.to_string().contains(phase), "{error}");
        assert!(
            repo.git(&["for-each-ref", "--format=%(refname)"])
                .await
                .contains(&owned)
        );
        assert_eq!(admin.exists(), phase != "phase 3 reached");
        *manager.checked_failure.lock().unwrap() = None;
        if phase == "phase 1 contents" {
            manager
                .cleanup_for_task("tsk_case", Some(&owned))
                .await
                .unwrap();
        } else {
            assert!(
                repo.manager()
                    .cleanup_for_task("tsk_case", Some(&owned))
                    .await
                    .is_err()
            );
        }
        assert_eq!(repo.canary(), sentinel);
    }
}

fn arm(manager: &GitWorkspaceManager, phase: &'static str, mutate: impl FnOnce() + Send + 'static) {
    *manager.checked_mutation.lock().unwrap() = Some((phase, Box::new(mutate)));
}

/// The change lands after the last awaited lookup of cleanup and keeps the
/// task directory's identity, so only the final recheck can see it.
#[tokio::test]
async fn final_recheck_refuses_changed_worktree_ownership_before_phase_one() {
    for kind in [
        "forward-link",
        "backlink",
        "head",
        "commondir",
        "admin-lock",
        "admin-replaced",
    ] {
        let repo = Repo::new().await;
        let manager = repo.manager();
        let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
        let owned = branch(&prepared).unwrap().to_owned();
        let link = repo.path().join(".git");
        let dotgit = std::fs::read_to_string(&link).unwrap();
        let admin = std::path::PathBuf::from(dotgit.trim().strip_prefix("gitdir: ").unwrap());
        let (admin_for_hook, link_for_hook) = (admin.clone(), link.clone());
        arm(&manager, "phase 1 recheck", move || {
            let admin = admin_for_hook;
            match kind {
                // Another spelling of a link that would pass preflight.
                "forward-link" => std::fs::write(
                    &link_for_hook,
                    format!(
                        "gitdir: ../../../.git/worktrees/{}\n",
                        admin.file_name().unwrap().to_str().unwrap()
                    ),
                )
                .unwrap(),
                "backlink" => std::fs::write(admin.join("gitdir"), "/foreign/.git\n").unwrap(),
                "head" => std::fs::write(
                    admin.join("HEAD"),
                    "ref: refs/heads/orchestry/tsk_other/old-title\n",
                )
                .unwrap(),
                "commondir" => {
                    std::fs::write(admin.join("commondir"), "../../../foreign\n").unwrap()
                }
                "admin-lock" => std::fs::write(admin.join("index.lock"), "active\n").unwrap(),
                _ => {
                    let old = admin.with_file_name("admin-old");
                    std::fs::rename(&admin, &old).unwrap();
                    std::fs::create_dir(&admin).unwrap();
                    for name in ["gitdir", "commondir", "HEAD"] {
                        std::fs::copy(old.join(name), admin.join(name)).unwrap();
                    }
                }
            }
        });
        let sentinel = repo.canary();
        let error = manager
            .cleanup_for_task("tsk_case", Some(&owned))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("phase 1 recheck"),
            "{kind}: {error}"
        );
        // Nothing was removed: no phase ran.
        assert!(repo.path().join("base.txt").exists(), "{kind}");
        assert!(link.exists() && admin.exists(), "{kind}");
        assert!(
            repo.git(&["for-each-ref", "--format=%(refname)"])
                .await
                .contains(&owned),
            "{kind}"
        );
        assert_eq!(repo.canary(), sentinel);
    }
}

#[tokio::test]
async fn final_recheck_refuses_changed_isolated_ownership_before_phase_one() {
    for kind in ["marker", "lock", "git-replaced"] {
        let repo = Repo::new().await;
        let manager = repo.manager();
        repo.prepare(&manager, WorkspaceMode::Isolated).await;
        let git = repo.path().join(".git");
        let git_for_hook = git.clone();
        arm(&manager, "phase 1 recheck", move || match kind {
            "marker" => {
                std::fs::write(git_for_hook.join("orch-task"), "[\"/foreign\",\"x\"]").unwrap()
            }
            "lock" => std::fs::write(git_for_hook.join("index.lock"), "active\n").unwrap(),
            _ => {
                // Same marker bytes, different directory.
                let old = git_for_hook.with_file_name("git-old");
                std::fs::rename(&git_for_hook, &old).unwrap();
                std::fs::create_dir(&git_for_hook).unwrap();
                std::fs::copy(old.join("orch-task"), git_for_hook.join("orch-task")).unwrap();
            }
        });
        let sentinel = repo.canary();
        let error = manager
            .cleanup_for_task("tsk_case", None)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("phase 1 recheck"),
            "{kind}: {error}"
        );
        assert!(repo.path().join("base.txt").exists(), "{kind}");
        assert!(git.join("orch-task").exists(), "{kind}");
        assert_eq!(repo.canary(), sentinel);
    }
}

/// The phase 3 linkage check is unchanged by the final recheck: a change
/// after the contents and name are gone stops there and keeps the residue.
#[tokio::test]
async fn phase_three_linkage_still_stops_and_preserves_residue() {
    let repo = Repo::new().await;
    let manager = repo.manager();
    let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).unwrap().to_owned();
    let dotgit = std::fs::read_to_string(repo.path().join(".git")).unwrap();
    let admin = std::path::PathBuf::from(dotgit.trim().strip_prefix("gitdir: ").unwrap());
    let admin_for_hook = admin.clone();
    arm(&manager, "phase 2 reached", move || {
        std::fs::write(admin_for_hook.join("gitdir"), "/foreign/.git\n").unwrap();
    });
    let error = manager
        .cleanup_for_task("tsk_case", Some(&owned))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("phase 3 admin"), "{error}");
    assert!(!repo.path().exists());
    assert!(admin.join("HEAD").exists());
    assert!(
        repo.git(&["for-each-ref", "--format=%(refname)"])
            .await
            .contains(&owned)
    );
    assert!(
        repo.manager()
            .cleanup_for_task("tsk_case", Some(&owned))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn failed_fill_disposes_only_claimed_contents_and_name() {
    let repo = Repo::new().await;
    let owned = "orchestry/tsk_case/old-title";
    repo.git(&["branch", owned]).await;
    let sentinel = repo.canary();
    let manager = repo.manager();
    *manager.checked_failure.lock().unwrap() = Some("fill");
    assert!(
        manager
            .prepare_for_task(
                &repo.task(WorkspaceMode::Worktree),
                &make_agent(),
                &default_config()
            )
            .await
            .is_err()
    );
    assert!(!repo.path().exists());
    assert!(
        repo.git(&["for-each-ref", "--format=%(refname)"])
            .await
            .contains(owned)
    );
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn same_project_managers_share_lock_and_entry_handle_detects_name_loss() {
    let repo = Repo::new().await;
    let sentinel = repo.canary();
    let first = repo.manager();
    let second = repo.manager();
    assert!(Arc::ptr_eq(
        &first.project().unwrap().custody,
        &second.project().unwrap().custody
    ));
    let held = first.project().unwrap().custody.serial.lock().await;
    assert!(second.project().unwrap().custody.serial.try_lock().is_err());
    drop(held);
    let prepared = repo.prepare(&first, WorkspaceMode::Worktree).await;
    if let LocalWorkspace::TaskDirectory { directory, .. } = prepared {
        std::fs::rename(
            repo.path(),
            repo.path().with_file_name("temporarily-unavailable"),
        )
        .unwrap();
        assert!(directory.recheck().is_err());
    }
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn missing_directory_with_ref_is_refused_and_absent_ref_is_idempotent() {
    let repo = Repo::new().await;
    repo.prefix();
    let manager = repo.manager();
    let owned = "orchestry/tsk_case/old-title";
    manager
        .cleanup_for_task("tsk_case", Some(owned))
        .await
        .unwrap();
    repo.git(&["branch", owned]).await;
    let sentinel = repo.canary();
    assert!(
        manager
            .cleanup_for_task("tsk_case", Some(owned))
            .await
            .is_err()
    );
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn shared_mode_does_not_require_a_repository_or_process_capability() {
    let root = tempfile::tempdir().unwrap();
    let pm = Arc::new(orch_core::test_support::FakeProcessManager::new());
    let manager = GitWorkspaceManager::new_checked(
        root.path().to_owned(),
        root.path().join(".orchestry"),
        pm.clone(),
    );
    let task = Task {
        workspace_mode: Some(WorkspaceMode::Shared),
        ..make_task()
    };
    assert!(matches!(
        manager
            .prepare_for_task(&task, &make_agent(), &default_config())
            .await
            .unwrap(),
        LocalWorkspace::SharedRoot { .. }
    ));
    assert!(pm.calls.is_empty());
}

#[test]
fn native_folding_status_and_injected_listing_are_reported_separately() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("tsk_Case")).unwrap();
    if root.path().join("tsk_case").exists() {
        eprintln!(
            "native folding filesystem available; exact-name refusal covered by helper checks"
        );
    } else {
        eprintln!(
            "native folding branch NOT RUN: temporary filesystem keeps case; not env-limited or a pass"
        );
    }
    assert!(spelling(&[OsString::from("tsk_Case")], "tsk_case").is_err());
    eprintln!("injected ASCII folding listing control ran independently");
}

#[tokio::test]
async fn copy_fallback_keeps_private_claim_and_writes_marker_through_handle() {
    let repo = Repo::new().await;
    std::fs::create_dir(repo.root.join(".orchestry")).unwrap();
    std::fs::write(repo.root.join(".orchestry/workspace-exclude"), b"").unwrap();
    let pm = Arc::new(TestProcessManager::with(|_, args| {
        if args[0] == "clone" {
            Behavior::Script {
                stdout: "",
                stderr: "ordinary unavailable local clone",
                code: 1,
            }
        } else {
            Behavior::Real
        }
    }));
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let sentinel = repo.canary();
    repo.prepare(&manager, WorkspaceMode::Isolated).await;
    assert!(pm.calls().iter().any(|c| c.command == "/usr/bin/rsync"));
    assert_eq!(
        std::fs::metadata(repo.path()).unwrap().mode() & 0o7777,
        0o700
    );
    assert!(repo.path().join(".git/orch-task").exists());
    assert!(!repo.path().join(".orchestry").exists());
    manager.cleanup_for_task("tsk_case", None).await.unwrap();
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn injected_folding_listing_refuses_prepare_and_cleanup_leaves_other_name_alone() {
    let repo = Repo::new().await;
    let manager = repo.manager();
    let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).unwrap().to_owned();
    let sentinel = repo.canary();
    let tree_before = snapshot_tree(&repo.root);
    let head = repo
        .git(&["rev-parse", &format!("refs/heads/{owned}")])
        .await;
    *manager.checked_listing.lock().unwrap() = Some(vec![OsString::from("tsk_Case")]);
    assert!(
        manager
            .prepare_for_task(
                &repo.task(WorkspaceMode::Worktree),
                &make_agent(),
                &default_config()
            )
            .await
            .is_err()
    );
    manager
        .cleanup_for_task("tsk_case", Some(&owned))
        .await
        .unwrap();
    assert!(repo.path().join("base.txt").exists());
    assert_eq!(
        repo.git(&["rev-parse", &format!("refs/heads/{owned}")])
            .await,
        head
    );
    assert_eq!(repo.canary(), sentinel);
    assert_eq!(snapshot_tree(&repo.root), tree_before);
    eprintln!(
        "injected folding listing: normal prepare refused, cleanup left entry/admin/ref unchanged"
    );
}

#[tokio::test]
async fn native_other_spelling_has_its_own_directory_on_case_sensitive_filesystem() {
    let repo = Repo::new().await;
    repo.prefix();
    let other = repo.path().with_file_name("tsk_Case");
    std::fs::create_dir(&other).unwrap();
    std::fs::write(other.join("untouched"), "another spelling\n").unwrap();
    let sentinel = repo.canary();
    let manager = repo.manager();
    if repo.path().exists() {
        assert!(
            manager
                .prepare_for_task(
                    &repo.task(WorkspaceMode::Worktree),
                    &make_agent(),
                    &default_config()
                )
                .await
                .is_err()
        );
        manager.cleanup_for_task("tsk_case", None).await.unwrap();
        eprintln!("native folding branch ran: another spelling left unchanged");
    } else {
        repo.prepare(&manager, WorkspaceMode::Worktree).await;
        manager
            .cleanup_for_task("tsk_case", Some("orchestry/tsk_case/old-title"))
            .await
            .unwrap();
        eprintln!(
            "native exact-name branch ran; native folding branch NOT RUN: filesystem keeps case"
        );
    }
    assert_eq!(
        std::fs::read(other.join("untouched")).unwrap(),
        b"another spelling\n"
    );
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn missing_prefix_cleanup_is_read_only_and_ref_aware() {
    let repo = Repo::new().await;
    let sentinel = repo.canary();
    let manager = repo.manager();
    let owned = "orchestry/tsk_case/old-title";
    manager.cleanup_for_task("tsk_case", None).await.unwrap();
    manager
        .cleanup_for_task("tsk_case", Some(owned))
        .await
        .unwrap();
    assert!(!repo.root.join(".orchestry").exists());
    repo.git(&["branch", owned]).await;
    assert!(
        manager
            .cleanup_for_task("tsk_case", Some(owned))
            .await
            .is_err()
    );
    assert!(!repo.root.join(".orchestry").exists());
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn cleanup_ref_movement_and_new_use_stop_compare_and_delete() {
    for when in [
        "before-phase4",
        "at-update-ref",
        "other-checkout",
        "project-head",
    ] {
        let repo = Repo::new().await;
        let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
        let owned = branch(&prepared).unwrap().to_owned();
        repo.git(&["commit", "--allow-empty", "-qm", "other commit"])
            .await;
        let newer = repo.git(&["rev-parse", "HEAD"]).await;
        let old = repo
            .git(&["rev-parse", &format!("refs/heads/{owned}")])
            .await;
        if when == "other-checkout" {
            repo.git(&[
                "worktree",
                "add",
                "--force",
                repo.temp.path().join("other-checkout").to_str().unwrap(),
                &owned,
            ])
            .await;
        } else if when == "project-head" {
            repo.git(&["symbolic-ref", "HEAD", &format!("refs/heads/{owned}")])
                .await;
        }
        let common = repo.root.join(".git");
        let branch_path = common.join("refs/heads").join(&owned);
        let newer_for_handler = newer.clone();
        let once = std::sync::atomic::AtomicBool::new(false);
        let task_path = repo.path();
        let pm = Arc::new(TestProcessManager::with(move |_, args| {
            let trigger =
                (when == "before-phase4" && args[0] == "for-each-ref" && !task_path.exists())
                    || (when == "at-update-ref" && args[0] == "update-ref");
            if trigger && !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                std::fs::write(&branch_path, format!("{newer_for_handler}\n")).unwrap();
            }
            Behavior::Real
        }));
        let manager = GitWorkspaceManager::new_checked(
            repo.root.clone(),
            repo.root.join(".orchestry"),
            pm.clone(),
        );
        let sentinel = repo.canary();
        let error = manager
            .cleanup_for_task("tsk_case", Some(&owned))
            .await
            .unwrap_err();
        if matches!(when, "before-phase4" | "at-update-ref") {
            assert!(!repo.path().exists());
            assert!(error.to_string().contains("phase"));
            assert_eq!(
                repo.git(&["rev-parse", &format!("refs/heads/{owned}")])
                    .await,
                newer
            );
        } else {
            assert!(repo.path().join("base.txt").exists());
            assert_eq!(
                repo.git(&["rev-parse", &format!("refs/heads/{owned}")])
                    .await,
                old
            );
        }
        assert_eq!(repo.canary(), sentinel);
    }
}

#[tokio::test]
async fn hardlink_cleanup_has_only_the_signed_wv12_metadata_exception() {
    let repo = Repo::new().await;
    let manager = repo.manager();
    let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).unwrap().to_owned();
    let linked = repo.temp.path().join("linked-sentinel");
    std::fs::write(&linked, b"unchanged linked bytes").unwrap();
    std::fs::hard_link(&linked, repo.path().join("linked")).unwrap();
    let before = std::fs::metadata(&linked).unwrap();
    let sentinel = repo.canary();
    manager
        .cleanup_for_task("tsk_case", Some(&owned))
        .await
        .unwrap();
    let after = std::fs::metadata(&linked).unwrap();
    assert_eq!(std::fs::read(&linked).unwrap(), b"unchanged linked bytes");
    assert_eq!(
        (
            before.mode(),
            before.len(),
            before.mtime(),
            before.mtime_nsec()
        ),
        (after.mode(), after.len(), after.mtime(), after.mtime_nsec())
    );
    assert_eq!(before.nlink(), after.nlink() + 1);
    assert_ne!(
        (before.ctime(), before.ctime_nsec()),
        (after.ctime(), after.ctime_nsec())
    );
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn unsupported_tool_capability_never_forwards_to_ordinary_spawn() {
    struct Legacy;
    #[async_trait]
    impl orch_core::process::ProcessManager for Legacy {
        fn spawn(
            &self,
            _: &str,
            _: &[String],
            _: SpawnOptions,
        ) -> Result<orch_core::process::SpawnedChild> {
            panic!("unchecked forwarding")
        }
        fn is_alive(&self, _: u32) -> bool {
            false
        }
        fn kill(&self, _: u32, _: orch_core::process::Signal) {}
        async fn kill_with_grace(&self, _: u32, _: std::time::Duration) {}
    }
    let repo = Repo::new().await;
    let sentinel = repo.canary();
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        Arc::new(Legacy),
    );
    assert!(
        manager
            .prepare_for_task(
                &repo.task(WorkspaceMode::Worktree),
                &make_agent(),
                &default_config()
            )
            .await
            .is_err()
    );
    assert!(!repo.root.join(".orchestry").exists());
    assert_eq!(repo.canary(), sentinel);
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires a private synthetic user/mount namespace fixture"]
async fn native_mount_prefix_task_common_and_admin_are_refused_by_port() {
    let fixture = std::env::var_os("ORCH_TEST_W3_MOUNT_ROOT").expect("private fixture");
    for name in ["state", "parent", "task", "common", "admin"] {
        let root = Path::new(&fixture).join(name);
        let before = snapshot_tree(&root);
        let manager = GitWorkspaceManager::new_checked(
            root.clone(),
            root.join(".orchestry"),
            Arc::new(SystemProcessManager::new()),
        );
        let task = Task {
            id: "tsk_case".into(),
            title: "Old Title".into(),
            workspace_mode: Some(WorkspaceMode::Worktree),
            ..make_task()
        };
        assert!(
            manager
                .prepare_for_task(&task, &make_agent(), &default_config())
                .await
                .is_err(),
            "{name}"
        );
        assert!(
            manager
                .cleanup_for_task("tsk_case", Some("orchestry/tsk_case/old-title"))
                .await
                .is_err(),
            "{name}"
        );
        assert_eq!(snapshot_tree(&root), before, "{name}");
    }
    eprintln!(
        "WV20 native private same-device bind mounts refused through prepare and cleanup; project bytes and metadata unchanged"
    );
}

#[test]
fn only_an_absent_or_non_directory_git_entry_reaches_the_link_file() {
    for errno in [nix::libc::ENOENT, nix::libc::ENOTDIR] {
        let error = ConfinedError::Io(std::io::Error::from_raw_os_error(errno));
        assert!(not_a_directory(&error), "{errno}");
    }
    for errno in [
        nix::libc::EXDEV,
        nix::libc::ENOSYS,
        nix::libc::EINVAL,
        nix::libc::EACCES,
        nix::libc::EOPNOTSUPP,
        nix::libc::ELOOP,
    ] {
        let error = ConfinedError::Io(std::io::Error::from_raw_os_error(errno));
        assert!(!not_a_directory(&error), "{errno}");
    }
    assert!(!not_a_directory(&ConfinedError::Symlink(".git".into())));
    assert!(!not_a_directory(&ConfinedError::WrongType(".git".into())));
}

#[tokio::test]
async fn failed_git_directory_open_is_refused_at_classification_without_changes() {
    if nix::unistd::geteuid().is_root() {
        eprintln!("NOT RUN: a permission refusal needs a non-root caller");
        return;
    }
    let repo = Repo::new().await;
    let manager = repo.manager();
    repo.prepare(&manager, WorkspaceMode::Isolated).await;
    let git = repo.path().join(".git");
    let marker = std::fs::read(git.join("orch-task")).unwrap();
    // The isolated directory is present but cannot be opened. Falling through
    // to the link-file reader would hide that refusal behind a metadata error.
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o000)).unwrap();
    let cleanup = manager
        .cleanup_for_task("tsk_case", None)
        .await
        .unwrap_err()
        .to_string();
    let prepare = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Isolated),
            &make_agent(),
            &default_config(),
        )
        .await
        .map(|_| ())
        .unwrap_err()
        .to_string();
    std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o700)).unwrap();
    for message in [cleanup, prepare] {
        assert!(message.contains("workspace preflight"), "{message}");
        assert!(message.contains("Permission denied"), "{message}");
    }
    assert_eq!(std::fs::read(git.join("orch-task")).unwrap(), marker);
    assert!(repo.path().join("base.txt").exists());
}

/// Fixture tools run through the gated process manager, not a new construction.
#[cfg(target_os = "linux")]
async fn fixture_tool(program: &str, args: &[&Path]) {
    let mut argv = Vec::new();
    for arg in args {
        argv.push(arg.to_str().unwrap().to_owned());
    }
    let child = SystemProcessManager::new()
        .spawn(
            program,
            &argv,
            SpawnOptions {
                cwd: "/".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(child.exit.wait().await.success(), "{program} {argv:?}");
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires a private synthetic user/mount namespace"]
async fn native_regular_metadata_mounts_are_refused_by_port() {
    // Each leaf is replaced by a bind mount of a same-device copy with identical
    // bytes, so a read through the mount is indistinguishable from the real leaf.
    // The isolated `.git` directory covers the directory-open classification.
    for mode in [WorkspaceMode::Worktree, WorkspaceMode::Isolated] {
        // The flag marks leaves that `prepare_for_task` reads; the project HEAD
        // is read only by cleanup's branch-use check.
        let leaves: &[(&str, bool)] = match mode {
            WorkspaceMode::Worktree => &[
                (".orchestry/workspaces/tsk_case/.git", true),
                ("ADMIN/gitdir", true),
                ("ADMIN/commondir", true),
                ("ADMIN/HEAD", true),
                (".git/HEAD", false),
                (".git/config", true),
            ],
            _ => &[
                (".orchestry/workspaces/tsk_case/.git", true),
                (".orchestry/workspaces/tsk_case/.git/orch-task", true),
                (".git/config", true),
            ],
        };
        for (leaf, prepare_reads) in leaves {
            let repo = Repo::new().await;
            let manager = repo.manager();
            let prepared = repo.prepare(&manager, mode).await;
            let owned = branch(&prepared).map(str::to_owned);
            let admin = match mode {
                WorkspaceMode::Worktree => {
                    let dotgit = std::fs::read_to_string(repo.path().join(".git")).unwrap();
                    Some(Path::new(dotgit.trim().strip_prefix("gitdir: ").unwrap()).to_path_buf())
                }
                _ => None,
            };
            let target = match (leaf.strip_prefix("ADMIN/"), &admin) {
                (Some(name), Some(admin)) => admin.join(name),
                _ => repo.root.join(leaf),
            };
            let decoy = repo.temp.path().join("decoy");
            fixture_tool("/usr/bin/cp", &[Path::new("-a"), &target, &decoy]).await;
            let parent = ConfinedDir::open(target.parent().unwrap()).unwrap();
            let name = target.file_name().unwrap();
            fixture_tool("/usr/bin/mount", &[Path::new("--bind"), &decoy, &target]).await;
            // Control: the inherited open crosses the same-device mount unnoticed.
            let crossed = parent
                .open_dir(name)
                .map(|_| ())
                .or_else(|_| parent.open_file(name, FileAccess::Untrusted).map(|_| ()));
            assert!(crossed.is_ok(), "{mode:?} {leaf}: inherited open");
            let before = snapshot_tree(&repo.root);
            let sentinel = repo.canary();
            let cleanup = manager
                .cleanup_for_task("tsk_case", owned.as_deref())
                .await
                .unwrap_err()
                .to_string();
            let prepare = manager
                .prepare_for_task(&repo.task(mode), &make_agent(), &default_config())
                .await
                .map(|_| ());
            let prepare = match (prepare, prepare_reads) {
                (Err(e), _) => e.to_string(),
                (Ok(()), false) => "cross-device link: not read by prepare".to_owned(),
                (Ok(()), true) => panic!("{mode:?} {leaf}: prepare read through a mount"),
            };
            assert!(
                cleanup.contains("cross-device link"),
                "{mode:?} {leaf}: {cleanup}"
            );
            assert!(
                prepare.contains("cross-device link"),
                "{mode:?} {leaf}: {prepare}"
            );
            assert_eq!(snapshot_tree(&repo.root), before, "{mode:?} {leaf}");
            assert_eq!(repo.canary(), sentinel, "{mode:?} {leaf}");
            fixture_tool("/usr/bin/umount", &[&target]).await;
        }
    }
    eprintln!(
        "W2 native same-device regular-file bind mounts over every metadata leaf refused through prepare and cleanup in worktree and isolated modes; project bytes unchanged"
    );
}

#[derive(Debug, PartialEq, Eq)]
struct TreeEntry {
    path: std::path::PathBuf,
    mode: u32,
    uid: u32,
    gid: u32,
    dev: u64,
    ino: u64,
    links: u64,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
    bytes: Option<Vec<u8>>,
}
fn snapshot_tree(root: &Path) -> Vec<TreeEntry> {
    fn visit(root: &Path, path: &Path, result: &mut Vec<TreeEntry>) {
        let m = std::fs::symlink_metadata(path).unwrap();
        result.push(TreeEntry {
            path: path.strip_prefix(root).unwrap().to_owned(),
            mode: m.mode(),
            uid: m.uid(),
            gid: m.gid(),
            dev: m.dev(),
            ino: m.ino(),
            links: m.nlink(),
            size: m.len(),
            mtime: (m.mtime(), m.mtime_nsec()),
            ctime: (m.ctime(), m.ctime_nsec()),
            bytes: if m.is_file() {
                Some(std::fs::read(path).unwrap())
            } else {
                None
            },
        });
        if m.is_dir() {
            let mut children = std::fs::read_dir(path)
                .unwrap()
                .map(|e| e.unwrap().path())
                .collect::<Vec<_>>();
            children.sort();
            for child in children {
                visit(root, &child, result);
            }
        }
    }
    let mut result = Vec::new();
    visit(root, root, &mut result);
    result
}

#[tokio::test]
async fn metadata_reads_and_walks_have_deterministic_bounds() {
    let repo = Repo::new().await;
    let common = ConfinedDir::open(&repo.root.join(".git")).unwrap();
    std::fs::write(
        repo.root.join(".git/large"),
        vec![b'x'; METADATA_LIMIT as usize + 1],
    )
    .unwrap();
    assert!(
        text(&common, "large")
            .unwrap_err()
            .to_string()
            .contains("bound")
    );
    let mut remaining = 0;
    assert!(
        scan_locks_bounded(&common, 0, &mut remaining)
            .unwrap_err()
            .to_string()
            .contains("bound")
    );
    assert!(
        scan_locks(&common, 32)
            .unwrap_err()
            .to_string()
            .contains("bound")
    );
}

#[tokio::test]
async fn isolated_git_lock_is_preserved_by_read_only_preflight() {
    let repo = Repo::new().await;
    let manager = repo.manager();
    repo.prepare(&manager, WorkspaceMode::Isolated).await;
    std::fs::write(repo.path().join(".git/index.lock"), "active lock\n").unwrap();
    let before = snapshot_tree(&repo.root);
    let sentinel = repo.canary();
    assert!(manager.cleanup_for_task("tsk_case", None).await.is_err());
    assert_eq!(snapshot_tree(&repo.root), before);
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn native_clone_and_copy_io_failure_stops_disposal_and_keeps_refs() {
    let repo = Repo::new().await;
    std::fs::create_dir(repo.root.join(".orchestry")).unwrap();
    std::fs::write(repo.root.join(".orchestry/workspace-exclude"), b"").unwrap();
    let objects = repo.root.join(".git/objects");
    let original = std::fs::metadata(&objects).unwrap().permissions();
    let refs = repo
        .git(&["for-each-ref", "--format=%(refname) %(objectname)"])
        .await;
    let sentinel = repo.canary();
    let denied = objects.clone();
    let pm = Arc::new(TestProcessManager::with(move |_, args| {
        if args[0] == "clone" {
            std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o000)).unwrap();
        }
        Behavior::Real
    }));
    let manager =
        GitWorkspaceManager::new_checked(repo.root.clone(), repo.root.join(".orchestry"), pm);
    // The OS denial is injected after the read-only preflight, at the clone
    // boundary. Both failing children are genuine Git and rsync, not scripts.
    let outcome = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Isolated),
            &make_agent(),
            &default_config(),
        )
        .await;
    // Restore the fixture before assertions and TempDir teardown.
    std::fs::set_permissions(&objects, original).unwrap();
    let error = outcome.unwrap_err();
    assert!(
        error.to_string().contains("clone and copy failed"),
        "{error}"
    );
    assert!(
        error.to_string().contains("failed fill phase 1 contents"),
        "{error}"
    );
    assert!(repo.path().exists());
    assert!(manager.cleanup_for_task("tsk_case", None).await.is_err());
    // A failed copy can itself have made an unreadable child. WO3 stops there;
    // it promises no guaranteed disposal and no later admin/ref mutation.
    let unreadable = repo.path().join(".git/objects");
    if unreadable.exists() {
        std::fs::set_permissions(unreadable, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    assert_eq!(
        repo.git(&["for-each-ref", "--format=%(refname) %(objectname)"])
            .await,
        refs
    );
    assert_eq!(repo.canary(), sentinel);
    eprintln!(
        "WV31 real Git/rsync children with injected permission-denial boundary; no substitution, disposal stopped in phase 1, no admin/ref cleanup"
    );
}

#[test]
fn injected_system_errors_map_to_workspace_without_weak_fallback() {
    for errno in [
        nix::libc::EXDEV,
        nix::libc::ENOSYS,
        nix::libc::EINVAL,
        nix::libc::EACCES,
    ] {
        let error = checked::<(), _>(
            "prefix open",
            Err(ConfinedError::Io(std::io::Error::from_raw_os_error(errno))),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            orch_core::Error::Domain(orch_domain::DomainError::Workspace { .. })
        ));
        assert!(error.to_string().contains("prefix open"));
    }
    eprintln!(
        "injected error mapping only; actual no-fallback syscall tests remain accepted W2 evidence"
    );
}

#[tokio::test]
async fn supported_relative_gitdir_and_absolute_common_link_bind_the_held_repository() {
    let repo = Repo::new().await;
    let manager = repo.manager();
    let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).unwrap().to_owned();
    let gitdir = repo.path().join(".git");
    let link = std::fs::read_to_string(&gitdir).unwrap();
    let admin = Path::new(link.trim().strip_prefix("gitdir: ").unwrap());
    std::fs::write(
        &gitdir,
        format!(
            "gitdir: ../../../.git/worktrees/{}\n",
            admin.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();
    std::fs::write(
        admin.join("commondir"),
        format!("{}\n", repo.root.join(".git").display()),
    )
    .unwrap();
    let sentinel = repo.canary();
    assert_eq!(
        branch(&repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await),
        Some(owned.as_str())
    );
    repo.manager()
        .cleanup_for_task("tsk_case", Some(&owned))
        .await
        .unwrap();
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn unrepresentable_display_path_refuses_before_exclusive_claim() {
    use std::os::unix::ffi::OsStringExt;
    let mut repo = Repo::new().await;
    let renamed = repo
        .temp
        .path()
        .join(OsString::from_vec(b"project-\xff".to_vec()));
    std::fs::rename(&repo.root, &renamed).unwrap();
    repo.root = renamed;
    let sentinel = repo.canary();
    let outcome = repo
        .manager()
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await;
    assert!(outcome.is_err());
    assert!(
        !repo.path().exists(),
        "a display conversion error must not leave an unclaimed empty directory"
    );
    assert_eq!(repo.canary(), sentinel);
}

async fn divergent_worktree(repo: &Repo) -> String {
    let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).expect("the worktree branch").to_owned();
    let path = repo.path();
    let checkout = path.to_str().expect("the temporary path is UTF-8");
    std::fs::write(path.join("base.txt"), "worktree change\n").expect("edit the worktree");
    repo.git(&["-C", checkout, "commit", "-qam", "worktree"])
        .await;
    std::fs::write(repo.root.join("base.txt"), "main change\n").expect("edit main");
    repo.git(&["commit", "-qam", "main"]).await;
    owned
}

#[tokio::test]
async fn checked_merge_returns_conflict_after_real_abort() {
    let repo = Repo::new().await;
    let owned = divergent_worktree(&repo).await;
    let before = repo.git(&["rev-parse", "HEAD"]).await;
    let manager = repo.manager();
    let result = manager
        .merge_back_for_task("tsk_case", &owned)
        .await
        .expect("Git confirmed the conflict and abort");
    assert!(
        result
            .conflict_info()
            .expect("conflict")
            .contains("base.txt")
    );
    assert_eq!(repo.git(&["rev-parse", "HEAD"]).await, before);
    assert_eq!(repo.git(&["ls-files", "--unmerged"]).await, "");
    assert!(!repo.root.join(".git/MERGE_HEAD").exists());
    assert_eq!(
        std::fs::read(repo.root.join("base.txt")).expect("main file restored"),
        b"main change\n"
    );
    assert_eq!(
        std::fs::read(repo.path().join("base.txt")).expect("worktree retained"),
        b"worktree change\n"
    );
}

#[tokio::test]
async fn checked_merge_rejects_nonzero_abort_for_a_real_conflict() {
    let repo = Repo::new().await;
    let owned = divergent_worktree(&repo).await;
    let index_lock = repo.root.join(".git/index.lock");
    let pm = Arc::new(TestProcessManager::with(move |_, args| {
        if args == ["merge", "--abort"] {
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&index_lock)
                .expect("prevent Git from resetting its index");
        }
        Behavior::Real
    }));
    let manager =
        GitWorkspaceManager::new_checked(repo.root.clone(), repo.root.join(".orchestry"), pm);
    let error = manager
        .merge_back_for_task("tsk_case", &owned)
        .await
        .expect_err("an unconfirmed abort is a workspace error");
    assert!(error.to_string().contains("index.lock"), "{error}");
    assert!(repo.root.join(".git/MERGE_HEAD").exists());
    assert!(!repo.git(&["ls-files", "--unmerged"]).await.is_empty());
    assert!(repo.path().is_dir());
}

#[tokio::test]
async fn checked_merge_rejects_conflict_text_without_index_evidence() {
    let repo = Repo::new().await;
    let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).expect("the worktree branch");
    let pm = Arc::new(TestProcessManager::with(|_, args| {
        if args.windows(2).any(|pair| pair == ["merge", "--no-ff"]) {
            Behavior::Script {
                stdout: "",
                stderr: "CONFLICT",
                code: 1,
            }
        } else {
            Behavior::Real
        }
    }));
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let error = manager
        .merge_back_for_task("tsk_case", owned)
        .await
        .expect_err("output text alone does not prove a conflict");
    assert!(
        error.to_string().contains("did not confirm a conflict"),
        "{error}"
    );
    assert!(
        !pm.calls()
            .iter()
            .any(|call| call.args == ["merge", "--abort"])
    );
}

#[tokio::test]
async fn checked_merge_conflict_keeps_the_legacy_utf16_limit() {
    let repo = Repo::new().await;
    let prepared = repo.prepare(&repo.manager(), WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).expect("the worktree branch");
    let oid: &'static str = Box::leak(repo.git(&["rev-parse", owned]).await.into_boxed_str());
    let message: &'static str = Box::leak("😀".repeat(600).into_boxed_str());
    let pm = Arc::new(TestProcessManager::with(move |_, args| {
        if args == ["merge", "--abort"] {
            Behavior::Script {
                stdout: "",
                stderr: "",
                code: 0,
            }
        } else if args.windows(2).any(|pair| pair == ["merge", "--no-ff"]) {
            Behavior::Script {
                stdout: "",
                stderr: message,
                code: 1,
            }
        } else if args == ["rev-parse", "--verify", "MERGE_HEAD"] {
            Behavior::Script {
                stdout: oid,
                stderr: "",
                code: 0,
            }
        } else if args == ["-c", "core.quotepath=true", "ls-files", "--unmerged"] {
            Behavior::Script {
                stdout: "synthetic unmerged entry",
                stderr: "",
                code: 0,
            }
        } else {
            Behavior::Real
        }
    }));
    let manager =
        GitWorkspaceManager::new_checked(repo.root.clone(), repo.root.join(".orchestry"), pm);
    let sentinel = repo.canary();
    let result = manager
        .merge_back_for_task("tsk_case", owned)
        .await
        .expect("confirmed synthetic conflict");
    assert_eq!(result.conflict_info().expect("conflict"), "😀".repeat(500));
    assert_eq!(repo.canary(), sentinel);
}

async fn write_merge_fixture(repo: &Repo, relative: &str, contents: &str) {
    let path = repo.path();
    let path_arg = path.to_str().expect("fixture path is UTF-8");
    std::fs::write(path.join(relative), contents).expect("write task checkout file");
    repo.git(&["-C", path_arg, "add", relative]).await;
    repo.git(&["-C", path_arg, "commit", "-qm", "task edit"])
        .await;
}

#[tokio::test]
async fn checked_merge_uses_project_user_for_both_commit_identities() {
    let repo = Repo::new().await;
    for key in ["author.name", "committer.name"] {
        repo.git(&["config", "--local", key, "Role override"]).await;
    }
    for key in ["author.email", "committer.email"] {
        repo.git(&["config", "--local", key, "role@example.invalid"])
            .await;
    }
    let manager = repo.manager_with_snapshot(EnvSnapshot {
        base: vec![
            ("GIT_AUTHOR_NAME".into(), "Ambient Author".into()),
            ("GIT_AUTHOR_EMAIL".into(), "author@example.invalid".into()),
        ],
        forced: vec![
            ("GIT_COMMITTER_NAME".into(), "Ambient Committer".into()),
            (
                "GIT_COMMITTER_EMAIL".into(),
                "committer@example.invalid".into(),
            ),
        ],
    });
    let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).expect("task branch");
    write_merge_fixture(&repo, "owned.txt", "owned change\n").await;
    let result = manager
        .merge_back_for_task("tsk_case", owned)
        .await
        .expect("configured merge");
    assert_eq!(result, MergeResult::Success);
    let commit = repo.git(&["cat-file", "-p", "HEAD"]).await;
    assert_eq!(
        commit
            .lines()
            .filter(|line| line.starts_with("parent "))
            .count(),
        2
    );
    for role in ["author", "committer"] {
        let prefix = format!("{role} fixture <fixture@example.invalid> ");
        assert!(commit.lines().any(|line| line.starts_with(&prefix)));
    }
}

#[tokio::test]
async fn checked_merge_refuses_incomplete_or_nonlocal_identity_before_mutation() {
    for case in [
        "none",
        "name only",
        "email only",
        "blank name",
        "global only",
        "environment only",
    ] {
        let repo = Repo::new().await;
        let mut snapshot = EnvSnapshot::default();
        if case == "global only" {
            let global = repo.temp.path().join("invented.gitconfig");
            std::fs::write(
                &global,
                "[user]\nname = Global User\nemail = global@example.invalid\n",
            )
            .expect("write fixture global config");
            snapshot
                .base
                .push(("GIT_CONFIG_GLOBAL".into(), global.into_os_string()));
        } else if case == "environment only" {
            snapshot.base = vec![
                ("GIT_AUTHOR_NAME".into(), "Ambient Author".into()),
                ("GIT_AUTHOR_EMAIL".into(), "author@example.invalid".into()),
                ("GIT_COMMITTER_NAME".into(), "Ambient Committer".into()),
                (
                    "GIT_COMMITTER_EMAIL".into(),
                    "committer@example.invalid".into(),
                ),
            ];
        }
        let manager = repo.manager_with_snapshot(snapshot);
        let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
        let owned = branch(&prepared).expect("task branch");
        write_merge_fixture(&repo, "owned.txt", "owned change\n").await;
        if case == "blank name" {
            repo.git(&["config", "--local", "user.name", " "]).await;
        } else if case != "name only" {
            repo.git(&["config", "--local", "--unset", "user.name"])
                .await;
        }
        if !matches!(case, "email only" | "blank name") {
            repo.git(&["config", "--local", "--unset", "user.email"])
                .await;
        }
        let checked_ref = format!("refs/heads/{owned}");
        let head = repo.git(&["rev-parse", "HEAD"]).await;
        let task_tip = repo.git(&["rev-parse", &checked_ref]).await;
        let index_path = repo.root.join(".git/index");
        let index = std::fs::read(&index_path).expect("read original index bytes");
        let refusal = manager
            .merge_back_for_task("tsk_case", owned)
            .await
            .expect_err("merge requires both project-local settings");
        assert!(
            matches!(
                &refusal,
                orch_core::Error::WorkspaceMergeIdentity { branch } if branch == owned
            ),
            "{case}: {refusal}"
        );
        let diagnostic = refusal.to_string();
        assert!(diagnostic.contains("git config --local user.name"));
        assert!(diagnostic.contains("git config --local user.email"));
        assert!(diagnostic.contains(&format!(
            "git merge --no-ff {checked_ref} -m \"Merge {owned}\""
        )));
        assert_eq!(repo.git(&["rev-parse", "HEAD"]).await, head, "{case}");
        assert_eq!(
            std::fs::read(index_path).expect("read settled index"),
            index,
            "{case}"
        );
        assert_eq!(
            repo.git(&["rev-parse", &checked_ref]).await,
            task_tip,
            "{case}"
        );
        assert!(!repo.root.join(".git/MERGE_HEAD").exists(), "{case}");
        assert!(!repo.root.join("owned.txt").exists(), "{case}");
        assert_eq!(
            std::fs::read_to_string(repo.path().join("owned.txt")).expect("task work kept"),
            "owned change\n"
        );
    }
}

#[tokio::test]
async fn checked_merge_with_project_identity_reports_and_aborts_a_real_conflict() {
    let repo = Repo::new().await;
    let manager = repo.manager();
    let prepared = repo.prepare(&manager, WorkspaceMode::Worktree).await;
    let owned = branch(&prepared).expect("task branch");
    write_merge_fixture(&repo, "base.txt", "task edit\n").await;
    std::fs::write(repo.root.join("base.txt"), "main edit\n").expect("write divergent main");
    repo.git(&["add", "base.txt"]).await;
    repo.git(&["commit", "-qm", "main edit"]).await;
    let head = repo.git(&["rev-parse", "HEAD"]).await;
    let result = manager
        .merge_back_for_task("tsk_case", owned)
        .await
        .expect("real conflict");
    assert!(
        result
            .conflict_info()
            .expect("conflict information")
            .contains("CONFLICT")
    );
    assert_eq!(repo.git(&["rev-parse", "HEAD"]).await, head);
    assert!(!repo.root.join(".git/MERGE_HEAD").exists());
    assert!(repo.git(&["ls-files", "--unmerged"]).await.is_empty());
    assert_eq!(
        std::fs::read_to_string(repo.root.join("base.txt")).expect("read main file"),
        "main edit\n"
    );
    assert!(repo.path().is_dir());
}

/// A workspace tool that fills the output bound, then holds its pipes open.
fn stalling_manager(bytes: usize, kill: bool) -> Arc<TestProcessManager> {
    let manager = TestProcessManager::with(move |_, args| {
        if args.first().is_some_and(|arg| arg == "worktree") {
            Behavior::Stall { bytes, seconds: 30 }
        } else {
            Behavior::Real
        }
    });
    Arc::new(if kill { manager.killing() } else { manager })
}
fn process_exists(pid: u32) -> bool {
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), None).is_ok()
}
/// Ready once the stalled `worktree` tool has been spawned: the spawn and its
/// duty are one step, so the operation is then pending on the tool's pipes.
async fn tool_started(pm: &TestProcessManager) {
    assert!(wait_until(|| pm.lines().iter().any(|line| line.contains("worktree"))).await);
}
async fn wait_until(mut condition: impl FnMut() -> bool) -> bool {
    for _ in 0..500 {
        if condition() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

#[tokio::test]
async fn output_bound_kills_and_settles_the_tool_before_disposal_and_keeps_custody_usable() {
    let repo = Repo::new().await;
    let pm = stalling_manager(OUTPUT_LIMIT as usize + 4096, true);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let sentinel = repo.canary();
    let error = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("tool output read bound reached"), "{error}");
    assert!(
        error.contains("tool kill signal sent; exit verified and settled"),
        "{error}"
    );
    assert!(error.contains("contents and name removed"), "{error}");
    // Disposal ran only after the leader was gone, and nothing is still owed.
    let pids = pm.pids();
    let stalled = pids.last().copied().unwrap();
    assert!(!process_exists(stalled));
    assert!(!repo.path().exists());
    assert!(manager.project().unwrap().custody.unsettled().is_none());
    drop(manager.project().unwrap().hold().await.unwrap());
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn unverified_settlement_retains_the_claim_and_refuses_every_manager_until_it_settles() {
    let repo = Repo::new().await;
    let pm = stalling_manager(OUTPUT_LIMIT as usize + 4096, false);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let sentinel = repo.canary();
    let error = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("settlement unverified"), "{error}");
    assert!(error.contains("claim retained"), "{error}");
    let stalled = pm.pids().last().copied().unwrap();
    assert!(process_exists(stalled));
    assert!(repo.path().exists(), "the claim must not be disposed of");
    let other = repo.manager();
    for refused in [&manager, &other] {
        let error = refused
            .cleanup_for_task("tsk_case", None)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("project mutation refused"), "{error}");
        let error = refused
            .prepare_for_task(
                &repo.task(WorkspaceMode::Worktree),
                &make_agent(),
                &default_config(),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("project mutation refused"), "{error}");
        assert!(
            refused
                .changed_files_for_task("tsk_case", "orchestry/tsk_case/x")
                .await
                .is_err()
        );
    }
    // The leader's exit and an empty group are what release the project.
    pm.end_tool(stalled).await;
    assert!(wait_until(|| manager.project().unwrap().custody.unsettled().is_none()).await);
    drop(other.project().unwrap().hold().await.unwrap());
    assert_eq!(repo.canary(), sentinel);
}

#[tokio::test]
async fn cancelling_a_tool_keeps_the_project_refused_until_the_killed_group_is_verified() {
    let repo = Repo::new().await;
    let pm = stalling_manager(1, true);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let task = repo.task(WorkspaceMode::Worktree);
    let cancelled = tokio::time::timeout(
        Duration::from_millis(300),
        manager.prepare_for_task(&task, &make_agent(), &default_config()),
    )
    .await;
    assert!(cancelled.is_err(), "the stalled tool must still be running");
    let stalled = pm.pids().last().copied().unwrap();
    // The operation's lock is gone, but its duty is not: no await has let the
    // watcher run yet, so the very next operation must meet the refusal.
    let error = manager
        .cleanup_for_task("tsk_case", None)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("project mutation refused"), "{error}");
    assert!(wait_until(|| manager.project().unwrap().custody.unsettled().is_none()).await);
    assert!(!process_exists(stalled));
    // Cancellation disposes of nothing: the claim stays for a later cleanup.
    assert!(repo.path().exists());
    drop(manager.project().unwrap().hold().await.unwrap());
}

#[tokio::test]
async fn an_open_duty_outlives_manager_replacement_and_watcher_exhaustion() {
    let repo = Repo::new().await;
    let pm = stalling_manager(OUTPUT_LIMIT as usize + 4096, false);
    let key = {
        let meta = std::fs::metadata(&repo.root).unwrap();
        (meta.dev(), meta.ino())
    };
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let error = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("settlement unverified"), "{error}");
    let stalled = pm.pids().last().copied().unwrap();
    // Every manager is gone, and the bounded watcher has run out its time.
    drop(manager);
    tokio::time::sleep(SETTLE_BOUND * 3).await;
    assert!(LOCKS.get().unwrap().lock().unwrap().contains_key(&key));
    let rebuilt = repo.manager();
    let error = rebuilt
        .cleanup_for_task("tsk_case", None)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("project mutation refused"), "{error}");
    assert!(
        error.contains(&format!("tool process group {stalled}")),
        "{error}"
    );
    // With no watcher left, the next operation's own check discharges the duty
    // once the leader's exit and an empty group are observable.
    pm.end_tool(stalled).await;
    assert!(wait_until(|| rebuilt.project().unwrap().custody.unsettled().is_none()).await);
    drop(rebuilt.project().unwrap().hold().await.unwrap());
    // Healthy state is reclaimed once nothing refers to it.
    drop(rebuilt);
    reclaim();
    assert!(!LOCKS.get().unwrap().lock().unwrap().contains_key(&key));
}

/// A fixture workspace tool that has exited and been reaped; its group id is
/// not in use.
async fn gone_leader() -> u32 {
    let pm = TestProcessManager::with(|_, _| Behavior::Script {
        stdout: "",
        stderr: "",
        code: 0,
    });
    let child = pm
        .spawn_workspace_tool(
            WorkspaceTool::Git,
            &[],
            SpawnOptions {
                cwd: std::env::temp_dir(),
                ..Default::default()
            },
        )
        .unwrap();
    child.exit.wait().await;
    child.pid
}

#[tokio::test]
async fn only_an_affirmative_leader_exit_discharges_a_duty() {
    let abandoned = ExitSignal::channel().1;
    let cases = [
        (
            "failed reap",
            ExitSignal::resolved(ExitOutcome {
                code: None,
                signal: None,
            }),
            false,
        ),
        ("abandoned notifier", abandoned, false),
        (
            "exit code",
            ExitSignal::resolved(ExitOutcome {
                code: Some(0),
                signal: None,
            }),
            true,
        ),
        (
            "signal",
            ExitSignal::resolved(ExitOutcome {
                code: None,
                signal: Some(9),
            }),
            true,
        ),
    ];
    for (name, exit, discharged) in cases {
        let custody = Arc::new(Custody::default());
        let pid = gone_leader().await;
        let mut settlement = Settlement::begin(Arc::clone(&custody), pid, exit);
        assert_eq!(settlement.settle(false).await.is_ok(), discharged, "{name}");
        assert_eq!(custody.is_open(), !discharged, "{name}");
        if !discharged {
            // The same refusal stands when the duty is checked again, and
            // when the settlement is abandoned to its watcher.
            assert!(custody.unsettled().is_some(), "{name}");
            drop(settlement);
            tokio::time::sleep(SETTLE_BOUND * 2).await;
            assert!(custody.unsettled().is_some(), "{name}");
        }
    }
}

/// A live fixture tool: a stalled process that its own owner can signal.
fn live_tool(pm: &TestProcessManager) -> orch_core::process::SpawnedChild {
    pm.spawn_workspace_tool(
        WorkspaceTool::Git,
        &["worktree".to_owned()],
        SpawnOptions {
            cwd: std::env::temp_dir(),
            ..Default::default()
        },
    )
    .unwrap()
}
/// End a fixture tool the test spawned, through its own owner.
async fn end(child: &orch_core::process::SpawnedChild) {
    assert_eq!(
        child.exit.signal_group(Signal::Kill).outcome().await,
        GroupSignal::Delivered
    );
    assert_eq!(child.exit.wait().await.signal, Some(9));
}

#[tokio::test]
async fn an_unknown_exit_is_never_signalled_and_stays_refused() {
    let pm = stalling_manager(1, true);
    let child = live_tool(&pm);
    // The leader is alive, but the evidence for it is gone: the notifier was
    // abandoned without an outcome and nothing owns the child.
    let lost = ExitSignal::channel().1;
    assert_eq!(lost.state(), ExitState::Lost);
    let custody = Arc::new(Custody::default());
    let mut settlement = Settlement::begin(Arc::clone(&custody), child.pid, lost);
    assert_eq!(
        settlement.settle(true).await,
        Err(Unsettled::Unsignalled(GroupSignal::Unowned))
    );
    assert!(process_exists(child.pid));
    assert!(child.exit.try_get().is_none());
    // Abandoned to its watcher, the duty is still not signalled or discharged.
    drop(settlement);
    tokio::time::sleep(SETTLE_BOUND * 3).await;
    assert!(process_exists(child.pid));
    let open = custody.unsettled().unwrap();
    assert!(
        open.contains(&format!("tool process group {}", child.pid)),
        "{open}"
    );
    assert!(
        open.contains("exit evidence unknown, not signalled"),
        "{open}"
    );
    // Only a pid-keyed signal could have reached it, and none was sent.
    assert_eq!(pm.pid_signals(), []);
    end(&child).await;
}

#[tokio::test]
async fn a_signal_requested_before_the_reap_is_not_sent_after_it() {
    // The observe/act interval, deterministically: the settlement asks while
    // the leader looks unreaped; the leader is reaped before its owner serves
    // the request. The bystander below holds the pid the settlement names, as a
    // reused pid would be held, and must not be signalled.
    let pm = stalling_manager(1, true);
    let bystander = live_tool(&pm);
    let (mut owner, exit) = ExitSignal::owned_channel();
    assert_eq!(exit.state(), ExitState::Pending);
    let custody = Arc::new(Custody::default());
    let mut settlement = Settlement::begin(Arc::clone(&custody), bystander.pid, exit);
    let serve = async {
        let request = owner.next_request().await.unwrap();
        owner.notify(ExitOutcome {
            code: Some(0),
            signal: None,
        });
        drop(request);
    };
    let (_, settled) = tokio::join!(serve, settlement.settle(true));
    // The leader's exit is affirmed and the named group is empty, so the duty
    // settles; no signal was sent to the pid.
    assert!(settled.is_ok(), "{settled:?}");
    assert!(process_exists(bystander.pid));
    assert!(bystander.exit.try_get().is_none());
    assert_eq!(pm.pid_signals(), []);
    end(&bystander).await;
}

#[tokio::test]
async fn refusal_names_every_outstanding_duty_and_held_claim() {
    let repo = Repo::new().await;
    let pm = stalling_manager(OUTPUT_LIMIT as usize + 4096, false);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    assert_eq!(manager.outstanding_duties(), Vec::<String>::new());
    let error = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await
        .unwrap_err()
        .to_string();
    // The kill was refused by the system: the reason says so, not that the
    // leader exited.
    assert!(error.contains("kill was refused"), "{error}");
    assert!(error.contains("claim retained"), "{error}");
    let stalled = pm.pids().last().copied().unwrap();
    let outstanding = manager.outstanding_duties();
    assert_eq!(
        outstanding,
        [
            format!("tool process group {stalled} (leader unreaped)"),
            "claim for task tsk_case held".to_owned(),
        ]
    );
    let refused = manager
        .cleanup_for_task("tsk_case", None)
        .await
        .unwrap_err()
        .to_string();
    for line in &outstanding {
        assert!(refused.contains(line.as_str()), "{refused}");
    }
    assert!(process_exists(stalled));
    assert_eq!(pm.pid_signals(), []);
    pm.end_tool(stalled).await;
    assert!(wait_until(|| manager.outstanding_duties().is_empty()).await);
}

#[tokio::test]
async fn shutdown_reports_what_it_cannot_reap_and_never_signals_a_pid() {
    let repo = Repo::new().await;
    // The system refuses every signal, so the tool cannot be stopped.
    let pm = stalling_manager(OUTPUT_LIMIT as usize + 4096, false);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await
        .unwrap_err();
    let stalled = pm.pids().last().copied().unwrap();
    let outstanding = manager.shutdown_custody().await;
    assert_eq!(
        outstanding,
        [
            format!("tool process group {stalled} (leader unreaped)"),
            "claim for task tsk_case held".to_owned(),
        ]
    );
    assert!(process_exists(stalled));
    assert!(repo.path().exists(), "the claim must stay held");
    assert_eq!(pm.pid_signals(), []);
    // Shutdown ends new use of the project.
    let error = manager
        .cleanup_for_task("tsk_case", None)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("workspace shut down"), "{error}");
    // Once the tool is gone, a second shutdown verifies it and reports nothing.
    pm.end_tool(stalled).await;
    assert_eq!(manager.shutdown_custody().await, Vec::<String>::new());
}

#[tokio::test]
async fn shutdown_kills_a_running_tool_through_its_owner_and_reaps_it() {
    let repo = Repo::new().await;
    let pm = stalling_manager(1, true);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let task = repo.task(WorkspaceMode::Worktree);
    // The operation is not cancelled: it is running its stalled tool when
    // shutdown starts, so the kill is shutdown's own request to the owner.
    let (agent, config) = (make_agent(), default_config());
    let operation = manager.prepare_for_task(&task, &agent, &config);
    let stop = async {
        tool_started(&pm).await;
        manager.shutdown_custody().await
    };
    let (result, outstanding) = tokio::join!(operation, stop);
    assert_eq!(outstanding, Vec::<String>::new());
    let stalled = pm.pids().last().copied().unwrap();
    assert!(!process_exists(stalled));
    assert_eq!(pm.pid_signals(), []);
    // The admitted operation ended on the killed tool and spawned nothing more.
    assert!(result.is_err());
    assert!(pm.lines().last().unwrap().contains("worktree"));
}

#[tokio::test]
async fn an_operation_admitted_before_shutdown_cannot_spawn_after_it() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::real());
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    // Past the closure check, holding the project, with no tool open yet: the
    // state of an operation between two tool calls or waiting for admission.
    let project = manager.project().unwrap();
    let admitted = project.hold().await.unwrap();
    assert_eq!(manager.shutdown_custody().await, Vec::<String>::new());
    let error = manager
        .tool_unbracketed(
            &project.custody,
            WorkspaceTool::Git,
            &["--version".to_owned()],
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("workspace shut down"), "{error}");
    assert_eq!(pm.calls(), []);
    assert!(!project.custody.is_open());
    drop(admitted);
    assert_eq!(pm.calls(), []);
}

#[tokio::test]
async fn an_operation_queued_before_shutdown_is_refused_when_it_is_let_in() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::real());
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let project = manager.project().unwrap();
    let admitted = project.hold().await.unwrap();
    let mut queued = Box::pin(manager.cleanup_for_task("tsk_case", None));
    // One poll takes the operation past the initial closure check (the project
    // is still open) and parks it on the serial guard. Pending is the readiness
    // signal: a refusal at the initial check would have been ready.
    assert!(futures::poll!(queued.as_mut()).is_pending());
    assert_eq!(manager.shutdown_custody().await, Vec::<String>::new());
    drop(admitted);
    let error = queued.await.unwrap_err().to_string();
    assert!(error.contains("workspace shut down"), "{error}");
    assert_eq!(pm.calls(), []);
}

#[tokio::test]
async fn a_queued_hold_is_refused_after_workspace_shutdown() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::real());
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let project = manager.project().unwrap();

    let first = project.hold().await.unwrap();
    let mut queued = Box::pin(project.hold());
    // This poll passes the initial open check and parks on the serial lock.
    assert!(futures::poll!(queued.as_mut()).is_pending());

    assert_eq!(manager.shutdown_custody().await, Vec::<String>::new());
    drop(first);
    let error = queued.await.unwrap_err().to_string();
    assert!(
        error.contains("workspace custody: project mutation refused; workspace shut down"),
        "{error}"
    );
    assert_eq!(pm.calls(), []);
}

#[tokio::test]
async fn a_queued_hold_is_admitted_when_the_workspace_stays_open() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::real());
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let project = manager.project().unwrap();

    let first = project.hold().await.unwrap();
    let mut queued = Box::pin(project.hold());
    assert!(futures::poll!(queued.as_mut()).is_pending());

    drop(first);
    drop(queued.await.unwrap());
    assert_eq!(pm.calls(), []);
}

#[tokio::test]
async fn a_queued_hold_is_refused_when_the_previous_holder_leaves_an_unsettled_duty() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::real());
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let project = manager.project().unwrap();
    let pid = gone_leader().await;

    let first = project.hold().await.unwrap();
    let mut queued = Box::pin(project.hold());
    assert!(futures::poll!(queued.as_mut()).is_pending());

    let (owner, exit) = ExitSignal::owned_channel();
    let mut settlement = Settlement::begin(Arc::clone(&project.custody), pid, exit);
    drop(first);
    // Observe the result while the owner still presents a pending exit.
    let result = queued.await.map(drop);

    // Discharge the duty even if the queued hold unexpectedly succeeded.
    owner.notify(ExitOutcome {
        code: Some(0),
        signal: None,
    });
    settlement.settle(false).await.unwrap();
    assert!(!project.custody.is_open());

    let error = result.unwrap_err().to_string();
    assert!(
        error.contains(&format!(
            "workspace custody: project mutation refused; settlement unverified for tool process group {pid} (leader unreaped)"
        )),
        "{error}"
    );
    assert_eq!(pm.calls(), []);
}

#[tokio::test]
async fn a_queued_hold_is_admitted_after_the_duty_has_an_affirmed_exit() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::real());
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let project = manager.project().unwrap();
    let pid = gone_leader().await;

    let first = project.hold().await.unwrap();
    let mut queued = Box::pin(project.hold());
    assert!(futures::poll!(queued.as_mut()).is_pending());

    let (owner, exit) = ExitSignal::owned_channel();
    let mut settlement = Settlement::begin(Arc::clone(&project.custody), pid, exit);
    owner.notify(ExitOutcome {
        code: Some(0),
        signal: None,
    });
    drop(first);
    let result = queued.await.map(drop);
    let duty_open = project.custody.is_open();
    // Finish the fixture's settlement even if admission already removed the duty.
    settlement.settle(false).await.unwrap();

    result.unwrap();
    assert!(!duty_open);
    drop(project.hold().await.unwrap());
    assert_eq!(pm.calls(), []);
}

#[tokio::test]
async fn shutdown_closes_every_manager_for_the_root() {
    let repo = Repo::new().await;
    let first_pm = Arc::new(TestProcessManager::real());
    let second_pm = Arc::new(TestProcessManager::real());
    let first = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        first_pm.clone(),
    );
    let second = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        second_pm.clone(),
    );
    assert_eq!(first.shutdown_custody().await, Vec::<String>::new());
    // The second manager was built before shutdown and the third after it; both
    // share the first one's custody, and the owner of the custody is the root.
    let third = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        second_pm.clone(),
    );
    for manager in [&second, &third] {
        for refused in [
            manager
                .prepare_for_task(
                    &repo.task(WorkspaceMode::Worktree),
                    &make_agent(),
                    &default_config(),
                )
                .await
                .map(|_| ()),
            manager.cleanup_for_task("tsk_case", None).await,
            manager
                .changed_files_for_task("tsk_case", "orchestry/tsk_case/x")
                .await
                .map(|_| ()),
        ] {
            let error = refused.unwrap_err().to_string();
            assert!(error.contains("workspace shut down"), "{error}");
        }
    }
    assert_eq!(second_pm.calls(), []);
    assert_eq!(first_pm.calls(), []);
    // Their own shutdown agrees, and says nothing is owed.
    assert_eq!(second.shutdown_custody().await, Vec::<String>::new());
}

#[tokio::test]
async fn a_cancelled_fill_keeps_its_claim_in_the_outstanding_report() {
    let repo = Repo::new().await;
    // The owner cannot deliver a kill, so the cancelled tool stays unsettled.
    let pm = stalling_manager(1, false);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let task = repo.task(WorkspaceMode::Worktree);
    let (agent, config) = (make_agent(), default_config());
    let mut operation = Box::pin(manager.prepare_for_task(&task, &agent, &config));
    // Cancel only once the stalled tool has been started, so the cancelled fill
    // is one that has a duty open, not one that never got that far.
    tokio::select! {
        _ = &mut operation => panic!("the stalled tool must still be running"),
        () = tool_started(&pm) => {}
    }
    drop(operation);
    let stalled = pm.pids().last().copied().unwrap();
    assert!(repo.path().exists(), "cancellation disposes of nothing");
    // The returned-error arm never ran; the claim is reported all the same.
    let expected = [
        format!("tool process group {stalled} (leader unreaped)"),
        "claim for task tsk_case held".to_owned(),
    ];
    assert_eq!(manager.outstanding_duties(), expected);
    let refused = manager
        .cleanup_for_task("tsk_case", None)
        .await
        .unwrap_err()
        .to_string();
    for line in &expected {
        assert!(refused.contains(line.as_str()), "{refused}");
    }
    // Shutdown cannot stop it either, and reports both.
    assert_eq!(manager.shutdown_custody().await, expected);
    assert_eq!(pm.pid_signals(), []);
    // Once the tool is gone nothing is owed, claim included; the directory is
    // left for a later cleanup.
    pm.end_tool(stalled).await;
    assert_eq!(manager.shutdown_custody().await, Vec::<String>::new());
    assert_eq!(manager.outstanding_duties(), Vec::<String>::new());
    assert!(repo.path().exists());
}

#[tokio::test]
async fn a_pending_fill_keeps_its_held_claim_in_status_and_unsuccessful_shutdown() {
    let repo = Repo::new().await;
    // The owner cannot deliver a kill, so shutdown cannot settle the tool.
    let pm = stalling_manager(1, false);
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let task = repo.task(WorkspaceMode::Worktree);
    let (agent, config) = (make_agent(), default_config());
    // Not cancelled: the fill is pending on the tool's pipes throughout.
    let mut operation = Box::pin(manager.prepare_for_task(&task, &agent, &config));
    let observed = async {
        tool_started(&pm).await;
        let stalled = pm.pids().last().copied().unwrap();
        let expected = [
            format!("tool process group {stalled} (leader unreaped)"),
            "claim for task tsk_case held".to_owned(),
        ];
        // Status, before any shutdown, already names the claim with its tool.
        assert_eq!(manager.outstanding_duties(), expected);
        // The unsuccessful shutdown reports both.
        assert_eq!(manager.shutdown_custody().await, expected);
        (stalled, expected)
    };
    let (stalled, expected) = tokio::select! {
        _ = &mut operation => panic!("the fill must still be pending"),
        observed = observed => observed,
    };
    assert!(futures::poll!(operation.as_mut()).is_pending());
    assert_eq!(manager.outstanding_duties(), expected);
    assert_eq!(pm.pid_signals(), []);
    assert!(repo.path().exists());
    // Cancellation does not drop the claim from the report.
    drop(operation);
    assert_eq!(manager.outstanding_duties(), expected);
    assert_eq!(manager.shutdown_custody().await, expected);
    // Only the tool's affirmed exit discharges the duty, and the claim with it.
    pm.end_tool(stalled).await;
    assert_eq!(manager.shutdown_custody().await, Vec::<String>::new());
    assert_eq!(manager.outstanding_duties(), Vec::<String>::new());
    assert!(repo.path().exists());
}

#[tokio::test]
async fn a_settlement_says_a_kill_was_sent_only_when_one_was() {
    // The leader exits by itself before the kill is asked for: the owner is
    // gone, the request is answered as reaped, and nothing is said to be killed.
    let pm = TestProcessManager::with(|_, _| Behavior::Script {
        stdout: "",
        stderr: "",
        code: 0,
    })
    .killing();
    let child = pm
        .spawn_workspace_tool(
            WorkspaceTool::Git,
            &[],
            SpawnOptions {
                cwd: std::env::temp_dir(),
                ..Default::default()
            },
        )
        .unwrap();
    child.exit.wait().await;
    let custody = Arc::new(Custody::default());
    let mut settlement = Settlement::begin(Arc::clone(&custody), child.pid, child.exit.clone());
    let settled = settlement.settle(true).await.unwrap();
    assert_eq!(settled.kill, Some(GroupSignal::Reaped));
    assert!(
        !settled.describe().contains("killed"),
        "{}",
        settled.describe()
    );
    assert!(settled.describe().contains("no kill was sent"));
    assert!(!custody.is_open());
    // A stalled tool that was signalled has had a kill sent and its exit seen.
    let pm = stalling_manager(1, true);
    let live = live_tool(&pm);
    let mut settlement = Settlement::begin(Arc::clone(&custody), live.pid, live.exit.clone());
    let settled = settlement.settle(true).await.unwrap();
    assert_eq!(settled.kill, Some(GroupSignal::Delivered));
    assert_eq!(
        settled.describe(),
        "kill signal sent; exit verified and settled"
    );
    // A delivered signal paired with a leader that exited normally (it left of
    // its own accord while a group member took the signal) is not reported as
    // having been killed.
    let normal = Settled {
        outcome: ExitOutcome {
            code: Some(0),
            signal: None,
        },
        kill: Some(GroupSignal::Delivered),
    };
    assert!(
        !normal.describe().contains("killed"),
        "{}",
        normal.describe()
    );
    assert!(normal.describe().contains("kill signal sent"));
    // Every other answer, and none, is described without claiming a kill.
    for kill in [
        Some(GroupSignal::Failed),
        Some(GroupSignal::Unowned),
        Some(GroupSignal::Reaped),
        None,
    ] {
        let settled = Settled {
            outcome: ExitOutcome {
                code: Some(0),
                signal: None,
            },
            kill,
        };
        assert!(
            !settled.describe().starts_with("killed"),
            "{kill:?}: {}",
            settled.describe()
        );
    }
}

#[tokio::test]
async fn a_group_member_outliving_its_leader_is_awaited_never_signalled() {
    let repo = Repo::new().await;
    let pm = Arc::new(TestProcessManager::with(|_, args| {
        if args.first().is_some_and(|arg| arg == "worktree") {
            Behavior::Lingering { seconds: 30 }
        } else {
            Behavior::Real
        }
    }));
    let manager = GitWorkspaceManager::new_checked(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        pm.clone(),
    );
    let error = manager
        .prepare_for_task(
            &repo.task(WorkspaceMode::Worktree),
            &make_agent(),
            &default_config(),
        )
        .await
        .unwrap_err()
        .to_string();
    // The leader exited; the diagnostic says its group did not drain, not that
    // the leader's exit is in doubt.
    assert!(error.contains("process group did not drain"), "{error}");
    assert!(!error.contains("unknown"), "{error}");
    let group = pm.pids().last().copied().unwrap();
    let member =
        || nix::sys::signal::kill(nix::unistd::Pid::from_raw(-(group as i32)), None).is_ok();
    assert!(member());
    // Shutdown requests the kill of the leader only; the leader is gone, so it
    // is not sent, and the occupied group is reported.
    let outstanding = manager.shutdown_custody().await;
    assert_eq!(
        outstanding.first().map(String::as_str),
        Some(format!("tool process group {group} (leader exited, group not empty)").as_str()),
        "{outstanding:?}"
    );
    assert!(
        member(),
        "a group id past its leader's reap is never signalled"
    );
    assert_eq!(pm.pid_signals(), []);
    // The test ends its own fixture group.
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(-(group as i32)),
        nix::sys::signal::Signal::SIGKILL,
    )
    .unwrap();
    // A killed member stays a zombie until init reaps it, and a zombie still
    // names the group, so allow that reaping to happen.
    let mut remaining = manager.shutdown_custody().await;
    for _ in 0..50 {
        if remaining.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        remaining = manager.shutdown_custody().await;
    }
    assert_eq!(remaining, Vec::<String>::new());
}

/// Whether the process-wide registry holds custody for this directory.
fn custody_registered(root: &Path) -> bool {
    let meta = std::fs::metadata(root).unwrap();
    LOCKS.get().is_some_and(|locks| {
        locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&(meta.dev(), meta.ino()))
    })
}

#[tokio::test]
async fn legacy_constructor_does_no_checked_initialization() {
    // A real repository: the checked open would succeed here, so a legacy
    // constructor that still opened it would bind identity and join custody.
    let repo = Repo::new().await;
    let sentinel = repo.canary();
    let pm = Arc::new(orch_core::test_support::FakeProcessManager::new());
    let manager =
        GitWorkspaceManager::new(repo.root.clone(), repo.root.join(".orchestry"), pm.clone());
    assert!(!custody_registered(&repo.root));
    let refusal = manager
        .project()
        .err()
        .expect("no checked project")
        .to_string();
    assert!(refusal.contains(CHECKED_UNBOUND), "{refusal}");

    // Every checked entry point refuses with that text and does nothing.
    let task = repo.task(WorkspaceMode::Worktree);
    let errors = [
        manager
            .prepare_for_task(&task, &make_agent(), &default_config())
            .await
            .map(|_| ()),
        manager
            .changed_files_for_task("tsk_case", "orchestry/tsk_case/old-title")
            .await
            .map(|_| ()),
        manager
            .merge_back_for_task("tsk_case", "orchestry/tsk_case/old-title")
            .await
            .map(|_| ()),
        manager
            .cleanup_for_task("tsk_case", Some("orchestry/tsk_case/old-title"))
            .await,
    ];
    for result in errors {
        let message = result.unwrap_err().to_string();
        assert!(message.contains(CHECKED_UNBOUND), "{message}");
    }
    assert!(pm.calls.is_empty());
    assert!(!repo.root.join(".orchestry").exists());
    assert_eq!(repo.canary(), sentinel);

    // Nothing is owed and nothing can be shut down, and it stays unregistered.
    assert!(manager.outstanding_duties().is_empty());
    assert!(manager.shutdown_custody().await.is_empty());
    assert!(!custody_registered(&repo.root));

    // The legacy port is unaffected: shared mode is the project root.
    let shared = Task {
        workspace_mode: Some(WorkspaceMode::Shared),
        ..make_task()
    };
    assert!(matches!(
        manager
            .prepare_for_task(&shared, &make_agent(), &default_config())
            .await
            .unwrap(),
        LocalWorkspace::SharedRoot { .. }
    ));
}

#[tokio::test]
async fn explicit_checked_construction_binds_identity_and_shared_custody() {
    let repo = Repo::new().await;
    assert!(!custody_registered(&repo.root));
    let checked = repo.manager();
    assert!(custody_registered(&repo.root));

    // Identity bound at construction: the held handles are this directory's.
    let project = checked.project().unwrap();
    let root = std::fs::metadata(&repo.root).unwrap();
    let held = nix::sys::stat::fstat(&project.root).unwrap();
    assert_eq!((held.st_dev, held.st_ino), (root.dev(), root.ino()));
    let git = std::fs::metadata(repo.root.join(".git")).unwrap();
    let held = nix::sys::stat::fstat(&project.common).unwrap();
    assert_eq!((held.st_dev, held.st_ino), (git.dev(), git.ino()));

    // A legacy manager for the same root neither joins nor closes that custody.
    let legacy = GitWorkspaceManager::new(
        repo.root.clone(),
        repo.root.join(".orchestry"),
        Arc::new(SystemProcessManager::new()),
    );
    assert!(legacy.shutdown_custody().await.is_empty());
    assert!(!project.custody.is_closed());
    let second = repo.manager();
    assert!(Arc::ptr_eq(
        &project.custody,
        &second.project().unwrap().custody
    ));

    // A failed open stays failed and registers nothing.
    let absent = repo.temp.path().join("no such project");
    let failed = GitWorkspaceManager::new_checked(
        absent.clone(),
        absent.join(".orchestry"),
        Arc::new(SystemProcessManager::new()),
    );
    assert!(failed.project().is_err());
    assert!(failed.shutdown_custody().await.is_empty());
}
