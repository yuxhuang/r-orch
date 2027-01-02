//! Exact local-ref ownership checks for the inactive task-aware lifecycle.

use orch_core::{Error, Result};
use orch_domain::DomainError;

pub(super) fn refusal(message: &str) -> Error {
    DomainError::Workspace {
        message: message.to_owned(),
        hint: None,
    }
    .into()
}

pub(super) fn check_branch(task_id: &str, branch: &str) -> Result<()> {
    let valid_id = !task_id.is_empty()
        && task_id != "."
        && task_id != ".."
        && task_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    let slug = branch
        .strip_prefix("orchestry/")
        .and_then(|rest| rest.strip_prefix(task_id))
        .and_then(|rest| rest.strip_prefix('/'));
    let valid_slug = slug.is_some_and(|slug| {
        slug == task_id
            || (!slug.is_empty()
                && slug.len() <= 40
                && slug
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'))
    });
    if !valid_id || !valid_slug {
        return Err(refusal(
            "workspace branch does not belong to the independently supplied task",
        ));
    }
    Ok(())
}

/// Consume git's own exact local-ref listing, including packed refs. A symbolic
/// ref is not authority over its target, even when it has an accepted spelling.
pub(super) fn find_ref(task_id: &str, branch: &str, listing: &str) -> Result<String> {
    check_branch(task_id, branch)?;
    let target = format!("refs/heads/{branch}");
    let mut found = None;
    for line in listing.lines() {
        let fields: Vec<_> = line.split('\0').collect();
        let [name, oid, kind, symref] = fields.as_slice() else {
            return Err(refusal("workspace ref listing is malformed"));
        };
        if !name.starts_with("refs/heads/") {
            return Err(refusal("workspace ref listing is not local"));
        }
        if (name.eq_ignore_ascii_case(&target) && *name != target)
            || name
                .strip_prefix("refs/heads/orchestry/")
                .and_then(|rest| rest.split('/').next())
                .is_some_and(|owner| owner != task_id && owner.eq_ignore_ascii_case(task_id))
        {
            return Err(refusal("workspace ref has another spelling or owner"));
        }
        if *name != target {
            continue;
        }
        let valid_oid = matches!(oid.len(), 40 | 64)
            && oid
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if found.is_some() || !symref.is_empty() || *kind != "commit" || !valid_oid {
            return Err(refusal(
                "workspace ref is ambiguous or is not a direct commit",
            ));
        }
        found = Some((*oid).to_owned());
    }
    found.ok_or_else(|| refusal("workspace ref is not listed under its exact name"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OID: &str = "1111111111111111111111111111111111111111";
    fn row(name: &str) -> String {
        format!("refs/heads/{name}\0{OID}\0commit\0\n")
    }

    #[test]
    fn recorded_branch_requires_an_independent_safe_owner() {
        for (id, branch) in [
            ("tsk_A", "orchestry/tsk_A/title"),
            ("tsk_A", "orchestry/tsk_A/tsk_A"),
            ("legacy.id", "orchestry/legacy.id/legacy.id"),
            ("-id", "orchestry/-id/title"),
            ("tsk_A", "orchestry/tsk_A/a--"),
        ] {
            assert!(check_branch(id, branch).is_ok(), "{id} {branch}");
        }
        for (id, branch) in [
            ("tsk_A", "main"),
            ("tsk_A", "orchestry/tsk_B/title"),
            ("tsk_A", "orchestry/tsk_Ab/title"),
            ("tsk_A", "orchestry/tsk_A/"),
            ("tsk_A", "orchestry/tsk_A/UPPER"),
            ("tsk_A", "orchestry/tsk_A/title/extra"),
            ("tsk_A", "orchestry/tsk_A/title.lock"),
            ("tsk_A", "orchestry/tsk_A/title\0"),
            ("", "orchestry//title"),
            (".", "orchestry/./title"),
            ("..", "orchestry/../title"),
            ("a/b", "orchestry/a/b/title"),
            ("a\0b", "orchestry/a\0b/title"),
        ] {
            assert!(check_branch(id, branch).is_err(), "{id:?} {branch:?}");
        }
        assert!(check_branch("tsk_A", &format!("orchestry/tsk_A/{}", "a".repeat(40))).is_ok());
        assert!(check_branch("tsk_A", &format!("orchestry/tsk_A/{}", "a".repeat(41))).is_err());
    }

    #[test]
    fn listing_requires_exact_spelling_and_rejects_alias_owners() {
        let branch = "orchestry/tsk_case/title";
        assert_eq!(find_ref("tsk_case", branch, &row(branch)).unwrap(), OID);
        for listing in [
            String::new(),
            row("orchestry/tsk_Case/title"),
            row("orchestry/tsk_case/title."),
            format!("{}{}", row(branch), row("orchestry/tsk_Case/other")),
            format!("{}{}", row(branch), row("orchestry/tsk_case/TITLE")),
            format!("{}{}", row(branch), row(branch)),
        ] {
            assert!(
                find_ref("tsk_case", branch, &listing).is_err(),
                "{listing:?}"
            );
        }
        // A changed title from the same owner does not give a second task authority.
        let listing = format!(
            "{}{}{}",
            row("main"),
            row(branch),
            row("orchestry/tsk_case/old-title")
        );
        assert_eq!(find_ref("tsk_case", branch, &listing).unwrap(), OID);
    }

    #[test]
    fn malformed_symbolic_and_noncommit_listings_fail_closed() {
        let branch = "orchestry/tsk_A/title";
        for listing in [
            format!("refs/heads/{branch}\0{OID}\0commit\0refs/heads/main\n"),
            format!("refs/heads/{branch}\0{OID}\0blob\0\n"),
            format!("refs/heads/{branch}\0HEAD\0commit\0\n"),
            format!("refs/heads/{branch}\0{OID}\0commit\0\0extra\n"),
            format!("refs/tags/{branch}\0{OID}\0commit\0\n"),
            format!("{}broken\n", row(branch)),
        ] {
            assert!(find_ref("tsk_A", branch, &listing).is_err(), "{listing:?}");
        }
        let oid256 = "a".repeat(64);
        assert_eq!(
            find_ref(
                "tsk_A",
                branch,
                &format!("refs/heads/{branch}\0{oid256}\0commit\0\n")
            )
            .unwrap(),
            oid256
        );
    }

    use crate::workspace::{
        GitWorkspaceManager,
        test_support::{Behavior, TestProcessManager},
    };
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    fn git(root: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(root)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root)
            .env("TMPDIR", root)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim_end().to_owned()
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Canary {
        bytes: Vec<u8>,
        device: u64,
        inode: u64,
        mode: u32,
        uid: u32,
        gid: u32,
        links: u64,
        len: u64,
        mtime: (i64, i64),
        ctime: (i64, i64),
    }

    struct Repo {
        temp: tempfile::TempDir,
        root: std::path::PathBuf,
        branch: &'static str,
        oid: String,
    }

    impl Repo {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("project");
            std::fs::create_dir(&root).unwrap();
            std::fs::write(temp.path().join("outside-canary"), b"untouched\n").unwrap();
            git(&root, &["init", "-q", "-b", "main"]);
            git(&root, &["config", "user.name", "fixture"]);
            git(&root, &["config", "user.email", "fixture@example.invalid"]);
            std::fs::write(root.join("base.txt"), "base\n").unwrap();
            git(&root, &["add", "base.txt"]);
            git(&root, &["commit", "-qm", "base"]);
            let branch = "orchestry/tsk_case/old-title";
            git(&root, &["checkout", "-qb", branch]);
            std::fs::write(root.join("owned.txt"), "owned\n").unwrap();
            git(&root, &["add", "owned.txt"]);
            git(&root, &["commit", "-qm", "owned"]);
            let oid = git(&root, &["rev-parse", "HEAD"]);
            git(&root, &["checkout", "-q", "main"]);
            let workspace = root.join(".orchestry/workspaces/tsk_case");
            std::fs::create_dir_all(&workspace).unwrap();
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o700)).unwrap();
            git(
                &root,
                &["worktree", "add", workspace.to_str().unwrap(), branch],
            );
            Self {
                temp,
                root,
                branch,
                oid,
            }
        }
        fn manager(&self, pm: Arc<TestProcessManager>) -> GitWorkspaceManager {
            GitWorkspaceManager::new_checked(self.root.clone(), self.root.join(".orchestry"), pm)
        }
        fn canary(&self) -> Canary {
            let path = self.temp.path().join("outside-canary");
            let bytes = std::fs::read(&path).unwrap();
            let m = std::fs::metadata(path).unwrap();
            Canary {
                bytes,
                device: m.dev(),
                inode: m.ino(),
                mode: m.mode(),
                uid: m.uid(),
                gid: m.gid(),
                links: m.nlink(),
                len: m.len(),
                mtime: (m.mtime(), m.mtime_nsec()),
                ctime: (m.ctime(), m.ctime_nsec()),
            }
        }
    }

    #[tokio::test]
    async fn independent_owner_refusal_precedes_any_git_process() {
        let pm = Arc::new(TestProcessManager::with(|_, _| {
            Behavior::SpawnError("unexpected subprocess")
        }));
        let m = GitWorkspaceManager::new_checked("unused".into(), "unused".into(), pm.clone());
        for (id, branch) in [
            ("tsk_A", "orchestry/tsk_B/title"),
            ("..", "orchestry/../title"),
            ("tsk_A", "main"),
        ] {
            let a = m.changed_files_for_task(id, branch).await.unwrap_err();
            let b = m.merge_back_for_task(id, branch).await.unwrap_err();
            assert!(matches!(
                a,
                orch_core::Error::Domain(orch_domain::DomainError::Workspace { .. })
            ));
            assert!(matches!(
                b,
                orch_core::Error::Domain(orch_domain::DomainError::Workspace { .. })
            ));
        }
        assert!(pm.calls().is_empty());
    }

    #[tokio::test]
    async fn loose_and_packed_refs_read_and_merge_the_owned_commit_after_restart() {
        for packed in [false, true] {
            let r = Repo::new();
            let canary = r.canary();
            if packed {
                git(&r.root, &["pack-refs", "--all", "--prune"]);
            }
            // No prepare/cache state; the recorded branch predates the current task title.
            let m = r.manager(Arc::new(TestProcessManager::real()));
            assert_eq!(
                m.changed_files_for_task("tsk_case", r.branch)
                    .await
                    .unwrap(),
                vec!["owned.txt"]
            );
            assert!(
                m.merge_back_for_task("tsk_case", r.branch)
                    .await
                    .unwrap()
                    .success()
            );
            assert_eq!(
                std::fs::read_to_string(r.root.join("owned.txt")).unwrap(),
                "owned\n"
            );
            assert_eq!(
                git(&r.root, &["log", "-1", "--format=%s"]),
                "Merge orchestry/tsk_case/old-title"
            );
            assert_eq!(r.canary(), canary);
        }
    }

    #[tokio::test]
    async fn foreign_case_loose_and_packed_refs_are_left_unmerged() {
        for packed in [false, true] {
            let r = Repo::new();
            let foreign = "orchestry/tsk_Case/old-title";
            git(&r.root, &["branch", "-m", r.branch, foreign]);
            if packed {
                git(&r.root, &["pack-refs", "--all", "--prune"]);
            }
            let head = git(&r.root, &["rev-parse", "HEAD"]);
            let canary = r.canary();
            let pm = Arc::new(TestProcessManager::real());
            let m = r.manager(pm.clone());
            assert!(
                m.changed_files_for_task("tsk_case", r.branch)
                    .await
                    .is_err()
            );
            assert!(m.merge_back_for_task("tsk_case", r.branch).await.is_err());
            assert_eq!(git(&r.root, &["rev-parse", "HEAD"]), head);
            assert_eq!(
                git(&r.root, &["rev-parse", &format!("refs/heads/{foreign}")]),
                r.oid
            );
            assert!(!r.root.join("owned.txt").exists());
            assert!(
                pm.calls()
                    .iter()
                    .all(|call| matches!(call.args[0].as_str(), "for-each-ref" | "config"))
            );
            assert_eq!(r.canary(), canary);
        }
    }

    #[tokio::test]
    async fn symbolic_local_refs_are_refused_before_action() {
        {
            let r = Repo::new();
            let name = format!("refs/heads/{}", r.branch);
            git(&r.root, &["update-ref", "-d", &name]);
            git(&r.root, &["symbolic-ref", &name, "refs/heads/main"]);
            let canary = r.canary();
            let pm = Arc::new(TestProcessManager::real());
            let m = r.manager(pm.clone());
            assert!(
                m.changed_files_for_task("tsk_case", r.branch)
                    .await
                    .is_err()
            );
            assert!(m.merge_back_for_task("tsk_case", r.branch).await.is_err());
            assert!(
                pm.calls()
                    .iter()
                    .all(|call| matches!(call.args[0].as_str(), "for-each-ref" | "config"))
            );
            assert_eq!(r.canary(), canary);
        }
    }

    #[tokio::test]
    async fn a_ref_change_during_merge_base_refuses_before_diff() {
        let r = Repo::new();
        let root = r.root.clone();
        let branch = r.branch;
        let once = AtomicBool::new(false);
        let pm = Arc::new(TestProcessManager::with(move |_, args| {
            if args[0] == "merge-base" && !once.swap(true, Ordering::SeqCst) {
                git(
                    &root,
                    &["update-ref", &format!("refs/heads/{branch}"), "HEAD"],
                );
            }
            Behavior::Real
        }));
        let canary = r.canary();
        let m = r.manager(pm.clone());
        assert!(
            m.changed_files_for_task("tsk_case", r.branch)
                .await
                .is_err()
        );
        assert!(pm.calls().iter().all(|call| call.args[0] != "diff"));
        assert!(!r.root.join("owned.txt").exists());
        assert_eq!(r.canary(), canary);
    }

    #[tokio::test]
    async fn merge_uses_the_checked_oid_when_the_name_moves_after_listing() {
        let r = Repo::new();
        git(&r.root, &["checkout", "-qb", "unrelated"]);
        std::fs::write(r.root.join("unrelated.txt"), "foreign\n").unwrap();
        git(&r.root, &["add", "unrelated.txt"]);
        git(&r.root, &["commit", "-qm", "unrelated"]);
        let unrelated = git(&r.root, &["rev-parse", "HEAD"]);
        let replacement = unrelated.clone();
        git(&r.root, &["checkout", "-q", "main"]);
        let root = r.root.clone();
        let branch = r.branch;
        let once = AtomicBool::new(false);
        let pm = Arc::new(TestProcessManager::with(move |_, args| {
            if args.windows(2).any(|pair| pair == ["merge", "--no-ff"])
                && !once.swap(true, Ordering::SeqCst)
            {
                git(
                    &root,
                    &["update-ref", &format!("refs/heads/{branch}"), &replacement],
                );
            }
            Behavior::Real
        }));
        let canary = r.canary();
        assert!(
            r.manager(pm)
                .merge_back_for_task("tsk_case", r.branch)
                .await
                .unwrap()
                .success()
        );
        assert!(r.root.join("owned.txt").exists());
        assert!(!r.root.join("unrelated.txt").exists());
        assert_eq!(git(&r.root, &["rev-parse", r.branch]), unrelated);
        assert_eq!(r.canary(), canary);
    }

    #[tokio::test]
    async fn listing_faults_refuse_instead_of_returning_an_empty_diff_or_conflict() {
        for (listing, code) in [
            ("", 1),
            (
                concat!(
                    "refs/heads/orchestry/tsk_case/title",
                    "\0",
                    "1111111111111111111111111111111111111111\0commit\0\n"
                ),
                128,
            ),
            ("", 0),
            (
                concat!(
                    "refs/heads/orchestry/tsk_case/title",
                    "\0",
                    "0000000000000000000000000000000000000001\0blob\0\n"
                ),
                0,
            ),
            (
                concat!(
                    "refs/heads/orchestry/tsk_Case/title",
                    "\0",
                    "0000000000000000000000000000000000000001\0commit\0\n"
                ),
                0,
            ),
            (
                concat!(
                    "refs/heads/orchestry/tsk_case/title.",
                    "\0",
                    "0000000000000000000000000000000000000001\0commit\0\n"
                ),
                0,
            ),
            ("malformed", 0),
        ] {
            let r = Repo::new();
            let pm = Arc::new(TestProcessManager::with(move |_, args| {
                if args[0] == "for-each-ref" {
                    Behavior::Script {
                        stdout: listing,
                        stderr: "fixture",
                        code,
                    }
                } else {
                    Behavior::Real
                }
            }));
            let m = r.manager(pm.clone());
            assert!(
                m.changed_files_for_task("tsk_case", "orchestry/tsk_case/title")
                    .await
                    .is_err()
            );
            assert!(
                m.merge_back_for_task("tsk_case", "orchestry/tsk_case/title")
                    .await
                    .is_err()
            );
            assert!(
                pm.calls()
                    .iter()
                    .all(|call| matches!(call.args[0].as_str(), "for-each-ref" | "config"))
            );
        }
    }

    #[tokio::test]
    async fn ordinary_git_failures_keep_empty_diff_and_refuse_merge() {
        for reports_conflict in [false, true] {
            let r = Repo::new();
            let pm = Arc::new(TestProcessManager::with(move |_, args| {
                if matches!(args[0].as_str(), "for-each-ref" | "config") {
                    Behavior::Real
                } else if args.get(1).is_some_and(|a| a == "--abort") {
                    Behavior::Script {
                        stdout: "",
                        stderr: "",
                        code: 0,
                    }
                } else {
                    Behavior::Script {
                        stdout: "",
                        stderr: if reports_conflict {
                            "CONFLICT (content): fixture"
                        } else {
                            "fixture git failure"
                        },
                        code: 1,
                    }
                }
            }));
            let m = r.manager(pm.clone());
            assert!(
                m.changed_files_for_task("tsk_case", r.branch)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let merge = m
                .merge_back_for_task("tsk_case", r.branch)
                .await
                .expect_err("Git failure without conflict evidence is a workspace error");
            assert!(matches!(
                merge,
                orch_core::Error::Domain(orch_domain::DomainError::Workspace { .. })
            ));
            assert!(
                !pm.calls()
                    .iter()
                    .any(|call| call.args == ["merge", "--abort"])
            );
        }
    }

    #[tokio::test]
    async fn a_ref_change_before_merge_refuses_the_action() {
        let r = Repo::new();
        let root = r.root.clone();
        let branch = r.branch;
        let listings = std::sync::atomic::AtomicUsize::new(0);
        let pm = Arc::new(TestProcessManager::with(move |_, args| {
            if args[0] == "for-each-ref" && listings.fetch_add(1, Ordering::SeqCst) == 1 {
                git(
                    &root,
                    &["update-ref", &format!("refs/heads/{branch}"), "HEAD"],
                );
            }
            Behavior::Real
        }));
        let canary = r.canary();
        let m = r.manager(pm.clone());
        assert!(m.merge_back_for_task("tsk_case", r.branch).await.is_err());
        assert!(pm.calls().iter().all(|call| {
            !call
                .args
                .windows(2)
                .any(|pair| pair == ["merge", "--no-ff"])
        }));
        assert!(!r.root.join("owned.txt").exists());
        assert_eq!(r.canary(), canary);
    }

    #[tokio::test]
    async fn diff_uses_the_checked_oid_when_the_name_moves_after_listing() {
        let r = Repo::new();
        let root = r.root.clone();
        let branch = r.branch;
        let once = AtomicBool::new(false);
        let pm = Arc::new(TestProcessManager::with(move |_, args| {
            if args[0] == "diff" && !once.swap(true, Ordering::SeqCst) {
                git(
                    &root,
                    &["update-ref", &format!("refs/heads/{branch}"), "HEAD"],
                );
            }
            Behavior::Real
        }));
        let canary = r.canary();
        assert_eq!(
            r.manager(pm)
                .changed_files_for_task("tsk_case", r.branch)
                .await
                .unwrap(),
            vec!["owned.txt"]
        );
        assert_eq!(r.canary(), canary);
    }

    #[tokio::test]
    async fn a_tag_with_the_same_short_name_cannot_redirect_the_merge() {
        let r = Repo::new();
        git(&r.root, &["tag", r.branch, "HEAD"]);
        let canary = r.canary();
        assert!(
            r.manager(Arc::new(TestProcessManager::real()))
                .merge_back_for_task("tsk_case", r.branch)
                .await
                .unwrap()
                .success()
        );
        assert_eq!(
            std::fs::read_to_string(r.root.join("owned.txt")).unwrap(),
            "owned\n"
        );
        assert_eq!(r.canary(), canary);
    }
}
