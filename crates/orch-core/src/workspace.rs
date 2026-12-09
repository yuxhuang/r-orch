//! Workspace manager port.

use std::fs::File;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use orch_domain::{Agent, OrchestratorConfig, Task};
use serde::{Deserialize, Serialize};

use crate::error::Result;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrepareResult {
    pub path: String,
    /// Set only in `worktree` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

/// The outcome of a merge: success, or a conflict carrying the raw output.
///
/// A non-conflict failure (missing branch, hook failure) also lands in
/// `Conflict`; the two are not distinguished in the result type, only in
/// whether `git merge --abort` runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeResult {
    Success,
    Conflict { conflict_info: String },
}

impl MergeResult {
    pub fn success(&self) -> bool {
        matches!(self, MergeResult::Success)
    }

    pub fn conflict_info(&self) -> Option<&str> {
        match self {
            MergeResult::Success => None,
            MergeResult::Conflict { conflict_info } => Some(conflict_info),
        }
    }
}

#[async_trait]
pub trait WorkspaceManager: Send + Sync {
    /// Resolve the mode (task override → agent config → project default),
    /// then create the worktree / isolated copy / reuse the shared root.
    async fn prepare(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> Result<PrepareResult>;

    /// `git merge --no-ff <branch> -m "Merge <branch>"`, aborting on conflict.
    async fn merge_back(&self, branch: &str) -> Result<MergeResult>;

    async fn cleanup(&self, task_id: &str, branch: Option<&str>) -> Result<()>;

    /// Path-containment check. Sync and fallible: returns `Ok(())` when the path
    /// is contained, an error otherwise.
    fn validate(&self, workspace_path: &Path, project_root: &Path) -> Result<()>;

    /// Files changed on a worktree branch relative to its merge-base.
    async fn get_changed_files(&self, branch: &str) -> Result<Vec<String>>;
}

/// A local preparation for the inactive task-aware lifecycle.
/// Only the display path and branch may be persisted; prepare again after restart.
///
/// ```compile_fail
/// fn persist(workspace: orch_core::workspace::LocalWorkspace) {
///     serde_json::to_string(&workspace).unwrap();
/// }
/// ```
#[derive(Debug)]
pub enum LocalWorkspace {
    TaskDirectory {
        display_path: String,
        branch: Option<String>,
        directory: WorkspaceDirectory,
    },
    SharedRoot {
        project_root: PathBuf,
    },
}

/// An owned, process-local directory descriptor with infrastructure-owned checks.
///
/// The constructor's check must compare the held directory to the exact listed,
/// no-follow entry under its held parent, including device/inode identity. Capture
/// that parent and exact name in the check; never reconstruct authority from a
/// display path. The descriptor must be close-on-exec. Dropping this value closes
/// it, including on cancellation or spawn failure. It is neither cloned nor
/// serialized, and must not be cached across preparations or restarts.
///
/// ```compile_fail
/// fn persist(directory: orch_core::workspace::WorkspaceDirectory) {
///     serde_json::to_string(&directory).unwrap();
/// }
/// ```
/// ```compile_fail
/// fn duplicate(directory: orch_core::workspace::WorkspaceDirectory) {
///     directory.clone();
/// }
pub struct WorkspaceDirectory {
    file: File,
    check: Box<DirectoryCheck>,
}

type DirectoryCheck = dyn Fn(&File) -> Result<()> + Send + Sync;

impl std::fmt::Debug for WorkspaceDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkspaceDirectory").finish_non_exhaustive()
    }
}

impl WorkspaceDirectory {
    /// Infrastructure supplies a verified directory and its repeatable identity check.
    pub fn new(file: File, check: impl Fn(&File) -> Result<()> + Send + Sync + 'static) -> Self {
        Self {
            file,
            check: Box::new(check),
        }
    }

    /// Repeat the exact-name and identity check at the process handoff.
    pub fn recheck(&self) -> Result<()> {
        (self.check)(&self.file)
    }

    /// Recheck, then borrow the held descriptor for descriptor-backed child cwd.
    /// The spawner must keep this owner alive through spawn, enter via this file
    /// rather than a fresh pathname lookup, and prevent descriptor inheritance.
    pub fn checked_file(&self) -> Result<&File> {
        self.recheck()?;
        Ok(&self.file)
    }
}

/// Ownership-checked companion to the unchanged v1 [`WorkspaceManager`].
///
/// Every method is required: no unchecked v1 forwarding is inherited. Completion
/// callers supply the task ID from independently bound task/run context, never
/// from the recorded branch or a cached preparation. Implementations refuse an
/// invalid relationship with a workspace error before diff, merge or deletion.
///
/// ```compile_fail
/// async fn merge(port: &dyn orch_core::workspace::TaskWorkspaceManager) {
///     port.merge_back_for_task("orchestry/tsk_test1/title").await.unwrap();
/// }
/// ```
/// ```compile_fail
/// async fn files(port: &dyn orch_core::workspace::TaskWorkspaceManager) {
///     port.changed_files_for_task("orchestry/tsk_test1/title").await.unwrap();
/// }
/// ```
#[async_trait]
pub trait TaskWorkspaceManager: Send + Sync {
    /// Prepare from trusted entities. Reuse returns the checkout's actual branch,
    /// even after a title change. Shared mode returns the trusted project root.
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> Result<LocalWorkspace>;

    async fn changed_files_for_task(
        &self,
        task_id: &str,
        recorded_branch: &str,
    ) -> Result<Vec<String>>;

    async fn merge_back_for_task(
        &self,
        task_id: &str,
        recorded_branch: &str,
    ) -> Result<MergeResult>;

    /// Check directory ownership even without a recorded branch. Delete a branch
    /// only when supplied and independently checked against the task ID.
    async fn cleanup_for_task(&self, task_id: &str, recorded_branch: Option<&str>) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepare_result_omits_an_absent_branch() {
        let result = PrepareResult {
            path: "/tmp/ws".into(),
            branch: None,
        };
        assert_eq!(
            serde_json::to_string(&result).unwrap(),
            r#"{"path":"/tmp/ws"}"#
        );
    }

    #[test]
    fn directory_rechecks_before_lending_the_owned_file() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let allowed = Arc::new(AtomicBool::new(true));
        let check = allowed.clone();
        let root = tempfile::tempdir().unwrap();
        let directory =
            WorkspaceDirectory::new(std::fs::File::open(root.path()).unwrap(), move |_| {
                if check.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err(crate::Error::other("entry replaced"))
                }
            });
        assert!(
            directory
                .checked_file()
                .unwrap()
                .metadata()
                .unwrap()
                .is_dir()
        );
        allowed.store(false, Ordering::SeqCst);
        assert!(directory.recheck().is_err());
        assert!(directory.checked_file().is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn dropping_directory_closes_its_descriptor_and_check_state() {
        use std::sync::Arc;
        let root = tempfile::tempdir().unwrap();
        let file = std::fs::File::open(root.path()).unwrap();
        // A second independent open cannot acquire this task-local lock until
        // the owned descriptor closes. No process-table observation is needed.
        file.lock().unwrap();
        let probe = std::fs::File::open(root.path()).unwrap();
        assert!(matches!(
            probe.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        let state = Arc::new(());
        let weak = Arc::downgrade(&state);
        let directory = WorkspaceDirectory::new(file, move |_| {
            let _ = &state;
            Ok(())
        });
        drop(directory);
        probe.try_lock().unwrap();
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn prepare_result_reads_legacy_and_preserves_branch_bytes() {
        let result: PrepareResult = serde_json::from_str(r#"{"path":"ws"}"#).unwrap();
        assert_eq!(result.branch, None);
        let bytes = r#"{"path":"ws","branch":"orchestry/tsk_test1/title"}"#;
        assert_eq!(
            serde_json::to_string(&serde_json::from_str::<PrepareResult>(bytes).unwrap()).unwrap(),
            bytes
        );
    }

    #[test]
    fn merge_result_accessors() {
        assert!(MergeResult::Success.success());
        assert_eq!(MergeResult::Success.conflict_info(), None);

        let conflict = MergeResult::Conflict {
            conflict_info: "CONFLICT (content)".into(),
        };
        assert!(!conflict.success());
        assert_eq!(conflict.conflict_info(), Some("CONFLICT (content)"));
    }
}
