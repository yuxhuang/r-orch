//! A workspace manager that touches no git repository.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use orch_domain::{Agent, OrchestratorConfig, Task};

use crate::error::Result;
use crate::test_support::faults::Faults;
use crate::test_support::recorder::Recorder;
use crate::workspace::{MergeResult, PrepareResult, WorkspaceManager};

/// The path the fake workspace manager returns from `prepare`.
pub const FAKE_WORKSPACE: &str = "/tmp/ws";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeWorkspaceManagerCall {
    Prepare {
        task_id: String,
        agent_id: String,
    },
    MergeBack(String),
    Cleanup {
        task_id: String,
        branch: Option<String>,
    },
    Validate {
        workspace_path: PathBuf,
        project_root: PathBuf,
    },
    GetChangedFiles(String),
}

#[derive(Debug, Clone)]
pub struct FakeWorkspaceManager {
    prepare_result: Arc<Mutex<PrepareResult>>,
    merge_result: Arc<Mutex<MergeResult>>,
    changed_files: Arc<Mutex<Vec<String>>>,
    pub calls: Recorder<FakeWorkspaceManagerCall>,
    pub faults: Faults,
}

impl Default for FakeWorkspaceManager {
    fn default() -> Self {
        FakeWorkspaceManager::new()
    }
}

impl FakeWorkspaceManager {
    /// `prepare → { path: "/tmp/ws" }`, `merge_back → success`,
    /// `get_changed_files → []`.
    pub fn new() -> Self {
        FakeWorkspaceManager {
            prepare_result: Arc::new(Mutex::new(PrepareResult {
                path: FAKE_WORKSPACE.to_owned(),
                branch: None,
            })),
            merge_result: Arc::new(Mutex::new(MergeResult::Success)),
            changed_files: Arc::new(Mutex::new(Vec::new())),
            calls: Recorder::new(),
            faults: Faults::new(),
        }
    }

    /// Make `prepare` report a worktree, so the merge-back path is exercised.
    pub fn set_prepare_result(&self, result: PrepareResult) {
        *self
            .prepare_result
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = result;
    }

    pub fn set_merge_result(&self, result: MergeResult) {
        *self.merge_result.lock().unwrap_or_else(|e| e.into_inner()) = result;
    }

    pub fn set_changed_files(&self, files: impl IntoIterator<Item = String>) {
        *self.changed_files.lock().unwrap_or_else(|e| e.into_inner()) = files.into_iter().collect();
    }

    /// Branches passed to `merge_back`, in order.
    pub fn merged(&self) -> Vec<String> {
        self.calls
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                FakeWorkspaceManagerCall::MergeBack(branch) => Some(branch),
                _ => None,
            })
            .collect()
    }

    /// `(task_id, branch)` passed to `cleanup`, in order.
    pub fn cleaned(&self) -> Vec<(String, Option<String>)> {
        self.calls
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                FakeWorkspaceManagerCall::Cleanup { task_id, branch } => Some((task_id, branch)),
                _ => None,
            })
            .collect()
    }
}

#[async_trait]
impl WorkspaceManager for FakeWorkspaceManager {
    async fn prepare(
        &self,
        task: &Task,
        agent: &Agent,
        _config: &OrchestratorConfig,
    ) -> Result<PrepareResult> {
        self.calls.record(FakeWorkspaceManagerCall::Prepare {
            task_id: task.id.clone(),
            agent_id: agent.id.clone(),
        });
        self.faults.check()?;
        Ok(self
            .prepare_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone())
    }

    async fn merge_back(&self, branch: &str) -> Result<MergeResult> {
        self.calls
            .record(FakeWorkspaceManagerCall::MergeBack(branch.to_owned()));
        self.faults.check()?;
        Ok(self
            .merge_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone())
    }

    async fn cleanup(&self, task_id: &str, branch: Option<&str>) -> Result<()> {
        self.calls.record(FakeWorkspaceManagerCall::Cleanup {
            task_id: task_id.to_owned(),
            branch: branch.map(str::to_owned),
        });
        self.faults.check()?;
        Ok(())
    }

    fn validate(&self, workspace_path: &Path, project_root: &Path) -> Result<()> {
        self.calls.record(FakeWorkspaceManagerCall::Validate {
            workspace_path: workspace_path.to_path_buf(),
            project_root: project_root.to_path_buf(),
        });
        self.faults.check()
    }

    async fn get_changed_files(&self, branch: &str) -> Result<Vec<String>> {
        self.calls
            .record(FakeWorkspaceManagerCall::GetChangedFiles(branch.to_owned()));
        self.faults.check()?;
        Ok(self
            .changed_files
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::factories::{make_agent, make_task};
    use orch_domain::default_config;

    #[tokio::test]
    async fn a_new_fake_workspace_manager_has_its_documented_defaults() {
        let ws = FakeWorkspaceManager::new();
        let result = ws
            .prepare(&make_task(), &make_agent(), &default_config())
            .await
            .unwrap();
        assert_eq!(result.path, "/tmp/ws");
        assert_eq!(result.branch, None);
        assert!(ws.merge_back("orch/tsk_test1").await.unwrap().success());
        assert!(
            ws.get_changed_files("orch/tsk_test1")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(ws.validate(Path::new("/tmp/ws"), Path::new("/tmp")).is_ok());
    }

    #[tokio::test]
    async fn a_worktree_prepare_result_is_configurable() {
        let ws = FakeWorkspaceManager::new();
        ws.set_prepare_result(PrepareResult {
            path: "/tmp/project/.orchestry/workspaces/tsk_test1".into(),
            branch: Some("orch/tsk_test1".into()),
        });
        let result = ws
            .prepare(&make_task(), &make_agent(), &default_config())
            .await
            .unwrap();
        assert_eq!(result.branch.as_deref(), Some("orch/tsk_test1"));
    }

    #[tokio::test]
    async fn a_merge_conflict_is_configurable() {
        let ws = FakeWorkspaceManager::new();
        ws.set_merge_result(MergeResult::Conflict {
            conflict_info: "CONFLICT (content)".into(),
        });
        let result = ws.merge_back("orch/tsk_test1").await.unwrap();
        assert_eq!(result.conflict_info(), Some("CONFLICT (content)"));
        assert_eq!(ws.merged(), vec!["orch/tsk_test1".to_owned()]);
    }

    #[tokio::test]
    async fn records_prepare_cleanup_and_changed_files() {
        let ws = FakeWorkspaceManager::new();
        ws.set_changed_files(["src/a.rs".to_owned()]);
        ws.prepare(&make_task(), &make_agent(), &default_config())
            .await
            .unwrap();
        ws.cleanup("tsk_test1", Some("orch/tsk_test1"))
            .await
            .unwrap();
        ws.cleanup("tsk_2", None).await.unwrap();

        assert_eq!(
            ws.get_changed_files("orch/tsk_test1").await.unwrap(),
            vec!["src/a.rs"]
        );
        assert_eq!(
            ws.cleaned(),
            vec![
                ("tsk_test1".to_owned(), Some("orch/tsk_test1".to_owned())),
                ("tsk_2".to_owned(), None),
            ]
        );
        assert!(ws.calls.contains(&FakeWorkspaceManagerCall::Prepare {
            task_id: "tsk_test1".into(),
            agent_id: "agt_test1".into(),
        }));
    }

    #[tokio::test]
    async fn faults_fail_prepare_and_validate() {
        let ws = FakeWorkspaceManager::new();
        ws.faults.fail_always("worktree add failed");
        assert_eq!(
            ws.prepare(&make_task(), &make_agent(), &default_config())
                .await
                .unwrap_err()
                .to_string(),
            "worktree add failed"
        );
        assert!(
            ws.validate(Path::new("/elsewhere"), Path::new("/tmp"))
                .is_err()
        );
    }

    #[tokio::test]
    async fn works_as_a_trait_object() {
        let ws: Arc<dyn WorkspaceManager> = Arc::new(FakeWorkspaceManager::new());
        assert!(ws.merge_back("b").await.unwrap().success());
    }
}

/// Calls accepted by the task-aware fake after ownership validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeTaskWorkspaceManagerCall {
    Prepare {
        task_id: String,
        agent_id: String,
    },
    ChangedFiles {
        task_id: String,
        recorded_branch: String,
    },
    MergeBack {
        task_id: String,
        recorded_branch: String,
    },
    Cleanup {
        task_id: String,
        recorded_branch: Option<String>,
    },
}

/// Task-aware test double. This checks branch ownership in memory, not filesystem
/// or git identity. A configured preparation is consumed once, because directory
/// handles cannot be cloned; subsequent prepares return the fake shared root.
#[derive(Debug, Clone)]
pub struct FakeTaskWorkspaceManager {
    workspace: Arc<Mutex<Option<crate::workspace::LocalWorkspace>>>,
    merge_result: Arc<Mutex<MergeResult>>,
    changed_files: Arc<Mutex<Vec<String>>>,
    pub calls: Recorder<FakeTaskWorkspaceManagerCall>,
    pub faults: Faults,
}

impl Default for FakeTaskWorkspaceManager {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeTaskWorkspaceManager {
    pub fn new() -> Self {
        Self {
            workspace: Arc::new(Mutex::new(None)),
            merge_result: Arc::new(Mutex::new(MergeResult::Success)),
            changed_files: Arc::new(Mutex::new(Vec::new())),
            calls: Recorder::new(),
            faults: Faults::new(),
        }
    }

    pub fn set_workspace(&self, workspace: crate::workspace::LocalWorkspace) {
        *self.workspace.lock().unwrap_or_else(|e| e.into_inner()) = Some(workspace);
    }

    pub fn set_merge_result(&self, result: MergeResult) {
        *self.merge_result.lock().unwrap_or_else(|e| e.into_inner()) = result;
    }

    pub fn set_changed_files(&self, files: impl IntoIterator<Item = String>) {
        *self.changed_files.lock().unwrap_or_else(|e| e.into_inner()) = files.into_iter().collect();
    }
}

// The fake models the signed branch grammar, including the task-ID fallback
// slug. Real implementations must additionally check exact local refs and aliases.
fn check_task_branch(task_id: &str, branch: Option<&str>) -> Result<()> {
    let valid_id = !task_id.is_empty()
        && task_id != "."
        && task_id != ".."
        && task_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-');
    let valid_branch = branch.is_none_or(|branch| {
        branch
            .strip_prefix("orchestry/")
            .and_then(|rest| rest.strip_prefix(task_id))
            .and_then(|rest| rest.strip_prefix('/'))
            .is_some_and(|slug| {
                slug == task_id
                    || (!slug.is_empty()
                        && slug.len() <= 40
                        && slug
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'))
            })
    });
    if valid_id && valid_branch {
        Ok(())
    } else {
        Err(orch_domain::DomainError::Workspace {
            message: "workspace branch does not belong to the independently supplied task".into(),
            hint: None,
        }
        .into())
    }
}

#[async_trait]
impl crate::workspace::TaskWorkspaceManager for FakeTaskWorkspaceManager {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        _config: &OrchestratorConfig,
    ) -> Result<crate::workspace::LocalWorkspace> {
        check_task_branch(&task.id, None)?;
        self.faults.check()?;
        let mut workspace = self.workspace.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(crate::workspace::LocalWorkspace::TaskDirectory { branch, .. }) =
            workspace.as_ref()
        {
            check_task_branch(&task.id, branch.as_deref())?;
        }
        self.calls.record(FakeTaskWorkspaceManagerCall::Prepare {
            task_id: task.id.clone(),
            agent_id: agent.id.clone(),
        });
        Ok(workspace
            .take()
            .unwrap_or_else(|| crate::workspace::LocalWorkspace::SharedRoot {
                project_root: FAKE_WORKSPACE.into(),
            }))
    }

    async fn changed_files_for_task(
        &self,
        task_id: &str,
        recorded_branch: &str,
    ) -> Result<Vec<String>> {
        check_task_branch(task_id, Some(recorded_branch))?;
        self.calls
            .record(FakeTaskWorkspaceManagerCall::ChangedFiles {
                task_id: task_id.into(),
                recorded_branch: recorded_branch.into(),
            });
        self.faults.check()?;
        Ok(self
            .changed_files
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone())
    }

    async fn merge_back_for_task(
        &self,
        task_id: &str,
        recorded_branch: &str,
    ) -> Result<MergeResult> {
        check_task_branch(task_id, Some(recorded_branch))?;
        self.calls.record(FakeTaskWorkspaceManagerCall::MergeBack {
            task_id: task_id.into(),
            recorded_branch: recorded_branch.into(),
        });
        self.faults.check()?;
        Ok(self
            .merge_result
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone())
    }

    async fn cleanup_for_task(&self, task_id: &str, recorded_branch: Option<&str>) -> Result<()> {
        check_task_branch(task_id, recorded_branch)?;
        self.calls.record(FakeTaskWorkspaceManagerCall::Cleanup {
            task_id: task_id.into(),
            recorded_branch: recorded_branch.map(str::to_owned),
        });
        self.faults.check()
    }
}

#[cfg(test)]
mod task_tests {
    use super::*;
    use crate::test_support::factories::{make_agent, make_task};
    use crate::workspace::{LocalWorkspace, TaskWorkspaceManager};
    use orch_domain::default_config;

    #[tokio::test]
    async fn refuses_foreign_or_malformed_branches_before_recording() {
        let ws = FakeTaskWorkspaceManager::new();
        for branch in [
            "orchestry/tsk_other/title",
            "orchestry/tsk_test1/../bad",
            "orchestry/tsk_test1/",
            "orchestry/tsk_test1/UPPER",
            "orchestry/tsk_test1/title/extra",
        ] {
            assert_eq!(
                ws.merge_back_for_task("tsk_test1", branch)
                    .await
                    .unwrap_err()
                    .exit_code(),
                6
            );
            assert!(
                ws.changed_files_for_task("tsk_test1", branch)
                    .await
                    .is_err()
            );
            assert!(
                ws.cleanup_for_task("tsk_test1", Some(branch))
                    .await
                    .is_err()
            );
        }
        assert!(ws.cleanup_for_task("../bad", None).await.is_err());
        assert!(ws.calls.calls().is_empty());
    }

    #[tokio::test]
    async fn dotted_task_ids_keep_the_r106_fallback_branch() {
        let ws = FakeTaskWorkspaceManager::new();
        let task_id = "tsk.legacy";
        assert!(
            ws.merge_back_for_task(task_id, "orchestry/tsk.legacy/tsk.legacy")
                .await
                .unwrap()
                .success()
        );
        assert!(ws.cleanup_for_task(".", None).await.is_err());
        assert!(ws.cleanup_for_task("..", None).await.is_err());
    }

    #[tokio::test]
    async fn checked_operations_record_the_independent_task_id() {
        let ws = FakeTaskWorkspaceManager::new();
        let port: &dyn TaskWorkspaceManager = &ws;
        let branch = "orchestry/tsk_test1/tsk_test1";
        assert!(
            port.merge_back_for_task("tsk_test1", branch)
                .await
                .unwrap()
                .success()
        );
        assert!(
            port.changed_files_for_task("tsk_test1", branch)
                .await
                .unwrap()
                .is_empty()
        );
        port.cleanup_for_task("tsk_test1", Some(branch))
            .await
            .unwrap();
        assert_eq!(
            ws.calls.calls(),
            vec![
                FakeTaskWorkspaceManagerCall::MergeBack {
                    task_id: "tsk_test1".into(),
                    recorded_branch: branch.into()
                },
                FakeTaskWorkspaceManagerCall::ChangedFiles {
                    task_id: "tsk_test1".into(),
                    recorded_branch: branch.into()
                },
                FakeTaskWorkspaceManagerCall::Cleanup {
                    task_id: "tsk_test1".into(),
                    recorded_branch: Some(branch.into())
                },
            ]
        );
    }

    #[tokio::test]
    async fn configured_results_and_prepare_ownership_are_checked() {
        let ws = FakeTaskWorkspaceManager::new();
        let branch = "orchestry/tsk_test1/changed-title";
        ws.set_changed_files(["src/file.rs".into()]);
        ws.set_merge_result(MergeResult::Conflict {
            conflict_info: "conflict".into(),
        });
        assert_eq!(
            ws.changed_files_for_task("tsk_test1", branch)
                .await
                .unwrap(),
            vec!["src/file.rs"]
        );
        assert_eq!(
            ws.merge_back_for_task("tsk_test1", branch)
                .await
                .unwrap()
                .conflict_info(),
            Some("conflict")
        );
        ws.calls.clear();
        let root = tempfile::tempdir().unwrap();
        ws.set_workspace(LocalWorkspace::TaskDirectory {
            display_path: "display".into(),
            branch: Some("orchestry/tsk_other/title".into()),
            directory: crate::workspace::WorkspaceDirectory::new(
                std::fs::File::open(root.path()).unwrap(),
                |_| Ok(()),
            ),
        });
        assert!(
            ws.prepare_for_task(&make_task(), &make_agent(), &default_config())
                .await
                .is_err()
        );
        assert!(ws.calls.calls().is_empty());
    }

    #[tokio::test]
    async fn prepare_moves_the_directory_handle_and_faults_are_fallible() {
        let ws = FakeTaskWorkspaceManager::new();
        let root = tempfile::tempdir().unwrap();
        ws.set_workspace(LocalWorkspace::TaskDirectory {
            display_path: "display only".into(),
            branch: None,
            directory: crate::workspace::WorkspaceDirectory::new(
                std::fs::File::open(root.path()).unwrap(),
                |_| Ok(()),
            ),
        });
        let result = ws
            .prepare_for_task(&make_task(), &make_agent(), &default_config())
            .await
            .unwrap();
        let LocalWorkspace::TaskDirectory { directory, .. } = result else {
            panic!("task directory expected")
        };
        assert!(
            directory
                .checked_file()
                .unwrap()
                .metadata()
                .unwrap()
                .is_dir()
        );
        ws.faults.fail_always("failure");
        assert!(
            ws.prepare_for_task(&make_task(), &make_agent(), &default_config())
                .await
                .is_err()
        );
        assert!(
            ws.merge_back_for_task("tsk_test1", "orchestry/tsk_test1/title")
                .await
                .is_err()
        );
        assert!(
            ws.changed_files_for_task("tsk_test1", "orchestry/tsk_test1/title")
                .await
                .is_err()
        );
        assert!(ws.cleanup_for_task("tsk_test1", None).await.is_err());
    }
}
