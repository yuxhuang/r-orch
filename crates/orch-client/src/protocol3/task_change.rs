//! The inactive task change entry of protocol 3 (spec R45 to R48, R51, R134):
//! `task.create`, `task.update_fields`, `task.approve`, `task.review_complete`,
//! `task.reject`, `task.retry`, `task.cancel` and `task.delete`. Nothing calls
//! it: active frontends still use the v2 client.
//!
//! As in [`super::assign`], one request is built from typed arguments and handed
//! to the parent's send engine, so its resend rules, budget and limits apply
//! unchanged. The key is always the caller's: none is generated or replaced
//! here. To reconcile an unknown outcome the caller needs that key and the same
//! arguments and revision, and the parent's limits on a key that predates a
//! call apply.
//!
//! `task.cancel` and `task.delete` are destructive, and are built and resent as
//! the other changes are. A replay gives what the daemon stored under the key,
//! not what the task is now. A key the daemon has dropped, after the hour, is a
//! new request that acts on the task as it is then: an old cancellation could
//! cancel a task that was retried since.
//!
//! A reply to the only or first attempt is passed on as it came: a refusal keeps
//! its code and execution, which may itself be unknown. The result body of an
//! `ok` frame is returned undecoded, so whoever converts it has to refuse
//! duplicate members first.

use std::fmt;

use crate::{ClientConfig, ClientError, Project, Transport};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ops::{
    Op, Request,
    args::{
        TaskApproveArgs, TaskCancelArgs, TaskCreateArgs, TaskDeleteArgs, TaskRejectArgs,
        TaskRetryArgs, TaskReviewCompleteArgs, TaskUpdateFieldsArgs,
    },
};
use orch_proto::v3::{
    key::RequestKey, request::RequestFrame3, response::OkFrame3, revision::Revision,
};

/// One change to a task. A change of a stored task may name the revision it
/// expects; without one it applies whatever the stored revision is. Creation has
/// no stored revision, so it has no place for one.
pub enum TaskChange {
    Create(TaskCreateArgs),
    UpdateFields {
        args: TaskUpdateFieldsArgs,
        expected_revision: Option<Revision>,
    },
    Approve {
        args: TaskApproveArgs,
        expected_revision: Option<Revision>,
    },
    ReviewComplete {
        args: TaskReviewCompleteArgs,
        expected_revision: Option<Revision>,
    },
    Reject {
        args: TaskRejectArgs,
        expected_revision: Option<Revision>,
    },
    Retry {
        args: TaskRetryArgs,
        expected_revision: Option<Revision>,
    },
    Cancel {
        args: TaskCancelArgs,
        expected_revision: Option<Revision>,
    },
    Delete {
        args: TaskDeleteArgs,
        expected_revision: Option<Revision>,
    },
}

impl TaskChange {
    fn operation(&self) -> &'static str {
        match self {
            Self::Create(..) => TaskCreateArgs::NAME,
            Self::UpdateFields { .. } => TaskUpdateFieldsArgs::NAME,
            Self::Approve { .. } => TaskApproveArgs::NAME,
            Self::ReviewComplete { .. } => TaskReviewCompleteArgs::NAME,
            Self::Reject { .. } => TaskRejectArgs::NAME,
            Self::Retry { .. } => TaskRetryArgs::NAME,
            Self::Cancel { .. } => TaskCancelArgs::NAME,
            Self::Delete { .. } => TaskDeleteArgs::NAME,
        }
    }
}

impl fmt::Debug for TaskChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskChange")
            .field("operation", &self.operation())
            .finish()
    }
}

/// One keyed task change.
pub struct KeyedTaskChange {
    pub id: RequestId,
    pub change: TaskChange,
    pub key: RequestKey,
}

impl fmt::Debug for KeyedTaskChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyedTaskChange")
            .field("operation", &self.change.operation())
            .field("id", &self.id)
            .finish()
    }
}

impl KeyedTaskChange {
    fn into_frame(self) -> RequestFrame3 {
        let (req, expected_revision) = match self.change {
            TaskChange::Create(args) => (Request::TaskCreate(args), None),
            TaskChange::UpdateFields {
                args,
                expected_revision,
            } => (Request::TaskUpdateFields(args), expected_revision),
            TaskChange::Approve {
                args,
                expected_revision,
            } => (Request::TaskApprove(args), expected_revision),
            TaskChange::ReviewComplete {
                args,
                expected_revision,
            } => (Request::TaskReviewComplete(args), expected_revision),
            TaskChange::Reject {
                args,
                expected_revision,
            } => (Request::TaskReject(args), expected_revision),
            TaskChange::Retry {
                args,
                expected_revision,
            } => (Request::TaskRetry(args), expected_revision),
            TaskChange::Cancel {
                args,
                expected_revision,
            } => (Request::TaskCancel(args), expected_revision),
            TaskChange::Delete {
                args,
                expected_revision,
            } => (Request::TaskDelete(args), expected_revision),
        };
        RequestFrame3 {
            id: self.id,
            key: Some(self.key),
            req,
            expected_revision,
            page: None,
            agent_limit: Default::default(),
        }
    }
}

/// [`super::invoke`] for one task change.
pub async fn invoke(
    config: &ClientConfig,
    change: KeyedTaskChange,
) -> Result<OkFrame3, ClientError> {
    super::invoke(config, change.into_frame()).await
}

/// [`super::invoke_with_transport`] for one task change.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    change: KeyedTaskChange,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<OkFrame3, ClientError> {
    super::invoke_with_transport(project, caller, mode, change.into_frame(), connect).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::bounded::{BoundedString, BoundedVec, Id};
    use orch_proto::path::WirePath;

    #[test]
    fn debug_shows_only_change_metadata() {
        const MARKER: &str = "s6-debug-argument";
        let id = || Id::new(MARKER).unwrap();
        let revision = Revision::new(734);
        let cases = [
            (
                "task.create",
                TaskChange::Create(TaskCreateArgs {
                    title: BoundedString::new(MARKER).unwrap(),
                    description: Some(BoundedString::new(MARKER).unwrap()),
                    priority: Some(732),
                    assignee: Some(id()),
                    labels: Some(
                        BoundedVec::new(vec![BoundedString::new(MARKER).unwrap()]).unwrap(),
                    ),
                    depends_on: Some(BoundedVec::new(vec![id()]).unwrap()),
                    max_attempts: Some(731),
                    workspace_mode: Some(orch_domain::WorkspaceMode::Isolated),
                    review_criteria: Some(
                        BoundedVec::new(vec![orch_domain::ReviewCriterion::Lint]).unwrap(),
                    ),
                    scope: Some(
                        BoundedVec::new(vec![BoundedString::new(MARKER).unwrap()]).unwrap(),
                    ),
                    goal_id: Some(id()),
                    attachments: Some(
                        BoundedVec::new(vec![WirePath::new("/fixture/s6-debug-argument").unwrap()])
                            .unwrap(),
                    ),
                }),
            ),
            (
                "task.update_fields",
                TaskChange::UpdateFields {
                    args: TaskUpdateFieldsArgs {
                        id: id(),
                        title: Some(BoundedString::new(MARKER).unwrap()),
                        description: Some(BoundedString::new(MARKER).unwrap()),
                        priority: Some(732),
                        labels: Some(
                            BoundedVec::new(vec![BoundedString::new(MARKER).unwrap()]).unwrap(),
                        ),
                        attachments: Some(
                            BoundedVec::new(vec![
                                WirePath::new("/fixture/s6-debug-argument").unwrap(),
                            ])
                            .unwrap(),
                        ),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "task.approve",
                TaskChange::Approve {
                    args: TaskApproveArgs { id: id() },
                    expected_revision: revision,
                },
            ),
            (
                "task.review_complete",
                TaskChange::ReviewComplete {
                    args: TaskReviewCompleteArgs { id: id() },
                    expected_revision: revision,
                },
            ),
            (
                "task.reject",
                TaskChange::Reject {
                    args: TaskRejectArgs {
                        id: id(),
                        feedback: Some(BoundedString::new(MARKER).unwrap()),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "task.retry",
                TaskChange::Retry {
                    args: TaskRetryArgs { id: id() },
                    expected_revision: revision,
                },
            ),
            (
                "task.cancel",
                TaskChange::Cancel {
                    args: TaskCancelArgs { id: id() },
                    expected_revision: revision,
                },
            ),
            (
                "task.delete",
                TaskChange::Delete {
                    args: TaskDeleteArgs { id: id() },
                    expected_revision: revision,
                },
            ),
        ];

        let request_id = RequestId(std::num::NonZeroU64::new(735).unwrap());
        for (operation, change) in cases {
            assert_eq!(
                format!("{change:?}"),
                format!("TaskChange {{ operation: {operation:?} }}"),
            );
            let keyed = KeyedTaskChange {
                id: request_id,
                change,
                key: RequestKey::new("s6-debug-request-key").unwrap(),
            };
            assert_eq!(
                format!("{keyed:?}"),
                format!("KeyedTaskChange {{ operation: {operation:?}, id: {request_id:?} }}"),
            );
        }
    }
}
