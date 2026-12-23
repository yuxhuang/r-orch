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

use crate::{ClientConfig, ClientError, Project, Transport};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ops::{
    Request,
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
#[derive(Debug)]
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

/// One keyed task change.
#[derive(Debug)]
pub struct KeyedTaskChange {
    pub id: RequestId,
    pub change: TaskChange,
    pub key: RequestKey,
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
