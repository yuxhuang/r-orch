//! The inactive `task.assign` entry of protocol 3 (spec R45 to R48, R51, R134).
//! Nothing calls it: active frontends still use the v2 client.
//!
//! One request is built from typed arguments and handed to the parent's send
//! engine, so its resend rules, budget and limits apply unchanged. The key is
//! always the caller's: none is generated or replaced here. To reconcile an
//! unknown outcome the caller needs that key and the same arguments and
//! revision, and the parent's limits on a key that predates a call apply.
//!
//! A reply to the only or first attempt is passed on as it came: a refusal keeps
//! its code and execution, which may itself be unknown. The result body of an
//! `ok` frame is returned undecoded, so whoever converts it has to refuse
//! duplicate members first.

use std::fmt;

use crate::{ClientConfig, ClientError, Project, Transport};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ops::{Op, Request, args::TaskAssignArgs};
use orch_proto::v3::{
    key::RequestKey, request::RequestFrame3, response::OkFrame3, revision::Revision,
};

/// One keyed `task.assign`.
pub struct Assignment {
    pub id: RequestId,
    pub args: TaskAssignArgs,
    pub key: RequestKey,
    /// Absent: the change applies whatever the stored revision is.
    pub expected_revision: Option<Revision>,
}

impl fmt::Debug for Assignment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Assignment")
            .field("operation", &TaskAssignArgs::NAME)
            .field("id", &self.id)
            .finish()
    }
}

impl Assignment {
    fn into_frame(self) -> RequestFrame3 {
        RequestFrame3 {
            id: self.id,
            key: Some(self.key),
            req: Request::TaskAssign(self.args),
            expected_revision: self.expected_revision,
            page: None,
            agent_limit: Default::default(),
        }
    }
}

/// [`super::invoke`] for one assignment.
pub async fn invoke(
    config: &ClientConfig,
    assignment: Assignment,
) -> Result<OkFrame3, ClientError> {
    super::invoke(config, assignment.into_frame()).await
}

/// [`super::invoke_with_transport`] for one assignment.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    assignment: Assignment,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<OkFrame3, ClientError> {
    super::invoke_with_transport(project, caller, mode, assignment.into_frame(), connect).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::bounded::Id;

    #[test]
    fn debug_shows_only_change_metadata() {
        let request_id = RequestId(std::num::NonZeroU64::new(735).unwrap());
        let assignment = Assignment {
            id: request_id,
            args: TaskAssignArgs {
                id: Id::new("s6-debug-task").unwrap(),
                agent_id: Id::new("s6-debug-agent").unwrap(),
            },
            key: RequestKey::new("s6-debug-request-key").unwrap(),
            expected_revision: Revision::new(734),
        };
        assert_eq!(
            format!("{assignment:?}"),
            format!("Assignment {{ operation: \"task.assign\", id: {request_id:?} }}"),
        );
    }
}
