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

use crate::{ClientConfig, ClientError, Project, Transport};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ops::{Request, args::TaskAssignArgs};
use orch_proto::v3::{
    key::RequestKey, request::RequestFrame3, response::OkFrame3, revision::Revision,
};

/// One keyed `task.assign`.
#[derive(Debug)]
pub struct Assignment {
    pub id: RequestId,
    pub args: TaskAssignArgs,
    pub key: RequestKey,
    /// Absent: the change applies whatever the stored revision is.
    pub expected_revision: Option<Revision>,
}

impl Assignment {
    fn into_frame(self) -> RequestFrame3 {
        RequestFrame3 {
            id: self.id,
            key: Some(self.key),
            req: Request::TaskAssign(self.args),
            expected_revision: self.expected_revision,
            page: None,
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
