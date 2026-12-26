//! Inactive authenticated entry for the R49 goal task walk.

use orch_core::store::Storage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject};
use crate::ops::protocol3::{ReadReply, dispatch_list_reply};

/// Admit the connection before the existing bounded page reader opens its snapshot.
pub(super) async fn read_goal_tasks(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::GoalTasks(_)) {
        return Err(ErrorBody::new(
            ErrorCode::InvalidArguments,
            "this operation does not list a goal's tasks",
            Execution::NotExecuted,
        ));
    }
    enter(
        served,
        connection,
        authenticated,
        Subject::Request(&request.req),
        |authority| async move {
            dispatch_list_reply(storage, &authority, request, commit_seq).await
        },
    )?
    .await
}
