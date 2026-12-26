//! Inactive authenticated entry for the R49 agent list walk. The page holds
//! stored agents alone; the CLI's full walk appends remote ones itself.

use orch_core::store::Storage;
use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject};
use crate::ops::protocol3::{admitted_list_reply_at, refuse};
use crate::ops::read_reply::ReadReply;

/// Admit the connection before the existing bounded page reader opens its snapshot.
pub(super) async fn read_agent_list(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::AgentList(_)) {
        return Err(refuse("this operation does not list agents"));
    }
    enter(
        served,
        connection,
        authenticated,
        Subject::Request(&request.req),
        |authority| async move {
            admitted_list_reply_at(storage, &authority, request, commit_seq, served.now_ms).await
        },
    )?
    .await
}
