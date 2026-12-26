use orch_core::store::Storage;
use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject};
use crate::ops::protocol3::{admitted_list_reply_at, refuse};
use crate::ops::read_reply::ReadReply;

/// Inactive context list entry. The session admission instant starts a timed
/// walk; the storage cursor binds that cutoff on subsequent pages.
pub(super) async fn read_context_list(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::ContextList(_)) {
        return Err(refuse("this operation does not list context"));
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
