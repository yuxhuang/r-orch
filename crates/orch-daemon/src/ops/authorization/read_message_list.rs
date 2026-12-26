use orch_core::store::Storage;
use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;

use super::session::{Authenticated, Served, enter};
use super::{OpContext, Subject};
use crate::ops::protocol3::{admitted_list_reply_at, refuse};
use crate::ops::read_reply::ReadReply;

/// Inactive message list entry. A cursor carries a position, never authority.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "message list session replies are inactive until T24"
    )
)]
pub(super) async fn read_message_list(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::MessageList(_)) {
        return Err(refuse("this operation does not list messages"));
    }
    read_message_page(
        served,
        connection,
        authenticated,
        storage,
        request,
        commit_seq,
    )
    .await
}

/// The list and inbox entries can share admission and projection. Each entry
/// checks its own operation first. The admitted request determines the filter
/// and whether the cursor carries a cutoff.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "message page session replies are inactive until T24"
    )
)]
pub(super) async fn read_message_page(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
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
