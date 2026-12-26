use orch_core::store::Storage;
use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;

use super::OpContext;
use super::read_message_list::read_message_page;
use super::session::{Authenticated, Served};
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::ReadReply;

/// Inactive message inbox entry. The served clock of the first page is the
/// cutoff of the walk; later pages take it from their cursor.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "message inbox session replies are inactive until T24"
    )
)]
pub(super) async fn read_message_inbox(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    storage: &dyn Storage,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::MessageInbox(_)) {
        return Err(refuse("this operation does not read an inbox"));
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
