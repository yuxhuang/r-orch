//! Inactive protocol 3 replies for the build-embedded catalogues and update
//! metadata. All members come from the same executable, so the read needs
//! neither a storage snapshot nor a host file.

use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use serde::Serialize;

use super::session::{self, Authenticated, Served};
use super::{OpContext, Subject};
use crate::ops::peripheral::{agent_catalog, org_catalog, update_info};
use crate::ops::read_reply::ReadReply;

/// Authorize once against the connection's current facts before collecting
/// any entries. No transport route calls this yet.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "inactive until the embedded catalogue reads are routed"
    )
)]
pub(super) async fn read(
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    session::enter(
        served,
        connection,
        authenticated,
        Subject::Request(&request.req),
        |_| async {
            match &request.req {
                Request::CatalogAgents(_) => reply(request, observed_commit_seq, &agent_catalog()),
                Request::CatalogTemplates(_) | Request::OrgList(_) => {
                    reply(request, observed_commit_seq, &org_catalog().await?)
                }
                Request::UpdateCheck(_) => reply(request, observed_commit_seq, &update_info()),
                _ => Err(crate::ops::invalid(
                    "this operation does not read embedded metadata",
                )),
            }
        },
    )?
    .await
}

fn reply(
    request: &RequestFrame3,
    observed_commit_seq: u64,
    result: &impl Serialize,
) -> Result<ReadReply, ErrorBody> {
    let body = serde_json::value::to_raw_value(result).expect("embedded metadata is JSON");
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        || request.req.name().to_owned(),
    )
}

#[cfg(test)]
mod tests;
