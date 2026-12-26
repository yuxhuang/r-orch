//! Inactive protocol 3 replies for the build-embedded catalogues and update
//! metadata. All members come from the same executable, so the read needs
//! neither a storage snapshot nor a host file.

use std::io::{self, Write};

use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use serde::Serialize;
use serde_json::value::RawValue;

use super::session::{self, Authenticated, Served};
use super::{OpContext, Subject};
use crate::ops::peripheral::{agent_catalog, org_catalog, update_info};
use crate::ops::read_reply::{ReadReply, too_large};
use crate::session::MAX_STREAMED_RESULT_BYTES;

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
    let entity = || request.req.name().to_owned();
    let mut out = Bounded(Vec::new());
    // Strings, numbers and lists: only the bound can fail this.
    serde_json::to_writer(&mut out, result).map_err(|_| too_large(&entity()))?;
    let body = String::from_utf8(out.0)
        .ok()
        .and_then(|json| RawValue::from_string(json).ok())
        .expect("serde_json writes one JSON value in UTF-8");
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        entity,
    )
}

/// A result being encoded, never longer than the ceiling.
struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_STREAMED_RESULT_BYTES - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
