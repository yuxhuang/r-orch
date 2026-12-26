//! Inactive protocol 3 replies for `run.events` and `run.events_tail` (issue
//! 1091; spec "Protocol 3 read catalogue"). Both keep the result protocol 2
//! gives them: the events oldest first, without their sequence numbers, read
//! from one snapshot. That result has no place for a recorded gap, so a tail
//! counts stored events and neither read asks for gaps.
//!
//! The store builds the array and bounds it by the ceiling twice: what the
//! selected rows hold, before it reads a payload, and what the array weighs, as
//! it encodes. Either one is the same refusal here. A row whose stored form is
//! longer than its encoding can therefore be refused although its array would
//! fit.

use super::authorization::Authority;
use super::protocol3::{display_entity_id, permit, read_error};
use super::read_reply::{ReadReply, too_large};
use crate::session::MAX_STREAMED_RESULT_BYTES;
use orch_infra::sqlite::SqliteStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use serde_json::value::RawValue;

/// Answer either event read using the caller and commit ordinal observed by the
/// dispatcher. A run without stored events, or one that does not exist, is an
/// empty result.
pub async fn events_reply(
    storage: &SqliteStorage,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let (run, tail) = match &request.req {
        Request::RunEvents(args) => (&args.run_id, None),
        Request::RunEventsTail(args) => (&args.run_id, Some(args.count)),
        _ => return Err(super::invalid("this operation does not read run events")),
    };
    permit(authority, request)?;
    let json = storage
        .read_event_array(
            authority.caller.clone(),
            run,
            tail,
            MAX_STREAMED_RESULT_BYTES,
        )
        .await
        .map_err(|e| read_error(&e))?
        .ok_or_else(|| too_large(&entity(run)))?;
    let body = String::from_utf8(json)
        .ok()
        .and_then(|json| RawValue::from_string(json).ok())
        .ok_or_else(unencodable)?;
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        || entity(run),
    )
}

fn entity(run: &str) -> String {
    format!("run {}", display_entity_id(run))
}

fn unencodable() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "result could not be encoded",
        Execution::NotExecuted,
    )
}

#[cfg(test)]
mod tests;
