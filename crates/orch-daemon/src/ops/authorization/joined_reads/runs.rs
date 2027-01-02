//! `run.history` and `run.timings` for the joined reads, each from the one lent
//! snapshot, through the parts their standalone replies are built from.
//!
//! Neither bounds bytes before it hydrates rows: the history's tails are bounded
//! by count, and the timings walk whole records. Both bounds are needed before
//! first use.

use orch_core::clock::Clock;
use orch_core::store::ReadSnapshot;
use orch_infra::clock::SystemClock;
use orch_proto::error::ErrorBody;
use orch_proto::frame::RequestId;
use orch_proto::v3::response::OkFrame3;
use serde_json::value::RawValue;

use crate::ops::read_reply::ReadReply;
use crate::ops::{peripheral_reply, timings_reply};
use crate::session::MAX_STREAMED_RESULT_BYTES;

pub(super) async fn history(
    snapshot: &dyn ReadSnapshot,
    request: RequestId,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let history = peripheral_reply::history(snapshot).await?;
    let body = peripheral_reply::encode(&history, peripheral_reply::ENTITY)?;
    reply(request, body, commit_seq, peripheral_reply::ENTITY)
}

/// The sample is the system clock, read once the snapshot is pinned, so no row
/// it holds is later than the sample. The product's storage clock is that clock,
/// but the joined owner does not lend it (`SqliteStorage::read_sampled`).
pub(super) async fn timings(
    snapshot: &dyn ReadSnapshot,
    request: RequestId,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let sampled_at_ms = SystemClock::new().now_ms();
    // A test may hold the sample.
    #[cfg(feature = "testing")]
    let sampled_at_ms = crate::testing::held_sample_ms().unwrap_or(sampled_at_ms);
    let result = timings_reply::timings(
        |filter, page| async move {
            #[cfg(feature = "testing")]
            if let Some(fault) = crate::testing::held_read_fault(&filter) {
                return Err(fault);
            }
            snapshot.list(&filter, &page).await
        },
        sampled_at_ms,
        MAX_STREAMED_RESULT_BYTES,
    )
    .await?;
    let body = timings_reply::encode(&result, MAX_STREAMED_RESULT_BYTES)?;
    reply(request, body, commit_seq, timings_reply::ENTITY)
}

fn reply(
    request: RequestId,
    body: Box<RawValue>,
    commit_seq: u64,
    entity: &str,
) -> Result<ReadReply, ErrorBody> {
    ReadReply::new(OkFrame3::applied(request, body, commit_seq), || {
        entity.to_owned()
    })
}
