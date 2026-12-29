//! The bounded answer to a protocol 3 read, **inactive** (issue 1091; spec R49,
//! R97): one terminal frame where it fits, and otherwise the `result_chunk`
//! parts and streamed summary of protocol 2, up to the same ceiling.

use crate::session::{MAX_STREAMED_RESULT_BYTES, result_chunk, streamed_result};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, PartFrame, limits};
use orch_proto::ndjson;
use orch_proto::v3::db_query::MAX_RESULT_BYTES;
use orch_proto::v3::response::OkFrame3;
use serde::Serialize;
use std::sync::{Arc, LazyLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The bytes of `db.query` results that a daemon holds at once, over all of its
/// sessions: room for the results being made and the results not yet delivered.
const HELD_QUERY_BYTES: usize = 4 * MAX_RESULT_BYTES;

/// A budget of query result bytes. A clone shares it.
#[derive(Clone, Debug)]
pub(crate) struct QueryBytes(Arc<Semaphore>);

impl QueryBytes {
    /// The one budget of this process, and so of its daemon.
    pub(crate) fn of_daemon() -> Self {
        static BYTES: LazyLock<QueryBytes> = LazyLock::new(|| QueryBytes::new(HELD_QUERY_BYTES));
        BYTES.clone()
    }

    pub(crate) fn new(capacity: usize) -> Self {
        Self(Arc::new(Semaphore::new(capacity)))
    }

    /// Room for the largest result, taken before a query runs. It does not
    /// wait: a peer that reads nothing must not hold another session's request
    /// open. Dropping the permit gives the room back.
    pub(crate) fn reserve(&self) -> Result<OwnedSemaphorePermit, ErrorBody> {
        const LARGEST: u32 = MAX_RESULT_BYTES as u32;
        Arc::clone(&self.0)
            .try_acquire_many_owned(LARGEST)
            .map_err(|_| {
                ErrorBody::new(
                    ErrorCode::Overloaded,
                    "db.query gave no result: too many result bytes are waiting for delivery",
                    Execution::NotExecuted,
                )
            })
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.0.available_permits()
    }
}

/// A read's result, ready to send. It holds no frame that cannot be sent.
#[derive(Debug)]
pub struct ReadReply {
    /// The terminal frame with the whole result in `ok`.
    frame: OkFrame3,
    /// That frame is over the line bound, so the result goes in parts.
    streamed: bool,
    charge: Option<Arc<OwnedSemaphorePermit>>,
}

/// Whether `frame` is one line of at most [`MAX_FRAME_BYTES`].
pub(super) fn fits(frame: &OkFrame3) -> bool {
    // The result alone tells for a large one, without encoding it again.
    frame.ok.get().len() < MAX_FRAME_BYTES && ndjson::encode(frame, MAX_FRAME_BYTES).is_ok()
}

/// The refusal of a result over the ceiling. `entity` names what was read, with
/// an id that is already bounded and escaped.
pub(super) fn too_large(entity: &str) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        &format!(
            "{entity}: the result is more than the {MAX_STREAMED_RESULT_BYTES}-byte local transport bound"
        ),
        Execution::NotExecuted,
    )
}

impl ReadReply {
    /// Choose how `frame` travels, or refuse a result over the ceiling.
    pub(crate) fn new(frame: OkFrame3, entity: impl FnOnce() -> String) -> Result<Self, ErrorBody> {
        let streamed = !fits(&frame);
        if streamed && frame.ok.get().len() > MAX_STREAMED_RESULT_BYTES {
            return Err(too_large(&entity()));
        }
        Ok(Self {
            frame,
            streamed,
            charge: None,
        })
    }

    pub(crate) fn with_charge(mut self, charge: Option<OwnedSemaphorePermit>) -> Self {
        self.charge = charge.map(Arc::new);
        self
    }

    pub(crate) fn charge(&self) -> Option<Arc<OwnedSemaphorePermit>> {
        self.charge.clone()
    }

    /// The lines to write, each with its LF: any parts, then one terminal
    /// frame. They are encoded one at a time as they are taken.
    pub fn lines(&self) -> impl Iterator<Item = Vec<u8>> + Send + '_ {
        let id = self.frame.id;
        let raw: &[u8] = if self.streamed {
            self.frame.ok.get().as_bytes()
        } else {
            &[]
        };
        let parts = (0u64..)
            .zip(raw.chunks(limits::MAX_CHUNK_BYTES))
            .map(move |(n, chunk)| {
                let part = result_chunk(n, chunk).expect("a base64 string is JSON");
                line(&PartFrame { id, part })
            });
        parts.chain(std::iter::once_with(move || {
            if !self.streamed {
                return line(&self.frame);
            }
            let ok = streamed_result(raw).expect("a streamed summary is JSON");
            line(&OkFrame3::applied(id, ok, self.frame.commit_seq))
        }))
    }
}

fn line<T: Serialize>(frame: &T) -> Vec<u8> {
    ndjson::encode(frame, MAX_FRAME_BYTES)
        .expect("a part, a summary and a frame that was measured fit one line")
}

#[cfg(test)]
mod tests;
