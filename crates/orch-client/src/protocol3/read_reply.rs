//! A read too large for one frame arrives as `result_chunk` parts closed by a
//! streamed summary, as in protocol 2. Only a read takes parts, and it returns
//! the whole result or nothing.

use crate::MAX_STREAMED_RESULT_BYTES;
use crate::call::hex_sha256;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_proto::frame::{MAX_DEPTH, Part, PartKind, StreamEncoding, StreamedResult, limits};
use orch_proto::ndjson;
use orch_proto::v3::response::OkFrame3;
use serde_json::value::RawValue;

/// A frame that does not fit the stream it arrived in.
#[derive(Debug)]
pub(super) struct Invalid;

/// The chunks of one read's reply so far, at most
/// [`MAX_STREAMED_RESULT_BYTES`].
#[derive(Default)]
pub(super) struct Parts {
    bytes: Vec<u8>,
    next: u64,
}

impl Parts {
    /// Take the next part of this request: numbered from zero without a gap,
    /// and holding one chunk that is neither empty nor over the chunk bound.
    pub(super) fn push(&mut self, part: Part) -> Result<(), Invalid> {
        if part.kind != PartKind::ResultChunk || part.n != self.next {
            return Err(Invalid);
        }
        let encoded: String = ndjson::decode(part.data.get().as_bytes()).map_err(|_| Invalid)?;
        let chunk = STANDARD.decode(encoded).map_err(|_| Invalid)?;
        if chunk.is_empty()
            || chunk.len() > limits::MAX_CHUNK_BYTES
            || chunk.len() > MAX_STREAMED_RESULT_BYTES - self.bytes.len()
        {
            return Err(Invalid);
        }
        self.bytes.extend_from_slice(&chunk);
        self.next += 1;
        Ok(())
    }

    /// The read's terminal `ok`: as it came when no part preceded it, and
    /// otherwise with the reassembled bytes in place of their summary.
    pub(super) fn finish(self, mut terminal: OkFrame3) -> Result<OkFrame3, Invalid> {
        if terminal.replayed {
            return Err(Invalid);
        }
        let is_object = terminal.ok.get().trim_ascii_start().starts_with('{');
        let summary = if is_object {
            ndjson::decode::<StreamedResult>(terminal.ok.get().as_bytes())
        } else {
            Err(ndjson::CodecError::Empty)
        };
        if self.next == 0 {
            // A summary without its parts is an incomplete stream, not a result.
            return match summary {
                Ok(summary) if summary.streamed => Err(Invalid),
                _ => Ok(terminal),
            };
        }
        let summary = summary.map_err(|_| Invalid)?;
        if !summary.streamed
            || summary.encoding != StreamEncoding::JsonUtf8
            || summary.bytes != self.bytes.len() as u64
            || summary.sha256.as_str() != hex_sha256(&self.bytes)
        {
            return Err(Invalid);
        }
        ndjson::check_depth(&self.bytes, MAX_DEPTH).map_err(|_| Invalid)?;
        let text = String::from_utf8(self.bytes).map_err(|_| Invalid)?;
        terminal.ok = RawValue::from_string(text).map_err(|_| Invalid)?;
        Ok(terminal)
    }
}
