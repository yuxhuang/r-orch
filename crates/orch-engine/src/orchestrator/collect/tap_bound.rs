//! The copy of a Claude event that the worker tap may retain.
//!
//! The tap runs before the JSONL and bus caps, so what it is handed is kept
//! by a peer's replay ring (1,000 events per execution) and its broadcast
//! buffer. Claude's reader admits a frame of up to 1 MiB, so without a bound
//! one mirrored run could keep close to 1 GiB there. The collector still
//! parses, classifies, records and settles from the full event; only the copy
//! the tap receives is bounded, and only for Claude.

use std::borrow::Cow;
use std::io;

use orch_core::adapter::AgentEvent;
use serde_json::{Map, Value};

use super::MAX_EVENT_DATA_LEN;

/// The adapter whose events the tap copy bounds. The engine reaches this name
/// through the usage seed (`Adapter::kind`); `adapter_claude.rs` in orch-infra
/// pins `ClaudeAdapter::kind` to it. The engine's tests may not name
/// orch-infra (`xtask crate-graph`), so the pin lives there.
pub(super) const CLAUDE_ADAPTER: &str = "claude";

/// The most serialized bytes of `data` a tap copy keeps: the JSONL cap of
/// `MAX_EVENT_DATA_LEN` characters at its UTF-8 worst case of four bytes each.
pub(super) const MAX_TAP_DATA_BYTES: usize = MAX_EVENT_DATA_LEN * 4;

/// The longest string a shrunk copy keeps. Eight such strings fill the data
/// budget, and the usual `file_path` beside one large `content` survives.
const MAX_TAP_STRING_BYTES: usize = MAX_TAP_DATA_BYTES / 8;

/// The most JSON values (nodes) a tap copy keeps. The serialized-byte cap
/// alone would let a few kilobytes of small values retain many times that in
/// memory, since each parsed value costs more than its text.
const MAX_TAP_NODES: usize = 1024;

/// Deeper than any frame the adapters produce; a bound on recursion here.
const MAX_TAP_DEPTH: usize = 32;

/// What replaces `data` when even the shrunk value does not fit. The same
/// marker a peer already puts in place of an event too large for its frame, so
/// a controller sees one shape for both.
fn too_large() -> Value {
    serde_json::json!({"truncated": true, "message": "event too large for remote frame"})
}

/// The event the tap is given for one the collector received from `adapter`.
///
/// Only an event whose source is Claude and whose data exceeds the bounds is
/// copied; every other event, and every other adapter's, is passed on as it is.
/// The copy keeps the kind, timestamp, usage and error kind, and bounds only
/// `data`: first by shortening each string, which keeps the structure and so
/// the fields a controller reads (`text`, `name`, `input.file_path`), and
/// failing that by the marker.
pub(super) fn tap_copy<'a>(adapter: Option<&str>, event: &'a AgentEvent) -> Cow<'a, AgentEvent> {
    if adapter != Some(CLAUDE_ADAPTER) || within_bounds(&event.data) {
        return Cow::Borrowed(event);
    }
    let mut nodes = 0;
    let data = shrink(&event.data, 0, &mut nodes)
        .filter(within_bounds)
        .unwrap_or_else(too_large);
    Cow::Owned(AgentEvent {
        kind: event.kind,
        timestamp: event.timestamp.clone(),
        data,
        tokens: event.tokens,
        error_kind: event.error_kind,
    })
}

fn within_bounds(data: &Value) -> bool {
    let mut nodes = 0;
    count_nodes(data, 0, &mut nodes)
        && serde_json::to_writer(Budget(MAX_TAP_DATA_BYTES), data).is_ok()
}

/// Whether `value` has at most `MAX_TAP_NODES` values and `MAX_TAP_DEPTH`
/// levels, stopping at the first excess.
fn count_nodes(value: &Value, depth: usize, nodes: &mut usize) -> bool {
    *nodes += 1;
    if *nodes > MAX_TAP_NODES || depth > MAX_TAP_DEPTH {
        return false;
    }
    match value {
        Value::Array(items) => items.iter().all(|item| count_nodes(item, depth + 1, nodes)),
        Value::Object(fields) => fields
            .values()
            .all(|field| count_nodes(field, depth + 1, nodes)),
        _ => true,
    }
}

/// A sink that accepts `.0` more bytes, so serializing stops at the cap
/// instead of rendering a whole frame to measure it.
struct Budget(usize);

impl io::Write for Budget {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `value` with each string cut to `MAX_TAP_STRING_BYTES`, or `None` once it
/// has more nodes or levels than a copy keeps.
fn shrink(value: &Value, depth: usize, nodes: &mut usize) -> Option<Value> {
    *nodes += 1;
    if *nodes > MAX_TAP_NODES || depth > MAX_TAP_DEPTH {
        return None;
    }
    Some(match value {
        Value::String(text) => Value::String(cut(text)),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| shrink(item, depth + 1, nodes))
                .collect::<Option<_>>()?,
        ),
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, field)| Some((key.clone(), shrink(field, depth + 1, nodes)?)))
                .collect::<Option<Map<_, _>>>()?,
        ),
        other => other.clone(),
    })
}

/// `text` cut at a character boundary to at most `MAX_TAP_STRING_BYTES`, then
/// marked with `…` like the other caps.
fn cut(text: &str) -> String {
    if text.len() <= MAX_TAP_STRING_BYTES {
        return text.to_owned();
    }
    let mut end = MAX_TAP_STRING_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}
