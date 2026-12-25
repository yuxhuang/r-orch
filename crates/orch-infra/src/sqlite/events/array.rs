//! The event array both protocol 3 event replies send (T17, issue 1091; inactive
//! until they are routed), built inside one read transaction under two bounds of
//! the same size. What the selected rows hold is summed from metadata before any
//! payload or file is read. What the array weighs is checked before each byte is
//! added, the comma of the next event before its row is read. Both count the two
//! brackets and the commas between events, and a blob counts once for every row
//! that names it.
//!
//! The stored sum is not the encoded size: a row written by other means than
//! [`super::append_events`] may be refused by it although its array would fit.

use super::tail_bytes::REFERENCE_BYTES;
use super::{EventsError, Result, blob_reference, decode_payload, unsigned};
use crate::blob::{BlobHash, DiskBlobStore, MAX_BLOB_BYTES};
use orch_domain::RunEventType;
use rusqlite::{Connection, OptionalExtension, params};
use std::io::Write;

/// More than any event type name, so a malformed column is never copied out.
const TYPE_BYTES: i64 = 32;

/// The lowest sequence of a tail: walk the key downwards past the newer rows.
const TAIL_FLOOR: &str = "SELECT seq FROM run_events
     WHERE project_id = ?1 AND run_id = ?2 ORDER BY seq DESC LIMIT 1 OFFSET ?3";

/// Metadata of the selected rows. `octet_length` of a column does not load it,
/// and a payload comes out only where it is exactly as wide as a reference.
const MEASURE: &str = "SELECT seq,
       CASE WHEN octet_length(type) <= ?4 THEN type END,
       octet_length(payload),
       CASE WHEN octet_length(payload) = ?5 THEN payload END
     FROM run_events
     WHERE project_id = ?1 AND run_id = ?2 AND seq >= ?3 ORDER BY seq";

/// The selected rows again, in the same order, for one row at a time.
const HYDRATE: &str = "SELECT seq, type, payload FROM run_events
     WHERE project_id = ?1 AND run_id = ?2 AND seq >= ?3 ORDER BY seq";

/// One registration. A location comes out only where it is as wide as `disk`,
/// so a damaged row is never copied, however long it is.
const REGISTRATION: &str = "SELECT size,
       CASE WHEN octet_length(storage_location) = 4 THEN storage_location END
     FROM blobs WHERE project_id = ?1 AND sha256 = ?2";

/// How a read ended, short of damage.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Array {
    /// The events oldest first, without their sequence numbers.
    Json(Vec<u8>),
    /// The selected rows hold more than the bound. Nothing was hydrated.
    StoredOverBound,
    /// The array passed the bound as it was encoded. Nothing later was read.
    EncodedOverBound,
    /// The watch asked to stop.
    Stopped,
}

/// Lets the owner of a read stop it, and a test watch what it reads.
pub(in crate::sqlite) trait Watch {
    /// Asked before every step to a row and every file window.
    fn keep_going(&mut self) -> bool;
    /// The selection was admitted; no file has been opened yet.
    fn admitted(&mut self) {}
    /// The whole inline payload of this row was read.
    fn inline(&mut self, _seq: u64) {}
}

/// The array of every event of `run`, or of the `last` ones by sequence. `conn`
/// must be inside one read transaction. No allocation follows `last` or the
/// number of rows, and no list of the selection is kept.
pub(in crate::sqlite) fn read(
    conn: &Connection,
    project: &str,
    run: &str,
    last: Option<u32>,
    max_bytes: usize,
    disk: &DiskBlobStore,
    watch: &mut dyn Watch,
) -> Result<Array> {
    // Not even the brackets of an empty array fit.
    if max_bytes < 2 {
        return Ok(Array::StoredOverBound);
    }
    let floor = match last {
        Some(0) => return Ok(Array::Json(b"[]".to_vec())),
        Some(count) => {
            if !watch.keep_going() {
                return Ok(Array::Stopped);
            }
            // No row at that offset: the run holds fewer, so all of them.
            conn.prepare_cached(TAIL_FLOOR)?
                .query_row(params![project, run, i64::from(count) - 1], |row| {
                    row.get(0)
                })
                .optional()?
                .unwrap_or(i64::MIN)
        }
        None => i64::MIN,
    };

    let mut measure = conn.prepare_cached(MEASURE)?;
    let mut rows = measure.query(params![
        project,
        run,
        floor,
        TYPE_BYTES,
        REFERENCE_BYTES as i64
    ])?;
    // The brackets, then each row with the comma before it.
    let mut stored = 2_u64;
    let mut admitted = 0_u64;
    loop {
        if !watch.keep_going() {
            return Ok(Array::Stopped);
        }
        let Some(row) = rows.next()? else { break };
        let seq = sequence(row.get(0)?)?;
        let kind = row
            .get_ref(1)?
            .as_str_or_null()
            .map_err(rusqlite::Error::from)?;
        if kind.is_none_or(|kind| kind.parse::<RunEventType>().is_err()) {
            return Err(EventsError::Corrupt(format!(
                "event {seq}: unknown type column"
            )));
        }
        let marker = row
            .get_ref(3)?
            .as_str_or_null()
            .map_err(rusqlite::Error::from)?;
        let size = match reference(conn, project, marker)? {
            Some((_, size)) => size,
            None => unsigned(row.get(2)?, "event payload size")?,
        };
        stored = stored
            .saturating_add(size)
            .saturating_add(u64::from(admitted > 0));
        admitted += 1;
        if stored > max_bytes as u64 {
            return Ok(Array::StoredOverBound);
        }
    }
    watch.admitted();

    let mut sink = Sink {
        json: vec![b'['],
        max: max_bytes,
    };
    let mut hydrate = conn.prepare_cached(HYDRATE)?;
    let mut rows = hydrate.query(params![project, run, floor])?;
    loop {
        if !watch.keep_going() {
            return Ok(Array::Stopped);
        }
        let Some(row) = rows.next()? else { break };
        let seq = sequence(row.get(0)?)?;
        let kind = row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)?;
        let payload = row.get_ref(2)?.as_str().map_err(rusqlite::Error::from)?;
        let marker = Some(payload).filter(|payload| payload.len() == REFERENCE_BYTES);
        let row = match reference(conn, project, marker)? {
            Some((hash, size)) => {
                let mut stopped = false;
                let bytes = disk.read_registered(&hash, size, &mut || {
                    stopped |= !watch.keep_going();
                    !stopped
                })?;
                let Some(bytes) = bytes else {
                    if stopped {
                        return Ok(Array::Stopped);
                    }
                    return Err(EventsError::Corrupt(
                        "event blob size disagrees with metadata".into(),
                    ));
                };
                let payload = std::str::from_utf8(&bytes)
                    .map_err(|_| EventsError::Corrupt("event blob is not UTF-8".into()))?;
                decode_payload(seq, kind, payload)?
            }
            None => {
                watch.inline(seq);
                // Any other array is damage, never a reference to follow.
                if !first_byte_is(payload, '{') {
                    return Err(EventsError::Corrupt("invalid inline event payload".into()));
                }
                decode_payload(seq, kind, payload)?
            }
        };
        // One transaction served the measuring, so the rows are the same ones.
        admitted -= 1;
        // Only the sink can fail here: a decoded event always encodes. The comma
        // of a row known to follow is charged before stepping to that row.
        if serde_json::to_writer(&mut sink, &row.event).is_err()
            || (admitted > 0 && sink.write_all(b",").is_err())
        {
            return Ok(Array::EncodedOverBound);
        }
    }
    sink.json.push(b']');
    Ok(Array::Json(sink.json))
}

fn sequence(value: i64) -> Result<u64> {
    match unsigned(value, "event sequence")? {
        0 => Err(EventsError::Corrupt("event sequence is zero".into())),
        seq => Ok(seq),
    }
}

/// Whether the first byte after JSON white space is `wanted`.
fn first_byte_is(payload: &str, wanted: char) -> bool {
    payload
        .trim_start_matches([' ', '\t', '\r', '\n'])
        .starts_with(wanted)
}

/// The blob a row points at and its registered size. `marker` is the payload
/// where it is as wide as a reference. An object is data whatever it holds. An
/// array must be a reference, and at that width the tag and a lower-case hash
/// leave no room for any spelling but the writer's.
fn reference(
    conn: &Connection,
    project: &str,
    marker: Option<&str>,
) -> Result<Option<(BlobHash, u64)>> {
    let Some(marker) = marker.filter(|marker| first_byte_is(marker, '[')) else {
        return Ok(None);
    };
    let value = serde_json::from_str(marker)
        .map_err(|_| EventsError::Corrupt("invalid event blob reference".into()))?;
    let hash = blob_reference(&value)?;
    let size = registered_size(conn, project, &hash)?;
    Ok(Some((hash, size)))
}

/// The size `project` registered for `hash`. The lookup of the older readers
/// copies the location out whatever its width.
fn registered_size(conn: &Connection, project: &str, hash: &BlobHash) -> Result<u64> {
    let registration = conn
        .prepare_cached(REGISTRATION)?
        .query_row(params![project, hash.to_string()], |row| {
            let location = row.get_ref(1)?.as_str_or_null()?;
            Ok((row.get::<_, i64>(0)?, location == Some("disk")))
        })
        .optional()?;
    let (size, on_disk) = registration
        .ok_or_else(|| EventsError::Corrupt("event blob metadata is missing".into()))?;
    match u64::try_from(size) {
        Ok(size) if on_disk && size <= MAX_BLOB_BYTES => Ok(size),
        _ => Err(EventsError::Corrupt(
            "event blob metadata is invalid".into(),
        )),
    }
}

/// The array so far. It refuses a write that would leave no room for the closing
/// bracket, before taking any of it, and never reserves past the bound.
struct Sink {
    json: Vec<u8>,
    max: usize,
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let end = self
            .json
            .len()
            .saturating_add(bytes.len())
            .saturating_add(1);
        if end > self.max {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        if end > self.json.capacity() {
            let wanted = end
                .max(self.json.capacity().saturating_mul(2))
                .min(self.max);
            self.json.reserve_exact(wanted - self.json.len());
        }
        self.json.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
