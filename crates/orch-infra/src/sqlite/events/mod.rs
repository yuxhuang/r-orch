//! Run-event operations on the SQLite schema (T16; spec R14, R61 to R63, R132).
//!
//! Plain functions over a borrowed transaction or connection, so the adapter
//! decides the unit of work and the lane: the write helpers take the `&Transaction`
//! of one writer job, and the read helpers take the connection (or the read-pool
//! transaction) of one snapshot. Nothing here opens a connection, queues work or
//! reads a clock. The rules are the port's (`orch_core::store::events`), proved
//! against the same shared cases as the memory and file references.
//!
//! * Sequence numbers come from the collector. Storage never allocates or
//!   renumbers; the first stored bytes win for a `(project, run, seq)`.
//! * An append checks its lease first, even for an empty or wholly duplicate
//!   batch: the active lease of the run, in the current lineage (`daemon_config`),
//!   with the caller's lineage and epoch, and, for a task principal, that task,
//!   run, lineage and epoch. Every mismatch is the one refusal, `StaleEpoch`.
//! * Nothing here authorizes a gap or a prune; the dispatcher decides who may
//!   call them (the port's rule).
//! * A refused operation writes nothing. After a returned `Sql` error the
//!   enclosing transaction must be rolled back, as the writer does for any
//!   error its job returns.
//! * Event batches over 1,000 rows are not refused here: the producer cuts them
//!   (R27), as it does for the other bulk work.
//!
//! Stored form: `payload` is the whole `RunEvent` JSON through 64 KiB, then
//! a tagged blob reference. Reads return the original timestamp string and data. `type` repeats
//! the event type for queries and is checked against the payload on every read.
//! `at` is the timestamp in UTC milliseconds, or 0 when it is not an RFC 3339
//! instant (an imported 1.0 line can carry any text); it is for queries only.
//! Sequence numbers and gap ranges must fit a SQLite integer, so one above
//! `i64::MAX` is refused as invalid, and a read after such a number is empty.
//!
//! Registered for normal builds, but not wired into `Storage` or the daemon. The
//! one exception is the producer (`producer`), which submits through the public
//! retained-write API of `SqliteStorage` and is exported for the collector.

pub(in crate::sqlite) mod array;
pub(in crate::sqlite) mod encoded;

use crate::blob::{BlobError, BlobHash, DiskBlobStore, Placement, placement};
use orch_core::store::events::{AppendResult, EventGap, PruneResult, SequencedEvent};
use orch_core::store::{Caller, Principal, StoreError};
use orch_domain::{RunEvent, RunEventType};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

/// The most rows a read, a tail or a prune handles in one call (the port's bound).
pub(super) const MAX_ROWS: usize = 1_000;

#[derive(Debug, thiserror::Error)]
pub(super) enum EventsError {
    /// A refusal of the port's contract: `StaleEpoch` or `InvalidEvents`.
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    /// A stored row that no operation of this module wrote. It is reported and
    /// never skipped, so that corruption does not become silent loss.
    #[error("stored run event is damaged: {0}")]
    Corrupt(String),
    #[error(transparent)]
    Blob(#[from] BlobError),
}

pub(super) type Result<T> = std::result::Result<T, EventsError>;

fn invalid(reason: &str) -> EventsError {
    StoreError::InvalidEvents(reason.into()).into()
}

fn bound(value: usize) -> Result<i64> {
    if (1..=MAX_ROWS).contains(&value) {
        Ok(value as i64)
    } else {
        Err(invalid("row bound must be in 1..=1000"))
    }
}

/// The largest number SQLite can store, as a number of ours.
const MAX_STORED: u64 = i64::MAX as u64;

/// Appends one run's batch under the run's lease and reports how many rows were
/// stored and how many were skipped as already present (a duplicate inside the
/// batch counts as skipped too). A zero or too-large sequence refuses the whole
/// batch before anything is stored.
pub(super) fn append_events(
    tx: &Transaction<'_>,
    caller: &Caller,
    run: &str,
    lineage: &str,
    epoch: u64,
    batch: &[SequencedEvent],
) -> Result<AppendResult> {
    append_with_blobs(tx, caller, run, lineage, epoch, batch, None)
}

pub(in crate::sqlite) fn append_with_blobs(
    tx: &Transaction<'_>,
    caller: &Caller,
    run: &str,
    lineage: &str,
    epoch: u64,
    batch: &[SequencedEvent],
    disk: Option<&DiskBlobStore>,
) -> Result<AppendResult> {
    // The fence comes first, so an empty or duplicate batch is refused as well.
    check_lease(tx, caller, run, lineage, epoch)?;
    let mut rows = Vec::with_capacity(batch.len());
    for row in batch {
        if row.seq == 0 {
            return Err(invalid("sequence numbers start at 1"));
        }
        if row.seq > MAX_STORED {
            return Err(invalid("sequence number is too large to store"));
        }
        rows.push((row.seq as i64, encode(&row.event)?));
    }
    append_rows(tx, caller, run, rows, disk)
}

pub(in crate::sqlite) fn append_encoded(
    tx: &Transaction<'_>,
    caller: &Caller,
    run: &str,
    lineage: &str,
    epoch: u64,
    batch: &[encoded::EncodedEvent],
    disk: &DiskBlobStore,
) -> Result<AppendResult> {
    check_lease(tx, caller, run, lineage, epoch)?;
    for row in batch {
        if row.seq == 0 {
            return Err(invalid("sequence numbers start at 1"));
        }
        if row.seq > MAX_STORED {
            return Err(invalid("sequence number is too large to store"));
        }
    }
    append_rows(
        tx,
        caller,
        run,
        batch
            .iter()
            .map(|row| (row.seq as i64, (row.at, row.kind, row.payload.as_ref()))),
        Some(disk),
    )
}

fn append_rows<P: AsRef<str>>(
    tx: &Transaction<'_>,
    caller: &Caller,
    run: &str,
    rows: impl IntoIterator<Item = (i64, (i64, &'static str, P))>,
    disk: Option<&DiskBlobStore>,
) -> Result<AppendResult> {
    // A row comes back only for an insert that happened, which is how a stored
    // row is told from a skipped one. (It also keeps this production code clear of
    // the `.execute(` scan of `orch-engine`'s `token_eco_preparation`, which
    // reads every crate and lets only a SQL literal argument pass.)
    let mut insert = tx.prepare_cached(
        "INSERT INTO run_events (project_id, run_id, seq, at, type, payload)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT (project_id, run_id, seq) DO NOTHING RETURNING seq",
    )?;
    let mut result = AppendResult {
        stored: 0,
        skipped: 0,
    };
    for (seq, (at, kind, payload)) in rows {
        // Check before publishing bytes: a skipped duplicate creates no file
        // or metadata, including a duplicate later in the same batch.
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM run_events WHERE project_id=?1 AND run_id=?2 AND seq=?3)",
            params![caller.project, run, seq],
            |row| row.get(0),
        )?;
        if exists {
            result.skipped += 1;
            continue;
        }
        let payload = stored_payload(tx, &caller.project, payload.as_ref(), at, disk)?;
        if insert.exists(params![caller.project, run, seq, at, kind, payload])? {
            result.stored += 1;
        } else {
            result.skipped += 1;
        }
    }
    Ok(result)
}

/// Records the missing interval `(after_seq, after_seq + dropped]`. A repeat of
/// a stored gap is a no-op and a different count for the same start is refused;
/// neither writes anything.
pub(super) fn record_event_gap(
    tx: &Transaction<'_>,
    project: &str,
    run: &str,
    after_seq: u64,
    dropped: u64,
) -> Result<()> {
    let end = after_seq.checked_add(dropped);
    if dropped == 0 || end.is_none_or(|end| end > MAX_STORED) {
        return Err(invalid(
            "gap must name a positive, non-overflowing interval",
        ));
    }
    let (after, dropped) = (after_seq as i64, dropped as i64);
    let added = tx.execute(
        "INSERT INTO run_event_gaps (project_id, run_id, after_seq, dropped)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (project_id, run_id, after_seq) DO NOTHING",
        params![project, run, after, dropped],
    )?;
    if added == 1 {
        return Ok(());
    }
    let stored: i64 = tx.query_row(
        "SELECT dropped FROM run_event_gaps
         WHERE project_id = ?1 AND run_id = ?2 AND after_seq = ?3",
        params![project, run, after],
        |r| r.get(0),
    )?;
    if stored == dropped {
        Ok(())
    } else {
        Err(invalid("conflicting gap count"))
    }
}

/// Deletes at most `max_rows` events of one run, lowest sequence first, and
/// reports whether any are left. Gaps stay as loss records; the run, its result
/// and its blobs are never touched. The caller picks the runs to prune.
pub(super) fn prune_events(
    tx: &Transaction<'_>,
    project: &str,
    run: &str,
    max_rows: usize,
) -> Result<PruneResult> {
    let limit = bound(max_rows)?;
    let deleted = tx.execute(
        "DELETE FROM run_events
         WHERE project_id = ?1 AND run_id = ?2 AND seq IN (
           SELECT seq FROM run_events WHERE project_id = ?1 AND run_id = ?2
           ORDER BY seq LIMIT ?3)",
        params![project, run, limit],
    )?;
    let remains: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM run_events WHERE project_id = ?1 AND run_id = ?2)",
        params![project, run],
        |r| r.get(0),
    )?;
    Ok(PruneResult {
        deleted,
        complete: !remains,
    })
}

/// Events with a sequence above `after_seq`, oldest first; `limit` is 1..=1,000.
/// Call it inside one read transaction for a consistent snapshot.
pub(super) fn read_events(
    conn: &Connection,
    project: &str,
    run: &str,
    after_seq: u64,
    limit: usize,
) -> Result<Vec<SequencedEvent>> {
    read_with_blobs(conn, project, run, after_seq, limit, None)
}

pub(in crate::sqlite) fn read_with_blobs(
    conn: &Connection,
    project: &str,
    run: &str,
    after_seq: u64,
    limit: usize,
    disk: Option<&DiskBlobStore>,
) -> Result<Vec<SequencedEvent>> {
    let limit = bound(limit)?;
    // Nothing above i64::MAX can be stored, so there is nothing after it.
    let Ok(after) = i64::try_from(after_seq) else {
        return Ok(Vec::new());
    };
    let mut select = conn.prepare_cached(
        "SELECT seq, type, payload FROM run_events
         WHERE project_id = ?1 AND run_id = ?2 AND seq > ?3 ORDER BY seq LIMIT ?4",
    )?;
    decode_all(
        conn,
        project,
        disk,
        &mut select,
        params![project, run, after, limit],
    )
}

/// The last `count` events, still oldest first. Zero is an empty tail.
pub(super) fn read_events_tail(
    conn: &Connection,
    project: &str,
    run: &str,
    count: usize,
) -> Result<Vec<SequencedEvent>> {
    tail_with_blobs(conn, project, run, count, None)
}

pub(in crate::sqlite) fn tail_with_blobs(
    conn: &Connection,
    project: &str,
    run: &str,
    count: usize,
    disk: Option<&DiskBlobStore>,
) -> Result<Vec<SequencedEvent>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let count = bound(count)?;
    let mut select = conn.prepare_cached(
        "SELECT seq, type, payload FROM run_events
         WHERE project_id = ?1 AND run_id = ?2 ORDER BY seq DESC LIMIT ?3",
    )?;
    let mut tail = decode_all(
        conn,
        project,
        disk,
        &mut select,
        params![project, run, count],
    )?;
    tail.reverse();
    Ok(tail)
}

/// Every recorded loss of the run, by start. Not paged: a run has few gaps.
pub(super) fn read_event_gaps(
    conn: &Connection,
    project: &str,
    run: &str,
) -> Result<Vec<EventGap>> {
    let mut select = conn.prepare_cached(
        "SELECT after_seq, dropped FROM run_event_gaps
         WHERE project_id = ?1 AND run_id = ?2 ORDER BY after_seq",
    )?;
    decode_gaps(select.query(params![project, run])?)
}

/// Reads at most `limit` gaps, ordered by start. Start with `None` and pass
/// the last row's `after_seq` as the next exclusive cursor. A short page
/// ends the scan. Zero requests no rows. Keep all pages on one snapshot.
#[allow(
    dead_code,
    reason = "the bounded gap reader has no production caller yet"
)]
fn read_event_gap_page(
    conn: &Connection,
    project: &str,
    run: &str,
    after: Option<u64>,
    limit: usize,
) -> Result<Vec<EventGap>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let limit = bound(limit)?;
    if let Some(after) = after {
        let Ok(after) = i64::try_from(after) else {
            return Ok(Vec::new());
        };
        let mut select = conn.prepare_cached(
            "SELECT after_seq, dropped FROM run_event_gaps
             WHERE project_id = ?1 AND run_id = ?2 AND after_seq > ?3
             ORDER BY after_seq LIMIT ?4",
        )?;
        return decode_gaps(select.query(params![project, run, after, limit])?);
    }
    let mut select = conn.prepare_cached(
        "SELECT after_seq, dropped FROM run_event_gaps
         WHERE project_id = ?1 AND run_id = ?2 ORDER BY after_seq LIMIT ?3",
    )?;
    decode_gaps(select.query(params![project, run, limit])?)
}

fn decode_gaps(mut rows: rusqlite::Rows<'_>) -> Result<Vec<EventGap>> {
    let mut gaps = Vec::new();
    while let Some(row) = rows.next()? {
        gaps.push(EventGap {
            after_seq: unsigned(row.get(0)?, "gap start")?,
            dropped: unsigned(row.get(1)?, "gap count")?,
        });
    }
    Ok(gaps)
}

/// The one fence an event append shares with the other lease-bound calls
/// (`storage::v2::leases::Leases::check`): a missing or inactive lease, another
/// lineage or epoch, or a task principal that is not the holder are one refusal.
fn check_lease(
    tx: &Transaction<'_>,
    caller: &Caller,
    run: &str,
    lineage: &str,
    epoch: u64,
) -> Result<()> {
    let lease = tx
        .query_row(
            "SELECT task_id, lineage, epoch FROM leases
             WHERE project_id = ?1 AND run_id = ?2 AND state = 'active'",
            params![caller.project, run],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((task, held_lineage, held_epoch)) = lease else {
        return Err(StoreError::StaleEpoch.into());
    };
    let held_epoch = unsigned(held_epoch, "lease epoch")?;
    let current: String = tx
        .query_row(
            "SELECT value FROM daemon_config WHERE key = 'lineage'",
            [],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| EventsError::Corrupt("the database holds no lineage".into()))?;
    if lineage != current || held_lineage != lineage || held_epoch != epoch {
        return Err(StoreError::StaleEpoch.into());
    }
    if let Principal::Task {
        task: named,
        run: named_run,
        lineage: named_lineage,
        epoch: named_epoch,
        ..
    } = &caller.principal
        && (named != &task
            || named_run != run
            || named_lineage != &held_lineage
            || *named_epoch != held_epoch)
    {
        return Err(StoreError::StaleEpoch.into());
    }
    Ok(())
}

fn encode(event: &RunEvent) -> Result<(i64, &'static str, String)> {
    let payload = serde_json::to_string(event)
        .map_err(|e| invalid(&format!("event cannot be stored as JSON: {e}")))?;
    let at = event_at(event);
    Ok((at, event.event_type.as_str(), payload))
}

const BLOB_TAG: &str = "orch.event.blob.v1";

fn stored_payload(
    tx: &Transaction<'_>,
    project: &str,
    payload: &str,
    at: i64,
    disk: Option<&DiskBlobStore>,
) -> Result<String> {
    if placement(payload.as_bytes()) == Placement::Inline {
        return Ok(payload.to_owned());
    }
    let disk =
        disk.ok_or_else(|| EventsError::Corrupt("oversized event requires the blob store".into()))?;
    // Publish and sync before any row can reference the hash. Rollback may leave
    // an unreferenced file; deletion belongs to reference-aware maintenance.
    let hash = disk.put(payload.as_bytes())?.to_string();
    let changed = tx.execute(
        "INSERT INTO blobs (project_id,sha256,size,storage_location,created_at,unreferenced_since)
         VALUES (?1,?2,?3,'disk',?4,NULL)
         ON CONFLICT(project_id,sha256) DO UPDATE SET unreferenced_since=NULL
         WHERE blobs.size=excluded.size AND blobs.storage_location=excluded.storage_location",
        params![project, hash, payload.len() as i64, at],
    )?;
    if changed != 1 {
        return Err(EventsError::Corrupt(
            "event blob metadata disagrees with its bytes".into(),
        ));
    }
    serde_json::to_string(&[BLOB_TAG, &hash]).map_err(|error| invalid(&error.to_string()))
}

fn load_payload(
    conn: &Connection,
    project: &str,
    payload: &str,
    disk: Option<&DiskBlobStore>,
) -> Result<String> {
    let value: serde_json::Value = serde_json::from_str(payload)
        .map_err(|error| EventsError::Corrupt(format!("invalid event JSON: {error}")))?;
    // Historical objects (even oversized ones) retain the legacy decoder.
    // Marker-like values inside data can never select a blob.
    if value.is_object() {
        return Ok(payload.to_owned());
    }
    let hash = blob_reference(&value)?;
    let size = blob_size(conn, project, &hash)?;
    let bytes = disk
        .ok_or_else(|| EventsError::Corrupt("event reference requires the blob store".into()))?
        .get(&hash)?;
    if bytes.len() as u64 != size {
        return Err(EventsError::Corrupt(
            "event blob size disagrees with metadata".into(),
        ));
    }
    String::from_utf8(bytes).map_err(|_| EventsError::Corrupt("event blob is not UTF-8".into()))
}

fn blob_reference(value: &serde_json::Value) -> Result<BlobHash> {
    let reference = value
        .as_array()
        .filter(|items| items.len() == 2)
        .filter(|items| items[0].as_str() == Some(BLOB_TAG))
        .and_then(|items| items[1].as_str())
        .ok_or_else(|| EventsError::Corrupt("invalid event blob reference".into()))?;
    Ok(reference.parse::<BlobHash>().map_err(BlobError::from)?)
}

fn blob_size(conn: &Connection, project: &str, hash: &BlobHash) -> Result<u64> {
    let metadata: Option<(i64, String)> = conn
        .query_row(
            "SELECT size,storage_location FROM blobs WHERE project_id=?1 AND sha256=?2",
            params![project, hash.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let (size, location) =
        metadata.ok_or_else(|| EventsError::Corrupt("event blob metadata is missing".into()))?;
    if size < 0 || location != "disk" {
        return Err(EventsError::Corrupt(
            "event blob metadata is invalid".into(),
        ));
    }
    Ok(size as u64)
}

fn decode_all(
    conn: &Connection,
    project: &str,
    disk: Option<&DiskBlobStore>,
    select: &mut rusqlite::CachedStatement<'_>,
    params: impl rusqlite::Params,
) -> Result<Vec<SequencedEvent>> {
    let rows = select.query_map(params, |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })?;
    let mut events = Vec::new();
    for row in rows {
        let (seq, kind, payload) = row?;
        events.push(decode_one(conn, project, disk, seq, &kind, &payload)?);
    }
    Ok(events)
}

/// Same single-row decoder for normal event reads and locked completion.
pub(in crate::sqlite) fn decode_one(
    conn: &Connection,
    project: &str,
    disk: Option<&DiskBlobStore>,
    seq: i64,
    kind: &str,
    payload: &str,
) -> Result<SequencedEvent> {
    let seq = unsigned(seq, "event sequence")?;
    let payload = load_payload(conn, project, payload, disk)?;
    decode_payload(seq, kind, &payload)
}

fn decode_payload(seq: u64, kind: &str, payload: &str) -> Result<SequencedEvent> {
    let event: RunEvent = serde_json::from_str(payload)
        .map_err(|e| EventsError::Corrupt(format!("event {seq}: payload is not an event: {e}")))?;
    if kind.parse::<RunEventType>() != Ok(event.event_type) {
        return Err(EventsError::Corrupt(format!(
            "event {seq}: type column {kind:?} disagrees with its payload"
        )));
    }
    Ok(SequencedEvent { seq, event })
}

pub(in crate::sqlite) fn event_at(event: &RunEvent) -> i64 {
    event
        .timestamp
        .parse::<jiff::Timestamp>()
        .map_or(0, |t| t.as_millisecond())
}

fn unsigned(value: i64, what: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| EventsError::Corrupt(format!("{what} is negative")))
}

#[cfg(test)]
mod tests;

mod adapter;
#[allow(
    dead_code,
    reason = "custody awaits signed collector and release composition"
)]
mod custody;
pub(in crate::sqlite) mod producer;
pub(in crate::sqlite) mod retention;
#[allow(
    dead_code,
    reason = "the bounded tail awaits its first authorized consumer"
)]
pub(in crate::sqlite) mod tail_bytes;

pub(super) use adapter::execution;
pub use custody::{CustodyClaim, CustodyOwner, RefusedRows};
pub use producer::{
    EventBatch, EventProducer, EventProducerOptions, ProducerHeld, Rejected, Submission,
    SubmitFailure, TransactionReport,
};
