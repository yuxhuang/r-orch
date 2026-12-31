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
//! a tagged blob reference. A new event has its secret values masked in `data`
//! (`storage::redact`) before it is encoded and sized: custody and the producer
//! hold it as a `MaskedEvent`, and the unit-of-work append masks as it encodes.
//! An imported event is kept as it was. Reads return the original timestamp
//! string and the stored data.
//! `type` repeats the event type for queries and is checked against the payload
//! on every read.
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
use crate::storage::redact::redact_event;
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
    let event = redact_event(event);
    let payload = serde_json::to_string(&event)
        .map_err(|e| invalid(&format!("event cannot be stored as JSON: {e}")))?;
    let at = event_at(&event);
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
pub use custody::{CustodyClaim, CustodyOwner, CustodyTail, RefusedRows, StopReport};
pub use encoded::MaskedEvent;
pub use producer::{
    EventBatch, EventProducer, EventProducerOptions, ProducerHeld, Rejected, Submission,
    SubmitFailure, TransactionReport,
};

#[cfg(test)]
mod masking_tests {
    //! Secret values in new run events, on the real storage. Every value here is
    //! invented.

    use super::encoded::masked_events;
    use super::producer::{accounted_bytes, encoded_events};
    use super::*;
    use crate::data_dir::{DataDir, Holder, LockKind};
    use crate::import::{ImportBatch, ImportEvent, ImportEventBatch, ImportRow};
    use crate::sqlite::{
        ConnectionRole, SqliteStorage, StorageOptions, Synchronous, migrations, open_connection,
    };
    use orch_core::store::leases::{ClaimOutcome, Lease, NewLease};
    use orch_core::store::{ConfigEntry, Entity, Lane, Storage, StorageExt};
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    const INLINE: usize = crate::blob::INLINE_TEXT_MAX_BYTES;

    fn caller() -> Caller {
        Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    fn row(seq: u64, data: Value) -> SequencedEvent {
        SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: "2026-01-01T00:00:00Z".into(),
                event_type: RunEventType::AgentOutput,
                data,
            },
        }
    }

    /// A new database of its own with one leased run.
    fn fixture(kind: LockKind) -> (tempfile::TempDir, Arc<DataDir>, Lease) {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrations::migrate(&data, &mut conn).unwrap();
        let tx = conn.transaction().unwrap();
        let outcome = crate::sqlite::leases::claim_lease(
            &tx,
            &caller(),
            &NewLease {
                task: "task".into(),
                agent: "agent".into(),
                run: "run".into(),
            },
            0,
        )
        .unwrap();
        let ClaimOutcome::Granted(lease) = outcome else {
            panic!("the run was not leased")
        };
        tx.commit().unwrap();
        drop(conn);
        (root, Arc::new(data), lease)
    }

    fn batch(lease: &Lease, events: Vec<SequencedEvent>) -> EventBatch {
        EventBatch {
            caller: caller(),
            run: lease.run.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
            events: events.into_iter().map(MaskedEvent::mask).collect(),
        }
    }

    async fn append(
        storage: &SqliteStorage,
        lease: &Lease,
        events: Vec<SequencedEvent>,
    ) -> AppendResult {
        let lease = lease.clone();
        storage
            .transaction(caller(), Lane::Events, move |unit| {
                unit.append_events(&lease.run, &lease.lineage, lease.epoch, &events)
            })
            .await
            .unwrap()
    }

    /// Each stored row as `(seq, the column)`, and the sizes of the blobs.
    fn stored(data: &DataDir) -> (Vec<(i64, String)>, Vec<i64>) {
        let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let rows = conn
            .prepare("SELECT seq, payload FROM run_events ORDER BY seq")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let blobs = conn
            .prepare("SELECT size FROM blobs ORDER BY size")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        (rows, blobs)
    }

    fn secret_data() -> Value {
        json!({
            "password": "made-up-value-0001",
            "text": "run with API_KEY=made-up-value-0002 now",
        })
    }

    fn masked_data() -> Value {
        json!({"password": "[redacted]", "text": "run with API_KEY=[redacted] now"})
    }

    fn assert_masked(data: &DataDir) {
        let (rows, _) = stored(data);
        assert_eq!(rows.len(), 1);
        assert!(!rows[0].1.contains("made-up"), "stored: {}", rows[0].1);
        let event: RunEvent = serde_json::from_str(&rows[0].1).unwrap();
        assert_eq!(event.data, masked_data());
    }

    #[tokio::test]
    async fn a_direct_append_stores_a_new_event_masked() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        append(&storage, &lease, vec![row(1, secret_data())]).await;
        storage.close().await.unwrap();
        assert_masked(&data);
    }

    #[tokio::test]
    async fn the_producer_stores_a_new_event_masked() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let producer = EventProducer::new(storage.clone(), EventProducerOptions::default());
        let submission = producer
            .submit(batch(&lease, vec![row(1, secret_data())]))
            .unwrap();
        submission.await.unwrap();
        producer.close().await;
        storage.close().await.unwrap();
        assert_masked(&data);
    }

    #[tokio::test]
    async fn custody_stores_a_new_event_masked() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let mut claim = storage
            .custody_owner()
            .unwrap()
            .claim(&caller(), &lease, 0)
            .unwrap();
        assert_eq!(claim.number(), Some(1));
        claim.rows(vec![row(1, secret_data())]).unwrap();
        claim.settled().await.unwrap();
        storage.close().await.unwrap();
        assert_masked(&data);
    }

    /// Custody cuts its batches by the stored size. This event is over one
    /// custody batch as it was handed over and far under it as it is stored.
    #[tokio::test]
    async fn custody_counts_the_masked_bytes() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let mut claim = storage
            .custody_owner()
            .unwrap()
            .claim(&caller(), &lease, 0)
            .unwrap();
        assert_eq!(claim.number(), Some(1));
        let long = "m".repeat(5 * 1024 * 1024);
        let masked = masked_events();
        claim
            .rows(vec![row(1, json!({ "password": long }))])
            .unwrap();
        claim.settled().await.unwrap();
        assert_eq!(masked_events() - masked, 1, "sized and submitted as one");
        storage.close().await.unwrap();
        let (rows, blobs) = stored(&data);
        assert_eq!(rows.len(), 1, "the event became a gap");
        assert!(rows[0].1.contains("[redacted]"));
        assert_eq!(blobs, Vec::<i64>::new());
    }

    /// An event whose stored form is exactly `masked` bytes, with a secret of
    /// `secret` characters, and that stored form.
    fn sized(secret: usize, masked: usize) -> (SequencedEvent, String) {
        let data =
            |password: &str, pad: usize| json!({"password": password, "pad": "x".repeat(pad)});
        let base = serde_json::to_string(&row(1, data("[redacted]", 0)).event)
            .unwrap()
            .len();
        let pad = masked - base;
        let stored = serde_json::to_string(&row(1, data("[redacted]", pad)).event).unwrap();
        assert_eq!(stored.len(), masked);
        (row(1, data(&"m".repeat(secret), pad)), stored)
    }

    /// A long secret shrinks a blob-sized event into the row, and a short one
    /// grows a row-sized event into a blob. Placement, the blob's size and the
    /// producer's byte count all follow the stored form.
    #[tokio::test]
    async fn stored_and_counted_bytes_agree_across_the_inline_bound() {
        for (secret, masked) in [(200, INLINE), (1, INLINE + 1)] {
            let (event, expected) = sized(secret, masked);
            let raw = serde_json::to_string(&event.event).unwrap().len();
            assert_ne!(raw > INLINE, masked > INLINE, "the case does not cross");

            let (_root, data, lease) = fixture(LockKind::Daemon);
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            let batch = batch(&lease, vec![event]);
            // Room for the stored form and not one byte more.
            let counted = batch.fixed_bytes() + masked;
            assert_eq!(accounted_bytes(&batch), counted);
            let producer = EventProducer::new(
                storage.clone(),
                EventProducerOptions {
                    byte_limit: counted - 1,
                    ..EventProducerOptions::default()
                },
            );
            assert!(matches!(
                producer.submit(batch.clone()),
                Err(Rejected::TooLarge(_))
            ));
            producer.close().await;
            storage.close().await.unwrap();

            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            let producer = EventProducer::new(
                storage.clone(),
                EventProducerOptions {
                    byte_limit: counted,
                    ..EventProducerOptions::default()
                },
            );
            let receipt = producer
                .submit(batch)
                .expect("the stored form fits")
                .await
                .unwrap();
            assert_eq!(receipt.stored, 1);
            producer.close().await;
            storage.close().await.unwrap();

            let (rows, blobs) = stored(&data);
            if masked > INLINE {
                assert_eq!(blobs, [masked as i64]);
                assert!(rows[0].1.starts_with('['), "not a blob reference");
            } else {
                assert_eq!(blobs, Vec::<i64>::new());
                assert_eq!(rows[0].1, expected);
            }
        }
    }

    #[tokio::test]
    async fn a_replayed_event_is_skipped_and_the_masked_bytes_stay() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let (inline, _) = sized(200, INLINE);
        let (mut blob, _) = sized(1, INLINE + 1);
        blob.seq = 2;
        let first = append(&storage, &lease, vec![inline.clone(), blob.clone()]).await;
        assert_eq!((first.stored, first.skipped), (2, 0));
        let before = stored(&data);
        assert!(!before.0[0].1.contains("mmmm"));
        assert_eq!(before.1, [(INLINE + 1) as i64]);

        let again = append(&storage, &lease, vec![inline.clone(), blob.clone()]).await;
        assert_eq!((again.stored, again.skipped), (0, 2));
        let producer = EventProducer::new(storage.clone(), EventProducerOptions::default());
        let replay = producer
            .submit(batch(&lease, vec![inline, blob]))
            .unwrap()
            .await
            .unwrap();
        assert_eq!((replay.stored, replay.skipped), (0, 2));
        producer.close().await;
        storage.close().await.unwrap();
        assert_eq!(stored(&data), before);
    }

    #[test]
    fn a_clean_event_keeps_its_allocations_when_it_is_prepared() {
        let clean = row(1, json!({"text": "nothing to hide"}));
        let held = clean.event.data["text"].as_str().unwrap().as_ptr();
        let prepared = MaskedEvent::mask(clean);
        assert_eq!(prepared.event.data["text"].as_str().unwrap().as_ptr(), held);
        let prepared = MaskedEvent::mask(row(2, secret_data()));
        assert_eq!((prepared.seq, &prepared.event.data), (2, &masked_data()));
    }

    /// A row that masking shrinks from 1 MiB, then a large one with nothing to
    /// mask.
    fn shrinking_then_large(lease: &Lease) -> EventBatch {
        let long = "m".repeat(1024 * 1024);
        let pad = "x".repeat(1024 * 1024);
        batch(
            lease,
            vec![
                row(1, json!({ "password": long })),
                row(2, json!({ "pad": pad })),
            ],
        )
    }

    /// Where the events of that batch and their strings are.
    fn allocations(batch: &EventBatch) -> (*const MaskedEvent, *const u8, *const u8) {
        let text = |index: usize, name: &str| {
            let data = &batch.events[index].event.data;
            data[name].as_str().unwrap().as_ptr()
        };
        (batch.events.as_ptr(), text(0, "password"), text(1, "pad"))
    }

    /// The free bytes reach into a long string with nothing to mask, well past
    /// the timestamp. The length found at preparation refuses it, so no
    /// encoding starts and the string is not scanned.
    #[tokio::test]
    async fn a_long_text_past_the_free_bytes_is_refused_before_any_encoding() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let pad = "x".repeat(1024 * 1024);
        let prepared = batch(&lease, vec![row(1, json!({ "pad": pad }))]);
        let whole = serde_json::to_string(&prepared.events[0].event).unwrap();
        // Everything before the string fits, and eight bytes of it.
        let free = whole.find("xxxxxxxx").unwrap() + 8;
        assert!(whole[..free].contains(&prepared.events[0].event.timestamp));
        let producer = EventProducer::new(
            storage.clone(),
            EventProducerOptions {
                byte_limit: prepared.fixed_bytes() + free,
                ..EventProducerOptions::default()
            },
        );
        let encoded = encoded_events();
        let Err(Rejected::TooLarge(_)) = producer.submit(prepared) else {
            panic!("the string cannot fit")
        };
        assert_eq!(encoded_events(), encoded, "an encoding was started");
        assert_eq!(producer.retained(), (0, 0, 0));
        producer.close().await;
        storage.close().await.unwrap();
    }

    /// The free bytes hold the shrunk row and not the large one beside it. No
    /// event is encoded, and the batch comes back as it was prepared.
    #[tokio::test]
    async fn a_batch_that_can_never_fit_or_finds_intake_closed_comes_back_as_prepared() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let prepared = shrinking_then_large(&lease);
        let first = serde_json::to_string(&prepared.events[0].event)
            .unwrap()
            .len();
        let producer = EventProducer::new(
            storage.clone(),
            EventProducerOptions {
                byte_limit: prepared.fixed_bytes() + first + 16,
                ..EventProducerOptions::default()
            },
        );
        let held = allocations(&prepared);
        let (masked, encoded) = (masked_events(), encoded_events());
        let Err(Rejected::TooLarge(returned)) = producer.submit(prepared) else {
            panic!("the large row cannot fit")
        };
        assert_eq!(encoded_events(), encoded, "refused by its lengths");
        assert_eq!(allocations(&returned), held);
        assert_eq!(producer.retained(), (0, 0, 0));

        assert!(
            producer
                .close_by(Instant::now() + Duration::from_secs(20))
                .await
        );
        let Err(Rejected::Closed(returned, _)) = producer.submit(*returned) else {
            panic!("intake is closed")
        };
        assert_eq!(allocations(&returned), held);
        assert_eq!(masked_events(), masked, "submission does not mask");
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_full_refusal_comes_back_as_prepared_and_is_admitted_later() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let lead = batch(&lease, vec![]);
        let prepared = shrinking_then_large(&lease);
        let producer = EventProducer::new(
            storage.clone(),
            EventProducerOptions {
                byte_limit: accounted_bytes(&lead) + accounted_bytes(&prepared) - 1,
                ..EventProducerOptions::default()
            },
        );
        let held = allocations(&prepared);
        let masked = masked_events();
        // Nothing is awaited between the two, so the lead is still charged.
        let lead = producer.submit(lead).unwrap();
        let Err(Rejected::Full(returned)) = producer.submit(prepared) else {
            panic!("one byte short beside the lead")
        };
        assert_eq!(allocations(&returned), held);
        lead.await.unwrap();
        let receipt = producer.submit(*returned).unwrap().await.unwrap();
        assert_eq!(receipt.stored, 2);
        assert_eq!(masked_events(), masked, "submission does not mask");
        producer.close().await;
        storage.close().await.unwrap();
        let (rows, _) = stored(&data);
        assert!(!rows[0].1.contains("mmmm"));
    }

    fn blob_root(data: &DataDir) -> std::path::PathBuf {
        data.database_path().parent().unwrap().join("blobs")
    }

    /// The files under the blob store.
    fn blob_files(data: &DataDir) -> usize {
        fn count(directory: &std::path::Path) -> usize {
            std::fs::read_dir(directory)
                .unwrap()
                .map(|entry| {
                    let path = entry.unwrap().path();
                    if path.is_dir() { count(&path) } else { 1 }
                })
                .sum()
        }
        count(&blob_root(data))
    }

    /// The whole blob is the masked event, and another body under its number
    /// changes nothing and publishes nothing, through either writer.
    #[tokio::test]
    async fn a_changed_replay_keeps_the_masked_blob_and_publishes_no_other() {
        let (_root, data, lease) = fixture(LockKind::Daemon);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let body = |password: &str, pad: &str| {
            row(1, json!({"password": password, "pad": pad.repeat(INLINE)}))
        };
        let expected = body("[redacted]", "x");
        append(&storage, &lease, vec![body("made-up-value-0001", "x")]).await;

        let before = (stored(&data), blob_files(&data));
        let tag: [String; 2] = serde_json::from_str(&before.0.0[0].1).unwrap();
        let hash = &tag[1];
        let blob = blob_root(&data)
            .join("sha256")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(hash);
        let bytes = serde_json::to_vec(&expected.event).unwrap();
        assert_eq!(std::fs::read(&blob).unwrap(), bytes);

        let changed = body("made-up-value-0003", "y");
        let again = append(&storage, &lease, vec![changed.clone()]).await;
        assert_eq!((again.stored, again.skipped), (0, 1));
        let producer = EventProducer::new(storage.clone(), EventProducerOptions::default());
        let replay = producer
            .submit(batch(&lease, vec![changed]))
            .unwrap()
            .await
            .unwrap();
        assert_eq!((replay.stored, replay.skipped), (0, 1));
        producer.close().await;

        let snapshot = storage.read(caller()).await.unwrap();
        let read = snapshot.read_events(&lease.run, 0, 10).await.unwrap();
        assert_eq!(read, [expected]);
        drop(snapshot);
        storage.close().await.unwrap();
        assert_eq!((stored(&data), blob_files(&data)), before);
        assert_eq!(std::fs::read(&blob).unwrap(), bytes);
    }

    /// The importer keeps the 1.0 bytes, and reads them back as equal.
    #[tokio::test]
    async fn an_imported_event_stays_verbatim() {
        let (_root, data, _) = fixture(LockKind::Import);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        storage
            .import_batch(
                caller(),
                ImportBatch {
                    source: "/synthetic".into(),
                    rows: vec![ImportRow {
                        _custody: None,
                        entity: Entity::Config(ConfigEntry {
                            key: "synthetic".into(),
                            value: "true".into(),
                        }),
                        source_sha256: "a".repeat(64),
                        run: None,
                        task_source: None,
                    }],
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
        let event = row(1, secret_data()).event;
        for check_only in [false, true] {
            storage
                .import_events(
                    caller(),
                    ImportEventBatch {
                        source: "/synthetic".into(),
                        run: "run_imported".into(),
                        sha256: "b".repeat(64),
                        offset: 0,
                        items: vec![ImportEvent::Event {
                            line: 1,
                            value: event.clone(),
                        }],
                        eof: true,
                    },
                    check_only,
                )
                .await
                .unwrap()
                .result
                .unwrap();
        }
        storage.close().await.unwrap();
        let (rows, _) = stored(&data);
        assert_eq!(rows, [(1, serde_json::to_string(&event).unwrap())]);
    }
}
