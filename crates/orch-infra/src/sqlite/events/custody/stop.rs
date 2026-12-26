//! The custody side of the ordered stop and of the start after it (R139, v3 §5).
//! Disabled with custody: nothing calls either entry.
//!
//! Once the writer has ended, a number this process gave that has neither an
//! event row nor a gap row is proven missing, whatever custody still believed
//! about it. Without that end, or without a read of the run's rows, nothing is
//! proven: the run is named and no range of it is published.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use rusqlite::{Connection, params};
use tokio::sync::oneshot;

use super::{Custody, Span, settlement, stale};
use crate::data_dir::DataDir;
use crate::data_dir::stop_record::{self, Step, StopRange, StopRecord, StopRecordError};
use crate::sqlite::events::producer::EventProducer;
use crate::sqlite::writer::WriterEnded;
use crate::sqlite::{
    ConnectionHandle, ConnectionRole, Result, SqliteError, SqliteStorage, Synchronous,
    open_connection,
};

/// The numbers of one claim that this process gave.
#[derive(Clone)]
struct Given {
    project: String,
    run: String,
    lineage: String,
    span: Span,
}

impl Given {
    fn name(&self) -> (String, String) {
        (self.project.clone(), self.run.clone())
    }
}

/// What one stop did, for the stop report.
#[derive(Debug, Default)]
pub(super) struct StopReport {
    /// The ranges this stop published.
    pub(super) recorded: Vec<StopRange>,
    /// `(project, run)` with numbers neither known committed nor recorded.
    pub(super) unrecorded: BTreeSet<(String, String)>,
    /// The first reason for an unrecorded run.
    pub(super) cause: Option<String>,
    /// Stored records that publication removed as unusable.
    pub(super) replaced: usize,
    /// Every storage worker was joined within the bound.
    pub(super) closed: bool,
}

impl StopReport {
    fn lose(&mut self, run: (String, String), cause: &dyn std::fmt::Display) {
        self.unrecorded.insert(run);
        self.cause.get_or_insert_with(|| cause.to_string());
    }

    fn lose_all(given: &[Given], cause: &dyn std::fmt::Display) -> Self {
        let mut report = Self::default();
        for claim in given {
            report.lose(claim.name(), cause);
        }
        report
    }
}

impl Custody {
    /// No number is given after this. Returns what was given and may still be
    /// without a row: a committed release has already covered every number.
    fn stop_numbering(&mut self) -> Option<Given> {
        self.stopped = true;
        if self.ended || self.high == self.base {
            return None;
        }
        Some(Given {
            project: self.claim.caller.project.clone(),
            run: self.claim.lease.run.clone(),
            lineage: self.claim.lease.lineage.clone(),
            span: Span {
                first: self.base + 1,
                last: self.high,
            },
        })
    }
}

/// The ordered stop: exports are sealed, numbering stops, the producer drains
/// until `drain`, the writer ends, the proven-missing ranges are published, and
/// only then are the readers and the directory lock given up. Returns by
/// `bound`; a repeated stop publishes what an earlier one could not.
pub(super) async fn stop(
    storage: &SqliteStorage,
    producer: &EventProducer,
    claims: &mut [Custody],
    data: Arc<DataDir>,
    drain: Instant,
    bound: Instant,
) -> StopReport {
    let unfaulted = Arc::new(|_| Ok(()));
    stop_with(storage, producer, claims, data, drain, bound, unfaulted).await
}

/// What runs before each step of the publication; a test fails or holds one there.
pub(super) type BeforeStep = Arc<dyn Fn(Step) -> std::io::Result<()> + Send + Sync>;

pub(super) async fn stop_with(
    storage: &SqliteStorage,
    producer: &EventProducer,
    claims: &mut [Custody],
    data: Arc<DataDir>,
    drain: Instant,
    bound: Instant,
    before: BeforeStep,
) -> StopReport {
    storage.seal_exports();
    let given: Vec<Given> = claims
        .iter_mut()
        .filter_map(Custody::stop_numbering)
        .collect();
    producer.close_by(drain).await;
    let mut report = match storage.end_writer_by(drain, bound).await {
        None => StopReport::lose_all(&given, &"the writer did not end by the stop bound"),
        Some(ended) => {
            let publication = publication(storage, data, given.clone(), ended, before, bound);
            publication.await.unwrap_or_else(|| {
                StopReport::lose_all(&given, &"the publication gave no answer by the stop bound")
            })
        }
    };
    report.closed = storage.close_by(bound).await;
    report
}

/// Publishes on a thread of its own, so that a full blocking pool does not cost
/// the record. `None`: no answer by `bound`. A publication that has started goes
/// on and keeps its turn; it holds only numbers already proven missing.
async fn publication(
    storage: &SqliteStorage,
    data: Arc<DataDir>,
    given: Vec<Given>,
    ended: WriterEnded,
    before: BeforeStep,
    bound: Instant,
) -> Option<StopReport> {
    let turn = storage.stop_record_turn(bound).await?;
    let (reads, (answer, answered)) = (storage.clone(), oneshot::channel());
    std::thread::Builder::new()
        .name("orch-stop-record".into())
        .spawn(move || {
            let _turn = turn;
            let _ = answer.send(publish(&reads, &data, &given, ended, &*before));
        })
        .ok()?;
    tokio::time::timeout_at(bound.into(), answered)
        .await
        .ok()?
        .ok()
}

fn publish(
    storage: &SqliteStorage,
    data: &DataDir,
    given: &[Given],
    _ended: WriterEnded,
    before: &(dyn Fn(Step) -> std::io::Result<()> + Send + Sync),
) -> StopReport {
    if given.is_empty() {
        return StopReport::default();
    }
    let opened = storage
        .stop_reader(data)
        .and_then(|conn| Ok((lineage(&conn)?, conn)));
    let (lineage, conn) = match opened {
        Ok(opened) => opened,
        Err(error) => return StopReport::lose_all(given, &error),
    };
    let mut report = StopReport::default();
    let mut ranges = Vec::new();
    for claim in given {
        match proven(&conn, &lineage, claim) {
            Ok(found) => ranges.extend(found),
            Err(error) => report.lose(claim.name(), &error),
        }
    }
    match stop_record::publish_with(data.root(), &lineage, ranges.clone(), before) {
        Ok(published) => {
            report.replaced = published.replaced;
            report.recorded = ranges;
        }
        Err(error) => {
            for range in ranges {
                report.lose((range.project, range.run), &error);
            }
        }
    }
    report
}

fn proven(conn: &Connection, lineage: &str, claim: &Given) -> Result<Vec<StopRange>> {
    if claim.lineage != lineage {
        return Err(stale());
    }
    absent(conn, &claim.project, &claim.run, claim.span)?
        .into_iter()
        .map(|span| {
            let range = StopRange {
                project: claim.project.clone(),
                run: claim.run.clone(),
                first: span.first,
                last: span.last,
            };
            if !range.valid() {
                return Err(SqliteError::Unrepresentable("stop range".into()));
            }
            Ok(range)
        })
        .collect()
}

fn lineage(conn: &Connection) -> Result<String> {
    Ok(conn.query_row(
        "SELECT value FROM daemon_config WHERE key='lineage'",
        [],
        |row| row.get(0),
    )?)
}

/// The numbers of `within` that have neither an event row nor a gap row.
fn absent(conn: &Connection, project: &str, run: &str, within: Span) -> Result<Vec<Span>> {
    // An event row reads as a gap of its own number, so one ordered walk sees both.
    let mut statement = conn.prepare_cached(
        "SELECT seq - 1, 1 FROM run_events
         WHERE project_id=?1 AND run_id=?2 AND seq BETWEEN ?3 AND ?4
         UNION ALL
         SELECT after_seq, dropped FROM run_event_gaps
         WHERE project_id=?1 AND run_id=?2 AND after_seq < ?4
         ORDER BY 1",
    )?;
    let mut rows = statement.query(params![
        project,
        run,
        within.first as i64,
        within.last as i64
    ])?;
    let mut found = Vec::new();
    let mut next = within.first;
    while next <= within.last
        && let Some(row) = rows.next()?
    {
        let covered = settlement::gap(row.get(0)?, row.get(1)?)?;
        if covered.first > next {
            found.push(Span::new(next, within.last.min(covered.first - 1))?);
        }
        next = next.max(covered.last + 1);
    }
    if next <= within.last {
        found.push(Span::new(next, within.last)?);
    }
    Ok(found)
}

#[derive(Debug, thiserror::Error)]
pub(super) enum RecoverError {
    #[error(transparent)]
    Record(#[from] StopRecordError),
    #[error(transparent)]
    Storage(#[from] SqliteError),
}

/// What a start did with the stop record.
#[derive(Debug)]
pub(super) struct Recovery {
    /// The usable record that was found. Counters resume above its highs too.
    pub(super) record: Option<StopRecord>,
    /// Unusable records and scratch files removed.
    pub(super) removed: usize,
    /// Gap rows this start added.
    pub(super) written: usize,
    /// The record is gone because its rows are durable.
    pub(super) retired: bool,
}

/// The start after a stop, after migrations and before any number is given.
pub(super) fn recover_stop_record(data: &DataDir) -> std::result::Result<Recovery, RecoverError> {
    let mut conn = open_connection(data, ConnectionRole::Writer, Synchronous::Full)?;
    recover(data, &mut conn)
}

pub(super) fn recover(
    data: &DataDir,
    conn: &mut ConnectionHandle<'_>,
) -> std::result::Result<Recovery, RecoverError> {
    let loaded = stop_record::load(data.root(), &lineage(conn)?)?;
    let mut recovery = Recovery {
        record: loaded.record,
        removed: loaded.removed,
        written: 0,
        retired: false,
    };
    let Some(record) = &recovery.record else {
        return Ok(recovery);
    };
    // R139: the record may go only once its rows survive a power loss.
    let full = conn
        .pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
        .map_err(SqliteError::from)?
        == 2;
    recovery.written = cover(conn, record)?;
    // A FULL commit that added a row syncs the log, earlier commits with it. One
    // that added nothing syncs nothing, and the rows it found may come from a
    // weaker commit: they are durable once a checkpoint has copied the whole log.
    recovery.retired = full
        && (recovery.written > 0 || copied_all(data)?)
        && stop_record::retire(data.root(), record)?;
    Ok(recovery)
}

/// Writes the gap rows of a record in one transaction, none over a committed
/// event or an existing gap.
fn cover(conn: &mut ConnectionHandle<'_>, record: &StopRecord) -> Result<usize> {
    let tx = conn.transaction()?;
    let mut written = 0;
    for range in record.ranges() {
        let within = Span::new(range.first, range.last)?;
        for gap in absent(&tx, &range.project, &range.run, within)? {
            super::super::record_event_gap(
                &tx,
                &range.project,
                &range.run,
                gap.first - 1,
                gap.len(),
            )
            .map_err(super::super::execution)?;
            written += 1;
        }
    }
    tx.commit()?;
    Ok(written)
}

/// A passive checkpoint that left no frame of the log uncopied (R137).
fn copied_all(data: &DataDir) -> Result<bool> {
    let conn = open_connection(data, ConnectionRole::Checkpoint, Synchronous::Full)?;
    let (log, copied) =
        conn.wal_checkpoint_v2(Some("main"), rusqlite::wal::CheckpointMode::PASSIVE)?;
    Ok(log >= 0 && log == copied)
}
