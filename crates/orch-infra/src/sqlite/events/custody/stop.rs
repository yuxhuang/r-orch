//! The custody side of the ordered stop and of the start after it (R139, v3 §5).
//! Ordered Stop is still inactive. Recovery is called during validated startup.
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
use crate::data_dir::confined::ConfinedError;
use crate::data_dir::stop_record::{
    self, RetireError, Step, StopRange, StopRecord, StopRecordError,
};
use crate::sqlite::events::producer::EventProducer;
use crate::sqlite::storage::{CloseState, OwnedClose};
use crate::sqlite::writer::WriterEnded;
use crate::sqlite::{
    ConnectionHandle, ConnectionRole, Result, SqliteError, SqliteStorage, Synchronous,
    open_connection,
};

/// The numbers of one claim that this process gave.
#[derive(Clone)]
pub(super) struct Given {
    pub(super) project: String,
    pub(super) run: String,
    lineage: String,
    pub(super) span: Span,
}

impl Given {
    fn name(&self) -> (String, String) {
        (self.project.clone(), self.run.clone())
    }
}

/// What one stop did, for the stop report.
#[derive(Debug)]
pub struct StopReport {
    /// The ranges this stop published.
    pub recorded: Vec<StopRange>,
    /// `(project, run)` with numbers neither known committed nor recorded.
    pub unrecorded: BTreeSet<(String, String)>,
    /// The first reason for an unrecorded run.
    pub cause: Option<String>,
    /// Stored records that publication removed as unusable.
    pub replaced: usize,
    /// Every storage worker was joined cleanly within the bound.
    pub closed: bool,
    /// Typed settlement state of the single owned storage close.
    pub close: CloseState,
    close_handle: Option<OwnedClose>,
}

impl Default for StopReport {
    fn default() -> Self {
        Self {
            recorded: Vec::new(),
            unrecorded: BTreeSet::new(),
            cause: None,
            replaced: 0,
            closed: false,
            close: CloseState::Pending,
            close_handle: None,
        }
    }
}

impl StopReport {
    /// Continue waiting on the same owned storage close that this stop started.
    /// A pending close at the bound can still settle to `Ok(())` once a held
    /// backup or writer finishes; an already-settled failure stays `Err`.
    pub async fn wait_for_close(&mut self) -> std::result::Result<(), String> {
        match &self.close {
            CloseState::Done => return Ok(()),
            CloseState::Failed(error) => return Err(error.clone()),
            CloseState::Pending => {}
        }
        let result = match &mut self.close_handle {
            Some(handle) => handle.wait().await,
            None => Err("SQLite close task did not finish".to_owned()),
        };
        match &result {
            Ok(()) => {
                self.close = CloseState::Done;
                self.closed = true;
            }
            Err(error) => {
                self.close = CloseState::Failed(error.clone());
                self.closed = false;
            }
        }
        result
    }

    pub(super) fn lose(&mut self, run: (String, String), cause: &dyn std::fmt::Display) {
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
    /// No number is given after this. Confirmed coverage survives pruning.
    pub(super) fn stop_numbering(&mut self) -> Option<Given> {
        self.stopped = true;
        self.capture_unconfirmed(1, self.high)
    }

    pub(super) fn capture_unconfirmed(&mut self, first: u64, last: u64) -> Option<Given> {
        let first = first.max(self.covered_through + 1);
        (first <= last).then(|| {
            // Keep this protection even if the producer answers during drain.
            // Publication follows writer end, and reopen has a fresh registry.
            self.stop_captured = true;
            Given {
                project: self.claim.caller.project.clone(),
                run: self.claim.lease.run.clone(),
                lineage: self.claim.lease.lineage.clone(),
                span: Span { first, last },
            }
        })
    }
}

/// Prove overlapping inputs once, without bridging holes between ranges.
fn union(mut given: Vec<Given>) -> Vec<Given> {
    given.sort_by(|a, b| {
        (&a.project, &a.run, &a.lineage, a.span.first).cmp(&(
            &b.project,
            &b.run,
            &b.lineage,
            b.span.first,
        ))
    });
    let mut joined: Vec<Given> = Vec::with_capacity(given.len());
    for next in given {
        if let Some(last) = joined.last_mut()
            && last.project == next.project
            && last.run == next.run
            && last.lineage == next.lineage
            && next.span.first <= last.span.last + 1
        {
            last.span.last = last.span.last.max(next.span.last);
        } else {
            joined.push(next);
        }
    }
    joined
}

/// The ordered stop: exports are sealed, numbering stops, the producer drains
/// until `drain`, the writer ends, the proven-missing ranges are published, and
/// only then are the readers and the directory lock given up. Returns by
/// `bound`; a repeated stop publishes what an earlier one could not.
pub(super) async fn stop(
    storage: &SqliteStorage,
    producer: &EventProducer,
    cutoff: impl FnOnce(&mut StopReport) -> Vec<Given>,
    data: Arc<DataDir>,
    timing: StopTiming,
) -> StopReport {
    let unfaulted = Arc::new(|_| Ok(()));
    stop_with(storage, producer, cutoff, data, timing, unfaulted).await
}

pub(super) struct StopTiming {
    pub(super) drain: Instant,
    pub(super) bound: Instant,
    pub(super) reads_done: Option<(Instant, oneshot::Receiver<()>)>,
}

/// What runs before each step of the publication; a test fails or holds one there.
pub(super) type BeforeStep = Arc<dyn Fn(Step) -> std::io::Result<()> + Send + Sync>;

pub(super) async fn stop_with(
    storage: &SqliteStorage,
    producer: &EventProducer,
    cutoff: impl FnOnce(&mut StopReport) -> Vec<Given>,
    data: Arc<DataDir>,
    timing: StopTiming,
    before: BeforeStep,
) -> StopReport {
    let StopTiming {
        drain,
        bound,
        reads_done,
    } = timing;
    storage.seal_exports();
    let mut refused = StopReport::default();
    let given = union(cutoff(&mut refused));
    producer.close_by(drain).await;
    let mut report = match storage.end_writer_by(drain, bound).await {
        None => StopReport::lose_all(&given, &"the writer did not end by the stop bound"),
        Some(ended) => {
            let publication = publication(storage, data, given.clone(), ended, before, bound);
            match publication.await {
                Some(report) => {
                    if let Some((deadline, signal)) = reads_done {
                        let deadline = deadline.min(bound).into();
                        if matches!(tokio::time::timeout_at(deadline, signal).await, Ok(Err(_))) {
                            tokio::time::sleep_until(deadline).await;
                        }
                    }
                    report
                }
                None => StopReport::lose_all(
                    &given,
                    &"the publication gave no answer by the stop bound",
                ),
            }
        }
    };
    report.unrecorded.extend(refused.unrecorded);
    report.cause = refused.cause.or(report.cause);
    let mut handle = storage.owned_close();
    report.close = handle.wait_by(bound).await;
    report.closed = report.close == CloseState::Done;
    if report.close == CloseState::Pending
        && let Some((operation, step)) = storage.pending_copy()
    {
        tracing::warn!(
            operation,
            step,
            "the stop still waits for an export or a backup, which keeps the data directory locked"
        );
    }
    report.close_handle = Some(handle);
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
            let report = publish(&reads, &data, &given, ended, &*before);
            // A caller that saw publication finish can reopen the directory
            // once the storage closes and it has dropped its own handles.
            drop((reads, data, turn));
            let _ = answer.send(report);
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
    #[error("spool/events-at-stop gap commit failed ({coverage}); the file is unchanged: {error}")]
    Commit {
        coverage: &'static str,
        #[source]
        error: rusqlite::Error,
    },
}

/// What a start did with the stop record.
#[derive(Debug)]
pub(super) struct Recovery {
    /// The usable record that was found. Counters resume above its highs too.
    pub(super) record: Option<StopRecord>,
    /// Unusable records removed.
    pub(super) removed: usize,
    /// Gap rows this start added.
    pub(super) written: usize,
    /// The record is gone because its rows are durable.
    pub(super) retired: bool,
    pub(super) retire_error: Option<stop_record::RetireError>,
}

impl Recovery {
    pub(super) fn record_retirement(
        &mut self,
        result: std::result::Result<bool, RetireError>,
    ) -> std::result::Result<(), RecoverError> {
        match result {
            Ok(retired) => self.retired = retired,
            // Coverage is durable. Ordinary verification I/O can be retried.
            Err(error @ RetireError::Check(StopRecordError::Read(ConfinedError::Io(_))))
            | Err(error @ (RetireError::Unlink(_) | RetireError::SyncDir(_))) => {
                self.retire_error = Some(error);
            }
            Err(RetireError::Check(error)) => return Err(error.into()),
        }
        Ok(())
    }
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
    recover_with(
        data,
        conn,
        #[cfg(test)]
        &RecoveryProbe::default(),
    )
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct RecoveryProbe<'a> {
    pub(super) before_commit: Option<&'a dyn Fn()>,
    pub(super) before_retire: Option<&'a dyn Fn(stop_record::RetireStep) -> std::io::Result<()>>,
    pub(super) lose_commit_answer: bool,
}

pub(super) fn recover_with(
    data: &DataDir,
    conn: &mut ConnectionHandle<'_>,
    #[cfg(test)] probe: &RecoveryProbe<'_>,
) -> std::result::Result<Recovery, RecoverError> {
    let loaded = stop_record::load(data.root(), &lineage(conn)?)?;
    let mut recovery = Recovery {
        record: loaded.record,
        removed: loaded.removed,
        written: 0,
        retired: false,
        retire_error: None,
    };
    let Some(record) = &recovery.record else {
        return Ok(recovery);
    };
    // R139: the record may go only once its rows survive a power loss.
    let full = conn
        .pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
        .map_err(SqliteError::from)?
        == 2;
    let (written, commit) = cover(
        conn,
        record,
        #[cfg(test)]
        probe.before_commit,
    )?;
    #[cfg(test)]
    let commit = commit.and_then(|()| {
        if probe.lose_commit_answer {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                None,
            ));
        }
        Ok(())
    });
    if let Err(error) = commit {
        // A separate connection observes what actually committed. Coverage alone
        // says nothing about syncing, so preserve the replay input on either outcome.
        let coverage = match committed_coverage(data, record) {
            Ok(true) => "gap coverage visible",
            Ok(false) => "gap coverage incomplete",
            Err(_) => "gap coverage could not be checked",
        };
        return Err(RecoverError::Commit { coverage, error });
    }
    recovery.written = written;
    // A FULL commit that added a row syncs the log, earlier commits with it. One
    // that added nothing syncs nothing, and the rows it found may come from a
    // weaker commit: they are durable once a checkpoint has copied the whole log.
    if full && (written > 0 || copied_all(data)?) {
        let retirement = stop_record::retire(
            data.root(),
            record,
            #[cfg(test)]
            probe.before_retire.unwrap_or(&|_| Ok(())),
        );
        recovery.record_retirement(retirement)?;
    }
    Ok(recovery)
}

fn committed_coverage(data: &DataDir, record: &StopRecord) -> Result<bool> {
    let mut conn = open_connection(data, ConnectionRole::Reader, Synchronous::Full)?;
    let snapshot = conn.transaction()?;
    for range in record.ranges() {
        let within = Span::new(range.first, range.last)?;
        if !absent(&snapshot, &range.project, &range.run, within)?.is_empty() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Writes the gap rows of a record in one transaction, none over a committed
/// event or an existing gap.
fn cover(
    conn: &mut ConnectionHandle<'_>,
    record: &StopRecord,
    #[cfg(test)] before_commit: Option<&dyn Fn()>,
) -> Result<(usize, rusqlite::Result<()>)> {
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
    #[cfg(test)]
    if let Some(before_commit) = before_commit {
        before_commit();
    }
    Ok((written, tx.commit()))
}

/// A passive checkpoint that left no frame of the log uncopied (R137).
fn copied_all(data: &DataDir) -> Result<bool> {
    let conn = open_connection(data, ConnectionRole::Checkpoint, Synchronous::Full)?;
    let (log, copied) =
        conn.wal_checkpoint_v2(Some("main"), rusqlite::wal::CheckpointMode::PASSIVE)?;
    Ok(log >= 0 && log == copied)
}

impl SqliteStorage {
    /// Recover gaps during validated startup before sessions or event numbering.
    /// Returns the counts of gap rows written and unusable records removed.
    pub async fn recover_startup_event_gaps(
        data: Arc<DataDir>,
    ) -> orch_core::error::Result<(usize, usize)> {
        tokio::task::spawn_blocking(move || {
            let recovery = recover_stop_record(&data).map_err(|error| {
                orch_core::Error::other(format!("stop record recovery: {error}"))
            })?;
            if let Some(error) = recovery.retire_error {
                tracing::warn!(%error, "could not finish retiring the stop record");
            } else if recovery.record.is_some() && !recovery.retired {
                tracing::warn!("stop record retirement deferred");
            }
            Ok((recovery.written, recovery.removed))
        })
        .await
        .map_err(|error| {
            orch_core::Error::other(format!("stop record recovery worker ended: {error}"))
        })?
    }

    /// Apply the existing Stop recovery to a reopened synthetic data directory.
    #[cfg(feature = "test-support")]
    pub fn recover_custody_stop_for_test(data: &DataDir) -> std::result::Result<(), String> {
        recover_stop_record(data)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    /// The writer's part of the joined owner's stop, at its drain deadline
    /// (R139): from here no write is admitted, a retried transaction is given up
    /// once `drain` has passed, and so is what is still queued. A statement and a
    /// first COMMIT that already run are not interrupted. `false`: the writer may
    /// still commit at `bound`.
    ///
    /// Event custody is not part of this entry: the joined owner holds none. An
    /// owner that claims event numbers has to end them through `CustodyOwner::stop`.
    pub async fn end_writes_by(&self, drain: Instant, bound: Instant) -> bool {
        self.end_writer_by(drain, bound).await.is_some()
    }
}

#[cfg(test)]
mod end_tests {
    //! The two facts the joined owner's bounded stop takes from storage. Each
    //! case makes its own project in a temporary directory.

    use super::*;
    use crate::data_dir::{DataDirError, Holder, LockKind};
    use crate::sqlite::test_support::hook_next_export;
    use crate::sqlite::{DeletionExclusion, StorageOptions};
    use orch_core::store::{Caller, Lane, Principal, StorageExt};
    use std::future::{Future, poll_fn};
    use std::pin::pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::task::Poll;
    use std::time::Duration;

    const WATCHDOG: Duration = Duration::from_secs(15);

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    #[tokio::test]
    async fn ending_writes_gives_up_the_queue_and_waits_for_the_running_transaction() {
        let (_temp, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
            .expect("open the invented store");
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = mpsc::channel::<()>();
        let mut running = pin!(storage.transaction(caller(), Lane::Maintenance, move |_| {
            entered.send(()).expect("the test waits for the writer");
            released.recv_timeout(WATCHDOG).expect("released");
            Ok(())
        }));
        // One poll submits a write.
        let first = poll_fn(|cx| Poll::Ready(running.as_mut().poll(cx))).await;
        assert!(first.is_pending());
        tokio::time::timeout(WATCHDOG, entry)
            .await
            .expect("the writer enters before the watchdog")
            .expect("the writer reports entry");
        let ran = Arc::new(AtomicBool::new(false));
        let seen = ran.clone();
        let mut queued = pin!(storage.transaction(caller(), Lane::Maintenance, move |_| {
            seen.store(true, Ordering::SeqCst);
            Ok(())
        }));
        let first = poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx))).await;
        assert!(first.is_pending());

        let drain = Instant::now();
        assert!(
            !storage
                .end_writes_by(drain, drain + Duration::from_millis(200))
                .await,
            "no proof while a transaction runs"
        );
        release.send(()).expect("release the held writer");
        assert!(storage.end_writes_by(drain, drain + WATCHDOG).await);
        running.await.expect("the running transaction commits");
        queued.await.expect_err("queued past the drain deadline");
        assert!(!ran.load(Ordering::SeqCst));
        tokio::time::timeout(WATCHDOG, storage.close())
            .await
            .expect("close the store before the watchdog")
            .expect("close the invented store");
    }

    #[tokio::test]
    async fn a_held_backup_is_named_and_keeps_the_directory_until_it_settles() {
        let (temp, data) = crate::sqlite::test_data();
        let path = temp.path().join("data");
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open the invented store");
        // From here only the storage and its backup hold the directory.
        drop(data);
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        assert_eq!(storage.pending_copy(), None);

        let (entered, entry) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let mut hold = Some(released);
        hook_next_export(&path, move |point| {
            if point.at == "setting up the keeper"
                && let Some(released) = hold.take()
            {
                entered.send(()).expect("the test waits for the backup");
                released
                    .recv_timeout(WATCHDOG)
                    .map_err(std::io::Error::other)?;
                return Err(std::io::Error::other("synthetic end of the backup"));
            }
            Ok(())
        })
        .expect("install the backup hook");
        let copy = storage.clone();
        let backup = std::thread::spawn(move || {
            copy.backup(
                caller(),
                &DeletionExclusion::default(),
                "Ab_-0Ab_-0Ab_-0Ab_-0z",
            )
        });
        entry
            .recv_timeout(WATCHDOG)
            .expect("the backup reaches the keeper");

        storage.seal_backup_export();
        assert_eq!(
            storage.pending_copy(),
            Some(("backup", "checking the write-ahead log"))
        );
        let now = Instant::now();
        assert!(
            !storage.close_by(now + Duration::from_millis(200)).await,
            "closed over a backup"
        );
        assert!(matches!(
            DataDir::acquire(&path, &holder),
            Err(DataDirError::Held(_))
        ));

        release.send(()).expect("release the held backup");
        backup
            .join()
            .expect("join the backup thread")
            .expect_err("the hook ends the backup");
        assert_eq!(storage.pending_copy(), None);
        tokio::time::timeout(WATCHDOG, storage.close())
            .await
            .expect("close the store before the watchdog")
            .expect("close the invented store");
        drop(storage);
        DataDir::acquire(&path, &holder).expect("free once the backup has settled");
    }
}
