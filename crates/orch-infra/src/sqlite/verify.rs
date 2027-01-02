//! Inactive R73 composition. Keep storage evidence independent of wire formats.

#![allow(
    dead_code,
    reason = "the owner-only served route is held for first use"
)]

mod findings;
mod positions;
mod records;
#[cfg(test)]
mod tests;

pub use findings::{Finding, Name, RetryCheck, Source};

use std::{
    cell::Cell,
    collections::HashSet,
    ops::ControlFlow,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use orch_core::store::{Caller, Principal};
use rusqlite::{Connection, OpenFlags, Transaction, config::DbConfig, ffi, types::ValueRef};
use tokio_util::sync::CancellationToken;

use super::{
    ConnectionRole, FailureSource, FailureState, Observation, SqliteError, Synchronous,
    blob_delete::ObjectLock,
    connection::verify::{IntegrityFailure, IntegrityMode, check_integrity},
    leases::verify as leases,
    open_connection,
    read_pool::ActiveReads,
    retry_message::{RetryFinding, RetryReader, RetryVerifyStop, TaskName},
    task_sql::{TaskSql, verify as tasks},
};
use crate::{
    blob::DiskBlobStore,
    data_dir::{DataDir, confined::ConfinedDir},
    import::completion::open_integrity_reader,
};
use findings::Findings;

/// Why a verification did not establish every check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Refused,
    SnapshotUnavailable,
    SnapshotExpired,
    Cancelled,
    IntegrityDamage,
    ReadFailed,
    RowLimit,
    IndirectCounterLimit,
    RetryKeyLimit,
    FindingLimit,
    ChecksMissing,
}

/// One check of R73, as far as this walk tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    Integrity,
    ForeignKeys,
    Leases,
    LandingState,
    Retries,
    Positions,
    BlobRegistrations,
    TaskFoldIndexAndKeys,
    TaskRecordsAndOrphans,
    EntityRecordsAndOrphans,
    BlobNames,
    BlobBytes,
}

/// What one walk established. It is never clean while a check is pending.
#[derive(Debug)]
pub struct Report {
    pending: Vec<Check>,
    findings: Findings,
    stop: Option<Stop>,
}

impl Report {
    /// The checks that did not finish.
    pub fn pending(&self) -> &[Check] {
        &self.pending
    }

    /// The first faults in walk order: at most 100 and 64 KiB as JSON.
    pub fn findings(&self) -> &[Finding] {
        &self.findings.items
    }

    /// `None` only where no check is pending and nothing ended the walk early.
    pub fn stop(&self) -> Option<Stop> {
        self.stop
    }

    fn new(blobs: bool) -> Self {
        use Check::*;
        let mut pending = vec![
            Integrity,
            ForeignKeys,
            Leases,
            LandingState,
            Retries,
            Positions,
            BlobRegistrations,
            TaskFoldIndexAndKeys,
            TaskRecordsAndOrphans,
            EntityRecordsAndOrphans,
        ];
        if blobs {
            pending.extend([BlobNames, BlobBytes]);
        }
        Self {
            pending,
            findings: Findings::default(),
            stop: None,
        }
    }

    fn finished(&mut self, check: Check) {
        self.pending.retain(|item| *item != check);
    }
}

#[derive(Clone)]
pub(super) struct Bounds {
    pub(super) deadline: Instant,
    pub(super) expired: Arc<AtomicBool>,
    pub(super) cancel: CancellationToken,
    pub(super) rows_per_walk: u64,
}

impl Bounds {
    fn check(&self) -> Result<(), Stop> {
        if self.expired.load(Ordering::Acquire) || Instant::now() >= self.deadline {
            Err(Stop::SnapshotExpired)
        } else if self.cancel.is_cancelled() {
            Err(Stop::Cancelled)
        } else {
            Ok(())
        }
    }
}

/// The one place where a walk hands a live record that it has decoded as corrupt
/// to the failure policy (R140). A walk calls it where the proof is read: before
/// it creates a finding, asks for room in the report or stops.
pub(super) struct Proofs<'a> {
    failure: &'a FailureState,
    /// (table, rowid) of each record handed over, so that no later walk
    /// observes it again.
    rows: HashSet<(&'static str, i64)>,
}

impl<'a> Proofs<'a> {
    pub(super) fn new(failure: &'a FailureState) -> Self {
        Self {
            failure,
            rows: HashSet::new(),
        }
    }

    pub(super) fn record(&mut self, table: &'static str, rowid: i64, error: &SqliteError) {
        if self.rows.insert((table, rowid)) {
            self.failure.observe(FailureSource::Tool, error);
        }
    }

    pub(super) fn holds(&self, table: &'static str, rowid: i64) -> bool {
        self.rows.contains(&(table, rowid))
    }
}

pub(super) struct Request<'a> {
    pub(super) caller: &'a Caller,
    pub(super) admitted_project: &'a str,
    pub(super) mode: IntegrityMode,
    pub(super) blobs: bool,
    pub(super) bounds: Bounds,
    pub(super) failure: &'a FailureState,
    /// The storage's own registry, so that its checkpoints see this pin.
    pub(super) active: &'a ActiveReads,
    /// Runs between the last bounds check and the end of the registration.
    #[cfg(test)]
    pub(super) before_finish: Option<&'a dyn Fn()>,
    /// A smaller report, so that a test can refuse any finding of a walk.
    #[cfg(test)]
    pub(super) finding_limit: Option<usize>,
}

/// The serving layer must still check owner-local session authority before
/// calling storage. A refused caller never reaches the reader factory.
fn verify(data: &DataDir, request: &Request<'_>) -> Report {
    verify_with(data, request, || open_reader(data))
}

/// [`verify`], then `read` on the same pinned transaction before it ends, so
/// that no second snapshot is opened. `read` does not run for a refused caller,
/// after found damage or a fatal result (R140), or where the pin is already
/// lost. Its value is `Ok` only if the pin held until after its last statement
/// and nothing fatal was seen since the call began.
pub(super) fn verify_then<T>(
    data: &DataDir,
    request: &Request<'_>,
    read: impl FnOnce(&Transaction<'_>) -> T,
) -> (Report, Option<Result<T, Stop>>) {
    run(data, request, || open_reader(data), read)
}

fn verify_with(
    data: &DataDir,
    request: &Request<'_>,
    open: impl FnOnce() -> super::Result<Connection>,
) -> Report {
    run(data, request, open, |_| ()).0
}

fn run<T>(
    data: &DataDir,
    request: &Request<'_>,
    open: impl FnOnce() -> super::Result<Connection>,
    read: impl FnOnce(&Transaction<'_>) -> T,
) -> (Report, Option<Result<T, Stop>>) {
    let mut report = Report::new(request.blobs);
    #[cfg(test)]
    if let Some(limit) = request.finding_limit {
        report.findings.limit = limit;
    }
    let mut value = None;
    let result = (|| {
        if !matches!(request.caller.principal, Principal::Owner { .. })
            || request.caller.project != request.admitted_project
        {
            return Err(Stop::Refused);
        }
        request.bounds.check()?;
        let fatal = request.failure.fatal_observations();
        // Held from before the pin until the reader has closed (issue 135).
        let _reading = ObjectLock::hold_of(data)
            .map_err(|error| request.observe(&error, Stop::SnapshotUnavailable))?;
        let mut reader =
            open().map_err(|error| request.observe(&error, Stop::SnapshotUnavailable))?;
        let bounds = request.bounds.clone();
        reader
            .progress_handler(1000, Some(move || bounds.check().is_err()))
            .map_err(|error| request.sql(error))?;
        let tx = reader.transaction().map_err(|error| request.sql(error))?;
        // R127: from here a checkpoint can expire this pin. Every exit ends the
        // registration, which is dropped before the transaction and connection.
        let registration = request.active.register(&tx, request.bounds.expired.clone());
        // BEGIN is deferred. This read fixes the WAL snapshot for every check.
        let version = tx
            .pragma_query_value(Some("main"), "user_version", |row| row.get::<_, u32>(0))
            .map_err(|error| request.sql(error))?;
        if usize::try_from(version).ok() != Some(super::migrations::SCHEMA_VERSION) {
            return Err(Stop::SnapshotUnavailable);
        }
        #[cfg(test)]
        request
            .active
            .pause_pinned_reader(&tx)
            .map_err(|error| request.sql(error))?;
        let walked = scan(&tx, data, request, &mut report);
        // A walk that ended at one of its limits leaves the pin sound. In
        // autocommit a statement would read a second snapshot.
        let sound = !matches!(
            walked,
            Err(Stop::IntegrityDamage | Stop::SnapshotUnavailable)
        ) && request.bounds.check().is_ok()
            && request.failure.fatal_observations() == fatal
            && !tx.is_autocommit();
        let read = sound.then(|| read(&tx));
        let held = request.bounds.check().and_then(|()| {
            if tx.is_autocommit() {
                return Err(Stop::SnapshotUnavailable);
            }
            #[cfg(test)]
            if let Some(hook) = request.before_finish {
                hook();
            }
            Ok(())
        });
        // A checkpoint may have expired the pin since the last bounds check.
        let expired = registration.finish();
        let ended = held.and_then(|()| {
            if expired {
                return Err(Stop::SnapshotExpired);
            }
            tx.rollback().map_err(|error| request.sql(error))
        });
        value = read.map(|read| {
            ended?;
            if request.failure.fatal_observations() == fatal {
                Ok(read)
            } else {
                Err(Stop::ReadFailed)
            }
        });
        // An earlier error keeps its own reason, a fatal result's included
        // (R140).
        walked.and(ended)
    })();
    report.stop = result
        .err()
        .or_else(|| (!report.pending.is_empty()).then_some(Stop::ChecksMissing));
    (report, value)
}

fn open_reader(data: &DataDir) -> super::Result<Connection> {
    let prior = open_connection(data, ConnectionRole::Reader, Synchronous::Normal)?;
    // Read the same held database before a read/write-capable handle could
    // recover a hot rollback journal. Keep the first handle through open.
    prior.query_row("SELECT count(*) FROM main.sqlite_schema", [], |r| {
        r.get::<_, i64>(0)
    })?;
    let reader = open_integrity_reader(&data.database_path())?;
    reader.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    Ok(reader)
}

impl Request<'_> {
    fn observe(&self, error: &SqliteError, fallback: Stop) -> Stop {
        let observed = self.failure.observe(FailureSource::Tool, error);
        self.stopped_by(&observed, fallback)
    }

    /// Why a walk ends on an error of this class. A fatal one keeps its own
    /// reason even when a bound has also run out.
    fn stopped_by(&self, observed: &Observation, fallback: Stop) -> Stop {
        if observed.is_fatal() {
            fallback
        } else {
            self.bounds.check().err().unwrap_or(fallback)
        }
    }

    fn sql(&self, error: rusqlite::Error) -> Stop {
        self.observe(&error.into(), Stop::ReadFailed)
    }

    fn code(&self, code: i32) -> Stop {
        self.sql(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None))
    }
}

fn scan(
    tx: &Transaction<'_>,
    data: &DataDir,
    request: &Request<'_>,
    report: &mut Report,
) -> Result<(), Stop> {
    request.bounds.check()?;
    match check_integrity(tx, request.mode) {
        Ok(()) => report.finished(Check::Integrity),
        Err(IntegrityFailure::Unhealthy) => {
            request.code(ffi::SQLITE_CORRUPT);
            report.findings.push(Finding::IntegrityDamage {})?;
            return Err(Stop::IntegrityDamage);
        }
        Err(IntegrityFailure::Incomplete(Some(code))) => return Err(request.code(code)),
        Err(IntegrityFailure::Incomplete(None) | IntegrityFailure::ReadOnly) => {
            return Err(Stop::SnapshotUnavailable);
        }
    }

    foreign_keys(tx, request, &mut report.findings)?;
    report.finished(Check::ForeignKeys);
    request.bounds.check()?;
    let project = request.admitted_project;
    let rows = request.bounds.rows_per_walk;
    // Every fault that proves a Run corrupt also ends this walk incomplete, so
    // no record reader follows: it is observed here, once (R140).
    let mut observed = false;
    let corrupt_run = |check| {
        if !std::mem::replace(&mut observed, true) {
            let error = SqliteError::EntityCorrupt {
                family: "run",
                form: 0,
                check,
                locator: "id".into(),
            };
            request.failure.observe(FailureSource::Tool, &error);
        }
    };
    let sink = |finding: leases::Finding| report.findings.emit(finding.into(), &request.bounds);
    match leases::verify(tx, project, rows, usize::MAX, corrupt_run, sink) {
        leases::Outcome::Incomplete(stop) => {
            return Err(match stop {
                leases::Stop::Snapshot => Stop::SnapshotUnavailable,
                leases::Stop::RowLimit => Stop::RowLimit,
                leases::Stop::FindingLimit => Stop::FindingLimit,
                leases::Stop::Sink => report.findings.stopped(&request.bounds),
                leases::Stop::Unreadable => Stop::ReadFailed,
                leases::Stop::IndirectCounterLimit => Stop::IndirectCounterLimit,
                leases::Stop::Sqlite(code) => request.code(code),
            });
        }
        leases::Outcome::Clean | leases::Outcome::Faulty => report.finished(Check::Leases),
    }
    match tasks::verify(
        tx,
        project,
        rows,
        usize::MAX,
        || request.bounds.check().is_err(),
        |finding| report.findings.emit(finding.into(), &request.bounds),
    ) {
        tasks::Outcome::Incomplete(stop) => {
            return Err(match stop {
                tasks::Stop::Snapshot => Stop::SnapshotUnavailable,
                tasks::Stop::Cancelled => request.bounds.check().err().unwrap_or(Stop::Cancelled),
                tasks::Stop::RowLimit => Stop::RowLimit,
                tasks::Stop::FindingLimit => Stop::FindingLimit,
                tasks::Stop::Sink => report.findings.stopped(&request.bounds),
                tasks::Stop::Unreadable => Stop::ReadFailed,
                tasks::Stop::Sqlite(code) => request.code(code),
            });
        }
        tasks::Outcome::Clean | tasks::Outcome::Faulty => report.finished(Check::LandingState),
    }

    // The requested damage check ran above on this transaction, so the walk
    // runs without one of its own.
    let blobs = DiskBlobStore::open_read_only(data.root()).map_err(|_| Stop::ReadFailed)?;
    retries(tx, &blobs, request, &mut report.findings)?;
    report.finished(Check::Retries);
    let mut proofs = Proofs::new(request.failure);
    positions::walk(tx, request, &mut proofs, |finding| {
        report.findings.push(finding)
    })?;
    report.finished(Check::Positions);
    if request.blobs {
        findings::blob_names(data, &request.bounds, &mut report.findings)?;
        report.finished(Check::BlobNames);
    }
    records::registrations(tx, request, &mut proofs, &mut report.findings)?;
    report.finished(Check::BlobRegistrations);
    records::fold_keys(tx, request, &mut proofs, &mut report.findings)?;
    report.finished(Check::TaskFoldIndexAndKeys);
    if records::tasks(tx, &blobs, request, &proofs, &mut report.findings)? {
        report.finished(Check::TaskRecordsAndOrphans);
    }
    if records::entities(tx, &blobs, request, &proofs, &mut report.findings)? {
        report.finished(Check::EntityRecordsAndOrphans);
    }
    if request.blobs && records::blob_bytes(tx, &blobs, request, &mut report.findings)? {
        report.finished(Check::BlobBytes);
    }
    Ok(())
}

fn foreign_keys(
    tx: &Transaction<'_>,
    request: &Request<'_>,
    findings: &mut Findings,
) -> Result<(), Stop> {
    let mut statement = tx
        .prepare("PRAGMA main.foreign_key_check")
        .map_err(|error| request.sql(error))?;
    let mut rows = statement.query([]).map_err(|error| request.sql(error))?;
    let mut remaining = request.bounds.rows_per_walk;
    while let Some(row) = rows.next().map_err(|error| request.sql(error))? {
        request.bounds.check()?;
        remaining = remaining.checked_sub(1).ok_or(Stop::RowLimit)?;
        let table = row.get_ref(0).map_err(|error| request.sql(error))?;
        let locator: Option<i64> = row.get(1).map_err(|error| request.sql(error))?;
        let constraint: u32 = row.get(3).map_err(|error| request.sql(error))?;
        findings.push(Finding::ForeignKey {
            table: Name::from_value(table),
            row: locator.map_or(Name::Unavailable, |id| Name::Id(id.to_string())),
            constraint,
        })?;
    }
    Ok(())
}

fn retries(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    request: &Request<'_>,
    findings: &mut Findings,
) -> Result<(), Stop> {
    // The walk takes SQLite errors only, so the reason travels beside it.
    let stopped = Cell::new(None);
    let stop = |reason| {
        stopped.set(Some(reason));
        SqliteError::TransactionAborted
    };
    let mut rows = request.bounds.rows_per_walk;
    let read = RetryReader::new(tx, request.admitted_project, blobs).walk_checked_pin(
        usize::MAX,
        || {
            request.bounds.check().map_err(stop)?;
            rows = rows.checked_sub(1).ok_or_else(|| stop(Stop::RowLimit))?;
            Ok(())
        },
        |finding| {
            request
                .bounds
                .check()
                .and_then(|()| findings.push(finding.into()))
                .map_err(stop)
        },
    );
    if let Some(reason) = stopped.get() {
        return Err(reason);
    }
    match read.map_err(|error| request.observe(&error, Stop::ReadFailed))? {
        ControlFlow::Continue(_) => request.bounds.check(),
        ControlFlow::Break(RetryVerifyStop::KeyBytes) => Err(Stop::RetryKeyLimit),
        ControlFlow::Break(_) => Err(Stop::ReadFailed),
    }
}

/// Which walks a database that is not live is held to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CopyWalks {
    /// An export's own backup: every Task in every stored form.
    Tasks,
    /// A staged restore: the retry rows, their text and every Task.
    TasksAndRetries,
}

/// Why a copy is neither installed nor published.
#[derive(Debug, thiserror::Error)]
pub(super) enum CopyRefused {
    /// A record that its own reader refuses, named only by an ID that is safe
    /// to print.
    #[error("stored task {task} failed {check} at {locator}")]
    Record {
        task: String,
        check: &'static str,
        locator: &'static str,
    },
    /// The first finding of a walk, with its names already redacted.
    #[error("the stored records have a finding: {0}")]
    Finding(String),
    /// A walk did not finish, or a record could not be read.
    #[error("the stored records could not be checked completely")]
    Incomplete,
}

/// Holds `database`, a closed and standalone copy, and the objects below `root`
/// to the Task and retry walks of [`scan`]. Any finding of those and any
/// unfinished walk refuse. Other records and rows of no record are left to
/// `db verify`.
/// Nothing is written, and the failure state is the call's own, so nothing here
/// latches the live writer.
pub(super) fn check_copy(
    database: &Path,
    root: &ConfinedDir,
    walks: CopyWalks,
) -> Result<(), CopyRefused> {
    let incomplete = |_| CopyRefused::Incomplete;
    let mut reader = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(incomplete)?;
    let tx = reader.transaction().map_err(incomplete)?;
    let blobs = DiskBlobStore::open_read_only(root).map_err(|_| CopyRefused::Incomplete)?;
    let projects = tx
        // A row is walked even if the copy lost its project's own row.
        .prepare(
            "SELECT project_id FROM main.projects
             UNION SELECT project_id FROM main.tasks
             UNION SELECT project_id FROM main.retry_queue ORDER BY project_id",
        )
        .and_then(|mut statement| {
            statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(incomplete)?;
    let failure = FailureState::new();
    let active = ActiveReads::default();
    for project in &projects {
        let request = Request {
            caller: &Caller {
                project: project.clone(),
                principal: Principal::Owner {
                    identity: "offline copy check".into(),
                },
            },
            admitted_project: project,
            mode: IntegrityMode::Quick,
            blobs: false,
            bounds: Bounds {
                // An offline copy has no pin that a checkpoint waits for.
                deadline: Instant::now() + Duration::from_secs(u32::MAX.into()),
                expired: Arc::new(AtomicBool::new(false)),
                cancel: CancellationToken::new(),
                rows_per_walk: u64::MAX,
            },
            failure: &failure,
            active: &active,
            #[cfg(test)]
            before_finish: None,
            #[cfg(test)]
            finding_limit: None,
        };
        copy_walks(&tx, &blobs, &request, walks)?;
    }
    Ok(())
}

fn copy_walks(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    request: &Request<'_>,
    walks: CopyWalks,
) -> Result<(), CopyRefused> {
    let mut findings = Findings::default();
    let proofs = Proofs::new(request.failure);
    let walked = (|| {
        if walks == CopyWalks::TasksAndRetries {
            retries(tx, blobs, request, &mut findings)?;
        }
        records::task_records(tx, blobs, request, &proofs, &mut findings)
    })();
    if let Some(finding) = findings.items.first() {
        return Err(refused_finding(tx, blobs, request, finding));
    }
    if !matches!(walked, Ok(true)) {
        return Err(CopyRefused::Incomplete);
    }
    if walks == CopyWalks::TasksAndRetries {
        retry_text(tx, blobs, request.admitted_project)?;
    }
    Ok(())
}

/// A finding as the refusal. The walk keeps no reason for an invalid Task, so
/// the same reader is asked once more for it.
fn refused_finding(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    request: &Request<'_>,
    finding: &Finding,
) -> CopyRefused {
    if let Finding::InvalidTaskRecord { task: Name::Id(id) } = finding {
        let admission = TaskSql {
            tx,
            project: request.admitted_project,
            state: request.failure.clone(),
            source: FailureSource::Tool,
            disk: blobs,
        };
        if let Err(SqliteError::TaskCorrupt { check, locator, .. }) = admission.get(id) {
            return CopyRefused::Record {
                task: id.clone(),
                check,
                locator,
            };
        }
    }
    serde_json::to_string(finding).map_or(CopyRefused::Incomplete, CopyRefused::Finding)
}

/// [`retries`] opens no object, so chunks that are each whole and in the wrong
/// places pass it. The product's own reader rebuilds each text and holds it to
/// its whole length and hash.
fn retry_text(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    project: &str,
) -> Result<(), CopyRefused> {
    let incomplete = |_| CopyRefused::Incomplete;
    let mut statement = tx
        .prepare("SELECT task_id FROM main.retry_queue WHERE project_id=?1 ORDER BY task_id")
        .map_err(incomplete)?;
    let mut rows = statement.query([project]).map_err(incomplete)?;
    let reader = RetryReader::new(tx, project, blobs);
    while let Some(row) = rows.next().map_err(incomplete)? {
        let task: String = row.get(0).map_err(incomplete)?;
        match reader.read_retry(&task) {
            Ok(_) => {}
            Err(SqliteError::RetryMessageCorrupt(check)) => {
                return Err(match Name::from_value(ValueRef::Text(task.as_bytes())) {
                    Name::Id(task) => CopyRefused::Record {
                        task,
                        check,
                        locator: "retry",
                    },
                    _ => CopyRefused::Incomplete,
                });
            }
            Err(_) => return Err(CopyRefused::Incomplete),
        }
    }
    Ok(())
}
