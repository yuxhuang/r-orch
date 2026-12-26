//! Inactive R73 composition. Keep storage evidence independent of wire formats.

#![allow(
    dead_code,
    reason = "the owner-only served route is held for first use"
)]

mod findings;
#[cfg(test)]
mod tests;

use std::{
    cell::Cell,
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use orch_core::store::{Caller, Principal};
use rusqlite::{Connection, Transaction, config::DbConfig, ffi};
use tokio_util::sync::CancellationToken;

use super::{
    ConnectionRole, FailureSource, FailureState, SqliteError, Synchronous,
    connection::verify::{IntegrityFailure, IntegrityMode, check_integrity},
    leases::verify as leases,
    open_connection,
    read_pool::ActiveReads,
    retry_message::{RetryFinding, RetryReader, RetryVerifyStop, TaskName},
    task_sql::verify as tasks,
};
use crate::{blob::DiskBlobStore, data_dir::DataDir, import::completion::open_integrity_reader};
use findings::{Finding, Findings, Name};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Check {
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

struct Report {
    pending: Vec<Check>,
    findings: Findings,
    stop: Option<Stop>,
}

impl Report {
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
struct Bounds {
    deadline: Instant,
    expired: Arc<AtomicBool>,
    cancel: CancellationToken,
    rows_per_walk: u64,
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

struct Request<'a> {
    caller: &'a Caller,
    admitted_project: &'a str,
    mode: IntegrityMode,
    blobs: bool,
    bounds: Bounds,
    failure: &'a FailureState,
    /// The storage's own registry, so that its checkpoints see this pin.
    active: &'a ActiveReads,
    /// Runs between the last bounds check and the end of the registration.
    #[cfg(test)]
    before_finish: Option<&'a dyn Fn()>,
}

/// The serving layer must still check owner-local session authority before
/// calling storage. A refused caller never reaches the reader factory.
fn verify(data: &DataDir, request: &Request<'_>) -> Report {
    verify_with(data, request, || open_reader(data))
}

fn verify_with(
    data: &DataDir,
    request: &Request<'_>,
    open: impl FnOnce() -> super::Result<Connection>,
) -> Report {
    let mut report = Report::new(request.blobs);
    let result = (|| {
        if !matches!(request.caller.principal, Principal::Owner { .. })
            || request.caller.project != request.admitted_project
        {
            return Err(Stop::Refused);
        }
        request.bounds.check()?;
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
        scan(&tx, data, request, &mut report)?;
        request.bounds.check()?;
        if tx.is_autocommit() {
            return Err(Stop::SnapshotUnavailable);
        }
        #[cfg(test)]
        if let Some(hook) = request.before_finish {
            hook();
        }
        // A checkpoint may have expired the pin since the last bounds check. An
        // earlier error keeps its own reason, a fatal result's included (R140).
        if registration.finish() {
            return Err(Stop::SnapshotExpired);
        }
        tx.rollback().map_err(|error| request.sql(error))
    })();
    report.stop = result
        .err()
        .or_else(|| (!report.pending.is_empty()).then_some(Stop::ChecksMissing));
    report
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
    match leases::verify(tx, project, rows, usize::MAX, |finding| {
        report.findings.emit(finding.into(), &request.bounds)
    }) {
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
    if request.blobs {
        findings::blob_names(data, &request.bounds, &mut report.findings)?;
        report.finished(Check::BlobNames);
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
