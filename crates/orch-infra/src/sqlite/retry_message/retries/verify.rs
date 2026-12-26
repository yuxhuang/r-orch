//! Report-everything verification of one project's retry rows, for
//! `orch db verify` (T22). Only its inactive composition calls the walk.
//!
//! It applies the same checks as [`RetryReader::check_named_complete`] and goes on
//! past a failure, then names the chunk rows that no readable header covers.
//! Findings are handed over one at a time and never collected here, no object is
//! opened and no finding repeats a diagnostic.
use std::ops::ControlFlow;

use orch_core::store::attention::check_id;
use rusqlite::params;
use rusqlite::types::{ToSqlOutput, ValueRef};

use super::super::text::{self, Stored};
use super::{Raw, RetryReader, raw};
use crate::blob::BlobHash;
use crate::sqlite::connection::verify::{IntegrityFailure, IntegrityMode, check_integrity};
use crate::sqlite::{Result, SqliteError};

// Use the existing stored-document byte ceiling for temporary key storage as
// well. The CASE arms limit what the retry walk decodes or binds back.
pub(super) const QUEUE: &str = "SELECT
    CASE WHEN octet_length(task_id)<=?2 THEN task_id END,
    attempt,due_at,octet_length(error),
    CASE WHEN octet_length(task_id)<=?2 AND octet_length(error)<=?2 THEN error END,
    octet_length(task_id)
    FROM retry_queue WHERE project_id=?1 ORDER BY task_id";
const TASK_CHUNKS: &str = "SELECT ordinal FROM retry_blob_refs
    WHERE project_id=?1 AND task_id=?2 ORDER BY ordinal";
// Every chunk row, flagged when no queue row covers it: covered rows are read
// too, so that a caller's row budget counts them.
const ORPHANS: &str = "SELECT
    CASE WHEN octet_length(r.task_id)<=?2 THEN r.task_id END,
    r.ordinal,octet_length(r.task_id),
    CASE
      WHEN octet_length(r.task_id)>?2 THEN 1
      ELSE NOT EXISTS
        (SELECT 1 FROM retry_queue q WHERE q.project_id=r.project_id AND q.task_id=r.task_id)
    END
    FROM retry_blob_refs r WHERE r.project_id=?1 ORDER BY r.task_id,r.ordinal";

/// The task of a finding, safe to print: a stored key is data that a damaged or
/// imported database chose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::sqlite) enum TaskName {
    /// The key itself, when it passes [`check_id`].
    Id(String),
    /// The SHA-256 of any other key's bytes.
    Sha256(BlobHash),
    /// Byte length alone when the key exceeds the materialization budget.
    Oversized(i64),
}

impl TaskName {
    fn of(key: ValueRef<'_>) -> Self {
        let bytes = key.as_bytes().unwrap_or_default();
        match std::str::from_utf8(bytes) {
            Ok(id) if check_id(id).is_ok() => Self::Id(id.to_owned()),
            _ => Self::Sha256(BlobHash::of(bytes)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::sqlite) enum RetryFinding {
    /// A queue row that fails the read check, with the first thing it fails.
    Row { task: TaskName, check: &'static str },
    /// A chunk row of a task whose queue row holds no readable header.
    HeaderlessChunk { task: TaskName, ordinal: i64 },
    /// A chunk row of a task with no queue row.
    OrphanChunk { task: TaskName, ordinal: i64 },
    /// A chunk whose oversized key prevents checking whether it is covered.
    OversizedChunkKey { bytes: i64, ordinal: i64 },
}

/// The label of a failure that belongs to the row's stored values. Any other
/// failure is a read that did not happen and proves nothing about the row.
pub(super) fn damage(error: SqliteError) -> Result<&'static str> {
    use rusqlite::Error::{
        FromSqlConversionFailure, IntegralValueOutOfRange, InvalidColumnType, Utf8Error,
    };
    match error {
        SqliteError::RetryMessageCorrupt(check) => Ok(check),
        SqliteError::Sql(
            FromSqlConversionFailure(..)
            | IntegralValueOutOfRange(..)
            | InvalidColumnType(..)
            | Utf8Error(..),
        ) => Ok("column value"),
        other => Err(other),
    }
}

/// Only a readable header makes a task's chunk rows its own.
fn has_header(document: ValueRef<'_>) -> bool {
    matches!(document.as_str().map(text::parse), Ok(Ok(Stored::Blob(_))))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) enum RetryVerifyStop {
    KeyBytes,
    Findings,
    /// SQLite reported database damage before the retry walk.
    IntegrityCheck,
    /// The snapshot is of a read-only handle, which cannot check CHECK
    /// constraints. No row was read.
    ReadOnly,
}

impl RetryReader<'_> {
    /// Runs SQLite's integrity check on the caller's snapshot before reading retries.
    /// The snapshot must not be of a read-only handle: see [`check_integrity`].
    /// If SQLite reports damage, returns one redacted integrity finding as a stop.
    /// Oversized IDs in a damaged file can still exhaust memory during SQLite reads.
    ///
    /// Reports failing queue rows and headerless chunk rows in task order,
    /// then orphaned chunks, all from the caller's snapshot. Oversized keys
    /// are reported by length and the scan continues, but cannot determine
    /// what those rows name. The finding limit applies across both passes and
    /// never calls the sink for the first finding beyond it.
    ///
    /// Only Continue returns a complete queue-row count. Break names why the
    /// retry report is incomplete. An error, including a sink failure, also means the
    /// findings received so far are incomplete.
    pub(in crate::sqlite) fn verify_retries(
        &self,
        max_findings: usize,
        report: impl FnMut(RetryFinding) -> Result<()>,
    ) -> Result<ControlFlow<RetryVerifyStop, u64>> {
        if self.conn.is_autocommit() {
            return Err(SqliteError::TransactionAborted);
        }
        match check_integrity(self.conn, IntegrityMode::Full) {
            Ok(()) => (),
            Err(IntegrityFailure::Unhealthy) => {
                return Ok(ControlFlow::Break(RetryVerifyStop::IntegrityCheck));
            }
            Err(IntegrityFailure::ReadOnly) => {
                return Ok(ControlFlow::Break(RetryVerifyStop::ReadOnly));
            }
            // The result code goes on to the storage failure policy, without text.
            Err(IntegrityFailure::Incomplete(code)) => {
                let code = rusqlite::ffi::Error::new(code.unwrap_or(rusqlite::ffi::SQLITE_ERROR));
                return Err(rusqlite::Error::SqliteFailure(code, None).into());
            }
        }
        self.walk_checked_pin(max_findings, || Ok(()), report)
    }

    /// The walk of [`verify_retries`](Self::verify_retries) without its check.
    /// The caller must have had `Ok` from [`check_integrity`] on this same
    /// transaction. `admit_row` is asked for each row the walk reads, and its
    /// error ends the walk. A chunk row is asked for each time it is read: when
    /// its header is checked and again in the last pass, covered or not.
    pub(in crate::sqlite) fn walk_checked_pin(
        &self,
        max_findings: usize,
        mut admit_row: impl FnMut() -> Result<()>,
        mut report: impl FnMut(RetryFinding) -> Result<()>,
    ) -> Result<ControlFlow<RetryVerifyStop, u64>> {
        if self.conn.is_autocommit() {
            return Err(SqliteError::TransactionAborted);
        }
        let mut remaining = max_findings;
        let mut emit = |finding| {
            if remaining == 0 {
                return Ok(false);
            }
            remaining -= 1;
            report(finding).map(|()| true)
        };
        let mut checked = 0;
        let mut omitted_key = false;
        let field_bytes = text::MAX_STORED_BYTES as i64;
        let mut statement = self.conn.prepare_cached(QUEUE)?;
        let mut rows = statement.query(params![self.project, field_bytes])?;
        while let Some(row) = rows.next()? {
            admit_row()?;
            checked += 1;
            let key_bytes: i64 = row.get(5)?;
            if key_bytes > field_bytes {
                omitted_key = true;
                if !emit(RetryFinding::Row {
                    task: TaskName::Oversized(key_bytes),
                    check: "task key size",
                })? {
                    return Ok(ControlFlow::Break(RetryVerifyStop::Findings));
                }
                continue;
            }
            // Bind back as stored, so a key that is not UTF-8 still matches.
            let key = row.get_ref(0)?;
            let outcome = raw(row)
                .map_err(SqliteError::from)
                .and_then(|row| self.check_admitted_row(&row, &mut admit_row));
            let mut task = None;
            let has_header = match outcome {
                Ok(has_header) => has_header,
                Err(error) => {
                    let check = damage(error)?;
                    let name = task.insert(TaskName::of(key));
                    if !emit(RetryFinding::Row {
                        task: name.clone(),
                        check,
                    })? {
                        return Ok(ControlFlow::Break(RetryVerifyStop::Findings));
                    }
                    has_header(row.get_ref(4)?)
                }
            };
            if !has_header {
                let mut statement = self.conn.prepare_cached(TASK_CHUNKS)?;
                let mut chunks =
                    statement.query(params![self.project, ToSqlOutput::Borrowed(key)])?;
                while let Some(chunk) = chunks.next()? {
                    admit_row()?;
                    let ordinal = chunk.get(0)?;
                    let name = task.get_or_insert_with(|| TaskName::of(key));
                    if !emit(RetryFinding::HeaderlessChunk {
                        task: name.clone(),
                        ordinal,
                    })? {
                        return Ok(ControlFlow::Break(RetryVerifyStop::Findings));
                    }
                }
            }
        }
        let mut statement = self.conn.prepare_cached(ORPHANS)?;
        let mut chunks = statement.query(params![self.project, field_bytes])?;
        let mut group: Option<(Vec<u8>, TaskName)> = None;
        while let Some(chunk) = chunks.next()? {
            admit_row()?;
            // A covered row is only counted: its own values are not decoded here.
            if !chunk.get::<_, bool>(3)? {
                continue;
            }
            let ordinal = chunk.get(1)?;
            let key_bytes: i64 = chunk.get(2)?;
            let finding = if key_bytes > field_bytes {
                omitted_key = true;
                RetryFinding::OversizedChunkKey {
                    bytes: key_bytes,
                    ordinal,
                }
            } else {
                let key = chunk.get_ref(0)?;
                let bytes = key.as_bytes().unwrap_or_default();
                let (_, task) = match &mut group {
                    Some(group) if group.0 == bytes => group,
                    slot => slot.insert((bytes.to_vec(), TaskName::of(key))),
                };
                RetryFinding::OrphanChunk {
                    task: task.clone(),
                    ordinal,
                }
            };
            if !emit(finding)? {
                return Ok(ControlFlow::Break(RetryVerifyStop::Findings));
            }
        }
        if omitted_key {
            Ok(ControlFlow::Break(RetryVerifyStop::KeyBytes))
        } else {
            Ok(ControlFlow::Continue(checked))
        }
    }

    /// [`check_row`](Self::check_row), asking for each chunk row it reads.
    fn check_admitted_row(
        &self,
        row: &Raw,
        admit_row: &mut impl FnMut() -> Result<()>,
    ) -> Result<bool> {
        let (_, Stored::Blob(blob)) = Self::parse_document(row)? else {
            return Ok(false);
        };
        Self::walk_chunks(
            self.conn,
            self.project,
            self.split,
            &row.task,
            blob.bytes,
            |_| admit_row(),
        )?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::retry_message::tests::rig;

    // A sorter would hold the whole project, so none of the walks may need one.
    #[test]
    fn verification_walks_stored_key_order_without_a_sorter() {
        let rig = rig();
        let statements = [QUEUE, TASK_CHUNKS, ORPHANS];
        for sql in &statements {
            let mut explain = rig
                .conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap();
            let parameters = explain.parameter_count();
            let plan: Vec<String> = explain
                .query_map(rusqlite::params_from_iter(0..parameters as i64), |row| {
                    row.get(3)
                })
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(
                !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                "{plan:?}"
            );
            assert!(
                plan.iter().all(|step| !step.starts_with("SCAN")),
                "{plan:?}"
            );
        }
    }
}
