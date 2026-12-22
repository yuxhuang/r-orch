//! Report-everything verification of one project's retry rows, for
//! `orch db verify` (T22). Nothing calls it yet.
//!
//! It applies the row check of [`RetryReader::check_named_complete`] and goes on
//! past a failure, then names the chunk rows that no readable header covers.
//! Findings are handed over one at a time and never collected here, no object is
//! opened and no finding repeats a diagnostic.
use orch_core::store::attention::check_id;
use rusqlite::params;
use rusqlite::types::{ToSqlOutput, ValueRef};

use super::super::text::{self, Stored};
use super::{COLUMNS, RetryReader, raw};
use crate::blob::BlobHash;
use crate::sqlite::{Result, SqliteError};

// Each statement follows a primary key, so no walk builds a sorted copy.
const TASK_CHUNKS: &str = "SELECT ordinal FROM retry_blob_refs
    WHERE project_id=?1 AND task_id=?2 ORDER BY ordinal";
const ORPHANS: &str = "SELECT r.task_id,r.ordinal FROM retry_blob_refs r
    WHERE r.project_id=?1 AND NOT EXISTS
      (SELECT 1 FROM retry_queue q WHERE q.project_id=r.project_id AND q.task_id=r.task_id)
    ORDER BY r.task_id,r.ordinal";

fn queue_rows() -> String {
    format!("SELECT {COLUMNS} FROM retry_queue WHERE project_id=?1 ORDER BY task_id")
}

/// The task of a finding, safe to print: a stored key is data that a damaged or
/// imported database chose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::sqlite) enum TaskName {
    /// The key itself, when it passes [`check_id`].
    Id(String),
    /// The SHA-256 of any other key's bytes.
    Sha256(BlobHash),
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
}

/// The label of a failure that belongs to the row's stored values. Any other
/// failure is a read that did not happen and proves nothing about the row.
fn damage(error: SqliteError) -> Result<&'static str> {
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

impl RetryReader<'_> {
    /// Reports every failing queue row and every headerless chunk row in task
    /// order, then every orphaned chunk row, all from the caller's snapshot.
    /// Returns the number of queue rows checked. An error, the report's own
    /// included, means that the findings so far are not the whole of them.
    pub(in crate::sqlite) fn verify_retries(
        &self,
        mut report: impl FnMut(RetryFinding) -> Result<()>,
    ) -> Result<u64> {
        if self.conn.is_autocommit() {
            return Err(SqliteError::TransactionAborted);
        }
        let mut checked = 0;
        let mut statement = self.conn.prepare_cached(&queue_rows())?;
        let mut rows = statement.query(params![self.project, text::MAX_STORED_BYTES as i64])?;
        while let Some(row) = rows.next()? {
            checked += 1;
            // Bound back as stored, so a key that is not UTF-8 still matches.
            let key = row.get_ref(0)?;
            let outcome = raw(row)
                .map_err(SqliteError::from)
                .and_then(|row| self.check_row(&row));
            if let Err(error) = outcome {
                let check = damage(error)?;
                report(RetryFinding::Row {
                    task: TaskName::of(key),
                    check,
                })?;
            }
            if !has_header(row.get_ref(4)?) {
                let mut statement = self.conn.prepare_cached(TASK_CHUNKS)?;
                let mut chunks =
                    statement.query(params![self.project, ToSqlOutput::Borrowed(key)])?;
                while let Some(chunk) = chunks.next()? {
                    report(RetryFinding::HeaderlessChunk {
                        task: TaskName::of(key),
                        ordinal: chunk.get(0)?,
                    })?;
                }
            }
        }
        let mut statement = self.conn.prepare_cached(ORPHANS)?;
        let mut chunks = statement.query([self.project])?;
        while let Some(chunk) = chunks.next()? {
            report(RetryFinding::OrphanChunk {
                task: TaskName::of(chunk.get_ref(0)?),
                ordinal: chunk.get(1)?,
            })?;
        }
        Ok(checked)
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
        let statements = [queue_rows(), TASK_CHUNKS.into(), ORPHANS.into()];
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
