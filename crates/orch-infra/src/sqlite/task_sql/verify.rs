//! Inactive task landing-state check for T22 (R73).
//!
//! The caller owns authorization, the admitted read-only snapshot, E470's
//! damage check and the snapshot deadline/progress handler. This walk uses
//! only the task projection. The SQL byte cap bounds Rust's view of the key,
//! independent of how much SQLite may read internally.

use std::ops::ControlFlow;

use orch_core::store::attention::check_id;
use rusqlite::{Transaction, params, types::ValueRef};

use crate::blob::{BlobHash, INLINE_TEXT_MAX_BYTES};

// Visit healthy rows as well so a long healthy prefix spends the row budget.
// The (project_id, id) primary key supports this order without a sort.
const TASKS: &str = "SELECT
    status = 'done' AND landing_state IS NULL,
    CASE WHEN status = 'done' AND landing_state IS NULL
        AND typeof(id) = 'text' AND octet_length(id) <= ?2 THEN id END
    FROM main.tasks WHERE project_id = ?1 ORDER BY id";

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum TaskName {
    Id(String),
    Digest(BlobHash),
    Unavailable,
}

impl TaskName {
    fn stored(value: ValueRef<'_>) -> Self {
        let ValueRef::Text(bytes) = value else {
            return Self::Unavailable;
        };
        match std::str::from_utf8(bytes) {
            Ok(id) if check_id(id).is_ok() => Self::Id(id.to_owned()),
            _ => Self::Digest(BlobHash::of(bytes)),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Finding {
    DoneWithoutLandingState(TaskName),
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Stop {
    Snapshot,
    Cancelled,
    RowLimit,
    FindingLimit,
    Sink,
    Unreadable,
    /// Extended SQLite result code. Native error text is discarded.
    Sqlite(i32),
}

impl From<rusqlite::Error> for Stop {
    fn from(error: rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::SqliteFailure(code, _) => Self::Sqlite(code.extended_code),
            _ => Self::Unreadable,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Outcome {
    Clean,
    Faulty,
    Incomplete(Stop),
}

/// Emits one finding per selected done task with SQL NULL landing state.
/// Reads at most one row beyond the row budget to distinguish an exact limit
/// from truncation. A sink break is terminal and earlier findings stay with
/// the sink for every incomplete outcome.
pub(in crate::sqlite) fn verify(
    tx: &Transaction<'_>,
    project: &str,
    max_rows: u64,
    max_findings: usize,
    mut cancelled: impl FnMut() -> bool,
    mut sink: impl FnMut(Finding) -> ControlFlow<()>,
) -> Outcome {
    let result = (|| {
        if tx.is_autocommit() {
            return Err(Stop::Snapshot);
        }
        if cancelled() {
            return Err(Stop::Cancelled);
        }
        let mut statement = tx.prepare(TASKS)?;
        let mut rows = statement.query(params![project, INLINE_TEXT_MAX_BYTES as i64])?;
        let mut rows_left = max_rows;
        let mut findings_left = max_findings;

        loop {
            if cancelled() {
                return Err(Stop::Cancelled);
            }
            let Some(row) = rows.next()? else {
                break;
            };
            rows_left = rows_left.checked_sub(1).ok_or(Stop::RowLimit)?;
            if row.get::<_, bool>(0)? {
                findings_left = findings_left.checked_sub(1).ok_or(Stop::FindingLimit)?;
                let finding = Finding::DoneWithoutLandingState(TaskName::stored(row.get_ref(1)?));
                if sink(finding).is_break() {
                    return Err(Stop::Sink);
                }
            }
        }
        if tx.is_autocommit() {
            return Err(Stop::Snapshot);
        }
        Ok(findings_left != max_findings)
    })();
    match result {
        Ok(false) => Outcome::Clean,
        Ok(true) => Outcome::Faulty,
        Err(stop) => Outcome::Incomplete(stop),
    }
}

#[cfg(test)]
mod tests;
