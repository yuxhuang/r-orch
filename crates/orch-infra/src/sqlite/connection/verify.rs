//! SQLite damage precheck for T22, awaiting its first consumer.

#![allow(dead_code, reason = "private snapshot precheck awaits T22 wiring")]

use rusqlite::{Connection, MAIN_DB, Rows, types::ValueRef};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) enum IntegrityMode {
    Full,
    Quick,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) enum IntegrityFailure {
    /// SQLite returned something other than one text row containing `ok`.
    Unhealthy,
    /// `main` is read-only on this handle, so no check ran.
    ReadOnly,
    /// The check could not complete. Holds SQLite's extended result code, when
    /// there is one, for the storage failure policy, and never its message.
    Incomplete(Option<i32>),
}

impl IntegrityFailure {
    fn from_sql(error: rusqlite::Error) -> Self {
        Self::Incomplete(error.sqlite_error().map(|failure| failure.extended_code))
    }
}

/// Checks only the main database on the caller's active read transaction.
/// The caller retains ownership of the transaction and its snapshot.
/// SQLite limits its damage reports to one. Neither diagnostic rows nor
/// SQLite's error text are exposed to the caller.
///
/// A read-only handle is refused: SQLite does not parse CHECK constraints for
/// one, so it would answer `ok` over a violated constraint. Open the handle with
/// [`open_integrity_reader`](crate::import::completion::open_integrity_reader).
pub(in crate::sqlite) fn check_integrity(
    snapshot: &Connection,
    mode: IntegrityMode,
) -> Result<(), IntegrityFailure> {
    if snapshot.is_autocommit() {
        return Err(IntegrityFailure::Incomplete(None));
    }
    if snapshot
        .is_readonly(MAIN_DB)
        .map_err(IntegrityFailure::from_sql)?
    {
        return Err(IntegrityFailure::ReadOnly);
    }

    let sql = match mode {
        IntegrityMode::Full => "PRAGMA main.integrity_check(1)",
        IntegrityMode::Quick => "PRAGMA main.quick_check(1)",
    };
    let mut statement = snapshot.prepare(sql).map_err(IntegrityFailure::from_sql)?;
    let rows = statement.query([]).map_err(IntegrityFailure::from_sql)?;
    if exactly_one_ok(rows).map_err(IntegrityFailure::from_sql)? {
        Ok(())
    } else {
        Err(IntegrityFailure::Unhealthy)
    }
}

fn exactly_one_ok(mut rows: Rows<'_>) -> rusqlite::Result<bool> {
    let Some(row) = rows.next()? else {
        return Ok(false);
    };
    Ok(row.get_ref(0)? == ValueRef::Text(b"ok") && rows.next()?.is_none())
}

#[cfg(test)]
mod tests;
