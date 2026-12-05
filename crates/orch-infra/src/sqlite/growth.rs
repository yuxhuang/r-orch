//! Physical growth admission for one offline import destination: the SQLite heap
//! and write-ahead-log allowances every writer admission reserves beside the
//! shared memory ledger, checked before a write transaction begins and again
//! before each COMMIT attempt.
use super::{Result, SqliteError};
use rusqlite::Connection;
pub(super) const HEAP: u64 = 128 * 1024 * 1024;
pub(super) const ALLOWANCE: u64 = 192 * 1024 * 1024;

pub(super) fn envelope(page: u64, heap: u64) -> Option<u64> {
    if !(512..=65536).contains(&page) || !page.is_power_of_two() {
        return None;
    }
    // Pinned individually allocated default pcache (bulk disabled), MEMSTATUS,
    // no static/custom page cache, and a cap <= heap since before page allocation.
    // Each page's requested allocation is >= page; usable-size excess cannot
    // create another page. One commit frame beyond floor(heap/page), plus sector
    // padding, conservatively covers the forced page-one and frame overshoot.
    (heap / page)
        .checked_add(1)?
        .checked_mul(page.checked_add(24)?)?
        .checked_add(32)?
        .checked_add(65536)
}

pub(super) fn admit(
    conn: &Connection,
    mut physical: impl FnMut() -> Result<u64>,
    allowance: u64,
) -> Result<()> {
    if !conn.is_autocommit() {
        return Err(SqliteError::TransactionAborted);
    }
    let next = reservation(conn)?;
    let before = physical()?;
    if before > allowance {
        return Err(SqliteError::Overloaded);
    }
    let fits = |w: u64| w.checked_add(next).is_some_and(|n| n <= allowance);
    if fits(before) {
        return Ok(());
    }
    let checkpoint = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
        ))
    });
    // Reobserve on every returned status, including SQL failure. Never infer
    // a physical reset from backlog zero or a successful execute_batch alone.
    let after = physical()?;
    match checkpoint {
        Ok((0, _, _)) if fits(after) => Ok(()),
        Ok(_) => Err(SqliteError::Overloaded),
        Err(e) => Err(e.into()),
    }
}

fn reservation(conn: &Connection) -> Result<u64> {
    let spill: i64 = conn.pragma_query_value(None, "cache_spill", |r| r.get(0))?;
    let heap: i64 = conn.pragma_query_value(None, "hard_heap_limit", |r| r.get(0))?;
    let page: u32 = conn.pragma_query_value(None, "page_size", |r| r.get(0))?;
    if spill != 0 || heap <= 0 || heap as u64 > HEAP {
        return Err(SqliteError::Overloaded);
    }
    let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
    let bulk_disabled: bool = conn.query_row(
        "SELECT sqlite_compileoption_used('DEFAULT_PCACHE_INITSZ=0')",
        [],
        |r| r.get(0),
    )?;
    if mode != "wal" || !bulk_disabled {
        return Err(SqliteError::Overloaded);
    }
    // A lower current readback does not release pages allocated under HEAP.
    envelope(u64::from(page), HEAP).ok_or(SqliteError::Overloaded)
}

/// Reobserve before every COMMIT, including retries on the same transaction.
/// An active transaction cannot checkpoint. Refusal must go through rollback/
/// reconciliation; callers must not replay an outcome that remains unknown.
pub(super) fn admit_commit(
    conn: &Connection,
    mut physical: impl FnMut() -> Result<u64>,
    allowance: u64,
) -> Result<()> {
    if conn.is_autocommit() {
        return Err(SqliteError::TransactionAborted);
    }
    let next = reservation(conn)?;
    let current = physical()?;
    if current.checked_add(next).is_some_and(|n| n <= allowance) {
        Ok(())
    } else {
        Err(SqliteError::Overloaded)
    }
}

pub(super) fn rollback_journal(conn: &Connection) -> Result<()> {
    let mode: String = conn.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
    if mode != "delete" {
        return Err(SqliteError::Overloaded);
    }
    conn.execute_batch("PRAGMA synchronous=FULL; PRAGMA cache_spill=ON; PRAGMA cache_size=-2048")?;
    Ok(())
}

#[cfg(test)]
mod reservation_tests {
    use super::*;
    #[test]
    fn lowered_limit_does_not_reduce_lifetime_reservation() {
        let _heap = super::super::heap::HeapPolicy::install().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let c = Connection::open(dir.path().join("db")).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA cache_spill=OFF; PRAGMA hard_heap_limit=4194304",
        )
        .unwrap();
        assert!(
            admit(&c, || Ok(0), 8 * 1024 * 1024).is_err(),
            "lower readback cannot erase retained-page reservation"
        );
    }
}
