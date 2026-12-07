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

/// Ordinary (not fault-injected) coverage of the admission arithmetic and of
/// when the physical log length is read again.
#[cfg(test)]
mod admission_tests {
    use super::*;
    use std::cell::Cell;

    struct Fixture {
        _dir: tempfile::TempDir,
        _heap: super::super::heap::HeapPolicy,
        wal: std::path::PathBuf,
        conn: Connection,
        next: u64,
    }
    impl Fixture {
        /// A WAL database with committed frames still in its log (autocheckpoint
        /// off, so the length stays put until a checkpoint is asked for).
        fn new() -> Self {
            let heap = super::super::heap::HeapPolicy::install().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(dir.path().join("db")).unwrap();
            conn.busy_timeout(std::time::Duration::ZERO).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA cache_spill=OFF; PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE t(v BLOB); INSERT INTO t VALUES(zeroblob(20000));",
            )
            .unwrap();
            let next = reservation(&conn).unwrap();
            let wal = dir.path().join("db-wal");
            assert!(std::fs::metadata(&wal).unwrap().len() > 0);
            Self {
                _dir: dir,
                _heap: heap,
                wal,
                conn,
                next,
            }
        }
        fn physical(&self) -> u64 {
            std::fs::metadata(&self.wal).unwrap().len()
        }
    }

    #[test]
    fn admission_fits_at_equality_without_a_checkpoint_and_one_over_checkpoints() {
        let f = Fixture::new();
        let wal = f.physical();
        let reads = Cell::new(0u32);
        let observe = || {
            reads.set(reads.get() + 1);
            Ok(f.physical())
        };
        admit(&f.conn, observe, f.next + wal).unwrap();
        assert_eq!(
            (reads.get(), f.physical()),
            (1, wal),
            "an exact fit reads the log once and leaves it alone"
        );
        reads.set(0);
        // One byte over: the checkpoint truncates the log and the length is read again.
        admit(&f.conn, observe, f.next + wal - 1).unwrap();
        assert_eq!((reads.get(), f.physical()), (2, 0));
    }

    #[test]
    fn a_log_that_does_not_shrink_is_refused_after_a_second_observation() {
        let f = Fixture::new();
        let reads = Cell::new(0u32);
        // The truncate succeeds but the length observed afterwards is still too long.
        let result = admit(
            &f.conn,
            || {
                reads.set(reads.get() + 1);
                Ok(f.next + 1)
            },
            f.next,
        );
        assert!(matches!(result, Err(SqliteError::Overloaded)));
        assert_eq!(
            reads.get(),
            1,
            "a log already over the allowance is refused before any checkpoint"
        );
        reads.set(0);
        let result = admit(
            &f.conn,
            || {
                reads.set(reads.get() + 1);
                Ok(if reads.get() == 1 { 1 } else { f.next + 1 })
            },
            f.next,
        );
        assert!(matches!(result, Err(SqliteError::Overloaded)));
        assert_eq!(reads.get(), 2, "the checkpoint's own claim is not believed");
    }

    #[test]
    fn a_busy_checkpoint_is_reobserved_and_still_refuses() {
        let f = Fixture::new();
        // A reader pinned to the current snapshot keeps TRUNCATE from finishing.
        let reader = Connection::open(f.wal.with_file_name("db")).unwrap();
        reader
            .execute_batch("BEGIN; SELECT count(*) FROM t")
            .unwrap();
        f.conn
            .execute_batch("INSERT INTO t VALUES(zeroblob(20000))")
            .unwrap();
        let wal = f.physical();
        let reads = Cell::new(0u32);
        let result = admit(
            &f.conn,
            || {
                reads.set(reads.get() + 1);
                // Even a length that now looks small cannot turn busy into admitted.
                Ok(if reads.get() == 1 { wal } else { 0 })
            },
            f.next + wal - 1,
        );
        assert!(matches!(result, Err(SqliteError::Overloaded)));
        assert_eq!(reads.get(), 2);
    }

    #[test]
    fn a_failed_checkpoint_statement_is_still_followed_by_a_second_observation() {
        let mut f = Fixture::new();
        f.conn
            .authorizer(Some(|ctx: rusqlite::hooks::AuthContext<'_>| {
                match ctx.action {
                    rusqlite::hooks::AuthAction::Pragma { pragma_name, .. }
                        if pragma_name.eq_ignore_ascii_case("wal_checkpoint") =>
                    {
                        rusqlite::hooks::Authorization::Deny
                    }
                    _ => rusqlite::hooks::Authorization::Allow,
                }
            }))
            .unwrap();
        let wal = f.physical();
        let reads = Cell::new(0u32);
        let result = admit(
            &f.conn,
            || {
                reads.set(reads.get() + 1);
                Ok(wal)
            },
            f.next + wal - 1,
        );
        assert!(matches!(result, Err(SqliteError::Sql(_))), "{result:?}");
        assert_eq!(
            reads.get(),
            2,
            "the length is read again on SQL failure too"
        );
    }

    #[test]
    fn commit_admission_reads_the_log_again_on_every_call_at_equality_and_one_over() {
        let f = Fixture::new();
        let wal = f.physical();
        let reads = Cell::new(0u32);
        let reads = &reads;
        let observe = |length: u64| {
            move || {
                reads.set(reads.get() + 1);
                Ok(length)
            }
        };
        // Outside a transaction a commit has nothing to admit.
        assert!(matches!(
            admit_commit(&f.conn, observe(0), f.next),
            Err(SqliteError::TransactionAborted)
        ));
        f.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        admit_commit(&f.conn, observe(wal), f.next + wal).unwrap();
        // The same transaction, retried after the log grew by one byte.
        assert!(matches!(
            admit_commit(&f.conn, observe(wal + 1), f.next + wal),
            Err(SqliteError::Overloaded)
        ));
        // An active transaction is never checkpointed on the way to refusing.
        assert_eq!(f.physical(), wal);
        assert_eq!(reads.get(), 2, "each attempt observes the log itself");
        f.conn.execute_batch("ROLLBACK").unwrap();
    }
}
