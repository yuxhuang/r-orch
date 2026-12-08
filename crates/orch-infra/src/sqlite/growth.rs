//! Physical growth admission for one offline import destination: the SQLite heap
//! and write-ahead-log allowances every writer admission reserves beside the
//! shared memory ledger, checked before a write transaction begins and again
//! before each COMMIT attempt.
use super::{Result, SqliteError};
use crate::sqlite::statement_cache::CompiledQuery as _;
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
    let checkpoint = conn.compiled_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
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
    let spill: i64 = conn.compiled_row("PRAGMA cache_spill", [], |r| r.get(0))?;
    let heap: i64 = conn.compiled_row("PRAGMA hard_heap_limit", [], |r| r.get(0))?;
    let page: u32 = conn.compiled_row("PRAGMA page_size", [], |r| r.get(0))?;
    if spill != 0 || heap <= 0 || heap as u64 > HEAP {
        return Err(SqliteError::Overloaded);
    }
    let mode: String = conn.compiled_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    let bulk_disabled: bool = conn.compiled_row(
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

/// Pause between attempts at the journal-mode switch while another connection
/// is attached.
const SWITCH_PAUSE: std::time::Duration = std::time::Duration::from_millis(5);

/// Leave the write-ahead log for the rollback journal. SQLite refuses this
/// switch at once with `SQLITE_BUSY`, without calling the busy handler, while
/// any other connection is attached to the database; a short-lived reader on a
/// fresh destination is enough. Only that refusal is retried, and only for the
/// connection's own busy timeout (5 s for every connection this crate opens),
/// so the switch never waits longer than any other statement does. Every other
/// error, an exhausted budget and a mode other than `delete` are refused as
/// before.
pub(super) fn rollback_journal(conn: &Connection) -> Result<()> {
    rollback_journal_with(conn, || ())
}

/// `rollback_journal`, calling `busy` before each pause after a refused attempt.
fn rollback_journal_with(conn: &Connection, mut busy: impl FnMut()) -> Result<()> {
    let budget: i64 = conn.pragma_query_value(None, "busy_timeout", |r| r.get(0))?;
    let deadline = std::time::Instant::now()
        + std::time::Duration::from_millis(u64::try_from(budget).unwrap_or(0));
    let mode: String = loop {
        match conn.compiled_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0)) {
            Err(rusqlite::Error::SqliteFailure(e, _))
                if e.code == rusqlite::ErrorCode::DatabaseBusy
                    && std::time::Instant::now() < deadline =>
            {
                busy();
                std::thread::sleep(SWITCH_PAUSE);
            }
            other => break other?,
        }
    };
    if mode != "delete" {
        return Err(SqliteError::Overloaded);
    }
    conn.execute_batch("PRAGMA synchronous=FULL; PRAGMA cache_spill=ON; PRAGMA cache_size=-2048")?;
    Ok(())
}

/// The switch to the rollback journal while other connections are attached,
/// driven by a reader held open by the test rather than by timing.
#[cfg(test)]
mod journal_switch_tests {
    use super::*;
    use rusqlite::{ErrorCode, OpenFlags};
    use std::cell::Cell;
    use std::time::{Duration, Instant};

    struct Fixture {
        _dir: tempfile::TempDir,
        path: std::path::PathBuf,
        writer: Connection,
    }

    /// A populated database in WAL mode and a writer connection on it.
    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orch.db");
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(a); INSERT INTO t VALUES (1);")
            .unwrap();
        Fixture {
            _dir: dir,
            path,
            writer,
        }
    }

    /// A second connection inside an open read transaction: the shape of the
    /// short-lived readers that attach to a destination while it starts.
    fn reader(f: &Fixture) -> Connection {
        let reader =
            Connection::open_with_flags(&f.path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        reader
            .execute_batch("BEGIN; SELECT count(*) FROM t")
            .unwrap();
        reader
    }

    fn mode(conn: &Connection) -> String {
        conn.pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn an_attached_reader_refuses_the_single_attempt_at_once() {
        let f = fixture();
        let _reader = reader(&f);
        let started = Instant::now();
        let refused = f
            .writer
            .query_row("PRAGMA journal_mode=DELETE", [], |r| r.get::<_, String>(0))
            .unwrap_err();
        assert!(
            matches!(refused, rusqlite::Error::SqliteFailure(ref e, _) if e.code == ErrorCode::DatabaseBusy),
            "{refused:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the busy timeout is not honoured by this statement"
        );
        assert_eq!(mode(&f.writer), "wal");
    }

    #[test]
    fn a_reader_that_detaches_after_the_first_refusal_lets_the_switch_finish() {
        let f = fixture();
        let mut held = Some(reader(&f));
        let refusals = Cell::new(0u32);
        rollback_journal_with(&f.writer, || {
            refusals.set(refusals.get() + 1);
            // Release only after a refusal was seen, so the switch cannot have
            // succeeded on its first attempt.
            held.take();
        })
        .unwrap();
        assert_eq!(refusals.get(), 1, "one refused attempt, then success");
        assert_eq!(mode(&f.writer), "delete");
        let synchronous: i64 = f
            .writer
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(synchronous, 2, "the rest of the switch still applies");
        let spill: i64 = f
            .writer
            .pragma_query_value(None, "cache_spill", |r| r.get(0))
            .unwrap();
        assert_ne!(spill, 0);
    }

    #[test]
    fn a_reader_that_never_detaches_is_refused_busy_after_the_connection_budget() {
        let f = fixture();
        f.writer.busy_timeout(Duration::from_millis(250)).unwrap();
        let reader = reader(&f);
        let refusals = Cell::new(0u32);
        let started = Instant::now();
        let error =
            rollback_journal_with(&f.writer, || refusals.set(refusals.get() + 1)).unwrap_err();
        let waited = started.elapsed();
        assert!(error.is_busy(), "{error:?}");
        assert!(refusals.get() >= 2, "retried, not refused once");
        assert!(waited >= Duration::from_millis(250), "{waited:?}");
        assert!(
            waited < Duration::from_secs(5),
            "bounded by the connection's own budget: {waited:?}"
        );
        assert_eq!(mode(&f.writer), "wal", "a refused switch changes nothing");
        // The refusal is not sticky: the same connection switches once the
        // reader is gone.
        drop(reader);
        rollback_journal(&f.writer).unwrap();
        assert_eq!(mode(&f.writer), "delete");
    }

    #[test]
    fn no_budget_means_one_attempt() {
        let f = fixture();
        f.writer.busy_timeout(Duration::ZERO).unwrap();
        let _reader = reader(&f);
        let refusals = Cell::new(0u32);
        let error =
            rollback_journal_with(&f.writer, || refusals.set(refusals.get() + 1)).unwrap_err();
        assert!(error.is_busy(), "{error:?}");
        assert_eq!(refusals.get(), 0);
    }

    #[test]
    fn a_database_that_cannot_leave_its_mode_is_refused_not_retried() {
        // An in-memory database reports `memory` for the requested `delete`.
        let conn = Connection::open_in_memory().unwrap();
        let refusals = Cell::new(0u32);
        let error = rollback_journal_with(&conn, || refusals.set(refusals.get() + 1)).unwrap_err();
        assert!(matches!(error, SqliteError::Overloaded), "{error:?}");
        assert_eq!(refusals.get(), 0);
    }

    #[test]
    fn an_error_other_than_busy_is_not_retried() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orch.db");
        std::fs::write(&path, vec![0xA5; 4096]).unwrap();
        let conn = Connection::open(&path).unwrap();
        let refusals = Cell::new(0u32);
        let error = rollback_journal_with(&conn, || refusals.set(refusals.get() + 1)).unwrap_err();
        assert_eq!(refusals.get(), 0, "{error:?}");
        assert!(
            matches!(
                &error,
                SqliteError::Sql(rusqlite::Error::SqliteFailure(e, _)) if e.code == ErrorCode::NotADatabase
            ),
            "{error:?}"
        );
    }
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
