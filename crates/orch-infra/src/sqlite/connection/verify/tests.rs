use super::*;
use crate::import::completion::open_integrity_reader;
use rusqlite::{ErrorCode, OpenFlags, Transaction};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

const MODES: [IntegrityMode; 2] = [IntegrityMode::Full, IntegrityMode::Quick];
const WAL_READER_FLAGS: OpenFlags = OpenFlags::SQLITE_OPEN_READ_ONLY
    .union(OpenFlags::SQLITE_OPEN_NO_MUTEX)
    .union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

fn healthy_file(path: &std::path::Path) {
    let database = Connection::open(path).unwrap();
    database
        .execute_batch(
            "CREATE TABLE sample (value INTEGER NOT NULL) STRICT;
             INSERT INTO sample VALUES (7), (9);",
        )
        .unwrap();
}

#[test]
fn healthy_verification_snapshot_keeps_its_rows_and_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.db");
    healthy_file(&path);
    let before = std::fs::read(&path).unwrap();

    let mut verifier = open_integrity_reader(&path).unwrap();
    let snapshot = verifier.transaction().unwrap();
    for mode in MODES {
        assert_eq!(check_integrity(&snapshot, mode), Ok(()));
    }
    assert!(!snapshot.is_autocommit());
    assert_eq!(
        snapshot.query_row("SELECT count(*), sum(value) FROM sample", [], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        }),
        Ok((2, 16))
    );
    snapshot.commit().unwrap();
    drop(verifier);

    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn a_read_only_handle_is_refused_even_over_a_healthy_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.db");
    healthy_file(&path);

    let mut reader = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let snapshot = reader.transaction().unwrap();
    for mode in MODES {
        assert_eq!(
            check_integrity(&snapshot, mode),
            Err(IntegrityFailure::ReadOnly)
        );
    }
    assert!(!snapshot.is_autocommit());
}

fn healthy_wal_writer(path: &std::path::Path) -> Connection {
    let writer = Connection::open(path).unwrap();
    let journal_mode: String = writer
        .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
        .unwrap();
    assert_eq!(journal_mode, "wal");
    writer
        .execute_batch(
            "CREATE TABLE sample (value INTEGER NOT NULL CHECK (value > 0)) STRICT;
             INSERT INTO sample VALUES (1);",
        )
        .unwrap();
    writer
}

#[test]
fn integrity_reader_refuses_writes_in_a_wal_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.db");
    let _writer = healthy_wal_writer(&path);
    let reader = Connection::open_with_flags(&path, WAL_READER_FLAGS).unwrap();
    assert_eq!(
        reader.query_row("SELECT value FROM sample", [], |row| row.get::<_, i64>(0)),
        Ok(1)
    );

    let mut verifier = open_integrity_reader(&path).unwrap();
    let pinned = verifier.transaction().unwrap();
    assert_eq!(
        pinned.query_row("SELECT value FROM sample", [], |row| row.get::<_, i64>(0)),
        Ok(1)
    );
    let write_error = pinned
        .execute("INSERT INTO sample VALUES (2)", [])
        .unwrap_err();
    assert_eq!(write_error.sqlite_error_code(), Some(ErrorCode::ReadOnly));
}

#[test]
fn query_only_wal_snapshot_detects_committed_check_damage_in_both_modes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.db");
    let mut writer = healthy_wal_writer(&path);

    let read_rows = |snapshot: &Transaction<'_>| {
        snapshot
            .query_row("SELECT count(*), min(value) FROM sample", [], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
            })
            .unwrap()
    };
    let mut reader = Connection::open_with_flags(&path, WAL_READER_FLAGS).unwrap();
    let initial = reader.transaction().unwrap();
    assert_eq!(read_rows(&initial), (1, 1));
    initial.commit().unwrap();

    let mut verifier = open_integrity_reader(&path).unwrap();
    assert!(!verifier.is_readonly(MAIN_DB).unwrap());
    let pinned = verifier.transaction().unwrap();
    assert_eq!(read_rows(&pinned), (1, 1));
    assert_eq!(
        MODES.map(|mode| check_integrity(&pinned, mode)),
        [Ok(()); 2]
    );
    // The separate writer commits a synthetic fixture while verification
    // still holds the snapshot of the original row.
    writer
        .pragma_update(None, "ignore_check_constraints", true)
        .unwrap();
    let write = writer.transaction().unwrap();
    assert_eq!(
        write.execute("INSERT INTO sample VALUES (-7)", []).unwrap(),
        1
    );
    write.commit().unwrap();
    writer
        .pragma_update(None, "ignore_check_constraints", false)
        .unwrap();

    assert_eq!(
        MODES.map(|mode| check_integrity(&pinned, mode)),
        [Ok(()); 2]
    );
    assert!(!pinned.is_autocommit());
    assert_eq!(read_rows(&pinned), (1, 1));
    pinned.commit().unwrap();

    let fresh = verifier.transaction().unwrap();
    assert_eq!(read_rows(&fresh), (2, -7));
    assert_eq!(
        MODES.map(|mode| check_integrity(&fresh, mode)),
        [Err(IntegrityFailure::Unhealthy); 2]
    );
    assert!(!fresh.is_autocommit());
    assert_eq!(read_rows(&fresh), (2, -7));
    fresh.commit().unwrap();

    let read_only = reader.transaction().unwrap();
    assert_eq!(read_rows(&read_only), (2, -7));
    assert_eq!(
        MODES.map(|mode| check_integrity(&read_only, mode)),
        [Err(IntegrityFailure::ReadOnly); 2]
    );
    assert!(!read_only.is_autocommit());
    assert_eq!(read_rows(&read_only), (2, -7));
}

#[test]
fn both_modes_reject_damage_without_repair() {
    let mut database = Connection::open_in_memory().unwrap();
    database
        .execute_batch(
            "CREATE TABLE sample (value INTEGER CHECK (value > 0)) STRICT;
             PRAGMA ignore_check_constraints = ON;
             INSERT INTO sample VALUES (-7);
             PRAGMA ignore_check_constraints = OFF;",
        )
        .unwrap();
    let snapshot = database.transaction().unwrap();
    for mode in MODES {
        assert_eq!(
            check_integrity(&snapshot, mode),
            Err(IntegrityFailure::Unhealthy)
        );
    }
    assert!(!snapshot.is_autocommit());
    assert_eq!(
        snapshot.query_row("SELECT value FROM sample", [], |row| row.get::<_, i64>(0)),
        Ok(-7)
    );
}

#[test]
fn only_full_mode_checks_index_contents() {
    let mut database = Connection::open_in_memory().unwrap();
    database
        .execute_batch(
            "CREATE TABLE sample (a INTEGER, b INTEGER) STRICT;
             INSERT INTO sample VALUES (1, 20), (2, 10);
             CREATE INDEX sample_index ON sample(a);
             PRAGMA writable_schema = ON;
             UPDATE sqlite_schema SET sql = 'CREATE INDEX sample_index ON sample(b)'
                WHERE name = 'sample_index';
             PRAGMA writable_schema = RESET;",
        )
        .unwrap();

    // The index retains the contents for a, but its schema now says it indexes b.
    let snapshot = database.transaction().unwrap();
    assert_eq!(check_integrity(&snapshot, IntegrityMode::Quick), Ok(()));
    assert_eq!(
        check_integrity(&snapshot, IntegrityMode::Full),
        Err(IntegrityFailure::Unhealthy)
    );
}

#[test]
fn interruption_is_incomplete_in_both_modes() {
    let mut database = Connection::open_in_memory().unwrap();
    database
        .execute_batch("CREATE TABLE sample (value INTEGER); INSERT INTO sample VALUES (1);")
        .unwrap();
    let interrupted = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&interrupted);
    database
        .progress_handler(1, Some(move || flag.load(Ordering::Relaxed)))
        .unwrap();
    let snapshot = database.transaction().unwrap();
    interrupted.store(true, Ordering::Relaxed);

    for mode in MODES {
        assert_eq!(
            check_integrity(&snapshot, mode),
            Err(IntegrityFailure::Incomplete(Some(
                rusqlite::ffi::SQLITE_INTERRUPT
            )))
        );
    }
    interrupted.store(false, Ordering::Relaxed);
    assert_eq!(check_integrity(&snapshot, IntegrityMode::Full), Ok(()));
}

#[test]
fn requires_exactly_one_lowercase_text_ok_row() {
    let database = Connection::open_in_memory().unwrap();
    for (sql, expected) in [
        ("SELECT 'ok'", true),
        ("SELECT 'ok' WHERE 0", false),
        ("SELECT 'OK'", false),
        ("SELECT X'6f6b'", false),
        ("SELECT NULL", false),
        ("SELECT 'ok' UNION ALL SELECT 'ok'", false),
    ] {
        let mut statement = database.prepare(sql).unwrap();
        assert_eq!(
            exactly_one_ok(statement.query([]).unwrap()).unwrap(),
            expected
        );
    }
}

#[test]
fn a_rolled_back_snapshot_is_incomplete() {
    let mut database = Connection::open_in_memory().unwrap();
    let snapshot = database.transaction().unwrap();
    snapshot.execute_batch("ROLLBACK").unwrap();

    for mode in MODES {
        assert_eq!(
            check_integrity(&snapshot, mode),
            Err(IntegrityFailure::Incomplete(None))
        );
    }
}

#[test]
fn ok_followed_by_a_step_error_is_incomplete() {
    let database = Connection::open_in_memory().unwrap();
    let mut statement = database
        .prepare("SELECT 'ok' UNION ALL SELECT abs(-9223372036854775808)")
        .unwrap();
    assert!(exactly_one_ok(statement.query([]).unwrap()).is_err());
}
