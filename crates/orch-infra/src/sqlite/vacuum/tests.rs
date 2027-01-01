use super::*;
use crate::data_dir::{
    LockKind,
    stopped::{StoppedGuard, tests::snapshot},
};
use crate::sqlite::{
    ConnectionRole, Synchronous, corrupt_root_page, migrations::migrate, open_connection,
};
use rusqlite::{Connection, types::Value};
use std::{
    fs,
    io::{Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::PathBuf,
};

const GIB: u64 = 1 << 30;

fn holder(kind: LockKind) -> Holder {
    Holder {
        kind,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// Invented rows in tables that order by a position column, by an implicit row
/// id, by a primary key and by an AUTOINCREMENT number, with freed pages.
fn seed(conn: &Connection) {
    conn.execute_batch(
        "BEGIN;
         INSERT INTO daemon_config VALUES ('b-key','second',1), ('a-key','first',1);
         INSERT INTO tasks (project_id,id,title,description,status,priority,attempts,
           max_attempts,position,created_by_kind,created_at,updated_at,revision)
         VALUES ('p','tsk_c','third','invented','todo',1,0,3,0,'owner',1,1,1),
                ('p','tsk_a','first','invented','todo',1,0,3,2,'owner',1,1,1),
                ('p','tsk_b','second','invented','todo',1,0,3,1,'owner',1,1,1);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<200)
         INSERT INTO templates (project_id,name,body,position,revision)
           SELECT 'p', printf('t%03d',i), hex(zeroblob(2048)), 200-i, 1 FROM n;
         DELETE FROM templates WHERE rowid%2=0;
         INSERT INTO run_events VALUES ('p','run_b',2,1,'note','{}'), ('p','run_a',1,1,'note','{}');
         INSERT INTO restart_sessions (identity,lineage) VALUES
           ('11111111111111111111111111111111','l'),
           ('22222222222222222222222222222222','l'),
           ('33333333333333333333333333333333','l');
         INSERT INTO restart_head VALUES (1,2);
         DELETE FROM restart_sessions WHERE sequence=3;
         COMMIT;",
    )
    .unwrap();
}

/// A stopped data directory with a migrated, seeded database.
fn fixture() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    let data = DataDir::acquire(&path, &holder(LockKind::Daemon)).unwrap();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&data, &mut conn).unwrap();
    seed(&conn);
    drop(conn);
    (temp, path)
}

fn raw(path: &Path) -> Connection {
    Connection::open(path.join("orch.db")).unwrap()
}

/// Every table in its stored order, with row ids where a table has them, and
/// the whole schema.
fn contents(path: &Path) -> Vec<String> {
    let conn = raw(path);
    let mut out = Vec::new();
    let mut read = |sql: &str| {
        let Ok(mut statement) = conn.prepare(sql) else {
            return false;
        };
        let width = statement.column_count();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let values = (0..width)
                .map(|i| row.get::<_, Value>(i).unwrap())
                .collect::<Vec<_>>();
            out.push(format!("{sql}: {values:?}"));
        }
        true
    };
    assert!(read(
        "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name"
    ));
    assert!(read("PRAGMA user_version"));
    assert!(read("PRAGMA application_id"));
    let tables = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    for table in tables {
        if !read(&format!("SELECT rowid,* FROM \"{table}\" ORDER BY rowid")) {
            assert!(read(&format!("SELECT * FROM \"{table}\"")));
        }
    }
    out
}

fn pragma(path: &Path, name: &str) -> i64 {
    raw(path)
        .pragma_query_value(None, name, |row| row.get(0))
        .unwrap()
}

fn length(path: &Path, name: &str) -> u64 {
    fs::metadata(path.join(name)).map_or(0, |m| m.len())
}

fn inode(path: &Path) -> u64 {
    fs::metadata(path.join("orch.db")).unwrap().ino()
}

/// Room for any synthetic database, on a filesystem whose floor is 5 GiB.
fn roomy(_: &DataDir) -> super::super::Result<DiskSpace> {
    Ok(DiskSpace {
        available: 20 * GIB,
        total: 50 * GIB,
    })
}

fn exactly(available: u64, total: u64) -> impl FnOnce(&DataDir) -> super::super::Result<DiskSpace> {
    move |_| Ok(DiskSpace { available, total })
}

fn vacuum(path: &Path, holder: &Holder) -> Result<(), VacuumError> {
    vacuum_at(path, holder, DiskSpace::read, &mut |_| Ok(()))
}

fn run(path: &Path) -> Result<(), VacuumError> {
    vacuum_at(path, &holder(LockKind::Vacuum), roomy, &mut |_| Ok(()))
}

/// The data directory without the lock file, whose holder record an admitted
/// command rewrites.
fn unlocked(path: &Path) -> impl PartialEq + std::fmt::Debug {
    let mut entries = snapshot(path);
    entries.remove(Path::new("orch.lock")).unwrap();
    entries
}

fn assert_no_scratch(path: &Path) {
    for name in STAGED_NAMES {
        assert!(!path.join(name).exists(), "{name} was left");
    }
}

fn assert_released(path: &Path) {
    drop(DataDir::acquire(path, &holder(LockKind::Daemon)).unwrap());
}

fn assert_refused(result: Result<(), VacuumError>, reason: &str) {
    match result {
        Err(VacuumError::Rebuild(error)) => {
            assert!(error.to_string().contains(reason), "{error}");
        }
        other => panic!("expected a refusal naming {reason:?}, got {other:?}"),
    }
}

/// Overwrite the root page of `table` in a closed database file.
fn damage(database: &Path, table: &str) {
    let conn = Connection::open(database).unwrap();
    let root: i64 = conn
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name=?1",
            [table],
            |row| row.get(0),
        )
        .unwrap();
    let size: i64 = conn
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap();
    drop(conn);
    let mut file = fs::OpenOptions::new().write(true).open(database).unwrap();
    file.seek(SeekFrom::Start(((root - 1) * size) as u64))
        .unwrap();
    file.write_all(&[0xff]).unwrap();
}

#[test]
fn rebuilds_offline_and_keeps_every_row_and_order() {
    let (_temp, path) = fixture();
    let before = contents(&path);
    let size = length(&path, "orch.db");
    let replaced = inode(&path);
    assert!(pragma(&path, "freelist_count") > 0);

    run(&path).unwrap();

    assert_ne!(inode(&path), replaced);
    assert!(length(&path, "orch.db") < size);
    assert_no_scratch(&path);
    for name in ["orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        assert!(!path.join(name).exists(), "{name} was left");
    }
    let mode = fs::metadata(path.join("orch.db"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    // The stored journal mode, read from the header before any connection.
    assert_eq!(fs::read(path.join("orch.db")).unwrap()[18..20], [2, 2]);
    assert_eq!(pragma(&path, "freelist_count"), 0);
    assert_eq!(contents(&path), before);
    // The AUTOINCREMENT high-water mark survives: a deleted number stays used.
    let conn = raw(&path);
    conn.execute_batch(
        "INSERT INTO restart_sessions (identity,lineage)
         VALUES ('44444444444444444444444444444444','l')",
    )
    .unwrap();
    assert_eq!(conn.last_insert_rowid(), 4);
    drop(conn);
    assert_released(&path);
}

#[test]
fn needs_the_database_size_above_the_floor() {
    let (_temp, path) = fixture();
    let size = length(&path, "orch.db");
    // 200 GiB: 5 percent is 10 GiB and passes the fixed 5 GiB.
    for (total, floor) in [(50 * GIB, 5 * GIB), (200 * GIB, 10 * GIB)] {
        let before = unlocked(&path);
        let error = vacuum_at(
            &path,
            &holder(LockKind::Vacuum),
            exactly(floor + size - 1, total),
            &mut |step| panic!("{step:?} after a space refusal"),
        )
        .unwrap_err();
        assert!(
            matches!(error, VacuumError::Space { available, required }
                if available == floor + size - 1 && required == floor + size),
            "{error:?}"
        );
        assert_eq!(unlocked(&path), before);
    }
    vacuum_at(
        &path,
        &holder(LockKind::Vacuum),
        exactly(5 * GIB + size, 50 * GIB),
        &mut |_| Ok(()),
    )
    .unwrap();
}

#[test]
fn unknown_free_space_refuses_before_any_change() {
    let (_temp, path) = fixture();
    let before = unlocked(&path);
    let unmeasured = vacuum_at(
        &path,
        &holder(LockKind::Vacuum),
        exactly(u64::MAX, 0),
        &mut |_| Ok(()),
    );
    assert_refused(unmeasured, "free space is unknown");
    let failed = vacuum_at(
        &path,
        &holder(LockKind::Vacuum),
        |_| Err(io::Error::other("synthetic probe failure").into()),
        &mut |_| Ok(()),
    );
    assert_refused(failed, "synthetic probe failure");
    assert_eq!(unlocked(&path), before);
}

#[test]
fn a_requirement_that_overflows_is_never_admitted() {
    let space = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    assert!(matches!(
        admit_space(space, u64::MAX),
        Err(VacuumError::Space {
            required: u64::MAX,
            ..
        })
    ));
    assert!(admit_space(space, 1).is_ok());
}

/// The state a killed daemon leaves: committed rows that are only in the log.
#[test]
fn counts_the_log_and_keeps_the_rows_that_are_only_there() {
    let (_temp, path) = fixture();
    let killed = tempfile::tempdir().unwrap();
    let crashed = killed.path().join("data");
    drop(DataDir::acquire(&crashed, &holder(LockKind::Daemon)).unwrap());
    let data = DataDir::acquire(&path, &holder(LockKind::Daemon)).unwrap();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    conn.execute_batch("INSERT INTO daemon_config VALUES ('only-in-log','kept',1)")
        .unwrap();
    for name in ["orch.db", "orch.db-wal"] {
        fs::copy(path.join(name), crashed.join(name)).unwrap();
    }
    drop(conn);
    let need = 5 * GIB + length(&crashed, "orch.db") + length(&crashed, "orch.db-wal");
    assert!(length(&crashed, "orch.db-wal") > 0);

    let before = unlocked(&crashed);
    let error = vacuum_at(
        &crashed,
        &holder(LockKind::Vacuum),
        exactly(need - 1, 50 * GIB),
        &mut |_| Ok(()),
    )
    .unwrap_err();
    assert!(
        matches!(error, VacuumError::Space { required, .. } if required == need),
        "{error:?}"
    );
    assert_eq!(unlocked(&crashed), before);

    vacuum_at(
        &crashed,
        &holder(LockKind::Vacuum),
        exactly(need, 50 * GIB),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(!crashed.join("orch.db-wal").exists());
    let kept: String = raw(&crashed)
        .query_row(
            "SELECT value FROM daemon_config WHERE key='only-in-log'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(kept, "kept");
}

#[test]
fn a_pending_restore_refuses_without_changes() {
    let (_temp, path) = fixture();
    fs::write(path.join("restore-in-progress"), b"").unwrap();
    let before = snapshot(&path);
    let error = vacuum(&path, &holder(LockKind::Vacuum)).unwrap_err();
    assert!(
        matches!(error, VacuumError::Custody(DataDirError::UnfinishedRestore)),
        "{error:?}"
    );
    assert_eq!(snapshot(&path), before);
}

#[test]
fn never_creates_a_directory_or_a_database() {
    let (temp, path) = fixture();
    let before = snapshot(temp.path());
    let absent = vacuum(&temp.path().join("absent"), &holder(LockKind::Vacuum));
    assert!(
        matches!(&absent, Err(VacuumError::Custody(e)) if e.exit_code() == 2),
        "{absent:?}"
    );
    assert_eq!(snapshot(temp.path()), before);

    fs::remove_file(path.join("orch.db")).unwrap();
    let before = snapshot(&path);
    let missing = vacuum(&path, &holder(LockKind::Vacuum));
    assert!(
        matches!(&missing, Err(VacuumError::Custody(e)) if e.exit_code() == 2),
        "{missing:?}"
    );
    assert_eq!(snapshot(&path), before);

    fs::write(path.join("orch.db"), b"").unwrap();
    fs::set_permissions(path.join("orch.db"), fs::Permissions::from_mode(0o600)).unwrap();
    let before = unlocked(&path);
    assert_refused(run(&path), "the database is empty");
    assert_eq!(unlocked(&path), before);
}

#[test]
fn a_held_directory_is_refused_without_changes() {
    let (_temp, path) = fixture();
    let data = DataDir::acquire(&path, &holder(LockKind::Daemon)).unwrap();
    let before = snapshot(&path);
    let error = vacuum(&path, &holder(LockKind::Vacuum)).unwrap_err();
    assert!(
        matches!(&error, VacuumError::Custody(e @ DataDirError::Held(_)) if e.exit_code() == 4),
        "{error:?}"
    );
    assert!(error.to_string().contains("daemon"), "{error}");
    assert_eq!(snapshot(&path), before);
    drop(data);
}

#[test]
fn holds_the_directory_from_the_first_step_to_the_last() {
    let (_temp, path) = fixture();
    let mut steps = Vec::new();
    vacuum_at(&path, &holder(LockKind::Vacuum), roomy, &mut |step| {
        steps.push(step);
        for refused in [
            DataDir::acquire(&path, &holder(LockKind::Daemon)).map(drop),
            StoppedGuard::acquire(&path).map(drop),
        ] {
            let error = refused.unwrap_err();
            assert_eq!(error.exit_code(), 4, "{step:?}");
            assert!(error.to_string().contains("vacuum"), "{error}");
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(steps, [Step::Copy, Step::Verify, Step::Publish, Step::Sync]);
    assert_released(&path);
}

#[test]
fn a_failure_before_the_rename_keeps_the_database_and_no_scratch() {
    for failing in [Step::Copy, Step::Verify, Step::Publish] {
        let (_temp, path) = fixture();
        let bytes = fs::read(path.join("orch.db")).unwrap();
        let replaced = inode(&path);
        let result = vacuum_at(&path, &holder(LockKind::Vacuum), roomy, &mut |step| {
            if step == failing {
                return Err(io::Error::other("synthetic stop"));
            }
            Ok(())
        });
        assert_refused(result, "synthetic stop");
        assert_eq!(inode(&path), replaced, "{failing:?}");
        assert_eq!(fs::read(path.join("orch.db")).unwrap(), bytes);
        assert_no_scratch(&path);
        assert_released(&path);
    }
}

#[test]
fn a_failure_after_the_rename_leaves_the_complete_rebuild() {
    let (_temp, path) = fixture();
    let before = contents(&path);
    let replaced = inode(&path);
    let result = vacuum_at(&path, &holder(LockKind::Vacuum), roomy, &mut |step| {
        if step == Step::Sync {
            return Err(io::Error::other("synthetic stop"));
        }
        Ok(())
    });
    assert_refused(result, "synthetic stop");
    assert_ne!(inode(&path), replaced);
    assert_no_scratch(&path);
    assert_eq!(contents(&path), before);
}

#[test]
fn reclaims_what_a_stopped_attempt_left_before_measuring() {
    let (_temp, path) = fixture();
    let before = contents(&path);
    for name in STAGED_NAMES {
        fs::write(path.join(name), b"left by a stopped attempt").unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    vacuum_at(
        &path,
        &holder(LockKind::Vacuum),
        |data| {
            assert_no_scratch(&path);
            roomy(data)
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_no_scratch(&path);
    assert_eq!(contents(&path), before);
}

#[test]
fn a_damaged_database_is_never_replaced() {
    let (_temp, path) = fixture();
    let data = DataDir::acquire(&path, &holder(LockKind::Daemon)).unwrap();
    corrupt_root_page(&data, "templates");
    drop(data);
    let bytes = fs::read(path.join("orch.db")).unwrap();
    let replaced = inode(&path);
    let result = vacuum_at(&path, &holder(LockKind::Vacuum), roomy, &mut |step| {
        panic!("{step:?} on a damaged database")
    });
    assert_refused(result, "integrity_check");
    assert_eq!(inode(&path), replaced);
    assert_eq!(fs::read(path.join("orch.db")).unwrap(), bytes);
    assert_no_scratch(&path);
}

#[test]
fn a_broken_reference_is_never_replaced() {
    let (_temp, path) = fixture();
    raw(&path)
        .execute_batch("PRAGMA foreign_keys=OFF; UPDATE restart_head SET session=99")
        .unwrap();
    let replaced = inode(&path);
    assert_refused(run(&path), "foreign_key_check");
    assert_eq!(inode(&path), replaced);
    assert_no_scratch(&path);
}

#[test]
fn a_damaged_rebuild_is_never_published() {
    let (_temp, path) = fixture();
    let bytes = fs::read(path.join("orch.db")).unwrap();
    let replaced = inode(&path);
    let result = vacuum_at(&path, &holder(LockKind::Vacuum), roomy, &mut |step| {
        assert_ne!(step, Step::Publish);
        if step == Step::Verify {
            damage(&path.join(STAGED), "templates");
        }
        Ok(())
    });
    assert_refused(result, "integrity_check");
    assert_eq!(inode(&path), replaced);
    assert_eq!(fs::read(path.join("orch.db")).unwrap(), bytes);
    assert_no_scratch(&path);
}

#[test]
fn a_newer_schema_is_refused_without_changes() {
    let (_temp, path) = fixture();
    raw(&path).execute_batch("PRAGMA user_version=99").unwrap();
    let bytes = fs::read(path.join("orch.db")).unwrap();
    let result = run(&path);
    assert!(
        matches!(
            result,
            Err(VacuumError::Rebuild(SqliteError::NewerSchema {
                database: 99,
                ..
            }))
        ),
        "{result:?}"
    );
    assert_eq!(fs::read(path.join("orch.db")).unwrap(), bytes);
    assert_no_scratch(&path);
}

/// The directory lock keeps another orch out, not another SQLite program. The
/// database is not replaced under one that has it open.
#[test]
fn a_database_that_another_connection_keeps_open_is_not_replaced() {
    let (_temp, path) = fixture();
    let before = contents(&path);
    let other = raw(&path);
    other
        .query_row("SELECT count(*) FROM templates", [], |_| Ok(()))
        .unwrap();
    let replaced = inode(&path);
    assert_refused(run(&path), "open elsewhere");
    assert_eq!(inode(&path), replaced);
    assert_no_scratch(&path);
    drop(other);
    assert_eq!(contents(&path), before);
}

/// Waits out the writer's busy timeout of 5 s.
#[test]
fn a_reader_that_holds_the_log_is_refused_before_the_rebuild() {
    let (_temp, path) = fixture();
    let reader = raw(&path);
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM templates;")
        .unwrap();
    raw(&path)
        .execute_batch("INSERT INTO daemon_config VALUES ('later','row',1)")
        .unwrap();
    let replaced = inode(&path);
    let result = vacuum_at(&path, &holder(LockKind::Vacuum), roomy, &mut |step| {
        panic!("{step:?} while the log is held")
    });
    assert_refused(result, "open elsewhere");
    assert_eq!(inode(&path), replaced);
    assert_no_scratch(&path);
}

/// An invented project whose pointer file names `p`, beside a stopped data
/// directory.
fn project() -> tempfile::TempDir {
    let project = tempfile::tempdir().expect("make an invented project");
    fs::write(project.path().join(".orch-project"), b"p\n").expect("write the pointer");
    project
}

fn offline(
    project: &Path,
    data: &Path,
    space: impl FnOnce(&DataDir) -> super::super::Result<DiskSpace>,
) -> Result<(), Refusal> {
    offline_at(
        &Place {
            project,
            data_home: &project.join("no-home"),
            data_dir: Some(data),
            holder: &holder(LockKind::Vacuum),
        },
        space,
        &mut |_| Ok(()),
    )
}

#[test]
fn the_offline_form_finds_the_recorded_directory_and_keeps_rows_and_order() {
    let (_temp, path) = fixture();
    let project = project();
    let home = project.path().join("home");
    crate::data_dir::paths::write_project_record(&home, "p", &path).expect("record the project");
    let before = contents(&path);
    let replaced = inode(&path);

    offline_at(
        &Place {
            project: project.path(),
            data_home: &home,
            data_dir: None,
            holder: &holder(LockKind::Vacuum),
        },
        roomy,
        &mut |_| Ok(()),
    )
    .expect("vacuum the stopped directory");

    assert_ne!(inode(&path), replaced);
    assert_eq!(contents(&path), before);
    assert_released(&path);
}

#[test]
fn the_offline_form_refuses_a_held_directory_without_changes() {
    let (_temp, path) = fixture();
    let project = project();
    let data = DataDir::acquire(&path, &holder(LockKind::Daemon)).expect("hold the directory");
    let before = snapshot(&path);
    let refusal = offline(project.path(), &path, roomy).expect_err("a held directory");
    assert_eq!(refusal.exit_code(), 4);
    assert!(!refusal.quota_exceeded(), "{refusal}");
    assert!(refusal.to_string().contains("daemon"), "{refusal}");
    assert_eq!(snapshot(&path), before);
    drop(data);
}

#[test]
fn the_offline_form_types_a_space_shortage_as_quota_exceeded() {
    let (_temp, path) = fixture();
    let project = project();
    let size = length(&path, "orch.db");
    let before = unlocked(&path);
    let refusal = offline(project.path(), &path, exactly(5 * GIB + size - 1, 50 * GIB))
        .expect_err("one byte short");
    assert!(refusal.quota_exceeded(), "{refusal}");
    assert_eq!(refusal.exit_code(), 1);
    assert!(
        refusal.to_string().starts_with("quota_exceeded: "),
        "{refusal}"
    );
    assert_eq!(unlocked(&path), before);
    assert_released(&path);

    offline(project.path(), &path, exactly(5 * GIB + size, 50 * GIB)).expect("equality passes");
}

#[test]
fn the_offline_form_refuses_an_unusable_pointer_without_changes() {
    let (_temp, path) = fixture();
    let before = snapshot(&path);
    let project = tempfile::tempdir().expect("make an invented project");
    let absent = offline(project.path(), &path, roomy).expect_err("no pointer");
    fs::write(project.path().join(".orch-project"), b"p").expect("write a cut pointer");
    let cut = offline(project.path(), &path, roomy).expect_err("no newline");
    for refusal in [absent, cut] {
        assert_eq!(refusal.exit_code(), 1, "{refusal}");
        assert!(!refusal.quota_exceeded(), "{refusal}");
    }
    assert_eq!(snapshot(&path), before);
}
