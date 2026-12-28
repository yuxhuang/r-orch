//! Synthetic checks for the E604 reader limits that can be reached without root.
use super::{
    confirm::{self, Consent, HistoryMark, Preview, ReplacedState},
    *,
};
use rusqlite::{OpenFlags, config::DbConfig};
use std::{
    fs::{self, File},
    os::unix::fs::MetadataExt,
};

/// A valid readable database with two identities and a token, copied as an R124 backup.
fn fixture() -> (tempfile::TempDir, DataDir) {
    let temp = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &temp.path().join("data"),
        &Holder {
            kind: LockKind::Restore,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&data, &mut conn).unwrap();
    conn.execute(
        "INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at)
         VALUES('tkn_example','local_worker','synthetic-hash',0)",
        [],
    )
    .unwrap();
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    drop(conn);

    let backup_path = temp.path().join("backup");
    ConfinedDir::create(&backup_path).unwrap();
    let bytes = fs::read(data.database_path()).unwrap();
    fs::write(backup_path.join("orch.db"), &bytes).unwrap();
    fs::write(
        backup_path.join("manifest.json"),
        serde_json::to_vec(&serde_json::json!({
            "kind": "database_only",
            "schema_version": crate::sqlite::migrations::SCHEMA_VERSION,
            "files": [{
                "name": "orch.db",
                "size": bytes.len(),
                "sha256": BlobHash::of(&bytes).to_string(),
            }],
        }))
        .unwrap(),
    )
    .unwrap();
    (temp, data)
}

/// The bytes of each live database member, `None` for one that is not there.
fn members(data: &DataDir) -> [Option<Vec<u8>>; 4] {
    ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"]
        .map(|name| fs::read(data.database_path().with_file_name(name)).ok())
}

/// Confirm with `--yes` and return what was shown.
fn preview(temp: &tempfile::TempDir, data: &DataDir) -> Vec<Preview> {
    let backup_path = temp.path().join("backup");
    let backup = ConfinedDir::open(&backup_path).unwrap();
    let bytes = fs::read(backup_path.join("orch.db")).unwrap();
    let hash = BlobHash::of(&bytes).to_string();
    let pre = Preconditions {
        backup: &backup,
        kind: Kind::DatabaseOnly,
        schema_version: crate::sqlite::migrations::SCHEMA_VERSION as u32,
        files: &[Entry {
            name: "orch.db",
            size: bytes.len() as u64,
            sha256: &hash,
        }],
        task_ids_and_workspaces_checked: true,
        no_recorded_process_alive: true,
        confirmed: false,
        space_checked: true,
        generations: Generations {
            replaced_file: 1,
            replaced_database: 1,
            backup: 1,
        },
        project_directory: None,
    };
    let mut events = Vec::new();
    let confirmed = confirm::confirm(
        data,
        &pre,
        &backup_path,
        &mut |event| {
            events.push(event);
            Ok(())
        },
        Consent::Flag,
    )
    .unwrap();
    assert_eq!(confirmed.confirmation(), Confirmation::Yes);
    events
}

fn confirm_unknown(temp: &tempfile::TempDir, data: &DataDir) {
    let events = preview(temp, data);
    let [
        Preview::State(ReplacedState::Unreadable),
        Preview::Warning(first),
        Preview::Identity(owner),
        Preview::Identity(worker),
        Preview::Token(token),
        Preview::Warning(last),
    ] = events.as_slice()
    else {
        panic!("expected both warnings and all preview rows: {events:?}");
    };
    assert_eq!(first, last);
    assert_eq!(
        [owner.mark, worker.mark, token.mark],
        [HistoryMark::Unknown; 3]
    );
}

#[test]
fn a_pending_rollback_journal_leaves_every_history_mark_unknown() {
    let (temp, data) = fixture();
    let database = data.database_path();
    let journal = database.with_file_name("orch.db-journal");
    // Copy an open transaction after its page cache spilled into the database
    // and put the copy back: what a crash in the middle of it leaves.
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=DELETE;
         CREATE TABLE filler(bytes BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<64)
         INSERT INTO filler SELECT zeroblob(4096) FROM n;",
    )
    .unwrap();
    let committed = fs::read(&database).unwrap();
    conn.execute_batch(
        "PRAGMA cache_size=1;
         BEGIN IMMEDIATE;
         UPDATE identities SET enabled=0, disabled_at=1 WHERE id='local_worker';
         UPDATE filler SET bytes=randomblob(4096);",
    )
    .unwrap();
    let spilled = fs::read(&database).unwrap();
    let pending = fs::read(&journal).unwrap();
    conn.execute_batch("ROLLBACK").unwrap();
    conn.close().unwrap();
    assert_ne!(spilled, committed);
    fs::write(&database, &spilled).unwrap();
    fs::write(&journal, &pending).unwrap();
    // SQLite agrees that nothing can be read before this journal is rolled back.
    let read_only =
        Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let error = read_only
        .query_row("SELECT COUNT(*) FROM identities", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_err();
    assert_eq!(
        error.sqlite_error().map(|e| e.extended_code),
        Some(rusqlite::ffi::SQLITE_READONLY_ROLLBACK)
    );
    drop(read_only);
    let before = members(&data);
    let names = data.root().list().unwrap();

    confirm_unknown(&temp, &data);

    assert_eq!(members(&data), before);
    assert_eq!(data.root().list().unwrap(), names);
}

/// A commit in persist mode leaves the journal's bytes behind a zeroed header.
/// Returns them, with the worker disabled in the database.
fn disable_worker_leaving_a_cold_journal(database: &Path) -> Vec<u8> {
    let conn = Connection::open(database).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode=PERSIST", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "persist");
    conn.execute(
        "UPDATE identities SET enabled=0, disabled_at=1 WHERE id='local_worker'",
        [],
    )
    .unwrap();
    conn.close().unwrap();
    let journal = fs::read(database.with_file_name("orch.db-journal")).unwrap();
    assert!(journal.len() > 28);
    assert_eq!(journal[..28], [0; 28]);
    journal
}

/// The worker is disabled in the replaced state, and so its token is marked.
fn confirm_disabled_worker(temp: &tempfile::TempDir, data: &DataDir) {
    let events = preview(temp, data);
    let [
        Preview::State(ReplacedState::Read),
        Preview::Identity(owner),
        Preview::Identity(worker),
        Preview::Token(token),
    ] = events.as_slice()
    else {
        panic!("expected a readable history and no warning: {events:?}");
    };
    assert_eq!(
        [owner.mark, worker.mark, token.mark],
        [
            HistoryMark::Unmarked,
            HistoryMark::DisabledOrRevoked,
            HistoryMark::DisabledOrRevoked,
        ]
    );
}

#[test]
fn a_cold_rollback_journal_keeps_the_history_marks() {
    let (temp, data) = fixture();
    disable_worker_leaving_a_cold_journal(&data.database_path());
    let before = members(&data);
    let names = data.root().list().unwrap();

    confirm_disabled_worker(&temp, &data);

    assert_eq!(members(&data), before);
    assert_eq!(data.root().list().unwrap(), names);
}

#[test]
fn a_cold_rollback_journal_beside_a_wal_keeps_the_wal_only_marks() {
    assert!(
        !nix::unistd::geteuid().is_root(),
        "root does not open a WAL"
    );
    let (temp, data) = fixture();
    let database = data.database_path();
    let cold = disable_worker_leaving_a_cold_journal(&database);
    // Enable the worker again in the base, then disable it only in the WAL.
    let conn = Connection::open(&database).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         UPDATE identities SET enabled=1, disabled_at=NULL WHERE id='local_worker';
         PRAGMA wal_checkpoint(TRUNCATE);",
    )
    .unwrap();
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    conn.execute(
        "UPDATE identities SET enabled=0, disabled_at=1 WHERE id='local_worker'",
        [],
    )
    .unwrap();
    conn.close().unwrap();
    fs::write(database.with_file_name("orch.db-journal"), &cold).unwrap();
    let before = members(&data);
    assert!(before[1].as_ref().is_some_and(|wal| !wal.is_empty()));
    let names = data.root().list().unwrap();

    confirm_disabled_worker(&temp, &data);

    assert_eq!(members(&data), before);
    assert_eq!(data.root().list().unwrap(), names);
}

#[test]
fn a_wal_database_beyond_the_page_count_bound_leaves_every_history_mark_unknown() {
    assert!(
        !nix::unistd::geteuid().is_root(),
        "the overflow guard follows the root guard"
    );
    let (temp, data) = fixture();
    let database = data.database_path();
    let wal = database.with_file_name("orch.db-wal");
    let conn = Connection::open(&database).unwrap();
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    conn.execute(
        "UPDATE identities SET enabled=0, disabled_at=1 WHERE id='local_worker'",
        [],
    )
    .unwrap();
    conn.close().unwrap();
    let wal_before = fs::read(&wal).unwrap();
    assert!(!wal_before.is_empty());
    let shm = database.with_file_name("orch.db-shm");
    if shm.exists() {
        fs::remove_file(&shm).unwrap();
    }

    // Extend with a hole. Reading the full logical size would be unbounded.
    let db_before = fs::read(&database).unwrap();
    let file = File::options()
        .read(true)
        .write(true)
        .open(&database)
        .unwrap();
    file.set_len((u64::from(u32::MAX) + 1) * 512).unwrap();
    let before = file.metadata().unwrap();
    let names = data.root().list().unwrap();

    confirm_unknown(&temp, &data);

    let after = fs::metadata(&database).unwrap();
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.len(), before.len());
    assert_eq!(after.blocks(), before.blocks());
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
    assert_eq!(after.ctime(), before.ctime());
    assert_eq!(after.ctime_nsec(), before.ctime_nsec());
    let mut prefix = vec![0; db_before.len()];
    File::open(database)
        .unwrap()
        .read_exact(&mut prefix)
        .unwrap();
    assert_eq!(prefix, db_before);
    assert_eq!(fs::read(wal).unwrap(), wal_before);
    assert_eq!(data.root().list().unwrap(), names);
}
