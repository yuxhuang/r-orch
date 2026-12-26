use super::*;
use crate::{
    blob::DiskBlobStore,
    data_dir::{
        Holder, LockKind,
        backup::{restore, validate_backup_inventory},
        confined::{
            OWNED_DIR_EXIT_AFTER_MKDIR, OWNED_DIR_FAULT, OWNED_DIR_ROLLBACK_FAULT, OwnedDirStep,
            PUBLICATION_FAULT, PublicationPhase,
        },
    },
    sqlite::{
        ConnectionHandle, SqliteMemory,
        connection::open_live_keeper,
        migrations::{SCHEMA_VERSION, migrate},
    },
};
use rusqlite::params;
use std::{
    fs,
    io::{self, Write},
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::Path,
};

#[cfg(target_os = "linux")]
mod standalone_cases;

/// A synthetic stored id.
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
/// Another, which ends as an export's label does.
const ENDS_IN_EXPORT: &str = "Ab_cD-eF012345-export";

struct Fixture {
    data: DataDir,
    _temp: tempfile::TempDir,
    backups: Box<Path>,
    exclusion: DeletionExclusion,
}

fn seed_check_canary(writer: &Connection) {
    writer
        .execute(
            "INSERT INTO context_entries
                (project_id,key,value,set_by_kind,set_by_identity,ttl_ms,position,revision)
             VALUES ('p','check_canary','synthetic','owner','synthetic-owner',5,0,1)",
            [],
        )
        .unwrap();
}

fn set_check_canary(db: &Connection, value: i64) {
    db.pragma_update(None, "ignore_check_constraints", true)
        .unwrap();
    assert_eq!(
        db.execute(
            "UPDATE context_entries SET ttl_ms=?1 WHERE project_id='p' AND key='check_canary'",
            [value],
        )
        .unwrap(),
        1
    );
    db.pragma_update(None, "ignore_check_constraints", false)
        .unwrap();
}

fn check_canary(db: &Connection) -> i64 {
    db.query_row(
        "SELECT ttl_ms FROM context_entries WHERE project_id='p' AND key='check_canary'",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn live_integrity_source_checks_constraints_and_refuses_sql_writes() {
    let f = Fixture::new();
    let keeper = f.writer();
    seed_check_canary(&keeper);
    let main = f.data.database_path();
    let wal = main.with_file_name("orch.db-wal");
    let original = (fs::read(&main).unwrap(), fs::read(&wal).unwrap());
    let state = FailureState::new();
    {
        let mut source = open_live_integrity_source(&f.data, &keeper).unwrap();
        let snapshot = source.pin().unwrap();
        verify_live(&snapshot, &state).unwrap();
        assert_eq!(check_canary(&snapshot), 5);
        let error = snapshot
            .execute(
                "UPDATE context_entries SET ttl_ms=6 WHERE key='check_canary'",
                [],
            )
            .unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ReadOnly)
        );
    }
    assert_eq!(check_canary(&keeper), 5);
    assert_eq!(original, (fs::read(main).unwrap(), fs::read(wal).unwrap()));
    assert!(state.failure().is_none());
}

#[test]
fn the_live_keeper_requires_a_wal_and_never_checkpoints_when_it_closes() {
    let f = Fixture::new();
    let main = f.data.database_path();
    let wal = main.with_file_name("orch.db-wal");
    let memory = SqliteMemory::compatibility().unwrap();
    // The fixture's last connection closed cleanly, so there is no WAL to keep.
    assert!(!wal.exists());
    let closed = fs::read(&main).unwrap();
    let go = |_| Ok(());
    assert!(open_live_keeper(&f.data, &memory, &go).is_err());
    assert!(!wal.exists() && !main.with_file_name("orch.db-shm").exists());
    assert_eq!(fs::read(&main).unwrap(), closed);
    let writer = f.writer();
    seed_check_canary(&writer);
    let database = fs::read(&main).unwrap();
    let keeper = open_live_keeper(&f.data, &memory, &go).unwrap();
    drop(writer);
    drop(keeper);
    // It closed last and moved nothing into the database.
    assert!(fs::metadata(&wal).unwrap().len() > 0);
    assert_eq!(fs::read(&main).unwrap(), database);
}

#[test]
fn a_keeper_setup_that_loses_its_writer_or_is_refused_changes_nothing() {
    for refused_at in ["opening the keeper", "attaching the keeper to the log"] {
        let f = Fixture::new();
        let main = f.data.database_path();
        let wal = main.with_file_name("orch.db-wal");
        let memory = SqliteMemory::compatibility().unwrap();
        let writer = f.writer();
        seed_check_canary(&writer);
        let before = (fs::read(&main).unwrap(), fs::read(&wal).unwrap());
        assert!(!before.1.is_empty());
        let writer = std::cell::Cell::new(Some(writer));
        let steps = std::cell::RefCell::new(Vec::new());
        let result = open_live_keeper(&f.data, &memory, &|step| {
            steps.borrow_mut().push(step);
            if step == refused_at {
                // The writer goes while the setup is under way.
                drop(writer.take());
                return Err(io::Error::other("synthetic stop"));
            }
            Ok(())
        });
        assert!(result.is_err(), "{refused_at}");
        assert_eq!(steps.borrow().last(), Some(&refused_at));
        assert!(
            writer.take().is_none(),
            "the writer closed during the setup"
        );
        assert_eq!(
            (fs::read(&main).unwrap(), fs::read(&wal).unwrap()),
            before,
            "{refused_at}"
        );
    }
}

#[test]
fn live_copy_attributes_only_damage_in_the_pinned_source() {
    for (before, after, damage_copy) in [
        (5, 6, false),
        (5, -1, false),
        (5, -1, true),
        (-1, -1, false),
        (-1, 5, false),
    ] {
        let f = Fixture::new();
        let keeper = f.writer();
        seed_check_canary(&keeper);
        set_check_canary(&keeper, before);
        let path = f.data.database_path();
        PROBE.set(Some(Box::new(move |phase| {
            if phase == Phase::SourcePinned {
                let later = Connection::open(&path).unwrap();
                set_check_canary(&later, after);
            }
            Ok(())
        })));
        if damage_copy {
            COPIED.set(Some(Box::new(|copy| set_check_canary(copy, -1))));
        }
        let state = FailureState::new();
        let stepped = std::cell::Cell::new(false);
        let copied = copy_then(
            &f.data,
            &f.exclusion,
            GENERATION,
            Timestamp::UNIX_EPOCH,
            |_| stepped.set(true),
            Watch {
                project: "p",
                admit: &mut |_| Ok(()),
                keeper: Some((&keeper, &state)),
                proceed: &|_| Ok(()),
                backups: None,
                standalone_space: None,
            },
            |_, copied| Ok(copied),
        );
        PROBE.take();
        assert!(COPIED.take().is_none());
        assert_eq!(stepped.get(), before >= 0);
        assert_eq!(check_canary(&keeper), after);
        if before < 0 || damage_copy {
            assert!(copied.is_err());
            assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
        } else {
            let copy = copied.unwrap();
            let archived = Connection::open_with_flags(
                f.backups().join(copy.directory).join("orch.db"),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            assert_eq!(check_canary(&archived), before);
        }
        if before < 0 {
            let failure = state.failure().expect("live CHECK damage");
            assert_eq!(failure.source, FailureSource::Tool);
            assert_eq!(
                failure.causes,
                [(super::super::Role::Operation, FatalCause::SqliteCorrupt)]
            );
            assert!(state.ensure_available().is_err());
        } else {
            assert!(state.failure().is_none());
            state.ensure_available().unwrap();
            set_check_canary(&keeper, 7);
            assert_eq!(check_canary(&keeper), 7);
        }
    }
}

#[test]
fn ambiguous_backup_result_rechecks_the_pinned_source() {
    for phase in [BackupApiPhase::Init, BackupApiPhase::Step] {
        let f = Fixture::new();
        let keeper = f.writer();
        seed_check_canary(&keeper);
        let path = f.data.database_path();
        let live_checks = std::rc::Rc::new(std::cell::Cell::new(0));
        let counted = live_checks.clone();
        PROBE.set(Some(Box::new(move |phase| {
            if phase == Phase::RetriesChecked {
                let later = Connection::open(&path).unwrap();
                set_check_canary(&later, -1);
            }
            if phase == Phase::LiveCheck {
                counted.set(counted.get() + 1);
            }
            Ok(())
        })));
        BACKUP_API_FAULT.set(Some(phase));
        let state = FailureState::new();
        let result: Result<()> = copy_then(
            &f.data,
            &f.exclusion,
            GENERATION,
            Timestamp::UNIX_EPOCH,
            |_| panic!("injected backup failure must precede a successful step"),
            Watch {
                project: "p",
                admit: &mut |_| Ok(()),
                keeper: Some((&keeper, &state)),
                proceed: &|_| Ok(()),
                backups: None,
                standalone_space: None,
            },
            |_, _| panic!("injected backup failure must prevent publication"),
        );
        PROBE.take();
        assert!(BACKUP_API_FAULT.take().is_none());
        // The check before the copy, and the one the ambiguous error asks for.
        assert_eq!(live_checks.get(), 2);
        let SqliteError::Sql(error) = result.unwrap_err() else {
            panic!("expected original backup API error");
        };
        assert_eq!(
            error.sqlite_error().unwrap().extended_code,
            rusqlite::ffi::SQLITE_CORRUPT
        );
        assert_eq!(check_canary(&keeper), -1);
        assert!(state.failure().is_none());
        assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
    }
}

#[test]
fn incomplete_live_check_preserves_the_native_extended_code() {
    for (code, fatal) in [
        (rusqlite::ffi::SQLITE_BUSY_SNAPSHOT, false),
        (rusqlite::ffi::SQLITE_CORRUPT_INDEX, true),
    ] {
        let state = FailureState::new();
        let error = live_integrity_error(&state, IntegrityFailure::Incomplete(Some(code)));
        let SqliteError::Sql(error) = error else {
            panic!("expected native SQLite error");
        };
        assert_eq!(error.sqlite_error().unwrap().extended_code, code);
        assert_eq!(
            state.failure().map(|failure| failure.source),
            fatal.then_some(FailureSource::Tool)
        );
    }
}

fn acquire(root: &Path) -> DataDir {
    DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        },
    )
    .unwrap()
}

impl Fixture {
    fn new() -> Self {
        Self::in_temp(tempfile::tempdir().unwrap())
    }

    fn in_temp(temp: tempfile::TempDir) -> Self {
        let data = acquire(temp.path());
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut writer).unwrap();
        seed_project(&writer);
        drop(writer);
        Self {
            backups: data
                .database_path()
                .with_file_name("backups")
                .into_boxed_path(),
            data,
            _temp: temp,
            exclusion: DeletionExclusion::default(),
        }
    }

    fn writer(&self) -> ConnectionHandle<'_> {
        open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal).unwrap()
    }

    fn create_blob(&self, bytes: &[u8]) -> String {
        DiskBlobStore::open(self.data.root())
            .unwrap()
            .put(bytes)
            .unwrap()
            .to_string()
    }

    fn copy(&self) -> Result<BackupCopy> {
        copy(&self.data, &self.exclusion, "p", GENERATION)
    }

    fn backups(&self) -> &Path {
        &self.backups
    }

    fn blob_path(&self, hash: &str) -> Box<Path> {
        self.data
            .database_path()
            .with_file_name(blob_name(hash))
            .into_boxed_path()
    }
}

fn blob_name(hash: &str) -> String {
    format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4])
}

fn seed_project(conn: &Connection) {
    conn.execute(
        "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
        [],
    )
    .unwrap();
}

fn register(conn: &Connection, project: &str, hash: &str, size: usize) {
    conn.execute(
        "INSERT INTO blobs VALUES (?1,?2,?3,'disk',0,NULL)",
        params![project, hash, size as i64],
    )
    .unwrap();
}

fn attachment(conn: &Connection, hash: &str) {
    conn.execute(
        "INSERT INTO task_attachments VALUES ('p','task','../outside-canary',?1)",
        [hash],
    )
    .unwrap();
}

fn manifest_matches(root: &Path, copy: &BackupCopy) {
    assert_eq!(copy.schema_version as usize, SCHEMA_VERSION);
    for file in &copy.files {
        let bytes = fs::read(root.join(&file.name)).unwrap();
        assert_eq!(file.size, bytes.len() as u64);
        assert_eq!(file.sha256, BlobHash::of(&bytes).to_string());
        let md = fs::symlink_metadata(root.join(&file.name)).unwrap();
        assert!(md.file_type().is_file());
        assert_eq!(md.mode() & 0o7777, 0o600);
        assert_eq!(md.nlink(), 1);
    }
    let manifest = root.join("manifest.json");
    let md = fs::symlink_metadata(&manifest).unwrap();
    assert!(md.file_type().is_file());
    assert_eq!(md.mode() & 0o7777, 0o600);
    assert_eq!(md.nlink(), 1);
    let entries: Vec<_> = copy
        .files
        .iter()
        .map(|f| serde_json::json!({"name": f.name, "size": f.size, "sha256": f.sha256}))
        .collect();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(manifest).unwrap()).unwrap(),
        serde_json::json!({"kind": "full", "schema_version": copy.schema_version, "files": entries})
    );
    let names: Vec<_> = copy.files.iter().map(|f| f.name.clone()).collect();
    assert_eq!(names.iter().filter(|n| *n == "orch.db").count(), 1);
    validate_backup_inventory(&ConfinedDir::open(root).unwrap(), &names).unwrap();
}

#[test]
fn backup_is_consistent_under_concurrent_writes() {
    let f = Fixture::new();
    let bytes = vec![b's'; 150_000];
    let before = f.create_blob(&bytes);
    let after = f.create_blob(b"later commit");
    let mut writer = f.writer();
    let tx = writer.transaction().unwrap();
    register(&tx, "p", &before, bytes.len());
    register(&tx, "other_project", &before, bytes.len());
    attachment(&tx, &before);
    tx.execute_batch(
        "CREATE TABLE synthetic_snapshot (sample TEXT, padding BLOB);
                      INSERT INTO synthetic_snapshot VALUES ('before', zeroblob(1048576));",
    )
    .unwrap();
    tx.commit().unwrap();
    assert_eq!(
        writer
            .query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "wal"
    );

    let copy = copy_at(
        &f.data,
        &f.exclusion,
        "p",
        GENERATION,
        Timestamp::UNIX_EPOCH,
        |step| {
            assert!(matches!(step, StepResult::More));
            // Another thread commits after SQLite has already copied some pages.
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let mut writer = f.writer();
                        let tx = writer.transaction().unwrap();
                        tx.execute("DELETE FROM blobs", []).unwrap();
                        register(&tx, "p", &after, b"later commit".len());
                        tx.execute("UPDATE task_attachments SET sha256=?1", [&after])
                            .unwrap();
                        tx.execute(
                            "UPDATE synthetic_snapshot SET sample='after', padding=zeroblob(4)",
                            [],
                        )
                        .unwrap();
                        tx.commit().unwrap();
                    })
                    .join()
                    .unwrap();
            });
        },
    )
    .unwrap();

    let root = f.backups().join(&copy.directory);
    let db = Connection::open_with_flags(root.join("orch.db"), OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap();
    assert_eq!(
        db.query_row(
            "SELECT sample,length(padding) FROM synthetic_snapshot",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        )
        .unwrap(),
        ("before".into(), 1_048_576)
    );
    assert_eq!(
        db.query_row("SELECT sha256 FROM task_attachments", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        before
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        writer
            .query_row("SELECT sha256 FROM task_attachments", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        after
    );
    assert_eq!(copy.files.len(), 2);
    assert_eq!(fs::read(root.join(blob_name(&before))).unwrap(), bytes);
    assert!(!root.join(blob_name(&after)).exists());
    drop(db);
    manifest_matches(&root, &copy);
}

#[test]
fn a_backup_is_private_and_has_empty_repositories() {
    let f = Fixture::new();
    let hash = f.create_blob(b"synthetic attachment");
    // Reads of same-inode local snapshots are allowed. The backup owns a copy.
    fs::hard_link(f.blob_path(&hash), f._temp.path().join("local-snapshot")).unwrap();
    let writer = f.writer();
    register(&writer, "p", &hash, b"synthetic attachment".len());
    attachment(&writer, &hash);
    let copy = f.copy().unwrap();
    assert!(copy.directory.ends_with(&format!("Z-g{GENERATION}")));
    let root = f.backups().join(&copy.directory);
    for dir in [
        "",
        "repos",
        "blobs",
        "blobs/sha256",
        &format!("blobs/sha256/{}", &hash[..2]),
        &format!("blobs/sha256/{}/{}", &hash[..2], &hash[2..4]),
    ] {
        let md = fs::symlink_metadata(root.join(dir)).unwrap();
        assert!(md.file_type().is_dir());
        assert_eq!(md.mode() & 0o7777, 0o700);
    }
    manifest_matches(&root, &copy);
    assert_eq!(fs::metadata(f.blob_path(&hash)).unwrap().nlink(), 2);
}

#[test]
fn a_snapshot_without_objects_keeps_empty_layout() {
    let f = Fixture::new();
    let copy = f.copy().unwrap();
    assert_eq!(copy.files.len(), 1);
    manifest_matches(&f.backups().join(&copy.directory), &copy);
}

/// The name is the time, `-g` and the persisted text, whatever that text ends
/// with. Reading it from the row here says nothing about who owns it.
#[test]
fn the_backup_is_named_by_the_stored_generation_text() {
    for id in [GENERATION, ENDS_IN_EXPORT] {
        let f = Fixture::new();
        let writer = f.writer();
        writer
            .execute("INSERT INTO daemon_config VALUES('generation',?1,0)", [id])
            .unwrap();
        let stored: String = writer
            .query_row(
                "SELECT value FROM daemon_config WHERE key='generation'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let hash = f.create_blob(b"synthetic attachment");
        register(&writer, "p", &hash, b"synthetic attachment".len());
        attachment(&writer, &hash);
        let copy = copy_at(
            &f.data,
            &f.exclusion,
            "p",
            &stored,
            Timestamp::UNIX_EPOCH,
            |_| {},
        )
        .unwrap();
        assert_eq!(copy.directory, format!("19700101T000000.000000000Z-g{id}"));
        assert_eq!(entries(f.backups()), [copy.directory.as_str()]);
        manifest_matches(&f.backups().join(&copy.directory), &copy);
    }
}

#[test]
fn a_backup_generation_that_is_not_a_stored_id_is_refused_before_any_effect() {
    // There is no database, so a check made after opening it would fail otherwise.
    let temp = tempfile::tempdir().unwrap();
    let data = acquire(temp.path());
    let backups = data.database_path().with_file_name("backups");
    let exclusion = DeletionExclusion::default();
    for generation in [
        "",
        "7",
        "18446744073709551615",
        &"a".repeat(20),
        &"a".repeat(22),
        "Ab_-0Ab_-0/b_-0Ab_-0z",
        "Ab_-0Ab_-0\nb_-0Ab_-0z",
        "Ab_-0Ab_-0Ab_-0Ab_-0z\n",
        "Ab_-0Ab_-0\0b_-0Ab_-0z",
        // Twenty-one bytes, two of them one letter outside ASCII.
        "Ab_-0Ab_-0Ab_-0Ab_-\u{e9}",
    ] {
        let error = copy(&data, &exclusion, "p", generation).unwrap_err();
        assert_eq!(
            error.to_string(),
            refused("backup refused: the generation is not a stored id").to_string(),
            "{generation:?}"
        );
        assert_eq!(fs::read_dir(&backups).unwrap().count(), 0, "{generation:?}");
        assert!(!data.database_path().exists(), "{generation:?}");
    }
}

/// Both routes' names, made by the copy they share. An export packs in the step
/// after the copy, so reaching that step would be an archive beside an incumbent.
#[test]
fn an_existing_name_or_a_link_refuses_the_backup() {
    let f = Fixture::new();
    let at = Timestamp::UNIX_EPOCH;
    let run = || copy_at(&f.data, &f.exclusion, "p", GENERATION, at, |_| {});
    let export_label = format!("{GENERATION}-export");
    let run_export = || {
        copy_then(
            &f.data,
            &f.exclusion,
            &export_label,
            at,
            |_| {},
            Watch {
                project: "p",
                admit: &mut |_| Ok(()),
                keeper: None,
                proceed: &|_| Ok(()),
                backups: None,
                standalone_space: None,
            },
            |_, _| -> Result<()> { panic!("went on past an incumbent") },
        )
    };
    let outside = f._temp.path().join("outside-incumbent");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("orch.db"), b"synthetic canary").unwrap();
    for label in [GENERATION, &export_label] {
        let name = format!("19700101T000000.000000000Z-g{label}");
        let incumbent = f.backups().join(&name);
        for kind in ["directory", "file", "link"] {
            let bytes = match kind {
                "directory" => {
                    fs::create_dir(&incumbent).unwrap();
                    fs::set_permissions(&incumbent, fs::Permissions::from_mode(0o750)).unwrap();
                    incumbent.join("orch.db")
                }
                "file" => incumbent.clone(),
                _ => {
                    symlink(&outside, &incumbent).unwrap();
                    incumbent.join("orch.db")
                }
            };
            if kind != "link" {
                fs::write(&bytes, b"synthetic canary").unwrap();
            }
            let observe = || {
                let md = fs::symlink_metadata(&incumbent).unwrap();
                (
                    file_identity(&incumbent).unwrap(),
                    md.uid(),
                    (md.mtime(), md.mtime_nsec()),
                    fs::read(&bytes).unwrap(),
                )
            };
            let before = observe();
            let refusal = if label == GENERATION {
                run().map(drop)
            } else {
                run_export()
            };
            let error = refusal.unwrap_err().to_string();
            assert!(error.contains("File exists"), "{label} {kind}: {error}");
            assert_eq!(observe(), before, "{label} {kind}");
            assert_eq!(entries(f.backups()), [name.as_str()], "{label} {kind}");
            if kind == "directory" {
                fs::remove_dir_all(&incumbent).unwrap();
            } else {
                fs::remove_file(&incumbent).unwrap();
            }
        }
    }
    let copy = run().unwrap();
    let dir = f.backups().join(copy.directory);
    let database_before = fs::read(dir.join("orch.db")).unwrap();
    assert!(run().is_err());
    assert_eq!(fs::read(dir.join("orch.db")).unwrap(), database_before);
    fs::remove_dir_all(&dir).unwrap();
    let canary = f._temp.path().join("outside-canary");
    fs::create_dir(&canary).unwrap();
    fs::write(canary.join("orch.db"), b"synthetic canary").unwrap();
    symlink(&canary, &dir).unwrap();
    assert!(run().is_err());
    assert_eq!(fs::read_link(&dir).unwrap(), canary);
    fs::remove_file(&dir).unwrap();
    fs::remove_dir(f.backups()).unwrap();
    symlink(&canary, f.backups()).unwrap();
    assert!(run().is_err());
    assert_eq!(
        fs::read(canary.join("orch.db")).unwrap(),
        b"synthetic canary"
    );
    assert_eq!(fs::read_dir(canary).unwrap().count(), 1);
}

#[test]
fn a_failed_backup_leaves_nothing_and_preserves_other_backups() {
    for defect in [
        "missing",
        "wrong_size",
        "corrupt",
        "file_link",
        "shard_link",
    ] {
        let f = Fixture::new();
        let previous = f.copy().unwrap();
        let unrelated = f.backups().join(&previous.directory);
        let before = fs::read(unrelated.join("orch.db")).unwrap();
        let mut hashes = [
            f.create_blob(b"first object"),
            f.create_blob(b"other object"),
        ];
        hashes.sort();
        let [good, bad] = hashes;
        let writer = f.writer();
        register(&writer, "p", &good, 12);
        register(&writer, "p", &bad, 12);
        attachment(&writer, &bad);
        let path = f.blob_path(&bad);
        let canary = f._temp.path().join("outside-canary");
        let canary_bytes = if defect == "file_link" {
            fs::read(&path).unwrap()
        } else {
            b"outside file".to_vec()
        };
        fs::write(&canary, &canary_bytes).unwrap();
        let mut outside_shard = None;
        match defect {
            "missing" => fs::remove_file(&path).unwrap(),
            "wrong_size" => fs::write(&path, b"short").unwrap(),
            "corrupt" => fs::write(&path, b"wrong bytes!").unwrap(),
            "file_link" => {
                fs::remove_file(&path).unwrap();
                symlink(&canary, &path).unwrap();
            }
            "shard_link" => {
                let parent = path.parent().unwrap();
                let outside = f._temp.path().join("outside-shard");
                fs::rename(parent, &outside).unwrap();
                symlink(&outside, parent).unwrap();
                outside_shard = Some(outside);
            }
            _ => unreachable!(),
        }
        assert!(f.copy().is_err(), "{defect}");
        assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 1, "{defect}");
        assert_eq!(fs::read(unrelated.join("orch.db")).unwrap(), before);
        assert_eq!(fs::read(&canary).unwrap(), canary_bytes);
        if defect == "file_link" {
            assert_eq!(fs::read_link(&path).unwrap(), canary);
        }
        if let Some(outside) = outside_shard {
            assert_eq!(fs::read_link(path.parent().unwrap()).unwrap(), outside);
            assert_eq!(fs::metadata(outside.join(bad)).unwrap().len(), 12);
        }
    }
}

#[test]
fn blob_reference_families_require_matching_snapshot_registrations() {
    type InsertReference = fn(&Connection, &str) -> rusqlite::Result<usize>;
    let cases: [(&str, InsertReference); 5] = [
        ("task_blob_refs", |writer, hash| {
            writer.execute(
                "INSERT INTO task_blob_refs VALUES ('p','task','/description',0,?1,4)",
                [hash],
            )
        }),
        ("entity_blob_refs", |writer, hash| {
            writer.execute(
                "INSERT INTO entity_blob_refs VALUES ('p','run',0,'run','/prompt',0,?1,4)",
                [hash],
            )
        }),
        ("retry_blob_refs", |writer, hash| {
            writer.execute(
                "INSERT INTO retry_blob_refs VALUES ('p','task',0,?1,4)",
                [hash],
            )
        }),
        ("task_attachments", |writer, hash| {
            writer.execute(
                "INSERT INTO task_attachments VALUES ('p','task','attachment',?1)",
                [hash],
            )
        }),
        ("run_events", |writer, hash| {
            writer.execute(
                "INSERT INTO run_events VALUES ('p','run',0,0,'output',json_array('orch.event.blob.v1',?1))",
                [hash],
            )
        }),
    ];
    for (family, insert_reference) in cases {
        let f = Fixture::new();
        let hash = f.create_blob(b"test");
        let writer = f.writer();
        insert_reference(&writer, &hash).unwrap();
        register(&writer, "other_project", &hash, 4);
        assert!(
            f.copy()
                .unwrap_err()
                .to_string()
                .contains("no matching registration"),
            "{family}"
        );
        assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
        register(&writer, "p", &hash, 4);
        let copy = f.copy().unwrap();
        assert_eq!(copy.files.len(), 2);
        manifest_matches(&f.backups().join(&copy.directory), &copy);
    }
}

#[test]
fn invalid_inventory_metadata_cannot_select_paths() {
    let f = Fixture::new();
    let writer = f.writer();
    register(&writer, "p", "../outside-canary", 0);
    let outside = f._temp.path().join("outside-canary");
    fs::write(&outside, b"canary").unwrap();
    assert!(f.copy().unwrap_err().to_string().contains("invalid hash"));
    let hash = f.create_blob(b"some bytes");
    writer
        .execute("UPDATE blobs SET sha256=?1,size=10", [&hash])
        .unwrap();
    register(&writer, "other_project", &hash, 11);
    assert!(
        f.copy()
            .unwrap_err()
            .to_string()
            .contains("inconsistent blob registration")
    );
    assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
    assert_eq!(fs::read(outside).unwrap(), b"canary");
}

#[test]
fn nonempty_repositories_are_refused_without_a_partial_copy() {
    let f = Fixture::new();
    let repo = f.data.database_path().with_file_name("repos/synthetic.git");
    fs::create_dir(&repo).unwrap();
    assert!(f.copy().is_err());
    assert!(repo.is_dir());
    assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
}

fn probe_with(probe: impl FnMut(Phase) -> io::Result<()> + 'static) {
    PROBE.set(Some(Box::new(probe)));
}

fn entries(dir: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

/// A complete backup of one attachment, to be left untouched by later attempts.
fn with_prior_backup(f: &Fixture) -> (String, BackupCopy) {
    let hash = f.create_blob(b"synthetic attachment");
    let writer = f.writer();
    register(&writer, "p", &hash, b"synthetic attachment".len());
    attachment(&writer, &hash);
    (hash, f.copy().unwrap())
}

/// The attempt that is not `prior`.
fn attempt(backups: &Path, prior: &str) -> std::path::PathBuf {
    let mut names = entries(backups);
    names.retain(|name| name != prior);
    assert_eq!(names.len(), 1, "{names:?}");
    backups.join(&names[0])
}

#[test]
fn a_payload_or_manifest_changed_before_readback_fails_closed() {
    for defect in [
        "missing_blob",
        "extra_file",
        "extra_blob",
        "empty_shard",
        "corrupt_blob",
        "corrupt_database",
        "linked_blob",
        "hard_linked_blob",
        "missing_manifest",
        "edited_manifest",
        "longer_manifest",
        "linked_manifest",
    ] {
        let f = Fixture::new();
        let (hash, prior) = with_prior_backup(&f);
        let backups = f.backups().to_path_buf();
        let prior_root = backups.join(&prior.directory);
        let canary = f._temp.path().join("outside-canary");
        fs::write(&canary, b"synthetic attachment").unwrap();
        let (at, outside, name) = (backups.clone(), canary.clone(), prior.directory.clone());
        probe_with(move |phase| {
            if phase != Phase::Published {
                return Ok(());
            }
            let root = attempt(&at, &name);
            let blob = root.join(blob_name(&hash));
            let manifest = root.join("manifest.json");
            match defect {
                "missing_blob" => fs::remove_file(blob)?,
                "extra_file" => fs::write(root.join("unexpected"), b"synthetic")?,
                "extra_blob" => {
                    let other = "0".repeat(64);
                    let shard = root.join("blobs/sha256/00/00");
                    fs::create_dir_all(&shard)?;
                    fs::write(shard.join(other), b"synthetic")?;
                }
                "empty_shard" => fs::create_dir(root.join("blobs/sha256/00"))?,
                "corrupt_blob" => fs::write(blob, b"Synthetic attachment")?,
                "corrupt_database" => fs::OpenOptions::new()
                    .append(true)
                    .open(root.join("orch.db"))?
                    .write_all(b"x")?,
                "linked_blob" => {
                    fs::remove_file(&blob)?;
                    symlink(&outside, blob)?;
                }
                "hard_linked_blob" => {
                    fs::remove_file(&blob)?;
                    fs::hard_link(&outside, blob)?;
                }
                "missing_manifest" => fs::remove_file(manifest)?,
                "edited_manifest" => {
                    let text = fs::read_to_string(&manifest)?.replace("full", "fuls");
                    fs::write(manifest, text)?;
                }
                "longer_manifest" => fs::OpenOptions::new()
                    .append(true)
                    .open(manifest)?
                    .write_all(b" ")?,
                "linked_manifest" => {
                    fs::rename(&manifest, outside.with_file_name("moved-manifest"))?;
                    symlink(outside.with_file_name("moved-manifest"), manifest)?;
                }
                _ => unreachable!(),
            }
            Ok(())
        });
        let error = f.copy().unwrap_err().to_string();
        PROBE.set(None);
        match defect {
            "extra_file" | "extra_blob" | "empty_shard" | "linked_blob" | "hard_linked_blob"
            | "linked_manifest" => {
                assert!(error.contains("cleanup of"), "{defect}: {error}");
                let leftover = attempt(&backups, &prior.directory);
                assert!(!leftover.join("orch.db").exists(), "{defect}");
                if defect == "linked_manifest" {
                    assert_eq!(
                        fs::read_link(leftover.join("manifest.json")).unwrap(),
                        canary.with_file_name("moved-manifest")
                    );
                } else {
                    assert!(!leftover.join("manifest.json").exists(), "{defect}");
                }
            }
            _ => assert_eq!(
                entries(&backups),
                [std::ffi::OsString::from(&prior.directory)],
                "{defect}"
            ),
        }
        manifest_matches(&prior_root, &prior);
        assert_eq!(fs::read(canary).unwrap(), b"synthetic attachment");
    }
}

#[test]
fn a_failure_during_manifest_publication_leaves_no_attempt() {
    for phase in [
        PublicationPhase::Write,
        PublicationPhase::BeforeLink,
        PublicationPhase::AfterLink,
        PublicationPhase::DirectorySync,
    ] {
        let f = Fixture::new();
        let (_, prior) = with_prior_backup(&f);
        PUBLICATION_FAULT.set(Some((phase, false)));
        assert!(
            f.copy()
                .unwrap_err()
                .to_string()
                .contains("injected publication failure")
        );
        assert!(PUBLICATION_FAULT.get().is_none());
        assert_eq!(
            entries(f.backups()),
            [std::ffi::OsString::from(&prior.directory)]
        );
        manifest_matches(&f.backups().join(&prior.directory), &prior);
    }
}

#[test]
fn failed_publication_and_cleanup_sync_still_remove_the_owned_attempt() {
    let f = Fixture::new();
    let (_, prior) = with_prior_backup(&f);
    let backups = f.backups().to_path_buf();
    let canary = backups.join("unrelated");
    fs::write(&canary, b"synthetic unrelated entry").unwrap();
    let before = file_identity(&canary).unwrap();
    let (at, prior_name) = (backups.clone(), prior.directory.clone());
    probe_with(move |phase| {
        if phase == Phase::CleanupManifestSync {
            let name = entries(&at)
                .into_iter()
                .find(|name| name != prior_name.as_str() && name != "unrelated")
                .unwrap();
            let root = at.join(name);
            assert!(!root.join(MANIFEST).exists());
            assert!(root.join("orch.db").is_file());
            return Err(io::Error::other("injected post-unlink sync failure"));
        }
        Ok(())
    });
    PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));
    let error = f.copy().unwrap_err().to_string();
    PROBE.set(None);
    assert!(PUBLICATION_FAULT.get().is_none());
    assert!(error.contains("injected publication failure"), "{error}");
    assert!(
        error.contains("injected post-unlink sync failure"),
        "{error}"
    );
    assert_eq!(entries(&backups).len(), 2);
    assert_eq!(file_identity(&canary).unwrap(), before);
    assert_eq!(fs::read(canary).unwrap(), b"synthetic unrelated entry");
    manifest_matches(&backups.join(&prior.directory), &prior);
}

fn file_identity(path: &Path) -> io::Result<(u64, u64, u32)> {
    let metadata = fs::symlink_metadata(path)?;
    Ok((metadata.dev(), metadata.ino(), metadata.mode()))
}

#[test]
fn racing_names_keep_their_bytes_identity_and_mode() {
    let hash = format!("{:x}", Sha256::digest(b"synthetic attachment"));
    let shard = format!("blobs/sha256/{}", &hash[..2]);
    let leaf = blob_name(&hash);
    for (name, when, is_dir) in [
        ("orch.db", Phase::Created, false),
        ("blobs", Phase::Created, true),
        ("blobs/sha256", Phase::BeforeShards, true),
        (&shard, Phase::BeforeBlobShard, true),
        (&leaf, Phase::BeforeBlobFile, false),
        ("manifest.json", Phase::Synced, false),
        ("manifest.json", Phase::Synced, true),
    ] {
        let f = Fixture::new();
        let (_, prior) = with_prior_backup(&f);
        let name = name.to_owned();
        let collision = name.clone();
        let backups = f.backups().to_path_buf();
        let (at, prior_name) = (backups.clone(), prior.directory.clone());
        let observed = std::rc::Rc::new(std::cell::Cell::new(None));
        let created = observed.clone();
        probe_with(move |phase| {
            if phase == when && created.get().is_none() {
                let entry = attempt(&at, &prior_name).join(&collision);
                if is_dir {
                    fs::create_dir(&entry)?;
                    fs::write(entry.join("owner-file"), b"synthetic collision")?;
                    fs::set_permissions(&entry, fs::Permissions::from_mode(0o750))?;
                } else {
                    fs::write(&entry, b"synthetic collision")?;
                    fs::set_permissions(&entry, fs::Permissions::from_mode(0o640))?;
                }
                let metadata = fs::symlink_metadata(entry)?;
                created.set(Some((
                    metadata.ino(),
                    metadata.mode(),
                    metadata.uid(),
                    metadata.mtime_nsec(),
                )));
            }
            Ok(())
        });
        let error = f.copy().unwrap_err().to_string();
        PROBE.set(None);
        assert!(error.contains("cleanup of"), "{name}: {error}");
        let root = attempt(&backups, &prior.directory);
        let entry = root.join(&name);
        let metadata = fs::symlink_metadata(&entry).unwrap();
        assert_eq!(
            observed.get().unwrap(),
            (
                metadata.ino(),
                metadata.mode(),
                metadata.uid(),
                metadata.mtime_nsec()
            )
        );
        assert_eq!(
            fs::read(if is_dir {
                entry.join("owner-file")
            } else {
                entry
            })
            .unwrap(),
            b"synthetic collision"
        );
        if name != "orch.db" {
            assert!(!root.join("orch.db").exists());
        }
        manifest_matches(&backups.join(&prior.directory), &prior);
    }
}

#[test]
fn a_failure_right_after_mkdir_leaves_no_attempt() {
    for step in [
        OwnedDirStep::Observe,
        OwnedDirStep::Open,
        OwnedDirStep::Chmod,
        OwnedDirStep::Sync,
        OwnedDirStep::ParentSync,
    ] {
        let f = Fixture::new();
        let (_, prior) = with_prior_backup(&f);
        OWNED_DIR_FAULT.set(Some(step));
        assert!(f.copy().is_err(), "{step:?}");
        assert_eq!(OWNED_DIR_FAULT.get(), None, "{step:?}");
        assert_eq!(
            entries(f.backups()),
            [std::ffi::OsString::from(&prior.directory)],
            "{step:?}"
        );
    }
}

#[test]
fn an_unproven_rollback_of_the_attempt_root_reports_both_errors_and_the_name() {
    let f = Fixture::new();
    OWNED_DIR_FAULT.set(Some(OwnedDirStep::ParentSync));
    OWNED_DIR_ROLLBACK_FAULT.set(Some(OwnedDirStep::RemovalSync));
    let error = f.copy().unwrap_err().to_string();
    assert_eq!(OWNED_DIR_FAULT.get(), None);
    assert_eq!(OWNED_DIR_ROLLBACK_FAULT.get(), None);
    for part in [
        "injected directory failure at ParentSync",
        "injected directory failure at RemovalSync",
        "cleanup of ",
        &format!("-g{GENERATION}"),
    ] {
        assert!(error.contains(part), "{part}: {error}");
    }
}

#[test]
fn a_substitute_at_the_attempt_name_is_never_removed() {
    let f = Fixture::new();
    let backups = f.backups().to_path_buf();
    let moved = f._temp.path().join("moved-attempt");
    let (at, to) = (backups.clone(), moved.clone());
    probe_with(move |phase| {
        if phase == Phase::Synced {
            let root = attempt(&at, "");
            fs::rename(&root, &to)?;
            fs::create_dir(&root)?;
            fs::write(root.join("orch.db"), b"synthetic substitute")?;
        }
        Ok(())
    });
    let error = f.copy().unwrap_err().to_string();
    PROBE.set(None);
    assert!(error.contains("cleanup of"), "{error}");
    let substitute = attempt(&backups, "");
    assert_eq!(
        fs::read(substitute.join("orch.db")).unwrap(),
        b"synthetic substitute"
    );
    assert!(moved.join("orch.db").is_file());
}

/// A faithful copy under the attempt's name is still not the attempt.
#[test]
fn an_identical_tree_swapped_in_before_readback_is_refused() {
    let f = Fixture::new();
    let backups = f.backups().to_path_buf();
    let moved = f._temp.path().join("moved-attempt");
    let (at, to) = (backups.clone(), moved.clone());
    probe_with(move |phase| {
        if phase == Phase::Published {
            let root = attempt(&at, "");
            fs::rename(&root, &to)?;
            copy_tree(&to, &root)?;
        }
        Ok(())
    });
    assert!(f.copy().is_err());
    PROBE.set(None);
    assert!(attempt(&backups, "").join("manifest.json").is_file());
    assert!(moved.join("manifest.json").is_file());
}

fn copy_tree(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

#[test]
fn a_removal_that_stops_part_way_leaves_no_manifest() {
    let f = Fixture::new();
    let backups = f.backups().to_path_buf();
    let at = backups.clone();
    probe_with(move |phase| {
        if phase == Phase::Published {
            // This whole tree is foreign. Cleanup should neither scan nor remove it.
            let mut deep = attempt(&at, "").join("zz");
            deep.extend(std::iter::repeat_n("d", 80));
            fs::create_dir_all(deep)?;
        }
        Ok(())
    });
    let error = f.copy().unwrap_err().to_string();
    PROBE.set(None);
    assert!(error.contains("cleanup of"), "{error}");
    let left = attempt(&backups, "");
    assert!(left.join("zz/d/d").is_dir());
    assert!(!left.join("orch.db").exists());
    assert!(!left.join("manifest.json").exists());
}

#[test]
fn the_deletion_exclusion_is_held_through_readback() {
    let f = Fixture::new();
    let released = format!("{:?}", DeletionExclusion::default());
    let reference = DeletionExclusion::default();
    let _hold = reference.hold();
    let held = format!("{reference:?}");
    assert_ne!(held, released);
    let exclusion = f.exclusion.clone();
    let seen = std::rc::Rc::new(std::cell::Cell::new(false));
    let saw = seen.clone();
    probe_with(move |phase| {
        if phase == Phase::Published {
            assert_eq!(format!("{exclusion:?}"), held);
            saw.set(true);
        }
        Ok(())
    });
    f.copy().unwrap();
    PROBE.set(None);
    assert!(seen.get());
    assert_eq!(format!("{:?}", f.exclusion), released);
}

fn child(test: &str, variables: &[(&str, &std::ffi::OsStr)]) -> Option<i32> {
    std::process::Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .env("TMPDIR", std::env::temp_dir())
        .envs(variables.iter().copied())
        .args([
            "--exact",
            &format!("sqlite::backup::tests::{test}"),
            "--nocapture",
        ])
        .status()
        .unwrap()
        .code()
}

#[cfg(target_os = "linux")]
#[test]
fn backup_descriptors_stay_below_the_number_of_payloads() {
    let status = std::process::Command::new("/bin/sh")
        .env_clear()
        .env("TMPDIR", std::env::temp_dir())
        .env("BACKUP_LOW_NOFILE", "1")
        .args(["-c", r#"ulimit -n 48 && exec "$@""#, "backup-limit"])
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "sqlite::backup::tests::low_nofile_child",
            "--nocapture",
        ])
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
}

#[cfg(target_os = "linux")]
#[test]
fn low_nofile_child() {
    if std::env::var_os("BACKUP_LOW_NOFILE").is_none() {
        return;
    }
    const BLOBS: u8 = 96;
    let limits = fs::read_to_string("/proc/self/limits").unwrap();
    let nofile = limits
        .lines()
        .find_map(|line| line.strip_prefix("Max open files"))
        .unwrap();
    assert_eq!(nofile.split_whitespace().next(), Some("48"));

    let f = Fixture::new();
    let writer = f.writer();
    let hashes: Vec<_> = (0..BLOBS)
        .map(|byte| {
            let hash = f.create_blob(&[byte]);
            register(&writer, "p", &hash, 1);
            hash
        })
        .collect();
    drop(writer);
    let prior = f.copy().unwrap();
    assert_eq!(prior.files.len(), usize::from(BLOBS) + 1);
    manifest_matches(&f.backups().join(&prior.directory), &prior);

    // Exercise cleanup after the same large copy publishes. Substitute equal
    // bytes in a different inode, retaining the original outside the attempt.
    let (at, prior_name) = (f.backups().to_path_buf(), prior.directory.clone());
    let relative = blob_name(&hashes[0]);
    let replaced = relative.clone();
    let moved = f._temp.path().join("moved-blob");
    let saved = moved.clone();
    let observed = std::rc::Rc::new(std::cell::Cell::new(None));
    let replacement = observed.clone();
    probe_with(move |phase| {
        if phase == Phase::Published {
            let path = attempt(&at, &prior_name).join(&replaced);
            fs::rename(&path, &saved)?;
            fs::copy(&saved, &path)?;
            replacement.set(Some(file_identity(&path)?));
        }
        Ok(())
    });
    let error = f.copy().unwrap_err().to_string();
    PROBE.set(None);
    assert!(error.contains("entry identity changed"), "{error}");
    assert!(error.contains("cleanup of"), "{error}");
    let failed = attempt(f.backups(), &prior.directory);
    assert_eq!(entries(&failed), [std::ffi::OsString::from("blobs")]);
    let path = failed.join(&relative);
    let shard = path.parent().unwrap();
    let prefix = shard.parent().unwrap();
    let hashes = prefix.parent().unwrap();
    assert_eq!(entries(shard), [path.file_name().unwrap()]);
    assert_eq!(entries(prefix), [shard.file_name().unwrap()]);
    assert_eq!(entries(hashes), [prefix.file_name().unwrap()]);
    assert_eq!(entries(hashes.parent().unwrap()), ["sha256"]);
    assert_eq!(file_identity(&path).unwrap(), observed.get().unwrap());
    assert_eq!(fs::read(&path).unwrap(), [0]);
    assert_eq!(fs::read(moved).unwrap(), [0]);
    manifest_matches(&f.backups().join(&prior.directory), &prior);
    drop(f);
    std::process::exit(73);
}

#[test]
fn a_restrictive_umask_still_yields_a_complete_private_backup() {
    assert_eq!(
        child("umask_child", &[("BACKUP_UMASK", "1".as_ref())]),
        Some(73)
    );
}

#[test]
fn umask_child() {
    if std::env::var_os("BACKUP_UMASK").is_none() {
        return;
    }
    let f = Fixture::new();
    let hash = f.create_blob(b"synthetic attachment");
    let writer = f.writer();
    register(&writer, "p", &hash, b"synthetic attachment".len());
    attachment(&writer, &hash);
    nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o777));
    let copy = f.copy().unwrap();
    let root = f.backups().join(&copy.directory);
    for dir in [
        "",
        "repos",
        "blobs",
        "blobs/sha256",
        &format!("blobs/sha256/{}", &hash[..2]),
        &format!("blobs/sha256/{}/{}", &hash[..2], &hash[2..4]),
    ] {
        let md = fs::symlink_metadata(root.join(dir)).unwrap();
        assert_eq!(md.mode() & 0o7777, 0o700, "{dir}");
    }
    manifest_matches(&root, &copy);
    drop(writer);
    drop(f);
    // The harness's own success cannot be told from a filter that ran nothing.
    std::process::exit(73);
}

/// The ids of the attempt that is interrupted and of the copy made after it.
const INTERRUPTED: &str = "synthetic-interrupted";
const LATER: &str = "synthetic-later-copy_";

#[test]
fn a_reopened_data_dir_leaves_interrupted_attempts_untouched() {
    assert_ne!(
        nix::unistd::geteuid().as_raw(),
        0,
        "requires a non-root test user"
    );
    for phase in ["after_mkdir", "created", "synced", "published"] {
        let temp = tempfile::tempdir().unwrap();
        assert_eq!(
            child(
                "interrupted_child",
                &[
                    ("BACKUP_CRASH_ROOT", temp.path().as_os_str()),
                    ("BACKUP_CRASH_PHASE", phase.as_ref()),
                ]
            ),
            Some(73),
            "{phase}"
        );
        let data = acquire(temp.path());
        let backups = data.database_path().with_file_name("backups");
        let before = entries(&backups);
        assert_eq!(before.len(), 2, "{phase}");
        let named = |id: &str| {
            let suffix = format!("-g{id}");
            let found = before
                .iter()
                .find(|name| name.to_str().unwrap().ends_with(&suffix));
            backups.join(found.unwrap())
        };
        let interrupted = named(INTERRUPTED);
        let prior = named(GENERATION);
        let prior_manifest = fs::read(prior.join(MANIFEST)).unwrap();
        let prior_db = fs::read(prior.join("orch.db")).unwrap();
        let info = fs::symlink_metadata(&interrupted).unwrap();
        if phase == "after_mkdir" {
            assert_eq!(info.mode() & 0o7777, 0);
            assert_eq!(
                fs::read_dir(&interrupted).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        } else {
            assert_eq!(interrupted.join(MANIFEST).is_file(), phase == "published");
        }
        let copy = copy(&data, &DeletionExclusion::default(), "p", LATER).unwrap();
        manifest_matches(&backups.join(copy.directory.clone()), &copy);
        let after = entries(&backups);
        assert_eq!(after.len(), 3, "{phase}");
        assert!(before.iter().all(|name| after.contains(name)));
        let after_info = fs::symlink_metadata(&interrupted).unwrap();
        assert_eq!(
            (info.ino(), info.mode(), info.mtime_nsec()),
            (after_info.ino(), after_info.mode(), after_info.mtime_nsec())
        );
        assert_eq!(fs::read(prior.join(MANIFEST)).unwrap(), prior_manifest);
        assert_eq!(fs::read(prior.join("orch.db")).unwrap(), prior_db);
        // The preservation is shown. A directory of mode 0 cannot be removed.
        if phase == "after_mkdir" {
            fs::set_permissions(&interrupted, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let root = temp.path().to_owned();
        drop(data);
        drop(temp);
        assert!(!root.exists(), "{phase}: the fixture root was left");
    }
}

#[test]
fn interrupted_child() {
    let Some(root) = std::env::var_os("BACKUP_CRASH_ROOT") else {
        return;
    };
    let phase = std::env::var("BACKUP_CRASH_PHASE").unwrap();
    let data = acquire(Path::new(&root));
    let mut writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&data, &mut writer).unwrap();
    seed_project(&writer);
    let exclusion = DeletionExclusion::default();
    copy(&data, &exclusion, "p", GENERATION).unwrap();
    if phase == "after_mkdir" {
        nix::sys::stat::umask(Mode::from_bits_truncate(0o777));
        OWNED_DIR_EXIT_AFTER_MKDIR.set(true);
    } else {
        let wanted = match phase.as_str() {
            "created" => Phase::Created,
            "synced" => Phase::Synced,
            "published" => Phase::Published,
            _ => unreachable!(),
        };
        probe_with(move |phase| {
            if phase == wanted {
                std::process::exit(73);
            }
            Ok(())
        });
    }
    copy(&data, &exclusion, "p", INTERRUPTED).unwrap();
}

#[test]
fn a_later_copy_preserves_lookalikes_and_damaged_prior_backups() {
    let f = Fixture::new();
    let (_, healthy) = with_prior_backup(&f);
    let backups = f.backups();
    let name =
        |nanos: u8, label: &str| backups.join(format!("19700101T000000.00000000{nanos}Z-g{label}"));
    let missing = name(0, GENERATION);
    let invalid = name(1, GENERATION);
    let mismatched = name(3, GENERATION);
    for root in [&missing, &invalid, &mismatched] {
        copy_tree(&backups.join(&healthy.directory), root).unwrap();
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fs::remove_file(missing.join(MANIFEST)).unwrap();
    fs::write(invalid.join(MANIFEST), b"incomplete").unwrap();
    let other = fs::read_to_string(mismatched.join(MANIFEST))
        .unwrap()
        .replace("full", "fuls");
    fs::write(mismatched.join(MANIFEST), &other).unwrap();
    let lookalike = name(2, &format!("{GENERATION}-export"));
    copy_tree(&missing, &lookalike).unwrap();
    fs::set_permissions(&lookalike, fs::Permissions::from_mode(0o700)).unwrap();

    let later = copy(&f.data, &f.exclusion, "p", LATER).unwrap();
    assert_eq!(entries(backups).len(), 6);
    for root in [&missing, &invalid, &mismatched, &lookalike] {
        assert_eq!(
            fs::read(root.join("orch.db")).unwrap(),
            fs::read(backups.join(&healthy.directory).join("orch.db")).unwrap()
        );
    }
    assert!(!missing.join(MANIFEST).exists());
    assert!(!lookalike.join(MANIFEST).exists());
    assert_eq!(fs::read(invalid.join(MANIFEST)).unwrap(), b"incomplete");
    assert_eq!(
        fs::read_to_string(mismatched.join(MANIFEST)).unwrap(),
        other
    );
    manifest_matches(&backups.join(&healthy.directory), &healthy);
    manifest_matches(&backups.join(&later.directory), &later);
}

/// Run the restore's check on the rows decoded from the published manifest's
/// bytes. The product has no reader of a full backup's manifest yet.
fn check_published_rows(root: &Path) -> std::result::Result<(), String> {
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    assert_eq!(manifest["kind"], "full");
    let schema = manifest["schema_version"].as_u64().unwrap() as u32;
    let files: Vec<_> = manifest["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| restore::Entry {
            name: file["name"].as_str().unwrap(),
            size: file["size"].as_u64().unwrap(),
            sha256: file["sha256"].as_str().unwrap(),
        })
        .collect();
    let dir = ConfinedDir::open(root).unwrap();
    restore::verify(&dir, restore::Kind::Full, schema, &files).map_err(|error| error.to_string())
}

/// The restore's check takes exactly what the copy publishes, and names the one
/// file that a manifest row and its payload no longer agree on.
#[test]
fn the_restore_check_takes_the_copys_entries() {
    let f = Fixture::new();
    let attached = b"synthetic attachment";
    let hash = f.create_blob(attached);
    let writer = f.writer();
    register(&writer, "p", &hash, attached.len());
    attachment(&writer, &hash);
    let copy = f.copy().unwrap();
    let root = f.backups().join(&copy.directory);
    let blob = blob_name(&hash);
    let database = fs::read(root.join("orch.db")).unwrap();
    let database_hash = BlobHash::of(&database).to_string();
    let published = fs::read_to_string(root.join(MANIFEST)).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&published).unwrap(),
        serde_json::json!({"kind": "full", "schema_version": SCHEMA_VERSION, "files": [
            {"name": blob, "size": attached.len(), "sha256": hash},
            {"name": "orch.db", "size": database.len(), "sha256": database_hash},
        ]})
    );
    check_published_rows(&root).unwrap();

    // Only the database's stated hash changes. Every payload stays as published.
    assert_eq!(published.matches(&database_hash).count(), 1);
    let other = BlobHash::of(b"not the database").to_string();
    fs::write(
        root.join(MANIFEST),
        published.replace(&database_hash, &other),
    )
    .unwrap();
    assert_eq!(
        check_published_rows(&root).unwrap_err(),
        "invalid data location: backup refused: orch.db differs from the manifest in size or \
         SHA-256"
    );
    assert_eq!(fs::read(root.join("orch.db")).unwrap(), database);
    assert_eq!(fs::read(root.join(&blob)).unwrap(), attached);

    // The published manifest again, over a payload of the same size.
    fs::write(root.join(MANIFEST), &published).unwrap();
    check_published_rows(&root).unwrap();
    fs::write(root.join(&blob), b"synthetic attachmenT").unwrap();
    assert_eq!(
        check_published_rows(&root).unwrap_err(),
        format!(
            "invalid data location: backup refused: {blob} differs from the manifest in size or \
             SHA-256"
        )
    );
}
