use super::super::{BACKUP_API_FAULT, BackupApiPhase, MANIFEST, copy};
use super::*;
use crate::{
    blob::DiskBlobStore,
    data_dir::{
        Holder, LockKind,
        confined::{
            OWNED_DIR_FAULT, OWNED_DIR_ROLLBACK_FAULT, OwnedDirStep, PUBLICATION_FAULT,
            PublicationPhase,
        },
    },
    sqlite::{
        ConnectionRole, FailureSource, SqliteError, Synchronous, migrations::migrate,
        open_connection,
    },
};
use rusqlite::{Connection, OpenFlags, params, types::ValueRef};
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
    sync::Arc,
};

mod pruned_usage;

const NAME: &str = "export.tar";
const FIVE_GIB: u64 = 5 << 30;
/// A synthetic stored id.
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
const HEALTHY_RETRY: &str = r#"{"v":1,"inline":"synthetic"}"#;
const RETRY_KEY: &str = "zz_tail";
const EVERY: [ExportSubject; 4] = [
    ExportSubject::Destination,
    ExportSubject::DataDirectory,
    ExportSubject::Backups,
    ExportSubject::Workspaces,
];
/// R80's line, stated here apart from the constant under test.
const LINE: &str = "note: the export holds private project data, including historical machine details \
(paths, process ids, boot ids); anyone who can read the file can read them";

/// Member names to bytes. A directory's name ends in `/` and has none.
type Tree = BTreeMap<String, Option<Vec<u8>>>;

struct Fixture {
    data: Arc<DataDir>,
    temp: tempfile::TempDir,
    backups: Box<Path>,
    destination: Box<Path>,
    parent: ConfinedDir,
    exclusion: DeletionExclusion,
    workspaces: ConfinedDir,
    state: FailureState,
}

impl Fixture {
    fn writer(&self) -> Connection {
        // This test writer is independent of the copy's pinned reader.
        Connection::open(self.data.database_path()).unwrap()
    }

    /// Stands for the open storage's writable connection: it keeps the WAL
    /// that the live source requires.
    fn keeper(&self) -> ConnectionHandle<'_> {
        open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal).unwrap()
    }

    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &temp.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "test".into(),
            },
        )
        .unwrap();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut writer).unwrap();
        writer
            .execute(
                "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
                [],
            )
            .unwrap();
        drop(writer);
        let destination = temp.path().join("destination").into_boxed_path();
        fs::create_dir(&destination).unwrap();
        fs::create_dir(temp.path().join("workspaces")).unwrap();
        Self {
            backups: data
                .database_path()
                .with_file_name("backups")
                .into_boxed_path(),
            parent: ConfinedDir::open(&destination).unwrap(),
            destination,
            data: Arc::new(data),
            workspaces: ConfinedDir::open(&temp.path().join("workspaces")).unwrap(),
            temp,
            exclusion: DeletionExclusion::default(),
            state: FailureState::new(),
        }
    }

    fn blob(&self, bytes: &[u8]) -> String {
        DiskBlobStore::open(self.data.root())
            .unwrap()
            .put(bytes)
            .unwrap()
            .to_string()
    }

    /// One registered attachment, so that a backup has a payload beside its database.
    fn seed(&self) -> String {
        let hash = self.blob(b"synthetic attachment");
        let writer =
            open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        register(&writer, "p", &hash, b"synthetic attachment".len());
        writer
            .execute(
                "INSERT INTO task_attachments VALUES ('p','task','attachment',?1)",
                [&hash],
            )
            .unwrap();
        hash
    }

    fn export_as(
        &self,
        name: &str,
        durable: bool,
        notify: impl FnOnce(&str) -> io::Result<()>,
        space: impl FnMut(ExportSubject, &ConfinedDir) -> io::Result<DiskSpace>,
    ) -> std::result::Result<Exported, Stopped> {
        let destination =
            Destination::admitted(ConfinedDir::open(&self.destination).unwrap(), name, durable);
        let keeper = self.keeper();
        export_with(
            &Export {
                data: &self.data,
                project: "p",
                state: &self.state,
                exclusion: &self.exclusion,
                generation: GENERATION,
                workspaces: &self.workspaces,
                destination: &destination,
                keeper: &keeper,
                proceed: &|_| Ok(()),
                settling: &|_| {},
            },
            notify,
            space,
        )
    }

    fn export(
        &self,
        space: impl FnMut(&ConfinedDir) -> io::Result<DiskSpace>,
    ) -> std::result::Result<Exported, Stopped> {
        self.export_as(NAME, true, |_| Ok(()), after_the_copy(space))
    }

    /// The backup that is not one of `known`.
    fn new_backup(&self, known: &[String]) -> Box<Path> {
        let mut names = entries(&self.backups);
        names.retain(|name| !known.contains(name));
        assert_eq!(names.len(), 1, "{names:?}");
        self.backups.join(&names[0]).into_boxed_path()
    }

    fn output(&self) -> Box<Path> {
        self.destination.join(NAME).into_boxed_path()
    }
}

fn retry_row(conn: &Connection, project: &str, key: &str, document: Option<&str>) {
    conn.execute(
        "INSERT INTO retry_queue VALUES (?1,?2,1,0,?3)",
        params![project, key, document],
    )
    .unwrap();
}

fn retry_document(conn: &Connection, key: &str) -> String {
    conn.query_row(
        "SELECT error FROM retry_queue WHERE project_id='p' AND task_id=?1",
        [key],
        |row| row.get(0),
    )
    .unwrap()
}

fn copied_database(f: &Fixture, export_route: bool, expected_members: &[String]) -> Connection {
    if export_route {
        let exported = f.export(ample).unwrap();
        assert!(matches!(exported.settlement, Settlement::Complete));
        let members = unpacked(&f.output());
        for member in expected_members {
            assert!(members.contains_key(member), "{member}");
        }
        let db = f.temp.path().join("archive.db");
        fs::write(&db, members["orch.db"].as_ref().unwrap()).unwrap();
        fs::remove_file(f.output()).unwrap();
        Connection::open(db).unwrap()
    } else {
        let attempt = copy(&f.data, &f.exclusion, "p", GENERATION).unwrap();
        for member in expected_members {
            assert!(
                attempt.files.iter().any(|file| file.name == *member),
                "{member}"
            );
        }
        Connection::open(f.backups.join(attempt.directory).join("orch.db")).unwrap()
    }
}

fn refused_copy(f: &Fixture, export_route: bool) -> Stopped {
    if export_route {
        f.export(|_| panic!("packing after refusal")).unwrap_err()
    } else {
        let error = copy(&f.data, &f.exclusion, "p", GENERATION).unwrap_err();
        let (why, backup_name) = classify(&error);
        Stopped {
            why,
            backup_removed: backup_name.is_none(),
            backup_name,
            detail: Some(Box::new(error)),
        }
    }
}

fn naming(task: Option<&str>, check: &'static str) -> ExportRefusal {
    ExportRefusal::Naming {
        task: task.map(str::to_owned),
        check,
    }
}

#[test]
fn m11_both_commit_orders_use_the_same_snapshot_on_both_routes() {
    use super::super::{PROBE, Phase};

    for export_route in [false, true] {
        for initially_healthy in [false, true] {
            let f = Fixture::new();
            let writer = f.writer();
            let original = if initially_healthy {
                HEALTHY_RETRY
            } else {
                "private-marker"
            };
            let updated = if initially_healthy {
                "private-marker"
            } else {
                HEALTHY_RETRY
            };
            retry_row(&writer, "p", RETRY_KEY, Some(original));
            let phase = if initially_healthy {
                Phase::RetriesChecked
            } else {
                Phase::SourcePinned
            };
            PROBE.set(Some(Box::new(move |at| {
                if at == phase {
                    writer
                        .execute(
                            "UPDATE retry_queue SET error=?1 WHERE project_id='p' AND task_id=?2",
                            params![updated, RETRY_KEY],
                        )
                        .unwrap();
                }
                Ok(())
            })));
            if initially_healthy {
                assert_eq!(
                    retry_document(&copied_database(&f, export_route, &[]), RETRY_KEY),
                    original
                );
                PROBE.take();
                assert_eq!(
                    refused_copy(&f, export_route).why,
                    naming(Some(RETRY_KEY), "document syntax")
                );
            } else {
                BACKUP_API_FAULT.set(Some(BackupApiPhase::Init));
                let stopped = refused_copy(&f, export_route);
                PROBE.take();
                assert_eq!(stopped.why, naming(Some(RETRY_KEY), "document syntax"));
                assert!(!format!("{stopped:?} {stopped}").contains("private-marker"));
                assert_eq!(BACKUP_API_FAULT.take(), Some(BackupApiPhase::Init));
                assert!(stopped.backup_removed);
                assert_eq!(
                    retry_document(&copied_database(&f, export_route, &[]), RETRY_KEY),
                    updated
                );
            }
            assert_eq!(retry_document(&f.writer(), RETRY_KEY), updated);
            assert!(f.state.failure().is_none());
        }
    }
}

#[test]
fn m11_walk_refuses_missing_tail_before_backup_api_and_preserves_cleanup_cause() {
    use super::super::{PROBE, Phase};
    use crate::blob::MAX_BLOB_BYTES;

    let f = Fixture::new();
    let prior = copy(&f.data, &f.exclusion, "p", GENERATION).unwrap();
    let incumbent = f.backups.join(&prior.directory).join(MANIFEST);
    let manifest = fs::read(&incumbent).unwrap();
    let writer = f.writer();
    let head = f.blob(&vec![b'a'; MAX_BLOB_BYTES as usize]);
    let tail = f.blob(b"z");
    register(&writer, "p", &head, MAX_BLOB_BYTES as usize);
    register(&writer, "p", &tail, 1);
    retry_row(&writer, "p", "aa_good", Some(HEALTHY_RETRY));
    let document = serde_json::json!({
        "v": 2, "refs": {"sha256": head, "bytes": MAX_BLOB_BYTES + 1}
    })
    .to_string();
    retry_row(&writer, "p", RETRY_KEY, Some(&document));
    writer
        .execute(
            "INSERT INTO retry_blob_refs VALUES ('p',?1,0,?2,?3)",
            params![RETRY_KEY, head, MAX_BLOB_BYTES as i64],
        )
        .unwrap();
    for export_route in [false, true] {
        for cleanup_fault in [false, true] {
            if cleanup_fault {
                PROBE.set(Some(Box::new(|at| {
                    if at == Phase::CleanupParentSync {
                        return Err(io::Error::other("synthetic cleanup sync fault"));
                    }
                    Ok(())
                })));
            }
            let untouched = if cleanup_fault {
                BackupApiPhase::Step
            } else {
                BackupApiPhase::Init
            };
            BACKUP_API_FAULT.set(Some(untouched));
            let stopped = refused_copy(&f, export_route);
            PROBE.take();
            assert_eq!(BACKUP_API_FAULT.take(), Some(untouched));
            assert_eq!(stopped.why, naming(Some(RETRY_KEY), "chunk count"));
            assert_eq!(stopped.backup_removed, !cleanup_fault);
            assert_eq!(stopped.backup_name.is_some(), cleanup_fault);
            assert_eq!(entries(&f.backups), [prior.directory.as_str()]);
            assert_eq!(fs::read(&incumbent).unwrap(), manifest);
            assert!(entries(&f.destination).is_empty());
            assert_eq!(retry_document(&writer, RETRY_KEY), document);
            assert_eq!(
                writer
                    .query_row(
                        "SELECT count(*) FROM blobs WHERE project_id='p'",
                        [],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                2
            );
            for hash in [&head, &tail] {
                assert!(
                    f.data
                        .database_path()
                        .with_file_name(member(hash))
                        .is_file()
                );
            }
            assert!(f.state.failure().is_none());
        }
    }
    writer
        .execute(
            "INSERT INTO retry_blob_refs VALUES ('p',?1,1,?2,1)",
            params![RETRY_KEY, tail],
        )
        .unwrap();
    for export_route in [false, true] {
        let db = copied_database(&f, export_route, &[member(&head), member(&tail)]);
        assert_eq!(retry_document(&db, RETRY_KEY), document);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM retry_blob_refs WHERE project_id='p' AND task_id=?1",
                [RETRY_KEY],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            2
        );
    }
}

#[test]
fn m11_key_bounds_and_bad_documents_apply_to_both_routes() {
    for export_route in [false, true] {
        let f = Fixture::new();
        let writer = f.writer();
        retry_row(&writer, "p", "aa_good.legacy", Some(HEALTHY_RETRY));
        let max = "Z".repeat(128);
        for (key, document, expected) in [
            (
                "zz_valid",
                None,
                naming(Some("zz_valid"), "missing diagnostic"),
            ),
            (
                &max,
                Some("private-marker"),
                naming(Some(&max), "document syntax"),
            ),
            (
                "zz.legacy",
                Some("private-marker"),
                naming(None, "document syntax"),
            ),
            (
                "zz\nmarker",
                Some("private-marker"),
                naming(None, "document syntax"),
            ),
            (
                "zz_valid",
                Some(r#"{"v":1,"inline":"private-marker","inline":"duplicate"}"#),
                naming(Some("zz_valid"), "document syntax"),
            ),
        ] {
            retry_row(&writer, "p", key, document);
            let stopped = refused_copy(&f, export_route);
            assert_eq!(stopped.why, expected);
            assert!(!format!("{stopped:?} {stopped}").contains("private-marker"));
            assert!(stopped.backup_removed);
            writer
                .execute("DELETE FROM retry_queue WHERE task_id=?1", [key])
                .unwrap();
        }
        for (key, document, expected) in [
            (
                "CAST(x'7aff' AS TEXT)",
                "'private-marker'",
                naming(None, "column value"),
            ),
            (
                "'zz_valid'",
                "CAST(x'ff' AS TEXT)",
                naming(Some("zz_valid"), "column value"),
            ),
            (
                "printf('%.*c',4194305,'z')",
                "'private-marker'",
                naming(None, "task key size"),
            ),
            (
                "'zz_valid'",
                "printf('%.*c',4194305,'z')",
                naming(Some("zz_valid"), "document size"),
            ),
        ] {
            writer
                .execute_batch(&format!(
                    "INSERT INTO retry_queue VALUES ('p',{key},1,0,{document})"
                ))
                .unwrap();
            assert_eq!(refused_copy(&f, export_route).why, expected);
            writer
                .execute(
                    "DELETE FROM retry_queue WHERE task_id<>'aa_good.legacy'",
                    [],
                )
                .unwrap();
        }
        assert_eq!(
            retry_document(&copied_database(&f, export_route, &[]), "aa_good.legacy"),
            HEALTHY_RETRY
        );
    }
}

#[test]
fn m11_binding_refuses_a_mixed_catalogue_before_naming_either_project() {
    let f = Fixture::new();
    let writer = f.writer();
    writer
        .execute(
            "INSERT INTO projects VALUES ('q','q','second','active',0,1)",
            [],
        )
        .unwrap();
    retry_row(&writer, "p", RETRY_KEY, None);
    retry_row(&writer, "q", RETRY_KEY, Some(HEALTHY_RETRY));
    for export_route in [false, true] {
        let stopped = refused_copy(&f, export_route);
        assert_eq!(stopped.why, ExportRefusal::Project);
        assert!(!format!("{stopped:?} {stopped}").contains(RETRY_KEY));
    }
    use crate::sqlite::retry_message::RetryReader;
    RetryReader::check_copy_complete(&writer, "q").unwrap();
    assert!(matches!(
        RetryReader::check_copy_complete(&writer, "p"),
        Err(SqliteError::BackupRetryNaming { .. })
    ));
}

#[test]
fn m11_native_codes_survive_queue_and_chunk_faults_and_only_fatal_faults_latch() {
    use crate::sqlite::retry_message::COPY_READ_FAULT;
    use rusqlite::ffi::{SQLITE_CORRUPT_INDEX, SQLITE_INTERRUPT};

    for at_chunk in [false, true] {
        for code in [SQLITE_CORRUPT_INDEX, SQLITE_INTERRUPT] {
            let f = Fixture::new();
            let writer = f.writer();
            let document = serde_json::json!({
                "v":2, "refs":{"sha256": BlobHash::of(b"synthetic").to_string(), "bytes":65537}
            })
            .to_string();
            retry_row(&writer, "p", "aa_earlier", Some(HEALTHY_RETRY));
            retry_row(&writer, "p", RETRY_KEY, Some(&document));
            for export_route in [false, true] {
                COPY_READ_FAULT.set(Some((at_chunk, code)));
                let stopped = refused_copy(&f, export_route);
                assert_eq!(COPY_READ_FAULT.take(), None);
                assert_eq!(stopped.why, ExportRefusal::Failed);
                assert!(matches!(
                    stopped.detail.as_deref(),
                    Some(SqliteError::Sql(rusqlite::Error::SqliteFailure(error, _)))
                        if error.extended_code == code
                ));
                assert!(stopped.backup_removed);
            }
            assert_eq!(
                f.state.failure().map(|failure| failure.source),
                (code == SQLITE_CORRUPT_INDEX).then_some(FailureSource::Tool)
            );
        }
    }
}

fn register(conn: &Connection, project: &str, hash: &str, size: usize) {
    conn.execute(
        "INSERT INTO blobs VALUES (?1,?2,?3,'disk',0,NULL)",
        params![project, hash, size as i64],
    )
    .unwrap();
}

fn ample(_: &ConfinedDir) -> io::Result<DiskSpace> {
    Ok(DiskSpace {
        available: 1 << 40,
        total: 1 << 40,
    })
}

/// `space` answers for the destination once the backup stands, which is when
/// the writer asks. The measurement before the copy and every other filesystem
/// are ample.
fn after_the_copy(
    mut space: impl FnMut(&ConfinedDir) -> io::Result<DiskSpace>,
) -> impl FnMut(ExportSubject, &ConfinedDir) -> io::Result<DiskSpace> {
    let mut measured = false;
    move |subject, dir| {
        if subject != ExportSubject::Destination || !std::mem::replace(&mut measured, true) {
            return ample(dir);
        }
        space(dir)
    }
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn tree(root: &Path) -> Tree {
    fn walk(dir: &Path, prefix: &str, found: &mut Tree) {
        for name in entries(dir) {
            let path = dir.join(&name);
            let kind = fs::symlink_metadata(&path).unwrap().file_type();
            if kind.is_dir() {
                let name = format!("{prefix}{name}/");
                found.insert(name.clone(), None);
                walk(&path, &name, found);
            } else {
                assert!(kind.is_file(), "{prefix}{name}");
                found.insert(format!("{prefix}{name}"), Some(fs::read(path).unwrap()));
            }
        }
    }
    let mut found = Tree::new();
    walk(root, "", &mut found);
    found
}

/// The members as the `tar` crate's own iterator reads them, not as Orch's
/// reader frames them.
fn unpacked(archive: &Path) -> Tree {
    let mut archive = tar::Archive::new(fs::File::open(archive).unwrap());
    let mut found = Tree::new();
    for entry in archive.entries().unwrap() {
        let mut entry = entry.unwrap();
        let name = String::from_utf8(entry.path_bytes().into_owned()).unwrap();
        let bytes = if entry.header().entry_type().is_dir() {
            None
        } else {
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes).unwrap();
            Some(bytes)
        };
        assert!(found.insert(name, bytes).is_none(), "a member twice");
    }
    found
}

#[test]
fn the_notice_is_one_exact_line_given_before_any_work() {
    let f = Fixture::new();
    f.seed();
    let released = format!("{:?}", DeletionExclusion::default());
    let mut given = Vec::new();
    let exported = f
        .export_as(
            NAME,
            true,
            |line| {
                assert_eq!(entries(&f.backups), [""; 0]);
                assert_eq!(entries(&f.destination), [""; 0]);
                assert_eq!(format!("{:?}", f.exclusion), released);
                given.push(line.to_owned());
                Ok(())
            },
            |_, dir| ample(dir),
        )
        .unwrap();
    assert!(matches!(exported.settlement, Settlement::Complete));
    assert_eq!(given, [LINE]);
    assert_eq!(LINE.lines().count(), 1);
}

#[test]
fn a_notice_that_cannot_be_given_starts_no_work() {
    let f = Fixture::new();
    f.seed();
    let stopped = f
        .export_as(
            NAME,
            true,
            |_| Err(io::ErrorKind::BrokenPipe.into()),
            |_, _| panic!("measured after a lost notice"),
        )
        .unwrap_err();
    assert!(
        matches!(stopped.detail.as_deref(), Some(SqliteError::Io(e)) if e.kind() == io::ErrorKind::BrokenPipe)
    );
    assert_eq!(entries(&f.backups), [""; 0]);
    assert_eq!(entries(&f.destination), [""; 0]);
}

#[test]
fn a_durable_export_removes_only_its_own_temporary_backup() {
    let f = Fixture::new();
    let hash = f.seed();
    let prior = copy(&f.data, &f.exclusion, "p", GENERATION).unwrap();
    let before = tree(&f.backups);
    let released = format!("{:?}", DeletionExclusion::default());
    let measured = Cell::new(0);
    let exported = f
        .export(|dir| {
            measured.set(measured.get() + 1);
            // The writer runs on a finished backup, with deletion let go again.
            assert_eq!(format!("{:?}", f.exclusion), released);
            let made = f.new_backup(std::slice::from_ref(&prior.directory));
            assert!(made.join(MANIFEST).is_file());
            ample(dir)
        })
        .unwrap();
    assert_eq!(measured.get(), 2);
    assert!(matches!(exported.settlement, Settlement::Complete));
    assert_eq!(tree(&f.backups), before);
    assert_eq!(entries(&f.destination), [NAME]);
    let metadata = fs::symlink_metadata(f.output()).unwrap();
    assert_eq!(metadata.mode() & 0o7777, 0o600);
    assert_eq!(metadata.nlink(), 1);
    assert_eq!(metadata.len(), exported.bytes);
    let archive = unpacked(&f.output());
    assert_eq!(
        exported.manifest_digest,
        BlobHash::of(archive[MANIFEST].as_ref().unwrap())
    );
    assert_eq!(
        archive[&member(&hash)].as_deref(),
        Some(&b"synthetic attachment"[..])
    );
}

/// Each cell as its storage class and raw bytes.
type CellBytes = (u8, Vec<u8>);
type Rows = BTreeMap<String, Vec<Vec<CellBytes>>>;

fn cell_bytes(value: ValueRef<'_>) -> CellBytes {
    match value {
        ValueRef::Null => (0, Vec::new()),
        ValueRef::Integer(value) => (1, value.to_le_bytes().to_vec()),
        ValueRef::Real(value) => (2, value.to_bits().to_le_bytes().to_vec()),
        ValueRef::Text(value) => (3, value.to_vec()),
        ValueRef::Blob(value) => (4, value.to_vec()),
    }
}

fn immutable(database: &Path) -> Connection {
    Connection::open_with_flags(
        format!("file:{}?immutable=1", database.display()),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )
    .unwrap()
}

/// Every row of every table that the database's own schema lists.
fn rows(db: &Connection) -> Rows {
    let mut tables = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")
        .unwrap();
    let names: Vec<String> = tables
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|name| name.unwrap())
        .collect();
    let mut found = Rows::new();
    for name in names {
        let mut statement = db.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
        let width = statement.column_count();
        let mut query = statement.query([]).unwrap();
        let mut table = Vec::new();
        while let Some(row) = query.next().unwrap() {
            let cells: Vec<_> = (0..width)
                .map(|column| cell_bytes(row.get_ref(column).unwrap()))
                .collect();
            table.push(cells);
        }
        table.sort();
        found.insert(name, table);
    }
    found
}

fn schema(db: &Connection) -> (i64, Vec<[Option<String>; 4]>) {
    let version = db
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    let mut statement = db
        .prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name")
        .unwrap();
    let objects = statement
        .query_map([], |row| {
            Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?])
        })
        .unwrap()
        .map(|object| object.unwrap())
        .collect();
    (version, objects)
}

fn same_database(left: &Connection, right: &Connection) -> std::result::Result<(), String> {
    if schema(left) != schema(right) {
        return Err("schema".into());
    }
    same_rows(&rows(left), &rows(right))
}

fn same_rows(left: &Rows, right: &Rows) -> std::result::Result<(), String> {
    for (table, rows) in left {
        if right.get(table) != Some(rows) {
            return Err(format!("rows of {table}"));
        }
    }
    if left.len() != right.len() {
        return Err("tables".into());
    }
    Ok(())
}

/// Exercise the same comparator with altered views of the verified staged rows.
fn assert_staged_row_sensitivity(db: &Connection, expected: &Rows, staged: &Rows) {
    let tasks = db.prepare("SELECT * FROM tasks").unwrap();
    let id = tasks.column_index("id").unwrap();
    let position = tasks.column_index("position").unwrap();
    let revision = tasks.column_index("revision").unwrap();
    let task_rows = &staged["tasks"];
    assert_eq!(task_rows.len(), 2);
    let task = task_rows
        .iter()
        .position(|row| row[id] == cell_bytes(ValueRef::Text(b"task")))
        .unwrap();
    let other = 1 - task;
    assert_eq!(task_rows[task][position], cell_bytes(ValueRef::Integer(1)));
    assert_eq!(task_rows[other][position], cell_bytes(ValueRef::Integer(2)));
    assert_eq!(task_rows[task][revision], cell_bytes(ValueRef::Integer(1)));

    let mut swapped = staged.clone();
    let swapped_tasks = swapped.get_mut("tasks").unwrap();
    swapped_tasks[task][position] = task_rows[other][position].clone();
    swapped_tasks[other][position] = task_rows[task][position].clone();
    assert_eq!(same_rows(expected, &swapped), Err("rows of tasks".into()));

    let mut changed_revision = staged.clone();
    let changed = &mut changed_revision.get_mut("tasks").unwrap()[task][revision];
    *changed = cell_bytes(ValueRef::Integer(2));
    assert_eq!(
        same_rows(expected, &changed_revision),
        Err("rows of tasks".into())
    );

    let mut changed_class = staged.clone();
    changed_class.get_mut("tasks").unwrap()[task][revision] =
        cell_bytes(ValueRef::Blob(&1_i64.to_le_bytes()));
    assert_eq!(
        same_rows(expected, &changed_class),
        Err("rows of tasks".into())
    );

    let mut omitted_table = staged.clone();
    assert_eq!(omitted_table.remove("agents"), Some(Vec::new()));
    assert_eq!(
        same_rows(expected, &omitted_table),
        Err("rows of agents".into())
    );

    let config = db.prepare("SELECT * FROM daemon_config").unwrap();
    let key = config.column_index("key").unwrap();
    let value = config.column_index("value").unwrap();
    let mut omitted_row = staged.clone();
    let config_rows = omitted_row.get_mut("daemon_config").unwrap();
    let marker = config_rows
        .iter()
        .position(|row| row[key] == cell_bytes(ValueRef::Text(b"archive-proof")))
        .unwrap();
    let removed = config_rows.remove(marker);
    assert_eq!(removed[value], cell_bytes(ValueRef::Text(b"retained")));
    assert_eq!(
        same_rows(expected, &omitted_row),
        Err("rows of daemon_config".into())
    );
}

/// The registrations in the database against the blob files of the tree, both ways.
fn blobs_match_rows(db: &Connection, tree: &Tree) -> std::result::Result<(), String> {
    let mut statement = db
        .prepare("SELECT DISTINCT sha256,size FROM blobs")
        .unwrap();
    let registered: BTreeSet<(String, u64)> = statement
        .query_map([], |row| Ok((row.get(0)?, row.get::<_, i64>(1)? as u64)))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    let mut stored = BTreeSet::new();
    for (name, bytes) in tree {
        let (Some(path), Some(bytes)) = (name.strip_prefix("blobs/sha256/"), bytes) else {
            continue;
        };
        let hash = format!("{:x}", Sha256::digest(bytes));
        if path != format!("{}/{}/{hash}", &hash[..2], &hash[2..4]) {
            return Err(format!("{name} does not hold what it names"));
        }
        stored.insert((hash, bytes.len() as u64));
    }
    if stored != registered {
        return Err("registrations and files differ".into());
    }
    Ok(())
}

struct Seeded {
    /// Registered, and no row refers to it.
    unreferenced: String,
    /// On disk, and no row names it.
    unregistered: String,
}

/// A blob's path, in the data directory and in the archive alike.
fn member(hash: &str) -> String {
    format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4])
}

/// Rows and objects of each kind the oracle has to carry. Synthetic throughout.
fn seed_every_kind(f: &Fixture) -> Seeded {
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let object = |project: &str, bytes: &[u8]| {
        let hash = f.blob(bytes);
        register(&writer, project, &hash, bytes.len());
        hash
    };
    object("p", b"");
    let unreferenced = object("p", b"registered and referred to by nothing");
    let unregistered = f.blob(b"no row names this file");

    let event = object("p", b"named only by an event");
    writer
        .execute(
            "INSERT INTO run_events VALUES ('p','run',0,0,'output',json_array('orch.event.blob.v1',?1))",
            [&event],
        )
        .unwrap();

    let chunks = [object("p", b"first chunk"), object("p", b"second chunk")];
    writer
        .execute(
            "INSERT INTO retry_queue VALUES ('p','task',1,0,'{\"v\":1,\"inline\":\"synthetic\"}')",
            [],
        )
        .unwrap();
    for (ordinal, chunk, size) in [(0, 0, 11), (1, 1, 12), (2, 0, 11)] {
        writer
            .execute(
                "INSERT INTO retry_blob_refs VALUES ('p','task',?1,?2,?3)",
                params![ordinal, chunks[chunk], size],
            )
            .unwrap();
    }

    // Keys out of order and uneven spaces: only the stored bytes can match. The
    // product's reader admits both Tasks, as an export requires.
    for (id, title, position) in [("task", "synthetic", 1), ("emptied", "emptied", 2)] {
        writer
            .execute(
                "INSERT INTO tasks (project_id,id,title,description,status,priority,attempts,
                   max_attempts,position,created_by_kind,created_at,updated_at,revision)
                 VALUES ('p',?1,?2,'','todo',1,0,3,?3,'owner',0,0,1)",
                params![id, title, position],
            )
            .unwrap();
        let detail = format!(
            r#"{{ "title" : "{title}",   "id":"{id}", "description":"", "status":"todo",
  "priority":1, "labels":[], "depends_on":[], "attempts":0, "max_attempts":3,
  "created_at":"1970-01-01T00:00:00.000Z",  "updated_at":"1970-01-01T00:00:00.000Z" }}"#
        );
        writer
            .execute(
                "INSERT INTO task_details VALUES ('p',?1,1,?2,?3,?4)",
                params![
                    id,
                    detail,
                    detail.len() as i64,
                    format!("{:x}", Sha256::digest(&detail))
                ],
            )
            .unwrap();
    }
    // A task with no Run left, whose counters remain (R144).
    writer
        .execute_batch(
            "INSERT INTO task_epochs VALUES ('p','emptied',4,0);
             INSERT INTO counters VALUES ('p','run:emptied',3);",
        )
        .unwrap();

    let text: &[u8] = b"a message body held as an object";
    let body = object("p", text);
    writer
        .execute(
            "INSERT INTO messages (project_id,id,from_agent_id,subject,body,created_at_text,
               channel,status,position,revision)
             VALUES ('p','message','agent','subject','','2026-01-01T00:00:00Z','direct','pending',0,1)",
            [],
        )
        .unwrap();
    writer
        .execute(
            "INSERT INTO entity_details VALUES ('p','message',0,'message',1,'{}',2,?1)",
            [format!("{:x}", Sha256::digest(b"{}"))],
        )
        .unwrap();
    writer
        .execute(
            "INSERT INTO entity_blob_refs VALUES ('p','message',0,'message','/body',0,?1,?2)",
            params![body, text.len() as i64],
        )
        .unwrap();
    // Text that is not UTF-8 must travel as its bytes.
    writer
        .execute(
            "INSERT INTO context_entries (project_id,key,value,set_by_kind,position,revision)
             VALUES ('p','raw',CAST(x'ff00fe' AS TEXT),'owner',0,1)",
            [],
        )
        .unwrap();
    Seeded {
        unreferenced,
        unregistered,
    }
}

#[tokio::test]
async fn storage_export_reproduces_snapshot_in_confined_unpack_under_import_lock() {
    use super::super::{PROBE, Phase, measure_space};
    use crate::{
        data_dir::backup::restore::manifest::archive::unpack::unpack,
        sqlite::{SqliteStorage, StorageOptions},
    };
    use orch_core::store::{Caller, Principal};
    use std::{ffi::OsStr, rc::Rc};

    let f = Fixture::new();
    let seeded = seed_every_kind(&f);
    f.writer()
        .execute(
            "INSERT INTO daemon_config(key,value,revision) VALUES ('archive-proof','retained',7)",
            [],
        )
        .unwrap();
    let storage = SqliteStorage::open(f.data.clone(), StorageOptions::default()).unwrap();
    let live = open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let before_export = rows(&live);
    let snapshot = Rc::new(Cell::new(None));
    let backups = f.backups.clone();
    let captured = snapshot.clone();
    PROBE.set(Some(Box::new(move |phase| {
        // Capture the finished backup before the exporter packs it.
        if phase == Phase::Published {
            let names = entries(&backups);
            assert_eq!(names.len(), 1);
            assert!(
                captured
                    .replace(Some(tree(&backups.join(&names[0]))))
                    .is_none()
            );
        }
        Ok(())
    })));
    let report = storage.export_to(
        Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        },
        &f.exclusion,
        GENERATION,
        &f.workspaces,
        &f.output(),
        |_| Ok(()),
    );
    PROBE.take();
    let report = report.unwrap();
    let snapshot = snapshot.take().expect("the export made a backup");

    let destination_path = f.temp.path().join("import-target");
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "test".into(),
    };
    let destination = DataDir::acquire(&destination_path, &holder).unwrap();
    let destination_before = tree(&destination_path);
    let space = measure_space(destination.root()).unwrap();
    let scratch = "archive-input";
    let unpacked = unpack(
        &f.parent,
        OsStr::new(NAME),
        destination.root(),
        scratch,
        space.available,
        space.total,
    )
    .unwrap();

    let staged_path = destination_path.join(scratch);
    let staged = tree(&staged_path);
    let snapshot_db = f.temp.path().join("snapshot.db");
    fs::write(&snapshot_db, snapshot["orch.db"].as_ref().unwrap()).unwrap();
    {
        let db = immutable(&staged_path.join("orch.db"));
        same_database(&immutable(&snapshot_db), &db).unwrap();
        let staged_rows = rows(&db);
        same_rows(&before_export, &staged_rows).unwrap();
        assert_staged_row_sensitivity(&db, &before_export, &staged_rows);
        blobs_match_rows(&db, &staged).unwrap();
    }
    assert_eq!(staged[MANIFEST], snapshot[MANIFEST]);
    assert_eq!(
        unpacked.manifest_digest,
        BlobHash::of(snapshot[MANIFEST].as_ref().unwrap())
    );
    assert_eq!(unpacked.manifest_digest, report.manifest_sha256);
    assert_eq!(
        staged.keys().collect::<Vec<_>>(),
        snapshot.keys().collect::<Vec<_>>()
    );
    assert!(staged.contains_key(&member(&seeded.unreferenced)));
    assert!(!staged.contains_key(&member(&seeded.unregistered)));
    assert!(!destination.database_path().exists());
    assert!(matches!(
        DataDir::acquire(&destination_path, &holder),
        Err(DataDirError::Held(_))
    ));
    unpacked.scratch.discard().unwrap();
    assert_eq!(tree(&destination_path), destination_before);
    assert_eq!(rows(&live), before_export);
    drop(live);
    storage.close().await.unwrap();
}

/// Stage 1 of the round trip: the finished backup against the unpacked archive,
/// before any restore. No product encoder, typed read or manifest is trusted.
#[test]
fn the_archive_reproduces_every_row_and_blob_of_the_backup() {
    let f = Fixture::new();
    let seeded = seed_every_kind(&f);
    let mut snapshot = None;
    let exported = f
        .export(|dir| {
            snapshot.get_or_insert_with(|| tree(&f.new_backup(&[])));
            ample(dir)
        })
        .unwrap();
    assert!(matches!(exported.settlement, Settlement::Complete));
    let snapshot = snapshot.unwrap();
    let archive = unpacked(&f.output());

    // The same members, so the manifest too, byte for byte, and nothing beside them.
    assert_eq!(archive, snapshot);
    assert_eq!(
        Sha256::digest(archive["orch.db"].as_ref().unwrap()),
        Sha256::digest(snapshot["orch.db"].as_ref().unwrap())
    );
    assert!(archive.contains_key("repos/"));
    assert!(
        !archive
            .keys()
            .any(|name| name.starts_with("repos/") && name != "repos/")
    );
    assert!(archive.contains_key(&member(&seeded.unreferenced)));
    let stray = f
        .data
        .database_path()
        .with_file_name(member(&seeded.unregistered));
    assert!(stray.is_file());
    assert!(!archive.contains_key(&member(&seeded.unregistered)));

    let scratch = tempfile::tempdir().unwrap();
    let database = |name: &str, tree: &Tree| {
        let path = scratch.path().join(name);
        fs::write(&path, tree["orch.db"].as_ref().unwrap()).unwrap();
        path
    };
    let packed = database("packed.db", &archive);
    let copied = immutable(&database("copied.db", &snapshot));
    let db = immutable(&packed);
    let live = open_connection(&f.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();

    // Each kind is there, or the comparisons below would prove little.
    for (kind, query) in [
        (
            "repeated retry object",
            "SELECT count(*)=1 FROM (SELECT 1 FROM retry_blob_refs GROUP BY sha256 HAVING count(*)=2)",
        ),
        (
            "zero-byte blob",
            "SELECT count(*)=1 FROM blobs WHERE size=0",
        ),
        ("event object", "SELECT count(*)=1 FROM run_events"),
        ("retry chunks", "SELECT count(*)=3 FROM retry_blob_refs"),
        ("task detail", "SELECT count(*)=2 FROM task_details"),
        (
            "entity reference",
            "SELECT count(*)=1 FROM entity_blob_refs",
        ),
        ("message", "SELECT count(*)=1 FROM messages"),
        (
            "emptied task",
            "SELECT count(*)=1 FROM counters WHERE NOT EXISTS (SELECT 1 FROM runs)",
        ),
        (
            "raw text",
            "SELECT count(*)=1 FROM context_entries WHERE CAST(value AS BLOB)=x'ff00fe'",
        ),
    ] {
        assert!(
            db.query_row(query, [], |row| row.get::<_, bool>(0))
                .unwrap(),
            "{kind}"
        );
    }
    same_database(&copied, &db).unwrap();
    // No writer ran meanwhile, so the live rows are the rows to reproduce.
    let (live_rows, packed_rows) = (rows(&live), rows(&db));
    assert_eq!(live_rows, packed_rows);
    blobs_match_rows(&db, &archive).unwrap();

    // The comparisons must fail on damage.
    for (name, table, damage) in [
        (
            "cell.db",
            "tasks",
            "UPDATE tasks SET title='Synthetic' WHERE id='task'",
        ),
        ("row.db", "counters", "DELETE FROM counters"),
        (
            "swap.db",
            "tasks",
            "UPDATE tasks SET title=CASE id WHEN 'task' THEN 'emptied' ELSE 'synthetic' END",
        ),
        (
            "raw.db",
            "context_entries",
            "UPDATE context_entries SET value=CAST(x'ff00fd' AS TEXT)",
        ),
    ] {
        let path = database(name, &archive);
        Connection::open(&path)
            .unwrap()
            .execute_batch(damage)
            .unwrap();
        assert_eq!(
            same_database(&db, &immutable(&path)),
            Err(format!("rows of {table}")),
            "{name}"
        );
    }
    let last = archive
        .iter()
        .rfind(|(name, bytes)| name.starts_with("blobs/") && bytes.is_some())
        .unwrap()
        .0;
    let mut dropped = archive.clone();
    dropped.remove(last);
    assert_eq!(
        blobs_match_rows(&db, &dropped),
        Err("registrations and files differ".into())
    );
    let extra = format!("{:x}", Sha256::digest(b"extra"));
    let mut added = archive.clone();
    added.insert(
        format!("blobs/sha256/{}/{}/{extra}", &extra[..2], &extra[2..4]),
        Some(b"extra".to_vec()),
    );
    assert_eq!(
        blobs_match_rows(&db, &added),
        Err("registrations and files differ".into())
    );
    let mut altered = archive.clone();
    altered.insert(last.clone(), Some(b"other bytes".to_vec()));
    assert_eq!(
        blobs_match_rows(&db, &altered),
        Err(format!("{last} does not hold what it names"))
    );
}

#[test]
fn space_is_the_exact_archive_and_the_floor_on_the_destination() {
    let f = Fixture::new();
    f.seed();
    let bytes = f.export(ample).unwrap().bytes;
    fs::remove_file(f.output()).unwrap();

    // D13's charge for one entry holding the archive, with 4,096-byte units.
    let archive = bytes + bytes.div_ceil(64) + 2 * 4096;

    for (total, floor) in [
        (1, FIVE_GIB),
        (20 * FIVE_GIB, FIVE_GIB),
        (20 * FIVE_GIB + 1, FIVE_GIB + 1),
        (40 * FIVE_GIB, 2 * FIVE_GIB),
    ] {
        // What is free before the archive is written, and after.
        for (before, after, refused) in [
            (
                archive + floor - 1,
                floor,
                Some((archive + floor, archive + floor - 1)),
            ),
            (archive + floor, floor - 1, Some((floor, floor - 1))),
            (archive + floor, floor, None),
        ] {
            let mut free = [before, after].into_iter();
            let result = f.export(|_| {
                Ok(DiskSpace {
                    available: free.next().expect("measured a third time"),
                    total,
                })
            });
            match refused {
                Some((needed, available)) => {
                    let stopped = result.unwrap_err();
                    assert_eq!(
                        stopped.why,
                        ExportRefusal::Space {
                            subject: ExportSubject::Destination,
                            needed,
                            free: available,
                        }
                    );
                    assert!(stopped.backup_removed);
                    assert_eq!(entries(&f.destination), [""; 0]);
                }
                None => {
                    assert!(matches!(result.unwrap().settlement, Settlement::Complete));
                    fs::remove_file(f.output()).unwrap();
                }
            }
            assert_eq!(entries(&f.backups), [""; 0]);
        }
    }
}

#[test]
fn space_that_cannot_be_known_refuses() {
    let f = Fixture::new();
    f.seed();
    let error = f
        .export(|_| {
            Ok(DiskSpace {
                available: u64::MAX,
                total: 0,
            })
        })
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "export refused: the destination reports no filesystem capacity, so its free space \
         cannot be checked"
    );
    let stopped = f
        .export(|_| Err(io::Error::from_raw_os_error(nix::libc::EIO)))
        .unwrap_err();
    assert_eq!(stopped.why, ExportRefusal::Failed);
    assert!(
        matches!(stopped.detail.as_deref(), Some(SqliteError::Io(e)) if e.raw_os_error() == Some(nix::libc::EIO))
    );
    assert_eq!(entries(&f.destination), [""; 0]);
    assert_eq!(entries(&f.backups), [""; 0]);

    let largest = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    assert!(reserve(largest, ExportSubject::Destination, 1).is_ok());
    assert!(reserve(largest, ExportSubject::Destination, u64::MAX).is_err());
}

#[test]
fn the_destinations_own_filesystem_is_measured() {
    let f = Fixture::new();
    let space = measure_space(&f.parent).unwrap();
    let named = nix::sys::statvfs::statvfs(f.destination.as_ref()).unwrap();
    assert_eq!(space.total, named.blocks() * named.fragment_size());
    assert!(space.total > 0 && space.available <= space.total);
}

#[test]
fn a_failure_before_publication_removes_the_backup_and_publishes_nothing() {
    for case in ["taken", "write", "name", "source"] {
        let f = Fixture::new();
        let hash = f.seed();
        let prior = copy(&f.data, &f.exclusion, "p", GENERATION).unwrap();
        let before = tree(&f.backups);
        if case == "taken" {
            fs::write(f.output(), b"original").unwrap();
        }
        if case == "source" {
            fs::remove_file(f.data.database_path().with_file_name(member(&hash))).unwrap();
        }
        let destination = tree(&f.destination);
        let name = if case == "name" { "a/b" } else { NAME };
        let error = f
            .export_as(
                name,
                true,
                |_| Ok(()),
                after_the_copy(|dir| {
                    assert_ne!(case, "source", "measured without a backup");
                    if case == "write" {
                        // Armed after the backup, so the archive's own write takes it.
                        PUBLICATION_FAULT.set(Some((PublicationPhase::Write, false)));
                    }
                    ample(dir)
                }),
            )
            .unwrap_err();
        assert!(PUBLICATION_FAULT.replace(None).is_none(), "{case}");
        assert!(error.backup_removed, "{case}");
        assert_eq!(
            error.why,
            match case {
                "taken" => ExportRefusal::Destination(DestinationFault::NameTaken),
                _ => ExportRefusal::Failed,
            },
            "{case}"
        );
        let expected = match case {
            "taken" => "export refused: the destination name exists; nothing was replaced",
            "write" => "injected publication failure",
            "name" => "not one path component",
            _ => "No such file",
        };
        let error = error.to_string();
        assert!(error.contains(expected), "{case}: {error}");
        assert!(!error.contains("cleanup of"), "{case}: {error}");
        assert_eq!(tree(&f.destination), destination, "{case}");
        assert_eq!(tree(&f.backups), before, "{case}");
        assert_eq!(entries(&f.backups), [prior.directory], "{case}");
    }
}

#[test]
fn a_cleanup_that_cannot_finish_is_reported_beside_the_refusal() {
    let f = Fixture::new();
    f.seed();
    let error = f
        .export(|_| {
            fs::write(f.new_backup(&[]).join("foreign"), b"not ours")?;
            Ok(DiskSpace {
                available: 0,
                total: 1,
            })
        })
        .unwrap_err();
    // The type of the first failure survives, and the removal is not claimed.
    assert!(matches!(
        error.why,
        ExportRefusal::Space {
            subject: ExportSubject::Destination,
            ..
        }
    ));
    assert!(!error.backup_removed);
    assert_eq!(
        error.backup_name.as_deref(),
        f.new_backup(&[]).file_name().unwrap().to_str()
    );
    let error = error.to_string();
    let left = f.new_backup(&[]);
    let name = left.file_name().unwrap().to_str().unwrap();
    assert!(
        error.starts_with("export refused: the destination needs "),
        "{error}"
    );
    assert!(
        error.contains(&format!("; cleanup of {name} failed: ")),
        "{error}"
    );
    // Only what this attempt cannot prove its own remains.
    assert_eq!(
        tree(&left),
        Tree::from([("foreign".into(), Some(b"not ours".to_vec()))])
    );
    assert_eq!(entries(&f.destination), [""; 0]);
}

#[test]
fn an_unsupported_link_names_the_backup_if_its_removal_cannot_be_proven() {
    use crate::data_dir::backup::restore::manifest::archive::pack::LINK_FAULT;

    let f = Fixture::new();
    f.seed();
    LINK_FAULT.set(Some(io::ErrorKind::Unsupported));
    let mut left = None;
    let stopped = f
        .export(|dir| {
            if left.is_none() {
                let backup = f.new_backup(&[]);
                fs::write(backup.join("foreign"), b"not ours")?;
                left = backup.file_name().unwrap().to_str().map(str::to_owned);
            }
            ample(dir)
        })
        .unwrap_err();
    assert!(LINK_FAULT.take().is_none());
    assert_eq!(stopped.why, DestinationFault::UnsupportedLink.into());
    assert!(!stopped.backup_removed);
    assert!(left.is_some());
    assert_eq!(stopped.backup_name, left);
    assert!(!f.output().exists());
    assert_eq!(
        fs::read(f.new_backup(&[]).join("foreign")).unwrap(),
        b"not ours"
    );
}

#[test]
fn a_child_rollback_is_settled_by_the_removal_of_the_whole_attempt() {
    // At each phase the next directory made is a child: `blobs`, then a shard.
    for phase in [
        super::super::Phase::Created,
        super::super::Phase::BeforeBlobShard,
    ] {
        // Refusing the child's rmdir also keeps the attempt from being removed.
        for rollback in [OwnedDirStep::RemovalSync, OwnedDirStep::Remove] {
            let f = Fixture::new();
            let hash = f.seed();
            let child = match phase {
                super::super::Phase::Created => "blobs",
                _ => &hash[..2],
            };
            super::super::PROBE.set(Some(Box::new(move |at| {
                if at == phase {
                    OWNED_DIR_FAULT.set(Some(OwnedDirStep::ParentSync));
                    OWNED_DIR_ROLLBACK_FAULT.set(Some(rollback));
                }
                Ok(())
            })));
            let stopped = f.export(ample).unwrap_err();
            super::super::PROBE.take();
            assert_eq!(OWNED_DIR_FAULT.take(), None);
            assert_eq!(OWNED_DIR_ROLLBACK_FAULT.take(), None);
            assert_eq!(stopped.why, ExportRefusal::Failed);
            let detail = stopped.detail.unwrap().to_string();
            for part in [
                "injected directory failure at ParentSync",
                &format!("injected directory failure at {rollback:?}"),
                &format!("cleanup of \"{child}\""),
            ] {
                assert!(detail.contains(part), "{part}: {detail}");
            }
            if rollback == OwnedDirStep::RemovalSync {
                assert!(stopped.backup_removed, "{detail}");
                assert_eq!(stopped.backup_name, None);
                assert_eq!(entries(&f.backups), [""; 0]);
            } else {
                assert!(!stopped.backup_removed, "{detail}");
                let name = stopped.backup_name.expect("the attempt's name");
                assert!(name.ends_with("-export"), "{name}");
                assert_eq!(entries(&f.backups), [name]);
            }
            assert_eq!(entries(&f.destination), [""; 0]);
        }
    }
}

#[test]
fn an_unconfirmed_publication_keeps_the_complete_backup() {
    use crate::data_dir::backup::restore::manifest::archive::pack::LINKED_SYNC_FAULT;

    // Each sync after the link: the linked file's, then the directory's.
    for file in [true, false] {
        let f = Fixture::new();
        f.seed();
        let mut snapshot = None;
        let exported = f
            .export(|dir| {
                snapshot.get_or_insert_with(|| {
                    LINKED_SYNC_FAULT.set(file.then_some(nix::libc::EIO));
                    PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));
                    tree(&f.new_backup(&[]))
                });
                ample(dir)
            })
            .unwrap();
        assert!(LINKED_SYNC_FAULT.take().is_none(), "{file}");
        // A failed file sync leaves the directory's fault untaken.
        assert_eq!(PUBLICATION_FAULT.replace(None).is_some(), file);
        let Settlement::Unconfirmed {
            directory,
            publication,
        } = exported.settlement
        else {
            panic!("lost the uncertainty: {:?}", exported.settlement)
        };
        let expected = if file {
            io::Error::from_raw_os_error(nix::libc::EIO).to_string()
        } else {
            "injected publication failure".to_owned()
        };
        assert_eq!(publication.to_string(), expected);
        assert_eq!(entries(&f.backups), std::slice::from_ref(&directory));
        let snapshot = snapshot.unwrap();
        assert_eq!(tree(&f.backups.join(directory)), snapshot);
        assert_eq!(unpacked(&f.output()), snapshot);
    }
}

#[test]
fn a_durable_archive_reports_a_backup_it_could_not_remove() {
    let f = Fixture::new();
    f.seed();
    let mut snapshot = None;
    let mut calls = 0;
    let exported = f
        .export(|dir| {
            calls += 1;
            if calls == 1 {
                snapshot = Some(tree(&f.new_backup(&[])));
            } else {
                // After the archive is written: the writer has read all it needs.
                fs::write(f.new_backup(&[]).join("foreign"), b"not ours")?;
            }
            ample(dir)
        })
        .unwrap();
    let Settlement::BackupLeft { directory, cleanup } = exported.settlement else {
        panic!("lost the leftover: {:?}", exported.settlement)
    };
    assert!(
        cleanup.to_string().contains("remove owned entries"),
        "{cleanup}"
    );
    assert_eq!(entries(&f.backups), std::slice::from_ref(&directory));
    assert_eq!(
        tree(&f.backups.join(directory)),
        Tree::from([("foreign".into(), Some(b"not ours".to_vec()))])
    );
    assert_eq!(unpacked(&f.output()), snapshot.unwrap());
}

#[test]
fn a_restrictive_destination_refuses_and_keeps_no_backup() {
    assert_ne!(
        nix::unistd::geteuid().as_raw(),
        0,
        "requires a non-root test user"
    );
    let f = Fixture::new();
    f.seed();
    fs::set_permissions(&f.destination, fs::Permissions::from_mode(0o500)).unwrap();
    let result = f.export(ample);
    fs::set_permissions(&f.destination, fs::Permissions::from_mode(0o700)).unwrap();
    let error = result.unwrap_err().detail;
    assert!(
        matches!(error.as_deref(), Some(SqliteError::Confined(ConfinedError::Io(e)))
            if e.kind() == io::ErrorKind::PermissionDenied),
        "{error:?}"
    );
    assert_eq!(entries(&f.destination), [""; 0]);
    assert_eq!(entries(&f.backups), [""; 0]);
}

/// The paper's vectors (version 2, section 5), for a floor of 5 GiB and
/// 4,096-byte units. Each sum is what must be free before the first page.
#[test]
fn the_peak_is_the_backup_and_the_archive_together() {
    for (database, blobs, blob_bytes, needed) in [
        (7 << 30, 0, 0, 20_652_815_635),
        (6 << 30, 0, 0, 18_471_777_555),
        (2 << 30, 20_000, 3 << 30, 16_659_629_435),
        (4096, 0, 0, 5_385_557_395),
    ] {
        assert_eq!(
            peak(database, blobs, blob_bytes, 4096),
            Some(needed - FIVE_GIB),
            "{database} {blobs}"
        );
    }
    assert_eq!(peak(u64::MAX, 0, 0, 4096), None);
    assert_eq!(peak(0, 0, u64::MAX, 4096), None);
}

#[test]
fn each_filesystem_must_hold_both_copies_before_a_page_is_copied() {
    for short in EVERY {
        let f = Fixture::new();
        f.seed();
        let mut asked = Vec::new();
        let stopped = f
            .export_as(
                NAME,
                true,
                |_| Ok(()),
                |subject, dir| {
                    asked.push(subject);
                    if subject != short {
                        return ample(dir);
                    }
                    // Nothing of the database is copied while room is being asked.
                    let database = f.new_backup(&[]).join("orch.db");
                    assert_eq!(fs::metadata(database).unwrap().len(), 0, "{short}");
                    Ok(DiskSpace {
                        available: FIVE_GIB + 1,
                        total: FIVE_GIB,
                    })
                },
            )
            .unwrap_err();
        let ExportRefusal::Space {
            subject,
            needed,
            free,
        } = stopped.why
        else {
            panic!("{:?}", stopped.why)
        };
        assert_eq!((subject, free), (short, FIVE_GIB + 1));
        // More than the floor: room for the two copies is charged on top of it.
        assert!(needed > FIVE_GIB + (16 << 20), "{needed}");
        assert!(stopped.backup_removed);
        assert_eq!(asked.iter().filter(|&&s| s == short).count(), 1);
        assert_eq!(entries(&f.backups), [""; 0], "{short}");
        assert_eq!(entries(&f.destination), [""; 0], "{short}");
    }
}

#[test]
fn every_filesystem_is_measured_again_before_the_archive_and_before_its_link() {
    for round in [2, 3] {
        for short in EVERY {
            let f = Fixture::new();
            f.seed();
            let mut rounds = 0;
            let stopped = f
                .export_as(
                    NAME,
                    true,
                    |_| Ok(()),
                    |subject, dir| {
                        if subject != short {
                            return ample(dir);
                        }
                        rounds += 1;
                        if rounds != round {
                            return ample(dir);
                        }
                        Ok(DiskSpace {
                            available: FIVE_GIB - 1,
                            total: FIVE_GIB,
                        })
                    },
                )
                .unwrap_err();
            assert!(
                matches!(stopped.why, ExportRefusal::Space { subject, free, .. }
                    if subject == short && free == FIVE_GIB - 1),
                "{round} {short}: {:?}",
                stopped.why
            );
            assert_eq!(entries(&f.backups), [""; 0], "{round} {short}");
            assert_eq!(entries(&f.destination), [""; 0], "{round} {short}");
        }
    }
}

#[test]
fn a_project_with_too_many_blobs_is_refused_before_any_copy() {
    let f = Fixture::new();
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer
        .execute_batch(
            "INSERT INTO blobs
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1048576)
             SELECT 'p',printf('%064x',i),0,'disk',0,NULL FROM n",
        )
        .unwrap();
    let stopped = f
        .export_as(NAME, true, |_| Ok(()), |_, dir| ample(dir))
        .unwrap_err();
    assert_eq!(
        stopped.to_string(),
        "export refused: the backup has 1048577 files and an export holds at most 1048576; use \
         `orch db backup`"
    );
    assert!(matches!(
        stopped.why,
        ExportRefusal::TooLarge(over) if over.actual == 1_048_577 && over.limit == 1_048_576
    ));
    assert_eq!(entries(&f.backups), [""; 0]);
}

#[test]
fn a_destination_that_proves_no_durability_keeps_the_archive_and_the_backup() {
    let f = Fixture::new();
    f.seed();
    let mut snapshot = None;
    let exported = f
        .export_as(
            NAME,
            false,
            |_| Ok(()),
            after_the_copy(|dir| {
                snapshot.get_or_insert_with(|| tree(&f.new_backup(&[])));
                ample(dir)
            }),
        )
        .unwrap();
    let Settlement::Unproven { directory } = exported.settlement else {
        panic!("removed the only proven copy: {:?}", exported.settlement)
    };
    assert_eq!(entries(&f.backups), std::slice::from_ref(&directory));
    let snapshot = snapshot.unwrap();
    assert_eq!(tree(&f.backups.join(directory)), snapshot);
    assert_eq!(unpacked(&f.output()), snapshot);
}

#[test]
fn the_backup_is_named_by_the_stored_id_and_ends_in_export() {
    let f = Fixture::new();
    f.seed();
    let exported = f
        .export_as(NAME, false, |_| Ok(()), |_, dir| ample(dir))
        .unwrap();
    let Settlement::Unproven { directory } = exported.settlement else {
        panic!("{:?}", exported.settlement)
    };
    let (time, rest) = directory.split_once("-g").unwrap();
    assert_eq!(time.len(), 26, "{directory}");
    assert_eq!(rest, format!("{GENERATION}-export"));
    assert!(directory.len() <= 96);
}

/// The suffix is added whatever the id ends with, so it alone tells no route.
#[test]
fn an_id_that_ends_in_export_still_gets_the_exports_suffix() {
    const ID: &str = "Ab_cD-eF012345-export";
    let f = Fixture::new();
    f.seed();
    let destination =
        Destination::admitted(ConfinedDir::open(&f.destination).unwrap(), NAME, false);
    let keeper = f.keeper();
    let exported = export_with(
        &Export {
            data: &f.data,
            project: "p",
            state: &f.state,
            exclusion: &f.exclusion,
            generation: ID,
            workspaces: &f.workspaces,
            destination: &destination,
            keeper: &keeper,
            proceed: &|_| Ok(()),
            settling: &|_| {},
        },
        |_| Ok(()),
        |_, dir| ample(dir),
    )
    .unwrap();
    let Settlement::Unproven { directory } = exported.settlement else {
        panic!("{:?}", exported.settlement)
    };
    let (time, rest) = directory.split_once("-g").unwrap();
    assert_eq!(time.len(), 26, "{directory}");
    assert_eq!(rest, format!("{ID}-export"));
}

#[test]
fn a_generation_that_is_not_a_stored_id_starts_no_work() {
    let f = Fixture::new();
    f.seed();
    for generation in ["", "7", &"a".repeat(20), &"a".repeat(22), &"/".repeat(21)] {
        let destination =
            Destination::admitted(ConfinedDir::open(&f.destination).unwrap(), NAME, true);
        let keeper = f.keeper();
        let stopped = export_with(
            &Export {
                data: &f.data,
                project: "p",
                state: &f.state,
                exclusion: &f.exclusion,
                generation,
                workspaces: &f.workspaces,
                destination: &destination,
                keeper: &keeper,
                proceed: &|_| panic!("went to a step with a bad id"),
                settling: &|_| panic!("settled with a bad id"),
            },
            |_| panic!("noticed with a bad id"),
            |_, _| panic!("measured with a bad id"),
        )
        .unwrap_err();
        assert_eq!(stopped.why, ExportRefusal::Generation, "{generation}");
        assert!(stopped.backup_removed);
    }
    assert_eq!(entries(&f.backups), [""; 0]);
}

/// Damage made through the copy's own connection, so that SQLite reads it.
const BREAK: &str = "PRAGMA writable_schema=ON;
    UPDATE sqlite_schema SET rootpage=(SELECT rootpage FROM sqlite_schema WHERE name='counters')
    WHERE name='context_entries';
    PRAGMA writable_schema=RESET;";

/// Damage that the snapshot already holds refuses at its own check, before the
/// backup API. An error of that API over a healthy snapshot latches nothing.
#[test]
fn ambiguous_backup_api_errors_latch_only_when_the_live_snapshot_confirms_damage() {
    for phase in [BackupApiPhase::Init, BackupApiPhase::Step] {
        for live_damaged in [false, true] {
            let f = Fixture::new();
            f.seed();
            if live_damaged {
                let writer =
                    open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
                writer.execute_batch(BREAK).unwrap();
            }
            BACKUP_API_FAULT.set(Some(phase));
            let stopped = f.export(ample).unwrap_err();
            assert_eq!(
                BACKUP_API_FAULT.take().is_some(),
                live_damaged,
                "only a healthy snapshot reaches the backup API"
            );
            if !live_damaged {
                assert!(matches!(
                    stopped.detail.as_deref(),
                    Some(SqliteError::Sql(_))
                ));
            }
            assert!(stopped.backup_removed);
            assert_eq!(
                f.state.failure().map(|failure| failure.source),
                live_damaged.then_some(FailureSource::Tool)
            );
            assert!(entries(&f.backups).is_empty());
            assert!(!f.output().exists());
        }
    }
}

#[test]
fn the_held_backups_directory_owns_attempt_creation_and_cleanup() {
    let f = Fixture::new();
    f.seed();
    let held = ConfinedDir::open(&f.backups).unwrap();
    let moved = f.backups.with_file_name("moved");
    fs::rename(&f.backups, &moved).unwrap();
    fs::create_dir(&f.backups).unwrap();
    super::super::PROBE.set(Some(Box::new(move |phase| {
        if phase == super::super::Phase::Created {
            assert_eq!(
                entries(&moved).len(),
                1,
                "attempt belongs to the held directory"
            );
        }
        Ok(())
    })));
    let result: super::super::Result<()> = copy_then(
        &f.data,
        &f.exclusion,
        "controlled-export",
        Timestamp::now(),
        |_| {},
        Watch {
            project: "p",
            admit: &mut |_| panic!("refuse the changed SQLite pathname before copying"),
            keeper: None,
            proceed: &|_| Ok(()),
            backups: Some(&held),
            standalone_space: None,
        },
        |_, _| panic!("must refuse a changed backup hierarchy"),
    );
    super::super::PROBE.take();
    assert!(result.is_err());
    assert!(entries(&f.backups).is_empty());
    assert!(entries(&f.backups.with_file_name("moved")).is_empty());
}

#[test]
fn damage_that_only_the_copy_holds_leaves_the_writer_usable() {
    let f = Fixture::new();
    f.seed();
    super::super::COPIED.set(Some(Box::new(|copy| copy.execute_batch(BREAK).unwrap())));
    let stopped = f.export(ample).unwrap_err();
    assert!(
        super::super::COPIED.take().is_none(),
        "the copy was checked"
    );
    assert_eq!(stopped.why, ExportRefusal::Failed);
    assert_eq!(f.state.failure(), None);
    assert_eq!(entries(&f.backups), [""; 0]);
    assert_eq!(entries(&f.destination), [""; 0]);
}

#[test]
fn damage_that_the_live_source_shows_latches_it_as_a_tool() {
    let f = Fixture::new();
    f.seed();
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer.execute_batch(BREAK).unwrap();
    drop(writer);
    let stopped = f.export(ample).unwrap_err();
    assert!(stopped.backup_removed);
    let failure = f.state.failure().expect("latched");
    assert_eq!(failure.source, FailureSource::Tool);
    assert_eq!(entries(&f.backups), [""; 0]);
    assert_eq!(entries(&f.destination), [""; 0]);
}

#[test]
fn a_refused_destination_or_write_is_not_damage() {
    let f = Fixture::new();
    f.seed();
    fs::write(f.output(), b"original").unwrap();
    f.export(ample).unwrap_err();
    assert_eq!(f.state.failure(), None);
}
