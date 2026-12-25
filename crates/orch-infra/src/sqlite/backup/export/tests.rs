use super::super::{MANIFEST, copy};
use super::*;
use crate::{
    blob::DiskBlobStore,
    data_dir::{
        Holder, LockKind,
        confined::{PUBLICATION_FAULT, PublicationPhase},
    },
    sqlite::{ConnectionRole, SqliteError, Synchronous, migrations::migrate, open_connection},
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
};

const NAME: &str = "export.tar";
const FIVE_GIB: u64 = 5 << 30;
/// R80's line, stated here apart from the constant under test.
const LINE: &str = "note: the export holds private project data, including historical machine details \
(paths, process ids, boot ids); anyone who can read the file can read them";

/// Member names to bytes. A directory's name ends in `/` and has none.
type Tree = BTreeMap<String, Option<Vec<u8>>>;

struct Fixture {
    data: DataDir,
    _temp: tempfile::TempDir,
    backups: Box<Path>,
    destination: Box<Path>,
    parent: ConfinedDir,
    exclusion: DeletionExclusion,
}

impl Fixture {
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
        drop(writer);
        let destination = temp.path().join("destination").into_boxed_path();
        fs::create_dir(&destination).unwrap();
        Self {
            backups: data
                .database_path()
                .with_file_name("backups")
                .into_boxed_path(),
            parent: ConfinedDir::open(&destination).unwrap(),
            destination,
            data,
            _temp: temp,
            exclusion: DeletionExclusion::default(),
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

    fn export(&self, space: impl FnMut(&ConfinedDir) -> io::Result<DiskSpace>) -> Result<Exported> {
        export_with(
            &self.data,
            &self.exclusion,
            7,
            &self.parent,
            OsStr::new(NAME),
            |_| Ok(()),
            space,
        )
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
    let exported = export_with(
        &f.data,
        &f.exclusion,
        7,
        &f.parent,
        OsStr::new(NAME),
        |line| {
            assert_eq!(entries(&f.backups), [""; 0]);
            assert_eq!(entries(&f.destination), [""; 0]);
            assert_eq!(format!("{:?}", f.exclusion), released);
            given.push(line.to_owned());
            Ok(())
        },
        ample,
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
    let error = export_with(
        &f.data,
        &f.exclusion,
        7,
        &f.parent,
        OsStr::new(NAME),
        |_| Err(io::ErrorKind::BrokenPipe.into()),
        |_| panic!("measured after a lost notice"),
    )
    .unwrap_err();
    assert!(matches!(error, SqliteError::Io(e) if e.kind() == io::ErrorKind::BrokenPipe));
    assert_eq!(entries(&f.backups), [""; 0]);
    assert_eq!(entries(&f.destination), [""; 0]);
}

#[test]
fn a_durable_export_removes_only_its_own_temporary_backup() {
    let f = Fixture::new();
    let hash = f.seed();
    let prior = copy(&f.data, &f.exclusion, 6).unwrap();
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
type Rows = BTreeMap<String, Vec<Vec<(u8, Vec<u8>)>>>;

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
                .map(|column| match row.get_ref(column).unwrap() {
                    ValueRef::Null => (0, Vec::new()),
                    ValueRef::Integer(value) => (1, value.to_le_bytes().to_vec()),
                    ValueRef::Real(value) => (2, value.to_bits().to_le_bytes().to_vec()),
                    ValueRef::Text(value) => (3, value.to_vec()),
                    ValueRef::Blob(value) => (4, value.to_vec()),
                })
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
    let (left, right) = (rows(left), rows(right));
    for (table, rows) in &left {
        if right.get(table) != Some(rows) {
            return Err(format!("rows of {table}"));
        }
    }
    if left.len() != right.len() {
        return Err("tables".into());
    }
    Ok(())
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
    writer
        .execute_batch(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1);
             INSERT INTO projects VALUES ('other','other','second','active',0,1);",
        )
        .unwrap();
    let object = |project: &str, bytes: &[u8]| {
        let hash = f.blob(bytes);
        register(&writer, project, &hash, bytes.len());
        hash
    };
    let shared = object("p", b"shared by two projects");
    register(&writer, "other", &shared, b"shared by two projects".len());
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
            "INSERT INTO retry_queue VALUES ('p','task',1,0,'synthetic')",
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

    for (id, title, position) in [("task", "synthetic", 0), ("emptied", "emptied", 1)] {
        writer
            .execute(
                "INSERT INTO tasks (project_id,id,title,description,status,priority,attempts,
                   max_attempts,position,created_by_kind,created_at,updated_at,revision)
                 VALUES ('p',?1,?2,'','todo',1,0,3,?3,'owner',0,0,1)",
                params![id, title, position],
            )
            .unwrap();
    }
    // Keys out of order and uneven spaces: only the stored bytes can match.
    let detail = r#"{ "title" : "synthetic",   "id":"task" }"#;
    writer
        .execute(
            "INSERT INTO task_details VALUES ('p','task',1,?1,?2,?3)",
            params![
                detail,
                detail.len() as i64,
                format!("{:x}", Sha256::digest(detail))
            ],
        )
        .unwrap();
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
            "shared blob",
            "SELECT count(*)=1 FROM (SELECT 1 FROM blobs GROUP BY sha256 HAVING count(*)=2)",
        ),
        (
            "zero-byte blob",
            "SELECT count(*)=1 FROM blobs WHERE size=0",
        ),
        ("event object", "SELECT count(*)=1 FROM run_events"),
        ("retry chunks", "SELECT count(*)=3 FROM retry_blob_refs"),
        ("task detail", "SELECT count(*)=1 FROM task_details"),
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

    for (total, floor) in [
        (1, FIVE_GIB),
        (20 * FIVE_GIB, FIVE_GIB),
        (20 * FIVE_GIB + 1, FIVE_GIB + 1),
        (40 * FIVE_GIB, 2 * FIVE_GIB),
    ] {
        // What is free before the archive is written, and after.
        for (before, after, refused) in [
            (bytes + floor - 1, floor, Some((bytes, bytes + floor - 1))),
            (bytes + floor, floor - 1, Some((0, floor - 1))),
            (bytes + floor, floor, None),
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
                    assert_eq!(
                        result.unwrap_err().to_string(),
                        format!(
                            "export refused: the destination needs {needed} bytes and {floor} \
                             bytes kept free, and has {available} available"
                        )
                    );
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
    let error = f
        .export(|_| Err(io::Error::from_raw_os_error(nix::libc::EIO)))
        .unwrap_err();
    assert!(matches!(error, SqliteError::Io(e) if e.raw_os_error() == Some(nix::libc::EIO)));
    assert_eq!(entries(&f.destination), [""; 0]);
    assert_eq!(entries(&f.backups), [""; 0]);

    let largest = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    assert!(reserve(largest, 1).is_ok());
    assert!(reserve(largest, u64::MAX).is_err());
}

#[test]
fn the_destinations_own_filesystem_is_measured() {
    let f = Fixture::new();
    let space = destination_space(&f.parent).unwrap();
    let named = nix::sys::statvfs::statvfs(f.destination.as_ref()).unwrap();
    assert_eq!(space.total, named.blocks() * named.fragment_size());
    assert!(space.total > 0 && space.available <= space.total);
}

#[test]
fn a_failure_before_publication_removes_the_backup_and_publishes_nothing() {
    for case in ["taken", "write", "name", "source"] {
        let f = Fixture::new();
        let hash = f.seed();
        let prior = copy(&f.data, &f.exclusion, 6).unwrap();
        let before = tree(&f.backups);
        if case == "taken" {
            fs::write(f.output(), b"original").unwrap();
        }
        if case == "source" {
            fs::remove_file(f.data.database_path().with_file_name(member(&hash))).unwrap();
        }
        let destination = tree(&f.destination);
        let name = if case == "name" { "a/b" } else { NAME };
        let error = export_with(
            &f.data,
            &f.exclusion,
            7,
            &f.parent,
            OsStr::new(name),
            |_| Ok(()),
            |dir| {
                assert_ne!(case, "source", "measured without a backup");
                if case == "write" {
                    // Armed after the backup, so the archive's own write takes it.
                    PUBLICATION_FAULT.set(Some((PublicationPhase::Write, false)));
                }
                ample(dir)
            },
        )
        .unwrap_err();
        assert!(PUBLICATION_FAULT.replace(None).is_none(), "{case}");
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
        .unwrap_err()
        .to_string();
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
fn an_unconfirmed_publication_keeps_the_complete_backup() {
    let f = Fixture::new();
    f.seed();
    let mut snapshot = None;
    let exported = f
        .export(|dir| {
            snapshot.get_or_insert_with(|| {
                PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));
                tree(&f.new_backup(&[]))
            });
            ample(dir)
        })
        .unwrap();
    assert!(PUBLICATION_FAULT.replace(None).is_none());
    let Settlement::Unconfirmed {
        directory,
        publication,
    } = exported.settlement
    else {
        panic!("lost the uncertainty: {:?}", exported.settlement)
    };
    assert_eq!(publication.to_string(), "injected publication failure");
    assert_eq!(entries(&f.backups), std::slice::from_ref(&directory));
    let snapshot = snapshot.unwrap();
    assert_eq!(tree(&f.backups.join(directory)), snapshot);
    assert_eq!(unpacked(&f.output()), snapshot);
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
    let error = result.unwrap_err();
    assert!(
        matches!(&error, SqliteError::Confined(ConfinedError::Io(e))
            if e.kind() == io::ErrorKind::PermissionDenied),
        "{error:?}"
    );
    assert_eq!(entries(&f.destination), [""; 0]);
    assert_eq!(entries(&f.backups), [""; 0]);
}
