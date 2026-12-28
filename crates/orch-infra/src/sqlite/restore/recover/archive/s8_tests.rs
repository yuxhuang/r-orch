//! F27 S8 archive cases that need no installed command.
//!
//! The archive is written here, not by the product's packer. It goes through the
//! shipped reader and extractor, the consent record, staging, the first marker
//! and the member moves. The installed rows and blobs are held to expectations
//! written by hand: `orch-cli/tests/db_export_import/fixtures`.
//!
//! Discovery publication, abandonment and retirement after that first marker
//! are the combined cases and are not here. Invented data only: every case makes
//! its own source, destination and project directory in temporary folders.
use super::{
    binding::Selection,
    record,
    resume::{resume, resume_held},
    transfer::finish_members,
    writer,
};
use crate::{
    blob::BlobHash,
    data_dir::{
        DataDir, Holder, LockKind,
        backup::restore::{
            Kind,
            manifest::archive::{admit, unpack::extract},
        },
        confined::ConfinedDir,
    },
    sqlite::{
        ConnectionRole, Synchronous,
        migrations::{DiskSpace, SCHEMA_VERSION, SHIPPED_STEPS, apply_migrations},
        open_connection,
        restore::{
            Generations, Preconditions, Staged,
            marker::{self, Confirmation},
            stage,
            swap::{Record, archive::publish_forward},
        },
    },
};
use rusqlite::{Connection, OpenFlags, types::ValueRef};
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
    time::{SystemTime, UNIX_EPOCH},
};

macro_rules! fixture {
    ($path:literal) => {
        include_str!(concat!(
            "../../../../../../orch-cli/tests/db_export_import/fixtures/",
            $path
        ))
    };
}

macro_rules! fixture_blob {
    ($first:literal, $second:literal, $hash:literal) => {
        (
            $hash,
            include_bytes!(concat!(
                "../../../../../../orch-cli/tests/db_export_import/fixtures/blobs/sha256/",
                $first,
                "/",
                $second,
                "/",
                $hash
            ))
            .as_slice(),
        )
    };
}

const BLOBS: [(&str, &[u8]); 5] = [
    fixture_blob!(
        "fc",
        "ee",
        "fcee101ad59f25d73a324ef7ec41bb79f6f44cbc0ad1f938bead25f00aca0b97"
    ),
    fixture_blob!(
        "5d",
        "ce",
        "5dce4d8d59c38a0ee3cbb2ccc297cece67221f95360b7d8e4ed50ae5f6a6aedf"
    ),
    fixture_blob!(
        "e3",
        "b0",
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    ),
    fixture_blob!(
        "0e",
        "8d",
        "0e8d1512ac6863e655c7fad609d8324a931d0ddda1c5f9aff24e251e1c18b5e5"
    ),
    fixture_blob!(
        "1f",
        "01",
        "1f01bbc6d3550e6f1edd5a241299a5cea7eabaa790986900348852e4c791f532"
    ),
];

const PROJECT: &str = "prj_s8fixture";
const SEED_LINEAGE: &str = "0123456789abcdef0123456789abcdef";
/// The stamp time that staging is given.
const NOW: i64 = 1_767_225_600_000;
const ARCHIVE: &str = "export.tar";

fn source_expected() -> Value {
    serde_json::from_str(fixture!("expected/source.json")).expect("the hand-written source rows")
}

fn installed_expected() -> Value {
    serde_json::from_str(fixture!("expected/installed.json")).expect("the allowed changes")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dispatch {
    Absent,
    On,
    Off,
}

impl Dispatch {
    fn key(self) -> &'static str {
        match self {
            Self::Absent => "absent",
            Self::On => "on",
            Self::Off => "off",
        }
    }
}

/// Which source the fixtures are asked to make.
#[derive(Clone, Copy)]
struct Shape {
    schema: usize,
    /// The source records a restore generation.
    generation: bool,
    /// The source records a project directory.
    directory: bool,
    dispatch: Dispatch,
}

const PLAIN: Shape = Shape {
    schema: SCHEMA_VERSION,
    generation: false,
    directory: false,
    dispatch: Dispatch::Absent,
};

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: "2026-01-02T00:00:00Z".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    }
}

fn acquire(path: &Path) -> DataDir {
    DataDir::acquire(path, &holder()).expect("acquire an invented data directory")
}

fn private_directory(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("create a synthetic directory");
}

/// A database of `shape`, seeded from the fixtures and then `extra`, as one file.
fn source_database(shape: Shape, extra: &str) -> Vec<u8> {
    let temp = tempfile::tempdir().expect("create a source");
    let data = acquire(&temp.path().join("source"));
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the source");
    let plenty = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    apply_migrations(&data, &mut conn, &SHIPPED_STEPS[..shape.schema], plenty)
        .expect("migrate the source");
    let mut sql = vec![fixture!("seed/base.sql")];
    if shape.schema == SCHEMA_VERSION {
        sql.push(fixture!("seed/schema13.sql"));
    }
    if shape.directory {
        sql.push(fixture!("seed/directory-present.sql"));
    }
    if shape.generation {
        sql.push(fixture!("seed/generation-present.sql"));
    }
    match shape.dispatch {
        Dispatch::Absent => {}
        Dispatch::On => sql.push(fixture!("seed/dispatch-on.sql")),
        Dispatch::Off => sql.push(fixture!("seed/dispatch-off.sql")),
    }
    sql.push(extra);
    for batch in sql {
        conn.execute_batch(batch).expect("seed the source");
    }
    let journal: String = conn
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .expect("leave one file");
    assert_eq!(journal, "delete");
    drop(conn);
    fs::read(data.database_path()).expect("read the source database")
}

#[derive(Clone)]
struct Member {
    name: String,
    directory: bool,
    bytes: Vec<u8>,
}

fn blob_name(hash: &str) -> String {
    format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4])
}

/// A whole packed backup of `database` and the fixture blobs, the manifest first.
fn members(database: Vec<u8>, schema: usize) -> Vec<Member> {
    let file = |name: String, bytes: Vec<u8>| Member {
        name,
        directory: false,
        bytes,
    };
    let mut files = vec![file("orch.db".into(), database)];
    let mut directories = vec![
        "blobs/".to_owned(),
        "blobs/sha256/".to_owned(),
        "repos/".to_owned(),
    ];
    for (hash, bytes) in BLOBS {
        let name = blob_name(hash);
        directories.push(name[..16].to_owned());
        directories.push(name[..19].to_owned());
        files.push(file(name, bytes.to_vec()));
    }
    directories.sort();
    directories.dedup();
    let rows: Vec<_> = files
        .iter()
        .map(|member| {
            json!({
                "name": member.name,
                "size": member.bytes.len(),
                "sha256": BlobHash::of(&member.bytes).to_string(),
            })
        })
        .collect();
    let manifest =
        serde_json::to_vec(&json!({"kind": "full", "schema_version": schema, "files": rows}))
            .expect("encode the manifest");
    let mut all = vec![file("manifest.json".into(), manifest)];
    all.extend(directories.into_iter().map(|name| Member {
        name,
        directory: true,
        bytes: Vec::new(),
    }));
    all.extend(files);
    all
}

/// Plain `ustar`, written from the format's own field offsets.
fn packed(members: &[Member]) -> Vec<u8> {
    let mut archive = Vec::new();
    for member in members {
        let mut header = [0u8; 512];
        header[..member.name.len()].copy_from_slice(member.name.as_bytes());
        let mode: &[u8; 8] = if member.directory {
            b"0000700\0"
        } else {
            b"0000600\0"
        };
        header[100..108].copy_from_slice(mode);
        header[124..136].copy_from_slice(format!("{:011o}\0", member.bytes.len()).as_bytes());
        header[156] = if member.directory { b'5' } else { b'0' };
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: u32 = header.iter().map(|byte| u32::from(*byte)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        archive.extend_from_slice(&header);
        archive.extend_from_slice(&member.bytes);
        archive.resize(archive.len().next_multiple_of(512), 0);
    }
    archive.resize(archive.len() + 1024, 0);
    archive
}

/// An invented destination with no database, its data home and project.
struct Destination {
    _temp: tempfile::TempDir,
    base: PathBuf,
    root: PathBuf,
    home: PathBuf,
    project: PathBuf,
}

impl Destination {
    fn new() -> (Self, DataDir) {
        let temp = tempfile::tempdir().expect("create a destination");
        let base = temp.path().canonicalize().expect("resolve the destination");
        let (root, home, project) = (base.join("data"), base.join("home"), base.join("project"));
        let data = acquire(&root);
        for path in [
            &home,
            &project,
            &project.join(".orchestry"),
            &project.join(".orchestry/workspaces"),
        ] {
            private_directory(path);
        }
        let destination = Self {
            _temp: temp,
            base,
            root,
            home,
            project,
        };
        (destination, data)
    }

    /// Admit and extract `archive` into the recovery scratch. The answer is the
    /// manifest's and the archive's digest.
    fn extract(
        &self,
        data: &DataDir,
        archive: &[u8],
    ) -> Result<
        (
            crate::data_dir::backup::restore::manifest::FullManifest,
            String,
            String,
        ),
        String,
    > {
        let source = self.base.join("source");
        private_directory(&source);
        fs::write(source.join(ARCHIVE), archive).expect("write the archive");
        let source = ConfinedDir::open(&source).expect("open the archive's folder");
        let scratch = writer::create_scratch(data).map_err(|error| error.to_string())?;
        // The target of the escaping member name, were it followed.
        fs::write(self.root.join("archive-recovery/outside-canary"), b"keep")
            .expect("place a canary");
        let plenty = DiskSpace {
            available: u64::MAX,
            total: 0,
        };
        let admitted = admit(&source, ARCHIVE.as_ref(), plenty).map_err(|e| e.to_string())?;
        let unpacked = extract(
            admitted,
            &source,
            ARCHIVE.as_ref(),
            &scratch,
            record::INPUT,
            &AtomicBool::new(false),
        )
        .map_err(|error| error.to_string())?;
        Ok((
            unpacked.manifest,
            unpacked.manifest_digest.to_string(),
            unpacked.archive_digest.to_string(),
        ))
    }

    /// Everything from the archive to the first marker, under the one lock.
    fn publish_marker(&self, data: &DataDir, archive: &[u8]) -> Result<Staged, String> {
        let (manifest, manifest_digest, archive_digest) = self.extract(data, archive)?;
        let confirmed = writer::confirm(
            &Selection {
                data,
                data_home: &self.home,
                project_dir: &self.project,
            },
            &writer::Import {
                project_id: PROJECT,
                archive_sha256: &archive_digest,
                task_ids: &[],
            },
            |_| Ok(()),
        )
        .map_err(|error| error.to_string())?;
        let input = ConfinedDir::open(&self.root.join("archive-recovery/input"))
            .expect("open the retained input");
        let files = manifest.entries();
        let pre = Preconditions {
            backup: &input,
            kind: Kind::Full,
            schema_version: manifest.schema_version,
            files: &files,
            task_ids_and_workspaces_checked: true,
            no_recorded_process_alive: true,
            confirmed: true,
            space_checked: true,
            generations: Generations {
                replaced_file: 0,
                replaced_database: 0,
                backup: 0,
            },
            project_directory: Some(&confirmed.project_dir.path),
        };
        let staged = stage(data, &pre, NOW).map_err(|error| error.to_string())?;
        publish_forward(
            data,
            &pre,
            &Record {
                backup: "synthetic-archive",
                manifest_sha256: &manifest_digest,
                destination_sha256: &"12".repeat(32),
                confirmation: Confirmation::Typed,
            },
            &staged,
            &confirmed,
            &mut |_| Ok(()),
        )
        .map_err(|error| error.to_string())?;
        Ok(staged)
    }

    /// The member moves of the first run, after its marker.
    fn move_members(&self, data: DataDir) -> DataDir {
        let resumed = resume_held(data, &self.home, &self.project)
            .expect("admit the first run")
            .expect("a standing marker");
        finish_members(resumed, &self.home, &self.project)
            .expect("move the members")
            .data
    }

    fn database(&self) -> PathBuf {
        self.root.join("orch.db")
    }

    /// Nothing that a later start or command could take for installed state.
    #[track_caller]
    fn assert_nothing_installed(&self, case: &str) {
        for path in [
            self.database(),
            self.root.join("generation"),
            self.root.join(marker::NAME),
            self.project.join(".orch-project"),
            self.home.join("projects").join(
                installed_expected()["discovery"]["record_file"]
                    .as_str()
                    .expect("the record's name")
                    .trim_start_matches("projects/"),
            ),
        ] {
            assert!(
                fs::symlink_metadata(&path).is_err(),
                "{case}: {} exists",
                path.display()
            );
        }
    }
}

type Tables = BTreeMap<String, Vec<Map<String, Value>>>;

struct Image {
    version: i64,
    objects: BTreeMap<(String, String), String>,
    tables: Tables,
    keys: BTreeMap<String, Vec<String>>,
}

fn read_only(database: &Path) -> Connection {
    Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open an invented database")
}

fn sorted(rows: &mut [Map<String, Value>]) {
    rows.sort_by_key(|row| Value::Object(row.clone()).to_string());
}

/// Every schema object and every row, by storage class.
fn image(database: &Path) -> Image {
    let conn = read_only(database);
    let version = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .expect("the schema version");
    let objects: BTreeMap<(String, String), String> = conn
        .prepare("SELECT type, name, coalesce(sql,'') FROM sqlite_schema")
        .expect("read the schema")
        .query_map([], |row| Ok(((row.get(0)?, row.get(1)?), row.get(2)?)))
        .expect("read the schema")
        .collect::<rusqlite::Result<_>>()
        .expect("read the schema");
    let mut tables = Tables::new();
    let mut keys = BTreeMap::new();
    for (kind, table) in objects.keys() {
        if kind != "table" {
            continue;
        }
        let mut columns: Vec<(i64, String)> = conn
            .prepare("SELECT pk, name FROM pragma_table_xinfo(?1) WHERE hidden=0")
            .expect("read the columns")
            .query_map([table], |row| Ok((row.get(0)?, row.get(1)?)))
            .expect("read the columns")
            .collect::<rusqlite::Result<_>>()
            .expect("read the columns");
        let names: Vec<String> = columns.iter().map(|(_, name)| name.clone()).collect();
        columns.retain(|(position, _)| *position > 0);
        columns.sort();
        let key: Vec<String> = columns.into_iter().map(|(_, name)| name).collect();
        keys.insert(
            table.clone(),
            if key.is_empty() { names.clone() } else { key },
        );
        let mut statement = conn
            .prepare(&format!("SELECT * FROM \"{table}\""))
            .expect("read a table");
        let mut found = statement.query([]).expect("read a table");
        let mut rows = Vec::new();
        while let Some(row) = found.next().expect("read a row") {
            let mut values = Map::new();
            for name in &names {
                let value = match row.get_ref(name.as_str()).expect("read a value") {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(number) => json!(number),
                    ValueRef::Text(text) => {
                        json!(std::str::from_utf8(text).expect("the fixtures hold UTF-8"))
                    }
                    ValueRef::Real(_) | ValueRef::Blob(_) => {
                        panic!("{table}.{name} holds a class the fixtures do not state")
                    }
                };
                values.insert(name.clone(), value);
            }
            rows.push(values);
        }
        sorted(&mut rows);
        tables.insert(table.clone(), rows);
    }
    Image {
        version,
        objects,
        tables,
        keys,
    }
}

/// What `found` holds differently from `expected`, in the fixtures' notation.
fn differences(expected: &Image, found: &Image) -> Vec<Value> {
    let mut differences = Vec::new();
    if expected.version != found.version {
        differences.push(json!(["version", expected.version, found.version]));
    }
    for name in expected.objects.keys().chain(
        found
            .objects
            .keys()
            .filter(|name| !expected.objects.contains_key(*name)),
    ) {
        if expected.objects.get(name) != found.objects.get(name) {
            differences.push(json!(["schema", name.0, name.1]));
        }
    }
    for (table, rows) in &expected.tables {
        let Some(others) = found.tables.get(table) else {
            continue;
        };
        let columns = &expected.keys[table];
        let key = |row: &Map<String, Value>| -> Vec<Value> {
            columns.iter().map(|column| row[column].clone()).collect()
        };
        for row in rows {
            let Some(other) = others.iter().find(|other| key(other) == key(row)) else {
                differences.push(json!(["missing", table, key(row)]));
                continue;
            };
            for (column, value) in row {
                if other.get(column) != Some(value) {
                    differences.push(json!([
                        "value",
                        table,
                        key(row),
                        column,
                        value,
                        other.get(column)
                    ]));
                }
            }
        }
        for other in others {
            if !rows.iter().any(|row| key(row) == key(other)) {
                differences.push(json!(["extra", table, key(other)]));
            }
        }
    }
    differences
}

fn object(value: &Value) -> Map<String, Value> {
    value.as_object().expect("a row").clone()
}

/// The hand-written rows of a source of `shape`.
fn seeded_rows(shape: Shape) -> Tables {
    let expected = source_expected();
    let mut tables = Tables::new();
    for name in expected["empty_tables"].as_array().expect("table names") {
        tables.insert(name.as_str().expect("a table name").to_owned(), Vec::new());
    }
    let mut add = |rows: &Value| {
        for (table, rows) in rows.as_object().expect("tables") {
            tables
                .entry(table.clone())
                .or_default()
                .extend(rows.as_array().expect("rows").iter().map(object));
        }
    };
    add(&expected["tables"]);
    let overlays = &expected["overlays"];
    if shape.schema == SCHEMA_VERSION {
        add(&overlays["schema13"]);
    }
    if shape.directory {
        add(&overlays["directory-present"]);
    }
    if shape.generation {
        add(&overlays["generation-present"]);
    }
    match shape.dispatch {
        Dispatch::Absent => {}
        Dispatch::On => add(&overlays["dispatch-on"]),
        Dispatch::Off => add(&overlays["dispatch-off"]),
    }
    tables
        .get_mut("schema_migrations")
        .expect("the migration rows")
        .retain(|row| row["version"].as_u64() <= Some(shape.schema as u64));
    for rows in tables.values_mut() {
        sorted(rows);
    }
    tables
}

/// Apply one change of `installed.json` to the expected rows.
fn apply(tables: &mut Tables, keys: &BTreeMap<String, Vec<String>>, change: &Value) {
    let table = change["table"].as_str().expect("a table");
    let rows = tables.get_mut(table).expect("a known table");
    if change["op"] == "insert" {
        rows.push(object(&change["row"]));
    } else {
        assert_eq!(change["op"], "update");
        let key = change["key"].as_array().expect("a key");
        let row = rows
            .iter_mut()
            .find(|row| {
                keys[table]
                    .iter()
                    .zip(key)
                    .all(|(column, value)| &row[column] == value)
            })
            .unwrap_or_else(|| panic!("no expected row for {change}"));
        for (column, was) in change["from"].as_object().expect("the old values") {
            assert_eq!(&row[column], was, "{change}");
        }
        for (column, value) in change["to"].as_object().expect("the new values") {
            row.insert(column.clone(), value.clone());
        }
    }
    sorted(rows);
}

/// What the placeholders of `installed.json` stand for in one installed copy.
struct Values {
    lineage: String,
    generation: String,
    destination: String,
}

fn filled(value: &Value, values: &Values) -> Value {
    match value {
        Value::String(text) => match text.as_str() {
            "$lineage" => json!(values.lineage),
            "$generation" => json!(values.generation),
            "$destination" => json!(values.destination),
            "$destination/" => json!(format!("{}/", values.destination)),
            "$stamp_ms" => json!(NOW),
            _ => value.clone(),
        },
        Value::Array(items) => items.iter().map(|item| filled(item, values)).collect(),
        Value::Object(fields) => fields
            .iter()
            .map(|(name, item)| (name.clone(), filled(item, values)))
            .collect(),
        _ => value.clone(),
    }
}

/// The source rows of `shape` with only the changes that E3 allows.
fn allowed_rows(shape: Shape, values: &Values, keys: &BTreeMap<String, Vec<String>>) -> Tables {
    let installed = installed_expected();
    let mut tables = seeded_rows(shape);
    let presence = |present| if present { "present" } else { "absent" };
    let dispatch = if shape.schema == SCHEMA_VERSION {
        &installed["dispatch_current_schema"]
    } else {
        &installed["older_schema"]["dispatch_after_migration_and_stamp"]
    };
    let changes = [
        &installed["always"],
        &installed["generation"][presence(shape.generation)],
        &installed["project_directory"][presence(shape.directory)],
        &dispatch[shape.dispatch.key()],
    ];
    for change in changes
        .into_iter()
        .flat_map(|list| list.as_array().expect("a list of changes"))
    {
        apply(&mut tables, keys, &filled(change, values));
    }
    tables
}

fn now_ms() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970");
    i64::try_from(elapsed.as_millis()).expect("a time that fits")
}

/// Read the installed rows and hold the two values that the restore draws to
/// their shape.
fn installed_image(destination: &Destination) -> (Image, Values) {
    let found = image(&destination.database());
    let lineage: String = read_only(&destination.database())
        .query_row(
            "SELECT value FROM daemon_config WHERE key='lineage'",
            [],
            |row| row.get(0),
        )
        .expect("the installed lineage");
    assert!(marker::is_hex(&lineage, 32), "{lineage:?}");
    assert_ne!(lineage, SEED_LINEAGE);
    let generation = fs::read_to_string(destination.root.join("generation"))
        .expect("the installed generation file");
    assert!(
        generation.len() == 21
            && generation
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
        "{generation:?}"
    );
    assert_ne!(generation, "synthetic-generation");
    let values = Values {
        lineage,
        generation,
        destination: destination
            .project
            .to_str()
            .expect("a UTF-8 path")
            .to_owned(),
    };
    (found, values)
}

/// Every file below `directory`, as its name, size and SHA-256.
fn files_below(root: &Path, directory: &str) -> Vec<(String, u64, String)> {
    let mut found = Vec::new();
    let mut pending = vec![directory.to_owned()];
    while let Some(prefix) = pending.pop() {
        for entry in fs::read_dir(root.join(&prefix)).expect("list a directory") {
            let entry = entry.expect("a directory entry");
            let name = format!(
                "{prefix}/{}",
                entry.file_name().into_string().expect("a UTF-8 name")
            );
            if entry.file_type().expect("a file type").is_dir() {
                pending.push(name);
            } else {
                let bytes = fs::read(entry.path()).expect("read a file");
                found.push((name, bytes.len() as u64, BlobHash::of(&bytes).to_string()));
            }
        }
    }
    found.sort();
    found
}

/// The blob set of `installed.json`: each file is named by its SHA-256.
fn expected_blobs() -> Vec<(String, u64, String)> {
    let mut expected: Vec<_> = installed_expected()["files"]["blobs"]
        .as_array()
        .expect("the blob set")
        .iter()
        .map(|blob| {
            let name = blob["name"].as_str().expect("a name").to_owned();
            let hash = name.rsplit('/').next().expect("a leaf").to_owned();
            (name, blob["size"].as_u64().expect("a size"), hash)
        })
        .collect();
    expected.sort();
    expected
}

/// Import a source of `shape` as far as its member moves and hold every row and
/// blob to the hand-written expectations.
#[track_caller]
fn assert_installs(shape: Shape) {
    let archive = packed(&members(source_database(shape, ""), shape.schema));
    let (destination, data) = Destination::new();
    let before = now_ms();
    destination
        .publish_marker(&data, &archive)
        .expect("publish the first marker");
    let data = destination.move_members(data);
    let after = now_ms();

    let (mut found, values) = installed_image(&destination);
    // A step that the source lacked was applied during this import. Its time is
    // the one value taken from the clock.
    for row in found
        .tables
        .get_mut("schema_migrations")
        .expect("the migration rows")
    {
        if row["version"].as_u64() > Some(shape.schema as u64) {
            let applied = row["applied_at"].as_i64().expect("a time");
            assert!((before..=after).contains(&applied), "{applied}");
            row.insert("applied_at".into(), json!("$migration_ms"));
        }
    }
    sorted(
        found
            .tables
            .get_mut("schema_migrations")
            .expect("the migration rows"),
    );

    let mut expected = allowed_rows(shape, &values, &found.keys);
    let migrations = expected
        .get_mut("schema_migrations")
        .expect("the migration rows");
    for version in shape.schema + 1..=SCHEMA_VERSION {
        migrations.push(object(
            &json!({"version": version, "applied_at": "$migration_ms"}),
        ));
    }
    sorted(migrations);

    assert_eq!(found.version, SCHEMA_VERSION as i64);
    assert_eq!(
        found.tables.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>(),
        "the tables the fixtures cover"
    );
    for (table, rows) in &expected {
        assert_eq!(&found.tables[table], rows, "{table}");
    }
    assert_eq!(files_below(&destination.root, "blobs"), expected_blobs());
    for empty in ["repos", "spool"] {
        assert_eq!(files_below(&destination.root, empty), [], "{empty}");
    }
    drop(data);
}

/// The oracle's other half: what was seeded is what the fixtures say was.
#[test]
fn the_seeded_source_holds_exactly_the_hand_written_rows() {
    for shape in [
        PLAIN,
        Shape {
            generation: true,
            directory: true,
            dispatch: Dispatch::On,
            ..PLAIN
        },
        Shape {
            dispatch: Dispatch::Off,
            ..PLAIN
        },
    ] {
        let temp = tempfile::tempdir().expect("create a folder");
        let path = temp.path().join("orch.db");
        fs::write(&path, source_database(shape, "")).expect("write the source");
        let found = image(&path);
        let expected = seeded_rows(shape);
        assert_eq!(
            found.tables.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (table, rows) in &expected {
            assert_eq!(&found.tables[table], rows, "{table}");
        }
    }
}

#[test]
fn a_current_schema_archive_installs_its_rows_and_blobs_with_only_the_allowed_changes() {
    assert_installs(PLAIN);
}

#[test]
fn a_recorded_generation_directory_and_dispatch_are_replaced_by_the_restores() {
    assert_installs(Shape {
        generation: true,
        directory: true,
        dispatch: Dispatch::On,
        ..PLAIN
    });
}

#[test]
fn a_saved_dispatch_that_is_already_off_keeps_its_revision() {
    assert_installs(Shape {
        dispatch: Dispatch::Off,
        ..PLAIN
    });
}

#[test]
fn a_schema_10_archive_is_migrated_and_keeps_every_seeded_row() {
    assert_installs(Shape {
        schema: 10,
        ..PLAIN
    });
}

#[test]
fn a_schema_7_archive_with_recorded_state_is_migrated_and_keeps_every_seeded_row() {
    assert_installs(Shape {
        schema: 7,
        generation: true,
        directory: true,
        dispatch: Dispatch::On,
    });
}

/// The row comparison can fail: each invented drift of an installed copy, the
/// revived identities and tokens included, is reported exactly.
#[test]
fn each_listed_drift_of_an_installed_copy_is_reported_exactly() {
    let archive = packed(&members(source_database(PLAIN, ""), SCHEMA_VERSION));
    let (destination, data) = Destination::new();
    destination
        .publish_marker(&data, &archive)
        .expect("publish the first marker");
    let data = destination.move_members(data);
    let (installed, values) = installed_image(&destination);

    let controls: Value =
        serde_json::from_str(fixture!("controls/row-drift.json")).expect("the drift controls");
    let mut run = 0;
    for control in ["source", "installed"]
        .iter()
        .flat_map(|group| controls[group].as_array().expect("controls"))
    {
        let copy = destination.base.join(format!("drift-{run}.db"));
        fs::copy(destination.database(), &copy).expect("copy the installed database");
        let conn = Connection::open(&copy).expect("open the copy");
        conn.execute_batch(control["sql"].as_str().expect("the drift"))
            .expect("drift the copy");
        conn.close().expect("close the copy");

        let mut found = differences(&installed, &image(&copy));
        let mut listed: Vec<Value> = filled(&control["differences"], &values)
            .as_array()
            .expect("the differences")
            .clone();
        found.sort_by_key(Value::to_string);
        listed.sort_by_key(Value::to_string);
        assert_eq!(found, listed, "{}", control["name"]);
        run += 1;
    }
    assert_eq!(run, 26, "every control of the fixture ran");
    drop(data);
}

fn position(members: &[Member], name: &str) -> usize {
    members
        .iter()
        .position(|member| member.name == name)
        .unwrap_or_else(|| panic!("no member {name}"))
}

/// State another size or hash for the database in the manifest.
fn restate_database(members: &mut [Member], change: impl FnOnce(&mut Value)) {
    let mut manifest: Value =
        serde_json::from_slice(&members[0].bytes).expect("decode the manifest");
    let row = manifest["files"]
        .as_array_mut()
        .expect("rows")
        .iter_mut()
        .find(|row| row["name"] == "orch.db")
        .expect("the database's row");
    change(row);
    members[0].bytes = serde_json::to_vec(&manifest).expect("encode the manifest");
}

/// One change of `refusals.json` to an otherwise good archive.
fn damage(members: &mut Vec<Member>, change: &Value) {
    let Some((kind, what)) = change.as_object().and_then(|fields| fields.iter().next()) else {
        panic!("a change: {change}");
    };
    let named = |members: &[Member]| position(members, what["member"].as_str().expect("a member"));
    match kind.as_str() {
        "remove_member" => {
            let name = what.as_str().expect("a member");
            let at = if name.starts_with("the last blob row") {
                members.len() - 1
            } else {
                position(members, name)
            };
            members.remove(at);
        }
        "xor_byte" => {
            let at = named(members);
            let offset = usize::try_from(what["offset"].as_u64().expect("an offset"))
                .expect("a small offset");
            let mask = u8::try_from(what["mask"].as_u64().expect("a mask")).expect("a byte");
            members[at].bytes[offset] ^= mask;
        }
        "truncate_by" => {
            let at = named(members);
            let cut =
                usize::try_from(what["bytes"].as_u64().expect("a length")).expect("a small length");
            let length = members[at].bytes.len() - cut;
            members[at].bytes.truncate(length);
        }
        "append_hex" => {
            let at = named(members);
            assert_eq!(what["hex"], "00");
            members[at].bytes.push(0);
        }
        "add_member" => members.push(Member {
            name: what.as_str().expect("a name").to_owned(),
            directory: false,
            bytes: b"added".to_vec(),
        }),
        "manifest_row" => restate_database(members, |row| {
            if let Some(delta) = what["size_delta"].as_u64() {
                row["size"] = json!(row["size"].as_u64().expect("a size") + delta);
            } else {
                row["sha256"] = what["sha256"].clone();
            }
        }),
        other => panic!("an unknown change: {other}"),
    }
}

fn damaged_case(name: &str) -> Value {
    let refusals: Value =
        serde_json::from_str(fixture!("controls/refusals.json")).expect("the refusals");
    refusals["damaged_content"]["cases"]
        .as_array()
        .expect("cases")
        .iter()
        .find(|case| case["name"] == name)
        .unwrap_or_else(|| panic!("no case {name}"))["change"]
        .clone()
}

/// The archive reader refuses each of these before any consent is recorded.
#[test]
fn a_damaged_or_incomplete_archive_is_refused_by_extraction_and_installs_nothing() {
    const DIFFERS: &str = "differs from the manifest in size or SHA-256";
    const LACKS: &str = "lacks a member";
    const UNOWED: &str = "does not owe, or one twice";
    let database = source_database(PLAIN, "");
    for (name, reason) in [
        ("last_named_blob_missing", LACKS),
        ("any_blob_missing", LACKS),
        ("blob_byte_flipped_same_size", DIFFERS),
        ("blob_truncated", DIFFERS),
        ("empty_blob_gains_a_byte", DIFFERS),
        ("unlisted_member", UNOWED),
        ("escaping_member_name", UNOWED),
        ("manifest_size_one_more", DIFFERS),
        ("manifest_digest_replaced", DIFFERS),
    ] {
        let mut members = members(database.clone(), SCHEMA_VERSION);
        damage(&mut members, &damaged_case(name));
        let (destination, data) = Destination::new();

        let error = destination
            .extract(&data, &packed(&members))
            .expect_err(name);

        assert!(error.contains(reason), "{name}: {error}");
        destination.assert_nothing_installed(name);
        assert!(
            fs::symlink_metadata(destination.root.join("archive-recovery/input")).is_err(),
            "{name}: the attempt was left"
        );
        assert_eq!(
            fs::read(destination.root.join("archive-recovery/outside-canary")).expect("the canary"),
            b"keep",
            "{name}"
        );
        drop(data);
    }
}

/// The archive is whole and its database is stated correctly. Only staging sees
/// that the registrations disagree with the files.
#[test]
fn a_blob_set_that_disagrees_with_the_database_is_refused_before_any_marker() {
    for (name, reason) in [
        (
            "registration_without_file",
            "the copied blobs are not the registered ones",
        ),
        (
            "reference_without_registration",
            "a blob reference has no registration",
        ),
    ] {
        let change = damaged_case(name);
        let sql = change["source_sql"].as_str().expect("the change");
        let archive = packed(&members(source_database(PLAIN, sql), SCHEMA_VERSION));
        let (destination, data) = Destination::new();

        let error = destination.publish_marker(&data, &archive).expect_err(name);

        assert!(error.contains(reason), "{name}: {error}");
        destination.assert_nothing_installed(name);
        drop(data);
    }
}

#[test]
fn consent_is_never_asked_for_a_project_id_outside_its_bounds() {
    let refusals: Value =
        serde_json::from_str(fixture!("controls/refusals.json")).expect("the refusals");
    let ids = |list: &str| -> Vec<String> {
        refusals["project_id"][list]
            .as_array()
            .expect("ids")
            .iter()
            .map(|id| id.as_str().expect("an id").to_owned())
            .collect()
    };
    let archive = packed(&members(source_database(PLAIN, ""), SCHEMA_VERSION));
    let confirm = |destination: &Destination, data: &DataDir, id: &str, digest: &str| {
        let mut asked = false;
        let result = writer::confirm(
            &Selection {
                data,
                data_home: &destination.home,
                project_dir: &destination.project,
            },
            &writer::Import {
                project_id: id,
                archive_sha256: digest,
                task_ids: &[],
            },
            |_| {
                asked = true;
                Ok(())
            },
        );
        (result.map_err(|error| error.to_string()), asked)
    };

    let (destination, data) = Destination::new();
    let (_, _, digest) = destination
        .extract(&data, &archive)
        .expect("extract the archive");
    for id in ids("refused") {
        let (result, asked) = confirm(&destination, &data, &id, &digest);
        let error = result.expect_err(&id);
        assert!(
            error.contains("the project id is not valid"),
            "{id:?}: {error}"
        );
        assert!(!asked, "{id:?}");
        assert!(
            fs::symlink_metadata(destination.root.join("archive-recovery/record.json")).is_err(),
            "{id:?}"
        );
    }
    drop(data);

    for id in ids("accepted") {
        let (destination, data) = Destination::new();
        let (_, _, digest) = destination
            .extract(&data, &archive)
            .expect("extract the archive");
        let (result, asked) = confirm(&destination, &data, &id, &digest);
        assert_eq!(result.expect(&id).project_id, id);
        assert!(asked, "{id:?}");
    }
}

/// The renames of a first run on a destination that had no database, in the
/// swap's order: the three empty directories out, then the staged members in.
fn moves(destination: &Destination, staged: &Staged) -> Vec<(PathBuf, PathBuf)> {
    let root = &destination.root;
    let replaced = root.join("backups").join(&staged.pre_restore);
    let staging = root.join(&staged.directory);
    let out = ["blobs", "repos", "spool"].map(|name| (root.join(name), replaced.join(name)));
    let into = ["orch.db", "blobs", "repos", "spool", "generation"]
        .map(|name| (staging.join(name), root.join(name)));
    out.into_iter().chain(into).collect()
}

#[test]
fn a_restart_after_any_number_of_member_moves_installs_the_same_rows_and_blobs() {
    let archive = packed(&members(source_database(PLAIN, ""), SCHEMA_VERSION));
    for done in 0..=8 {
        let (destination, data) = Destination::new();
        let staged = destination
            .publish_marker(&data, &archive)
            .expect("publish the first marker");
        drop(data);
        let moves = moves(&destination, &staged);
        assert_eq!(moves.len(), 8);
        for (from, to) in &moves[..done] {
            fs::rename(from, to).expect("move as the stopped run did");
        }

        let resumed = resume(
            &destination.root,
            &holder(),
            &destination.home,
            &destination.project,
        )
        .unwrap_or_else(|error| panic!("{done}: {error}"))
        .expect("a standing marker");
        let finished = finish_members(resumed, &destination.home, &destination.project)
            .unwrap_or_else(|error| panic!("{done}: {error}"));

        let (found, values) = installed_image(&destination);
        let expected = allowed_rows(PLAIN, &values, &found.keys);
        assert_eq!(found.tables, expected, "{done}");
        assert_eq!(
            files_below(&destination.root, "blobs"),
            expected_blobs(),
            "{done}"
        );
        drop(finished);
    }
}

fn flip_last_byte(path: &Path) {
    let mut bytes = fs::read(path).expect("read a file to damage");
    *bytes.last_mut().expect("a byte to flip") ^= 1;
    fs::write(path, bytes).expect("damage the file");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("keep it private");
}

#[test]
fn damage_after_the_marker_stops_the_restart_before_any_member_moves() {
    let archive = packed(&members(source_database(PLAIN, ""), SCHEMA_VERSION));
    let blob = blob_name(BLOBS[0].0);
    for (retained, name, reason) in [
        (
            true,
            "orch.db",
            "the retained input does not match its manifest",
        ),
        (
            true,
            blob.as_str(),
            "the retained input does not match its manifest",
        ),
        (
            true,
            "manifest.json",
            "the retained input's manifest is not the marker's",
        ),
        (
            false,
            "orch.db",
            "the archive transfer database is not the staged one",
        ),
        (
            false,
            blob.as_str(),
            "the retained input does not match its manifest",
        ),
    ] {
        let case = format!("retained {retained}, {name}");
        let (destination, data) = Destination::new();
        let staged = destination
            .publish_marker(&data, &archive)
            .expect("publish the first marker");
        drop(data);
        let parent = if retained {
            destination.root.join("archive-recovery/input")
        } else {
            destination.root.join(&staged.directory)
        };
        flip_last_byte(&parent.join(name));

        let error = match resume(
            &destination.root,
            &holder(),
            &destination.home,
            &destination.project,
        ) {
            Err(error) => error.to_string(),
            Ok(resumed) => finish_members(
                resumed.expect("a standing marker"),
                &destination.home,
                &destination.project,
            )
            .expect_err(&case)
            .to_string(),
        };

        assert!(error.contains(reason), "{case}: {error}");
        assert!(!destination.database().exists(), "{case}");
        assert!(destination.root.join(marker::NAME).exists(), "{case}");
        for (from, to) in moves(&destination, &staged) {
            assert!(from.exists(), "{case}: {} moved", from.display());
            // The three live directories hold their own names until moved out.
            if to.starts_with(destination.root.join("backups")) {
                assert!(!to.exists(), "{case}: {} exists", to.display());
            }
        }
    }
}
