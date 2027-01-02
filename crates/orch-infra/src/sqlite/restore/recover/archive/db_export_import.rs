//! Compare the actual export backup, extracted input and installed project.
mod carried;
mod task_forms;

use super::{binding::Selection, record, resume_published, writer};
use crate::{
    blob::{BlobHash, DiskBlobStore},
    data_dir::{
        DataDir, Holder, LockKind,
        backup::restore::{
            Kind,
            manifest::archive::{admit, unpack::extract},
        },
        confined::ConfinedDir,
    },
    sqlite::{
        ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions, Synchronous,
        backup::{PROBE, Phase},
        migrations::{DiskSpace, SCHEMA_VERSION, SHIPPED_STEPS, apply_migrations, migrate},
        open_connection,
        restore::{
            Generations, Preconditions, Staged, is_generation,
            marker::{self, Confirmation},
            stage,
            swap::{Record, archive::publish_forward},
        },
    },
};
use orch_core::{
    store::{
        Caller, Entity, Lane, Principal, StorageExt, StoreError,
        leases::{
            ClaimOutcome, ClaimedRunOutcome, NewLease,
            restart::{
                ExecutionIdentity, PeerAction, PeerReservation, PeerTransition, ReservationOutcome,
            },
        },
        retries::Retry,
    },
    test_support::{make_agent, make_run, make_task},
};
use orch_domain::{AdapterErrorKind, AgentStatus, RunStatus, TaskStatus};
use rusqlite::{Connection, types::ValueRef};
use serde_json::{Map, Value};
use std::{
    cell::OnceCell,
    collections::{BTreeMap, BTreeSet},
    ffi::OsStr,
    fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{Arc, atomic::AtomicBool},
};

/// One stored value with its storage class, so that `1`, `1.0`, `'1'`, `x'31'`,
/// NULL and `''` all differ.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Null,
    Integer(i64),
    Real(u64),
    Text(String),
    /// Text that is not UTF-8, kept apart from a blob of the same bytes.
    Bytes(Vec<u8>),
    Blob(Vec<u8>),
}

impl From<i64> for Cell {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<&str> for Cell {
    fn from(value: &str) -> Self {
        Self::Text(value.into())
    }
}

type Key = Vec<Cell>;
type Columns = BTreeMap<String, Cell>;
/// `(type, name)` to `(tbl_name, sql)`, as `sqlite_schema` holds them.
type Schema = BTreeMap<(String, String), (String, Option<String>)>;
/// Name, declared type, `notnull`, default and primary key position.
type Stated = (String, String, i64, Option<String>, i64, i64);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Table {
    /// Each column as `table_xinfo` states it.
    columns: Vec<Stated>,
    /// The primary key's columns in key order, or all columns where none is
    /// declared.
    key: Vec<String>,
    rows: BTreeMap<Key, Columns>,
}

/// Everything that E2 and E3 compare of one database.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Image {
    version: i64,
    /// Every object of `sqlite_schema`: its table and its text.
    schema: Schema,
    tables: BTreeMap<String, Table>,
}

/// One way in which the found database is not the expected one.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Difference {
    Version(i64, i64),
    Schema(String, String),
    Columns(String),
    Missing(String, Key),
    Extra(String, Key),
    MigrationTime {
        version: Key,
        found: Cell,
    },
    Value {
        table: String,
        key: Key,
        column: String,
        expected: Cell,
        found: Cell,
    },
}

/// Read a private copy of `database` and of its log, so that nothing is made or
/// changed beside the original.
fn image(database: &Path) -> Image {
    let temp = tempfile::tempdir().expect("create a private directory to read in");
    let copy = temp.path().join("read.db");
    fs::copy(database, &copy).expect("copy the database to be read");
    let beside = |suffix: &str| {
        let mut name = database.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    if let Err(error) = fs::copy(beside("-wal"), temp.path().join("read.db-wal")) {
        assert_eq!(error.kind(), io::ErrorKind::NotFound, "copy the log");
    }
    assert!(
        !beside("-journal").exists(),
        "a rollback journal stands beside {database:?}"
    );
    let conn = Connection::open(&copy).expect("open the private copy");
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .expect("read the schema version");
    let schema: Schema = conn
        .prepare("SELECT type,name,tbl_name,sql FROM sqlite_schema")
        .expect("prepare the schema read")
        .query_map([], |row| {
            Ok(((row.get(0)?, row.get(1)?), (row.get(2)?, row.get(3)?)))
        })
        .expect("query the schema")
        .collect::<rusqlite::Result<_>>()
        .expect("read the schema");
    let tables = schema
        .keys()
        .filter(|(kind, _)| kind == "table")
        .map(|(_, name)| (name.clone(), table(&conn, name)))
        .collect();
    Image {
        version,
        schema,
        tables,
    }
}

fn table(conn: &Connection, name: &str) -> Table {
    let stated: Vec<Stated> = conn
        .prepare(
            "SELECT name,type,\"notnull\",dflt_value,pk,hidden FROM pragma_table_xinfo(?1) ORDER BY cid",
        )
        .expect("prepare the column read")
        .query_map([name], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ))
        })
        .expect("query the columns")
        .collect::<rusqlite::Result<_>>()
        .expect("read the columns");
    let mut primary: Vec<_> = stated.iter().filter(|column| column.4 > 0).collect();
    primary.sort_by_key(|column| column.4);
    let mut key: Vec<String> = primary.iter().map(|column| column.0.clone()).collect();
    if key.is_empty() {
        key = stated.iter().map(|column| column.0.clone()).collect();
    }
    let quoted = name.replace('"', "\"\"");
    let mut statement = conn
        .prepare(&format!("SELECT * FROM \"{quoted}\""))
        .expect("prepare the row read");
    let names: Vec<String> = statement.column_names().map(str::to_owned).collect();
    let mut found = statement.query([]).expect("query the rows");
    let mut rows: BTreeMap<Key, Columns> = BTreeMap::new();
    while let Some(row) = found.next().expect("read a row") {
        let values: Columns = names
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let value = match row.get_ref(index).expect("read a value") {
                    ValueRef::Null => Cell::Null,
                    ValueRef::Integer(value) => Cell::Integer(value),
                    ValueRef::Real(value) => Cell::Real(value.to_bits()),
                    ValueRef::Text(bytes) => match std::str::from_utf8(bytes) {
                        Ok(text) => Cell::Text(text.into()),
                        Err(_) => Cell::Bytes(bytes.to_vec()),
                    },
                    ValueRef::Blob(bytes) => Cell::Blob(bytes.to_vec()),
                };
                (column.clone(), value)
            })
            .collect();
        let at: Key = key.iter().map(|column| values[column].clone()).collect();
        assert!(
            rows.insert(at, values).is_none(),
            "two rows of {name} have one key"
        );
    }
    Table {
        columns: stated,
        key,
        rows,
    }
}

/// Both directions: what `found` lacks, what it has more and what it changed.
fn differences(expected: &Image, found: &Image) -> Vec<Difference> {
    let mut all = Vec::new();
    if expected.version != found.version {
        all.push(Difference::Version(expected.version, found.version));
    }
    let objects: BTreeSet<_> = expected.schema.keys().chain(found.schema.keys()).collect();
    for object in objects {
        if expected.schema.get(object) != found.schema.get(object) {
            all.push(Difference::Schema(object.0.clone(), object.1.clone()));
        }
    }
    let tables: BTreeSet<_> = expected.tables.keys().chain(found.tables.keys()).collect();
    let none = BTreeMap::new();
    for name in tables {
        let (left, right) = (expected.tables.get(name), found.tables.get(name));
        if left.map(|table| &table.columns) != right.map(|table| &table.columns) {
            all.push(Difference::Columns(name.clone()));
        }
        let left = left.map_or(&none, |table| &table.rows);
        let right = right.map_or(&none, |table| &table.rows);
        for (key, row) in left {
            let Some(other) = right.get(key) else {
                all.push(Difference::Missing(name.clone(), key.clone()));
                continue;
            };
            let columns: BTreeSet<_> = row.keys().chain(other.keys()).collect();
            for column in columns {
                let (was, is) = (row.get(column), other.get(column));
                if was != is {
                    all.push(Difference::Value {
                        table: name.clone(),
                        key: key.clone(),
                        column: column.clone(),
                        expected: was.cloned().unwrap_or(Cell::Null),
                        found: is.cloned().unwrap_or(Cell::Null),
                    });
                }
            }
        }
        for key in right.keys().filter(|key| !left.contains_key(*key)) {
            all.push(Difference::Extra(name.clone(), key.clone()));
        }
    }
    all
}

/// The edits that turn the baseline into the expected database. Each fails when
/// its row is not there, so that no allowance can be vacuous.
impl Image {
    fn row(&mut self, table: &str, key: &[Cell]) -> &mut Columns {
        self.tables
            .get_mut(table)
            .and_then(|found| found.rows.get_mut(key))
            .unwrap_or_else(|| panic!("no {table} row {key:?}"))
    }

    fn held(&mut self, table: &str, key: &[Cell], column: &str) -> Cell {
        self.row(table, key)
            .get(column)
            .unwrap_or_else(|| panic!("no column {table}.{column}"))
            .clone()
    }

    fn set(&mut self, table: &str, key: &[Cell], column: &str, to: impl Into<Cell>) {
        self.held(table, key, column);
        self.row(table, key).insert(column.into(), to.into());
    }

    /// State a column both before and after.
    fn change(
        &mut self,
        table: &str,
        key: &[Cell],
        column: &str,
        from: impl Into<Cell>,
        to: impl Into<Cell>,
    ) {
        assert_eq!(
            self.held(table, key, column),
            from.into(),
            "{table} {key:?} {column} before the transition"
        );
        self.set(table, key, column, to);
    }

    fn advance_revision(&mut self, table: &str, key: &[Cell]) {
        let Cell::Integer(revision) = self.held(table, key, "revision") else {
            panic!("the revision of {table} {key:?} is no integer");
        };
        self.set(table, key, "revision", revision + 1);
    }

    fn insert(&mut self, table: &str, values: &[(&str, Cell)]) {
        let found = self
            .tables
            .get_mut(table)
            .unwrap_or_else(|| panic!("no table {table}"));
        let row: Columns = values
            .iter()
            .map(|(column, value)| ((*column).to_owned(), value.clone()))
            .collect();
        let key = found.key.iter().map(|column| row[column].clone()).collect();
        assert!(
            found.rows.insert(key, row).is_none(),
            "{table} already holds the row"
        );
    }

    /// Remove the rows whose keys begin with `prefix`: exactly `count` of them.
    fn remove(&mut self, table: &str, prefix: &[Cell], count: usize) {
        let found = self
            .tables
            .get_mut(table)
            .unwrap_or_else(|| panic!("no table {table}"));
        let before = found.rows.len();
        found.rows.retain(|key, _| !key.starts_with(prefix));
        assert_eq!(before - found.rows.len(), count, "{table} {prefix:?}");
    }

    /// Edit one stored detail document, with its length and hash.
    fn document(&mut self, table: &str, key: &[Cell], edit: impl FnOnce(&mut Map<String, Value>)) {
        let Cell::Text(text) = self.held(table, key, "detail") else {
            panic!("the detail of {table} {key:?} is not inline text");
        };
        let mut document: Map<String, Value> =
            serde_json::from_str(&text).expect("a stored detail is an object");
        edit(&mut document);
        let text = serde_json::to_string(&document).expect("encode the expected detail");
        let length = i64::try_from(text.len()).expect("a short detail");
        let hash = BlobHash::of(text.as_bytes()).to_string();
        self.set(table, key, "detail", Cell::Text(text));
        self.set(table, key, "detail_bytes", length);
        self.set(table, key, "detail_sha256", Cell::Text(hash));
    }

    /// State one `daemon_config` row before, `None` for absent, and after.
    fn setting(&mut self, key: &str, before: Option<(&str, i64)>, after: (&str, i64)) {
        let at = [Cell::from(key)];
        let held = self.tables["daemon_config"]
            .rows
            .get(at.as_slice())
            .map(|row| (row["value"].clone(), row["revision"].clone()));
        let stated: Option<(Cell, Cell)> =
            before.map(|(value, revision)| (value.into(), revision.into()));
        assert_eq!(held, stated, "daemon_config {key} before the transition");
        if before.is_some() {
            self.set("daemon_config", &at, "value", after.0);
            self.set("daemon_config", &at, "revision", after.1);
        } else {
            self.insert(
                "daemon_config",
                &[
                    ("key", key.into()),
                    ("value", after.0.into()),
                    ("revision", after.1.into()),
                ],
            );
        }
    }
}

/// The status, time and error text that R100 writes, as literals.
const CANCELLED: &str = "cancelled";
const NOW: i64 = 1_767_225_600_000;
const ENDED_AT: &str = "2026-01-01T00:00:00.000Z";

/// Longer than a stored text may be inline, so that it is held by reference.
const LONG: usize = 70_000;

const PROJECT: &str = "p";
const ARCHIVE: &str = "export.tar";
const CLOSED: &str = "supervised process ended; finish requires recovery";
const BLOB: &[u8] = b"invented G4 blob member with a distinctive payload";

fn caller() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn acquire(path: &Path, kind: LockKind) -> DataDir {
    DataDir::acquire(
        path,
        &Holder {
            kind,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        },
    )
    .expect("lock an invented data directory")
}

fn private_directory(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("create a private fixture directory");
}

fn names(dir: &Path) -> Vec<PathBuf> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .expect("list a fixture directory")
        .map(|entry| entry.expect("read a fixture entry").path())
        .collect();
    names.sort();
    names
}

type Files = BTreeMap<PathBuf, Option<BlobHash>>;

fn files(root: &Path) -> Files {
    fn visit(root: &Path, dir: &Path, found: &mut Files) {
        for path in names(dir) {
            let key = path
                .strip_prefix(root)
                .expect("fixture entry below its root")
                .to_owned();
            if path.is_dir() {
                found.insert(key, None);
                visit(root, &path, found);
            } else {
                let bytes = fs::read(&path).expect("read fixture file");
                found.insert(key, Some(BlobHash::of(&bytes)));
            }
        }
    }
    let mut found = Files::new();
    visit(root, root, &mut found);
    found
}

struct Export {
    _temp: tempfile::TempDir,
    archive: PathBuf,
    backup: PathBuf,
    root: PathBuf,
    source_after_export: Files,
    project: PathBuf,
    project_before_export: Files,
    manifest_hash: BlobHash,
}

impl Export {
    async fn new() -> Self {
        let temp = tempfile::tempdir().expect("create an invented source on durable local storage");
        let root = temp.path().join("source");
        let data = Arc::new(acquire(&root, LockKind::Daemon));
        let project = temp.path().join("project");
        private_directory(&project);
        fs::write(project.join("source-canary"), b"original project")
            .expect("write an unrelated source project file");
        let project_before_export = files(&project);
        let archive = temp.path().join(ARCHIVE);
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the synthetic writer");
        migrate(&data, &mut conn).expect("initialize current schema");
        conn.execute_batch(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1);
             INSERT INTO daemon_config VALUES ('dispatch','on',4);",
        )
        .expect("seed the project catalogue and saved switch");
        conn.execute(
            "INSERT INTO daemon_config VALUES ('project-directory',?1,3)",
            [project.to_str().expect("the source path is UTF-8")],
        )
        .expect("seed the recorded project directory");
        drop(conn);

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open storage without a daemon");
        storage
            .ensure_generation(caller())
            .await
            .expect("record the source generation");
        let generation =
            fs::read_to_string(root.join("generation")).expect("read the source copy ID");
        let (session, reservation) = storage
            .transaction(caller(), Lane::Entities, |u| {
                let mut agent = make_agent();
                agent.status = AgentStatus::Running;
                agent.current_task = Some("tsk_test1".into());
                u.create(Entity::Agent(Box::new(agent)))?;

                let mut retained = make_agent();
                retained.id = "agt_retained".into();
                retained.name = "retained agent".into();
                retained.current_task = Some("t".repeat(LONG));
                u.create(Entity::Agent(Box::new(retained)))?;

                let mut finished = make_run();
                finished.id = "run_history".into();
                finished.task_id = "historical".into();
                finished.status = RunStatus::Succeeded;
                finished.finished_at = Some(ENDED_AT.into());
                u.create(Entity::Run(Box::new(finished)))?;

                let mut task = make_task();
                task.status = TaskStatus::InProgress;
                task.assignee = Some("agt_test1".into());
                u.create(Entity::Task(Box::new(task)))?;
                let ClaimedRunOutcome::Granted { record, lease } =
                    u.allocate_claimed_run(make_run(), 0)?
                else {
                    panic!("the synthetic attempt must obtain a lease");
                };
                let Entity::Run(mut run) = record.entity else {
                    panic!("allocation must return a run");
                };
                run.status = RunStatus::Running;
                run.prompt = "retained prompt ".repeat(LONG / 10);
                run.error = Some("e".repeat(LONG));
                run.error_kind = Some(AdapterErrorKind::Unknown);
                u.update(Entity::Run(run), record.revision)?;
                u.put_retry(&Retry {
                    task: "tsk_test1".into(),
                    attempt: 1,
                    due_at: 0,
                    error: "r".repeat(LONG),
                })?;
                let session = u.begin_restart_session()?;
                let reservation = PeerReservation {
                    lease,
                    session: session.sequence,
                    controller_id: "controller".into(),
                    alias: "peer".into(),
                    execution_key: "synthetic-execution".into(),
                };
                assert_eq!(
                    u.reserve_peer(&session, &reservation)?,
                    ReservationOutcome::Created
                );
                Ok((session, reservation))
            })
            .await
            .expect("seed an open attempt with retry and object references");
        let evidence = ExecutionIdentity::PeerV2 {
            controller_id: "controller".into(),
            alias: "peer".into(),
            execution_key: "synthetic-execution".into(),
            worker_task_id: "worker-task".into(),
            session: format!("worker:{}", "a".repeat(32)),
        };
        // The in-process proof uses no transport or worker.
        let authority = storage
            .install_peer_authority(&data)
            .expect("install synthetic peer authority");
        let link = authority
            .link(&reservation.alias)
            .expect("open synthetic proof link");
        link.challenge(PeerTransition {
            project: PROJECT.into(),
            current: session.clone(),
            prior: None,
            lease: reservation.lease.clone(),
            evidence: evidence.clone(),
            action: PeerAction::Reserve,
        })
        .expect("bind the exact synthetic attempt")
        .confirm()
        .expect("confirm the synthetic binding");
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.bind_peer(&session, &reservation, &evidence)
            })
            .await
            .expect("commit the correlated binding");
        drop(link);
        drop(authority);

        // Historical rows and an unrelated scope have no active claim to create
        // through a live writer. Keep the catalogue single-project for export.
        let writer = Connection::open(data.database_path()).expect("open synthetic history writer");
        writer
            .execute_batch(
                "
            INSERT INTO restart_bindings
              SELECT 'q','historical',agent_id,run_id,lineage,epoch,expires_at,session,evidence
              FROM restart_bindings WHERE project_id='p';
            INSERT INTO restart_bindings
              SELECT project_id,'historical',agent_id,'run_history',lineage,epoch,expires_at,session,evidence
              FROM restart_bindings WHERE project_id='p';
            INSERT INTO peer_reservations
              SELECT project_id,'historical',agent_id,'run_history',lineage,epoch,expires_at,
                  session,controller_id,alias,'closed-execution','closed'
              FROM peer_reservations WHERE project_id='p';
            INSERT INTO intents(project_id,id,run_id,kind,payload,created_at,done_at) VALUES
              ('p',1,'run_test1','process.stop','{}',1,NULL),
              ('p',2,'old-run','process.stop','{}',2,3),
              ('p',3,NULL,'workspace.remove','{}',4,NULL);
            INSERT INTO context_entries(project_id,key,value,set_by_kind,position,revision)
              VALUES ('q','untouched','foreign value','owner',0,1);
            INSERT INTO identities(id,kind,name,enabled,created_at,disabled_at,revision)
              VALUES ('synthetic-service','service','Synthetic service',0,0,1,1);
            INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at,revoked_at)
              VALUES ('synthetic-token','synthetic-service','synthetic-digest',0,1);
        ",
            )
            .expect("seed independent historical and foreign controls");
        writer.close().expect("close synthetic history writer");

        let objects = DiskBlobStore::open(data.root()).expect("open fixture object store");
        let hash = objects.put(BLOB).expect("write a small independent blob");
        let writer = Connection::open(data.database_path()).expect("open the blob registry");
        writer
            .execute(
                "INSERT INTO blobs VALUES ('p',?1,?2,'disk',0,NULL)",
                (hash.to_string(), BLOB.len() as i64),
            )
            .expect("register the independent blob");
        writer.close().expect("close the blob registry");

        let before = image(&data.database_path());
        assert_eq!(before.tables["restart_bindings"].rows.len(), 3);
        assert_eq!(before.tables["peer_reservations"].rows.len(), 2);
        let backup = temp.path().join("snapshot");
        private_directory(&backup);
        let backups = root.join("backups");
        let snapshot = backup.clone();
        let observed = Rc::new(OnceCell::new());
        let published = observed.clone();
        PROBE.set(Some(Box::new(move |phase| {
            if phase == Phase::Published {
                let entries = names(&backups);
                assert_eq!(entries.len(), 1, "one export backup");
                capture(&entries[0], &snapshot)?;
                published.set(()).expect("capture one finished backup");
            }
            Ok(())
        })));

        let workspaces = temp.path().join("workspaces");
        private_directory(&workspaces);
        let report = storage.export_to(
            caller(),
            &DeletionExclusion::default(),
            &generation,
            &ConfinedDir::open(&workspaces).expect("hold the source workspaces directory"),
            &archive,
            |_| Ok(()),
        );
        PROBE.take();
        storage.close().await.expect("close the synthetic storage");
        drop(storage);
        let report = report.unwrap_or_else(|error| {
            panic!("export must durably publish on local storage: {error:?}")
        });
        assert!(
            observed.get().is_some(),
            "export exposed its finished backup"
        );
        assert_eq!(differences(&before, &image(&data.database_path())), []);
        drop(data);
        let source_after_export = files(&root);
        Self {
            _temp: temp,
            archive,
            backup,
            root,
            source_after_export,
            project,
            project_before_export,
            manifest_hash: report.manifest_sha256,
        }
    }
}

fn capture(from: &Path, into: &Path) -> io::Result<()> {
    for path in names(from) {
        let to = into.join(path.file_name().expect("a member name"));
        if path.is_dir() {
            fs::create_dir(&to)?;
            capture(&path, &to)?;
        } else {
            fs::copy(&path, &to)?;
        }
    }
    Ok(())
}

struct Destination {
    temp: tempfile::TempDir,
    root: PathBuf,
    home: PathBuf,
    project: PathBuf,
}

impl Destination {
    fn new() -> (Self, DataDir) {
        let temp = tempfile::tempdir().expect("create an invented destination");
        let base = temp.path().canonicalize().expect("resolve the destination");
        let root = base.join("data");
        let home = base.join("home");
        let project = base.join("project");
        let data = acquire(&root, LockKind::Import);
        for path in [
            &home,
            &project,
            &project.join(".orchestry"),
            &project.join(".orchestry/workspaces"),
        ] {
            private_directory(path);
        }
        (
            Self {
                temp,
                root,
                home,
                project,
            },
            data,
        )
    }

    fn import(
        &self,
        data: DataDir,
        archive: &Path,
        before_stage: impl FnOnce(&Path, &BlobHash),
    ) -> Result<Staged, String> {
        let source = ConfinedDir::open(archive.parent().expect("the archive has a directory"))
            .expect("hold the archive directory");
        let file = archive.file_name().expect("the archive has a name");
        let space = DiskSpace::read(&data).expect("measure import volume");
        let admitted = admit(&source, file, space).map_err(|e| e.to_string())?;
        let scratch = writer::create_scratch(&data).map_err(|e| e.to_string())?;
        let unpacked = extract(
            admitted,
            &source,
            file,
            &scratch,
            record::INPUT,
            &AtomicBool::new(false),
        )
        .map_err(|e| e.to_string())?;
        let input_path = self.root.join("archive-recovery/input");
        before_stage(&input_path, &unpacked.manifest_digest);

        let confirmed = writer::confirm(
            &Selection {
                data: &data,
                data_home: &self.home,
                project_dir: &self.project,
            },
            &writer::Import {
                project_id: PROJECT,
                archive_sha256: &unpacked.archive_digest.to_string(),
                task_ids: &["tsk_test1".into()],
            },
            |_| Ok(()),
        )
        .map_err(|e| e.to_string())?;
        let input = ConfinedDir::open(&input_path).expect("hold the retained input");
        let members = unpacked.manifest.entries();
        let pre = Preconditions {
            backup: &input,
            kind: Kind::Full,
            schema_version: unpacked.manifest.schema_version,
            files: &members,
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
        let staged = stage(&data, &pre, NOW).map_err(|e| e.to_string())?;
        publish_forward(
            &data,
            &pre,
            &Record {
                backup: "synthetic-archive",
                manifest_sha256: &unpacked.manifest_digest.to_string(),
                destination_sha256: &"12".repeat(32),
                confirmation: Confirmation::Typed,
            },
            &staged,
            &confirmed,
            &mut |_| Ok(()),
        )
        .map_err(|e| e.to_string())?;

        let data = resume_published(data, &self.home, &self.project).map_err(|e| e.to_string())?;
        drop(data);
        Ok(staged)
    }

    fn database(&self) -> PathBuf {
        self.root.join("orch.db")
    }

    fn mapping(&self) -> PathBuf {
        self.home
            .join("projects")
            .join(BlobHash::of(PROJECT.as_bytes()).to_string())
    }
}

fn expected_install(mut expected: Image, destination: &Destination, staged: &Staged) -> Image {
    assert_eq!(expected.version, SCHEMA_VERSION as i64);
    let lineage = ["lineage".into()];
    let generation = ["generation".into()];
    assert_eq!(staged.lineage.len(), 32);
    assert!(staged.lineage.bytes().all(|b| b.is_ascii_hexdigit()));
    assert!(is_generation(&staged.generation));
    for (key, id) in [
        (&lineage, &staged.lineage),
        (&generation, &staged.generation),
    ] {
        assert_ne!(
            expected.held("daemon_config", key, "value"),
            Cell::from(id.as_str())
        );
        expected.set("daemon_config", key, "value", id.as_str());
        expected.advance_revision("daemon_config", key);
    }
    let directory = ["project-directory".into()];
    expected.set(
        "daemon_config",
        &directory,
        "value",
        destination.project.to_str().expect("a UTF-8 destination"),
    );
    expected.advance_revision("daemon_config", &directory);
    expected.setting("dispatch", Some(("on", 4)), ("off", 5));
    // R44 and the plan’s TV-10 require the saved restore reason.
    expected.setting("dispatch-reason", None, ("restore", 1));

    let task = [PROJECT.into(), "tsk_test1".into()];
    expected.remove("leases", &task, 1);
    // Restore replaces the whole database lineage, including finished attempts.
    expected.remove("restart_bindings", &[], 3);
    let open: Vec<_> = expected.tables["peer_reservations"]
        .rows
        .iter()
        .filter(|(_, row)| row["state"] == Cell::from("bound"))
        .map(|(key, _)| key.clone())
        .collect();
    assert_eq!(open.len(), 1);
    expected.change("peer_reservations", &open[0], "state", "bound", "closed");

    let run = [PROJECT.into(), 0_i64.into(), "run_test1".into()];
    expected.change("runs", &run, "status", "running", CANCELLED);
    expected.change("runs", &run, "finished_at", Cell::Null, NOW);
    expected.set("runs", &run, "error", CLOSED);
    expected.change("runs", &run, "error_form", 1, 0);
    for column in ["error_sha256", "error_bytes", "error_kind"] {
        expected.set("runs", &run, column, Cell::Null);
    }
    expected.advance_revision("runs", &run);
    let detail = [
        PROJECT.into(),
        "run".into(),
        0_i64.into(),
        "run_test1".into(),
    ];
    expected.document("entity_details", &detail, |row| {
        row.insert("status".into(), CANCELLED.into());
        row.insert("finished_at".into(), ENDED_AT.into());
        row.insert("error".into(), CLOSED.into());
        row.remove("error_kind");
    });
    let mut error = detail.to_vec();
    error.push("/error".into());
    expected.remove("entity_blob_refs", &error, 1);

    expected.change("tasks", &task, "status", "in_progress", CANCELLED);
    expected.set("tasks", &task, "updated_at", NOW);
    expected.advance_revision("tasks", &task);
    expected.document("task_details", &task, |row| {
        row.insert("status".into(), CANCELLED.into());
        row.insert("updated_at".into(), ENDED_AT.into());
    });
    expected.remove("retry_queue", &task, 1);
    expected.remove("retry_blob_refs", &task, 1);

    let agent = [PROJECT.into(), 0_i64.into(), "agt_test1".into()];
    expected.change("agents", &agent, "status", "running", "idle");
    expected.change("agents", &agent, "current_task", "tsk_test1", Cell::Null);
    for column in ["current_task_sha256", "current_task_bytes"] {
        assert_eq!(expected.held("agents", &agent, column), Cell::Null);
    }
    assert_eq!(
        expected.held("agents", &agent, "current_task_form"),
        Cell::Integer(0)
    );
    let retained = [PROJECT.into(), 0_i64.into(), "agt_retained".into()];
    assert_eq!(
        expected.held("agents", &retained, "current_task_form"),
        Cell::Integer(1)
    );
    let reference = [
        PROJECT.into(),
        "agent".into(),
        0_i64.into(),
        "agt_retained".into(),
        "/current_task".into(),
        0_i64.into(),
    ];
    assert_eq!(
        expected.held("entity_blob_refs", &reference, "sha256"),
        Cell::from(
            BlobHash::of("t".repeat(LONG).as_bytes())
                .to_string()
                .as_str()
        ),
    );
    expected.advance_revision("agents", &agent);
    expected.document(
        "entity_details",
        &[
            PROJECT.into(),
            "agent".into(),
            0_i64.into(),
            "agt_test1".into(),
        ],
        |row| {
            row.insert("status".into(), "idle".into());
            row.remove("current_task");
        },
    );

    expected.change(
        "intents",
        &[PROJECT.into(), 1_i64.into()],
        "done_at",
        Cell::Null,
        NOW,
    );
    expected
}

#[tokio::test]
async fn export_then_import_reproduces_every_row_and_hash() {
    let export = Export::new().await;
    let archive_bytes = fs::read(&export.archive).expect("read published archive");
    let snapshot = files(&export.backup);
    let source = image(&export.backup.join("orch.db"));
    let (destination, data) = Destination::new();
    let staged = destination
        .import(data, &export.archive, |input, digest| {
            assert_eq!(
                digest, &export.manifest_hash,
                "E1 manifest hash reported by export"
            );
            assert_eq!(files(input), snapshot, "E1 file names and hashes");
            assert_eq!(
                differences(&source, &image(&input.join("orch.db"))),
                [],
                "E2 before stamping"
            );
        })
        .expect("install the product's own archive");

    assert_eq!(
        files(&export.root),
        export.source_after_export,
        "source file inventory and bytes"
    );
    assert_eq!(
        fs::read(&export.archive).expect("read archive after import"),
        archive_bytes
    );
    assert_eq!(
        files(&export.project),
        export.project_before_export,
        "source project is untouched"
    );
    let expected = expected_install(source, &destination, &staged);
    let installed = image(&destination.database());
    let blob_files = files(&destination.root.join("blobs"));
    assert!(
        blob_files.values().any(Option::is_some),
        "the fixture contains blob files"
    );
    assert_eq!(blob_files, files(&export.backup.join("blobs")));
    for (path, hash) in blob_files {
        if let Some(hash) = hash {
            assert_eq!(path.file_name(), Some(OsStr::new(&hash.to_string())));
        }
    }
    assert_eq!(
        files(&destination.root.join("repos")),
        files(&export.backup.join("repos"))
    );
    assert!(names(&destination.root.join("repos")).is_empty());
    assert!(names(&destination.root.join("spool")).is_empty());
    assert_eq!(
        fs::read(destination.root.join("generation")).expect("read installed generation"),
        staged.generation.as_bytes()
    );
    assert_eq!(
        fs::read_to_string(destination.mapping()).expect("read data-home discovery"),
        format!("{}\n", destination.root.display())
    );
    assert_eq!(
        fs::read_to_string(destination.project.join(".orch-project"))
            .expect("read project discovery"),
        format!("{PROJECT}\n")
    );
    assert!(
        !destination.root.join(marker::NAME).exists(),
        "publication retired the restore marker"
    );
    assert_eq!(
        differences(&expected, &installed),
        [],
        "E3 installed database"
    );
}

/// One value of the database's `daemon_config`.
fn config(image: &mut Image, key: &str) -> String {
    match image.held("daemon_config", &[key.into()], "value") {
        Cell::Text(value) => value,
        other => panic!("daemon_config {key} holds {other:?}"),
    }
}

/// R77.c: the archive of a database whose task holds a lease, restored by the
/// product's own offline steps into a data directory that holds nothing.
#[tokio::test]
async fn a_restore_onto_an_empty_directory_starts_a_new_lineage() {
    let export = Export::new().await;
    let mut source = image(&export.backup.join("orch.db"));
    let old_lineage = config(&mut source, "lineage");
    let old_lease = [PROJECT.into(), "tsk_test1".into()];
    assert_eq!(
        (
            source.held("leases", &old_lease, "lineage"),
            source.held("leases", &old_lease, "epoch"),
        ),
        (Cell::from(old_lineage.as_str()), Cell::Integer(1)),
        "the source issued (its lineage, 1)"
    );

    // Two restores of one archive, each into its own empty directory.
    let [(first, staged), (second, _)] = [(), ()].map(|()| {
        let (destination, data) = Destination::new();
        let held: Vec<_> = files(&destination.root)
            .into_iter()
            .filter_map(|(path, hash)| hash.map(|_| path))
            .collect();
        assert_eq!(
            held,
            [PathBuf::from("orch.lock")],
            "only the lock, and no database, before the restore"
        );
        let staged = destination
            .import(data, &export.archive, |_, _| {})
            .expect("restore the archive into the empty directory");
        (destination, staged)
    });
    let mut installed = image(&first.database());
    let lineage = config(&mut installed, "lineage");
    assert_ne!(lineage, old_lineage, "a restore replaces the lineage");
    assert_ne!(
        config(&mut image(&second.database()), "lineage"),
        lineage,
        "every restore makes its own lineage"
    );
    assert_ne!(
        config(&mut installed, "generation"),
        config(&mut source, "generation"),
        "a restore installs a new copy ID"
    );

    // What was restored is the source's content, apart from R115's transitions.
    assert_eq!(
        differences(&expected_install(source, &first, &staged), &installed),
        [],
        "the restored rows"
    );
    assert_eq!(
        files(&first.root.join("blobs")),
        files(&export.backup.join("blobs")),
        "the restored objects"
    );

    // The task's counter came with the content, so the source's next claim and
    // this one both get number 2. Only the lineage tells them apart.
    let data = Arc::new(acquire(&first.root, LockKind::Daemon));
    let storage =
        SqliteStorage::open(data, StorageOptions::default()).expect("open the restored database");
    let lease = storage
        .transaction(caller(), Lane::Claims, |u| {
            let new = NewLease {
                task: "tsk_test1".into(),
                agent: "agt_test1".into(),
                run: "run_after_restore".into(),
            };
            match u.claim_lease(&new, NOW)? {
                ClaimOutcome::Granted(lease) => Ok(lease),
                ClaimOutcome::Held(held) => panic!("the restore left a lease: {held:?}"),
            }
        })
        .await
        .expect("claim in the restored database");
    assert_eq!((&lease.lineage, lease.epoch), (&lineage, 2));
    let epoch = lease.epoch;
    let refused = storage
        .transaction(caller(), Lane::Claims, move |u| {
            u.renew_lease("tsk_test1", &old_lineage, epoch, NOW + 1)
        })
        .await;
    storage.close().await.expect("close the restored storage");
    assert!(
        matches!(refused, Err(StoreError::StaleEpoch)),
        "{refused:?}"
    );
}

fn edit(database: &Path, sql: &str) {
    let conn = Connection::open(database).expect("open a disposable control database");
    conn.execute_batch(sql)
        .expect("apply only the planted difference");
    conn.close().expect("close the control database");
}

fn recover_binding(database: &Path, backup: &Path, project: &str) {
    let conn = Connection::open(database).expect("open the control copy");
    conn.execute(
        "ATTACH DATABASE ?1 AS baseline",
        [backup.to_str().expect("a UTF-8 baseline path")],
    )
    .expect("open the product snapshot for the control");
    conn.execute(
        "INSERT INTO restart_bindings SELECT * FROM baseline.restart_bindings WHERE project_id=?1",
        [project],
    )
    .expect("copy the exact historical row");
    conn.close().expect("close independent control copy");
}

#[tokio::test]
async fn the_round_trip_comparison_reports_each_planted_difference() {
    let export = Export::new().await;
    let backup = export.backup.join("orch.db");
    let (destination, data) = Destination::new();
    let staged = destination
        .import(data, &export.archive, |_, _| {})
        .expect("install an archive for drift controls");
    let baseline = destination.temp.path().join("control-baseline.db");
    fs::copy(destination.database(), &baseline).expect("copy installed database for controls");
    let expected = expected_install(image(&backup), &destination, &staged);
    assert_eq!(differences(&expected, &image(&baseline)), []);

    let test = |label: &str, change: &dyn Fn(&Path), wanted: Vec<Difference>| {
        let path = destination.temp.path().join(format!("{label}.db"));
        fs::copy(&baseline, &path).expect("copy pristine control baseline");
        change(&path);
        assert_eq!(differences(&expected, &image(&path)), wanted, "{label}");
    };
    test(
        "unrelated-row-missing",
        &|db| edit(db, "DELETE FROM context_entries WHERE project_id='q'"),
        vec![Difference::Missing(
            "context_entries".into(),
            vec!["q".into(), 0_i64.into(), "untouched".into()],
        )],
    );
    test(
        "binding-survived-restore",
        &|db| recover_binding(db, &backup, "q"),
        vec![Difference::Extra(
            "restart_bindings".into(),
            vec!["q".into(), "historical".into()],
        )],
    );

    let closed = expected.tables["peer_reservations"]
        .rows
        .keys()
        .find(|key| key[1] == Cell::from("historical"))
        .expect("a previously closed reservation")
        .clone();
    test(
        "closed-reservation-changed",
        &|db| {
            edit(
                db,
                "UPDATE peer_reservations SET state='bound' WHERE task_id='historical'",
            )
        },
        vec![Difference::Value {
            table: "peer_reservations".into(),
            key: closed,
            column: "state".into(),
            expected: "closed".into(),
            found: "bound".into(),
        }],
    );
    test(
        "foreign-row-changed",
        &|db| {
            edit(
                db,
                "UPDATE context_entries SET value='drift' WHERE project_id='q'",
            )
        },
        vec![Difference::Value {
            table: "context_entries".into(),
            key: vec!["q".into(), 0_i64.into(), "untouched".into()],
            column: "value".into(),
            expected: "foreign value".into(),
            found: "drift".into(),
        }],
    );
    let migration_key = vec![1_i64.into()];
    let applied_at =
        expected.tables["schema_migrations"].rows[&migration_key]["applied_at"].clone();
    test(
        "preexisting-migration-time-changed",
        &|db| {
            edit(
                db,
                "UPDATE schema_migrations SET applied_at=-1 WHERE version=1",
            )
        },
        vec![Difference::Value {
            table: "schema_migrations".into(),
            key: migration_key,
            column: "applied_at".into(),
            expected: applied_at,
            found: (-1_i64).into(),
        }],
    );
    let refs = vec![
        PROJECT.into(),
        "agent".into(),
        0_i64.into(),
        "agt_retained".into(),
        "/current_task".into(),
        0_i64.into(),
    ];
    test(
        "retained-reference-dropped",
        &|db| {
            edit(
                db,
                "DELETE FROM entity_blob_refs WHERE family='agent' AND entity_key='agt_retained' AND locator='/current_task'",
            )
        },
        vec![Difference::Missing("entity_blob_refs".into(), refs)],
    );
    test(
        "column-definition-changed",
        &|db| {
            edit(
                db,
                "ALTER TABLE context_entries RENAME COLUMN value TO changed_value",
            )
        },
        {
            let mut wanted = vec![
                Difference::Schema("table".into(), "context_entries".into()),
                Difference::Columns("context_entries".into()),
            ];
            let key = vec!["q".into(), 0_i64.into(), "untouched".into()];
            wanted.extend([
                Difference::Value {
                    table: "context_entries".into(),
                    key: key.clone(),
                    column: "changed_value".into(),
                    expected: Cell::Null,
                    found: "foreign value".into(),
                },
                Difference::Value {
                    table: "context_entries".into(),
                    key,
                    column: "value".into(),
                    expected: "foreign value".into(),
                    found: Cell::Null,
                },
            ]);
            wanted
        },
    );
    test(
        "null-to-empty-token-label",
        &|db| {
            edit(
                db,
                "UPDATE identity_tokens SET label='' WHERE id='synthetic-token'",
            )
        },
        vec![Difference::Value {
            table: "identity_tokens".into(),
            key: vec!["synthetic-token".into()],
            column: "label".into(),
            expected: Cell::Null,
            found: "".into(),
        }],
    );
    let typed = destination.temp.path().join("storage-class.db");
    fs::copy(baseline, &typed).expect("copy the baseline for a storage-class control");
    edit(
        &typed,
        "CREATE TABLE storage_class (id TEXT PRIMARY KEY, value); INSERT INTO storage_class VALUES ('one',1)",
    );
    let integer = image(&typed);
    edit(&typed, "UPDATE storage_class SET value='1' WHERE id='one'");
    assert_eq!(
        differences(&integer, &image(&typed)),
        [Difference::Value {
            table: "storage_class".into(),
            key: vec!["one".into()],
            column: "value".into(),
            expected: 1_i64.into(),
            found: "1".into(),
        }],
        "integer and text of the same spelling differ"
    );
    assert_migration_window_control(destination.temp.path());
}

// The current-schema export has no new timestamps. Exercise the signed
// allowance separately on two independent applications of missing steps 012/013.
fn assert_migration_window_control(root: &Path) {
    let older = acquire(&root.join("older"), LockKind::Import);
    let plenty = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    let mut conn = open_connection(&older, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the older synthetic database");
    apply_migrations(&older, &mut conn, &SHIPPED_STEPS[..11], plenty)
        .expect("initialize schema 11");
    drop(conn);
    let before = image(&older.database_path());
    let apply = |name: &str| {
        let copy = acquire(&root.join(name), LockKind::Import);
        fs::copy(older.database_path(), copy.database_path()).expect("copy the same old baseline");
        let mut conn = open_connection(&copy, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open an independent migration copy");
        let mut windows = BTreeMap::new();
        for step in 12..=SHIPPED_STEPS.len() {
            let start = jiff::Timestamp::now().as_millisecond();
            apply_migrations(&copy, &mut conn, &SHIPPED_STEPS[..step], plenty)
                .expect("apply one missing step");
            let end = jiff::Timestamp::now().as_millisecond();
            windows.insert(step as i64, start..=end);
        }
        drop(conn);
        (copy.database_path(), windows)
    };
    let (left, left_windows) = apply("baseline-migration");
    let (right, right_windows) = apply("observed-migration");
    let compare = |path: &Path| {
        let mut expected = image(&left);
        let observed = image(path);
        for (key, row) in &before.tables["schema_migrations"].rows {
            assert_eq!(&expected.tables["schema_migrations"].rows[key], row);
        }
        let mut timing = Vec::new();
        for version in 12..=SCHEMA_VERSION as i64 {
            let key = vec![version.into()];
            let was = expected.held("schema_migrations", &key, "applied_at");
            let Some(row) = observed.tables["schema_migrations"].rows.get(&key) else {
                continue; // The exact comparison reports the missing row.
            };
            let found = &row["applied_at"];
            if matches!(was, Cell::Integer(at) if left_windows[&version].contains(&at))
                && matches!(found, Cell::Integer(at) if right_windows[&version].contains(at))
            {
                expected.set("schema_migrations", &key, "applied_at", found.clone());
            } else {
                timing.push(Difference::MigrationTime {
                    version: key,
                    found: found.clone(),
                });
            }
        }
        timing.extend(differences(&expected, &observed));
        timing
    };
    assert_eq!(
        compare(&right),
        [],
        "measured new times are the only allowed migration variance"
    );
    edit(
        &right,
        "UPDATE schema_migrations SET applied_at=-1 WHERE version=12",
    );
    assert!(
        matches!(compare(&right).as_slice(),
            [Difference::MigrationTime { version, found: Cell::Integer(-1) },
             Difference::Value { table, key, column, found: Cell::Integer(-1), .. }]
            if version == &[Cell::Integer(12)] && table == "schema_migrations"
                && key == version && column == "applied_at"
        ),
        "time outside its measured window must name step 012"
    );
}

#[tokio::test]
async fn a_truncated_or_altered_export_installs_nothing() {
    let export = Export::new().await;
    let bytes = fs::read(&export.archive).expect("read the synthetic product archive");
    let mut tar = tar::Archive::new(bytes.as_slice());
    let hash = BlobHash::of(BLOB).to_string();
    let blob = tar
        .entries()
        .expect("read archive headers")
        .map(|entry| entry.expect("read a synthetic header"))
        .find(|entry| entry.path().expect("a member path").file_name() == Some(OsStr::new(&hash)))
        .expect("find the planted blob member");
    let offset = usize::try_from(blob.raw_file_position()).expect("small fixture archive");
    assert_eq!(&bytes[offset..offset + BLOB.len()], BLOB);
    let mut altered = bytes.clone();
    altered[offset] ^= 1;
    for (case, damaged) in [
        ("truncated", &bytes[..offset + BLOB.len() - 1]),
        ("altered", altered.as_slice()),
    ] {
        let (destination, data) = Destination::new();
        let root_before = files(&destination.root);
        let path = destination.temp.path().join(ARCHIVE);
        fs::write(&path, damaged).expect("write a damaged copy of the product archive");
        let error = destination
            .import(data, &path, |_, _| {
                panic!("{case}: invalid archive reached staging")
            })
            .expect_err("the product archive reader must refuse the damage");
        let refused_damage = if case == "truncated" {
            error.contains("shorter than its payload and manifest")
                || error.contains("packed archive is truncated")
        } else {
            error.contains("differs from the manifest in size or SHA-256")
        };
        assert!(refused_damage, "{case}: {error}");
        let mut remaining = files(&destination.root);
        remaining.remove(Path::new(record::SCRATCH));
        assert_eq!(remaining, root_before, "{case} must not move a member");
        assert!(
            !destination
                .root
                .join(record::SCRATCH)
                .join(record::INPUT)
                .exists()
        );
        assert!(!destination.database().exists());
        assert!(!destination.mapping().exists());
        assert!(!destination.project.join(".orch-project").exists());
    }
}
