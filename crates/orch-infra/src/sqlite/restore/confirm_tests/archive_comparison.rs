//! R115 and G4 at staging level: every row and schema object of a staged copy,
//! before and after the restore transition. Invented data only.
//!
//! The expectation is the backup's own database, migrated on a copy by the
//! shipped steps where it is older, with each allowed change written out by
//! value. No closure, stamp or readback of the product forms it. Nothing here
//! installs a database, so it gives no credit for an installed G4.
use super::*;
use serde_json::{Map, Value};
use std::cell::OnceCell;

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
type Stated = (String, String, i64, Option<String>, i64);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Table {
    /// Each column as `table_xinfo` states it.
    columns: Vec<String>,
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
            "SELECT name,type,\"notnull\",dflt_value,pk FROM pragma_table_xinfo(?1) ORDER BY cid",
        )
        .expect("prepare the column read")
        .query_map([name], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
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
    let mut statement = conn
        .prepare(&format!("SELECT * FROM \"{name}\""))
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
        columns: stated.iter().map(|column| format!("{column:?}")).collect(),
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
const ENDED_AT: &str = "2026-01-01T00:00:00.000Z";

/// Longer than a stored text may be inline, so that it is held by reference.
const LONG: usize = 70_000;

/// What the backup holds beyond [`Fixture::new`]: identities and tokens, stop
/// intents pending and done, and a command of another kind.
const INTENTS: &str = "
    INSERT INTO intents(project_id,id,run_id,kind,payload,created_at,done_at) VALUES
      ('p',1,'run_test1','process.stop','{}',1,NULL),
      ('q',1,'unleased','process.stop','{}',2,NULL),
      ('q',2,'previous','process.stop','{}',3,4),
      ('q',3,NULL,'workspace.remove','{}',5,NULL);
";

/// A backup whose closure of `p` has to drop a retry diagnostic and a run error
/// that are both held by reference.
async fn with_references() -> Fixture {
    let mut fixture = Fixture::adjusted("p", |unit| {
        let record = unit
            .get(EntityKind::Run, "run_test1")?
            .expect("the seeded run");
        let Entity::Run(mut run) = record.entity else {
            panic!("not a run");
        };
        run.error = Some("e".repeat(LONG));
        run.error_kind = Some(AdapterErrorKind::Unknown);
        unit.update(Entity::Run(run), record.revision)?;
        unit.put_retry(&Retry {
            error: "r".repeat(LONG),
            ..retry()
        })
    })
    .await;
    fixture.tamper(ENABLED);
    fixture.tamper(INTENTS);
    fixture
}

/// Stage through the product, and keep what the staged copy held before any
/// change, at the one point where staging shows it.
fn staged_with_copy(fixture: &Fixture, selected: Option<&str>) -> (Staged, Image) {
    let backup = ConfinedDir::open(&fixture.backup).expect("open the synthetic backup");
    let files: Vec<_> = fixture
        .files
        .iter()
        .map(|(name, size, sha256)| Entry {
            name,
            size: *size,
            sha256,
        })
        .collect();
    let pre = Preconditions {
        backup: &backup,
        kind: fixture.kind,
        schema_version: fixture.schema as u32,
        files: &files,
        task_ids_and_workspaces_checked: true,
        no_recorded_process_alive: true,
        confirmed: true,
        space_checked: true,
        generations: Generations {
            replaced_file: 3,
            replaced_database: 7,
            backup: 5,
        },
        project_directory: selected,
    };
    let copy = OnceCell::new();
    let third = |database: &Path| -> Result<()> {
        copy.set(image(database)).expect("one look at the copy");
        Ok(())
    };
    let staged = stage_checked(
        &fixture.data,
        &pre,
        NOW,
        SCRATCH.into(),
        Some(&third),
        &mut |fd| nix::unistd::fsync(fd).map_err(io::Error::from),
        &mut |_, _| Ok(()),
    )
    .expect("stage the synthetic backup");
    let copy = copy.into_inner().expect("staging showed its copy");
    (staged, copy)
}

fn staged_database(fixture: &Fixture) -> PathBuf {
    fixture.root().join(SCRATCH).join("orch.db")
}

/// E3's baseline: the backup's database, brought to this schema on a copy of its
/// own by the shipped migrations where it is older, and never by staging.
fn baseline(fixture: &Fixture) -> Image {
    let snapshot = fixture.backup.join("orch.db");
    if fixture.schema == SCHEMA_VERSION {
        return image(&snapshot);
    }
    let temp = tempfile::tempdir().expect("create the baseline's directory");
    let data = acquire(&temp.path().join("baseline"));
    fs::copy(&snapshot, data.database_path()).expect("copy the older snapshot");
    fs::set_permissions(data.database_path(), PermissionsExt::from_mode(0o600))
        .expect("keep the copy private");
    let plenty = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the baseline");
    apply_migrations(&data, &mut conn, &SHIPPED_STEPS, plenty).expect("migrate the baseline");
    drop(conn);
    image(&data.database_path())
}

/// Each migration records its own clock. Take the staged time of each step that
/// the backup lacked, once it is shown to lie within this test.
fn allow_migration_times(expected: &mut Image, found: &mut Image, from: usize, since: i64) {
    let until = Timestamp::now().as_millisecond();
    for version in from + 1..=SCHEMA_VERSION {
        let key = [Cell::from(version as i64)];
        let stamped = found.held("schema_migrations", &key, "applied_at");
        assert!(
            matches!(stamped, Cell::Integer(at) if (since - 1..=until + 1).contains(&at)),
            "step {version} was recorded at {stamped:?}"
        );
        expected.set("schema_migrations", &key, "applied_at", stamped);
    }
}

/// R100 and R41 on the two leased runs: `p` still owns its run, `q` has moved on.
fn expect_closure(expected: &mut Image) {
    for project in ["p", "q"] {
        expected.remove("leases", &[project.into(), "tsk_test1".into()], 1);

        let run: [Cell; 3] = [project.into(), 0_i64.into(), "run_test1".into()];
        expected.change("runs", &run, "status", "running", CANCELLED);
        expected.change("runs", &run, "finished_at", Cell::Null, NOW);
        expected.set("runs", &run, "error", CLOSED);
        expected.set("runs", &run, "error_form", 0_i64);
        expected.set("runs", &run, "error_sha256", Cell::Null);
        expected.set("runs", &run, "error_bytes", Cell::Null);
        expected.set("runs", &run, "error_kind", Cell::Null);
        expected.advance_revision("runs", &run);

        let detail: [Cell; 4] = [
            project.into(),
            "run".into(),
            0_i64.into(),
            "run_test1".into(),
        ];
        expected.document("entity_details", &detail, |run| {
            run.insert("status".into(), CANCELLED.into());
            run.insert("finished_at".into(), ENDED_AT.into());
            run.insert("error".into(), CLOSED.into());
            run.remove("error_kind");
        });
    }

    let task: [Cell; 2] = ["p".into(), "tsk_test1".into()];
    expected.change("tasks", &task, "status", "in_progress", CANCELLED);
    expected.set("tasks", &task, "updated_at", NOW);
    expected.advance_revision("tasks", &task);
    expected.document("task_details", &task, |task| {
        task.insert("status".into(), CANCELLED.into());
        task.insert("updated_at".into(), ENDED_AT.into());
    });

    let agent: [Cell; 3] = ["p".into(), 0_i64.into(), "agt_test1".into()];
    expected.change("agents", &agent, "status", "running", "idle");
    expected.change("agents", &agent, "current_task", "tsk_test1", Cell::Null);
    expected.set("agents", &agent, "current_task_form", 0_i64);
    expected.set("agents", &agent, "current_task_sha256", Cell::Null);
    expected.set("agents", &agent, "current_task_bytes", Cell::Null);
    expected.advance_revision("agents", &agent);
    let detail: [Cell; 4] = ["p".into(), "agent".into(), 0_i64.into(), "agt_test1".into()];
    expected.document("entity_details", &detail, |agent| {
        agent.insert("status".into(), "idle".into());
        agent.remove("current_task");
    });

    expected.remove("retry_queue", &task, 1);
}

/// The closure of `p` also drops the references of its retry and of its old
/// error. Its prompt and every other reference stay.
fn expect_dropped_references(expected: &mut Image) {
    expected.remove("retry_blob_refs", &["p".into(), "tsk_test1".into()], 1);
    let error: [Cell; 5] = [
        "p".into(),
        "run".into(),
        0_i64.into(),
        "run_test1".into(),
        "/error".into(),
    ];
    expected.remove("entity_blob_refs", &error, 1);
}

/// A new lineage and generation, checked for their shape before the product's
/// random values are taken into the expectation.
fn expect_new_ids(expected: &mut Image, staged: &Staged, generation: Option<(&str, i64)>) {
    let key = [Cell::from("lineage")];
    let Cell::Text(old) = expected.held("daemon_config", &key, "value") else {
        panic!("the backup holds no lineage");
    };
    assert_eq!(staged.lineage.len(), 32);
    assert!(staged.lineage.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_ne!(staged.lineage, old);
    expected.set("daemon_config", &key, "value", staged.lineage.as_str());
    expected.advance_revision("daemon_config", &key);

    assert!(is_generation(&staged.generation), "{}", staged.generation);
    let revision = generation.map_or(1, |(_, revision)| revision + 1);
    expected.setting(
        "generation",
        generation,
        (staged.generation.as_str(), revision),
    );
}

/// The two stops that were pending, by key. A done one and another command stay.
fn expect_stops_completed(expected: &mut Image) {
    for project in ["p", "q"] {
        let key: [Cell; 2] = [project.into(), 1_i64.into()];
        expected.change("intents", &key, "done_at", Cell::Null, NOW);
    }
}

/// The files beside the database: the same ones as the backup's, each blob
/// under the hash of its bytes.
fn assert_same_files(fixture: &Fixture) {
    let files = |root: PathBuf| -> BTreeMap<PathBuf, Vec<u8>> {
        tree(&root)
            .into_iter()
            .map(|(path, (_, bytes))| (path, bytes))
            .filter(|(path, _)| root.join(path).is_file())
            .filter(|(path, _)| path.starts_with("blobs") || path.starts_with("repos"))
            .collect()
    };
    let staged = files(fixture.root().join(SCRATCH));
    assert!(!staged.is_empty(), "the fixture has blobs");
    assert_eq!(staged, files(fixture.backup.clone()));
    for (path, bytes) in staged {
        let name = path.file_name().and_then(|name| name.to_str());
        assert_eq!(name, Some(BlobHash::of(&bytes).to_string().as_str()));
    }
    assert!(names(&fixture.root().join(SCRATCH).join("spool")).is_empty());
}

#[tokio::test]
async fn an_archive_stage_copies_every_row_and_then_changes_only_the_listed_values() {
    let mut fixture = with_references().await;
    fixture.tamper(
        "INSERT INTO daemon_config(key,value,revision)
           VALUES('project-directory','/synthetic/source project',4),('dispatch','on',7)",
    );
    let mut expected = baseline(&fixture);

    let (staged, copy) = staged_with_copy(&fixture, Some(DESTINATION));

    // E2: nothing is changed by the copy itself.
    assert_eq!(differences(&expected, &copy), Vec::<Difference>::new());
    // E3: the closure, its retry and its two references, then the stamp.
    expect_closure(&mut expected);
    expect_dropped_references(&mut expected);
    expect_new_ids(&mut expected, &staged, None);
    expected.setting(
        "project-directory",
        Some(("/synthetic/source project", 4)),
        (DESTINATION, 5),
    );
    expected.setting("dispatch", Some(("on", 7)), ("off", 8));
    expected.setting("dispatch-reason", None, ("restore", 1));
    expect_stops_completed(&mut expected);
    let found = image(&staged_database(&fixture));
    assert_eq!(differences(&expected, &found), Vec::<Difference>::new());
    assert_generation(&fixture, &staged);
    assert_same_files(&fixture);
}

#[tokio::test]
async fn an_archive_stage_inserts_an_absent_directory_and_switch_and_replaces_a_generation() {
    let mut fixture = with_references().await;
    fixture.tamper(
        "INSERT INTO daemon_config(key,value,revision)
           VALUES('generation','synthetic-generation',5)",
    );
    let mut expected = baseline(&fixture);

    let (staged, copy) = staged_with_copy(&fixture, Some(DESTINATION));

    assert_eq!(differences(&expected, &copy), Vec::<Difference>::new());
    expect_closure(&mut expected);
    expect_dropped_references(&mut expected);
    expect_new_ids(&mut expected, &staged, Some(("synthetic-generation", 5)));
    expected.setting("project-directory", None, (DESTINATION, 1));
    expected.setting("dispatch", None, ("off", 1));
    expected.setting("dispatch-reason", None, ("restore", 1));
    expect_stops_completed(&mut expected);
    let found = image(&staged_database(&fixture));
    assert_eq!(differences(&expected, &found), Vec::<Difference>::new());
}

#[tokio::test]
async fn a_plain_stage_keeps_the_recorded_directory() {
    let mut fixture = with_references().await;
    fixture.tamper(
        "INSERT INTO daemon_config(key,value,revision)
           VALUES('project-directory','/synthetic/source project',4),('dispatch','off',3)",
    );
    let mut expected = baseline(&fixture);

    let (staged, _) = staged_with_copy(&fixture, None);

    expect_closure(&mut expected);
    expect_dropped_references(&mut expected);
    expect_new_ids(&mut expected, &staged, None);
    // The switch was off and the directory is not the plain restore's to set.
    // The restore still records why the switch is off.
    expected.setting("dispatch-reason", None, ("restore", 1));
    expect_stops_completed(&mut expected);
    let found = image(&staged_database(&fixture));
    assert_eq!(differences(&expected, &found), Vec::<Difference>::new());
}

#[tokio::test]
async fn an_older_backup_is_compared_against_its_own_migrated_copy() {
    for (version, kind) in [(7, Kind::DatabaseOnly), (10, Kind::Full)] {
        let since = Timestamp::now().as_millisecond();
        let old = older(version);
        let mut fixture = Fixture::older(&old, version, kind).await;
        fixture.tamper(ENABLED);
        fixture.tamper(INTENTS);
        fixture.tamper("INSERT INTO daemon_config(key,value,revision) VALUES('dispatch','on',7)");
        let snapshot = image(&fixture.backup.join("orch.db"));
        let mut expected = baseline(&fixture);

        let (staged, copy) = staged_with_copy(&fixture, Some(DESTINATION));

        assert_eq!(differences(&snapshot, &copy), Vec::<Difference>::new());
        let mut found = image(&staged_database(&fixture));
        assert_eq!(found.version, SCHEMA_VERSION as i64, "from {version}");
        allow_migration_times(&mut expected, &mut found, version, since);
        expect_closure(&mut expected);
        expect_new_ids(&mut expected, &staged, None);
        expected.setting("project-directory", None, (DESTINATION, 1));
        // The migration itself turned the switch off, in the baseline too.
        expected.setting("dispatch", Some(("off", 8)), ("off", 8));
        expected.setting("dispatch-reason", None, ("restore", 1));
        expect_stops_completed(&mut expected);
        assert_eq!(
            differences(&expected, &found),
            Vec::<Difference>::new(),
            "from {version}"
        );
    }
}

/// Apply `change` to a copy of the staged database and report how the copy then
/// differs from the staged one.
fn drift(staged: &Path, found: &Image, change: &str) -> Vec<Difference> {
    let temp = tempfile::tempdir().expect("create a directory for the drifted copy");
    let copy = temp.path().join("drifted.db");
    fs::copy(staged, &copy).expect("copy the staged database");
    let conn = Connection::open(&copy).expect("open the drifted copy");
    conn.execute_batch(change).expect("write the drift");
    conn.close().expect("close the drifted copy");
    differences(found, &image(&copy))
}

fn value(table: &str, key: &[Cell], column: &str, expected: Cell, found: Cell) -> Difference {
    Difference::Value {
        table: table.into(),
        key: key.to_vec(),
        column: column.into(),
        expected,
        found,
    }
}

#[tokio::test]
async fn identity_token_and_transition_drift_in_staged_output_is_each_reported() {
    let mut fixture = with_references().await;
    fixture.tamper(
        "INSERT INTO daemon_config(key,value,revision)
           VALUES('project-directory','/synthetic/source project',4)",
    );
    staged_with_copy(&fixture, Some(DESTINATION));
    let staged = staged_database(&fixture);
    let found = image(&staged);
    let [off, revoked, kept, later] =
        ["off", "tkn_revoked", "tkn_kept", "tkn_later"].map(Cell::from);
    let cases = [
        (
            "UPDATE identities SET enabled=1 WHERE id='off'",
            value(
                "identities",
                std::slice::from_ref(&off),
                "enabled",
                0_i64.into(),
                1_i64.into(),
            ),
        ),
        (
            "UPDATE identities SET disabled_at=NULL WHERE id='off'",
            value(
                "identities",
                std::slice::from_ref(&off),
                "disabled_at",
                1_i64.into(),
                Cell::Null,
            ),
        ),
        (
            "INSERT INTO identities(id,kind,name,created_at,revision)
               VALUES('added','service','Added',0,1)",
            Difference::Extra("identities".into(), vec!["added".into()]),
        ),
        (
            "UPDATE identity_tokens SET revoked_at=NULL WHERE id='tkn_revoked'",
            value(
                "identity_tokens",
                &[revoked],
                "revoked_at",
                7_i64.into(),
                Cell::Null,
            ),
        ),
        (
            "UPDATE identity_tokens SET token_sha256='hash-other' WHERE id='tkn_kept'",
            value(
                "identity_tokens",
                &[kept],
                "token_sha256",
                "hash-kept".into(),
                "hash-other".into(),
            ),
        ),
        (
            "UPDATE identity_tokens SET label='' WHERE id='tkn_later'",
            value(
                "identity_tokens",
                std::slice::from_ref(&later),
                "label",
                Cell::Null,
                "".into(),
            ),
        ),
        (
            "DELETE FROM identity_tokens WHERE id='tkn_later'",
            Difference::Missing("identity_tokens".into(), vec![later]),
        ),
        (
            "UPDATE daemon_config SET value='on' WHERE key='dispatch'",
            value(
                "daemon_config",
                &["dispatch".into()],
                "value",
                "off".into(),
                "on".into(),
            ),
        ),
        (
            "UPDATE daemon_config SET value=value || '/' WHERE key='project-directory'",
            value(
                "daemon_config",
                &["project-directory".into()],
                "value",
                DESTINATION.into(),
                "/synthetic/owner's project/".into(),
            ),
        ),
        (
            "UPDATE intents SET done_at=NULL WHERE project_id='p' AND id=1",
            value(
                "intents",
                &["p".into(), 1_i64.into()],
                "done_at",
                NOW.into(),
                Cell::Null,
            ),
        ),
        (
            "DELETE FROM retry_queue WHERE project_id='q'",
            Difference::Missing("retry_queue".into(), vec!["q".into(), "tsk_test1".into()]),
        ),
        (
            "DROP INDEX identity_tokens_live",
            Difference::Schema("index".into(), "identity_tokens_live".into()),
        ),
        (
            "PRAGMA user_version=12",
            Difference::Version(SCHEMA_VERSION as i64, 12),
        ),
    ];
    for (change, reported) in cases {
        assert_eq!(drift(&staged, &found, change), [reported], "{change}");
    }
}

#[test]
fn values_that_differ_only_in_storage_class_are_reported_in_both_directions() {
    let temp = tempfile::tempdir().expect("create a directory for two databases");
    let [left, right] = [
        (
            "left.db",
            "INSERT INTO loose VALUES (1,1),(2,NULL),(3,1),(4,'1'),(5,0)",
        ),
        (
            "right.db",
            "INSERT INTO loose VALUES (1,'1'),(2,''),(3,1.0),(4,x'31'),(6,0)",
        ),
    ]
    .map(|(name, rows)| {
        let path = temp.path().join(name);
        let conn = Connection::open(&path).expect("create a database");
        conn.execute_batch("CREATE TABLE loose(id INTEGER PRIMARY KEY, v ANY) STRICT")
            .expect("create the table");
        conn.execute_batch(rows).expect("write the rows");
        conn.close().expect("close the database");
        image(&path)
    });
    let changed =
        |id: i64, expected: Cell, found: Cell| value("loose", &[id.into()], "v", expected, found);

    assert_eq!(
        differences(&left, &right),
        [
            changed(1, 1_i64.into(), "1".into()),
            changed(2, Cell::Null, "".into()),
            changed(3, 1_i64.into(), Cell::Real(1.0_f64.to_bits())),
            changed(4, "1".into(), Cell::Blob(b"1".to_vec())),
            Difference::Missing("loose".into(), vec![5_i64.into()]),
            Difference::Extra("loose".into(), vec![6_i64.into()]),
        ]
    );
}
