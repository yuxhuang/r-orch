//! R74 and R130 on a real database of invented rows.

use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use orch_core::store::{Caller, ConfigEntry, Entity, Lane, Principal, Storage, StorageExt};
use rusqlite::{OpenFlags, limits::Limit};
use tokio::sync::oneshot;

use super::{
    MAX_ROWS, MAX_STATEMENT_BYTES, QueryCell, QueryError, QuerySink, StatementRefusal, confine,
    views::{VIEWS, WITHHELD},
};
use crate::data_dir::DataDir;
use crate::sqlite::{ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection};

#[derive(Debug, Clone, PartialEq)]
enum Cell {
    Integer(i64),
    Real(f64),
    Text(String),
    Null,
    Blob,
}

fn text(value: &str) -> Cell {
    Cell::Text(value.into())
}

#[derive(Debug, Default)]
struct Taken {
    columns: Vec<String>,
    rows: Vec<Vec<Cell>>,
    /// The number of rows after which the sink refuses.
    room: Option<usize>,
}

impl QuerySink for Taken {
    type Error = &'static str;

    fn columns(&mut self, names: &[&str]) -> Result<(), Self::Error> {
        self.columns = names.iter().map(|name| (*name).to_owned()).collect();
        Ok(())
    }

    fn row(&mut self, values: &[QueryCell<'_>]) -> Result<(), Self::Error> {
        if self.room == Some(self.rows.len()) {
            return Err("no room");
        }
        self.rows.push(
            values
                .iter()
                .map(|value| match *value {
                    QueryCell::Integer(value) => Cell::Integer(value),
                    QueryCell::Real(value) => Cell::Real(value),
                    QueryCell::Text(value) => Cell::Text(String::from_utf8_lossy(value).into()),
                    QueryCell::Null => Cell::Null,
                    QueryCell::Blob => Cell::Blob,
                })
                .collect(),
        );
        Ok(())
    }
}

struct Fixture {
    storage: SqliteStorage,
    data: Arc<DataDir>,
    _root: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self::with(StorageOptions::default())
    }

    fn with(options: StorageOptions) -> Self {
        let (root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        Self {
            storage,
            data,
            _root: root,
        }
    }

    fn path(&self) -> PathBuf {
        self.data.database_path()
    }

    async fn create(&self, entity: Entity) {
        self.storage
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.create(entity)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn tasks(&self, count: usize) {
        for index in 0..count {
            self.create(task(&format!("tsk_{index:02}"))).await;
        }
    }

    async fn ask_until(
        &self,
        statement: &str,
        limit: Option<u32>,
        deadline: Instant,
    ) -> Result<Taken, QueryError<&'static str>> {
        self.storage
            .query(
                owner(),
                "p",
                statement.to_owned(),
                limit,
                deadline,
                Taken::default(),
            )
            .await
    }

    async fn ask(&self, statement: &str) -> Result<Taken, QueryError<&'static str>> {
        self.ask_until(statement, None, Instant::now() + Duration::from_secs(30))
            .await
    }

    async fn rows(&self, statement: &str) -> Vec<Vec<Cell>> {
        match self.ask(statement).await {
            Ok(taken) => taken.rows,
            Err(error) => panic!("{statement}: {error:?}"),
        }
    }

    #[track_caller]
    fn refuses(
        &self,
        statement: &str,
        expected: StatementRefusal,
    ) -> impl Future<Output = ()> + use<'_> {
        let statement = statement.to_owned();
        let caller = std::panic::Location::caller();
        async move {
            match self.ask(&statement).await {
                Err(QueryError::Refused(refusal)) => {
                    assert_eq!(refusal, expected, "{statement} at {caller}");
                }
                other => panic!("{statement} at {caller}: {other:?}"),
            }
        }
    }
}

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn task(id: &str) -> Entity {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    task.title = format!("title of {id}");
    Entity::Task(Box::new(task))
}

fn config(key: &str, value: &str) -> Entity {
    Entity::Config(ConfigEntry {
        key: key.into(),
        value: value.into(),
    })
}

/// What a direct read of the file finds, outside every rule of a query.
fn raw(path: &std::path::Path, statement: &str) -> Vec<String> {
    let connection =
        rusqlite::Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut statement = connection.prepare(statement).unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[tokio::test]
async fn reads_through_a_view() {
    let fixture = Fixture::new();
    fixture.tasks(2).await;

    let taken = fixture
        .ask("SELECT id, title, priority, goal_id, 0.5 AS half FROM diag_tasks ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        taken.columns,
        ["id", "title", "priority", "goal_id", "half"]
    );
    assert_eq!(taken.rows.len(), 2);
    assert_eq!(taken.rows[0][0], text("tsk_00"));
    assert_eq!(taken.rows[0][1], text("title of tsk_00"));
    assert!(matches!(taken.rows[0][2], Cell::Integer(_)));
    assert_eq!(taken.rows[0][3], Cell::Null);
    assert_eq!(taken.rows[0][4], Cell::Real(0.5));

    let two = vec![vec![Cell::Integer(2)]];
    for statement in [
        "SELECT count(*) FROM diag_tasks",
        "SELECT count(id) FROM temp.diag_tasks",
        "SELECT count(*) FROM (SELECT id FROM diag_tasks)",
        "SELECT count(*) FROM (SELECT * FROM diag_tasks ORDER BY id LIMIT 5)",
        "WITH found AS (SELECT id FROM diag_tasks) SELECT count(id) FROM found",
        "SELECT (SELECT count(*) FROM diag_tasks)",
        "SELECT count(*) FROM diag_tasks a JOIN diag_task_details d ON d.task_id = a.id",
        "SELECT count(*) FROM diag_tasks WHERE id IN (SELECT task_id FROM diag_task_details)",
        // A source that no column is read from is named as the statement typed it.
        "SELECT count(*) FROM diag_goals RIGHT JOIN DIAG_TASKS ON 0",
    ] {
        assert_eq!(fixture.rows(statement).await, two, "{statement}");
    }
    assert_eq!(
        fixture.rows("SELECT count(*) FROM diag_goals").await,
        [[Cell::Integer(0)]]
    );
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn a_table_read_directly_is_refused() {
    let fixture = Fixture::new();
    fixture.tasks(1).await;
    for statement in [
        "SELECT * FROM tasks",
        "SELECT id FROM main.tasks",
        "SELECT count(*) FROM tasks",
        "SELECT count(*) FROM main.tasks",
        "SELECT 1 FROM tasks",
        "SELECT (SELECT title FROM tasks)",
        "SELECT * FROM (SELECT id FROM tasks)",
        "SELECT id FROM diag_tasks WHERE id IN (SELECT id FROM tasks)",
        "SELECT id FROM diag_tasks WHERE EXISTS (SELECT 1 FROM tasks)",
        "WITH c AS (SELECT id FROM tasks) SELECT * FROM c",
        "SELECT id FROM diag_tasks UNION ALL SELECT id FROM tasks",
    ] {
        fixture
            .refuses(statement, StatementRefusal::NotPermitted)
            .await;
    }
    fixture.storage.close().await.unwrap();
}

/// SQLite names the common table expression as what reads, as it names a view.
#[tokio::test]
async fn a_name_that_looks_like_a_view_reads_nothing_more() {
    let fixture = Fixture::new();
    fixture.tasks(1).await;
    fixture.create(config("legacy.config", "kept-back")).await;
    for statement in [
        "WITH diag_tasks AS (SELECT id FROM tasks) SELECT * FROM diag_tasks",
        "WITH diag_project_config AS (SELECT key, value FROM project_config) \
         SELECT * FROM diag_project_config",
        "WITH diag_entity_details AS (SELECT detail FROM main.entity_details) \
         SELECT * FROM diag_entity_details",
        "WITH diag_tasks AS (SELECT token_sha256 FROM identity_tokens) SELECT * FROM diag_tasks",
        "WITH diag_tasks AS (SELECT value FROM daemon_config) SELECT * FROM diag_tasks",
        "SELECT * FROM (SELECT value FROM project_config) AS diag_project_config",
        // Nor does a look-alike in another case.
        "WITH DIAG_TASKS AS (SELECT id FROM tasks) SELECT count(*) FROM DIAG_TASKS",
    ] {
        fixture
            .refuses(statement, StatementRefusal::NotPermitted)
            .await;
    }
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn withheld_tables_and_schema_tables_are_refused() {
    let fixture = Fixture::new();
    for table in WITHHELD {
        fixture
            .refuses(
                &format!("SELECT * FROM {table}"),
                StatementRefusal::NotPermitted,
            )
            .await;
        fixture
            .refuses(
                &format!("SELECT * FROM diag_{table}"),
                StatementRefusal::InvalidStatement,
            )
            .await;
    }
    for statement in [
        "SELECT * FROM sqlite_schema",
        "SELECT * FROM sqlite_master",
        "SELECT count(*) FROM sqlite_schema",
        "SELECT * FROM sqlite_temp_schema",
        "SELECT sql FROM temp.sqlite_master",
        "SELECT * FROM sqlite_sequence",
        "SELECT * FROM pragma_table_list",
        "SELECT * FROM pragma_table_info('identities')",
        "SELECT * FROM pragma_database_list",
        "SELECT * FROM dbstat",
        "SELECT * FROM json_each('[1]')",
    ] {
        fixture
            .refuses(statement, StatementRefusal::NotPermitted)
            .await;
    }
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn attach_pragma_ddl_dml_and_a_second_statement_are_refused() {
    use StatementRefusal::{InvalidStatement, NotOneStatement, NotPermitted};
    let fixture = Fixture::new();
    fixture.tasks(1).await;
    let stored = || {
        (
            raw(&fixture.path(), "SELECT title FROM tasks"),
            raw(
                &fixture.path(),
                "SELECT type || ' ' || name FROM sqlite_schema ORDER BY 1",
            ),
        )
    };
    let before = stored();
    let outside = fixture.data.database_path().with_file_name("copy.db");
    let into = format!("VACUUM INTO '{}'", outside.display());
    let attach = format!("ATTACH '{}' AS other", outside.display());

    for (statement, expected) in [
        (attach.as_str(), NotPermitted),
        ("ATTACH ':memory:' AS other", NotPermitted),
        ("DETACH temp", NotPermitted),
        ("PRAGMA user_version", NotPermitted),
        ("PRAGMA table_info(tasks)", NotPermitted),
        ("PRAGMA query_only = 0", NotPermitted),
        ("PRAGMA main.wal_checkpoint(TRUNCATE)", NotPermitted),
        ("CREATE TABLE x(y)", NotPermitted),
        ("CREATE TEMP TABLE x(y)", NotPermitted),
        ("CREATE TEMP VIEW x AS SELECT 1", NotPermitted),
        ("DROP VIEW diag_tasks", NotPermitted),
        ("DROP TABLE tasks", NotPermitted),
        ("ALTER TABLE tasks ADD x", NotPermitted),
        ("INSERT INTO tasks(id) VALUES('x')", NotPermitted),
        ("UPDATE tasks SET title = 'x'", NotPermitted),
        ("DELETE FROM tasks", NotPermitted),
        // SQLite finds that a view cannot be changed before it asks about an
        // update or a delete, and after it asks about an insert.
        ("INSERT INTO diag_tasks(id) VALUES('x')", NotPermitted),
        ("UPDATE diag_tasks SET title = 'x'", InvalidStatement),
        ("DELETE FROM diag_tasks", InvalidStatement),
        ("BEGIN", NotPermitted),
        ("COMMIT", NotPermitted),
        ("ROLLBACK", NotPermitted),
        ("SAVEPOINT s", NotPermitted),
        ("RELEASE s", NotPermitted),
        ("REINDEX", NotPermitted),
        ("ANALYZE", NotPermitted),
        ("VACUUM", NotPermitted),
        (into.as_str(), NotPermitted),
        ("EXPLAIN SELECT id FROM diag_tasks", NotPermitted),
        ("EXPLAIN QUERY PLAN SELECT id FROM diag_tasks", NotPermitted),
        ("", NotPermitted),
        ("-- nothing", NotPermitted),
        ("SELECT 1; SELECT 2", NotOneStatement),
        ("SELECT 1; DELETE FROM tasks", NotPermitted),
        ("SELECT 1\0; DELETE FROM tasks", InvalidStatement),
        ("SELECT ?1", InvalidStatement),
    ] {
        fixture.refuses(statement, expected).await;
    }
    // A statement may end in a semicolon and a comment.
    assert_eq!(
        fixture.rows("SELECT 1; -- done").await,
        [[Cell::Integer(1)]]
    );

    assert_eq!(stored(), before);
    assert!(!outside.exists());
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn a_function_outside_the_list_is_refused() {
    let fixture = Fixture::new();
    fixture.tasks(1).await;
    for expression in [
        "count(id)",
        "sum(priority)",
        "total(priority)",
        "avg(priority)",
        "min(priority)",
        "max(priority)",
        "group_concat(id)",
        "length(id)",
        "substr(id, 1, 2)",
        "instr(id, 's')",
        "lower(id)",
        "upper(id)",
        "trim(id)",
        "ltrim(id)",
        "rtrim(id)",
        "replace(id, 't', 'u')",
        "coalesce(goal_id, id)",
        "ifnull(goal_id, id)",
        "nullif(id, 'x')",
        "abs(priority)",
        "round(priority)",
        "typeof(priority)",
        "hex(id)",
        "quote(id)",
        "id LIKE 'tsk%'",
        "like('tsk%', id)",
        "id GLOB 'tsk*'",
        "date(created_at / 1000, 'unixepoch')",
        "time(created_at / 1000, 'unixepoch')",
        "datetime(created_at / 1000, 'unixepoch')",
        "julianday('2026-01-01')",
        "strftime('%Y', '2026-01-01')",
        "unixepoch('2026-01-01')",
        "json_extract('{\"a\":1}', '$.a')",
        "json_type('[1]')",
        "json_array_length('[1]')",
        "json_valid(id)",
        "row_number() OVER (ORDER BY id)",
        "rank() OVER (ORDER BY id)",
        "lag(id) OVER (ORDER BY id)",
        "lead(id) OVER (ORDER BY id)",
    ] {
        let statement = format!("SELECT {expression} FROM diag_tasks");
        assert_eq!(fixture.rows(&statement).await.len(), 1, "{statement}");
    }
    for expression in [
        "randomblob(4)",
        "zeroblob(4)",
        "load_extension('x')",
        "printf('%d', 1)",
        "format('%d', 1)",
        "sqlite_version()",
        "current_timestamp",
        "iif(1, 2, 3)",
        "json('[1]')",
        "'{\"a\":1}' ->> '$.a'",
        "char(65)",
        "unicode('a')",
        "changes()",
        "random()",
        "dense_rank() OVER ()",
    ] {
        fixture
            .refuses(
                &format!("SELECT {expression}"),
                StatementRefusal::NotPermitted,
            )
            .await;
    }
    fixture
        .refuses(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT i FROM n",
            StatementRefusal::NotPermitted,
        )
        .await;
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn stops_at_its_statement_row_byte_and_time_limits() {
    use StatementRefusal::{InvalidLimit, InvalidStatement, RowLimit, Timeout, ValueTooLarge};
    let fixture = Fixture::new();
    fixture.tasks(10).await;
    let soon = || Instant::now() + Duration::from_secs(30);

    // Statement bytes.
    let longest = format!(
        "SELECT 1 --{}",
        "x".repeat(MAX_STATEMENT_BYTES - "SELECT 1 --".len())
    );
    assert_eq!(longest.len(), 16 * 1024);
    assert_eq!(fixture.rows(&longest).await.len(), 1);
    fixture
        .refuses(&format!("{longest}x"), StatementRefusal::StatementTooLong)
        .await;

    // Rows: a thousand where none is asked for, and never a cut result.
    let thousand = "SELECT a.id FROM diag_tasks a, diag_tasks b, diag_tasks c";
    assert_eq!(fixture.rows(thousand).await.len(), 1_000);
    fixture
        .refuses(&format!("{thousand} UNION ALL SELECT 'x'"), RowLimit)
        .await;
    let most = "SELECT a.id FROM diag_tasks a, diag_tasks b, diag_tasks c, diag_tasks d, \
                diag_tasks e";
    let all = fixture
        .ask_until(most, Some(MAX_ROWS), soon())
        .await
        .unwrap();
    assert_eq!(all.rows.len(), 100_000);
    for (statement, limit, expected) in [
        (
            format!("{most} UNION ALL SELECT 'x'"),
            Some(MAX_ROWS),
            RowLimit,
        ),
        (thousand.to_owned(), Some(999), RowLimit),
        ("SELECT 1".to_owned(), Some(0), InvalidLimit),
        ("SELECT 1".to_owned(), Some(MAX_ROWS + 1), InvalidLimit),
    ] {
        assert!(
            matches!(
                fixture.ask_until(&statement, limit, soon()).await,
                Err(QueryError::Refused(found)) if found == expected
            ),
            "{statement} {limit:?}"
        );
    }

    // One string of a mebibyte, and no longer one.
    let mut mebibyte = "'aaaaaaaaaaaaaaaa'".to_owned();
    for _ in 0..4 {
        mebibyte = format!("replace({mebibyte}, 'a', 'aaaaaaaaaaaaaaaa')");
    }
    assert_eq!(
        fixture.rows(&format!("SELECT length({mebibyte})")).await,
        [[Cell::Integer(1 << 20)]]
    );
    fixture
        .refuses(&format!("SELECT {mebibyte} || 'a'"), ValueTooLarge)
        .await;
    fixture
        .refuses("SELECT abs(-9223372036854775807 - 1)", InvalidStatement)
        .await;

    // Time: the caller's deadline, and five seconds whatever it says.
    let endless = "SELECT count(a.id) FROM diag_tasks a, diag_tasks b, diag_tasks c, \
                   diag_tasks d, diag_tasks e, diag_tasks f, diag_tasks g, diag_tasks h, \
                   diag_tasks i, diag_tasks j";
    for (deadline, least, most) in [
        (Duration::from_millis(100), 100, 4_000),
        (Duration::from_secs(3_600), 5_000, 20_000),
    ] {
        let started = Instant::now();
        let ran = fixture
            .ask_until(endless, None, Instant::now() + deadline)
            .await;
        let took = started.elapsed();
        assert!(matches!(ran, Err(QueryError::Refused(Timeout))), "{ran:?}");
        assert!(took >= Duration::from_millis(least), "{took:?}");
        assert!(took < Duration::from_millis(most), "{took:?}");
    }
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn each_run_time_limit_is_set_on_the_connection() {
    let fixture = Fixture::new();
    let mut connection =
        open_connection(&fixture.data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let connection = connection.for_migration();
    confine(connection).unwrap();
    for (limit, expected) in [
        (Limit::SQLITE_LIMIT_LENGTH, 1 << 20),
        (Limit::SQLITE_LIMIT_SQL_LENGTH, 16 * 1024),
        (Limit::SQLITE_LIMIT_EXPR_DEPTH, 64),
        (Limit::SQLITE_LIMIT_COMPOUND_SELECT, 8),
        (Limit::SQLITE_LIMIT_FUNCTION_ARG, 8),
        (Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 1_000),
        (Limit::SQLITE_LIMIT_ATTACHED, 0),
    ] {
        assert_eq!(connection.limit(limit).unwrap(), expected, "{limit:?}");
    }

    let terms = |count: usize| format!("SELECT {}", vec!["1"; count].join(" + "));
    let selects = |count: usize| vec!["SELECT 1"; count].join(" UNION ALL ");
    let arguments = |count: usize| format!("SELECT coalesce({})", vec!["1"; count].join(", "));
    let pattern = |bytes: usize| format!("SELECT 'a' LIKE '{}'", "a".repeat(bytes));
    for (at, over) in [
        (terms(64), terms(65)),
        (selects(8), selects(9)),
        (arguments(8), arguments(9)),
        (pattern(1_000), pattern(1_001)),
    ] {
        assert!(!fixture.rows(&at).await.is_empty(), "{at}");
        fixture
            .refuses(&over, StatementRefusal::InvalidStatement)
            .await;
    }
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn the_query_connection_is_not_the_writer_or_the_pool() {
    let fixture = Fixture::with(StorageOptions {
        read_connections: 1,
        ..Default::default()
    });
    fixture.tasks(1).await;
    // The only pooled connection is taken, and the writer is inside a change.
    let pooled = fixture.storage.read(owner()).await.unwrap();
    let (entered, inside) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let writer = fixture.storage.clone();
    let write = tokio::spawn(async move {
        writer
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.create(task("tsk_uncommitted"))?;
                entered.send(()).unwrap();
                released.recv().unwrap();
                Ok(())
            })
            .await
    });
    tokio::task::spawn_blocking(move || inside.recv().unwrap())
        .await
        .unwrap();

    let during = fixture.rows("SELECT id FROM diag_tasks").await;

    release.send(()).unwrap();
    write.await.unwrap().unwrap();
    drop(pooled);
    assert_eq!(during, [[text("tsk_00")]]);
    assert_eq!(
        fixture.rows("SELECT count(*) FROM diag_tasks").await,
        [[Cell::Integer(2)]]
    );
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn every_view_column_is_listed_and_no_secret_column_is() {
    let fixture = Fixture::new();
    // As shipped, the job table is not there and neither is its view.
    fixture
        .refuses(
            "SELECT * FROM diag_maintenance_jobs",
            StatementRefusal::InvalidStatement,
        )
        .await;
    rusqlite::Connection::open(fixture.path())
        .unwrap()
        .execute_batch(crate::sqlite::migrations::MAINTENANCE_JOBS_FIXTURE)
        .unwrap();

    let tables = raw(
        &fixture.path(),
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    );
    for table in &tables {
        let viewed = VIEWS.iter().filter(|view| view.table == table).count();
        let withheld = WITHHELD.iter().filter(|name| *name == table).count();
        assert_eq!(viewed + withheld, 1, "{table} is listed once");
    }
    assert_eq!(VIEWS.len() + WITHHELD.len(), tables.len());
    for table in [
        "identities",
        "identity_tokens",
        "daemon_config",
        "request_keys",
    ] {
        assert!(WITHHELD.contains(&table), "{table}");
    }

    for view in VIEWS {
        assert_eq!(view.name, format!("diag_{}", view.table));
        // Counting takes no column, and reads through the view all the same.
        for statement in [
            format!("SELECT count(*) FROM {}", view.name),
            format!("SELECT 1 FROM {} LIMIT 1", view.name),
        ] {
            fixture.rows(&statement).await;
        }
        fixture
            .refuses(
                &format!("SELECT count(*) FROM main.{}", view.table),
                StatementRefusal::NotPermitted,
            )
            .await;
        let mut columns = raw(
            &fixture.path(),
            &format!("SELECT name FROM pragma_table_info('{}')", view.table),
        );
        if view.table == "blobs" {
            columns.retain(|name| ["project_id", "sha256", "size"].contains(&name.as_str()));
        }
        // "Schema for 1.1", T22: a record's detail is in neither detail view.
        if ["task_details", "entity_details"].contains(&view.table) {
            columns.retain(|name| name != "detail");
        }
        assert_eq!(view.columns, columns, "{}", view.table);
        let taken = fixture
            .ask(&format!("SELECT * FROM {}", view.name))
            .await
            .unwrap();
        assert_eq!(taken.columns, columns, "{}", view.name);
    }
    fixture
        .refuses(
            "SELECT storage_location FROM diag_blobs",
            StatementRefusal::InvalidStatement,
        )
        .await;
    fixture.storage.close().await.unwrap();
}

#[tokio::test]
async fn the_value_of_legacy_config_is_in_no_view() {
    const KEPT_BACK: &str = "synthetic-value-kept-back";
    let fixture = Fixture::new();
    fixture.create(config("legacy.config", KEPT_BACK)).await;
    fixture
        .create(config("synthetic.shown", "synthetic-shown"))
        .await;
    // It is stored twice, so there is something to keep back.
    for statement in [
        "SELECT value FROM project_config WHERE key = 'legacy.config'",
        "SELECT detail FROM entity_details WHERE entity_key = 'legacy.config'",
    ] {
        let stored = raw(&fixture.path(), statement);
        assert!(stored[0].contains(KEPT_BACK), "{statement}: {stored:?}");
    }

    let mut shown = false;
    for view in VIEWS {
        if view.table == "maintenance_jobs" {
            continue;
        }
        for row in fixture.rows(&format!("SELECT * FROM {}", view.name)).await {
            for cell in row {
                if let Cell::Text(value) = cell {
                    assert!(!value.contains(KEPT_BACK), "{}", view.name);
                    shown |= value.contains("synthetic-shown");
                }
            }
        }
    }
    assert!(shown, "the other value is read");

    let nothing = [Cell::Null, Cell::Null, Cell::Null];
    assert_eq!(
        fixture
            .rows(
                "SELECT value, value_sha256, value_bytes FROM diag_project_config \
                 WHERE key = 'legacy.config'"
            )
            .await,
        [nothing.to_vec()]
    );
    assert_eq!(
        fixture
            .rows(
                "SELECT detail_sha256, detail_bytes FROM diag_entity_details \
                 WHERE entity_key = 'legacy.config'"
            )
            .await,
        [nothing[..2].to_vec()]
    );
    // A condition sees what the view shows, so it cannot ask after the value.
    assert_eq!(
        fixture
            .rows("SELECT count(*) FROM diag_project_config WHERE value LIKE '%kept-back%'")
            .await,
        [[Cell::Integer(0)]]
    );
    fixture
        .refuses(
            "SELECT detail FROM diag_entity_details",
            StatementRefusal::InvalidStatement,
        )
        .await;
    fixture.storage.close().await.unwrap();
}

/// A value over 64 KiB is a blob, and the row that names the blob would give the
/// hash and the length of the value.
#[tokio::test]
async fn a_value_of_legacy_config_kept_as_a_blob_is_not_named_with_it() {
    let fixture = Fixture::new();
    fixture
        .create(config("legacy.config", &"kept-back ".repeat(10_000)))
        .await;

    let named = fixture
        .rows(
            "SELECT sha256, size FROM diag_entity_blob_refs \
             WHERE family = 'config' AND entity_key = 'legacy.config'",
        )
        .await;

    assert!(!named.is_empty(), "the value is a blob");
    assert!(
        named.iter().all(|row| *row == [Cell::Null, Cell::Null]),
        "{named:?}"
    );
    fixture.storage.close().await.unwrap();
}

/// A closed storage answers every access with a storage error, so a call that is
/// refused as the wrong caller asked it for nothing.
#[tokio::test]
async fn only_the_owner_of_the_served_project_reaches_the_database() {
    let fixture = Fixture::new();
    fixture.storage.close().await.unwrap();
    let worker = Principal::Worker {
        identity: "local_worker".into(),
    };
    for (caller, admitted) in [
        (
            Caller {
                principal: worker,
                ..owner()
            },
            "p",
        ),
        (owner(), "other"),
    ] {
        let refused = fixture
            .storage
            .query(
                caller,
                admitted,
                "SELECT 1".into(),
                None,
                Instant::now() + Duration::from_secs(5),
                Taken::default(),
            )
            .await;
        assert!(
            matches!(
                refused,
                Err(QueryError::Storage(
                    orch_core::store::StoreError::Unrepresentable
                ))
            ),
            "{refused:?}"
        );
    }
    let closed = fixture.ask("SELECT 1").await;
    assert!(
        matches!(
            &closed,
            Err(QueryError::Storage(orch_core::store::StoreError::Backend(
                _
            )))
        ),
        "{closed:?}"
    );
}

#[tokio::test]
async fn a_sink_that_refuses_ends_the_query() {
    let fixture = Fixture::new();
    fixture.tasks(3).await;
    let ran = fixture
        .storage
        .query(
            owner(),
            "p",
            "SELECT id FROM diag_tasks".into(),
            None,
            Instant::now() + Duration::from_secs(30),
            Taken {
                room: Some(1),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(ran, Err(QueryError::Sink("no room"))), "{ran:?}");
    fixture.storage.close().await.unwrap();
}

/// A database whose `goals` rows cannot be read, which nothing has found yet.
async fn damaged() -> Fixture {
    let fixture = Fixture::new();
    fixture.storage.close().await.unwrap();
    crate::sqlite::corrupt_root_page(&fixture.data, "goals");
    let storage = SqliteStorage::open(fixture.data.clone(), StorageOptions::default()).unwrap();
    Fixture { storage, ..fixture }
}

/// A sink that stops at its columns, before SQLite steps to any row, until it is
/// let go. Storage drops it only when the run is over.
#[derive(Debug)]
struct Held {
    started: Option<oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
    _over: oneshot::Sender<()>,
}

impl QuerySink for Held {
    type Error = &'static str;

    fn columns(&mut self, _names: &[&str]) -> Result<(), Self::Error> {
        if let Some(started) = self.started.take() {
            let _ = started.send(());
        }
        // A test that fails drops the sender, which lets the run go on too.
        let _ = self.release.recv();
        Ok(())
    }

    fn row(&mut self, _values: &[QueryCell<'_>]) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// A query that has been prepared and has read no row.
struct Paused {
    query: tokio::task::JoinHandle<Result<(), QueryError<&'static str>>>,
    release: std::sync::mpsc::Sender<()>,
    over: oneshot::Receiver<()>,
}

async fn paused(fixture: &Fixture, statement: &str) -> Paused {
    let (started, running) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (ended, over) = oneshot::channel();
    let sink = Held {
        started: Some(started),
        release: released,
        _over: ended,
    };
    let storage = fixture.storage.clone();
    let statement = statement.to_owned();
    let deadline = Instant::now() + Duration::from_secs(30);
    let query = tokio::spawn(async move {
        storage
            .query(owner(), "p", statement, None, deadline, sink)
            .await
            .map(drop)
    });
    running.await.unwrap();
    Paused {
        query,
        release,
        over,
    }
}

impl Paused {
    /// The caller gives the query up, which cancels it, and only then does the
    /// run go on. Returns when the run is over.
    async fn abandon(self) {
        self.query.abort();
        assert!(self.query.await.unwrap_err().is_cancelled());
        self.release.send(()).unwrap();
        self.over.await.unwrap_err();
    }

    /// The storage closes, which cancels the query, and only then does the run
    /// go on. Returns what the caller is answered.
    async fn close(self, storage: &SqliteStorage) -> String {
        storage.close().await.unwrap();
        self.release.send(()).unwrap();
        format!("{:?}", self.query.await.unwrap())
    }
}

async fn write(fixture: &Fixture) -> Result<(), orch_core::store::StoreError> {
    fixture
        .storage
        .transaction(owner(), Lane::Entities, |unit| {
            unit.create(task("tsk_after"))?;
            Ok(())
        })
        .await
}

/// R140: the damage fails the writer though nothing is left to answer.
#[tokio::test]
async fn a_corrupt_result_of_an_abandoned_query_fails_the_writer() {
    let fixture = damaged().await;

    paused(&fixture, "SELECT * FROM diag_goals")
        .await
        .abandon()
        .await;

    let written = format!("{:?}", write(&fixture).await);
    assert!(written.contains("storage_unavailable"), "{written}");
    fixture.storage.close().await.ok();
}

/// R140: and the damage is the answer, not the cancellation.
#[tokio::test]
async fn a_corrupt_result_of_a_cancelled_query_is_its_answer() {
    let fixture = damaged().await;

    let answer = paused(&fixture, "SELECT * FROM diag_goals")
        .await
        .close(&fixture.storage)
        .await;

    assert!(answer.contains("storage_unavailable"), "{answer}");
}

/// An interrupted run proves nothing: the query is answered as cancelled and the
/// writer goes on.
#[tokio::test]
async fn a_cancelled_query_of_a_sound_database_fails_nothing() {
    // Enough rows to step over that SQLite asks whether to go on.
    let long = "SELECT count(a.id) FROM diag_tasks a, diag_tasks b, diag_tasks c, diag_tasks d";
    let fixture = Fixture::new();
    fixture.tasks(10).await;

    paused(&fixture, long).await.abandon().await;
    write(&fixture).await.unwrap();

    let answer = paused(&fixture, long).await.close(&fixture.storage).await;
    assert!(answer.contains("SQLite writer is closed"), "{answer}");
}

/// R140: damage that a query finds is damage of the live database.
#[tokio::test]
async fn a_corrupt_result_on_the_query_connection_fails_the_writer() {
    let fixture = damaged().await;
    fixture.create(task("tsk_before")).await;

    // Every column, so that the table is read and not its index alone.
    let found = fixture.ask("SELECT * FROM diag_goals").await;
    let written = fixture
        .storage
        .transaction(owner(), Lane::Entities, |unit| {
            unit.create(task("tsk_after"))?;
            Ok(())
        })
        .await;

    for message in [format!("{found:?}"), format!("{written:?}")] {
        assert!(message.contains("storage_unavailable"), "{message}");
    }
    fixture.storage.close().await.ok();
}
