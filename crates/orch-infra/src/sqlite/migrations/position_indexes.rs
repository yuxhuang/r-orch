//! Import watermark queries must descend indexes, including after a cold reopen.
use super::{
    AGENT_TEAM_RUN, ATTENTION_FACTS, CONTEXT_CONFIG_TEMPLATE_GOAL, DiskSpace, INITIAL_SCHEMA,
    MESSAGE_FORMAT, PEER_RESERVATIONS, RESTART_SESSIONS, RETRY_OCCURRENCES, SCHEMA_VERSION,
    TASK_FORMAT, apply_migrations, migrate,
};
use crate::data_dir::{DataDir, Holder, LockKind};
use crate::sqlite::{ConnectionRole, Synchronous, open_connection};
use rusqlite::{Connection, StatementStatus, params};

fn data(tmp: &tempfile::TempDir) -> DataDir {
    DataDir::acquire(
        &tmp.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap()
}

fn nine_steps() -> [&'static str; 9] {
    [
        INITIAL_SCHEMA,
        ATTENTION_FACTS,
        TASK_FORMAT,
        AGENT_TEAM_RUN,
        CONTEXT_CONFIG_TEMPLATE_GOAL,
        MESSAGE_FORMAT,
        RETRY_OCCURRENCES,
        RESTART_SESSIONS,
        PEER_RESERVATIONS,
    ]
}

/// Every table whose position an importer allocates, and its index.
const INDEXES: [(&str, &str); 8] = [
    ("tasks", "tasks_by_position"),
    ("runs", "runs_by_position"),
    ("agents", "agents_by_position"),
    ("teams", "teams_by_position"),
    ("context_entries", "context_entries_by_position"),
    ("project_config", "project_config_by_position"),
    ("templates", "templates_by_position"),
    ("goals", "goals_by_position"),
];

fn index_pages(c: &Connection) -> Vec<(String, i64)> {
    let names = INDEXES.map(|(_, index)| format!("'{index}'")).join(",");
    c.prepare(&format!(
        "SELECT name,rootpage FROM sqlite_schema WHERE name IN ({names}) ORDER BY name"
    ))
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

fn assert_indexes(c: &Connection) {
    for (table, index) in INDEXES {
        let columns: Vec<(String, i64)> = c
            .prepare(&format!(
                "SELECT name,desc FROM pragma_index_xinfo('{index}') WHERE key=1 ORDER BY seqno"
            ))
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(columns, [("project_id".into(), 0), ("position".into(), 0)]);
        let unique: i64 = c
            .query_row(
                &format!("SELECT [unique] FROM pragma_index_list('{table}') WHERE name=?1"),
                [index],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(unique, 0);
        for endpoint in ["min", "max"] {
            let sql = format!("SELECT {endpoint}(position) FROM {table} WHERE project_id=?1");
            let plan: String = c
                .query_row(&format!("EXPLAIN QUERY PLAN {sql}"), ["p"], |r| r.get(3))
                .unwrap();
            assert!(plan.contains(&format!("COVERING INDEX {index}")), "{plan}");
            let (value, steps) = measured(c, &sql);
            // Only tasks and runs hold rows; the other families stay empty.
            let rows = matches!(table, "tasks" | "runs");
            let expected = rows.then_some(if endpoint == "min" { 0 } else { 1024 });
            assert_eq!(value, expected);
            assert!(steps < 40, "{table} {endpoint}: {steps}");
        }
    }
    assert_eq!(
        c.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    assert!(
        !c.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn historical_schemas_do_not_install_position_indexes() {
    // Historical DDL stays unchanged; importer admission owns refusal of these
    // unreleased destinations. Do not upgrade or build indexes over their rows.
    for version in [3, 4, 9] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = data(&tmp);
        let mut c = open_connection(&dir, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        apply_migrations(
            &dir,
            &mut c,
            &nine_steps()[..version],
            DiskSpace {
                available: 100 * 1024 * 1024 * 1024,
                total: 200 * 1024 * 1024 * 1024,
            },
        )
        .unwrap();
        assert_eq!(
            c.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0))
                .unwrap(),
            version as i64
        );
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM schema_migrations", [], |r| r.get(0))
                .unwrap(),
            version as i64
        );
        assert!(index_pages(&c).is_empty(), "historical schema {version}");
    }
}

#[test]
fn fresh_schema_creates_every_position_index_before_any_entity_rows() {
    let current_version = i64::try_from(SCHEMA_VERSION).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let dir = data(&tmp);
    let mut c = open_connection(&dir, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&dir, &mut c).unwrap();
    assert_eq!(
        c.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0))
            .unwrap(),
        current_version
    );
    for table in ["projects"]
        .into_iter()
        .chain(INDEXES.map(|(table, _)| table))
    {
        assert_eq!(
            c.query_row::<i64, _, _>(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                .unwrap(),
            0
        );
    }
    let pages = index_pages(&c);
    assert_eq!(pages.len(), INDEXES.len());
    let history: Vec<i64> = c
        .prepare("SELECT version FROM schema_migrations ORDER BY version")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(history, (1..=current_version).collect::<Vec<_>>());
    assert_eq!(
        std::fs::read_dir(tmp.path().join("data/backups"))
            .unwrap()
            .count(),
        0
    );
    // The empty destination already has every index. Insertion and reopen must
    // preserve their root pages; neither step installs or repairs an index.
    for n in [0, 17, 1024] {
        insert(&c, n);
    }
    assert_indexes(&c);
    drop(c);
    let mut c = open_connection(&dir, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&dir, &mut c).unwrap();
    assert_eq!(index_pages(&c), pages);
    for table in ["tasks", "runs"] {
        assert_eq!(
            c.query_row::<i64, _, _>(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                .unwrap(),
            3
        );
    }
    assert_indexes(&c);
    assert_eq!(
        std::fs::read_dir(tmp.path().join("data/backups"))
            .unwrap()
            .count(),
        0
    );
}

fn insert(c: &Connection, n: i64) {
    c.execute(
        "INSERT INTO tasks(project_id,id,title,description,status,priority,attempts,max_attempts,position,created_by_kind,created_at,updated_at,revision) VALUES ('p',?1,'','','todo',2,0,3,?2,'owner',0,0,1)",
        params![format!("t{n}"), n],
    ).unwrap();
    c.execute(
        "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision,position,run_no,attempt_no,counted,epoch) VALUES ('p',?1,'t','a','failed',1,?2,?2,?2,1,?2)",
        params![format!("r{n}"), n],
    ).unwrap();
}

fn measured(c: &Connection, sql: &str) -> (Option<i64>, i32) {
    let mut s = c.prepare(sql).unwrap();
    let value = s.query_row(["p"], |r| r.get(0)).unwrap();
    (value, s.get_status(StatementStatus::VmStep))
}

#[test]
fn import_position_maxima_use_covering_indexes_after_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = data(&tmp);
    let mut c = open_connection(&dir, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&dir, &mut c).unwrap();
    for (table, index) in [("tasks", "tasks_by_position"), ("runs", "runs_by_position")] {
        let sql = format!("SELECT max(position) FROM {table} WHERE project_id=?1");
        assert_eq!(measured(&c, &sql).0, None);
        let plan: String = c
            .query_row(&format!("EXPLAIN QUERY PLAN {sql}"), ["p"], |r| r.get(3))
            .unwrap();
        eprintln!("{table}: {plan}");
        assert!(plan.contains(&format!("COVERING INDEX {index}")), "{plan}");
    }
    insert(&c, 0);
    c.execute("UPDATE tasks SET project_id='other'", [])
        .unwrap();
    c.execute("UPDATE runs SET project_id='other'", []).unwrap();
    for table in ["tasks", "runs"] {
        assert_eq!(
            measured(
                &c,
                &format!("SELECT max(position) FROM {table} WHERE project_id=?1")
            )
            .0,
            None,
        );
    }
    insert(&c, 0);
    for table in ["tasks", "runs"] {
        assert_eq!(
            measured(
                &c,
                &format!("SELECT max(position) FROM {table} WHERE project_id=?1")
            )
            .0,
            Some(0),
        );
        c.execute(&format!("DELETE FROM {table} WHERE project_id='p'"), [])
            .unwrap();
        c.execute(
            &format!("UPDATE {table} SET position=9000 WHERE project_id='other'"),
            [],
        )
        .unwrap();
    }
    let mut previous = [0; 2];
    for size in [256, 512, 1024] {
        let begin = if size == 256 { 1 } else { size / 2 + 1 };
        c.execute_batch("BEGIN").unwrap();
        for n in begin..=size {
            insert(&c, n);
        }
        c.execute_batch("COMMIT").unwrap();
        for (i, table) in ["tasks", "runs"].iter().enumerate() {
            let sql = format!("SELECT max(position) FROM {table} WHERE project_id=?1");
            let (value, steps) = measured(&c, &sql);
            eprintln!("{table}: {size} rows, max={value:?}, VM steps={steps}");
            assert_eq!(value, Some(size));
            assert!(steps < 40, "{table}: {size} rows took {steps} steps");
            if previous[i] != 0 {
                assert_eq!(steps, previous[i], "work must not grow with the prefix");
            }
            previous[i] = steps;
        }
    }
    drop(c);
    let mut c = open_connection(&dir, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&dir, &mut c).unwrap();
    for table in ["tasks", "runs"] {
        assert_eq!(
            measured(
                &c,
                &format!("SELECT max(position) FROM {table} WHERE project_id=?1")
            )
            .0,
            Some(1024)
        );
    }
    assert_eq!(
        c.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
}
