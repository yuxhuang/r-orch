//! Import watermark queries must descend indexes, including after a cold reopen.
use orch_infra::sqlite::migrations::{
    AGENT_TEAM_RUN, ATTENTION_FACTS, CONTEXT_CONFIG_TEMPLATE_GOAL, INITIAL_SCHEMA, MESSAGE_FORMAT,
    RETRY_OCCURRENCES, TASK_FORMAT,
};
use rusqlite::{Connection, StatementStatus, params};

fn schema(c: &Connection) {
    for sql in [
        INITIAL_SCHEMA,
        ATTENTION_FACTS,
        TASK_FORMAT,
        AGENT_TEAM_RUN,
        CONTEXT_CONFIG_TEMPLATE_GOAL,
        MESSAGE_FORMAT,
        RETRY_OCCURRENCES,
    ] {
        c.execute_batch(sql).unwrap();
    }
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
    let path = tmp.path().join("import.db");
    let c = Connection::open(&path).unwrap();
    schema(&c);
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
    let c = Connection::open(&path).unwrap();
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
