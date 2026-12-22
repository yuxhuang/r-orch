use super::*;
use crate::sqlite::{SqliteError, migrations::MAINTENANCE_JOBS_FIXTURE};
use rusqlite::{Connection, Error, ErrorCode, TransactionBehavior};

const PROJECT: &str = "project";
const OLD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEW: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn install_fixture(conn: &Connection) {
    conn.execute_batch(
        "CREATE TABLE daemon_config (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;",
    )
    .unwrap();
    conn.execute("INSERT INTO daemon_config VALUES ('lineage', ?1)", [OLD])
        .unwrap();
    conn.execute_batch(MAINTENANCE_JOBS_FIXTURE).unwrap();
}

fn row_step() -> ExpiryStepKind {
    ExpiryStepKind::Row {
        task: "task".into(),
        run: "run".into(),
        agent: "agent".into(),
        epoch: 1,
        effect: ExpiryEffect::CancelUnowned,
        finding: Some(7),
    }
}

fn job(tx: &Transaction<'_>) -> ExpiryJob {
    read_job(tx, PROJECT).unwrap().unwrap()
}

fn stale(result: Result<()>) {
    assert!(matches!(
        result,
        Err(SqliteError::Store(StoreError::StaleExpiryStep))
    ));
}

#[test]
fn empty_strict_fixture_requires_a_non_null_positive_row_epoch() {
    let conn = Connection::open_in_memory().unwrap();
    install_fixture(&conn);
    let (strict, rows): (i64, i64) = conn
        .query_row(
            "SELECT strict, (SELECT count(*) FROM maintenance_jobs)
               FROM pragma_table_list('maintenance_jobs')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((strict, rows), (1, 0));

    let insert = |epoch: Option<i64>| {
        conn.execute(
            "INSERT INTO maintenance_jobs (
        project_id, job, lineage, submission, step, task_id, run_id, agent_id, epoch, effect, at
    ) VALUES (?1, 'leases.expire', ?2, 1, 'row', 'task', 'run', 'agent', ?3, 'cancel_unowned', 0)",
            params![PROJECT, OLD, epoch],
        )
    };
    for invalid_epoch in [None, Some(0), Some(-1_i64)] {
        assert!(matches!(
            insert(invalid_epoch),
            Err(Error::SqliteFailure(failure, _))
                if failure.code == ErrorCode::ConstraintViolation
        ));
    }
    assert_eq!(insert(Some(1)).unwrap(), 1);
}

#[test]
fn first_completion_is_null_safe_and_advances_once() {
    let mut conn = Connection::open_in_memory().unwrap();
    install_fixture(&conn);
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let complete = ExpiryStepKind::Complete;
    assert_eq!(read_job(&tx, PROJECT).unwrap(), None);
    stale(record_step(
        &tx,
        PROJECT,
        1,
        Some(0),
        &complete,
        Some(10_100),
        100,
    ));
    assert!(matches!(
        record_step(&tx, PROJECT, 1, None, &complete, None, i64::MAX),
        Err(SqliteError::Store(StoreError::CounterExhausted))
    ));
    assert_eq!(read_job(&tx, PROJECT).unwrap(), None);

    record_step(&tx, PROJECT, 1, None, &complete, Some(10_100), 100).unwrap();
    let committed = job(&tx);
    assert_eq!(
        committed,
        ExpiryJob {
            lineage: OLD.into(),
            due_at: Some(10_100),
            submission: 1,
            pass_due: None,
            step: complete.clone(),
            at: 100,
        }
    );
    stale(record_step(
        &tx,
        PROJECT,
        1,
        None,
        &complete,
        Some(10_100),
        100,
    ));
    stale(record_step(
        &tx,
        PROJECT,
        2,
        None,
        &complete,
        Some(20_100),
        101,
    ));
    stale(record_step(
        &tx,
        PROJECT,
        2,
        Some(10_099),
        &complete,
        Some(20_100),
        101,
    ));
    assert_eq!(job(&tx), committed);
    tx.commit().unwrap();
}

#[test]
fn foreign_lineage_neither_supplies_due_nor_earns_predecessor_credit() {
    let mut conn = Connection::open_in_memory().unwrap();
    install_fixture(&conn);
    let complete = ExpiryStepKind::Complete;
    let tx = conn.transaction().unwrap();
    record_step(&tx, PROJECT, 1, None, &complete, Some(60_000), 50_000).unwrap();
    let old = job(&tx);
    tx.commit().unwrap();

    conn.execute("UPDATE daemon_config SET value = ?1", [NEW])
        .unwrap();
    let tx = conn.transaction().unwrap();
    stale(record_step(
        &tx,
        PROJECT,
        2,
        None,
        &complete,
        Some(10_100),
        100,
    ));
    stale(record_step(
        &tx,
        PROJECT,
        1,
        old.due_at,
        &complete,
        Some(70_000),
        100,
    ));
    assert_eq!(job(&tx), old);
    record_step(&tx, PROJECT, 1, None, &complete, Some(10_100), 100).unwrap();
    let new = job(&tx);
    assert_eq!(
        (
            new.lineage.as_str(),
            new.submission,
            new.pass_due,
            new.due_at
        ),
        (NEW, 1, None, Some(10_100))
    );
    assert_eq!(read_job(&tx, "other-project").unwrap(), None);
    tx.commit().unwrap();
}

#[test]
fn row_steps_preserve_absent_and_present_due_through_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("expiry.db");
    let mut conn = Connection::open(&path).unwrap();
    install_fixture(&conn);
    let row = row_step();
    let complete = ExpiryStepKind::Complete;

    let tx = conn.transaction().unwrap();
    record_step(&tx, PROJECT, 1, None, &row, None, 100).unwrap();
    tx.commit().unwrap();
    drop(conn);

    let mut conn = Connection::open(&path).unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(
        job(&tx),
        ExpiryJob {
            lineage: OLD.into(),
            due_at: None,
            submission: 1,
            pass_due: None,
            step: row.clone(),
            at: 100,
        }
    );
    record_step(&tx, PROJECT, 2, None, &complete, Some(10_200), 200).unwrap();
    tx.commit().unwrap();

    let due = Some(10_200);
    for submission in 3..=4 {
        let tx = conn.transaction().unwrap();
        record_step(&tx, PROJECT, submission, due, &row, None, 10_201).unwrap();
        let persisted = job(&tx);
        assert_eq!(persisted.due_at, due);
        assert_eq!(persisted.pass_due, due);
        assert_eq!(persisted.step, row);
        tx.commit().unwrap();
    }
    drop(conn);

    let mut conn = Connection::open(&path).unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(job(&tx).due_at, due);
    assert_eq!(job(&tx).submission, 4);
    // The writer's UTC clock has reversed. Completion uses the original D.
    record_step(&tx, PROJECT, 5, due, &complete, Some(20_200), 10_000).unwrap();
    let committed = job(&tx);
    tx.commit().unwrap();
    drop(conn);

    let mut conn = Connection::open(&path).unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(committed.due_at, Some(20_200));
    assert_eq!(job(&tx), committed);
    stale(record_step(
        &tx,
        PROJECT,
        6,
        due,
        &complete,
        Some(20_200),
        10_000,
    ));
    assert_eq!(job(&tx), committed);
}

#[test]
fn damaged_history_refuses_read_and_replacement_even_after_lineage_change() {
    let mut conn = Connection::open_in_memory().unwrap();
    install_fixture(&conn);
    let tx = conn.transaction().unwrap();
    record_step(&tx, PROJECT, 1, None, &row_step(), None, 100).unwrap();
    tx.commit().unwrap();

    // Model a physical row whose shape could not have passed the fixture's CHECK.
    conn.execute_batch(
        "PRAGMA ignore_check_constraints = ON;
         UPDATE maintenance_jobs SET epoch = NULL;
         PRAGMA ignore_check_constraints = OFF;",
    )
    .unwrap();
    conn.execute("UPDATE daemon_config SET value = ?1", [NEW])
        .unwrap();
    let tx = conn.transaction().unwrap();
    assert!(matches!(
        read_job(&tx, PROJECT),
        Err(SqliteError::Sql(Error::FromSqlConversionFailure(..)))
    ));
    assert!(matches!(
        record_step(
            &tx,
            PROJECT,
            1,
            None,
            &ExpiryStepKind::Complete,
            Some(10_200),
            200,
        ),
        Err(SqliteError::Sql(Error::FromSqlConversionFailure(..)))
    ));
    let (lineage, epoch): (String, Option<i64>) = tx
        .query_row("SELECT lineage, epoch FROM maintenance_jobs", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!((lineage.as_str(), epoch), (OLD, None));
}

#[test]
fn caller_rollback_discards_row_evidence_with_its_staged_effect() {
    let mut conn = Connection::open_in_memory().unwrap();
    install_fixture(&conn);

    let tx = conn.transaction().unwrap();
    tx.execute(
        "INSERT INTO daemon_config VALUES ('fixture-effect', 'staged')",
        [],
    )
    .unwrap();
    record_step(&tx, PROJECT, 1, None, &row_step(), None, 100).unwrap();
    assert_eq!(job(&tx).submission, 1);
    tx.rollback().unwrap();

    let tx = conn.transaction().unwrap();
    let effect: i64 = tx
        .query_row(
            "SELECT count(*) FROM daemon_config WHERE key = 'fixture-effect'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(effect, 0);
    assert_eq!(read_job(&tx, PROJECT).unwrap(), None);
    record_step(&tx, PROJECT, 1, None, &row_step(), None, 100).unwrap();
    tx.commit().unwrap();
}

#[test]
fn a_negative_finding_is_damaged_rather_than_wrapped() {
    let mut conn = Connection::open_in_memory().unwrap();
    install_fixture(&conn);
    let tx = conn.transaction().unwrap();
    record_step(&tx, PROJECT, 1, None, &row_step(), None, 100).unwrap();
    // The only counter column the fixture's CHECKs leave unsigned-unbounded.
    tx.execute("UPDATE maintenance_jobs SET finding = -1", [])
        .unwrap();
    assert!(matches!(
        read_job(&tx, PROJECT),
        Err(SqliteError::Sql(Error::FromSqlConversionFailure(10, ..)))
    ));
}
