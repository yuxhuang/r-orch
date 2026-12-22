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

/// Every column of the one stored row, read without the decoder.
fn raw_row(conn: &Connection) -> Vec<rusqlite::types::Value> {
    conn.query_row("SELECT * FROM maintenance_jobs", [], |row| {
        (0..row.as_ref().column_count())
            .map(|column| row.get(column))
            .collect()
    })
    .unwrap()
}

#[test]
fn a_row_step_must_name_the_original_due() {
    let mut conn = Connection::open_in_memory().unwrap();
    install_fixture(&conn);
    let row = row_step();
    let complete = ExpiryStepKind::Complete;
    let tx = conn.transaction().unwrap();

    // No history: a first pass has no D.
    stale(record_step(&tx, PROJECT, 1, Some(100), &row, None, 100));
    assert_eq!(read_job(&tx, PROJECT).unwrap(), None);
    record_step(&tx, PROJECT, 1, None, &row, None, 100).unwrap();

    // Current history whose D is still absent.
    let first = job(&tx);
    stale(record_step(&tx, PROJECT, 2, Some(100), &row, None, 101));
    assert_eq!(job(&tx), first);
    record_step(&tx, PROJECT, 2, None, &complete, Some(10_200), 200).unwrap();

    // Current history with D present.
    let completed = job(&tx);
    for wrong in [None, Some(10_199), Some(10_201)] {
        stale(record_step(&tx, PROJECT, 3, wrong, &row, None, 201));
        assert_eq!(job(&tx), completed);
    }
    record_step(&tx, PROJECT, 3, Some(10_200), &row, None, 201).unwrap();
    let old = job(&tx);
    assert_eq!((old.due_at, old.pass_due), (Some(10_200), Some(10_200)));
    tx.commit().unwrap();

    // Foreign history stays readable and lends neither its D nor its number.
    conn.execute("UPDATE daemon_config SET value = ?1", [NEW])
        .unwrap();
    let tx = conn.transaction().unwrap();
    stale(record_step(&tx, PROJECT, 1, old.due_at, &row, None, 300));
    assert_eq!(job(&tx), old);
    record_step(&tx, PROJECT, 1, None, &row, None, 300).unwrap();
    let new = job(&tx);
    assert_eq!(
        (
            new.lineage.as_str(),
            new.submission,
            new.pass_due,
            new.due_at
        ),
        (NEW, 1, None, None)
    );
}

#[test]
fn shape_valid_evidence_with_an_inconsistent_due_is_damaged_and_left_alone() {
    let row = row_step();
    let complete = ExpiryStepKind::Complete;
    // A first completion at 100 stores D = 10_100. The step under damage is
    // either the next completion at 200 (D 20_100) or a row of that pass.
    for (second, damage) in [
        (&complete, "UPDATE maintenance_jobs SET due_at = due_at + 1"),
        (&complete, "UPDATE maintenance_jobs SET due_at = due_at - 1"),
        (
            &complete,
            "UPDATE maintenance_jobs SET due_at = 9223372036854775807",
        ),
        (&complete, "UPDATE maintenance_jobs SET pass_due = NULL"),
        (&complete, "UPDATE maintenance_jobs SET at = 10101"),
        // The formula overflows, from either operand.
        (
            &complete,
            "UPDATE maintenance_jobs SET at = 9223372036854775807",
        ),
        (
            &complete,
            "UPDATE maintenance_jobs
                SET pass_due = 9223372036854775807, due_at = 9223372036854775807",
        ),
        (&row, "UPDATE maintenance_jobs SET due_at = due_at + 1"),
        (&row, "UPDATE maintenance_jobs SET due_at = NULL"),
        (&row, "UPDATE maintenance_jobs SET pass_due = NULL"),
    ] {
        for foreign in [false, true] {
            let mut conn = Connection::open_in_memory().unwrap();
            install_fixture(&conn);
            let tx = conn.transaction().unwrap();
            record_step(&tx, PROJECT, 1, None, &complete, Some(10_100), 100).unwrap();
            let next_due = (second == &complete).then_some(20_100);
            record_step(&tx, PROJECT, 2, Some(10_100), second, next_due, 200).unwrap();
            tx.commit().unwrap();

            // The fixture's CHECKs stay on: each damaged row still passes them.
            conn.execute_batch(damage).unwrap();
            if foreign {
                conn.execute("UPDATE daemon_config SET value = ?1", [NEW])
                    .unwrap();
            }
            let before = raw_row(&conn);
            let tx = conn.transaction().unwrap();
            assert!(
                matches!(
                    read_job(&tx, PROJECT),
                    Err(SqliteError::Sql(Error::FromSqlConversionFailure(1, ..)))
                ),
                "{damage}"
            );
            let submission = if foreign { 1 } else { 3 };
            assert!(
                matches!(
                    record_step(&tx, PROJECT, submission, None, &row, None, 300),
                    Err(SqliteError::Sql(Error::FromSqlConversionFailure(1, ..)))
                ),
                "{damage}"
            );
            tx.commit().unwrap();
            assert_eq!(raw_row(&conn), before, "{damage}");
        }
    }
}

#[test]
fn a_completion_that_follows_the_formula_reads_back_at_its_edges() {
    // D behind, level with and ahead of the writer's time (a reversed clock),
    // and the largest due the formula can produce.
    for (pass_due, at) in [
        (10_100, 20_000),
        (10_100, 10_100),
        (10_100, 100),
        (i64::MAX - PERIOD_MS, 100),
    ] {
        let mut conn = Connection::open_in_memory().unwrap();
        install_fixture(&conn);
        let tx = conn.transaction().unwrap();
        record_step(
            &tx,
            PROJECT,
            1,
            None,
            &ExpiryStepKind::Complete,
            Some(10_100),
            100,
        )
        .unwrap();
        // Store the D under test as the first pass's result would have.
        tx.execute(
            "UPDATE maintenance_jobs SET due_at = ?1, at = ?1 - 10000",
            [pass_due],
        )
        .unwrap();
        let due = pass_due.max(at) + PERIOD_MS;
        record_step(
            &tx,
            PROJECT,
            2,
            Some(pass_due),
            &ExpiryStepKind::Complete,
            Some(due),
            at,
        )
        .unwrap();
        assert_eq!(
            (job(&tx).pass_due, job(&tx).due_at, job(&tx).at),
            (Some(pass_due), Some(due), at)
        );
    }
}
