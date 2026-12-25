use std::cell::Cell;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use rusqlite::Connection;

use super::*;
use crate::sqlite::task_sql::tests::conn;

fn seed(conn: &Connection, project: &str, tasks: &[(&str, &str, Option<&str>)]) {
    for (position, (id, status, landing)) in (1_i64..).zip(tasks) {
        conn.execute(
            "INSERT INTO tasks(
    project_id, id, title, description, status, priority, attempts, max_attempts,
    position, created_by_kind, created_at, updated_at, revision, landing_state,
    accepted_run_id, landed_commit)
    VALUES (?1, ?2, 'synthetic-title', '', ?3, 2, 0, 3, ?4, 'owner', 0, 0, 1, ?5,
        CASE WHEN ?5 = 'landed' THEN 'run-synthetic' END,
        CASE WHEN ?5 = 'landed' THEN 'commit-synthetic' END)",
            params![project, id, status, position, landing],
        )
        .unwrap();
    }
}

fn damage(conn: &Connection) {
    conn.execute_batch(
        "PRAGMA ignore_check_constraints = ON;
        UPDATE main.tasks SET landing_state = NULL WHERE id LIKE '%-fault';
        PRAGMA ignore_check_constraints = OFF;
        PRAGMA query_only = ON;",
    )
    .unwrap();
    assert!(
        !conn
            .pragma_query_value(None, "ignore_check_constraints", |row| row
                .get::<_, bool>(0))
            .unwrap()
    );
}

fn named(id: &str) -> Finding {
    Finding::DoneWithoutLandingState(TaskName::Id(id.into()))
}

fn collect(
    tx: &Transaction<'_>,
    project: &str,
    row_limit: u64,
    finding_limit: usize,
) -> (Outcome, Vec<Finding>) {
    let mut findings = Vec::new();
    let outcome = verify(
        tx,
        project,
        row_limit,
        finding_limit,
        || false,
        |finding| {
            findings.push(finding);
            ControlFlow::Continue(())
        },
    );
    (outcome, findings)
}

#[test]
fn reports_each_missing_state_in_one_project_in_key_order() {
    let mut db = conn();
    seed(
        &db,
        "project-a",
        &[
            ("z-fault", "done", Some("skipped")),
            ("landed", "done", Some("landed")),
            ("a-fault", "done", Some("skipped")),
            ("open", "todo", None),
            ("skipped", "done", Some("skipped")),
        ],
    );
    seed(
        &db,
        "project-b",
        &[
            ("a-fault", "todo", None),
            ("b-fault", "done", Some("skipped")),
        ],
    );
    // The normal schema refuses the fault. Damage only the synthetic fixture.
    let error = db
        .execute(
            "INSERT INTO tasks(
    project_id, id, title, description, status, priority, attempts, max_attempts,
    position, created_by_kind, created_at, updated_at, revision, landing_state,
    accepted_run_id, landed_commit)
    VALUES (?1, ?2, 'synthetic-title', '', ?3, 2, 0, 3, ?4, 'owner', 0, 0, 1, ?5,
        CASE WHEN ?5 = 'landed' THEN 'run-synthetic' END,
        CASE WHEN ?5 = 'landed' THEN 'commit-synthetic' END)",
            params!["project-a", "refused", "done", 6, None::<&str>],
        )
        .unwrap_err();
    assert_eq!(
        error.sqlite_error().unwrap().extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_CHECK
    );
    db.execute_batch("CREATE TEMP TABLE tasks(project_id, id, status, landing_state)")
        .unwrap();
    damage(&db);
    let before = db.total_changes();
    let tx = db.transaction().unwrap();

    assert_eq!(
        collect(&tx, "project-a", 5, 2),
        (Outcome::Faulty, vec![named("a-fault"), named("z-fault")])
    );
    assert_eq!(
        collect(&tx, "project-b", 2, 1),
        (Outcome::Faulty, vec![named("b-fault")])
    );
    assert_eq!(collect(&tx, "absent", 0, 0), (Outcome::Clean, vec![]));
    drop(tx);
    assert_eq!(db.total_changes(), before);
    assert_eq!(
        db.query_row("SELECT count(*) FROM main.tasks", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        7
    );
}

#[test]
fn charges_healthy_rows_and_honors_finding_and_sink_limits() {
    let mut db = conn();
    seed(
        &db,
        "project",
        &[
            ("a-clean", "todo", None),
            ("b-fault", "done", Some("skipped")),
            ("c-fault", "done", Some("skipped")),
        ],
    );
    damage(&db);
    let tx = db.transaction().unwrap();
    assert_eq!(
        collect(&tx, "project", 1, 2),
        (Outcome::Incomplete(Stop::RowLimit), vec![])
    );
    assert_eq!(
        collect(&tx, "project", 2, 2),
        (Outcome::Incomplete(Stop::RowLimit), vec![named("b-fault")])
    );
    assert_eq!(
        collect(&tx, "project", 3, 1),
        (
            Outcome::Incomplete(Stop::FindingLimit),
            vec![named("b-fault")]
        )
    );
    let mut findings = Vec::new();
    let outcome = verify(
        &tx,
        "project",
        3,
        1,
        || false,
        |finding| {
            findings.push(finding);
            ControlFlow::Break(())
        },
    );
    assert_eq!(outcome, Outcome::Incomplete(Stop::Sink));
    assert_eq!(findings, [named("b-fault")]);

    let mut query = tx.prepare(&format!("EXPLAIN QUERY PLAN {TASKS}")).unwrap();
    let steps = query
        .query_map(params!["project", INLINE_TEXT_MAX_BYTES as i64], |row| {
            row.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(steps.len(), 1, "{steps:?}");
    assert!(
        steps[0].contains("SEARCH main.tasks USING INDEX"),
        "{steps:?}"
    );
    assert!(steps[0].contains("(project_id=?)"), "{steps:?}");
}

#[test]
fn checks_cancellation_before_sql_and_between_findings() {
    let mut empty = Connection::open_in_memory().unwrap();
    let tx = empty.transaction().unwrap();
    assert_eq!(
        verify(&tx, "project", 1, 1, || true, |_| panic!("cancelled")),
        Outcome::Incomplete(Stop::Cancelled)
    );

    let mut db = conn();
    seed(
        &db,
        "project",
        &[
            ("a-fault", "done", Some("skipped")),
            ("b-fault", "done", Some("skipped")),
        ],
    );
    damage(&db);
    let tx = db.transaction().unwrap();
    let cancel = Cell::new(false);
    let mut findings = Vec::new();
    let outcome = verify(
        &tx,
        "project",
        2,
        2,
        || cancel.get(),
        |finding| {
            findings.push(finding);
            cancel.set(true);
            ControlFlow::Continue(())
        },
    );
    assert_eq!(outcome, Outcome::Incomplete(Stop::Cancelled));
    assert_eq!(findings, [named("a-fault")]);
}

#[test]
fn findings_redact_unsafe_and_oversized_keys() {
    let mut db = conn();
    let unsafe_id = "text\u{1b}\n-fault";
    let oversized = format!("{}-fault", "x".repeat(INLINE_TEXT_MAX_BYTES));
    seed(
        &db,
        "project",
        &[
            (unsafe_id, "done", Some("skipped")),
            (&oversized, "done", Some("skipped")),
        ],
    );
    damage(&db);
    let (outcome, findings) = collect(&db.transaction().unwrap(), "project", 2, 2);
    assert_eq!(outcome, Outcome::Faulty);
    assert_eq!(
        findings,
        [
            Finding::DoneWithoutLandingState(TaskName::Digest(BlobHash::of(unsafe_id.as_bytes()))),
            Finding::DoneWithoutLandingState(TaskName::Unavailable),
        ]
    );
}

#[test]
fn refuses_an_ended_snapshot_before_sql_progress_or_findings() {
    let mut db = conn();
    seed(&db, "project", &[("a-fault", "done", Some("skipped"))]);
    damage(&db);
    let steps = Arc::new(AtomicUsize::new(0));
    // Installing and clearing need the connection itself, so both happen
    // outside the transaction's borrow.
    let count_progress = |db: &mut Connection| {
        let steps = Arc::clone(&steps);
        db.progress_handler(
            1,
            Some(move || {
                steps.fetch_add(1, Ordering::SeqCst);
                false
            }),
        )
        .unwrap();
    };

    count_progress(&mut db);
    let tx = db.transaction().unwrap();
    tx.execute_batch("COMMIT").unwrap();
    assert!(tx.is_autocommit());
    steps.store(0, Ordering::SeqCst);
    let ended = collect(&tx, "project", 1, 1);
    let ended_steps = steps.load(Ordering::SeqCst);
    drop(tx);
    db.progress_handler(0, None::<fn() -> bool>).unwrap();
    assert_eq!(ended, (Outcome::Incomplete(Stop::Snapshot), vec![]));
    assert_eq!(ended_steps, 0);

    // The control: under a live snapshot the same hook counts the walk.
    count_progress(&mut db);
    let tx = db.transaction().unwrap();
    assert!(!tx.is_autocommit());
    steps.store(0, Ordering::SeqCst);
    let active = collect(&tx, "project", 1, 1);
    let active_steps = steps.load(Ordering::SeqCst);
    drop(tx);
    db.progress_handler(0, None::<fn() -> bool>).unwrap();
    assert_eq!(active, (Outcome::Faulty, vec![named("a-fault")]));
    assert!(active_steps > 0);
}

#[test]
fn reports_snapshot_loss_after_a_continuing_sink_commits() {
    let mut db = conn();
    seed(&db, "project", &[("a-fault", "done", Some("skipped"))]);
    damage(&db);
    let tx = db.transaction().unwrap();

    let mut findings = Vec::new();
    let outcome = verify(
        &tx,
        "project",
        1,
        1,
        || false,
        |finding| {
            findings.push(finding);
            tx.execute_batch("COMMIT").unwrap();
            assert!(tx.is_autocommit());
            ControlFlow::Continue(())
        },
    );
    assert_eq!(outcome, Outcome::Incomplete(Stop::Snapshot));
    assert_eq!(findings, [named("a-fault")]);
}

#[test]
fn native_interrupt_keeps_prior_findings_and_only_the_result_code() {
    let mut db = conn();
    seed(
        &db,
        "project",
        &[
            ("a-fault", "done", Some("skipped")),
            ("b-fault", "done", Some("skipped")),
        ],
    );
    damage(&db);
    let interrupt = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&interrupt);
    db.progress_handler(1, Some(move || flag.load(Ordering::SeqCst)))
        .unwrap();
    let tx = db.transaction().unwrap();
    let mut findings = Vec::new();
    let outcome = verify(
        &tx,
        "project",
        2,
        2,
        || false,
        |finding| {
            findings.push(finding);
            interrupt.store(true, Ordering::SeqCst);
            ControlFlow::Continue(())
        },
    );
    interrupt.store(false, Ordering::SeqCst);
    drop(tx);
    db.progress_handler(0, None::<fn() -> bool>).unwrap();
    assert_eq!(
        outcome,
        Outcome::Incomplete(Stop::Sqlite(rusqlite::ffi::SQLITE_INTERRUPT))
    );
    assert_eq!(findings, [named("a-fault")]);
    assert_eq!(
        Stop::from(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT_INDEX),
            Some("synthetic private native diagnostic".into())
        )),
        Stop::Sqlite(rusqlite::ffi::SQLITE_CORRUPT_INDEX)
    );
}
