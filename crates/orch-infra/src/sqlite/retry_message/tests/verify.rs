//! The report-everything check: every fault in one snapshot, nothing opened.
use std::ops::ControlFlow;

use rusqlite::ffi::ErrorCode;
use rusqlite::types::Type;

use super::super::retries::RetryVerifyStop;
use super::super::text::MAX_STORED_BYTES;
use super::super::{RetryFinding, TaskName};
use super::*;

/// Verification reads metadata only, so any use of the blob store is a defect.
struct NoObjects;

impl Objects for NoObjects {
    fn put(&self, _: &[u8]) -> Result<BlobHash, BlobError> {
        panic!("verification publishes nothing")
    }

    fn get(&self, _: &BlobHash) -> Result<Vec<u8>, BlobError> {
        panic!("verification opens no object")
    }
}

const SPLIT: u64 = 16_384;

/// The outcome and the findings handed over before it, an error included.
fn walk(conn: &Connection, project: &str) -> (Result<u64, SqliteError>, Vec<RetryFinding>) {
    let tx = conn.unchecked_transaction().unwrap();
    let mut found = Vec::new();
    let rows = RetryReader::with_objects(&tx, project, &NoObjects)
        .with_split(SPLIT)
        .verify_retries(usize::MAX, |finding| {
            found.push(finding);
            Ok(())
        });
    (rows.map(|status| status.continue_value().unwrap()), found)
}

fn verify(conn: &Connection, project: &str) -> Result<(u64, Vec<RetryFinding>), SqliteError> {
    let (rows, found) = walk(conn, project);
    Ok((rows?, found))
}

/// An indirect row of five chunks.
fn put_chunked(rig: &mut Rig, project: &str, task: &str, byte: &str) {
    let value = retry(task, 1, 1, &byte.repeat(70_000));
    let who = caller(project);
    let tx = rig.conn.transaction().unwrap();
    Retries::new(&tx, &who, &rig.blobs)
        .with_split(SPLIT)
        .put_retry(&value, 0)
        .unwrap();
    tx.commit().unwrap();
}

fn insert(
    conn: &Connection,
    project: &str,
    task: &str,
    attempt: i64,
    due: i64,
    error: Option<&str>,
) {
    conn.execute(
        "INSERT INTO retry_queue (project_id,task_id,attempt,due_at,error) VALUES (?1,?2,?3,?4,?5)",
        params![project, task, attempt, due, error],
    )
    .unwrap();
}

fn insert_chunk(conn: &Connection, project: &str, task: &str, ordinal: i64) {
    conn.execute(
        "INSERT INTO retry_blob_refs VALUES (?1,?2,?3,?4,1)",
        params![project, task, ordinal, BlobHash::of(b"x").to_string()],
    )
    .unwrap();
}

const INLINE: &str = r#"{"v":1,"inline":"ok"}"#;

fn id(task: &str) -> TaskName {
    TaskName::Id(task.into())
}

fn row(task: &str, check: &'static str) -> RetryFinding {
    RetryFinding::Row {
        task: id(task),
        check,
    }
}

fn headerless(task: &str, ordinal: i64) -> RetryFinding {
    RetryFinding::HeaderlessChunk {
        task: id(task),
        ordinal,
    }
}

fn orphan(task: &str, ordinal: i64) -> RetryFinding {
    RetryFinding::OrphanChunk {
        task: id(task),
        ordinal,
    }
}

#[test]
fn verification_accepts_valid_rows_of_every_form_without_opening_an_object() {
    let mut rig = rig();
    rig.put("p", &retry("inline", 1, 1, "short"));
    put_chunked(&mut rig, "p", "chunked", "a");
    put_chunked(&mut rig, "p", "repeat", "a");
    assert_eq!(verify(&rig.conn, "p").unwrap(), (3, Vec::new()));
    assert_eq!(verify(&rig.conn, "empty").unwrap(), (0, Vec::new()));
}

#[test]
fn every_simultaneous_fault_is_reported_and_later_rows_are_still_checked() {
    let mut rig = rig();
    insert(&rig.conn, "p", "a_inline", 1, 1, Some(INLINE));
    insert(&rig.conn, "p", "b_attempt", 0, 1, Some(INLINE));
    insert(&rig.conn, "p", "c_syntax", 1, 1, Some("not json"));
    insert(&rig.conn, "p", "d_missing", 1, 1, None);
    put_chunked(&mut rig, "p", "e_gap", "e");
    put_chunked(&mut rig, "p", "f_unregistered", "f");
    insert(&rig.conn, "p", "g_deadline", 1, -1, Some(INLINE));
    insert(
        &rig.conn,
        "p",
        "h_oversize",
        1,
        1,
        Some(&" ".repeat(MAX_STORED_BYTES + 1)),
    );
    put_chunked(&mut rig, "p", "z_valid", "z");
    rig.conn
        .execute(
            "DELETE FROM retry_blob_refs WHERE task_id='e_gap' AND ordinal=2",
            [],
        )
        .unwrap();
    rig.conn
        .execute(
            "DELETE FROM blobs WHERE sha256 IN
             (SELECT sha256 FROM retry_blob_refs WHERE task_id='f_unregistered')",
            [],
        )
        .unwrap();
    for (task, ordinal) in [("a_inline", 0), ("a_inline", 1), ("c_syntax", 0)] {
        insert_chunk(&rig.conn, "p", task, ordinal);
    }
    // Before, between and after the queue rows in key order.
    for (task, ordinal) in [("0_gone", 0), ("m_gone", 3), ("m_gone", 7), ("~gone", 0)] {
        insert_chunk(&rig.conn, "p", task, ordinal);
    }
    let before = rig.conn.total_changes();

    let (rows, found) = verify(&rig.conn, "p").unwrap();

    assert_eq!(rows, 9);
    assert_eq!(
        found,
        [
            headerless("a_inline", 0),
            headerless("a_inline", 1),
            row("b_attempt", "attempt"),
            row("c_syntax", "document syntax"),
            headerless("c_syntax", 0),
            row("d_missing", "missing diagnostic"),
            row("e_gap", "chunk order"),
            row("f_unregistered", "blob registration"),
            row("g_deadline", "deadline"),
            row("h_oversize", "document size"),
            orphan("0_gone", 0),
            orphan("m_gone", 3),
            orphan("m_gone", 7),
            RetryFinding::OrphanChunk {
                task: TaskName::Sha256(BlobHash::of(b"~gone")),
                ordinal: 0,
            },
        ]
    );
    assert_eq!(rig.conn.total_changes(), before);
    // The fail-fast check keeps its answer: the first damaged row in key order.
    is_corrupt(
        rig.reader("p").with_split(SPLIT).check_named_complete(),
        "attempt",
    );
}

#[test]
fn another_projects_rows_neither_show_nor_cover_anything() {
    let mut rig = rig();
    put_chunked(&mut rig, "p", "t", "a");
    // p's chunk rows of a task id that is inline in q are not q's.
    put_chunked(&mut rig, "p", "inline", "b");
    insert(&rig.conn, "q", "bad", 0, 1, Some(INLINE));
    insert(&rig.conn, "q", "inline", 1, 1, Some(INLINE));
    insert_chunk(&rig.conn, "q", "inline", 0);
    // p has a header for `t`; q's chunk row of the same task id is still orphaned.
    insert_chunk(&rig.conn, "q", "t", 0);

    assert_eq!(verify(&rig.conn, "p").unwrap(), (2, Vec::new()));
    assert_eq!(
        verify(&rig.conn, "q").unwrap(),
        (
            2,
            vec![
                row("bad", "attempt"),
                headerless("inline", 0),
                orphan("t", 0)
            ]
        )
    );
}

#[test]
fn findings_name_tasks_safely_and_repeat_no_stored_text() {
    let rig = rig();
    let longest = "a".repeat(128);
    let too_long = "b".repeat(129);
    let hostile = [
        "",
        "../../etc/passwd",
        "line\n\u{1b}[31m",
        too_long.as_str(),
    ];
    for task in hostile.iter().copied().chain([longest.as_str()]) {
        insert(&rig.conn, "p", task, 1, 1, Some("SECRET-PAYLOAD"));
    }
    insert_chunk(&rig.conn, "p", &longest, 0);

    let (rows, found) = verify(&rig.conn, "p").unwrap();

    assert_eq!(rows, 5);
    let hashed = |task: &str| TaskName::Sha256(BlobHash::of(task.as_bytes()));
    let check = |task: TaskName, check| RetryFinding::Row { task, check };
    assert_eq!(
        found,
        [
            check(hashed(""), "task id"),
            check(hashed("../../etc/passwd"), "document syntax"),
            check(id(&longest), "document syntax"),
            headerless(&longest, 0),
            check(hashed(&too_long), "document syntax"),
            check(hashed("line\n\u{1b}[31m"), "document syntax"),
        ]
    );
    let shown = format!("{found:?}");
    assert!(!shown.contains("SECRET"), "{shown}");
    assert!(!shown.contains("passwd"), "{shown}");
    assert!(!shown.contains(&BlobHash::of(b"x").to_string()), "{shown}");
}

#[test]
fn a_column_that_cannot_be_decoded_is_a_finding_and_the_walk_goes_on() {
    let rig = rig();
    rig.conn
        .execute_batch(
            "INSERT INTO retry_queue VALUES('p','a_text',1,1,CAST(x'80' AS TEXT));
             INSERT INTO retry_queue VALUES('p',CAST(x'62ff' AS TEXT),1,1,'{\"v\":1,\"inline\":\"ok\"}');",
        )
        .unwrap();
    insert(&rig.conn, "p", "c_valid", 1, 1, Some(INLINE));
    let hash = BlobHash::of(b"x").to_string();
    for task in ["CAST(x'62ff' AS TEXT)", "CAST(x'7aff' AS TEXT)"] {
        rig.conn
            .execute(
                &format!("INSERT INTO retry_blob_refs VALUES('p',{task},0,?1,1)"),
                [&hash],
            )
            .unwrap();
    }
    insert_chunk(&rig.conn, "p", "a_text", 0);

    let (rows, found) = verify(&rig.conn, "p").unwrap();

    assert_eq!(rows, 3);
    let undecodable = TaskName::Sha256(BlobHash::of(b"b\xff"));
    assert_eq!(
        found,
        [
            row("a_text", "column value"),
            headerless("a_text", 0),
            RetryFinding::Row {
                task: undecodable.clone(),
                check: "column value",
            },
            RetryFinding::HeaderlessChunk {
                task: undecodable,
                ordinal: 0,
            },
            RetryFinding::OrphanChunk {
                task: TaskName::Sha256(BlobHash::of(b"z\xff")),
                ordinal: 0,
            },
        ]
    );
}

#[test]
fn oversized_keys_are_redacted_and_later_findings_survive_the_incomplete_scan() {
    let rig = rig();
    // More bytes than the limit, but fewer characters. The NUL also makes a
    // text length check undercount the value.
    let oversized = format!("a\0{}", "é".repeat(MAX_STORED_BYTES / 2));
    let orphan_key = format!("m{oversized}");
    insert(&rig.conn, "p", &oversized, 1, 1, Some(INLINE));
    insert_chunk(&rig.conn, "p", &oversized, 0);
    insert_chunk(&rig.conn, "p", &orphan_key, 2);
    insert(&rig.conn, "p", "b", 0, 1, Some(INLINE));
    insert_chunk(&rig.conn, "p", "b", 0);
    insert_chunk(&rig.conn, "p", "z_gone", 0);
    let before = rig.conn.total_changes();

    let tx = rig.conn.unchecked_transaction().unwrap();
    let mut found = Vec::new();
    let status = RetryReader::with_objects(&tx, "p", &NoObjects)
        .verify_retries(7, |finding| {
            found.push(finding);
            Ok(())
        })
        .unwrap();

    assert_eq!(status, ControlFlow::Break(RetryVerifyStop::KeyBytes));
    assert_eq!(
        found,
        [
            RetryFinding::Row {
                task: TaskName::Oversized(oversized.len() as i64),
                check: "task key size",
            },
            row("b", "attempt"),
            headerless("b", 0),
            RetryFinding::OversizedChunkKey {
                bytes: oversized.len() as i64,
                ordinal: 0,
            },
            RetryFinding::OversizedChunkKey {
                bytes: orphan_key.len() as i64,
                ordinal: 2,
            },
            orphan("z_gone", 0),
        ]
    );
    assert_eq!(rig.conn.total_changes(), before);
}

#[test]
fn the_finding_budget_is_shared_by_all_findings_and_distinguishes_incomplete() {
    let rig = rig();
    insert(&rig.conn, "p", "a", 0, 1, Some(INLINE));
    insert_chunk(&rig.conn, "p", "a", 0);
    insert_chunk(&rig.conn, "p", "gone", 0);
    let tx = rig.conn.unchecked_transaction().unwrap();
    let reader = RetryReader::with_objects(&tx, "p", &NoObjects);
    let expected = [row("a", "attempt"), headerless("a", 0), orphan("gone", 0)];
    for cap in 0..=expected.len() {
        let mut found = Vec::new();
        let status = reader
            .verify_retries(cap, |finding| {
                found.push(finding);
                Ok(())
            })
            .unwrap();

        assert_eq!(found, expected[..cap]);
        if cap < expected.len() {
            assert_eq!(status, ControlFlow::Break(RetryVerifyStop::Findings));
        } else {
            assert_eq!(status.continue_value(), Some(1));
        }
    }
}

/// Rebuilds the empty reference table without `STRICT`, so that it can hold the
/// incompatible storage that the shipped table refuses on write.
fn allow_any_ordinal(conn: &Connection) {
    let strict: String = conn
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name='retry_blob_refs'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let loose = strict.replace("STRICT, WITHOUT ROWID", "WITHOUT ROWID");
    assert_ne!(loose, strict);
    conn.execute_batch(&format!("DROP TABLE retry_blob_refs; {loose}"))
        .unwrap();
}

/// A chunk row whose ordinal is no integer. It sorts between ordinals 0 and 1.
fn insert_unreadable_chunk(conn: &Connection, project: &str, task: &str) {
    conn.execute(
        "INSERT INTO retry_blob_refs VALUES (?1,?2,0.5,?3,1)",
        params![project, task, BlobHash::of(b"x").to_string()],
    )
    .unwrap();
}

fn remove_unreadable_chunks(conn: &Connection) {
    let removed = conn
        .execute(
            "DELETE FROM retry_blob_refs WHERE typeof(ordinal)='real'",
            [],
        )
        .unwrap();
    assert_eq!(removed, 1);
}

fn is_unreadable_ordinal(result: Result<u64, SqliteError>, column: usize) {
    assert!(
        matches!(
            &result,
            Err(SqliteError::Sql(rusqlite::Error::InvalidColumnType(index, name, Type::Real)))
                if *index == column && name == "ordinal"
        ),
        "{result:?}"
    );
}

// A stray chunk row has nothing but its key to be reported by. An ordinal that
// cannot be decoded is therefore incompatible storage and ends the walk: the
// error is returned, no finding stands for the row, and the findings handed over
// before it are not the whole of them.
#[test]
fn an_unreadable_headerless_ordinal_ends_the_walk_before_later_faults() {
    let rig = rig();
    allow_any_ordinal(&rig.conn);
    insert(&rig.conn, "p", "a", 1, 1, Some(INLINE));
    insert_chunk(&rig.conn, "p", "a", 0);
    insert_unreadable_chunk(&rig.conn, "p", "a");
    // Readable faults after it: of the same task, a later row and an orphan.
    insert_chunk(&rig.conn, "p", "a", 1);
    insert(&rig.conn, "p", "b", 0, 1, Some(INLINE));
    insert_chunk(&rig.conn, "p", "gone", 0);

    let (rows, found) = walk(&rig.conn, "p");

    is_unreadable_ordinal(rows, 0);
    assert_eq!(found, [headerless("a", 0)]);
    // Without that one row the walk completes and reports each later fault.
    remove_unreadable_chunks(&rig.conn);
    assert_eq!(
        verify(&rig.conn, "p").unwrap(),
        (
            2,
            vec![
                headerless("a", 0),
                headerless("a", 1),
                row("b", "attempt"),
                orphan("gone", 0),
            ]
        )
    );
}

#[test]
fn an_unreadable_orphan_ordinal_ends_the_walk_before_later_faults() {
    let rig = rig();
    allow_any_ordinal(&rig.conn);
    insert(&rig.conn, "p", "b", 0, 1, Some(INLINE));
    insert_chunk(&rig.conn, "p", "gone", 0);
    insert_unreadable_chunk(&rig.conn, "p", "gone");
    insert_chunk(&rig.conn, "p", "gone", 1);
    insert_chunk(&rig.conn, "p", "later", 0);

    let (rows, found) = walk(&rig.conn, "p");

    is_unreadable_ordinal(rows, 1);
    assert_eq!(found, [row("b", "attempt"), orphan("gone", 0)]);
    remove_unreadable_chunks(&rig.conn);
    assert_eq!(
        verify(&rig.conn, "p").unwrap(),
        (
            1,
            vec![
                row("b", "attempt"),
                orphan("gone", 0),
                orphan("gone", 1),
                orphan("later", 0),
            ]
        )
    );
}

// Under a readable header the chunk is not stray: the same value is damage of
// that row, which is a finding, and the walk goes on.
#[test]
fn an_unreadable_ordinal_under_a_header_is_a_finding_and_the_walk_goes_on() {
    let mut rig = rig();
    allow_any_ordinal(&rig.conn);
    put_chunked(&mut rig, "p", "a", "a");
    let changed = rig
        .conn
        .execute("UPDATE retry_blob_refs SET ordinal=0.5 WHERE ordinal=1", [])
        .unwrap();
    assert_eq!(changed, 1);
    insert(&rig.conn, "p", "b", 0, 1, Some(INLINE));

    assert_eq!(
        verify(&rig.conn, "p").unwrap(),
        (2, vec![row("a", "column value"), row("b", "attempt")])
    );
}

#[test]
fn verification_requires_one_callers_snapshot() {
    let rig = rig();
    let result = RetryReader::with_objects(&rig.conn, "p", &NoObjects)
        .verify_retries(usize::MAX, |finding| panic!("{finding:?}"));
    assert!(
        matches!(result, Err(SqliteError::TransactionAborted)),
        "{result:?}"
    );
}

#[test]
fn verification_refuses_a_read_only_snapshot_before_the_retry_walk() {
    let (_temp, data) = test_data();
    let writer = crate::sqlite::open_connection(
        &data,
        crate::sqlite::ConnectionRole::Writer,
        crate::sqlite::Synchronous::Normal,
    )
    .unwrap();
    writer.execute_batch(migrations::INITIAL_SCHEMA).unwrap();
    writer
        .execute_batch(include_str!("../../migrations/007_retry_occurrences.sql"))
        .unwrap();
    // The walk would report this row, so no finding means it did not start.
    insert(&writer, "p", "t", 0, 1, Some(INLINE));

    let reader = crate::sqlite::open_connection(
        &data,
        crate::sqlite::ConnectionRole::Reader,
        crate::sqlite::Synchronous::Normal,
    )
    .unwrap();
    let snapshot = reader.unchecked_transaction().unwrap();
    let result = RetryReader::with_objects(&snapshot, "p", &NoObjects)
        .verify_retries(usize::MAX, |finding| {
            panic!("unexpected retry finding: {finding:?}")
        });
    assert_eq!(
        result.unwrap(),
        ControlFlow::Break(RetryVerifyStop::ReadOnly)
    );
    assert!(!snapshot.is_autocommit());
}

#[test]
fn a_report_failure_on_any_kind_of_finding_stops_the_walk_and_is_returned() {
    let rig = rig();
    insert(&rig.conn, "p", "a", 0, 1, Some(INLINE));
    insert_chunk(&rig.conn, "p", "a", 0);
    insert_chunk(&rig.conn, "p", "gone", 0);
    insert_chunk(&rig.conn, "p", "gone", 1);
    let tx = rig.conn.unchecked_transaction().unwrap();
    // The row, its headerless chunk row, then the first of two orphans.
    for failing in 1..=3 {
        let mut calls = 0;
        let result =
            RetryReader::with_objects(&tx, "p", &NoObjects).verify_retries(usize::MAX, |_| {
                calls += 1;
                if calls == failing {
                    Err(SqliteError::Overloaded)
                } else {
                    Ok(())
                }
            });
        assert!(matches!(result, Err(SqliteError::Overloaded)), "{result:?}");
        assert_eq!(calls, failing);
    }
}

fn error_code(result: Result<impl std::fmt::Debug, SqliteError>) -> ErrorCode {
    match result {
        Err(SqliteError::Sql(rusqlite::Error::SqliteFailure(failure, _))) => failure.code,
        other => panic!("expected a native read failure, got {other:?}"),
    }
}

// An interrupted read proves nothing about the row it stopped at, and it must
// not end as a short report that looks complete.
#[test]
fn an_interrupted_walk_is_an_error_and_not_a_finding() {
    let rig = rig();
    insert(&rig.conn, "p", "a", 0, 1, Some(INLINE));
    insert(&rig.conn, "p", "b", 0, 1, Some(INLINE));
    let tx = rig.conn.unchecked_transaction().unwrap();
    let interrupt = tx.get_interrupt_handle();
    let mut found = Vec::new();
    let result =
        RetryReader::with_objects(&tx, "p", &NoObjects).verify_retries(usize::MAX, |finding| {
            found.push(finding);
            interrupt.interrupt();
            Ok(())
        });
    assert_eq!(error_code(result), ErrorCode::OperationInterrupted);
    assert_eq!(found, [row("a", "attempt")]);
}

#[test]
fn a_failed_chunk_read_is_an_error_and_not_a_bad_row() {
    let mut rig = rig();
    put_chunked(&mut rig, "p", "t", "a");
    rig.conn.execute_batch("DROP TABLE blobs").unwrap();
    let tx = rig.conn.unchecked_transaction().unwrap();
    let result = RetryReader::with_objects(&tx, "p", &NoObjects)
        .with_split(SPLIT)
        .verify_retries(usize::MAX, |finding| panic!("{finding:?}"));
    assert_eq!(error_code(result), ErrorCode::Unknown);
}

#[test]
fn sqlite_damage_finding_precedes_retry_findings() {
    for table in ["retry_queue", "retry_blob_refs"] {
        let (_temp, data) = test_data();
        let open = || {
            crate::sqlite::open_connection(
                &data,
                crate::sqlite::ConnectionRole::Writer,
                crate::sqlite::Synchronous::Normal,
            )
            .unwrap()
        };
        let conn = open();
        conn.execute_batch(migrations::INITIAL_SCHEMA).unwrap();
        conn.execute_batch(include_str!("../../migrations/007_retry_occurrences.sql"))
            .unwrap();
        insert(&conn, "p", "t", 0, 1, Some(INLINE));
        insert_chunk(&conn, "p", "gone", 0);
        assert_eq!(
            verify(&conn, "p").unwrap(),
            (1, vec![row("t", "attempt"), orphan("gone", 0)])
        );
        drop(conn);
        crate::sqlite::corrupt_root_page(&data, table);
        let conn = open();
        let tx = conn.unchecked_transaction().unwrap();
        let result = RetryReader::with_objects(&tx, "p", &NoObjects)
            .verify_retries(usize::MAX, |finding| {
                panic!("unexpected retry finding: {finding:?}")
            });
        assert_eq!(
            result.unwrap(),
            ControlFlow::Break(RetryVerifyStop::IntegrityCheck),
            "{table}"
        );
    }
}
