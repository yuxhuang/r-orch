//! The point read that classifies a diagnostic before its row is deleted.
use std::io::Write;

use orch_core::store::attention::DiagnosticClass;

use super::super::retries::{FIRST_DEADLINES, NEXT_DEADLINES, RetryDeadlinePage, read_deadlines};
use super::*;

fn insert(rig: &Rig, task: &str, error: Option<&str>) {
    rig.conn
        .execute(
            "INSERT INTO retry_queue (project_id,task_id,attempt,due_at,error) VALUES ('p',?1,1,10,?2)",
            params![task, error],
        )
        .unwrap();
}

fn class(rig: &Rig, task: &str) -> Option<DiagnosticClass> {
    let (due_at, unproved) = rig.reader("p").retry_point(task).unwrap().unwrap();
    assert_eq!(due_at, 10);
    unproved
}

#[test]
fn every_inline_text_within_the_bound_is_proved_readable() {
    let mut rig = rig();
    // NUL escapes to six bytes, which makes the largest document a write makes.
    for (task, text) in [
        ("empty", String::new()),
        ("plain", "a".repeat(65_536)),
        ("widest", "\0".repeat(65_536)),
    ] {
        rig.put("p", &retry(task, 1, 10, &text));
        assert_eq!(class(&rig, task), None, "{task}");
    }
    assert_eq!(rig.stored("p", "widest").len(), 393_235);
}

#[test]
fn a_value_past_the_proof_bound_is_not_fetched() {
    let rig = rig();
    let padded = |length: usize| {
        let document = r#"{"v":1,"inline":"x"}"#;
        format!("{document}{}", " ".repeat(length - document.len()))
    };
    insert(&rig, "at", Some(&padded(393_280)));
    insert(&rig, "over", Some(&padded(393_281)));
    assert_eq!(class(&rig, "at"), None);
    assert_eq!(class(&rig, "over"), Some(DiagnosticClass::UnverifiedBudget));
}

#[test]
fn point_reader_at_the_decoded_inline_limit() {
    use crate::blob::INLINE_TEXT_MAX_BYTES as LIMIT;

    let rig = rig();
    for (task, size, expected) in [
        ("below", LIMIT - 1, None),
        ("equal", LIMIT, None),
        ("above", LIMIT + 1, Some(DiagnosticClass::Damaged)),
    ] {
        // Escaped NULs exercise the decoder's scratch buffer. Even with one
        // byte over the decoded limit, SQLite still passes the document on.
        let document = serde_json::json!({"v": 1, "inline": "\0".repeat(size)}).to_string();
        insert(&rig, task, Some(&document));
        let reader = rig.reader("p");
        let mut stderr = std::io::stderr().lock();
        // The private allocator sampler measures just these calls. Query and
        // decode are measured together first, then the typed decoder alone.
        stderr
            .write_all(b"piece10:begin\n")
            .expect("begin point sample");
        let point = reader.retry_point(task);
        stderr
            .write_all(b"piece10:end\n")
            .expect("end point sample");
        stderr
            .write_all(b"piece10:begin\n")
            .expect("begin decode sample");
        let decoded = super::super::text::parse(&document);
        stderr
            .write_all(b"piece10:end\n")
            .expect("end decode sample");

        assert_eq!(point.expect("synthetic point read"), Some((10, expected)));
        match decoded {
            Ok(super::super::text::Stored::Inline(text)) => {
                assert!(expected.is_none(), "{size}");
                assert_eq!(text.len(), size);
                assert!(text.bytes().all(|byte| byte == 0));
            }
            Err(super::super::text::TextError::Corrupt("inline size")) => {
                assert_eq!(size, LIMIT + 1);
            }
            _ => panic!("unexpected decoding result at {size} bytes"),
        }
    }
}

#[test]
fn damage_is_claimed_only_for_a_demonstrated_defect() {
    use DiagnosticClass::{Damaged, UnverifiedRepresentation};
    let rig = rig();
    let over = format!(r#"{{"v":1,"inline":"{}"}}"#, "a".repeat(65_537));
    let cases = [
        ("null", None, Damaged),
        ("garbage", Some("plain text"), Damaged),
        ("neither", Some(r#"{"v":1}"#), Damaged),
        (
            "unknown",
            Some(r#"{"v":1,"inline":"x","extra":1}"#),
            Damaged,
        ),
        ("over", Some(over.as_str()), Damaged),
        (
            "later",
            Some(r#"{"v":3,"inline":"x"}"#),
            UnverifiedRepresentation,
        ),
        (
            "reshaped",
            Some(r#"{"v":3,"something":[1]}"#),
            UnverifiedRepresentation,
        ),
    ];
    for (task, error, _) in &cases {
        insert(&rig, task, *error);
    }
    for (task, _, expected) in &cases {
        assert_eq!(class(&rig, task), Some(*expected), "{task}");
    }
}

#[test]
fn an_external_text_is_unverified_without_reading_an_object_or_a_chunk() {
    let mut rig = rig();
    let text = "a".repeat(65_537);
    rig.put("p", &retry("t", 1, 10, &text));
    assert_eq!(class(&rig, "t"), Some(DiagnosticClass::UnverifiedExternal));
    // Neither a missing object nor a missing mapping changes the answer: a
    // classification that read either would see damage here.
    let hash = BlobHash::of(text.as_bytes()).to_string();
    std::fs::remove_file(rig.object_path(&hash)).unwrap();
    rig.conn.execute("DELETE FROM retry_blob_refs", []).unwrap();
    assert_eq!(class(&rig, "t"), Some(DiagnosticClass::UnverifiedExternal));
    assert!(rig.reader("p").read_retry("t").is_err());
}

#[test]
fn presence_and_the_point_are_project_local_and_check_scheduling_values() {
    let mut rig = rig();
    rig.put("p", &retry("t", 2, 10, "fine"));
    let reader = rig.reader("p");
    assert_eq!(reader.retry_point("t").unwrap(), Some((10, None)));
    assert_eq!(reader.retry_point("missing").unwrap(), None);
    assert_eq!(rig.reader("q").retry_point("t").unwrap(), None);
    for (task, attempt, due) in [("zero", 0, 1), ("early", 1, -1)] {
        rig.conn
            .execute(
                "INSERT INTO retry_queue (project_id,task_id,attempt,due_at,error) VALUES ('p',?1,?2,?3,'x')",
                params![task, attempt, due],
            )
            .unwrap();
        let reader = rig.reader("p");
        assert!(reader.retry_point(task).is_err(), "{task}");
    }
}

fn keys(page: &RetryDeadlinePage) -> Vec<(&str, i64)> {
    page.rows
        .iter()
        .map(|row| (row.task.as_str(), row.due_at))
        .collect()
}

fn cursor(task: &str, due_at: i64) -> RetryCursor {
    RetryCursor {
        task: task.into(),
        due_at,
    }
}

#[test]
fn deadline_pages_walk_the_project_by_deadline_then_task_bytes() {
    let mut rig = rig();
    for (task, due) in [("b", 10), ("a", 10), ("B", 10), ("early", 0), ("z", 11)] {
        rig.put("p", &retry(task, 1, due, "x"));
    }
    rig.put("q", &retry("other", 1, 0, "x"));
    let page = |after: Option<&RetryCursor>, limit| read_deadlines(&rig.conn, "p", after, limit);

    let all = [("early", 0), ("B", 10), ("a", 10), ("b", 10), ("z", 11)];
    for limit in [5, 1_000] {
        let whole = page(None, limit).expect("a synthetic read");
        assert_eq!(keys(&whole), all, "{limit}");
        assert_eq!(whole.next, None, "no row follows: {limit}");
    }
    let mut after = None;
    for (index, expected) in all.iter().enumerate() {
        let one = page(after.as_ref(), 1).expect("a synthetic read");
        assert_eq!(keys(&one), [*expected]);
        let last = index + 1 == all.len();
        assert_eq!(one.next.is_none(), last, "a cursor only when a row follows");
        after = one.next;
    }
    // Exclusive, also after a key that no row holds any more.
    let rest = page(Some(&cursor("aa", 10)), 1_000).expect("a synthetic read");
    assert_eq!(keys(&rest), [("b", 10), ("z", 11)]);
    assert_eq!(
        page(Some(&cursor("z", 11)), 2)
            .expect("a synthetic read")
            .rows,
        []
    );

    for limit in [0, 1_001] {
        assert!(page(None, limit).is_err(), "{limit}");
    }
    for bad in [cursor("", 1), cursor("a", -1)] {
        assert!(page(Some(&bad), 1).is_err(), "{bad:?}");
    }
}

#[test]
fn a_deadline_page_reads_no_diagnostic() {
    let mut rig = rig();
    let text = "a".repeat(65_537);
    rig.put("p", &retry("t", 1, 10, &text));
    insert(&rig, "null", None);
    insert(&rig, "torn", Some("plain text"));
    std::fs::remove_file(rig.object_path(&BlobHash::of(text.as_bytes()).to_string()))
        .expect("a synthetic read");
    rig.conn
        .execute("DELETE FROM retry_blob_refs", [])
        .expect("a synthetic read");
    // The diagnostic reader meets the damage that the deadline read passes by.
    assert!(rig.reader("p").read_retries(None, 10).is_err());
    let page = read_deadlines(&rig.conn, "p", None, 10).expect("a synthetic read");
    assert_eq!(keys(&page), [("null", 10), ("t", 10), ("torn", 10)]);

    // The statements the read runs, asked about their plan.
    for sql in [FIRST_DEADLINES, NEXT_DEADLINES] {
        let mut statement = rig
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .expect("a synthetic read");
        let values = vec![""; statement.parameter_count()];
        let plan: Vec<String> = statement
            .query_map(rusqlite::params_from_iter(values), |row| row.get(3))
            .expect("a synthetic read")
            .collect::<rusqlite::Result<_>>()
            .expect("a synthetic read");
        assert!(
            plan.iter().any(|step| step.contains("retries_due")),
            "{plan:?}"
        );
    }
}

#[test]
fn a_damaged_key_fails_the_page_that_returns_it_and_no_earlier_one() {
    for (task, attempt, due) in [("zero", 0, 20), ("wide", 1_i64 << 32, 20), ("", 1, 20)] {
        let mut rig = rig();
        rig.put("p", &retry("sound", 1, 10, "x"));
        rig.conn
            .execute(
                "INSERT INTO retry_queue (project_id,task_id,attempt,due_at,error) VALUES ('p',?1,?2,?3,'x')",
                params![task, attempt, due],
            )
            .expect("a synthetic read");
        // Only looked at to know that a page follows.
        let first = read_deadlines(&rig.conn, "p", None, 1).expect("a synthetic read");
        assert_eq!(keys(&first), [("sound", 10)], "{task:?}");
        let after = first.next.expect("another row");
        assert!(
            read_deadlines(&rig.conn, "p", Some(&after), 1).is_err(),
            "{task:?} {attempt}"
        );
        assert!(
            read_deadlines(&rig.conn, "p", None, 2).is_err(),
            "{task:?} {attempt}"
        );
    }
    let rig = rig();
    insert(&rig, "sound", Some("x"));
    rig.conn
        .execute(
            "INSERT INTO retry_queue (project_id,task_id,attempt,due_at,error) VALUES ('p','past',1,-1,'x')",
            [],
        )
        .expect("a synthetic read");
    assert!(read_deadlines(&rig.conn, "p", None, 1).is_err());
}
