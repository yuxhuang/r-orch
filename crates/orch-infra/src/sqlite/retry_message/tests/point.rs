//! The point read that classifies a diagnostic before its row is deleted.
use orch_core::store::attention::DiagnosticClass;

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
