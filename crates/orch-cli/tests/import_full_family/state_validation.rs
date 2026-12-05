//! Signed state refusals run before fresh destination creation or retained writes.
use super::legacy_runs::run;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};

fn snapshot(root: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        if !dir.exists() {
            continue;
        }
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                assert!(entry.file_type().unwrap().is_file());
                files.insert(
                    entry.path().strip_prefix(root).unwrap().to_owned(),
                    fs::read(entry.path()).unwrap(),
                );
            }
        }
    }
    files
}

// The owner's destination-only exception allows SQLite WAL housekeeping;
// preserve every other file and compare all logical rows as well.
fn destination_snapshot(root: &Path) -> (BTreeMap<std::path::PathBuf, Vec<u8>>, Value) {
    let mut files = snapshot(root);
    let database = files
        .keys()
        .find(|p| p.file_name().is_some_and(|n| n == "orch.db"))
        .cloned();
    let rows = if let Some(db) = database {
        files.remove(&db.with_extension("db-wal"));
        files.remove(&db.with_extension("db-shm"));
        super::completion::all_rows(&root.join(db))
    } else {
        Value::Null
    };
    (files, rows)
}

#[test]
fn signed_q3_refusals_have_dry_write_parity_and_preserve_fresh_and_retained_destinations() {
    for retained in [false, true] {
        for (state, rule) in [
            (
                json!({"stats":{"total_runs":9223372036854775808u64}}),
                "state_total_range",
            ),
            (
                json!({"stats":{"total_tokens":{"input":i64::MAX,"output":1}}}),
                "state_total_sum",
            ),
            (
                json!({"stats":{"total_tokens":{"input":4,"total":3}}}),
                "state_total_mismatch",
            ),
            (
                json!({"retry_queue":[{"task_id":"t","attempt":0,"due_at":"bad","error":"private body"}]}),
                "state_retry_attempt",
            ),
            (
                json!({"retry_queue":[{"task_id":"t","attempt":1,"due_at":"bad","error":"private body"},{"task_id":"t","attempt":1,"due_at":"different","error":"private body"}]}),
                "state_retry_conflict",
            ),
        ] {
            let root = tempfile::tempdir().unwrap();
            let orch = root.path().join("source/.orchestry");
            fs::create_dir_all(orch.join("templates")).unwrap();
            fs::write(orch.join("templates/plain.md"), "original template").unwrap();
            if retained {
                super::legacy_runs::unfinished(root.path(), &[]);
                fs::write(orch.join("templates/new.md"), "must never persist").unwrap();
            }
            let bytes = serde_json::to_vec(&state).unwrap();
            fs::write(orch.join("state.json"), &bytes).unwrap();
            let source_before = snapshot(&orch);
            let data_before = destination_snapshot(&root.path().join("data"));
            let dry = run(root.path(), &["--dry-run", "--resume"], 2);
            let write = run(root.path(), &["--resume"], 2);
            assert_eq!(dry["preflight"], write["preflight"]);
            assert_eq!(write["imported"], 0);
            assert_eq!(write["unfinished"], false);
            assert!(
                write["preflight"]["refusals"]["listed"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["rule"] == rule)
            );
            assert!(
                !serde_json::to_string(&write)
                    .unwrap()
                    .contains("private body")
            );
            assert_eq!(snapshot(&orch), source_before);
            assert_eq!(destination_snapshot(&root.path().join("data")), data_before);
            if !retained {
                assert!(!root.path().join("data").exists());
            }
            assert!(!root.path().join("source/.orch-project").exists());
        }
    }
}

#[test]
fn signed_q3_long_retry_errors_and_arbitrary_precision_deadlines_are_valid_preview_inputs() {
    let root = tempfile::tempdir().unwrap();
    let orch = root.path().join("source/.orchestry");
    fs::create_dir_all(&orch).unwrap();
    let entry = json!({"task_id":"t","attempt":1,"due_at":"1970-01-01T00:00:00.0000000000000000001Z","error":"é錯\n".repeat(20000)});
    fs::write(
        orch.join("state.json"),
        serde_json::to_vec(&json!({"retry_queue":[entry,entry],"onboardingCompleted":false}))
            .unwrap(),
    )
    .unwrap();
    let before = snapshot(&orch);
    let result: Value = run(root.path(), &["--dry-run"], 0);
    assert_eq!(result["preflight"]["counts"]["retry_entries"], 2);
    assert_eq!(result["preflight"]["counts"]["retry_duplicate_entries"], 1);
    assert_eq!(result["preflight"]["counts"]["retry_rounded_deadlines"], 1);
    assert_eq!(snapshot(&orch), before);
    assert!(!root.path().join("data").exists());
}

#[test]
fn retry_preview_preserves_source_deadline_grammar_without_destination_writes() {
    let root = tempfile::tempdir().unwrap();
    let orch = root.path().join("source/.orchestry");
    fs::create_dir_all(&orch).unwrap();
    let dates = [
        "2050-01-01",
        "2050-01-01T00:00Z",
        "2050-01-01 00:00:00Z",
        "2050-01-01T00:00:00+0000",
        "+002050-01-01T00:00:00Z",
        "2050-01-01T24:00:00Z",
        "2050-02-30T00:00:00Z",
        "+010000-01-01T00:00:00Z",
        "1900-02-29T00:00:00Z",
        "2016-12-31T23:59:60Z",
        "+010000-01-01T00:00:00.000000000001+0000",
    ];
    let entries: Vec<_> = dates.iter().enumerate().map(|(index, date)| {
        json!({"task_id":format!("task-{index}"),"attempt":1,"due_at":date,"error":"private error"})
    }).collect();
    fs::write(
        orch.join("state.json"),
        serde_json::to_vec(&json!({"retry_queue":entries})).unwrap(),
    )
    .unwrap();
    let before = snapshot(&orch);
    let result = run(root.path(), &["--dry-run"], 0);
    let counts = &result["preflight"]["counts"];
    assert_eq!(counts["retry_entries"], dates.len());
    assert_eq!(counts["retry_unparseable_deadlines"], 1);
    assert_eq!(counts["retry_pre_epoch_deadlines"], 1);
    assert_eq!(counts["retry_rounded_deadlines"], 1);
    assert_eq!(snapshot(&orch), before);
    assert!(!root.path().join("data").exists());
    assert!(!root.path().join("source/.orch-project").exists());
}
