use super::*;
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::v3::db_status::DbStatusFrame;
use orch_proto::v3::db_verify::{DbVerifyFrame, MAX_FINDING_BYTES, MAX_FINDINGS};
use serde_json::{Value, json};

const STATUS: &str = include_str!("../../../../../../fixtures/storage/db-status-v3.json");

fn verification() -> Value {
    json!({
        "requested": {"quick": true, "blobs": true},
        "checks": {"integrity": true, "foreign_keys": true, "invariants": true, "blobs": true},
        "findings": [],
        "stop": null,
    })
}

fn reply(
    args: &[&str],
    result: &str,
    format: Option<StructuredFormat>,
) -> Result<DbOutput, ErrorBody> {
    parse(args)
        .unwrap()
        .render(&raw(result), &Styles::plain(), format)
}

#[test]
fn status_and_verify_requests_match_the_daemon_decoder() {
    let status = line(&["status"]);
    assert_eq!(status, r#"{"id":7,"req":{"op":"db.status","args":{}}}"#);
    assert_eq!(
        parse(&["status"]).unwrap().request(id()).unwrap(),
        DbRequest::Status(DbStatusFrame::decode(status.as_bytes()).unwrap()),
    );

    for (args, quick, blobs) in [
        (&["verify"][..], false, false),
        (&["verify", "--quick"], true, false),
        (&["verify", "--blobs"], false, true),
        (&["verify", "--blobs", "--quick"], true, true),
    ] {
        let verify = line(args);
        assert_eq!(
            verify,
            format!(
                r#"{{"id":7,"req":{{"op":"db.verify","args":{{"quick":{quick},"blobs":{blobs}}}}}}}"#
            ),
        );
        assert_eq!(
            parse(args).unwrap().request(id()).unwrap(),
            DbRequest::Verify(DbVerifyFrame::decode(verify.as_bytes()).unwrap()),
        );
    }
}

#[test]
fn status_and_verify_accept_only_their_arguments_and_stay_unregistered() {
    for args in [
        &["status", "elsewhere"][..],
        &["status", "--quick"],
        &["verify", "--quick=false"],
        &["verify", "--blobs", "--blobs"],
        &["verify", "--limit", "1"],
    ] {
        assert!(parse(args).is_err(), "{args:?}");
    }
    for subcommand in ["status", "verify"] {
        assert_eq!(
            crate::tree::Cli::try_parse_from(["orch", "db", subcommand])
                .unwrap_err()
                .kind(),
            clap::error::ErrorKind::InvalidSubcommand,
        );
    }
    assert!(crate::tree::Cli::command().find_subcommand("db").is_none());
}

#[test]
fn status_shows_the_facts_and_the_unavailable_reasons() {
    let args = &["status"];
    let output = reply(args, STATUS, None).unwrap();
    assert_eq!(output.exit_code, 0);
    for line in [
        "Tasks: 3",
        "Database size: 8192 bytes",
        "WAL backlog: 0 bytes",
        "WAL file size: unavailable (absent)",
        "Workspaces space: unavailable (timed_out)",
        "Job runs since the daemon started",
        "leases.expire: 100 ms",
        "Recorded 1.0 state files",
        "agents/_index.json: unchanged, 81 bytes",
        "state.json: changed, 120 bytes",
        "tasks/_index.json: absent",
    ] {
        assert!(output.stdout.contains(line), "{line}");
    }
    let mut status: Value = serde_json::from_str(STATUS).unwrap();
    status["wal_backlog_bytes"] = Value::Null;
    status["oldest_read_ms"] = json!(0);
    status["writer_sync"] = json!("normal");
    status["journal_mode"] = json!("w\x1b\u{202e}al");
    let text = reply(args, &status.to_string(), None).unwrap().stdout;
    assert!(text.contains("Journal mode: w\\u{1b}\\u{202e}al"));
    assert!(text.contains("Writer sync: normal"));
    assert!(text.contains("WAL backlog: unavailable"));
    assert!(text.contains("Oldest read: 0 ms"));
    assert_structured(args, &status, 0);

    status["legacy_changes"] = json!({"unavailable": "root_changed"});
    assert!(
        reply(args, &status.to_string(), None)
            .expect("valid unavailable comparison")
            .stdout
            .contains("not compared (root_changed)")
    );
    status["import_record"]["imported"]["files"] = json!([]);
    status["legacy_changes"] = json!({"value": []});
    assert!(
        reply(args, &status.to_string(), None)
            .expect("valid empty import inventory")
            .stdout
            .contains("none recorded")
    );
    status["import_record"] = json!("none");
    status["legacy_changes"] = json!({"unavailable": "no_import"});
    assert!(
        reply(args, &status.to_string(), None)
            .expect("valid no-import report")
            .stdout
            .contains("no import recorded")
    );
}

#[test]
fn verify_reports_clean_faulty_and_incomplete_outcomes() {
    let args = &["verify", "--quick", "--blobs"];
    let mut report = verification();
    let clean = reply(args, &report.to_string(), None).unwrap();
    assert_eq!(clean.exit_code, 0);
    assert_eq!(
        clean.stdout,
        "  Quick check: complete\n  Foreign keys: complete\n  Storage invariants: complete\n  Blob files: complete\n  No faults found.\n"
    );
    assert_structured(args, &report, 0);

    report["findings"] = json!([
        {"kind": "no_matching_run", "lease": {"id": "lease_alpha"}},
        {"kind": "foreign_key", "table": {"id": "tasks"}, "row": "unavailable", "constraint": 2},
    ]);
    let faulty = reply(args, &report.to_string(), None).unwrap();
    assert_eq!(faulty.exit_code, 1);
    assert!(
        faulty
            .stdout
            .contains(r#""kind":"no_matching_run","lease":{"id":"lease_alpha"}"#)
    );
    assert!(faulty.stdout.contains(
        r#""kind":"foreign_key","table":{"id":"tasks"},"row":"unavailable","constraint":2"#
    ));
    assert!(!faulty.stdout.contains("No faults"));
    assert_structured(args, &report, 1);

    report["checks"]["blobs"] = json!(false);
    report["stop"] = json!("finding_limit");
    let partial = reply(args, &report.to_string(), None).unwrap();
    assert_eq!(partial.exit_code, 1);
    assert!(partial.stdout.contains("Blob files: incomplete"));
    assert!(
        partial
            .stdout
            .contains("Verification stopped: finding limit reached.")
    );
    assert!(partial.stdout.contains("lease_alpha"));
    assert_structured(args, &report, 1);

    report["requested"] = json!({"quick": false, "blobs": false});
    report["findings"] = json!([]);
    report["stop"] = json!("snapshot_expired");
    let interrupted = reply(&["verify"], &report.to_string(), None).unwrap();
    assert_eq!(interrupted.exit_code, 1);
    assert!(interrupted.stdout.contains("Integrity check: complete"));
    assert!(interrupted.stdout.contains("Blob files: not requested"));
    assert!(!interrupted.stdout.contains("No faults"));
    assert_structured(&["verify"], &report, 1);
}

/// The daemon's answer for a registration it cannot read: only the object check
/// is unfinished, and the command still fails.
#[test]
fn verify_exits_nonzero_where_only_the_object_check_is_unfinished() {
    let args = &["verify", "--blobs"];
    let mut report = verification();
    report["requested"] = json!({"quick": false, "blobs": true});
    report["checks"]["blobs"] = json!(false);
    report["findings"] = json!([{"kind": "missing_blob", "hash": "0".repeat(64)}]);
    report["stop"] = json!("read_failed");
    let output = reply(args, &report.to_string(), None).unwrap();
    assert_eq!(output.exit_code, 1);
    assert!(output.stdout.contains("Blob files: incomplete"));
    assert!(output.stdout.contains("Verification stopped: read failed."));
    assert!(output.stdout.contains(r#""kind":"missing_blob""#));
    assert!(!output.stdout.contains("No faults"));
    assert_structured(args, &report, 1);
}

fn assert_structured(args: &[&str], expected: &Value, exit_code: u8) {
    for format in [StructuredFormat::Json, StructuredFormat::Yaml] {
        let output = reply(args, &expected.to_string(), Some(format)).unwrap();
        assert_eq!(output.exit_code, exit_code);
        assert!(!output.stdout.contains(['\x1b', '\u{202e}']));
        let back: Value = match format {
            StructuredFormat::Json => serde_json::from_str(&output.stdout).unwrap(),
            StructuredFormat::Yaml => serde_yaml_ng::from_str(&output.stdout).unwrap(),
        };
        assert_eq!(&back, expected, "{args:?} {format:?}");
    }
}

fn unreadable_reply(args: &[&str], result: &str) {
    for format in [
        None,
        Some(StructuredFormat::Json),
        Some(StructuredFormat::Yaml),
    ] {
        let error = reply(args, result, format).unwrap_err();
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.exit_code, 1);
        assert_eq!(error.execution, Execution::Completed);
        assert_eq!(
            error.message.as_str(),
            format!("cannot read the daemon's db.{} result", args[0]),
        );
    }
}

#[test]
fn status_refuses_wrong_shapes_missing_fields_and_excessive_bytes() {
    for data in [
        "[]".to_owned(),
        STATUS.replace("  \"oldest_read_ms\": null,\n", ""),
        STATUS.replace(r#""wal""#, r#""seventeen_bytes__""#),
        STATUS.replace("tasks/_index.json", "elsewhere"),
        format!(
            "{{{}{}}}",
            " ".repeat(MAX_FRAME_BYTES),
            &STATUS.trim()[1..STATUS.trim().len() - 1]
        ),
    ] {
        unreadable_reply(&["status"], &data);
    }
}

#[test]
fn verify_refuses_wrong_request_malformed_findings_and_excessive_bounds() {
    let args = &["verify", "--quick", "--blobs"];
    let mut report = verification();
    unreadable_reply(&["verify"], &report.to_string());
    report["checks"]["foreign_keys"] = json!(false);
    unreadable_reply(args, &report.to_string());
    report["stop"] = json!("cancelled");
    report["findings"] = json!([{"kind": "no_matching_run", "lease": {"id": "bad\x1b"}}]);
    unreadable_reply(args, &report.to_string());
    report["findings"] = json!([["no_matching_run", "unavailable"]]);
    unreadable_reply(args, &report.to_string());

    let item = json!({"kind": "integrity_damage"});
    report["stop"] = json!("finding_limit");
    report["findings"] = json!(vec![item.clone(); MAX_FINDINGS]);
    assert_eq!(reply(args, &report.to_string(), None).unwrap().exit_code, 1);
    report["findings"] = json!(vec![item; MAX_FINDINGS + 1]);
    unreadable_reply(args, &report.to_string());
    report["findings"] = json!([]);
    let byte_limit = |n| {
        let array = format!("[{}]", " ".repeat(n - 2));
        report
            .to_string()
            .replace(r#""findings":[]"#, &format!(r#""findings":{array}"#))
    };
    assert_eq!(
        reply(args, &byte_limit(MAX_FINDING_BYTES), None)
            .unwrap()
            .exit_code,
        1
    );
    unreadable_reply(args, &byte_limit(MAX_FINDING_BYTES + 1));
}
