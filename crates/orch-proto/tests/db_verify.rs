use orch_proto::frame::{MAX_FRAME_BYTES, RequestFrame};
use orch_proto::ndjson;
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::db_export::Sha256Hex;
use orch_proto::v3::db_verify::{
    Checks, DbVerifyArgs, DbVerifyFrame, DbVerifyResult, DiagnosticId, Finding, Findings,
    MAX_FINDING_BYTES, MAX_FINDINGS, Name, OP, Stop,
};
use orch_proto::v3::key::{KeyRule, key_rule};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use orch_proto::v3::response::OkFrame3;
use serde_json::value::to_raw_value;
use std::ops::ControlFlow;

const FRAME: &str = r#"{"id":7,"req":{"op":"db.verify","args":{"quick":true,"blobs":true}}}"#;
const ARGS: DbVerifyArgs = DbVerifyArgs {
    quick: true,
    blobs: true,
};
const CHECKED: Checks = Checks {
    integrity: true,
    foreign_keys: true,
    invariants: true,
    blobs: true,
};
const FOREIGN_KEY: &str =
    r#"{"kind":"foreign_key","table":{"id":"tasks"},"row":{"id":"row_1"},"constraint":0}"#;

fn result_json(list: &str) -> String {
    format!(
        r#"{{"requested":{{"quick":true,"blobs":true}},"checks":{{"integrity":true,"foreign_keys":true,"invariants":true,"blobs":true}},"findings":{list},"stop":null}}"#
    )
}

fn read_result(json: &str) -> serde_json::Result<DbVerifyResult> {
    serde_json::from_str(json)
}

#[test]
fn verify_round_trips_within_the_terminal_frame_and_stays_dormant() {
    let frame = DbVerifyFrame::decode(FRAME.as_bytes()).unwrap();
    assert_eq!(serde_json::to_string(&frame).unwrap(), FRAME);
    assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
    assert_eq!(orch_proto::v3::class_of(OP), Some(OpClass::Read));
    assert_eq!(key_rule(OP, OpClass::Read), KeyRule::Ignored);
    assert!(!CATALOGUE.iter().any(|(op, _)| *op == OP));
    assert!(serde_json::from_str::<RequestFrame>(FRAME).is_err());
    assert!(RequestFrame3::decode(FRAME.as_bytes()).is_err());

    let mut findings = Findings::default();
    let finding = Finding::FinishedRun {
        lease: Name::Id(DiagnosticId::try_from("lease_task".to_owned()).unwrap()),
    };
    assert_eq!(findings.push(finding.clone()), ControlFlow::Continue(()));
    let result = DbVerifyResult::finish(ARGS, CHECKED, findings, None).unwrap();
    let reply = OkFrame3::applied(frame.id, to_raw_value(&result).unwrap(), 5);
    let line = ndjson::encode(&reply, MAX_FRAME_BYTES).unwrap();
    let decoded: OkFrame3 = ndjson::decode(&line).unwrap();
    assert_eq!(read_result(decoded.ok.get()).unwrap(), result);
    assert_eq!(result.findings(), &[finding]);
    assert!(!result.is_clean_for(ARGS));
}

#[test]
fn verify_request_refuses_invalid_or_non_object_members() {
    for args in [
        "{}",
        "null",
        "[true,true]",
        r#"{"quick":true}"#,
        r#"{"quick":true,"quick":true,"blobs":false}"#,
        r#"{"quick":true,"blobs":false,"blobs":false}"#,
        r#"{"quick":true,"blobs":false,"path":"test"}"#,
        r#"{"quick":"true","blobs":false}"#,
        r#"{"quick":true,"blobs":null}"#,
    ] {
        let line = format!(r#"{{"id":7,"req":{{"op":"db.verify","args":{args}}}}}"#);
        assert_eq!(
            DbVerifyFrame::decode(line.as_bytes()),
            Err(RequestError::Arguments)
        );
    }
    let mut line = FRAME.as_bytes().to_vec();
    line.resize(MAX_FRAME_BYTES, b' ');
    assert!(DbVerifyFrame::decode(&line).is_ok());
    line.push(b' ');
    assert_eq!(DbVerifyFrame::decode(&line), Err(RequestError::TooLarge));
}

#[test]
fn verify_count_limit_keeps_the_prefix_and_forces_an_incomplete_report() {
    let mut findings = Findings::default();
    assert_eq!(MAX_FINDINGS, 100);
    let list = format!("[{}]", [FOREIGN_KEY; 100].join(","));
    let finding = serde_json::from_str::<Finding>(FOREIGN_KEY).unwrap();
    for _ in 0..100 {
        assert_eq!(findings.push(finding.clone()), ControlFlow::Continue(()));
    }
    let exact = read_result(&result_json(&list)).unwrap();
    assert_eq!(exact.findings().len(), 100);
    assert_eq!(exact.stop(), None);

    let extra = format!("[{}]", [FOREIGN_KEY; 101].join(","));
    assert!(read_result(&result_json(&extra)).is_err());
    assert_eq!(
        findings.push(Finding::MissingTaskFoldIndex {}),
        ControlFlow::Break(())
    );
    assert_eq!(findings.push(finding), ControlFlow::Break(()));
    let result = DbVerifyResult::finish(ARGS, CHECKED, findings, None).unwrap();
    assert_eq!(result.findings(), exact.findings());
    assert_eq!(result.stop(), Some(Stop::FindingLimit));
    assert!(!result.is_clean_for(ARGS));
    assert_eq!(
        read_result(&serde_json::to_string(&result).unwrap()).unwrap(),
        result
    );
}

#[test]
fn verify_byte_limit_counts_the_actual_array_spelling_and_delimiters() {
    assert_eq!(MAX_FINDING_BYTES, 65_536);
    let padding = " ".repeat(65_536 - FOREIGN_KEY.len() - 2);
    let exact = format!("[{FOREIGN_KEY}{padding}]");
    assert_eq!(exact.len(), 65_536);
    assert_eq!(
        read_result(&result_json(&exact)).unwrap().findings().len(),
        1
    );
    let extra = format!("[{FOREIGN_KEY}{padding} ]");
    assert_eq!(extra.len(), 65_537);
    assert!(read_result(&result_json(&extra)).is_err());
}

#[test]
fn verify_without_blobs_accepts_complete_checks_and_keeps_interrupted_prefixes() {
    let args = DbVerifyArgs {
        blobs: false,
        ..ARGS
    };
    let checks = Checks {
        blobs: false,
        ..CHECKED
    };
    let clean = DbVerifyResult::finish(args, checks, Findings::default(), None).unwrap();
    assert!(clean.is_clean_for(args));
    for stop in [Stop::Cancelled, Stop::SnapshotExpired, Stop::RetryKeyLimit] {
        let mut prefix = Findings::default();
        let finding = serde_json::from_str::<Finding>(FOREIGN_KEY).unwrap();
        assert!(prefix.push(finding.clone()).is_continue());
        let result = DbVerifyResult::finish(args, checks, prefix, Some(stop)).unwrap();
        assert_eq!(result.findings(), &[finding]);
        assert_eq!(result.stop(), Some(stop));
        assert!(!result.is_clean_for(args));
        assert_eq!(
            read_result(&serde_json::to_string(&result).unwrap()).unwrap(),
            result
        );
    }
}

#[test]
fn verify_names_the_lease_and_preserves_typed_retry_damage() {
    for finding in [
        r#"{"kind":"finished_run","lease":{"id":"lease_task"}}"#,
        r#"{"kind":"unreadable_run_status","lease":{"id":"lease_task"}}"#,
        r#"{"kind":"invalid_retry_row","task":"unavailable","check":"task_key_size","key_bytes":65537}"#,
        r#"{"kind":"stray_blob_name"}"#,
    ] {
        let decoded: Finding = serde_json::from_str(finding).unwrap();
        assert_eq!(serde_json::to_string(&decoded).unwrap(), finding);
    }
    for finding in [
        r#"{"kind":"finished_run","run":{"id":"lease_task"}}"#,
        r#"{"kind":"unreadable_run_status","run":{"id":"lease_task"}}"#,
        r#"{"kind":"invalid_retry_row","task":"unavailable","check":"native error","key_bytes":8}"#,
        r#"{"kind":"stray_blob_name","path":"stray"}"#,
        r#"{"kind":"foreign_key","table":"unavailable","row":"unavailable","constraint":-1}"#,
        r#"{"kind":"foreign_key","table":"unavailable","row":"unavailable","constraint":4294967296}"#,
    ] {
        assert!(
            serde_json::from_str::<Finding>(finding).is_err(),
            "{finding}"
        );
    }
    let mut findings = Findings::default();
    assert!(findings.push(Finding::StrayBlobName {}).is_continue());
    assert!(
        DbVerifyResult::finish(
            DbVerifyArgs {
                blobs: false,
                ..ARGS
            },
            Checks {
                blobs: false,
                ..CHECKED
            },
            findings,
            None,
        )
        .is_err()
    );
}

#[test]
fn verify_missing_or_wrong_check_coverage_cannot_claim_clean() {
    let exact = read_result(&result_json("[]")).unwrap();
    assert!(exact.is_clean_for(ARGS));
    assert!(!exact.is_clean_for(DbVerifyArgs {
        quick: false,
        ..ARGS
    }));
    assert!(!exact.is_clean_for(DbVerifyArgs {
        blobs: false,
        ..ARGS
    }));
    for check in ["integrity", "foreign_keys", "invariants", "blobs"] {
        let mut report: serde_json::Value = serde_json::from_str(&result_json("[]")).unwrap();
        report["checks"][check] = false.into();
        assert!(read_result(&report.to_string()).is_err(), "{report}");
        report["checks"]
            .as_object_mut()
            .unwrap()
            .remove(check)
            .unwrap();
        assert!(read_result(&report.to_string()).is_err(), "{report}");
    }
    let incomplete =
        DbVerifyResult::finish(ARGS, Checks::default(), Findings::default(), None).unwrap();
    assert_eq!(incomplete.stop(), Some(Stop::ReadFailed));
    assert!(!incomplete.is_clean_for(ARGS));
    let mut findings = Findings::default();
    assert!(findings.push(Finding::IntegrityDamage {}).is_continue());
    let damage = DbVerifyResult::finish(ARGS, Checks::default(), findings, None).unwrap();
    assert_eq!(damage.stop(), Some(Stop::IntegrityDamage));
    assert_eq!(damage.findings(), &[Finding::IntegrityDamage {}]);
    assert!(!damage.is_clean_for(ARGS));
    assert!(read_result(&result_json(r#"[{"kind":"integrity_damage"}]"#)).is_err());
}

#[test]
fn verify_rejects_malformed_or_unsafe_finding_shapes() {
    for finding in [
        r#"{"kind":"unknown"}"#,
        r#"{"kind":"integrity_damage","message":"test"}"#,
        r#"{"kind":"missing_task_fold_index","path":"test"}"#,
        r#"{"kind":"foreign_key","kind":"foreign_key","table":"unavailable","row":"unavailable","constraint":0}"#,
        r#"{"kind":"foreign_key","table":"unavailable","row":"unavailable","row":"unavailable","constraint":0}"#,
        r#"{"kind":"foreign_key","table":"unavailable","row":{"id":"test/path"},"constraint":0}"#,
        r#"{"kind":"foreign_key","table":"unavailable","row":{"id":"test\u000a"},"constraint":0}"#,
        r#"{"kind":"foreign_key","table":"unavailable","row":{"id":"test","sha256":"test"},"constraint":0}"#,
        r#"{"kind":"foreign_key","table":"unavailable","row":{"id":""},"constraint":0}"#,
        r#"{"kind":"blob_hash_mismatch","hash":"Invalid"}"#,
        r#"{"kind":"duplicate_position","table":"unknown","position":1}"#,
        r#"{"kind":"orphan_retry_chunk","task":"unavailable","ordinal":"1"}"#,
        r#"["foreign_key","unavailable","unavailable",0]"#,
    ] {
        assert!(
            read_result(&result_json(&format!("[{finding}]"))).is_err(),
            "{finding}"
        );
    }
    for (len, accepted) in [(128, true), (129, false)] {
        let finding = FOREIGN_KEY.replace("row_1", &"x".repeat(len));
        assert_eq!(
            read_result(&result_json(&format!("[{finding}]"))).is_ok(),
            accepted
        );
    }
    let mut findings = Findings::default();
    assert!(
        findings
            .push(Finding::MissingBlob {
                hash: Sha256Hex::try_from("a".repeat(64)).unwrap(),
            })
            .is_continue()
    );
    let no_blobs = DbVerifyArgs {
        blobs: false,
        ..ARGS
    };
    let checked = Checks {
        blobs: false,
        ..CHECKED
    };
    assert!(DbVerifyResult::finish(no_blobs, checked, findings, None).is_err());

    let clean = result_json("[]");
    for json in [
        clean.replace(r#","stop":null"#, ""),
        clean.replace(r#""stop":null"#, r#""stop":null,"stop":"cancelled""#),
        clean.replace(r#""findings":[],"#, ""),
        clean.replace(r#""findings":[]"#, r#""findings":[],"unexpected":null"#),
        clean.replace(r#""findings":[]"#, r#""findings":[],"findings":[]"#),
        clean.replace(r#"{"quick":true,"blobs":true}"#, "[true,true]"),
        clean.replace(
            r#"{"integrity":true,"foreign_keys":true,"invariants":true,"blobs":true}"#,
            "[true,true,true,true]",
        ),
    ] {
        assert!(read_result(&json).is_err(), "{json}");
    }
}
