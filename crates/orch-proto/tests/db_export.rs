//! Closed, inactive export wire types. All inputs are synthetic JSON bytes.

use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestFrame};
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::path::MAX_PATH_BYTES;
use orch_proto::v3::FUTURE_OPERATIONS;
use orch_proto::v3::db_export::{
    DbExportArgs, DbExportFrame, DbExportRequest, DbExportResult, NOTICE, OP,
};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use serde_json::{Value, json};
use std::os::unix::ffi::OsStrExt;

const FRAME: &str = r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b"}}}"#;
const BACKUP_NAME: &str = "20001231T235959Z-gAbCdEf0123456789_UvWx-export";
const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn decode(line: &str) -> Result<DbExportFrame, RequestError> {
    DbExportFrame::decode(line.as_bytes())
}

fn check_path_round_trip(path: Value, bytes: &[u8]) {
    let line = FRAME.replace("\"/a/b\"", &path.to_string());
    let frame = decode(&line).unwrap();
    let DbExportRequest::Export(args) = &frame.req;
    assert_eq!(args.to.as_path().as_os_str().as_bytes(), bytes);
    assert_eq!(serde_json::to_string(&frame).unwrap(), line);
}

#[test]
fn absolute_paths_round_trip_byte_for_byte() {
    check_path_round_trip(json!("/a/b"), b"/a/b");
    check_path_round_trip(json!("/a/../b"), b"/a/../b");
    check_path_round_trip(json!({"hex": "2f612fff"}), b"/a/\xff");
    let longest = format!("/{}", "a".repeat(MAX_PATH_BYTES - 1));
    check_path_round_trip(json!(longest), longest.as_bytes());
    assert_eq!(decode(&format!(" \t{FRAME}\r")), decode(FRAME));
}

#[test]
fn raw_path_hex_accepts_all_cases_and_round_trips_as_lowercase() {
    let canonical = FRAME.replace("\"/a/b\"", r#"{"hex":"2f612fff"}"#);

    for hex in ["2F612FFF", "2f612FfF", "2f612fff"] {
        let line = FRAME.replace("\"/a/b\"", &json!({"hex": hex}).to_string());
        let frame = decode(&line).unwrap_or_else(|error| panic!("{hex}: {error}"));
        let DbExportRequest::Export(args) = &frame.req;
        assert_eq!(
            args.to.as_path().as_os_str().as_bytes(),
            b"/a/\xff",
            "{hex}"
        );

        let encoded = serde_json::to_string(&frame).unwrap();
        assert_eq!(encoded, canonical, "{hex}");
        let decoded_again = decode(&encoded).unwrap();
        assert_eq!(decoded_again, frame, "{hex}");
        assert_eq!(
            serde_json::to_string(&decoded_again).unwrap(),
            encoded,
            "{hex}"
        );
    }
}

/// `hex` decodes to exactly `bytes`, is written back as `canonical`, and that
/// spelling goes round once more unchanged.
fn check_hex_spelling(hex: &str, bytes: &[u8], canonical: &str) {
    let line = FRAME.replace("\"/a/b\"", &json!({"hex": hex}).to_string());
    let frame = decode(&line).unwrap_or_else(|error| panic!("{hex}: {error}"));
    let DbExportRequest::Export(args) = &frame.req;
    assert_eq!(args.to.as_path().as_os_str().as_bytes(), bytes, "{hex}");

    let encoded = serde_json::to_string(&frame).unwrap();
    let expected = FRAME.replace("\"/a/b\"", &json!({"hex": canonical}).to_string());
    assert_eq!(encoded, expected, "{hex}");
    let decoded_again = decode(&encoded).unwrap();
    assert_eq!(decoded_again, frame, "{hex}");
    assert_eq!(
        serde_json::to_string(&decoded_again).unwrap(),
        encoded,
        "{hex}"
    );
}

#[test]
fn raw_path_hex_accepts_every_hex_letter_in_either_case() {
    for hex in ["2f612fabcdef", "2F612FABCDEF", "2f612fAbCdEf"] {
        check_hex_spelling(hex, b"/a/\xab\xcd\xef", "2f612fabcdef");
    }
}

#[test]
fn raw_path_hex_reads_a_plus_sign_and_one_digit_as_a_pair() {
    check_hex_spelling(
        "2f612fff+a+b+c+d+e+f+A+B+C+D+E+F",
        b"/a/\xff\x0a\x0b\x0c\x0d\x0e\x0f\x0a\x0b\x0c\x0d\x0e\x0f",
        "2f612fff0a0b0c0d0e0f0a0b0c0d0e0f",
    );
}

#[test]
fn invalid_raw_paths_are_refused() {
    for path in [
        json!("a"),
        json!("./a"),
        json!(""),
        json!("/"),
        json!("/a/"),
        json!("/a/."),
        json!("/a/.."),
        json!("/a/\0b"),
        json!(format!("/{}", "a".repeat(MAX_PATH_BYTES))),
        json!({"hex": "2f612fff2f"}),
        json!({"hex": "2f612fff2f2e"}),
        json!({"hex": "2f612f00ff"}),
        json!({"hex": "2f612ff"}),
        json!({"hex": "2f612fff", "utf8": "/a/b"}),
        json!({"utf8": "/a/b"}),
        json!({"hex": "2f612f62"}),
    ] {
        let line = FRAME.replace("\"/a/b\"", &path.to_string());
        assert_eq!(decode(&line), Err(RequestError::Arguments), "{path}");
        assert!(serde_json::from_value::<DbExportArgs>(json!({"to": path})).is_err());
    }
}

#[test]
fn frame_request_and_arguments_are_closed_objects() {
    use RequestError::{Arguments, Shape};
    for (line, error) in [
        ("{", Shape),
        (r#"[1,{"op":"db.export","args":{"to":"/a/b"}}]"#, Shape),
        (r#"{"id":1,"req":["db.export",{"to":"/a/b"}]}"#, Shape),
        (
            r#"{"id":1,"req":{"op":"db.export","args":["/a/b"]}}"#,
            Arguments,
        ),
        (r#"{"id":1,"req":{"op":"db.export","args":{}}}"#, Arguments),
        (r#"{"id":1,"req":{"op":"db.export"}}"#, Shape),
        (
            r#"{"id":1,"req":{"op":"db.backup","args":{"to":"/a/b"}}}"#,
            Arguments,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b"}},"extra":null}"#,
            Shape,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b"},"extra":null}}"#,
            Shape,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b","force":false}}}"#,
            Arguments,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b"}},"key":null}"#,
            Shape,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b"},"key":null}}"#,
            Shape,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b","key":null}}}"#,
            Arguments,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b","generation":42}}}"#,
            Arguments,
        ),
        (
            r#"{"id":1,"req":{"op":"db.export","args":{"to":"/a/b","to":"/a/c"}}}"#,
            Arguments,
        ),
    ] {
        assert_eq!(decode(line), Err(error), "{line}");
    }
    assert!(serde_json::from_str::<DbExportArgs>(r#"["/a/b"]"#).is_err());
}

#[test]
fn transport_limits_precede_shape_and_operation_checks() {
    let depth = MAX_DEPTH + 1;
    let too_deep = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
    assert_eq!(decode(&too_deep), Err(RequestError::TooDeep));
    let limit = format!("{FRAME}{}", " ".repeat(MAX_FRAME_BYTES - FRAME.len()));
    assert_eq!(decode(&limit), decode(FRAME));
    assert_eq!(decode(&format!("{limit} ")), Err(RequestError::TooLarge));
    let oversized_and_deep = format!("{too_deep}{limit}");
    assert_eq!(decode(&oversized_and_deep), Err(RequestError::TooLarge));
}

fn result(publication: &str, state: &str, name: Option<&str>) -> Value {
    json!({
        "publication": publication,
        "bytes": u64::MAX,
        "manifest_sha256": DIGEST,
        "backup": {"state": state, "name": name}
    })
}

#[test]
fn exactly_three_publication_and_backup_pairs_round_trip() {
    for publication in ["durable", "unconfirmed"] {
        for (state, name) in [
            ("removed", None),
            ("cleanup_failed", Some(BACKUP_NAME)),
            ("retained", Some(BACKUP_NAME)),
        ] {
            let line = format!(
                r#"{{"publication":"{publication}","bytes":{},"manifest_sha256":"{DIGEST}","backup":{{"state":"{state}","name":{}}}}}"#,
                u64::MAX,
                json!(name),
            );
            let decoded = serde_json::from_str::<DbExportResult>(&line);
            match (publication, state) {
                ("durable", "removed" | "cleanup_failed") | ("unconfirmed", "retained") => {
                    assert_eq!(serde_json::to_string(&decoded.unwrap()).unwrap(), line);
                }
                _ => assert!(decoded.is_err(), "{line}"),
            }
        }
    }
}

#[test]
fn backup_name_must_be_present_and_match_the_state() {
    for (publication, state, name) in [
        ("durable", "removed", Some(BACKUP_NAME)),
        ("durable", "cleanup_failed", None),
        ("unconfirmed", "retained", None),
    ] {
        let wire = result(publication, state, name);
        assert!(serde_json::from_value::<DbExportResult>(wire).is_err());
    }

    for (publication, state) in [
        ("durable", "removed"),
        ("durable", "cleanup_failed"),
        ("unconfirmed", "retained"),
    ] {
        let mut wire = result(publication, state, None);
        wire["backup"].as_object_mut().unwrap().remove("name");
        assert!(serde_json::from_value::<DbExportResult>(wire).is_err());
    }
}

#[test]
fn digest_and_backup_name_have_closed_alphabets_and_lengths() {
    for digest in [
        DIGEST[..63].to_owned(),
        format!("{DIGEST}0"),
        DIGEST.to_uppercase(),
        "x".repeat(64),
    ] {
        let mut wire = result("durable", "removed", None);
        wire["manifest_sha256"] = json!(digest);
        assert!(serde_json::from_value::<DbExportResult>(wire).is_err());
    }
    for name in [
        "",
        ".",
        "..",
        ".backup",
        "a/b",
        "a\\b",
        "a b",
        "ä",
        &"a".repeat(97),
    ] {
        let wire = result("unconfirmed", "retained", Some(name));
        assert!(
            serde_json::from_value::<DbExportResult>(wire).is_err(),
            "{name}"
        );
    }
    let max = format!("A._-{}", "2".repeat(92));
    let wire = result("unconfirmed", "retained", Some(&max));
    assert!(serde_json::from_value::<DbExportResult>(wire).is_ok());
}

#[test]
fn result_and_backup_are_closed_objects() {
    for (field, value) in [
        ("publication", json!("unknown")),
        ("bytes", json!(-1)),
        ("backup", json!({"state": "unknown", "name": null})),
        (
            "backup",
            json!({"state": "removed", "name": null, "extra": 0}),
        ),
        ("backup", json!(["removed", null])),
        ("extra", json!(null)),
    ] {
        let mut wire = result("durable", "removed", None);
        wire[field] = value;
        assert!(
            serde_json::from_value::<DbExportResult>(wire).is_err(),
            "{field}"
        );
    }
    for field in ["publication", "bytes", "manifest_sha256", "backup"] {
        let mut wire = result("durable", "removed", None);
        wire.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<DbExportResult>(wire).is_err(),
            "{field}"
        );
    }
    let array = json!(["durable", 1, DIGEST, {"state": "removed", "name": null}]);
    assert!(serde_json::from_value::<DbExportResult>(array).is_err());
}

#[test]
fn notice_is_the_exact_single_line() {
    assert_eq!(
        NOTICE,
        "note: the export holds private project data, including historical machine details (paths, process ids, boot ids); anyone who can read the file can read them"
    );
    assert!(!NOTICE.chars().any(char::is_control));
}

#[test]
fn export_is_planned_and_remains_unregistered() {
    assert!(FUTURE_OPERATIONS.contains(&(OP, OpClass::Mutate)));
    assert!(CATALOGUE.iter().all(|(name, _)| *name != OP));
    assert!(serde_json::from_str::<RequestFrame>(FRAME).is_err());
    assert!(RequestFrame3::parse(FRAME).is_err());
}
