//! The inactive `db.status` types of protocol 3 (spec R72): the closed request
//! and result, checked at their encode and decode boundaries.
//!
//! Nothing here starts a daemon, and nothing registers the operation.

use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestFrame, RequestId};
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::FUTURE_OPERATIONS;
use orch_proto::v3::db_status::{
    AllMissing, Completeness, DbStatusArgs, DbStatusFrame, DbStatusRequest, DbStatusResult,
    JournalMode, MAX_JOURNAL_MODE_BYTES, MISSING, OP, SyncMode,
};
use orch_proto::v3::key::{KeyRule, key_rule, may_resend};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use serde_json::{Value, json};

const FRAME: &str = r#"{"id":7,"req":{"op":"db.status","args":{}}}"#;

fn frame() -> DbStatusFrame {
    DbStatusFrame {
        id: serde_json::from_str::<RequestId>("7").unwrap(),
        req: DbStatusRequest::Status(DbStatusArgs {}),
    }
}

fn decode(line: &str) -> Result<DbStatusFrame, RequestError> {
    DbStatusFrame::decode(line.as_bytes())
}

/// A status of an empty project of which the log has told nothing yet.
fn result() -> DbStatusResult {
    DbStatusResult {
        completeness: Completeness::Incomplete,
        tasks: 0,
        schema_version: 11,
        journal_mode: JournalMode::new("wal").unwrap(),
        writer_sync: SyncMode::Normal,
        wal_backlog_bytes: None,
        oldest_read_ms: None,
        missing: AllMissing,
    }
}

fn wire() -> Value {
    json!({
        "completeness": "incomplete",
        "tasks": 0,
        "schema_version": 11,
        "journal_mode": "wal",
        "writer_sync": "normal",
        "wal_backlog_bytes": null,
        "oldest_read_ms": null,
        "missing": [
            "database_path",
            "sizes",
            "generation",
            "free_space_and_floor",
            "other_row_counts",
            "maintenance_job_runs",
            "import_record",
            "legacy_changes",
        ],
    })
}

fn read(value: Value) -> serde_json::Result<DbStatusResult> {
    serde_json::from_value(value)
}

/// `wire()` with one member set.
fn with(field: &str, value: Value) -> Value {
    let mut wire = wire();
    wire[field] = value;
    wire
}

// -- the request -------------------------------------------------------------

#[test]
fn the_request_round_trips() {
    assert_eq!(serde_json::to_string(&frame()).unwrap(), FRAME);
    assert_eq!(decode(FRAME), Ok(frame()));
    assert_eq!(decode(&format!(" \t{FRAME}\r")), Ok(frame()));
}

#[test]
fn a_frame_that_is_not_the_one_request_is_refused() {
    use RequestError::{Arguments, Shape};
    for (line, refused) in [
        // Not JSON, or not an object at one of the three levels.
        ("", Shape),
        ("{", Shape),
        ("null", Shape),
        (r#"[7,{"op":"db.status","args":{}}]"#, Shape),
        (r#"{"id":7,"req":["db.status",{}]}"#, Shape),
        (r#"{"id":7,"req":{"op":"db.status","args":[]}}"#, Arguments),
        (
            r#"{"id":7,"req":{"op":"db.status","args":null}}"#,
            Arguments,
        ),
        // A member that is missing, zero, unknown or there twice.
        (r#"{"req":{"op":"db.status","args":{}}}"#, Shape),
        (r#"{"id":0,"req":{"op":"db.status","args":{}}}"#, Shape),
        (r#"{"id":7}"#, Shape),
        (r#"{"id":7,"req":{"op":"db.status"}}"#, Shape),
        (r#"{"id":7,"req":{"args":{}}}"#, Shape),
        (
            r#"{"id":7,"id":8,"req":{"op":"db.status","args":{}}}"#,
            Shape,
        ),
        (
            r#"{"id":7,"req":{"op":"db.status","op":"db.status","args":{}}}"#,
            Shape,
        ),
        (
            r#"{"id":7,"req":{"op":"db.status","args":{}},"x":1}"#,
            Shape,
        ),
        (
            r#"{"id":7,"req":{"op":"db.status","args":{},"x":1}}"#,
            Shape,
        ),
        (r#"{"id":7,"req":{"op":"db.status","args":{}}}{}"#, Shape),
        // Another operation, or an argument.
        (r#"{"id":7,"req":{"op":"db.verify","args":{}}}"#, Arguments),
        (r#"{"id":7,"req":{"op":"task.list","args":{}}}"#, Arguments),
        (
            r#"{"id":7,"req":{"op":{"db.status":null},"args":{}}}"#,
            Shape,
        ),
        (
            r#"{"id":7,"req":{"op":"db.status","args":{"verify":true}}}"#,
            Arguments,
        ),
    ] {
        assert_eq!(decode(line), Err(refused), "{line}");
    }
}

#[test]
fn a_frame_over_the_transport_limits_is_refused() {
    let at_limit = format!("{FRAME}{}", " ".repeat(MAX_FRAME_BYTES - FRAME.len()));
    assert_eq!(decode(&at_limit), Ok(frame()));
    assert_eq!(decode(&format!("{at_limit} ")), Err(RequestError::TooLarge));
    let deep = format!(
        r#"{{"id":7,"req":{{"op":"db.status","args":{}{}}}}}"#,
        "[".repeat(MAX_DEPTH),
        "]".repeat(MAX_DEPTH)
    );
    assert_eq!(decode(&deep), Err(RequestError::TooDeep));
}

/// A read takes no key: the frame has nowhere to carry one.
#[test]
fn the_request_carries_no_request_key() {
    for (line, refused) in [
        (
            r#"{"id":7,"key":"0123456789abcdefghij","req":{"op":"db.status","args":{}}}"#,
            RequestError::Shape,
        ),
        (
            r#"{"id":7,"key":null,"req":{"op":"db.status","args":{}}}"#,
            RequestError::Shape,
        ),
        (
            r#"{"id":7,"req":{"op":"db.status","key":"0123456789abcdefghij","args":{}}}"#,
            RequestError::Shape,
        ),
        (
            r#"{"id":7,"req":{"op":"db.status","args":{"key":"0123456789abcdefghij"}}}"#,
            RequestError::Arguments,
        ),
    ] {
        assert_eq!(decode(line), Err(refused), "{line}");
    }
    assert_eq!(key_rule(OP, OpClass::Read), KeyRule::Ignored);
    assert!(!may_resend(OP, OpClass::Read));
}

// -- the result --------------------------------------------------------------

#[test]
fn the_result_is_six_facts_and_the_eight_it_lacks() {
    assert_eq!(serde_json::to_value(result()).unwrap(), wire());
    assert_eq!(read(wire()).unwrap(), result());
    assert_eq!(serde_json::to_value(MISSING).unwrap(), wire()["missing"]);

    let full = DbStatusResult {
        tasks: u64::MAX,
        schema_version: u32::MAX,
        writer_sync: SyncMode::Full,
        wal_backlog_bytes: Some(u64::MAX),
        oldest_read_ms: Some(u64::MAX),
        ..result()
    };
    let value = serde_json::to_value(&full).unwrap();
    assert_eq!(value["writer_sync"], "full");
    assert_eq!(read(value).unwrap(), full);
}

#[test]
fn an_unknown_value_is_not_zero_and_not_absent() {
    for field in ["wal_backlog_bytes", "oldest_read_ms"] {
        let zero = read(with(field, json!(0))).unwrap();
        assert_ne!(zero, result(), "{field}");
        assert_eq!(serde_json::to_value(&zero).unwrap(), with(field, json!(0)));
    }
    // Every member is required: an absent one is not read as `null`.
    for field in wire().as_object().unwrap().keys() {
        let mut absent = wire();
        absent.as_object_mut().unwrap().remove(field);
        assert!(read(absent).is_err(), "{field}");
    }
}

#[test]
fn a_reply_outside_the_closed_result_is_refused() {
    let names = wire()["missing"].as_array().unwrap().clone();
    let mut short = names.clone();
    short.pop();
    let mut long = names.clone();
    long.push(json!("sizes"));
    let mut reordered = names.clone();
    reordered.swap(0, 1);
    let mut repeated = names.clone();
    repeated[0] = json!("sizes");
    let mut unnamed = names;
    unnamed[0] = json!("verification");

    for (field, value) in [
        ("healthy", json!(true)),
        ("verification", json!(null)),
        ("legacy_changes", json!([])),
        ("completeness", json!("complete")),
        ("tasks", json!(null)),
        ("tasks", json!(-1)),
        ("tasks", json!("0")),
        ("schema_version", json!(u64::from(u32::MAX) + 1)),
        (
            "journal_mode",
            json!("w".repeat(MAX_JOURNAL_MODE_BYTES + 1)),
        ),
        ("writer_sync", json!("off")),
        ("wal_backlog_bytes", json!(-1)),
        ("oldest_read_ms", json!(1.5)),
        ("missing", json!([])),
        ("missing", json!(short)),
        ("missing", json!(long)),
        ("missing", json!(reordered)),
        ("missing", json!(repeated)),
        ("missing", json!(unnamed)),
    ] {
        let reply = with(field, value);
        assert!(read(reply.clone()).is_err(), "{reply}");
    }
}

// -- nothing is switched on --------------------------------------------------

#[test]
fn the_operation_is_still_only_planned() {
    let request = serde_json::to_value(frame().req).unwrap();
    assert_eq!(request["op"], OP);
    assert!(FUTURE_OPERATIONS.contains(&(OP, OpClass::Read)));
    assert!(CATALOGUE.iter().all(|(name, _)| *name != OP));
    // Neither live protocol's frame decodes it.
    assert!(serde_json::from_str::<RequestFrame>(FRAME).is_err());
    assert_eq!(RequestFrame3::parse(FRAME), Err(RequestError::Arguments));
}

#[cfg(not(feature = "skew-seam"))]
#[test]
fn these_types_leave_the_local_protocol_at_2() {
    assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
    assert_eq!(orch_proto::v3::PROTOCOL, 3);
}
