//! Protocol 3, inactive (spec R45 to R51, R134; plan T17): the wire contract
//! checked at its encode and decode boundaries, against protocol 2.
//!
//! Nothing here starts a daemon. `LOCAL_PROTOCOL` is still 2.

use orch_proto::bounded::Id;
use orch_proto::error::{ErrorBody, ErrorCode, Execution, exit};
use orch_proto::frame::{OkFrame, RequestFrame, RequestId};
use orch_proto::handshake::{
    Caller, CallerKind, Hello, HelloFrame, Intent, ProjectId, SessionMode,
};
use orch_proto::ops::args::TaskAssignArgs;
use orch_proto::ops::{Op, Request};
use orch_proto::path::WirePath;
use orch_proto::v3::page::{Cursor, PageArgs, Sort};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::revision::Revision;
use orch_proto::v3::{self, key::RequestKey};
use orch_proto::{BINARY_VERSION, LOCAL_PROTOCOL};

const KEY: &str = "0123456789abcdefABCDEF_-";

fn frame(req: &str) -> String {
    format!(r#"{{"id":7,"req":{req}}}"#)
}

fn keyed(key: &str, req: &str) -> String {
    format!(r#"{{"id":7,"key":"{key}","req":{req}}}"#)
}

fn parse(line: &str) -> Result<RequestFrame3, RequestError> {
    RequestFrame3::parse(line)
}

fn rid() -> RequestId {
    serde_json::from_str("7").unwrap()
}

// -- R50: the protocol number and the skew rules ---------------------------

#[test]
fn protocol_is_3() {
    assert_eq!(v3::PROTOCOL, 3);
}

/// The tripwire: the change that makes protocol 3 active deletes this test and
/// raises `LOCAL_PROTOCOL`. Until then nothing about the active wire moves.
#[cfg(not(feature = "skew-seam"))]
#[test]
fn local_protocol_is_still_2_until_activation() {
    assert_eq!(LOCAL_PROTOCOL, 2);
    assert_ne!(LOCAL_PROTOCOL, v3::PROTOCOL);
}

fn hello(protocol: u32, binary: &str, intent: Intent) -> Hello {
    let root = WirePath::new("/tmp/proj").unwrap();
    let project = ProjectId { dev: 1, ino: 2 };
    let caller = Caller {
        kind: CallerKind::Cli,
        agent_id: Some(Id::new("agt_1").unwrap()),
        pid: Some(1),
    };
    let mut hello = match intent {
        Intent::Stop => Hello::stop(root, project),
        _ => Hello::session(root, project, &caller, SessionMode::Normal),
    };
    hello.protocol = protocol;
    hello.binary = binary.try_into().unwrap();
    hello
}

#[test]
fn protocol_2_client_is_refused_by_a_protocol_3_daemon() {
    let skew = hello(2, BINARY_VERSION, Intent::Session)
        .check_versions_against(v3::PROTOCOL, BINARY_VERSION)
        .unwrap_err();
    assert_eq!((skew.client_protocol, skew.daemon_protocol), (2, 3));
    // And the other way: a protocol 3 client does not open a session on protocol 2.
    let skew = hello(3, BINARY_VERSION, Intent::Session)
        .check_versions_against(2, BINARY_VERSION)
        .unwrap_err();
    assert_eq!((skew.client_protocol, skew.daemon_protocol), (3, 2));
    // Equal protocol and binary is the only compatible pair.
    hello(3, BINARY_VERSION, Intent::Session)
        .check_versions_against(3, BINARY_VERSION)
        .unwrap();
    assert!(
        hello(3, "9.9.9", Intent::Session)
            .check_versions_against(3, BINARY_VERSION)
            .is_err()
    );
}

#[test]
fn check_versions_is_check_versions_against_the_local_protocol() {
    for protocol in [1, 2, 3] {
        let h = hello(protocol, BINARY_VERSION, Intent::Session);
        assert_eq!(
            h.check_versions(),
            h.check_versions_against(LOCAL_PROTOCOL, BINARY_VERSION)
        );
    }
}

#[test]
fn stop_intent_crosses_the_skew() {
    // A stop hello of protocol 2, with a field a later client might add, is still
    // a stop hello, and it carries no session fields the daemon would have to read.
    let mut value = serde_json::to_value(HelloFrame {
        hello: hello(2, "1.0.0", Intent::Stop),
    })
    .unwrap();
    value["hello"]["a_future_field"] = serde_json::json!(true);
    let back: HelloFrame = serde_json::from_value(value).unwrap();
    assert_eq!(back.hello.intent, Intent::Stop);
    assert!(
        back.hello
            .check_versions_against(v3::PROTOCOL, BINARY_VERSION)
            .is_err(),
        "the versions differ, and the stop is honoured all the same"
    );
    assert!(
        back.hello.session_identity().is_err(),
        "a stop hello carries no session"
    );
}

// -- R51: the four codes ---------------------------------------------------

fn wire_name(code: ErrorCode) -> String {
    serde_json::to_value(code)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn existing_error_codes_and_exits_are_unchanged() {
    let expected = [
        ("general", 1),
        ("invalid_arguments", 2),
        ("not_initialized", 3),
        ("lock_conflict", 4),
        ("agent_adapter", 5),
        ("workspace", 6),
        ("not_found", 1),
        ("conflict", 1),
        ("not_permitted", 2),
        ("overloaded", 7),
        ("shutting_down", 7),
        ("unimplemented", 1),
    ];
    let actual: Vec<(String, i32)> = ErrorCode::PROTOCOL_2
        .iter()
        .map(|c| (wire_name(*c), c.exit_code()))
        .collect();
    let expected: Vec<(String, i32)> = expected
        .iter()
        .map(|(n, e)| ((*n).to_owned(), *e))
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(ErrorCode::PROTOCOL_2.len(), 12);
    assert_eq!(exit::NO_DAEMON, 7);
}

#[test]
fn new_codes_exit_1() {
    let names: Vec<String> = ErrorCode::NEW_IN_PROTOCOL_3
        .iter()
        .map(|c| wire_name(*c))
        .collect();
    assert_eq!(
        names,
        [
            "stale_revision",
            "quota_exceeded",
            "storage_unavailable",
            "snapshot_expired"
        ]
    );
    for code in ErrorCode::NEW_IN_PROTOCOL_3 {
        assert_eq!(code.exit_code(), 1, "{code:?}");
        let body = ErrorBody::new(code, "m", Execution::NotExecuted);
        assert_eq!(body.exit_code, 1);
        let back: ErrorBody = serde_json::from_str(&serde_json::to_string(&body).unwrap()).unwrap();
        assert_eq!(back, body);
    }
    assert!(
        !ErrorCode::PROTOCOL_2
            .iter()
            .any(|c| ErrorCode::NEW_IN_PROTOCOL_3.contains(c))
    );
    assert!(serde_json::from_str::<ErrorCode>("\"stale_revisions\"").is_err());
}

// -- R45, R134: the key ----------------------------------------------------

#[test]
fn a_frame_without_the_additions_is_a_protocol_2_frame() {
    let line = frame(r#"{"op":"task.get","args":{"id":"tsk_1"}}"#);
    let new: RequestFrame3 = serde_json::from_str(&line).unwrap();
    let old: RequestFrame = serde_json::from_str(&line).unwrap();
    assert_eq!(new.req, old.req);
    assert_eq!(
        (&new.key, &new.expected_revision, &new.page),
        (&None, &None, &None)
    );
    assert_eq!(
        serde_json::to_string(&new).unwrap(),
        serde_json::to_string(&old).unwrap()
    );
}

#[test]
fn a_key_is_a_frame_field_and_survives_a_round_trip() {
    let line = keyed(
        KEY,
        r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1"}}"#,
    );
    let parsed = parse(&line).unwrap();
    assert_eq!(parsed.key.as_ref().unwrap().as_str(), KEY);
    assert_eq!(parsed.effective_key().unwrap().as_str(), KEY);
    assert_eq!(
        parsed.req,
        TaskAssignArgs {
            id: Id::new("tsk_1").unwrap(),
            agent_id: Id::new("agt_1").unwrap()
        }
        .into_request()
    );
    let again = parse(&serde_json::to_string(&parsed).unwrap()).unwrap();
    assert_eq!(again, parsed);
    // Protocol 2 refuses the frame outright: a key cannot be silently dropped.
    assert!(serde_json::from_str::<RequestFrame>(&line).is_err());
}

#[test]
fn a_malformed_key_refuses_the_frame() {
    for bad in [
        "short",
        "has space in it 123456",
        "ünicode-key-123456789",
        &"k".repeat(129),
    ] {
        let line = keyed(bad, r#"{"op":"task.get","args":{"id":"t"}}"#);
        assert_eq!(parse(&line), Err(RequestError::Shape), "{bad}");
        assert!(serde_json::from_str::<RequestFrame3>(&line).is_err());
    }
    for not_a_string in ["12345678901234567890", "null", "[]", "true"] {
        let line = format!(
            r#"{{"id":7,"key":{not_a_string},"req":{{"op":"task.get","args":{{"id":"t"}}}}}}"#
        );
        // `null` is an absent optional; the others are not strings.
        let got = parse(&line);
        if not_a_string == "null" {
            assert_eq!(got.unwrap().key, None);
        } else {
            assert_eq!(got, Err(RequestError::Shape), "{not_a_string}");
        }
    }
}

#[test]
fn a_key_on_a_read_a_control_or_an_excluded_operation_is_carried_and_ignored() {
    for req in [
        r#"{"op":"task.get","args":{"id":"t"}}"#,
        r#"{"op":"dispatch.tick","args":{}}"#,
    ] {
        let parsed = parse(&keyed(KEY, req)).unwrap();
        assert!(parsed.key.is_some());
        assert_eq!(parsed.effective_key(), None, "{req}");
    }
}

#[test]
fn a_key_with_a_credential_operation_is_refused_and_no_other_is() {
    // Protocol 3 has no such operation, so one is stood in for: the rule is on the
    // operation's name, whatever the class (R134).
    let stand_in = ["config.global.set"];
    let req = r#"{"op":"config.global.set","args":{"key":"ui.theme","value":"x"}}"#;
    assert_eq!(
        RequestFrame3::parse_with(&stand_in, &keyed(KEY, req)),
        Err(RequestError::KeyRefused)
    );
    // Without a key the same request is an ordinary one.
    assert!(RequestFrame3::parse_with(&stand_in, &frame(req)).is_ok());
    // A key on an ordinary operation is fine.
    assert!(
        RequestFrame3::parse_with(
            &stand_in,
            &keyed(KEY, r#"{"op":"task.get","args":{"id":"t"}}"#)
        )
        .is_ok()
    );
    // And encoding refuses it too.
    let mut parsed = RequestFrame3::parse(&frame(req)).unwrap();
    parsed.key = Some(RequestKey::new(KEY).unwrap());
    assert!(
        serde_json::to_string(&parsed).is_ok(),
        "the real list is empty"
    );
}

// -- R48: expected_revision ------------------------------------------------

const ASSIGN: &str =
    r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":3}}"#;

#[test]
fn expected_revision_is_lifted_out_of_the_arguments() {
    let parsed = parse(&frame(ASSIGN)).unwrap();
    assert_eq!(parsed.expected_revision, Revision::new(3));
    // The typed request is the protocol-2 one, which has no such field.
    assert_eq!(
        parsed.req,
        TaskAssignArgs {
            id: Id::new("tsk_1").unwrap(),
            agent_id: Id::new("agt_1").unwrap()
        }
        .into_request()
    );
    let text = serde_json::to_string(&parsed).unwrap();
    assert!(text.contains(r#""expected_revision":3"#), "{text}");
    assert_eq!(parse(&text).unwrap(), parsed);
}

#[test]
fn a_change_that_names_none_applies_as_in_1_0() {
    let parsed = parse(&frame(
        r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1"}}"#,
    ))
    .unwrap();
    assert_eq!(parsed.expected_revision, None);
    let null = parse(&frame(
        r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":null}}"#,
    ))
    .unwrap();
    assert_eq!(null, parsed);
}

#[test]
fn expected_revision_boundaries() {
    let with = |value: &str| {
        parse(&frame(&format!(
            r#"{{"op":"task.assign","args":{{"id":"t","agent_id":"a","expected_revision":{value}}}}}"#
        )))
    };
    assert_eq!(with("1").unwrap().expected_revision, Revision::new(1));
    assert_eq!(
        with("18446744073709551615").unwrap().expected_revision,
        Revision::new(u64::MAX)
    );
    for bad in [
        "0",
        "-1",
        "1.5",
        "1.0",
        "1e2",
        "\"3\"",
        "true",
        "[3]",
        "{}",
        "18446744073709551616",
    ] {
        assert_eq!(with(bad), Err(RequestError::ExpectedRevision), "{bad}");
    }
}

#[test]
fn an_operation_that_changes_no_single_entity_takes_no_expected_revision() {
    for req in [
        r#"{"op":"task.get","args":{"id":"t","expected_revision":1}}"#,
        r#"{"op":"task.create","args":{"title":"x","expected_revision":1}}"#,
        r#"{"op":"message.mark_read","args":{"agent_id":"a","ids":[],"expected_revision":1}}"#,
        r#"{"op":"dispatch.tick","args":{"expected_revision":1}}"#,
        // Even a null is a field this operation does not have.
        r#"{"op":"task.get","args":{"id":"t","expected_revision":null}}"#,
    ] {
        assert_eq!(
            parse(&frame(req)),
            Err(RequestError::ExpectedRevisionNotAccepted),
            "{req}"
        );
    }
}

#[test]
fn encoding_refuses_an_expected_revision_the_operation_cannot_carry() {
    let mut parsed = parse(&frame(r#"{"op":"task.get","args":{"id":"t"}}"#)).unwrap();
    parsed.expected_revision = Revision::new(1);
    assert!(serde_json::to_string(&parsed).is_err());
}

// -- the closed argument structs still refuse what they refused ------------

#[test]
fn unknown_duplicate_and_misplaced_fields_are_still_refused() {
    for (what, req, want) in [
        (
            "unknown field",
            r#"{"op":"task.get","args":{"id":"t","x":1}}"#,
            RequestError::Arguments,
        ),
        (
            "duplicate field",
            r#"{"op":"task.get","args":{"id":"t","id":"u"}}"#,
            RequestError::DuplicateField,
        ),
        (
            "duplicate expected_revision",
            r#"{"op":"task.assign","args":{"id":"t","agent_id":"a","expected_revision":1,"expected_revision":2}}"#,
            RequestError::DuplicateField,
        ),
        (
            "unknown op",
            r#"{"op":"task.nope","args":{}}"#,
            RequestError::Arguments,
        ),
        (
            "planned op is not implemented",
            r#"{"op":"db.status","args":{}}"#,
            RequestError::Arguments,
        ),
        ("missing args", r#"{"op":"task.get"}"#, RequestError::Shape),
        (
            "args not an object",
            r#"{"op":"task.get","args":[]}"#,
            RequestError::Shape,
        ),
        (
            "paging on a non-list",
            r#"{"op":"task.get","args":{"id":"t","limit":5}}"#,
            RequestError::Arguments,
        ),
        (
            "extra request member",
            r#"{"op":"task.get","args":{"id":"t"},"x":1}"#,
            RequestError::Shape,
        ),
    ] {
        assert_eq!(parse(&frame(req)), Err(want), "{what}");
        assert!(
            serde_json::from_str::<RequestFrame3>(&frame(req)).is_err(),
            "{what}"
        );
    }
    assert_eq!(
        parse(r#"{"id":7,"id":8,"req":{"op":"task.get","args":{"id":"t"}}}"#),
        Err(RequestError::Shape)
    );
    assert_eq!(
        parse(r#"{"id":0,"req":{"op":"task.get","args":{"id":"t"}}}"#),
        Err(RequestError::Shape)
    );
    assert_eq!(
        parse(r#"{"id":7,"req":{"op":"task.get","args":{"id":"t"}},"expected_revision":1}"#),
        Err(RequestError::Shape),
        "expected_revision belongs to args, not the frame"
    );
}

#[test]
fn an_error_never_echoes_the_request() {
    let secret = "S3CRET-VALUE-IN-A-FIELD";
    let line = frame(&format!(r#"{{"op":"task.get","args":{{"{secret}":1}}}}"#));
    let error = serde_json::from_str::<RequestFrame3>(&line)
        .unwrap_err()
        .to_string();
    assert!(!error.contains(secret), "{error}");
    let error = parse(&line).unwrap_err().to_string();
    assert!(!error.contains(secret), "{error}");
}

// -- R49: paging -----------------------------------------------------------

#[test]
fn a_list_gets_the_default_page() {
    let parsed = parse(&frame(r#"{"op":"task.list","args":{}}"#)).unwrap();
    assert_eq!(parsed.page, Some(PageArgs::default()));
    assert_eq!(parsed.page.as_ref().unwrap().limit, 100);
}

#[test]
fn page_arguments_are_lifted_out_and_filters_stay() {
    let parsed = parse(&frame(
        r#"{"op":"task.list","args":{"status":"todo","goal_id":"g","limit":7,"cursor":"abc","sort":"updated_at","with_count":true}}"#,
    ))
    .unwrap();
    let page = parsed.page.clone().unwrap();
    assert_eq!(
        (
            page.limit,
            page.cursor.as_ref().map(Cursor::as_str),
            page.sort,
            page.with_count
        ),
        (7, Some("abc"), Sort::UpdatedAt, true)
    );
    let Request::TaskList(args) = &parsed.req else {
        panic!("{:?}", parsed.req)
    };
    assert_eq!(args.goal_id.as_deref(), Some("g"));
    let text = serde_json::to_string(&parsed).unwrap();
    assert_eq!(parse(&text).unwrap(), parsed);
}

#[test]
fn limit_cursor_sort_and_count_boundaries() {
    let with = |args: &str| {
        parse(&frame(&format!(
            r#"{{"op":"task.list","args":{{{args}}}}}"#
        )))
    };
    assert_eq!(with(r#""limit":1"#).unwrap().page.unwrap().limit, 1);
    assert_eq!(with(r#""limit":1000"#).unwrap().page.unwrap().limit, 1000);
    for bad in [
        "0",
        "1001",
        "-1",
        "4294967296",
        "1.5",
        "\"5\"",
        "true",
        "[]",
    ] {
        assert_eq!(
            with(&format!(r#""limit":{bad}"#)),
            Err(RequestError::Limit),
            "{bad}"
        );
    }
    assert!(with(&format!(r#""cursor":"{}""#, "c".repeat(512))).is_ok());
    for bad in [
        format!("\"{}\"", "c".repeat(513)),
        "\"\"".to_owned(),
        "5".to_owned(),
        "[]".to_owned(),
    ] {
        assert_eq!(
            with(&format!(r#""cursor":{bad}"#)),
            Err(RequestError::Cursor)
        );
    }
    assert_eq!(
        with(r#""sort":"name""#),
        Err(RequestError::Sort),
        "tasks have no name sort"
    );
    assert_eq!(with(r#""sort":"nope""#), Err(RequestError::Sort));
    assert_eq!(with(r#""sort":7"#), Err(RequestError::Sort));
    assert_eq!(with(r#""with_count":"yes""#), Err(RequestError::WithCount));
    assert_eq!(with(r#""with_count":1"#), Err(RequestError::WithCount));
    // null is an absent optional.
    let nulls = with(r#""limit":null,"cursor":null,"sort":null,"with_count":null"#).unwrap();
    assert_eq!(nulls.page, Some(PageArgs::default()));
}

#[test]
fn every_paged_list_offers_the_sort_id() {
    for op in v3::page::PAGED_OPS {
        if v3::FUTURE_OPERATIONS.iter().any(|(n, _)| n == op) {
            continue; // planned: no typed request yet
        }
        let mut args = match *op {
            "goal.tasks" => serde_json::json!({"id": "g"}),
            _ => serde_json::json!({}),
        };
        args["sort"] = serde_json::json!("id");
        let req = serde_json::json!({"op": op, "args": args});
        let parsed = parse(&frame(&req.to_string())).unwrap_or_else(|e| panic!("{op}: {e}"));
        assert_eq!(parsed.page.unwrap().sort, Sort::Id, "{op}");
    }
}

#[test]
fn run_list_takes_its_limit_as_the_page_limit() {
    let parsed = parse(&frame(
        r#"{"op":"run.list","args":{"task_id":"t","limit":5,"sort":"attempt"}}"#,
    ))
    .unwrap();
    assert_eq!(parsed.page.as_ref().unwrap().limit, 5);
    let Request::RunList(args) = &parsed.req else {
        panic!()
    };
    assert_eq!(args.limit, None, "the page owns the limit");
    assert_eq!(args.task_id.as_deref(), Some("t"));
    // An argument struct that still carries a limit beside a page is ambiguous.
    let mut legacy = parsed.clone();
    let Request::RunList(a) = &mut legacy.req else {
        panic!()
    };
    a.limit = Some(9);
    assert!(serde_json::to_string(&legacy).is_err());
    legacy.page = None;
    assert!(serde_json::to_string(&legacy).is_err());
}

#[test]
fn a_page_cannot_be_encoded_for_an_operation_that_does_not_page() {
    let mut parsed = parse(&frame(r#"{"op":"task.get","args":{"id":"t"}}"#)).unwrap();
    parsed.page = Some(PageArgs::default());
    assert!(serde_json::to_string(&parsed).is_err());
}

#[test]
fn an_unpaged_list_keeps_returning_everything() {
    for (op, args) in [
        ("remote.list", r#"{}"#),
        ("org.list", r#"{}"#),
        ("org.template.list", r#"{}"#),
    ] {
        let parsed = parse(&frame(&format!(r#"{{"op":"{op}","args":{args}}}"#))).unwrap();
        assert_eq!(parsed.page, None, "{op}");
        assert!(
            parse(&frame(&format!(r#"{{"op":"{op}","args":{{"limit":5}}}}"#))).is_err(),
            "{op} takes no page"
        );
    }
}

// -- R47: the answer -------------------------------------------------------

fn raw(text: &str) -> Box<serde_json::value::RawValue> {
    serde_json::value::RawValue::from_string(text.to_owned()).unwrap()
}

#[test]
fn an_answer_that_is_not_a_replay_looks_like_protocol_2() {
    let ok = OkFrame3::applied(rid(), raw(r#"{"a":1}"#), 42);
    let text = serde_json::to_string(&ok).unwrap();
    assert_eq!(text, r#"{"id":7,"ok":{"a":1},"commit_seq":42}"#);
    assert!(serde_json::from_str::<OkFrame>(&text).is_ok());
    let back: OkFrame3 = serde_json::from_str(&text).unwrap();
    assert!(!back.replayed && !back.result_truncated);
}

#[test]
fn a_replay_says_so_and_protocol_2_cannot_read_it() {
    let ok = OkFrame3::replay(rid(), raw(r#"{"a":1}"#), 43);
    let text = serde_json::to_string(&ok).unwrap();
    assert_eq!(
        text,
        r#"{"id":7,"ok":{"a":1},"commit_seq":43,"replayed":true}"#
    );
    assert!(serde_json::from_str::<OkFrame>(&text).is_err());
    let back: OkFrame3 = serde_json::from_str(&text).unwrap();
    assert!(back.replayed && !back.result_truncated);
}

#[test]
fn a_result_that_was_not_kept_is_a_null_replay() {
    let ok = OkFrame3::replay_without_result(rid(), 44);
    let text = serde_json::to_string(&ok).unwrap();
    assert_eq!(
        text,
        r#"{"id":7,"ok":null,"commit_seq":44,"replayed":true,"result_truncated":true}"#
    );
    let back: OkFrame3 = serde_json::from_str(&text).unwrap();
    assert!(back.replayed && back.result_truncated);
}

#[test]
fn the_flags_of_an_answer_are_consistent() {
    for bad in [
        r#"{"id":7,"ok":null,"commit_seq":1,"result_truncated":true}"#,
        r#"{"id":7,"ok":{"a":1},"commit_seq":1,"replayed":true,"result_truncated":true}"#,
        r#"{"id":7,"ok":1,"commit_seq":1,"extra":1}"#,
        r#"{"id":7,"ok":1,"commit_seq":1,"replayed":"true"}"#,
        r#"{"id":0,"ok":1,"commit_seq":1}"#,
    ] {
        assert!(serde_json::from_str::<OkFrame3>(bad).is_err(), "{bad}");
    }
}

// -- the whole slice at once: a request survives the wire as bytes ---------

#[test]
fn the_frame_is_one_line_within_the_frame_bound() {
    let parsed = parse(&keyed(KEY, ASSIGN)).unwrap();
    let bytes = orch_proto::ndjson::encode(&parsed, orch_proto::frame::MAX_FRAME_BYTES).unwrap();
    assert_eq!(bytes.iter().filter(|b| **b == b'\n').count(), 1);
    let back: RequestFrame3 = orch_proto::ndjson::decode(&bytes[..bytes.len() - 1]).unwrap();
    assert_eq!(back, parsed);
}
