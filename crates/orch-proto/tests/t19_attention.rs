use orch_proto::bounded::BoundedVec;
use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestFrame};
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::attention::{
    AttentionError, AttentionFrame, AttentionGetArgs, AttentionId, AttentionItem,
    AttentionListArgs, AttentionListResult, AttentionRequest, Filter, GET_OP, LIST_OP,
    continuation,
};
use orch_proto::v3::page::{Cursor, Sort};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use serde_json::{Value, json};

const PROJECT: &str = "prj_test_a";
const OTHER: &str = "prj_test_b";
const LIST: &str = r#"{"id":7,"req":{"op":"attention.list","args":{}}}"#;
const GET: &str = r#"{"id":7,"req":{"op":"attention.get","args":{"id":1}}}"#;
const DISK: &str = r#"{"id":1,"facts":{"kind":"disk_floor","subject":{"kind":"data_directory"},"free_bytes":0,"floor_bytes":10},"opened_at":0,"acknowledgement":null,"resolution":null,"revision":1}"#;
const WAITING: &str = r#"{"id":1,"facts":{"kind":"dispatch_off_with_work","waiting_tasks":2,"oldest_waiting_at":0},"opened_at":5,"acknowledgement":null,"resolution":{"reason":"dispatch_enabled","at":5},"revision":2}"#;
const STRANDED: &str = r#"{"id":1,"facts":{"kind":"stranded_lease","run":"run_test","task":"tsk_test","lineage":"0123456789abcdef0123456789abcdef","epoch":7,"task_in_progress":true,"agent_busy":false},"opened_at":5,"acknowledgement":{"identity":"owner_test","at":6},"resolution":null,"revision":2}"#;

fn id(value: u64) -> AttentionId {
    AttentionId::try_from(value).unwrap()
}

fn get(value: u64) -> AttentionGetArgs {
    AttentionGetArgs { id: id(value) }
}

fn list() -> AttentionListArgs {
    let frame = AttentionFrame::decode_list(LIST.as_bytes()).unwrap();
    let AttentionRequest::List(args) = frame.req else {
        panic!("expected list");
    };
    args
}

fn row(source: &str, value: u64) -> Value {
    let mut row: Value = serde_json::from_str(source).unwrap();
    row["id"] = json!(value);
    row
}

#[test]
fn attention_requests_round_trip_and_remain_dormant() {
    let args = list();
    let paging = args.page_args().unwrap();
    assert_eq!(args.filter, Filter::Open);
    assert_eq!(paging.limit, 100);
    assert_eq!(paging.sort, Sort::Default);
    assert!(!paging.with_count);
    assert_eq!(paging.cursor, None);
    assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
    for (op, line, frame) in [
        (
            LIST_OP,
            LIST,
            AttentionFrame::decode_list(LIST.as_bytes()).unwrap(),
        ),
        (
            GET_OP,
            GET,
            AttentionFrame::decode_get(GET.as_bytes()).unwrap(),
        ),
    ] {
        assert_eq!(orch_proto::v3::class_of(op), Some(OpClass::Read));
        assert!(!CATALOGUE.iter().any(|(name, _)| *name == op));
        assert!(serde_json::from_str::<RequestFrame>(line).is_err());
        assert!(RequestFrame3::decode(line.as_bytes()).is_err());
        let encoded = serde_json::to_vec(&frame).unwrap();
        let decoded = if op == LIST_OP {
            AttentionFrame::decode_list(&encoded)
        } else {
            AttentionFrame::decode_get(&encoded)
        };
        assert_eq!(decoded.unwrap(), frame);
    }
    assert!(AttentionFrame::decode_list(GET.as_bytes()).is_err());
    assert!(AttentionFrame::decode_get(LIST.as_bytes()).is_err());
}

#[test]
fn attention_requests_refuse_invalid_arguments_and_envelopes() {
    for args in [
        r#"{"limit":0}"#,
        r#"{"limit":1001}"#,
        r#"{"limit":"1"}"#,
        r#"{"sort":"name"}"#,
        r#"{"filter":"archived"}"#,
        r#"{"with_count":1}"#,
        r#"{"cursor":""}"#,
        r#"{"project":"prj_test_a"}"#,
        r#"{"limit":1,"limit":2}"#,
        "[]",
    ] {
        let line = LIST.replace("{}", args);
        assert_eq!(
            AttentionFrame::decode_list(line.as_bytes()),
            Err(RequestError::Arguments)
        );
    }
    for value in ["0", "-1", "1.0", r#""1""#, "9223372036854775808"] {
        let line = GET.replace(r#""id":1"#, &format!(r#""id":{value}"#));
        assert_eq!(
            AttentionFrame::decode_get(line.as_bytes()),
            Err(RequestError::Arguments)
        );
    }
    for line in [
        r#"{"id":7,"req":{"op":"attention.get","args":{}}}"#,
        r#"{"id":7,"req":{"op":"attention.get","args":{"id":1,"id":1}}}"#,
        r#"{"id":7,"req":{"op":"attention.get","args":{"id":1,"project":"prj_test_a"}}}"#,
        r#"{"id":7,"req":{"op":"attention.get","args":{"id":1}},"key":"test"}"#,
        r#"{"id":7,"id":8,"req":{"op":"attention.get","args":{"id":1}}}"#,
        r#"{"id":7,"req":["attention.get",{"id":1}]}"#,
    ] {
        assert!(
            AttentionFrame::decode_get(line.as_bytes()).is_err(),
            "{line}"
        );
    }
    for n in [1, 1000] {
        let line = LIST.replace("{}", &format!(r#"{{"limit":{n},"sort":"id"}}"#));
        assert!(AttentionFrame::decode_list(line.as_bytes()).is_ok());
    }
    let max = GET.replace(r#""id":1"#, r#""id":9223372036854775807"#);
    assert!(AttentionFrame::decode_get(max.as_bytes()).is_ok());
    for (size, accepted) in [(512, true), (513, false)] {
        let line = LIST.replace("{}", &format!(r#"{{"cursor":"{}"}}"#, "c".repeat(size)));
        assert_eq!(
            AttentionFrame::decode_list(line.as_bytes()).is_ok(),
            accepted
        );
    }
}

#[test]
fn attention_result_and_request_bounds_apply_before_typed_decoding() {
    let mut line = LIST.as_bytes().to_vec();
    line.resize(MAX_FRAME_BYTES, b' ');
    assert!(AttentionFrame::decode_list(&line).is_ok());
    line.push(b' ');
    assert_eq!(
        AttentionFrame::decode_list(&line),
        Err(RequestError::TooLarge)
    );
    let deep = vec![b'['; MAX_DEPTH + 1];
    assert_eq!(
        AttentionFrame::decode_get(&deep),
        Err(RequestError::TooDeep)
    );
    assert_eq!(
        AttentionItem::decode(&deep, "", get(1)),
        Err(AttentionError::TooDeep)
    );

    let mut line = DISK.as_bytes().to_vec();
    line.resize(MAX_FRAME_BYTES, b' ');
    assert!(AttentionItem::decode(&line, "", get(1)).is_ok());
    line.push(b' ');
    assert_eq!(
        AttentionListResult::decode(&line, "", &list()),
        Err(AttentionError::TooLarge)
    );
    assert!(AttentionItem::decode(format!("{DISK} {{}}").as_bytes(), "", get(1)).is_err());
}

#[test]
fn attention_get_round_trips_each_kind_and_checks_the_requested_row() {
    let project_disk = DISK.replace(
        r#"{"kind":"data_directory"}"#,
        r#"{"kind":"project_workspaces","project":"prj_test_a"}"#,
    );
    for (scope, body) in [
        ("", DISK),
        ("", &project_disk),
        (PROJECT, WAITING),
        (PROJECT, STRANDED),
    ] {
        let item = AttentionItem::decode(body.as_bytes(), scope, get(1)).unwrap();
        let encoded = item.encode(scope, get(1)).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&encoded).unwrap(),
            serde_json::from_str::<Value>(body).unwrap()
        );
        assert_eq!(
            AttentionItem::decode(&encoded, scope, get(1)).unwrap(),
            item
        );
        assert!(item.encode(scope, get(2)).is_err());
        assert!(AttentionItem::decode(&encoded, scope, get(2)).is_err());
        let wrong_scope = if scope.is_empty() { PROJECT } else { "" };
        assert!(item.encode(wrong_scope, get(1)).is_err());
        assert!(AttentionItem::decode(&encoded, wrong_scope, get(1)).is_err());
    }
}

#[test]
fn attention_rows_refuse_unknown_positional_and_inconsistent_fields() {
    for (base, scope, field, value) in [
        (DISK, "", "revision", json!(0)),
        (DISK, "", "revision", json!(i64::MAX as u64 + 1)),
        (DISK, "", "opened_at", json!(-1)),
        (DISK, "", "title", json!("test")),
        (DISK, "", "acknowledgement", json!(["owner_test", 5])),
        (
            WAITING,
            PROJECT,
            "resolution",
            json!({"reason":"dispatch_enabled","at":4}),
        ),
        (
            WAITING,
            PROJECT,
            "resolution",
            json!({"reason":"disk_space_recovered","at":5}),
        ),
        (
            STRANDED,
            PROJECT,
            "resolution",
            json!({"reason":"dispatch_enabled","at":5}),
        ),
        (
            STRANDED,
            PROJECT,
            "acknowledgement",
            json!({"identity":"../owner","at":5}),
        ),
        (
            STRANDED,
            PROJECT,
            "acknowledgement",
            json!({"identity":"owner_test","at":4}),
        ),
    ] {
        let mut item = row(base, 1);
        item[field] = value;
        assert!(
            AttentionItem::decode(item.to_string().as_bytes(), scope, get(1)).is_err(),
            "{item}"
        );
    }
    for (base, scope, field, value) in [
        (
            DISK,
            "",
            "subject",
            json!({"kind":"data_directory","path":"test"}),
        ),
        (
            DISK,
            "",
            "subject",
            json!({"kind":"project_workspaces","project":"../test"}),
        ),
        (DISK, "", "subject", json!(["data_directory"])),
        (DISK, "", "free_bytes", json!(10)),
        (DISK, "", "floor_bytes", json!(i64::MAX as u64 + 1)),
        (WAITING, PROJECT, "kind", json!("retry_diagnostic_deleted")),
        (WAITING, PROJECT, "waiting_tasks", json!(0)),
        (WAITING, PROJECT, "oldest_waiting_at", json!(6)),
        (STRANDED, PROJECT, "task", json!("t\n")),
        (STRANDED, PROJECT, "run", json!("r".repeat(129))),
        (STRANDED, PROJECT, "lineage", json!("A".repeat(32))),
        (STRANDED, PROJECT, "epoch", json!(0)),
        (STRANDED, PROJECT, "task_in_progress", json!(false)),
    ] {
        let mut item = row(base, 1);
        item["facts"][field] = value;
        assert!(
            AttentionItem::decode(item.to_string().as_bytes(), scope, get(1)).is_err(),
            "{item}"
        );
    }
    for body in [
        DISK.replace(r#","revision":1"#, ""),
        DISK.replace(r#","acknowledgement":null"#, ""),
        DISK.replace(r#""revision":1"#, r#""revision":1,"revision":1"#),
        DISK.replace(
            r#""kind":"disk_floor""#,
            r#""kind":"disk_floor","kind":"disk_floor""#,
        ),
        DISK.replace(
            r#""kind":"data_directory""#,
            r#""kind":"data_directory","kind":"data_directory""#,
        ),
    ] {
        assert!(
            AttentionItem::decode(body.as_bytes(), "", get(1)).is_err(),
            "{body}"
        );
    }
}

#[test]
fn attention_list_uses_numeric_order_and_preserves_full_snapshot_total() {
    let args = AttentionListArgs {
        filter: Filter::All,
        limit: Some(2),
        with_count: true,
        ..list()
    };
    let cursor = continuation(PROJECT, Filter::All, id(10)).unwrap();
    let body =
        json!({"items":[row(WAITING, 2), row(STRANDED, 10)], "next_cursor":cursor, "total":3});
    let page = AttentionListResult::decode(body.to_string().as_bytes(), PROJECT, &args).unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|item| item.id.get())
            .collect::<Vec<_>>(),
        [2, 10]
    );
    assert_eq!(page.total, Some(3));
    assert_eq!(
        serde_json::from_slice::<Value>(&page.encode(PROJECT, &args).unwrap()).unwrap(),
        body
    );

    let args = AttentionListArgs {
        cursor: page.next_cursor,
        ..args
    };
    assert_eq!(args.resume_after(PROJECT), Ok(Some(id(10))));
    let last = json!({"items":[row(STRANDED, 11)], "total":3});
    let page = AttentionListResult::decode(last.to_string().as_bytes(), PROJECT, &args).unwrap();
    assert_eq!(page.total, Some(3));
    assert_eq!(page.next_cursor, None);
    let empty = br#"{"items":[],"total":3}"#;
    assert!(AttentionListResult::decode(empty, PROJECT, &args).is_ok());
}

#[test]
fn attention_cursor_refuses_wrong_scope_filter_and_position() {
    let cursor = continuation(PROJECT, Filter::Open, id(10)).unwrap();
    let args = AttentionListArgs {
        cursor: Some(cursor.clone()),
        limit: Some(1),
        ..list()
    };
    assert_eq!(args.resume_after(PROJECT), Ok(Some(id(10))));
    for scope in ["", OTHER] {
        assert_eq!(args.resume_after(scope), Err(AttentionError::Cursor));
    }
    let resolved = AttentionListArgs {
        filter: Filter::Resolved,
        ..args.clone()
    };
    assert_eq!(resolved.resume_after(PROJECT), Err(AttentionError::Cursor));
    for replacement in [
        "010",
        "+10",
        "0",
        "9223372036854775807",
        "9223372036854775808",
        "10:10",
    ] {
        let invalid = cursor.as_str().replace("10", replacement);
        let invalid = AttentionListArgs {
            cursor: Cursor::new(invalid),
            ..args.clone()
        };
        assert_eq!(invalid.resume_after(PROJECT), Err(AttentionError::Cursor));
    }
    assert!(continuation("../test", Filter::Open, id(1)).is_err());
    let wrong = json!({"items":[row(STRANDED, 10)]});
    assert!(AttentionListResult::decode(wrong.to_string().as_bytes(), PROJECT, &args).is_err());
    let replayed = json!({"items":[row(STRANDED, 11)],"next_cursor":cursor});
    assert!(AttentionListResult::decode(replayed.to_string().as_bytes(), PROJECT, &args).is_err());
}

#[test]
fn attention_pages_reject_wrong_filters_counts_order_and_unknown_fields() {
    let open = list();
    let resolved = AttentionListArgs {
        filter: Filter::Resolved,
        ..list()
    };
    for (args, body) in [
        (&open, json!({"items":[row(WAITING, 1)]})),
        (&resolved, json!({"items":[row(STRANDED, 1)]})),
        (&open, json!({"items":[row(STRANDED, 10),row(STRANDED, 2)]})),
        (&open, json!({"items":[row(STRANDED, 2),row(STRANDED, 2)]})),
        (&open, json!({"items":[],"total":0})),
        (&open, json!({"items":[],"restart":null})),
        (
            &open,
            json!({"items":[],"next_cursor":continuation(PROJECT, Filter::Open, id(1)).unwrap()}),
        ),
        (
            &open,
            json!({"items":[[1,row(STRANDED, 1)["facts"],5,null,null,2]]}),
        ),
    ] {
        assert!(
            AttentionListResult::decode(body.to_string().as_bytes(), PROJECT, args).is_err(),
            "{body}"
        );
    }
    for bad_total in [None, Some(0), Some(2)] {
        let item = AttentionItem::decode(STRANDED.as_bytes(), PROJECT, get(1)).unwrap();
        let page = AttentionListResult {
            items: BoundedVec::new(vec![item]).unwrap(),
            next_cursor: None,
            total: bad_total,
        };
        let args = AttentionListArgs {
            with_count: true,
            ..list()
        };
        assert!(page.encode(PROJECT, &args).is_err());
    }
}

#[test]
fn attention_page_and_diagnostic_ids_enforce_bounds_in_both_directions() {
    let mut largest = row(STRANDED, 1);
    largest["facts"]["run"] = json!("r".repeat(128));
    largest["facts"]["task"] = json!("t".repeat(128));
    largest["acknowledgement"]["identity"] = json!("a".repeat(128));
    largest["facts"]["epoch"] = json!(i64::MAX);
    let args = AttentionListArgs {
        limit: Some(1000),
        ..list()
    };
    let mut rows = (1..=1000)
        .map(|n| {
            largest["id"] = json!(n);
            largest.clone()
        })
        .collect::<Vec<_>>();
    let body = json!({"items":rows});
    let decoded = AttentionListResult::decode(body.to_string().as_bytes(), PROJECT, &args).unwrap();
    assert_eq!(decoded.items.len(), 1000);
    let encoded = decoded.encode(PROJECT, &args).unwrap();
    assert!(encoded.len() < MAX_FRAME_BYTES);
    assert_eq!(
        AttentionListResult::decode(&encoded, PROJECT, &args).unwrap(),
        decoded
    );
    rows.push(row(STRANDED, 1001));
    let too_many = json!({"items":rows});
    assert!(AttentionListResult::decode(too_many.to_string().as_bytes(), PROJECT, &args).is_err());
    let item = AttentionItem::decode(STRANDED.as_bytes(), PROJECT, get(1)).unwrap();
    assert!(BoundedVec::<_, 1000>::new(vec![item; 1001]).is_err());
    assert!(decoded.encode(PROJECT, &list()).is_err());
}
