use orch_proto::bounded::BoundedVec;
use orch_proto::frame::{MAX_DEPTH, MAX_FRAME_BYTES, RequestFrame};
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::v3::attention::{
    Admission, AdmissionReason, AttentionError, AttentionFacts, AttentionFrame, AttentionGetArgs,
    AttentionId, AttentionItem, AttentionListArgs, AttentionListResult, AttentionRequest, Filter,
    GET_OP, LIST_OP, RetryOperation, continuation,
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
        // A prose row from before typed facts has none to recover.
        r#"{"id":1,"title":"test","detail":"test","opened_at":0,"acknowledgement":null,"resolution":null,"revision":1}"#.to_owned(),
    ] {
        assert!(
            AttentionItem::decode(body.as_bytes(), "", get(1)).is_err(),
            "{body}"
        );
    }
}

#[test]
fn attention_resolved_rows_stay_readable_by_get_and_the_all_and_resolved_lists() {
    for (base, scope, reason) in [
        (DISK, "", "disk_space_recovered"),
        (WAITING, PROJECT, "dispatch_enabled"),
        (WAITING, PROJECT, "no_dispatchable_work"),
    ] {
        let mut item = row(base, 1);
        // The opening instant is the earliest time a row can resolve.
        let at = item["opened_at"].clone();
        item["resolution"] = json!({"reason":reason,"at":at});
        assert!(
            AttentionItem::decode(item.to_string().as_bytes(), scope, get(1)).is_ok(),
            "{item}"
        );
        let body = json!({"items":[item]}).to_string();
        for (filter, listed) in [
            (Filter::All, true),
            (Filter::Resolved, true),
            (Filter::Open, false),
        ] {
            let args = AttentionListArgs { filter, ..list() };
            assert_eq!(
                AttentionListResult::decode(body.as_bytes(), scope, &args).is_ok(),
                listed,
                "{filter:?} {body}"
            );
        }
    }
}

#[test]
fn attention_results_hold_their_numeric_and_text_boundaries() {
    let max = i64::MAX as u64;
    for (base, scope, pointer, value, accepted) in [
        (DISK, "", "/revision", json!(max), true),
        (DISK, "", "/facts/floor_bytes", json!(max), true),
        (WAITING, PROJECT, "/facts/waiting_tasks", json!(max), true),
        (
            WAITING,
            PROJECT,
            "/facts/waiting_tasks",
            json!(max + 1),
            false,
        ),
        (WAITING, PROJECT, "/facts/oldest_waiting_at", json!(5), true),
        (STRANDED, PROJECT, "/facts/epoch", json!(max + 1), false),
        (
            STRANDED,
            PROJECT,
            "/facts/lineage",
            json!("a".repeat(31)),
            false,
        ),
        (
            STRANDED,
            PROJECT,
            "/facts/lineage",
            json!("a".repeat(33)),
            false,
        ),
        (STRANDED, PROJECT, "/facts/task", json!(""), false),
        (STRANDED, PROJECT, "/acknowledgement/at", json!(5), true),
    ] {
        let mut item = row(base, 1);
        *item.pointer_mut(pointer).unwrap() = value;
        assert_eq!(
            AttentionItem::decode(item.to_string().as_bytes(), scope, get(1)).is_ok(),
            accepted,
            "{item}"
        );
    }

    let args = AttentionListArgs {
        limit: Some(1),
        with_count: true,
        ..list()
    };
    let cursor = continuation(PROJECT, Filter::Open, id(1)).unwrap();
    for (total, accepted) in [(max, true), (max + 1, false)] {
        let body = json!({"items":[row(STRANDED, 1)],"next_cursor":cursor,"total":total});
        assert_eq!(
            AttentionListResult::decode(body.to_string().as_bytes(), PROJECT, &args).is_ok(),
            accepted,
            "{body}"
        );
    }
}

#[test]
fn attention_facts_fit_the_signed_512_bytes_at_their_largest() {
    let max = i64::MAX as u64;
    let long = "a".repeat(128);
    let disk = json!({"kind":"disk_floor","subject":{"kind":"project_workspaces","project":long},"free_bytes":max - 1,"floor_bytes":max});
    let waiting =
        json!({"kind":"dispatch_off_with_work","waiting_tasks":max,"oldest_waiting_at":max});
    let stranded = json!({"kind":"stranded_lease","run":long,"task":long,"lineage":"a".repeat(32),"epoch":max,"task_in_progress":true,"agent_busy":false});
    let sizes = [("", disk), (PROJECT, waiting), (PROJECT, stranded)].map(|(scope, facts)| {
        let body = json!({"id":1,"facts":facts,"opened_at":max,"acknowledgement":null,"resolution":null,"revision":1});
        let item = AttentionItem::decode(body.to_string().as_bytes(), scope, get(1)).unwrap();
        serde_json::to_vec(&item.facts).unwrap().len()
    });
    // The plan's witness for the largest facts, inside the 512-byte column.
    assert_eq!(sizes.into_iter().max(), Some(416));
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
            admission: None,
        };
        let args = AttentionListArgs {
            with_count: true,
            ..list()
        };
        assert!(page.encode(PROJECT, &args).is_err());
    }
}

fn with_debt(mut body: Value, unresolved: u64) -> Value {
    body["admission"] = json!({"reason":"restart_recovery","unresolved":unresolved});
    body
}

#[test]
fn attention_list_header_rides_every_page_apart_from_its_items() {
    let all = AttentionListArgs {
        filter: Filter::All,
        limit: Some(2),
        with_count: true,
        ..list()
    };
    let cursor = continuation(PROJECT, Filter::All, id(10)).unwrap();
    let later = AttentionListArgs {
        cursor: Some(cursor.clone()),
        ..all.clone()
    };
    let resolved = AttentionListArgs {
        filter: Filter::Resolved,
        ..list()
    };
    for (scope, args, body) in [
        // Empty pages, with and without a count, in both kinds of scope.
        (PROJECT, list(), json!({"items":[]})),
        ("", list(), json!({"items":[]})),
        (PROJECT, all.clone(), json!({"items":[],"total":0})),
        // Filtered pages.
        (PROJECT, resolved, json!({"items":[row(WAITING, 1)]})),
        ("", list(), json!({"items":[row(DISK, 1)]})),
        // A page of mixed kinds and states, then the page its cursor resumes.
        (
            PROJECT,
            all,
            json!({"items":[row(WAITING, 2), row(STRANDED, 10)],"next_cursor":cursor,"total":3}),
        ),
        (
            PROJECT,
            later.clone(),
            json!({"items":[row(STRANDED, 11)],"total":3}),
        ),
        (PROJECT, later, json!({"items":[],"total":3})),
    ] {
        // A settled reply omits the member, as does one that predates it.
        let settled =
            AttentionListResult::decode(body.to_string().as_bytes(), scope, &args).unwrap();
        assert_eq!(settled.admission, None, "{body}");
        assert_eq!(
            serde_json::from_slice::<Value>(&settled.encode(scope, &args).unwrap()).unwrap(),
            body
        );

        let open = with_debt(body, 1);
        let page = AttentionListResult::decode(open.to_string().as_bytes(), scope, &args).unwrap();
        assert_eq!(
            page.admission,
            Some(Admission {
                reason: AdmissionReason::RestartRecovery,
                unresolved: 1,
            }),
            "{open}"
        );
        // Items, cursor and count are what they were without the header.
        assert_eq!(
            AttentionListResult {
                admission: None,
                ..page.clone()
            },
            settled
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&page.encode(scope, &args).unwrap()).unwrap(),
            open
        );
    }
}

#[test]
fn attention_list_header_leaves_page_checks_and_scope_in_force() {
    let paged = AttentionListArgs {
        limit: Some(1),
        with_count: true,
        ..list()
    };
    let other = continuation(OTHER, Filter::Open, id(1)).unwrap();
    for (scope, args, body) in [
        (PROJECT, list(), json!({"items":[row(DISK, 1)]})),
        ("", list(), json!({"items":[row(STRANDED, 1)]})),
        (PROJECT, list(), json!({"items":[row(WAITING, 1)]})),
        (
            PROJECT,
            list(),
            json!({"items":[row(STRANDED, 2), row(STRANDED, 1)]}),
        ),
        (PROJECT, paged.clone(), json!({"items":[]})),
        (
            PROJECT,
            paged.clone(),
            json!({"items":[row(STRANDED, 1)],"total":0}),
        ),
        (
            PROJECT,
            paged,
            json!({"items":[row(STRANDED, 1)],"next_cursor":other,"total":2}),
        ),
        (
            PROJECT,
            AttentionListArgs {
                cursor: Some(other.clone()),
                ..list()
            },
            json!({"items":[]}),
        ),
    ] {
        let body = with_debt(body, 1);
        assert!(
            AttentionListResult::decode(body.to_string().as_bytes(), scope, &args).is_err(),
            "{body}"
        );
    }
}

#[test]
fn attention_list_header_refuses_malformed_values_in_both_directions() {
    let max = i64::MAX as u64;
    for unresolved in [1, max] {
        let body = with_debt(json!({"items":[]}), unresolved).to_string();
        let page = AttentionListResult::decode(body.as_bytes(), PROJECT, &list()).unwrap();
        assert_eq!(page.admission.unwrap().unresolved, unresolved);
    }
    for header in [
        "null",
        "{}",
        "true",
        r#""restart_recovery""#,
        r#"["restart_recovery",1]"#,
        r#"{"reason":"restart_recovery"}"#,
        r#"{"unresolved":1}"#,
        r#"{"reason":null,"unresolved":1}"#,
        r#"{"reason":0,"unresolved":1}"#,
        r#"{"reason":{"restart_recovery":null},"unresolved":1}"#,
        r#"{"reason":"RestartRecovery","unresolved":1}"#,
        r#"{"reason":"writer_latched","unresolved":1}"#,
        r#"{"reason":"restart_recovery","unresolved":null}"#,
        r#"{"reason":"restart_recovery","unresolved":0}"#,
        r#"{"reason":"restart_recovery","unresolved":-1}"#,
        r#"{"reason":"restart_recovery","unresolved":1.0}"#,
        r#"{"reason":"restart_recovery","unresolved":"1"}"#,
        r#"{"reason":"restart_recovery","unresolved":9223372036854775808}"#,
        r#"{"reason":"restart_recovery","unresolved":18446744073709551616}"#,
        r#"{"reason":"restart_recovery","unresolved":1,"since":0}"#,
        r#"{"reason":"restart_recovery","reason":"restart_recovery","unresolved":1}"#,
        r#"{"reason":"restart_recovery","unresolved":1,"unresolved":1}"#,
    ] {
        let body = format!(r#"{{"items":[],"admission":{header}}}"#);
        assert_eq!(
            AttentionListResult::decode(body.as_bytes(), PROJECT, &list()),
            Err(AttentionError::Result),
            "{body}"
        );
    }
    let header = r#""admission":{"reason":"restart_recovery","unresolved":1}"#;
    let twice = format!(r#"{{"items":[],{header},{header}}}"#);
    assert!(AttentionListResult::decode(twice.as_bytes(), PROJECT, &list()).is_err());
    // The header belongs to the list reply, never to a row or the get reply.
    let item = with_debt(row(STRANDED, 1), 1);
    assert!(AttentionItem::decode(item.to_string().as_bytes(), PROJECT, get(1)).is_err());
    let listed = json!({"items":[item]}).to_string();
    assert!(AttentionListResult::decode(listed.as_bytes(), PROJECT, &list()).is_err());

    for unresolved in [0, max + 1] {
        let page = AttentionListResult {
            items: BoundedVec::new(Vec::new()).unwrap(),
            next_cursor: None,
            total: None,
            admission: Some(Admission {
                reason: AdmissionReason::RestartRecovery,
                unresolved,
            }),
        };
        assert_eq!(
            page.encode(PROJECT, &list()),
            Err(AttentionError::Result),
            "{unresolved}"
        );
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

const DELETED: &str = r#"{"id":1,"facts":{"kind":"retry_diagnostic_deleted","task":"tsk_test","route":"local_claim","due_at":4,"gate":"elapsed","class":"damaged","operation":{"kind":"claim","run":"run_test","attempt":2,"epoch":7}},"opened_at":5,"acknowledgement":null,"resolution":null,"revision":1}"#;

/// `DELETED` with its route, gate and operation replaced.
fn deleted(route: &str, gate: &str, operation: Value) -> Value {
    let mut item = row(DELETED, 1);
    item["facts"]["route"] = json!(route);
    item["facts"]["gate"] = json!(gate);
    item["facts"]["operation"] = operation;
    item
}

fn claim() -> Value {
    json!({"kind":"claim","run":"run_test","attempt":1,"epoch":1})
}

fn exhaustion(root: &str, position: u32, count: u32) -> Value {
    json!({"kind":"exhaustion","root":root,"root_revision":3,"position":position,"count":count})
}

#[test]
fn a_retry_deletion_round_trips_for_each_route() {
    let digest = format!("sha256:{}", "0123456789abcdef".repeat(4));
    let mut digested = deleted(
        "live_finish",
        "not_applicable",
        json!({"kind":"finish","run":digest}),
    );
    digested["facts"]["task"] = json!(digest);
    for item in [
        deleted("standalone_due", "elapsed", claim()),
        deleted("local_claim", "bypassed", claim()),
        deleted("outbound_claim", "elapsed", claim()),
        deleted(
            "exhaustion_root",
            "not_applicable",
            exhaustion("tsk_test", 1, 2),
        ),
        deleted(
            "exhaustion_cascade",
            "not_applicable",
            exhaustion("tsk_root", 2, 2),
        ),
        deleted(
            "recovered_finish",
            "not_applicable",
            json!({"kind":"finish","run":"run_test","epoch":1}),
        ),
        digested,
    ] {
        let body = item.to_string();
        let read = AttentionItem::decode(body.as_bytes(), PROJECT, get(1)).unwrap();
        let written = read.encode(PROJECT, get(1)).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&written).unwrap(), item);
        assert!(AttentionItem::decode(body.as_bytes(), "", get(1)).is_err());
    }
    for class in [
        "damaged",
        "unverified_external",
        "unverified_budget",
        "unverified_representation",
    ] {
        let mut item = row(DELETED, 1);
        item["facts"]["class"] = json!(class);
        assert!(AttentionItem::decode(item.to_string().as_bytes(), PROJECT, get(1)).is_ok());
    }
}

#[test]
fn a_retry_deletion_refuses_inconsistent_routes_and_unchecked_references() {
    let finish = json!({"kind":"finish","run":"run_test","epoch":1});
    let mut items = vec![
        deleted("standalone_due", "bypassed", claim()),
        deleted("local_claim", "not_applicable", claim()),
        deleted("local_claim", "elapsed", finish.clone()),
        deleted("live_finish", "bypassed", finish.clone()),
        deleted("live_finish", "not_applicable", claim()),
        deleted(
            "exhaustion_root",
            "not_applicable",
            exhaustion("tsk_root", 1, 1),
        ),
        deleted(
            "exhaustion_cascade",
            "not_applicable",
            exhaustion("tsk_test", 1, 1),
        ),
        deleted(
            "exhaustion_cascade",
            "not_applicable",
            exhaustion("tsk_root", 0, 1),
        ),
        deleted(
            "exhaustion_cascade",
            "not_applicable",
            exhaustion("tsk_root", 2, 1),
        ),
        deleted("cancel", "not_applicable", finish.clone()),
        deleted(
            "local_claim",
            "elapsed",
            json!({"kind":"claim","run":"run_test","attempt":0,"epoch":1}),
        ),
        deleted(
            "local_claim",
            "elapsed",
            json!({"kind":"claim","run":"run_test","attempt":1,"epoch":0}),
        ),
        deleted(
            "local_claim",
            "elapsed",
            json!({"kind":"claim","run":"run_test","attempt":1,"epoch":1,"token":"x"}),
        ),
        deleted("local_claim", "elapsed", json!(["claim", "run_test", 1, 1])),
        deleted(
            "live_finish",
            "not_applicable",
            json!({"kind":"finish","run":"run_test","epoch":null}),
        ),
        deleted(
            "live_finish",
            "not_applicable",
            json!({"kind":"finish","run":"run_test","epoch":0}),
        ),
        deleted(
            "local_claim",
            "elapsed",
            json!({"kind":"claim","run":"../run","attempt":1,"epoch":1}),
        ),
        deleted(
            "exhaustion_cascade",
            "not_applicable",
            exhaustion("../root", 1, 1),
        ),
        deleted(
            "live_finish",
            "not_applicable",
            json!({"kind":"finish","run":"t".repeat(65)}),
        ),
    ];
    for (field, value) in [
        ("task", json!("t".repeat(65))),
        ("task", json!("../tsk")),
        ("task", json!(format!("sha256:{}", "A".repeat(64)))),
        ("task", json!(format!("sha256:{}", "a".repeat(63)))),
        ("due_at", json!(-1)),
        // Later than the write that says it had passed.
        ("due_at", json!(6)),
        ("class", json!("readable")),
        ("class", json!({"damaged":null})),
        ("route", json!({"local_claim":null})),
        ("gate", json!({"elapsed":null})),
        ("diagnostic", json!("private text")),
    ] {
        let mut item = row(DELETED, 1);
        item["facts"][field] = value;
        items.push(item);
    }
    for item in items {
        assert!(
            AttentionItem::decode(item.to_string().as_bytes(), PROJECT, get(1)).is_err(),
            "{item}"
        );
    }
    // A plain read of the facts checks every reference too.
    for operation in [
        json!({"kind":"claim","run":"../run","attempt":1,"epoch":1}),
        exhaustion("../root", 1, 1),
        json!({"kind":"finish","run":"../run"}),
    ] {
        assert!(serde_json::from_value::<RetryOperation>(operation).is_err());
    }
    // A value built in the daemon is checked again before it is sent.
    let read = AttentionItem::decode(DELETED.as_bytes(), PROJECT, get(1)).unwrap();
    for (bad_task, bad_run) in [("../tsk", "run_test"), ("tsk_test", "../run")] {
        let mut item = read.clone();
        let AttentionFacts::RetryDiagnosticDeleted {
            task, operation, ..
        } = &mut item.facts
        else {
            unreachable!("a retry deletion report");
        };
        let RetryOperation::Claim { run, .. } = operation else {
            unreachable!("a claim");
        };
        *task = bad_task.into();
        *run = bad_run.into();
        assert!(
            item.encode(PROJECT, get(1)).is_err(),
            "{bad_task} {bad_run}"
        );
    }
}

#[test]
fn only_an_acknowledgement_at_the_same_time_resolves_a_retry_deletion() {
    let acknowledged = |at: i64| json!({"identity":"owner_test","at":at});
    let resolved = |reason: &str, at: i64| json!({"reason":reason,"at":at});
    for (acknowledgement, resolution, accepted) in [
        (Value::Null, Value::Null, true),
        (acknowledged(6), resolved("acknowledged", 6), true),
        (acknowledged(6), Value::Null, false),
        (Value::Null, resolved("acknowledged", 6), false),
        (acknowledged(6), resolved("acknowledged", 7), false),
        (acknowledged(6), resolved("dispatch_enabled", 6), false),
    ] {
        let mut item = row(DELETED, 1);
        item["acknowledgement"] = acknowledgement;
        item["resolution"] = resolution;
        assert_eq!(
            AttentionItem::decode(item.to_string().as_bytes(), PROJECT, get(1)).is_ok(),
            accepted,
            "{item}"
        );
    }
    for (base, scope) in [(DISK, ""), (WAITING, PROJECT), (STRANDED, PROJECT)] {
        let mut item = row(base, 1);
        item["acknowledgement"] = acknowledged(6);
        item["resolution"] = resolved("acknowledged", 6);
        assert!(
            AttentionItem::decode(item.to_string().as_bytes(), scope, get(1)).is_err(),
            "{item}"
        );
    }
}

#[test]
fn the_largest_retry_deletions_fit_their_column_and_a_full_page() {
    let max = i64::MAX as u64;
    let reference = |digit: &str| format!("sha256:{}", digit.repeat(64));
    let facts = json!({"kind":"retry_diagnostic_deleted","task":reference("a"),"route":"exhaustion_cascade","due_at":max,"gate":"not_applicable","class":"unverified_representation","operation":{"kind":"exhaustion","root":reference("b"),"root_revision":max,"position":u32::MAX,"count":u32::MAX}});
    let items: Vec<Value> = (max - 999..=max)
        .map(|id| {
            json!({"id":id,"facts":facts,"opened_at":max,"acknowledgement":{"identity":"a".repeat(128),"at":max},"resolution":{"reason":"acknowledged","at":max},"revision":max})
        })
        .collect();
    let args = AttentionListArgs {
        filter: Filter::All,
        limit: Some(1000),
        ..list()
    };
    let body = json!({ "items": items }).to_string();
    let page = AttentionListResult::decode(body.as_bytes(), PROJECT, &args).unwrap();
    assert_eq!(page.items.len(), 1000);
    assert_eq!(serde_json::to_vec(&page.items[0].facts).unwrap().len(), 426);
    assert!(page.encode(PROJECT, &args).unwrap().len() <= MAX_FRAME_BYTES);
}
