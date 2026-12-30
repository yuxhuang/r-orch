use std::num::NonZeroU64;

use clap::{CommandFactory, Parser};
use serde_json::json;

use super::*;

#[derive(Debug, Parser)]
struct Harness {
    #[command(subcommand)]
    command: AttentionSub,
}

fn id() -> RequestId {
    RequestId(NonZeroU64::new(1).expect("the fixture request id is nonzero"))
}

#[test]
fn attention_ack_cli_is_inactive_but_builds_the_typed_request() {
    assert!(
        crate::tree::Cli::command()
            .find_subcommand("attention")
            .is_none()
    );
    let harness = Harness::try_parse_from(["attention", "ack", "7", "--expected-revision", "3"])
        .expect("the inactive CLI parses an acknowledgement");
    let request = harness
        .command
        .request(
            id(),
            Some(RequestKey::new("synthetic-ack-cli").expect("a valid key")),
        )
        .expect("the CLI builds an acknowledgement");
    let bytes = serde_json::to_vec(&request).expect("the frame serializes");
    assert_eq!(AttentionAckFrame::decode(&bytes), Ok(request));
    for (id_value, expected_revision) in [(0, None), (1 << 63, None), (7, Some(0))] {
        let change = AttentionSub::Ack {
            id: id_value,
            expected_revision,
        };
        let error = change
            .request(id(), None)
            .expect_err("invalid arguments must be refused");
        assert_eq!(error.code, ErrorCode::InvalidArguments);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
}

#[test]
fn attention_ack_cli_checks_the_reply_and_renders_the_item() {
    let change = AttentionSub::Ack {
        id: 7,
        expected_revision: None,
    };
    let raw = RawValue::from_string(
        r#"{"id":7,"facts":{"kind":"dispatch_off_with_work","waiting_tasks":1,"oldest_waiting_at":10},"opened_at":20,"acknowledgement":{"identity":"local_owner","at":20},"resolution":null,"revision":2}"#.into(),
    )
    .expect("the acknowledgement is JSON");
    assert_eq!(
        change
            .render("synthetic-project", &raw, None)
            .expect("text output"),
        "Acknowledged attention item 7 (revision 2).\n"
    );

    let expected: serde_json::Value = serde_json::from_str(raw.get()).expect("the expected item");
    let json = change
        .render("synthetic-project", &raw, Some(StructuredFormat::Json))
        .expect("JSON output");
    let actual: serde_json::Value = serde_json::from_str(&json).expect("the rendered JSON item");
    assert_eq!(expected, actual);
    let wrong = AttentionSub::Ack {
        id: 8,
        expected_revision: None,
    };
    let error = wrong
        .render("synthetic-project", &raw, None)
        .expect_err("a different id is refused");
    assert_eq!(error.execution, Execution::Completed);
}

/// One acknowledged item of each kind as `attention.ack` answers it, with the
/// scope that may read it. Item 7.
fn acknowledged_of_each_kind() -> [(&'static str, serde_json::Value); 4] {
    let item = |facts: serde_json::Value, resolution: serde_json::Value| {
        json!({
            "id": 7, "facts": facts, "opened_at": 20,
            "acknowledgement": {"identity": "local_owner", "at": 20},
            "resolution": resolution, "revision": 2
        })
    };
    [
        (
            "",
            item(
                json!({
                    "kind": "disk_floor", "free_bytes": 1, "floor_bytes": 2,
                    "subject": {"kind": "project_workspaces", "project": "p9"}
                }),
                json!(null),
            ),
        ),
        (
            "synthetic-project",
            item(
                json!({
                    "kind": "dispatch_off_with_work",
                    "waiting_tasks": 1, "oldest_waiting_at": 10
                }),
                json!(null),
            ),
        ),
        (
            "synthetic-project",
            item(
                json!({
                    "kind": "stranded_lease", "run": "run_1", "task": "tsk_1",
                    "lineage": "0123456789abcdef0123456789abcdef", "epoch": 1,
                    "task_in_progress": true, "agent_busy": false
                }),
                json!(null),
            ),
        ),
        (
            "synthetic-project",
            item(
                json!({
                    "kind": "retry_diagnostic_deleted", "task": "tsk_2",
                    "route": "local_claim", "due_at": 0, "gate": "elapsed", "class": "damaged",
                    "operation": {"kind": "claim", "run": "run_2", "attempt": 1, "epoch": 1}
                }),
                json!({"reason": "acknowledged", "at": 20}),
            ),
        ),
    ]
}

const FORMATS: [Option<StructuredFormat>; 3] = [
    None,
    Some(StructuredFormat::Json),
    Some(StructuredFormat::Yaml),
];

fn ack_seven() -> AttentionSub {
    AttentionSub::Ack {
        id: 7,
        expected_revision: None,
    }
}

fn raw(item: &serde_json::Value) -> Box<RawValue> {
    RawValue::from_string(item.to_string()).expect("the reply is JSON")
}

#[test]
fn acknowledging_any_kind_prints_no_remedy_or_other_prose() {
    for (scope, item) in acknowledged_of_each_kind() {
        let text = ack_seven()
            .render(scope, &raw(&item), None)
            .expect("text output");
        let json = ack_seven()
            .render(scope, &raw(&item), Some(StructuredFormat::Json))
            .expect("JSON output");
        let printed: serde_json::Value = serde_json::from_str(&json).expect("the rendered item");
        assert_eq!(
            (text.as_str(), printed),
            ("Acknowledged attention item 7 (revision 2).\n", item)
        );
    }
}

#[test]
fn an_acknowledgement_reply_with_injected_text_or_an_invalid_id_prints_none_of_it() {
    const MARKER: &str = "$(touch canary); --yes\u{1b}[31m";
    let mut hostile = Vec::new();
    for (scope, item) in acknowledged_of_each_kind() {
        for field in ["remedy", "title", "detail"] {
            let mut beside_facts = item.clone();
            beside_facts[field] = json!(MARKER);
            let mut in_facts = item.clone();
            in_facts["facts"][field] = json!(MARKER);
            hostile.extend([(scope, beside_facts), (scope, in_facts)]);
        }
        for id in [
            "/facts/subject/project",
            "/facts/run",
            "/facts/task",
            "/facts/operation/run",
            "/acknowledgement/identity",
        ] {
            let mut replaced = item.clone();
            if let Some(value) = replaced.pointer_mut(id) {
                *value = json!(MARKER);
                hostile.push((scope, replaced));
            }
        }
    }
    // Six added fields a kind, four identities and one id in each place:
    // the workspaces project, the stranded run and task, the retry task and run.
    assert_eq!(hostile.len(), 4 * 6 + 4 + 5);

    for (scope, item) in hostile {
        for format in FORMATS {
            let printed = ack_seven()
                .render(scope, &raw(&item), format)
                .map_err(|error| error.message.to_string());
            assert_eq!(
                printed,
                Err("cannot read the daemon's attention.ack result".to_owned()),
                "{item}"
            );
        }
    }
}
