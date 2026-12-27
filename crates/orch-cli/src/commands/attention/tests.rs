use std::num::NonZeroU64;

use clap::{CommandFactory, Parser};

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
