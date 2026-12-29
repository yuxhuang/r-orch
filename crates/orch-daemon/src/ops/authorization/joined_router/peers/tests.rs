use super::super::tests::{Refusing, change_error, frame, lost_receipt, run_frame, with_scratch};
use super::super::{ErrorBody, ErrorCode, Execution};

#[tokio::test]
async fn peer_changes_keep_their_refusals_and_never_write() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    for (op, args) in [
        (
            "task.create",
            r#"{"title":"invented","assignee":"agt_one@invented"}"#,
        ),
        (
            "task.assign",
            r#"{"id":"tsk_one","agent_id":"agt_one@invented"}"#,
        ),
        (
            "message.send",
            r#"{"from_agent_id":"agt_two","to_agent_id":"agt_one@invented","body":"invented"}"#,
        ),
        ("agent.stop", r#"{"id":"agt_one@invented"}"#),
    ] {
        let host = with_scratch(root.path());
        let reply = run_frame(project, &host, frame(op, args))
            .await
            .expect("an admitted peer change has a change envelope");
        let expected = if op == "agent.stop" {
            ErrorBody::new(
                ErrorCode::InvalidArguments,
                "peer agent stop is unavailable",
                Execution::NotExecuted,
            )
        } else {
            ErrorBody::new(
                ErrorCode::General,
                &format!("{op} is not available: this request shape has no joined handler"),
                Execution::NotExecuted,
            )
        };
        assert_eq!(change_error(reply), expected, "{op}");
        let calls: &[&str] = if op == "task.create" {
            &["disk_sampler"]
        } else {
            &[]
        };
        assert_eq!(host.calls(), calls, "{op}");
    }

    let runtime = Refusing::default();
    let args = serde_json::json!({
        "title": "invented",
        "assignee": "agt_one@invented",
        "attachments": [orch_proto::path::WirePath::new(root.path().join("invented.txt"))
            .expect("an invented attachment path")],
    });
    let reply = run_frame(project, &runtime, frame("task.create", &args.to_string()))
        .await
        .expect("the attachment refusal has a change envelope");
    assert_eq!(
        change_error(reply),
        ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        )
    );
    assert_eq!(runtime.calls(), ["open_staging"]);
}

#[tokio::test]
async fn peer_agent_get_still_uses_only_the_joined_read() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let runtime = Refusing::failing(lost_receipt);
    let error = run_frame(
        project,
        &runtime,
        frame("agent.get", r#"{"id":"agt_one@invented"}"#),
    )
    .await
    .expect_err("the joined snapshot failed");
    assert_eq!(
        error,
        ErrorBody {
            execution: Execution::NotExecuted,
            ..crate::ops::authorization::joined_reads::native_error(lost_receipt())
        }
    );
    assert_eq!(runtime.calls(), ["read"]);
}
