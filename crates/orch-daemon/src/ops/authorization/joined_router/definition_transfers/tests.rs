use super::super::tests::{Refusing, change_error, decoded, run_frame, with_database};
use super::super::{ErrorBody, ErrorCode, Execution};

#[tokio::test]
async fn task_and_agent_transfers_keep_their_distinct_refusal_order() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    for (op, id) in [
        ("task.definition.apply", "tsk_one"),
        ("agent.definition.apply", "agt_one"),
    ] {
        for key in [None, Some("invented-change-key")] {
            let mut request = serde_json::json!({
                "id": 1, "req": {"op": op, "args": {"id": id, "definition": {
                    "kind": "patch", "input": {"format": "json", "input_transfer": "tok_invented"}
                }}}
            });
            if let Some(key) = key {
                request["key"] = serde_json::json!(key);
            }
            let runtime = if op == "agent.definition.apply" && key.is_none() {
                with_database(root.path())
            } else {
                Refusing::default()
            };
            let result = run_frame(project, &runtime, decoded(&request.to_string()))
                .await
                .expect("an admitted definition change has a change envelope");
            let (code, message, calls): (_, _, &[_]) = match (op, key) {
                ("task.definition.apply", _) => (
                    ErrorCode::General,
                    "task.definition.apply is not available: this request shape has no joined handler",
                    &[],
                ),
                (_, Some(_)) => (
                    ErrorCode::InvalidArguments,
                    "a request key cannot be used with a definition input transfer",
                    &[],
                ),
                (_, None) => (
                    ErrorCode::InvalidArguments,
                    "supply an inline definition document",
                    &["write"],
                ),
            };
            assert_eq!(
                change_error(result),
                ErrorBody::new(code, message, Execution::NotExecuted)
            );
            assert_eq!(runtime.calls(), calls, "{op} {key:?}");
        }
    }
}
