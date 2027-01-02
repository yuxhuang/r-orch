//! A definition too large to inline, as the MCP tools send it over protocol 3.

use super::task::definition_input;
use crate::commands::apply_transfer_tests::{assert_uploaded, large, observed, open};
use crate::mcp::identity::Identity;
use crate::mcp::registry::CallContext;
use crate::mcp::server::Connector;
use orch_proto::ops::args;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn a_large_definition_file_is_uploaded_and_applied_on_the_calls_session() {
    let (dir, connection, peer) = open(None).await;
    std::fs::write(dir.path().join("task.json"), large().to_string()).expect("definition file");
    let session = Arc::new(Mutex::new(Some(connection)));
    // A second connection would find none to take.
    let connector: Connector = Arc::new(move || {
        let connection = session.lock().expect("session").take();
        Box::pin(async move { Ok(connection.expect("one session per call")) })
    });
    let cx = CallContext::new(
        connector,
        dir.path().to_path_buf(),
        Identity::of(None),
        false,
    );

    let (_path, definition) = definition_input(&cx, "task.json", None, args::MutationKind::Patch)
        .await
        .expect("upload the definition");
    cx.request(args::TaskDefinitionApplyArgs {
        id: "tsk_apply".to_owned().try_into().expect("task id"),
        definition,
    })
    .await
    .expect("apply the uploaded definition");
    drop(cx);

    assert_uploaded(&observed(peer).await, "task.definition.apply");
}
