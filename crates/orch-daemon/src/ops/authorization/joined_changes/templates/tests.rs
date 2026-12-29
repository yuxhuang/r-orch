use std::future::Future;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use orch_core::store::{Caller, Principal};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::path::WirePath;
use orch_proto::v3::request::RequestFrame3;
use serde_json::json;

use super::*;
use crate::ops::OpContext;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::session;

/// An invented template in its own temporary folder.
fn invented_template() -> tempfile::TempDir {
    let root = tempfile::tempdir().expect("a new invented template");
    std::fs::create_dir(root.path().join("agents")).expect("an agents folder");
    std::fs::write(
        root.path().join("org.yml"),
        r#"{"schema_version":1,"name":"invented","description":"before","lead":"lead"}"#,
    )
    .expect("an org file");
    std::fs::write(
        root.path().join("agents/lead.yml"),
        r#"{"name":"lead","role":"leads"}"#,
    )
    .expect("an agent file");
    root
}

fn org_file(root: &Path) -> String {
    std::fs::read_to_string(root.join("org.yml")).expect("the org file")
}

fn update(root: &Path) -> RequestFrame3 {
    let selector = json!({"template_dir": WirePath::new(root).expect("a path")});
    let document = json!({"schema_version": 1, "name": "invented",
        "description": "after", "lead": "lead"});
    let line = json!({"id": 1, "req": {"op": "org.template.definition.apply", "args": {
        "selector": selector,
        "definition": {"kind": "update",
            "input": {"format": "json", "document": document.to_string()}}}}});
    RequestFrame3::decode(line.to_string().as_bytes()).expect("a literal request")
}

fn admitted(root: &Path) -> (OpContext, AdmittedChange) {
    let project = root.to_str().expect("a UTF-8 fixture path");
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let record = Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        },
        lease: None,
    };
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let change = AdmittedChange::admit(&facts, &connection, Some(&record), &update(root))
        .expect("the owner can write a template");
    (connection, change)
}

#[tokio::test]
async fn a_publication_outlives_the_caller_that_started_it() {
    let root = invented_template();
    let before = org_file(root.path());
    let (_connection, change) = admitted(root.path());
    let staging = StagingChanges::default();

    let mut running = Box::pin(change.run_template_change(&staging));
    // One poll reaches the publication task, which this runtime has not run.
    let pending =
        std::future::poll_fn(|cx| Poll::Ready(running.as_mut().poll(cx).is_pending())).await;
    assert!(pending);
    assert_eq!(org_file(root.path()), before);
    drop(running);

    tokio::time::timeout(Duration::from_secs(10), async {
        while org_file(root.path()) == before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the owned publication finishes");
    assert!(org_file(root.path()).contains("after"));
}

#[tokio::test]
async fn a_request_cancelled_while_it_waits_for_the_lock_writes_nothing() {
    let root = invented_template();
    let before = org_file(root.path());
    let held = std::fs::File::create(root.path().join(".template.lock")).expect("a lock file");
    held.lock().expect("hold the template lock");
    let (connection, change) = admitted(root.path());
    let staging = StagingChanges::default();

    let (outcome, ()) = tokio::join!(change.run_template_change(&staging), async {
        tokio::time::sleep(Duration::from_millis(30)).await;
        connection.cancelled.store(true, Ordering::SeqCst);
        drop(held);
    });
    let error = outcome.expect_err("the request was cancelled");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(org_file(root.path()), before);
}
