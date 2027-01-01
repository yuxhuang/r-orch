use std::sync::Arc;

use orch_core::store::leases::Lease;
use orch_core::store::{Caller, Entity, EntityKind, Storage};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::paths::Paths;
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::response::OkFrame3;
use serde_json::{Value, json};

use super::super::tests::{
    Refusing, change_error, frame, owner_of, run_frame, run_frame_with_cancellation,
};
use super::super::{Authenticated, Reply, Served, admit_route};
use crate::ops::OpContext;
use crate::ops::authorization::tests::{session, task, worker};

const ADD: &str = r#"{"alias":"peer","addr":"example.invalid"}"#;
const REMOVE: &str = r#"{"alias":"peer"}"#;

fn invented() -> (tempfile::TempDir, String) {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root
        .path()
        .to_str()
        .expect("the fixture path is UTF-8")
        .into();
    (root, project)
}

fn over(root: &tempfile::TempDir, associated: Option<bool>) -> Refusing {
    Refusing::serving(root.path(), associated, None)
}

async fn call(project: &str, refusing: &Refusing, operation: &str, args: &str) -> Reply {
    run_frame(project, refusing, frame(operation, args))
        .await
        .expect("the route gives a reply")
}

fn applied(reply: Reply) -> Value {
    let line = match reply {
        Reply::Change(line) => line,
        Reply::Read(reply) => reply.lines().next().expect("a terminal line"),
    };
    let ok: OkFrame3 = serde_json::from_slice(&line).expect("the operation succeeded");
    serde_json::from_str(ok.ok.get()).expect("the result is JSON")
}

async fn aliases(project: &str, refusing: &Refusing) -> Vec<String> {
    applied(call(project, refusing, "remote.list", "{}").await)
        .as_array()
        .expect("a list of remotes")
        .iter()
        .map(|entry| entry["alias"].as_str().expect("an alias").to_owned())
        .collect()
}

fn registry_is_absent(root: &tempfile::TempDir) -> bool {
    !Paths::new(root.path()).remotes_path().exists()
}

#[tokio::test]
async fn registry_adds_lists_and_removes_over_the_host_registry() {
    let (root, project) = invented();
    let refusing = over(&root, Some(false));
    assert!(aliases(&project, &refusing).await.is_empty());

    let added = applied(call(&project, &refusing, "remote.add", ADD).await);
    assert_eq!(added["alias"], "peer");
    assert_eq!(added["addr"], "example.invalid:7690");
    assert_eq!(aliases(&project, &refusing).await, ["peer"]);
    let duplicate = change_error(call(&project, &refusing, "remote.add", ADD).await);
    assert_eq!(duplicate.execution, Execution::NotExecuted);

    assert_eq!(
        applied(call(&project, &refusing, "remote.remove", REMOVE).await),
        Value::Null
    );
    assert!(aliases(&project, &refusing).await.is_empty());
    assert_eq!(refusing.calls(), ["remove_remote"]);
}

#[tokio::test]
async fn registry_remove_keeps_an_alias_with_an_unfinished_association() {
    let (root, project) = invented();
    call(&project, &over(&root, None), "remote.add", ADD).await;

    for (associated, code) in [
        (Some(true), ErrorCode::Conflict),
        (None, ErrorCode::ShuttingDown),
    ] {
        let refusing = over(&root, associated);
        let error = change_error(call(&project, &refusing, "remote.remove", REMOVE).await);
        assert_eq!(error.code, code, "{associated:?}");
        assert_eq!(error.execution, Execution::NotExecuted, "{associated:?}");
        assert_eq!(refusing.calls(), ["remove_remote"], "{associated:?}");
        assert_eq!(aliases(&project, &refusing).await, ["peer"]);
        if associated == Some(true) {
            assert_eq!(
                error.message.as_str(),
                "Remote peer cannot be removed. The end of these runs is not confirmed: run_held. \
                 orch could not check whether they ended. Cancel any that are open. If they have \
                 ended, repeat with --assume-stopped."
            );
        }
    }
}

#[tokio::test]
async fn registry_remove_passes_the_owners_confirmation_to_the_custody_owner() {
    let (root, project) = invented();
    call(&project, &over(&root, None), "remote.add", ADD).await;
    let refusing = over(&root, Some(true));
    let args = r#"{"alias":"peer","assume_stopped":true}"#;
    change_error(call(&project, &refusing, "remote.remove", args).await);
    assert_eq!(refusing.calls(), ["remove_remote_assumed_stopped"]);
}

#[tokio::test]
async fn registry_confirmed_removal_is_refused_before_the_host_is_asked() {
    let (root, project) = invented();
    call(&project, &over(&root, None), "remote.add", ADD).await;
    let remotes = Paths::new(root.path()).remotes_path();
    let registered = std::fs::read(&remotes).expect("the added remote");
    let host = over(&root, Some(true));
    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: 100,
    };
    let facts = Served {
        project: &project,
        lease: Some(&lease),
        now_ms: 0,
    };
    let admit = |connection: &OpContext, session_id: u64, caller: Caller, args: &str| {
        let record = Authenticated {
            session_id,
            caller,
            lease: Some(lease.clone()),
        };
        admit_route(
            &facts,
            connection,
            Some(&record),
            &frame("remote.remove", args),
        )
    };
    let in_project = |mut caller: Caller| {
        caller.project.clone_from(&project);
        caller
    };
    let confirmed = r#"{"alias":"peer","assume_stopped":true}"#;

    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let another = session(CallerKind::Cli, SessionMode::Normal);
    let mut refused: Vec<(OpContext, u64, Caller)> = [
        (CallerKind::Agent, SessionMode::Normal),
        (CallerKind::Web, SessionMode::Normal),
        (CallerKind::Tui, SessionMode::Normal),
        (CallerKind::Mcp, SessionMode::AllowDestructive),
        (CallerKind::Cli, SessionMode::ReadOnly),
    ]
    .into_iter()
    .map(|(kind, mode)| {
        let connection = session(kind, mode);
        let id = connection.session_id;
        (connection, id, owner_of(&project))
    })
    .collect();
    for caller in [
        in_project(worker()),
        in_project(task()),
        owner_of("another project"),
    ] {
        refused.push((cli.clone(), cli.session_id, caller));
    }
    // The owner's record, presented by a connection it was not made for.
    refused.push((cli.clone(), another.session_id, owner_of(&project)));

    for (connection, session_id, caller) in refused {
        let case = format!("{:?} {caller:?}", connection.session);
        let error = admit(&connection, session_id, caller, confirmed).expect_err(&case);
        assert_eq!(error.code, ErrorCode::NotPermitted, "{case}");
        assert_eq!(error.execution, Execution::NotExecuted, "{case}");
        // The refusal names no alias and no run.
        assert_eq!(
            error.message.as_str(),
            "operation is not permitted for this session",
            "{case}"
        );
    }
    assert!(host.calls().is_empty());
    assert_eq!(std::fs::read(&remotes).expect("still there"), registered);

    admit(&cli, cli.session_id, owner_of(&project), confirmed)
        .expect("the owner at the command line");
    // Without the confirmation the 1.0 sessions keep the removal (AP3).
    for kind in [CallerKind::Agent, CallerKind::Web, CallerKind::Tui] {
        let connection = session(kind, SessionMode::Normal);
        admit(
            &connection,
            connection.session_id,
            owner_of(&project),
            REMOVE,
        )
        .unwrap_or_else(|error| panic!("{kind:?}: {error:?}"));
    }
}

#[tokio::test]
async fn registry_listen_writes_only_the_preference_row() {
    let (root, project) = invented();
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = DataDir::acquire(&root.path().join("data"), &holder).expect("a new data directory");
    let storage = Arc::new(
        SqliteStorage::open(Arc::new(data), StorageOptions::default()).expect("a new database"),
    );
    let refusing = Refusing::serving(root.path(), None, Some(Arc::clone(&storage)));

    for (args, expected) in [
        (r#"{"enabled":true}"#, json!("127.0.0.1:7690")),
        (
            r#"{"enabled":true,"addr":"[0:0:0:0:0:0:0:1]:7691"}"#,
            json!("[::1]:7691"),
        ),
        (r#"{"enabled":false}"#, Value::Null),
    ] {
        assert_eq!(
            applied(call(&project, &refusing, "remote.listen", args).await),
            Value::Null
        );
        let view = storage
            .read(owner_of(&project))
            .await
            .expect("read the invented project");
        let row = view
            .get(EntityKind::Config, "peer.listen")
            .await
            .expect("read the setting")
            .expect("the setting is stored");
        let Entity::Config(entry) = row.entity else {
            panic!("expected a configuration row");
        };
        assert_eq!(entry.value, expected.to_string());
    }
    assert_eq!(refusing.calls(), ["write", "write", "write"]);
    assert!(registry_is_absent(&root));
    storage.close().await.expect("the fixture database closes");
}

#[tokio::test]
async fn registry_listen_validates_before_touching_a_stopping_writer() {
    let (root, project) = invented();
    let refusing = over(&root, None);
    for (args, diagnostic) in [
        (
            r#"{"enabled":false,"addr":"127.0.0.1:7690"}"#,
            "remote listen off does not accept an address",
        ),
        (
            r#"{"enabled":true,"addr":"example.invalid:7690"}"#,
            "Listen address must be an IP address and port",
        ),
    ] {
        let error = change_error(call(&project, &refusing, "remote.listen", args).await);
        assert_eq!(error.code, ErrorCode::InvalidArguments, "{args}");
        assert_eq!(error.message.as_str(), diagnostic);
        assert_eq!(error.execution, Execution::NotExecuted, "{args}");

        let reply =
            run_frame_with_cancellation(&project, &refusing, frame("remote.listen", args), true)
                .await
                .expect("a cancelled change answers its envelope");
        let error = change_error(reply);
        assert_eq!(error.code, ErrorCode::Conflict, "{args}");
        assert_eq!(error.message.as_str(), "request cancelled before execution");
        assert_eq!(error.execution, Execution::NotExecuted, "{args}");
    }
    assert!(refusing.calls().is_empty());
    assert!(registry_is_absent(&root));
}

#[tokio::test]
async fn registry_listen_reports_a_stopping_writer() {
    let (root, project) = invented();
    let refusing = over(&root, None);
    let args = r#"{"enabled":true}"#;
    let error = change_error(call(&project, &refusing, "remote.listen", args).await);
    assert_eq!(error.code, ErrorCode::ShuttingDown);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(refusing.calls(), ["write"]);
    assert!(registry_is_absent(&root));
}

#[test]
fn registry_writes_refuse_a_read_only_session_before_any_handler() {
    let (root, project) = invented();
    let facts = Served {
        project: &project,
        lease: None,
        now_ms: 0,
    };
    let connection = session(CallerKind::Cli, SessionMode::ReadOnly);
    let record = Authenticated {
        session_id: connection.session_id,
        caller: owner_of(&project),
        lease: None,
    };
    for (operation, args) in [
        ("remote.add", ADD),
        ("remote.remove", REMOVE),
        ("remote.listen", r#"{"enabled":false}"#),
        (
            "remote.listen",
            r#"{"enabled":true,"addr":"not an address"}"#,
        ),
        (
            "remote.listen",
            r#"{"enabled":false,"addr":"127.0.0.1:7690"}"#,
        ),
    ] {
        let error = admit_route(&facts, &connection, Some(&record), &frame(operation, args))
            .expect_err("a read-only session changes nothing");
        assert_eq!(error.code, ErrorCode::NotPermitted, "{operation}");
        assert_eq!(error.execution, Execution::NotExecuted, "{operation}");
    }
    assert!(registry_is_absent(&root));
}

#[tokio::test]
async fn registry_list_of_a_damaged_file_is_not_executed() {
    let (root, project) = invented();
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the invented project");
    std::fs::write(paths.remotes_path(), b"[not a registry").expect("damage the registry");
    let error = run_frame(&project, &over(&root, None), frame("remote.list", "{}"))
        .await
        .expect_err("a damaged registry gives no list");
    assert!(error.message.as_str().contains("remotes.yml"), "{error:?}");
    assert_eq!(error.execution, Execution::NotExecuted);
}

#[tokio::test]
async fn registry_cancelled_calls_start_nothing() {
    let (root, project) = invented();
    let refusing = over(&root, Some(false));
    let listed = run_frame_with_cancellation(&project, &refusing, frame("remote.list", "{}"), true)
        .await
        .expect_err("a cancelled read starts nothing");
    assert_eq!(listed.code, ErrorCode::Conflict);
    assert_eq!(listed.execution, Execution::NotExecuted);

    let added = run_frame_with_cancellation(&project, &refusing, frame("remote.add", ADD), true)
        .await
        .expect("a change answers its envelope");
    assert_eq!(change_error(added).execution, Execution::NotExecuted);
    assert!(refusing.calls().is_empty());
    assert!(registry_is_absent(&root));
}
