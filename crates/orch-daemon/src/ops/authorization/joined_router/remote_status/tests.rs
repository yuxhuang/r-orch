use std::path::Path;
use std::sync::Arc;

use orch_core::store::{ConfigEntry, Entity, Lane, StorageExt};
use orch_domain::{AgentConfig, InboundStatus, LinkState, RemoteConfig};
use orch_engine::peer_facade::PeerListenerSnapshot;
use orch_infra::sqlite::SqliteStorage;
use orch_infra::storage::{Paths, fs_utils::MAX_YAML_READ_SIZE};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::results::RemoteStatusReport;
use serde_json::{Value, json};

use super::super::host::tests::front;
use super::super::host::{Front, JoinedHost};
use super::super::tests::{Refusing, frame, owner, owner_of, with_database};
use super::super::{Call, ErrorBody, ErrorCode, Execution, Reply, Served};
use crate::ops::authorization::tests::session;
use crate::ops::peripheral::offline;

fn fixture(root: &Path) -> (Front<Refusing, JoinedHost>, Arc<SqliteStorage>) {
    let runtime = with_database(root);
    let storage = Arc::clone(runtime.storage.as_ref().expect("fixture database"));
    let (front, _) = front(root, runtime);
    (front, storage)
}

async fn request(
    front: &Front<Refusing, JoinedHost>,
    operation: &str,
    args: &str,
    authenticated: bool,
    cancelled: bool,
) -> Result<Value, ErrorBody> {
    let base = session(CallerKind::Cli, SessionMode::ReadOnly);
    let project = front.project.as_str();
    let record = owner(
        &base,
        if authenticated {
            project
        } else {
            "another-project"
        },
    );
    let request = frame(operation, args);
    let ctx = crate::session::request_context(&base, request.id, &request.req, None);
    ctx.cancelled
        .store(cancelled, std::sync::atomic::Ordering::Relaxed);
    let call = Call::detached(
        &record,
        Served {
            project,
            lease: None,
            now_ms: 0,
        },
        &front.boundary,
        request,
        ctx,
    );
    let Reply::Read(reply) = call.run(&*front.runtime, &*front.host).await? else {
        panic!("a fixture read must return a read reply");
    };
    let line = reply.lines().next().expect("fixture read returns a frame");
    let wire: Value = serde_json::from_slice(&line).expect("decode fixture reply");
    Ok(wire["ok"].clone())
}

#[tokio::test]
async fn joined_agent_list_can_follow_its_stored_page_with_empty_remote_status() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("fixture path is UTF-8");
    let (front, storage) = fixture(root.path());
    let mut local = orch_core::test_support::make_agent();
    local.id = "agt_local".into();
    storage
        .transaction(owner_of(project), Lane::Entities, move |unit| {
            unit.create(Entity::Agent(Box::new(local)))
        })
        .await
        .expect("store one local agent");

    let page = request(&front, "agent.list", "{}", true, false)
        .await
        .expect("read the stored agent page");
    assert_eq!(page["items"][0]["id"], "agt_local", "{page}");
    assert_eq!(page["items"].as_array().expect("stored agents").len(), 1);
    assert!(page["next_cursor"].is_null(), "{page}");
    let status = request(&front, "remote.status", "{}", true, false)
        .await
        .expect("a project with no peers still supplies the next read");
    assert_eq!(
        status,
        json!({
            "listen": null,
            "listen_configured": null,
            "controller": null,
            "last_session_error": null,
            "inbound": null,
            "remotes": [],
        })
    );
    storage.close().await.expect("settle fixture storage");
}

#[tokio::test]
async fn joined_remote_status_returns_configured_snapshots_in_registry_order() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("fixture path is UTF-8");
    let (front, storage) = fixture(root.path());
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize peer files");
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "peer.listen".into(),
                value: r#""127.0.0.1:7690""#.into(),
            }))
        })
        .await
        .expect("store the project's listen setting");
    let files = orch_infra::storage::remote::FileRemoteStore::new(paths.clone());
    let remote = |alias: &str| RemoteConfig {
        alias: alias.into(),
        addr: "invented:7690".into(),
        added_at: "2026-01-01T00:00:00Z".into(),
    };
    let first = remote("z-first");
    let second = remote("a-second");
    for entry in [&first, &second] {
        files
            .add(entry.clone())
            .await
            .expect("register a fixture peer");
    }
    let mut agent = orch_core::test_support::make_agent();
    agent.id = "agt_remote".into();
    let mut snapshot = offline(first);
    snapshot.online = true;
    snapshot.link_state = LinkState::Online;
    snapshot.attempts = 3;
    snapshot.agents = vec![agent.clone()];
    files
        .write_status(&snapshot)
        .await
        .expect("seed a stale online snapshot");
    let inbound = InboundStatus {
        controller_name: "synthetic-inbound".into(),
        instance_id: "synthetic-instance".into(),
        connected_since: "2026-01-01T00:00:00Z".into(),
        agents: vec![agent.clone()],
        controller_version: None,
    };
    files
        .write_inbound(&inbound)
        .await
        .expect("seed the inbound snapshot");
    std::fs::write(
        paths.remotes_dir().join("_listener.json"),
        b"legacy listener decoy",
    )
    .expect("seed a listener file that the joined read must ignore");

    let wire = request(&front, "remote.status", "{}", true, false)
        .await
        .expect("read only the admitted project's snapshots");
    let status: RemoteStatusReport = serde_json::from_value(wire).expect("1.0 report shape");
    assert_eq!(status.listen_configured.as_deref(), Some("127.0.0.1:7690"));
    assert_eq!(status.listen, None);
    assert_eq!(status.controller, None);
    assert_eq!(status.last_session_error, None);
    // Peer files retain the public projection, including the approval policy.
    agent.config = AgentConfig {
        approval_policy: agent.config.approval_policy,
        ..AgentConfig::default()
    };
    agent.autonomous = Some(false);
    assert_eq!(
        status.inbound,
        Some(InboundStatus {
            agents: vec![agent.clone()],
            ..inbound
        })
    );
    assert_eq!(status.remotes.len(), 2);
    assert_eq!(status.remotes[0].alias, "z-first");
    assert_eq!(status.remotes[0].agents, [agent]);
    assert!(!status.remotes[0].online);
    assert_eq!(status.remotes[0].link_state, LinkState::Connecting);
    assert_eq!(status.remotes[0].attempts, 0);
    assert_eq!(status.remotes[1], offline(second));
    storage.close().await.expect("settle fixture storage");
}

#[tokio::test]
async fn joined_remote_status_refuses_wrong_project_and_cancellation_before_reads() {
    let root = tempfile::tempdir().expect("an invented project");
    let mut runtime = with_database(root.path());
    runtime.listener = Some(PeerListenerSnapshot {
        bound: "127.0.0.1:37690".parse().expect("fixture address"),
        controller: Some("live-controller".into()),
    });
    let storage = Arc::clone(runtime.storage.as_ref().expect("fixture database"));
    let (front, _) = front(root.path(), runtime);
    storage
        .close()
        .await
        .expect("close storage to expose accidental reads");
    for (authenticated, cancelled, expected) in [
        (false, false, ErrorCode::NotPermitted),
        (false, true, ErrorCode::NotPermitted),
        (true, true, ErrorCode::Conflict),
    ] {
        let error = request(&front, "remote.status", "{}", authenticated, cancelled)
            .await
            .expect_err("the route refuses before opening the snapshot");
        assert_eq!(error.code, expected);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    assert!(
        front.runtime.calls().is_empty(),
        "refusal precedes all suppliers"
    );
}

#[tokio::test]
async fn joined_remote_status_rejects_bad_or_oversized_registry_without_a_report() {
    let root = tempfile::tempdir().expect("an invented project");
    let (front, storage) = fixture(root.path());
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize peer files");

    for (bytes, diagnostic) in [
        (b"malformed: [".to_vec(), "remotes.yml"),
        (vec![b' '; MAX_YAML_READ_SIZE + 1], "exceeds 1 MiB"),
    ] {
        std::fs::write(paths.remotes_path(), bytes).expect("write synthetic registry");
        let error = request(&front, "remote.status", "{}", true, false)
            .await
            .expect_err("the route refuses a registry that cannot be read within bounds");
        assert!(error.message.as_str().contains(diagnostic), "{error:?}");
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    storage.close().await.expect("settle fixture storage");
}

#[tokio::test]
async fn joined_remote_status_asks_the_runtime_which_peers_are_online() {
    let root = tempfile::tempdir().expect("an invented project");
    let mut runtime = with_database(root.path());
    runtime.linked = Some("linked");
    let storage = Arc::clone(runtime.storage.as_ref().expect("fixture database"));
    let (front, _) = front(root.path(), runtime);
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize peer files");
    let files = orch_infra::storage::remote::FileRemoteStore::new(paths);
    let remote = |alias: &str| RemoteConfig {
        alias: alias.into(),
        addr: "invented:7690".into(),
        added_at: "2026-01-01T00:00:00Z".into(),
    };
    for alias in ["linked", "other"] {
        files
            .add(remote(alias))
            .await
            .expect("register a fixture peer");
    }

    let wire = request(&front, "remote.status", "{}", true, false)
        .await
        .expect("read the served status");
    let status: RemoteStatusReport = serde_json::from_value(wire).expect("1.0 report shape");
    assert!(status.remotes[0].online, "{status:?}");
    assert_eq!(status.remotes[0].link_state, LinkState::Online);
    assert_eq!(status.remotes[1], offline(remote("other")));
    storage.close().await.expect("settle fixture storage");
}

#[tokio::test]
async fn joined_remote_status_reports_why_a_connected_link_is_not_ready() {
    let root = tempfile::tempdir().expect("an invented project");
    let mut runtime = with_database(root.path());
    runtime.faulted = Some(("unsaved", "an invented public reason"));
    let storage = Arc::clone(runtime.storage.as_ref().expect("fixture database"));
    let (front, _) = front(root.path(), runtime);
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize peer files");
    let files = orch_infra::storage::remote::FileRemoteStore::new(paths);
    let remote = RemoteConfig {
        alias: "unsaved".into(),
        addr: "invented:7690".into(),
        added_at: "2026-01-01T00:00:00Z".into(),
    };
    files
        .add(remote.clone())
        .await
        .expect("register a fixture peer");

    let wire = request(&front, "remote.status", "{}", true, false)
        .await
        .expect("read the served status");
    let status: RemoteStatusReport = serde_json::from_value(wire).expect("1.0 report shape");
    let mut expected = offline(remote);
    expected.link_state = LinkState::Online;
    expected.last_error = Some("an invented public reason".into());
    assert_eq!(status.remotes, [expected]);
    storage.close().await.expect("settle fixture storage");
}

#[tokio::test]
async fn joined_remote_status_reports_live_address_separately_and_bounds_a_maximum_name() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("fixture path is UTF-8");
    let mut runtime = with_database(root.path());
    let controller = "\"\\".repeat(32);
    runtime.listener = Some(PeerListenerSnapshot {
        bound: "127.0.0.1:37690".parse().expect("fixture address"),
        controller: Some(controller.clone()),
    });
    let storage = Arc::clone(runtime.storage.as_ref().expect("fixture database"));
    let (front, _) = front(root.path(), runtime);
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "peer.listen".into(),
                value: r#""127.0.0.1:0""#.into(),
            }))
        })
        .await
        .expect("store the project's listen preference");

    let wire = request(&front, "remote.status", "{}", true, false)
        .await
        .expect("encode a report with the largest escaped controller name");
    assert_eq!(wire["listen"], "127.0.0.1:37690");
    assert_eq!(wire["listen_configured"], "127.0.0.1:0");
    assert_eq!(wire["controller"], controller);
    assert!(wire["inbound"].is_null());
    let bytes = serde_json::to_vec(&wire)
        .expect("encode the returned report")
        .len();
    assert!(bytes <= crate::session::MAX_STREAMED_RESULT_BYTES);
    assert!(front.runtime.calls().contains(&"peer_listener"));
    storage.close().await.expect("settle fixture storage");
}
