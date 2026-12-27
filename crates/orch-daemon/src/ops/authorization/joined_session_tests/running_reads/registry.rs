//! Paired registry reads on an invented project and a 1.0 config decoy.

use super::*;
use crate::ops::ServiceHandler;
use crate::ops::authorization::joined_session_tests::running_changes::registry::{
    assert_registry_history, legacy_handler, registry_frame,
};
use crate::ops::peripheral::offline;
use crate::ops::protocol3::read_error;
use orch_core::store::{ConfigEntry, StoreError};
use orch_domain::{InboundStatus, LinkState, RemoteConfig};
use orch_engine::NativeRuntime;
use orch_infra::storage::lock::acquire_lock;
use orch_infra::storage::remote::FileRemoteStore;
use orch_proto::ops::args::RemoteStatusArgs;
use orch_proto::ops::results::RemoteStatusReport;

const OTHER_PROJECT: &str = "registry-second-project";
const STORED_LISTEN: &str = "127.0.0.1:17690";
const DECOY_LISTEN: &str = "127.0.0.1:27690";

/// What the standalone daemon answers the same request with, on its served path.
pub(super) async fn standalone_failure(
    legacy: &ServiceHandler,
    frame: &RequestFrame3,
) -> ErrorBody {
    legacy
        .execute_request(&cli(), frame.req.clone())
        .await
        .map(drop)
        .expect_err("the standalone handler fails too")
}

async fn status(
    runtime: &NativeRuntime,
    admitted: AdmittedRead,
    files: &FileRemoteStore,
) -> Result<ReadReply, ErrorBody> {
    admitted
        .run_remote_status(
            |caller, work| runtime.read(caller, work),
            || files.clone(),
            |_| false,
        )
        .await
}

async fn paired_reads() {
    let root = tempfile::tempdir().expect("a fresh served project");
    let second = tempfile::tempdir().expect("a fresh unrelated project");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the served project");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let storage = open_storage(&data);
    for (project, value) in [
        (&*served.key, STORED_LISTEN),
        (OTHER_PROJECT, "127.0.0.1:37690"),
    ] {
        storage
            .transaction(owner(project), Lane::Entities, move |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: "peer.listen".into(),
                    value: json!(value).to_string(),
                }))
            })
            .await
            .expect("seed the project's listen preference");
    }
    storage.close().await.expect("settle the seeding writes");
    drop(storage);
    std::fs::write(
        paths.root().join("config.yml"),
        format!("peer:\n  listen: '{DECOY_LISTEN}'\n"),
    )
    .expect("write the 1.0 config");
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths.clone());
    let other_files = FileRemoteStore::new(Paths::new(second.path()));
    let remote = |alias: &str, addr: &str| RemoteConfig {
        alias: alias.into(),
        addr: addr.into(),
        added_at: iso_from_epoch_ms(NOW),
    };
    let first = remote("z-first", "node:7690");
    let second = remote("a-second", "second:7690");
    files
        .add(first.clone())
        .await
        .expect("register the first peer");
    files
        .add(second.clone())
        .await
        .expect("register the second peer");
    other_files
        .add(remote("z-first", "other:7690"))
        .await
        .expect("register the same alias elsewhere");

    let mut one = orch_core::test_support::make_agent();
    one.id = "agt_z".into();
    let mut two = one.clone();
    two.id = "agt_a".into();
    let mut snapshot = offline(first.clone());
    snapshot.online = true;
    snapshot.link_state = LinkState::Online;
    snapshot.next_retry_at = Some(iso_from_epoch_ms(NOW + 100));
    snapshot.attempts = 4;
    snapshot.last_seen = Some(iso_from_epoch_ms(NOW));
    snapshot.last_error = Some("a retained diagnostic".into());
    snapshot.agents = vec![one.clone(), two.clone()];
    files
        .write_status(&snapshot)
        .await
        .expect("seed the cached snapshot and its 1.0 health lock");
    files
        .write_inbound(&InboundStatus {
            controller_name: "synthetic-inbound".into(),
            instance_id: "synthetic-instance".into(),
            connected_since: iso_from_epoch_ms(NOW),
            agents: vec![two, one],
            controller_version: None,
        })
        .await
        .expect("seed inbound rows in their own order");
    assert!(
        acquire_lock(&paths.lock_path())
            .await
            .expect("hold the 1.0 owner lock")
            .acquired
    );
    std::fs::write(
        paths.remotes_dir().join("_listener.json"),
        json!({"listen_addr":DECOY_LISTEN,"controller_name":"legacy-decoy","pid":std::process::id()}).to_string(),
    ).expect("write a legacy listener decoy without binding any port");

    let connection = cli();
    let authenticated = record(&connection, owner(&served.key), None);
    let facts = served_facts(&served.key, None, NOW);
    let legacy = legacy_handler(root.path()).await;
    let old = legacy
        .remote_status(&connection, RemoteStatusArgs {})
        .await
        .expect("run the 1.0 status handler on the same files");
    assert!(old.remotes[0].online);
    assert_eq!(old.remotes[0].link_state, LinkState::Online);
    assert_eq!(old.listen.as_deref(), Some(DECOY_LISTEN));
    assert_eq!(old.listen_configured.as_deref(), Some(DECOY_LISTEN));

    let list = registry_frame("remote.list", json!({}), false);
    let status_frame = registry_frame("remote.status", json!({}), false);
    let list_reply = AdmittedRead::admit(&facts, &connection, Some(&authenticated), &list, COMMIT)
        .expect("admit the owner list")
        .run_remote_list(|| files.clone())
        .await;
    assert_eq!(result(list_reply), json!([first, second]));
    let reply = AdmittedRead::admit(
        &facts,
        &connection,
        Some(&authenticated),
        &status_frame,
        COMMIT,
    )
    .expect("admit the owner status");
    let joined: RemoteStatusReport =
        serde_json::from_value(result(status(&runtime, reply, &files).await))
            .expect("retain the 1.0 report shape");
    assert_eq!(joined.listen, None);
    assert_eq!(joined.controller, None);
    assert_eq!(joined.last_session_error, None);
    assert_eq!(joined.listen_configured.as_deref(), Some(STORED_LISTEN));
    assert_eq!(joined.inbound, old.inbound);
    let inbound = joined.inbound.expect("retain the inbound snapshot");
    assert_eq!(
        inbound
            .agents
            .iter()
            .map(|agent| agent.id.as_str())
            .collect::<Vec<_>>(),
        ["agt_a", "agt_z"]
    );
    let joined_first = &joined.remotes[0];
    assert!(!joined_first.online);
    assert_eq!(joined_first.link_state, LinkState::Connecting);
    assert_eq!(joined_first.next_retry_at, None);
    assert_eq!(joined_first.attempts, 0);
    assert_eq!(joined_first.last_seen, old.remotes[0].last_seen);
    assert_eq!(joined_first.last_error, old.remotes[0].last_error);
    assert_eq!(joined_first.agents, old.remotes[0].agents);
    assert_eq!(joined.remotes[1], old.remotes[1]);
    assert_eq!(
        joined
            .remotes
            .iter()
            .map(|remote| remote.alias.as_str())
            .collect::<Vec<_>>(),
        ["z-first", "a-second"]
    );

    // Live task and MCP connections reach the same read path. A wrong route
    // cannot use the file-based admissions to borrow a generic snapshot.
    let mut task = task();
    task.project = served.key.clone();
    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW,
    };
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let mcp_record = record(&mcp, owner(&served.key), None);
    let task_record = record(&connection, task, Some(lease.clone()));
    for (facts, connection, who) in [
        (
            served_facts(&served.key, Some(&lease), NOW),
            &connection,
            &task_record,
        ),
        (served_facts(&served.key, None, NOW), &mcp, &mcp_record),
    ] {
        let admitted = AdmittedRead::admit(&facts, connection, Some(who), &status_frame, COMMIT)
            .expect("admit the authorized session's status");
        assert_eq!(
            result(status(&runtime, admitted, &files).await)["listen_configured"],
            STORED_LISTEN
        );
    }
    let admitted = AdmittedRead::admit(&facts, &connection, Some(&authenticated), &list, COMMIT)
        .expect("admit the registry list");
    let wrong_seam = admitted
        .run(
            |_, _| -> std::future::Ready<Result<Result<ReadReply, ErrorBody>, NativeReadError>> {
                panic!("a registry listing cannot lend a generic snapshot");
            },
        )
        .await;
    assert_refused(wrong_seam, ErrorCode::InvalidArguments, "wrong read seam");

    stop_and_reopen(runtime, &data).await;
    assert_registry_history(&data, [(&served.key, 0), (OTHER_PROJECT, 0)]);
}

#[test]
fn joined_registry_status_pairs_legacy_rows_with_stored_settings_and_offline_liveness() {
    within(paired_reads);
}

async fn refused_reads() {
    let root = tempfile::tempdir().expect("a fresh invented project");
    let paths = Paths::new(root.path());
    let con = cli();
    let retired = cli();
    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW,
    };
    let expired = Lease {
        expires_at: NOW - 1,
        ..held.clone()
    };
    let newer = Lease {
        epoch: 2,
        ..held.clone()
    };
    let mut worker = worker();
    worker.project = "registry".into();
    let mut task = task();
    task.project = "registry".into();
    let worker = record(&con, worker, None);
    let foreign = record(&con, owner(OTHER_PROJECT), None);
    let bound = record(&con, task, Some(held));
    let retired = record(&retired, owner("registry"), None);

    let calls = Cell::new(0);
    for (record, current) in [
        (&worker, None),
        (&foreign, None),
        (&bound, Some(&expired)),
        (&bound, Some(&newer)),
        (&retired, None),
    ] {
        let facts = served_facts("registry", current, NOW);
        let files = || {
            calls.set(calls.get() + 1);
            FileRemoteStore::new(paths.clone())
        };
        let list = registry_frame("remote.list", json!({}), false);
        let reply = async {
            AdmittedRead::admit(&facts, &con, Some(record), &list, COMMIT)?
                .run_remote_list(files)
                .await
        }
        .await;
        assert_refused(reply, ErrorCode::NotPermitted, "refused list");
        let status = registry_frame("remote.status", json!({}), false);
        let reply = async {
            AdmittedRead::admit(&facts, &con, Some(record), &status, COMMIT)?
                .run_remote_status(
                    |_, _| {
                        calls.set(calls.get() + 1);
                        std::future::ready(Err(NativeReadError::Stopping))
                    },
                    files,
                    |_| {
                        calls.set(calls.get() + 1);
                        false
                    },
                )
                .await
        }
        .await;
        assert_refused(reply, ErrorCode::NotPermitted, "refused status");
    }
    assert_eq!(calls.get(), 0);
    assert!(!paths.remotes_path().exists());
    assert!(!paths.remotes_path().with_extension("lock").exists());

    let owner = record(&con, owner("registry"), None);
    let facts = served_facts("registry", None, NOW);
    let frame = registry_frame("remote.status", json!({}), false);
    let admitted = AdmittedRead::admit(&facts, &con, Some(&owner), &frame, COMMIT)
        .expect("admit the owner status");
    let reply = admitted
        .run_remote_status(
            |_, _| std::future::ready(Err(NativeReadError::Stopping)),
            || panic!("a sealed runtime must refuse before touching files"),
            |_| panic!("a sealed runtime must refuse before asking about links"),
        )
        .await;
    assert_refused(reply, ErrorCode::ShuttingDown, "sealed setting read");
}

#[test]
fn joined_registry_read_refusals_call_no_suppliers() {
    within(refused_reads);
}

/// A registry read which fails answers as the standalone handler answers the
/// same failure: unknown, with the same code.
async fn failed_reads() {
    let root = tempfile::tempdir().expect("a fresh invented project");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the served project");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths.clone());
    let legacy = legacy_handler(root.path()).await;
    let connection = cli();
    let authenticated = record(&connection, owner(&served.key), None);
    let facts = served_facts(&served.key, None, NOW);
    let list = registry_frame("remote.list", json!({}), false);
    let status_frame = registry_frame("remote.status", json!({}), false);
    let admit = |frame: &RequestFrame3| {
        AdmittedRead::admit(&facts, &connection, Some(&authenticated), frame, COMMIT)
            .expect("admit the owner read")
    };

    // One registry file and one failure, so the whole answer is the same.
    std::fs::write(paths.remotes_path(), "peers: [").expect("write a malformed registry");
    let expected = standalone_failure(&legacy, &list).await;
    assert_eq!(expected.execution, Execution::Unknown);
    let reply = admit(&list).run_remote_list(|| files.clone()).await;
    assert_eq!(
        reply.expect_err("a malformed registry gives no list"),
        expected
    );
    let expected = standalone_failure(&legacy, &status_frame).await;
    assert_eq!(expected.execution, Execution::Unknown);
    let reply = status(&runtime, admit(&status_frame), &files).await;
    assert_eq!(
        reply.expect_err("a malformed registry gives no status"),
        expected
    );

    // The listen preference cannot be read: by 1.0 from its config file, here
    // from storage, whose text stays sanitized.
    std::fs::remove_file(paths.remotes_path()).expect("remove the malformed registry");
    std::fs::write(paths.config_path(), "peer: [").expect("write a malformed 1.0 config");
    let expected = standalone_failure(&legacy, &status_frame).await;
    assert_eq!(
        (expected.code, expected.execution),
        (ErrorCode::General, Execution::Unknown)
    );
    let reply = admit(&status_frame)
        .run_remote_status(
            |_, _| {
                std::future::ready(Err(NativeReadError::Store(StoreError::Backend(
                    orch_core::Error::other("invented storage failure"),
                ))))
            },
            || panic!("a failed setting read must not reach the files"),
            |_| false,
        )
        .await;
    assert_eq!(
        reply.expect_err("a failed setting read"),
        ErrorBody::new(
            expected.code,
            "storage operation failed",
            expected.execution,
        )
    );
    // A categorised storage failure has no 1.0 counterpart.
    let unavailable = StoreError::Backend(orch_core::Error::other("storage_unavailable: invented"));
    let typed = read_error(&unavailable);
    assert_eq!(
        (typed.code, typed.execution),
        (ErrorCode::StorageUnavailable, Execution::NotExecuted)
    );
    let reply = admit(&status_frame)
        .run_remote_status(
            |_, _| std::future::ready(Err(NativeReadError::Store(unavailable))),
            || panic!("a failed setting read must not reach the files"),
            |_| false,
        )
        .await;
    assert_eq!(reply.expect_err("unavailable storage"), typed);
    stop_and_reopen(runtime, &data).await;

    // The same for a stored preference which is not valid.
    let storage = open_storage(&data);
    storage
        .transaction(owner(&served.key), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "peer.listen".into(),
                value: "42".into(),
            }))
        })
        .await
        .expect("seed a damaged listen preference");
    let reply = admit(&status_frame)
        .run_remote_status(
            |caller, work| {
                let storage = &storage;
                async move {
                    let snapshot = storage.read(caller).await.map_err(NativeReadError::Store)?;
                    Ok::<_, NativeReadError>(work(snapshot.as_ref()).await)
                }
            },
            || panic!("a damaged preference must not reach the files"),
            |_| false,
        )
        .await;
    assert_eq!(
        reply.expect_err("a damaged stored preference"),
        ErrorBody::new(
            expected.code,
            "the stored setting peer.listen is not valid",
            expected.execution,
        )
    );
    storage.close().await.expect("the storage closes");
}

#[test]
fn joined_registry_read_failures_match_the_standalone_handlers() {
    within(failed_reads);
}
