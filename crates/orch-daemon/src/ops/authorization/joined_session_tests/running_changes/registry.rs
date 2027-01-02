//! Registry changes over invented file and storage roots, with no work given out.

use std::sync::atomic::Ordering;

use super::*;
use crate::ops::ServiceHandler;
use crate::ops::authorization::joined_changes::controls::with_write_hints;
use crate::ops::authorization::joined_reads::AdmittedRead;
use crate::ops::authorization::tests::worker;
use crate::ops::get_reply::config;
use orch_core::store::ConfigEntry;
use orch_engine::container::OperationBoundary;
use orch_engine::peer_facade::{EditError, RemoveAnswer};
use orch_infra::storage::remote::FileRemoteStore;
use orch_proto::ops::{Request, results::RemoteStatusReport};

pub(in crate::ops::authorization::joined_session_tests) async fn legacy_handler(
    root: &Path,
) -> ServiceHandler {
    let engine = Arc::new(
        orch_engine::build_full_with(
            root,
            orch_engine::EngineSeams {
                global_config_path: Some(root.join("global.yml")),
                claude_prompt_directory: Some(root.join("claude-prompts")),
                ..Default::default()
            },
        )
        .await
        .expect("build the file-backed handler for this fixture"),
    );
    let coordinator = Arc::new(crate::coordinator::ProjectCoordinator::new(
        engine.events.operation_boundary(),
    ));
    ServiceHandler::new(engine, coordinator)
}

pub(in crate::ops::authorization::joined_session_tests) fn registry_frame(
    op: &str,
    args: Value,
    keyed: bool,
) -> RequestFrame3 {
    let mut frame = json!({"id": 7, "req": {"op": op, "args": args}});
    if keyed {
        frame["key"] = json!("synthetic-registry-key");
    }
    let frame = RequestFrame3::parse(&frame.to_string()).expect("decode a fixture operation");
    if keyed {
        assert!(frame.key.is_some());
        assert!(frame.effective_key().is_none());
    }
    frame
}

/// The counts after reopen include every stored intent, even one marked done.
pub(in crate::ops::authorization::joined_session_tests) fn assert_registry_history(
    data: &Path,
    expected: [(&str, i64); 2],
) {
    let directory = DataDir::acquire(data, &holder()).expect("the stopped directory reopens");
    let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the invented database read-only");
    for (project, seeded_leases) in expected {
        let counts: (i64, i64, i64, i64) = db
            .query_row(
                "SELECT (SELECT count(*) FROM runs WHERE project_id = ?1),
                        (SELECT count(*) FROM leases WHERE project_id = ?1),
                        (SELECT count(*) FROM intents WHERE project_id = ?1),
                        (SELECT count(*) FROM request_keys WHERE project_id = ?1)",
                [project],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .expect("inspect the stored history of the invented project");
        assert_eq!(counts, (0, seeded_leases, 0, 0), "{project}");
    }
}

/// These small fixture values have one inline detail and no blob references.
pub(super) fn assert_config_detail(data: &Path, project: &str, key: &str, present: bool) {
    let directory = DataDir::acquire(data, &holder()).expect("reopen the stopped fixture");
    let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("inspect the fixture details read-only");
    let counts: (i64, i64, i64) = db
        .query_row(
            "SELECT
                (SELECT count(*) FROM entity_details
                 WHERE project_id=?1 AND family='config' AND key_form=0 AND entity_key=?2),
                (SELECT count(*) FROM entity_details
                 WHERE project_id=?1 AND family='config' AND key_form=0 AND entity_key=?2
                   AND format=1 AND detail IS NOT NULL
                   AND length(CAST(detail AS BLOB))=detail_bytes),
                (SELECT count(*) FROM entity_blob_refs
                 WHERE project_id=?1 AND family='config' AND key_form=0 AND entity_key=?2)",
            [project, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("inspect the entity and detail identity");
    assert_eq!(counts, (i64::from(present), i64::from(present), 0), "{key}");
}

fn remove(alias: &str) -> RequestFrame3 {
    registry_frame("remote.remove", json!({"alias": alias}), true)
}

fn add(alias: &str, addr: &str) -> RequestFrame3 {
    registry_frame("remote.add", json!({"alias": alias, "addr": addr}), true)
}

struct RegistryCall<'a> {
    project: &'a str,
    connection: OpContext,
    record: Authenticated,
    runtime: &'a NativeRuntime,
    files: &'a FileRemoteStore,
}

impl<'a> RegistryCall<'a> {
    fn new(project: &'a str, runtime: &'a NativeRuntime, files: &'a FileRemoteStore) -> Self {
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let record = Authenticated {
            session_id: connection.session_id,
            caller: owner(project),
            lease: None,
        };
        Self {
            project,
            connection,
            record,
            runtime,
            files,
        }
    }

    fn admit(&self, frame: &RequestFrame3) -> Result<AdmittedChange, ErrorBody> {
        let served = Served {
            project: self.project,
            lease: None,
            now_ms: NOW,
        };
        AdmittedChange::admit(&served, &self.connection, Some(&self.record), frame)
    }

    async fn remove(&self, frame: &RequestFrame3) -> Result<Executed, ErrorBody> {
        self.admit(frame)?
            .run_remote_remove(
                |caller, alias, assume_stopped, edit| {
                    self.runtime
                        .remove_remote(caller, alias, assume_stopped, edit)
                },
                {
                    let files = self.files.clone();
                    move || files
                },
            )
            .await
    }

    async fn add(&self, frame: &RequestFrame3) -> Result<Executed, ErrorBody> {
        self.admit(frame)?
            .run_remote_add(
                || self.files.clone(),
                self.runtime.joined_peer_registration()(),
            )
            .await
    }

    async fn listen(&self, frame: &RequestFrame3) -> Result<Executed, ErrorBody> {
        self.admit(frame)?
            .run_remote_listen(|caller, work| self.runtime.write(caller, work))
            .await
    }

    async fn listen_status(&self, configured: Option<&str>) {
        let served = Served {
            project: self.project,
            lease: None,
            now_ms: NOW,
        };
        let frame = registry_frame("remote.status", json!({}), false);
        let result = AdmittedRead::admit(&served, &self.connection, Some(&self.record), &frame, 0)
            .expect("the owner may read remote.status")
            .run_remote_status(
                |caller, work| self.runtime.read(caller, work),
                || self.files.clone(),
                |_| false,
            )
            .await
            .expect("read remote.status");
        let mut lines = result.lines();
        let terminal: orch_proto::v3::response::OkFrame3 =
            serde_json::from_slice(&lines.next().expect("remote.status terminal frame"))
                .expect("decode the remote.status frame");
        assert!(lines.next().is_none(), "the fixture fits in one frame");
        let status: RemoteStatusReport =
            serde_json::from_str(terminal.ok.get()).expect("decode remote.status");
        assert_eq!(status.listen_configured.as_deref(), configured);
        assert!(
            status.listen.is_none(),
            "the preference has no live listener"
        );
    }
}

fn listen(args: Value) -> RequestFrame3 {
    registry_frame("remote.listen", args, false)
}

async fn assert_listen_row(view: &dyn ReadSnapshot, value: Option<&str>, revision: u64) {
    let stored = view
        .get(EntityKind::Config, "peer.listen")
        .await
        .expect("hydrate peer.listen and its detail");
    let row = stored.expect("peer.listen is stored");
    let Entity::Config(entry) = row.entity else {
        panic!("expected a configuration row");
    };
    assert_eq!(
        entry.value,
        value.map_or(Value::Null, |addr| json!(addr)).to_string()
    );
    assert_eq!(row.revision.get(), revision);
    let reply = config::value(view, "peer.listen")
        .await
        .expect("config.get peer.listen");
    assert_eq!(reply.value, value.map(|addr| json!(addr)));
    assert_eq!(
        reply.revision.map(|revision| revision.get()),
        Some(revision)
    );
}

async fn listen_round_trip() {
    let root = tempfile::tempdir().expect("a fresh project for remote.listen");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the invented project");
    let decoy = b"peer:\n  listen: '127.0.0.1:27690'\n";
    std::fs::write(paths.config_path(), decoy).expect("save the 1.0 config decoy");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let storage = open_storage(&data);
    for (project, key, value) in [
        (OTHER, "peer.listen", r#""[::1]:27690""#),
        (served.key.as_str(), "legacy.config", r#"{"sentinel":1}"#),
    ] {
        storage
            .transaction(owner(project), Lane::Entities, move |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: key.into(),
                    value: value.into(),
                }))
            })
            .await
            .expect("commit an invented config row");
    }
    storage.close().await.expect("the seeding writer closes");
    drop(storage);
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths.clone());
    let call = RegistryCall::new(&served.key, &runtime, &files);
    let row = |value: Option<&'static str>, revision| {
        runtime.read(owner(&served.key), move |view| {
            Box::pin(assert_listen_row(view, value, revision))
        })
    };
    let off = listen(json!({"enabled":false, "addr":null}));
    let rollback = call
        .admit(&off)
        .expect("admit the preference edit")
        .run_remote_listen(|caller, work| {
            runtime.write(
                caller,
                Box::new(|unit| {
                    work(unit)?;
                    assert!(unit.get(EntityKind::Config, "peer.listen")?.is_some());
                    Err(store::StoreError::Unrepresentable)
                }),
            )
        })
        .await;
    assert_error(rollback, ErrorCode::InvalidArguments);
    runtime
        .read(owner(&served.key), |view| {
            Box::pin(async move {
                assert!(
                    view.get(EntityKind::Config, "peer.listen")
                        .await
                        .expect("read after rollback")
                        .is_none()
                );
            })
        })
        .await
        .expect("inspect after rollback");

    assert_eq!(
        call.listen(&off).await.expect("off from absence"),
        Executed::Applied("null".into())
    );
    row(None, 1).await.expect("read off from absence");
    let on = listen(json!({"enabled":true}));
    assert_eq!(
        call.listen(&on).await.expect("enable the default"),
        Executed::Applied("null".into())
    );
    row(Some("127.0.0.1:7690"), 2).await.expect("read default");
    let ipv6 = listen(json!({"enabled":true, "addr":"[0:0:0:0:0:0:0:1]:7691"}));
    assert_eq!(
        call.listen(&ipv6).await.expect("enable IPv6"),
        Executed::Applied("null".into())
    );
    row(Some("[::1]:7691"), 3)
        .await
        .expect("read canonical IPv6");

    {
        // Keep the port reserved through the write and status read so parallel
        // tests cannot claim it between selecting the address and checking it.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a fixture port");
        let address = listener.local_addr().expect("read the fixture address");
        let configured = address.to_string();
        let request = listen(json!({"enabled":true, "addr":configured}));
        assert_eq!(
            call.listen(&request)
                .await
                .expect("configure the address held by the fixture"),
            Executed::Applied("null".into())
        );
        call.listen_status(Some(&configured)).await;
        assert_eq!(
            listener
                .local_addr()
                .expect("the fixture still owns the port"),
            address
        );
    }
    for _ in 0..2 {
        assert_eq!(
            call.listen(&off).await.expect("disable the preference"),
            Executed::Applied("null".into())
        );
        row(None, 5)
            .await
            .expect("read off without a revision bump on the second edit");
    }
    call.listen_status(None).await;

    stop_and_reopen(runtime, &data).await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&served.key))
        .await
        .expect("reopen served config.get");
    assert_listen_row(view.as_ref(), None, 5).await;
    let legacy = view
        .get(EntityKind::Config, "legacy.config")
        .await
        .expect("read the legacy row")
        .expect("stored legacy row");
    assert_eq!(legacy.revision.get(), 1);
    assert_eq!(
        legacy.entity,
        Entity::Config(ConfigEntry {
            key: "legacy.config".into(),
            value: r#"{"sentinel":1}"#.into()
        })
    );
    drop(view);
    let other = storage
        .read(owner(OTHER))
        .await
        .expect("reopen foreign config.get");
    assert_listen_row(other.as_ref(), Some("[::1]:27690"), 1).await;
    drop(other);
    storage.close().await.expect("close the reopened storage");
    assert_eq!(
        std::fs::read(paths.config_path()).expect("read the 1.0 config"),
        decoy
    );
    assert!(!paths.remotes_path().exists());
    assert!(!paths.remotes_path().with_extension("lock").exists());
    assert!(!paths.remotes_dir().exists());
    assert_registry_history(&data, [(&served.key, 0), (OTHER, 0)]);
    assert_config_detail(&data, &served.key, "peer.listen", true);
    assert_config_detail(&data, OTHER, "peer.listen", true);
}

#[test]
fn joined_remote_listen_only_changes_the_preference() {
    within(|| Box::pin(listen_round_trip()));
}

async fn invalid_listen() {
    let root = tempfile::tempdir().expect("a new project for invalid listen requests");
    let standalone_root = tempfile::tempdir().expect("an equivalent invented standalone project");
    let paths = Paths::new(root.path());
    let standalone_paths = Paths::new(standalone_root.path());
    std::fs::create_dir(paths.root()).expect("initialize the invented joined project");
    std::fs::create_dir(standalone_paths.root())
        .expect("initialize the invented standalone project");
    std::fs::write(
        standalone_paths.config_path(),
        b"peer:\n  name: invented-standalone\n",
    )
    .expect("write the standalone peer name without invoking hostname detection");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let legacy = legacy_handler(standalone_root.path()).await;
    let storage = open_storage(&data);
    storage
        .transaction(owner(&served.key), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "defaults.task.priority".into(),
                value: r#""damaged""#.into(),
            }))
        })
        .await
        .expect("store a decodable row with a damaged value");
    storage.close().await.expect("settle the seeding writes");
    drop(storage);
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths);
    let call = RegistryCall::new(&served.key, &runtime, &files);
    for request in [
        listen(json!({"enabled":false, "addr":"127.0.0.1:7690"})),
        listen(json!({"enabled":true, "addr":"example.invalid:7690"})),
        listen(json!({"enabled":true, "addr":"127.0.0.1"})),
        listen(json!({"enabled":true, "addr":""})),
    ] {
        let Request::RemoteListen(args) = request.req.clone() else {
            panic!("expected the standalone listen request");
        };
        let expected = legacy
            .remote_listen(&call.connection, args)
            .await
            .expect_err("the standalone operation also refuses these arguments");
        let actual = call
            .listen(&request)
            .await
            .expect_err("invalid listen does not commit");
        assert_eq!(actual.code, expected.code);
        assert_eq!(actual.message, expected.message);
        assert_eq!(actual.execution, Execution::NotExecuted);
    }
    let damaged = runtime
        .read(owner(&served.key), |view| {
            Box::pin(config::value(view, "defaults.task.priority"))
        })
        .await
        .expect("read standalone config.get")
        .expect_err("the unrelated setting has invalid stored JSON type");
    assert_eq!(
        call.listen(&listen(json!({"enabled": true})))
            .await
            .expect_err("the candidate cannot keep a damaged setting"),
        damaged
    );
    assert!(matches!(
        RequestFrame3::parse(&json!({
            "id": 8, "req": {"op":"remote.listen", "args":{"enabled":true, "expected_revision":1}}
        }).to_string()),
        Err(RequestError::ExpectedRevisionNotAccepted)
    ));
    stop_and_reopen(runtime, &data).await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&served.key))
        .await
        .expect("read reopened preferences");
    assert!(
        view.get(EntityKind::Config, "peer.listen")
            .await
            .expect("inspect peer.listen")
            .is_none()
    );
    drop(view);
    storage.close().await.expect("close the reopened storage");
    assert_registry_history(&data, [(&served.key, 0), (OTHER, 0)]);
    assert_config_detail(&data, &served.key, "peer.listen", false);
}

#[test]
fn joined_remote_listen_matches_standalone_validation() {
    within(|| Box::pin(invalid_listen()));
}

async fn round_trip() {
    let root = tempfile::tempdir().expect("new served project");
    let second = tempfile::tempdir().expect("new unrelated project");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the served project");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths.clone());
    let other_files = FileRemoteStore::new(Paths::new(second.path()));
    let call = RegistryCall::new(&served.key, &runtime, &files);

    assert_error(
        call.add(&add("UPPER", "node")).await,
        ErrorCode::InvalidArguments,
    );
    assert_error(
        call.add(&add("peer", "bad/address")).await,
        ErrorCode::InvalidArguments,
    );
    assert!(!paths.remotes_path().with_extension("lock").exists());
    let first = add("peer", "node");
    let reply = call
        .add(&first)
        .await
        .expect("the registry accepts a new alias")
        .into_ok(&first, 0)
        .expect("the add reply encodes");
    assert!(!reply.replayed);
    assert_eq!(
        serde_json::from_str::<Value>(reply.ok.get()).expect("parse the created entry"),
        json!({"alias":"peer","addr":"node:7690","added_at":orch_core::clock::iso_from_epoch_ms(NOW)})
    );
    let duplicate = call
        .add(&first)
        .await
        .expect_err("an unkeyed retry sees the duplicate");
    assert_eq!(duplicate.message.as_str(), "Remote peer already exists");
    assert_eq!(duplicate.execution, Execution::NotExecuted);

    other_files
        .add_bounded(
            orch_domain::RemoteConfig {
                alias: "peer".into(),
                addr: "other-node:7690".into(),
                added_at: "synthetic".into(),
            },
            |_| {},
        )
        .await
        .expect("same alias in an unrelated project");
    let removed = remove("peer");
    assert_eq!(
        call.remove(&removed).await.expect("remove the alias"),
        Executed::Applied("null".into())
    );
    let again = call
        .remove(&removed)
        .await
        .expect_err("an unkeyed retry sees absence");
    assert_eq!(again.message.as_str(), "Remote peer not found");
    assert_eq!(again.execution, Execution::NotExecuted);
    assert!(
        files
            .list_bounded()
            .await
            .expect("the served registry remains readable")
            .is_empty()
    );
    assert_eq!(
        other_files
            .list_bounded()
            .await
            .expect("other registry is independent")[0]
            .addr,
        "other-node:7690"
    );
    call.add(&add("partial", "node"))
        .await
        .expect("seed a partial removal");
    std::fs::create_dir_all(paths.remotes_dir().join("partial.json"))
        .expect("status cleanup will find a directory");
    call.remove(&remove("partial"))
        .await
        .expect("a leftover status file does not change the answer");
    let absent = call
        .remove(&remove("partial"))
        .await
        .expect_err("the registry edit landed");
    assert_eq!(absent.message.as_str(), "Remote partial not found");
    assert_eq!(absent.execution, Execution::NotExecuted);

    let refused = call
        .admit(&remove("sealed"))
        .expect("admit before asking the owner")
        .run_remote_remove(
            |_, _, _, _| std::future::ready(Err(NativeReadError::Stopping)),
            || panic!("seal must refuse before a file operation"),
        )
        .await;
    assert_error(refused, ErrorCode::ShuttingDown);

    stop_and_reopen(runtime, &data).await;
    assert_registry_history(&data, [(&served.key, 0), (OTHER, 0)]);
}

#[test]
fn joined_registry_changes_round_trip_with_ignored_keys_and_admission_time() {
    within(round_trip);
}

async fn hinted_changes() {
    let root = tempfile::tempdir().expect("a fresh project");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the project");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths.clone());
    let call = RegistryCall::new(&served.key, &runtime, &files);
    let boundary = Arc::new(OperationBoundary::new());

    let added = with_write_hints(&boundary, call.add(&add("peer", "node"))).await;
    added.value.expect("the add applies");
    assert_eq!(added.commit_seq, 1, "an applied add publishes one hint");
    let duplicate = with_write_hints(&boundary, call.add(&add("peer", "node"))).await;
    duplicate.value.expect_err("the alias is taken");
    assert_eq!(duplicate.commit_seq, 1, "a refused edit publishes none");
    let removed = with_write_hints(&boundary, call.remove(&remove("peer"))).await;
    removed.value.expect("the removal applies");
    assert_eq!(removed.commit_seq, 2);

    call.add(&add("partial", "node"))
        .await
        .expect("seed a partial removal");
    std::fs::create_dir_all(paths.remotes_dir().join("partial.json"))
        .expect("status cleanup will find a directory");
    let partial = with_write_hints(&boundary, call.remove(&remove("partial"))).await;
    partial
        .value
        .expect("a leftover status file does not change the answer");
    assert_eq!(partial.commit_seq, 3);
    let uncertain = with_write_hints(
        &boundary,
        call.admit(&remove("peer"))
            .expect("admit before asking the owner")
            .run_remote_remove(
                |_, _, _, _| {
                    std::future::ready(Ok(RemoveAnswer::Edit(EditError::Unknown(
                        orch_core::Error::other("torn"),
                    ))))
                },
                || panic!("the owner runs no edit here"),
            ),
    )
    .await;
    assert_eq!(
        uncertain.value.expect_err("an unknown edit").execution,
        Execution::Unknown
    );
    assert_eq!(uncertain.commit_seq, 4, "an uncertain edit is reread");

    let before = std::fs::read(paths.remotes_path()).expect("the registry before a cancel");
    call.connection.cancelled.store(true, Ordering::SeqCst);
    let cancelled = with_write_hints(&boundary, call.add(&add("late", "node"))).await;
    let error = cancelled.value.expect_err("a cancelled edit never starts");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(cancelled.commit_seq, 4);
    assert_eq!(
        std::fs::read(paths.remotes_path()).expect("the registry after a cancel"),
        before
    );

    stop_and_reopen(runtime, &data).await;
    assert_registry_history(&data, [(&served.key, 0), (OTHER, 0)]);
}

#[test]
fn joined_registry_changes_hint_once_they_may_have_written() {
    within(hinted_changes);
}

async fn refused_writes() {
    use std::cell::Cell;

    let root = tempfile::tempdir().expect("a fresh project");
    let paths = Paths::new(root.path());
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let other_connection = session(CallerKind::Cli, SessionMode::Normal);
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let readonly = session(CallerKind::Cli, SessionMode::ReadOnly);
    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let expired = Lease {
        expires_at: NOW - 1,
        ..lease.clone()
    };
    let stale = Lease {
        epoch: 2,
        ..lease.clone()
    };
    let mut task = task();
    task.project = "registry".into();
    let mut worker = worker();
    worker.project = "registry".into();
    let cases = [
        (&connection, connection.session_id, worker, None, None),
        (
            &connection,
            connection.session_id,
            task.clone(),
            Some(lease.clone()),
            Some(&lease),
        ),
        (
            &connection,
            connection.session_id,
            task.clone(),
            Some(lease.clone()),
            Some(&expired),
        ),
        (
            &connection,
            connection.session_id,
            task,
            Some(lease.clone()),
            Some(&stale),
        ),
        (&connection, connection.session_id, owner(OTHER), None, None),
        (
            &connection,
            other_connection.session_id,
            owner("registry"),
            None,
            None,
        ),
        (&mcp, mcp.session_id, owner("registry"), None, None),
        (
            &readonly,
            readonly.session_id,
            owner("registry"),
            None,
            None,
        ),
    ];
    let asked = Cell::new(0);
    let listen = registry_frame("remote.listen", json!({"enabled":true}), true);
    let onboarding = registry_frame("state.complete_onboarding", json!({}), true);
    for (ctx, session_id, caller, bound, current) in cases {
        let record = Authenticated {
            session_id,
            caller,
            lease: bound,
        };
        let served = Served {
            project: "registry",
            lease: current,
            now_ms: NOW,
        };
        let files = || {
            asked.set(asked.get() + 1);
            FileRemoteStore::new(paths.clone())
        };
        let reply = async {
            AdmittedChange::admit(&served, ctx, Some(&record), &add("peer", "node"))?
                .run_remote_add(files, Box::new(|_| {}))
                .await
        }
        .await;
        assert_error(reply, ErrorCode::NotPermitted);
        let reply = async {
            AdmittedChange::admit(&served, ctx, Some(&record), &remove("peer"))?
                .run_remote_remove(
                    |_, _, _, _| {
                        asked.set(asked.get() + 1);
                        std::future::ready(Ok(RemoveAnswer::Removed))
                    },
                    || panic!("refused authority must not open the registry"),
                )
                .await
        }
        .await;
        assert_error(reply, ErrorCode::NotPermitted);
        for (frame, authenticated) in [
            (&listen, Some(&record)),
            (&onboarding, Some(&record)),
            (&listen, None),
            (&onboarding, None),
        ] {
            let reply = async {
                let admitted = AdmittedChange::admit(&served, ctx, authenticated, frame)?;
                let write = |_, _| async { panic!("refused authority must not reach the writer") };
                match frame.req {
                    Request::RemoteListen(_) => admitted.run_remote_listen(write).await,
                    Request::StateCompleteOnboarding(_) => {
                        admitted.run_complete_onboarding(write).await
                    }
                    _ => panic!("expected an onboarding or listen request"),
                }
            }
            .await;
            assert_error(reply, ErrorCode::NotPermitted);
        }
    }
    assert_eq!(asked.get(), 0);
    assert!(!paths.remotes_path().exists());
    assert!(!paths.remotes_path().with_extension("lock").exists());
}

#[test]
fn joined_registry_change_refusals_call_no_suppliers() {
    within(refused_writes);
}

fn seed_associations(data: &Path, project: &str) {
    let directory = DataDir::acquire(data, &holder()).expect("open an invented database");
    let db = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the fixture for seeding");
    db.execute(
        "INSERT INTO restart_sessions(sequence,identity,lineage)
         VALUES(1,'0123456789abcdef0123456789abcdef','lineage')",
        [],
    )
    .expect("seed the fixture restart record");
    // The product writes the record and the head together, and a start refuses
    // history without one.
    db.execute(
        "INSERT INTO restart_head(singleton,session) VALUES(1,1)",
        [],
    )
    .expect("seed the restart head");
    for (scope, alias, state) in [
        (project, "uncertain", "uncertain"),
        (project, "bound", "bound"),
        (project, "closed", "closed"),
        (OTHER, "outside", "uncertain"),
    ] {
        db.execute(
            "INSERT INTO peer_reservations
                 (project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,session,controller_id,alias,execution_key,state)
             VALUES(?1,?2,'agent',?2,'lineage',1,100,1,'synthetic-controller',?2,'synthetic-key',?3)",
            [scope, alias, state],
        ).expect("seed the reservation, with no claim");
    }
    db.execute(
        "INSERT INTO restart_bindings
             (project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,session,evidence)
         VALUES(?1,'legacy','agent','legacy','lineage',1,100,1,?2)",
        [project, r#"{"kind":"peer","alias":"legacy","execution_key":"synthetic-key","session":"synthetic-session"}"#],
    ).expect("seed a pre-009 peer binding");
    db.execute(
        "INSERT INTO leases
             (project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at)
         VALUES(?1,'legacy','legacy','agent','synthetic-worker',1,'lineage','active',1,1,?2)",
        (project, i64::MAX - 1),
    ).expect("seed the binding's lease, with no claim");
}

async fn associated_removal() {
    let root = tempfile::tempdir().expect("a fresh project");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the project");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let storage = open_storage(&data);
    storage.close().await.expect("settle schema initialization");
    drop(storage);
    seed_associations(&data, &served.key);
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths.clone());
    let call = RegistryCall::new(&served.key, &runtime, &files);
    for alias in ["uncertain", "bound", "closed", "legacy", "outside"] {
        call.add(&add(alias, "node"))
            .await
            .expect("register the invented peer");
    }
    let before = std::fs::read(paths.remotes_path()).expect("the registry before conflicts");
    // E877: a closed association used to be harmless; nothing shows that the
    // other machine ended its run.
    for alias in ["uncertain", "bound", "legacy", "closed"] {
        assert_error(call.remove(&remove(alias)).await, ErrorCode::Conflict);
        assert_eq!(
            std::fs::read(paths.remotes_path()).expect("registry after refusal"),
            before
        );
    }
    assert_eq!(
        call.remove(&remove("outside"))
            .await
            .expect("another project's rows are harmless"),
        Executed::Applied("null".into())
    );
    // The 1.0 route sees exactly the same file and removes the association-blind alias.
    let legacy = legacy_handler(root.path()).await;
    let frame = remove("uncertain");
    let orch_proto::ops::Request::RemoteRemove(args) = frame.req else {
        panic!("the fixture is a remote removal");
    };
    legacy
        .remote_remove(&call.connection, args)
        .await
        .expect("1.0 removes the associated alias");
    assert!(
        files
            .list_bounded()
            .await
            .expect("reopen the registry")
            .iter()
            .all(|row| row.alias != "uncertain")
    );
    stop_and_reopen(runtime, &data).await;
    assert_registry_history(&data, [(&served.key, 1), (OTHER, 0)]);
}

#[test]
fn joined_registry_blocks_current_associations_where_legacy_remove_succeeds() {
    within(associated_removal);
}

async fn lock_wait_during_stop() {
    let root = tempfile::tempdir().expect("a fresh project");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the project");
    let served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let runtime = start(root.path(), &data, &served).await;
    let files = FileRemoteStore::new(paths.clone());
    let ctx = session(CallerKind::Cli, SessionMode::Normal);
    let facts = Served {
        project: &served.key,
        lease: None,
        now_ms: NOW,
    };
    let record = Authenticated {
        session_id: ctx.session_id,
        caller: owner(&served.key),
        lease: None,
    };
    let add = |frame: &RequestFrame3| {
        AdmittedChange::admit(&facts, &ctx, Some(&record), frame).expect("admit the owner change")
    };
    add(&registry_frame(
        "remote.add",
        json!({"alias":"peer","addr":"node"}),
        false,
    ))
    .run_remote_add(|| files.clone(), Box::new(|_| {}))
    .await
    .expect("seed the registry");
    let before = std::fs::read(paths.remotes_path()).expect("read seeded bytes");
    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .open(paths.remotes_path().with_extension("lock"))
        .expect("open the registry lock");
    lock.try_lock().expect("hold the registry lock");
    let admitted = add(&registry_frame(
        "remote.add",
        json!({"alias":"second","addr":"node"}),
        false,
    ));
    let (waiting, observed) = tokio::sync::oneshot::channel();
    let change = tokio::spawn(async move {
        admitted
            .run_remote_add(
                || {
                    waiting.send(()).expect("the stop test is still waiting");
                    files
                },
                Box::new(|_| {}),
            )
            .await
    });
    observed.await.expect("the edit has entered the file route");
    // Stop settles while the registry lock is still held.
    tokio::time::timeout(Duration::from_secs(4), stop_and_reopen(runtime, &data))
        .await
        .expect("Stop does not join the registry lock wait");
    assert!(!change.is_finished());
    let error = change
        .await
        .expect("the edit returned")
        .expect_err("the lock timed out");
    assert_eq!(error.execution, Execution::NotExecuted);
    assert!(error.message.contains("timed out after 5s"));
    assert_eq!(
        std::fs::read(paths.remotes_path()).expect("unchanged registry"),
        before
    );
    assert_registry_history(&data, [(&served.key, 0), (OTHER, 0)]);
}

#[test]
fn joined_registry_lock_wait_times_out_without_delaying_stop() {
    within(lock_wait_during_stop);
}

/// E877: the joined counterpart of 1.0's removal of a remote that has runs.
/// 1.0 removes it; here a stored run of that remote keeps it, also after a
/// restart, since nothing stored shows that the other machine ended it.
async fn a_remote_with_a_run() {
    let root = tempfile::tempdir().expect("a fresh project");
    let paths = Paths::new(root.path());
    std::fs::create_dir(paths.root()).expect("initialize the invented project");
    let mut served = ServedProject::from_root(root.path());
    let data = root.path().join("data");
    let storage = open_storage(&data);
    for (project, id, agent) in [
        (served.key.as_str(), "run_done", "w-agent@peer"),
        (OTHER, "run_elsewhere", "w-agent@spare"),
    ] {
        storage
            .transaction(owner(project), Lane::Entities, move |unit| {
                let mut run = orch_core::test_support::make_run();
                run.id = id.into();
                run.agent_id = agent.into();
                run.status = orch_domain::RunStatus::Succeeded;
                unit.create(Entity::Run(Box::new(run)))
            })
            .await
            .expect("commit an invented finished run");
    }
    storage.close().await.expect("the seeding writer closes");
    drop(storage);
    let files = FileRemoteStore::new(paths.clone());
    const REFUSAL: &str = "Remote peer cannot be removed. The end of these runs is not \
        confirmed: run_done. orch could not check whether they ended. Cancel any that are open. \
        If they have ended, repeat with --assume-stopped.";

    let mut runtime = start(root.path(), &data, &served).await;
    let call = RegistryCall::new(&served.key, &runtime, &files);
    for alias in ["peer", "spare"] {
        call.add(&add(alias, "node")).await.expect("add the remote");
    }
    let before = std::fs::read(paths.remotes_path()).expect("the registry");
    for restarted in [false, true] {
        if restarted {
            stop_and_reopen(runtime, &data).await;
            // The first start seeded the fixture project.
            served.reopen_as = Some(owner(&served.key));
            runtime = start(root.path(), &data, &served).await;
        }
        let error = RegistryCall::new(&served.key, &runtime, &files)
            .remove(&remove("peer"))
            .await
            .expect_err("the run keeps its remote");
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(error.message.as_str(), REFUSAL, "restarted: {restarted}");
        assert_eq!(
            std::fs::read(paths.remotes_path()).expect("the registry"),
            before
        );
    }
    assert_eq!(
        RegistryCall::new(&served.key, &runtime, &files)
            .remove(&remove("spare"))
            .await
            .expect("another project's run does not hold this alias"),
        Executed::Applied("null".into())
    );
    stop_and_reopen(runtime, &data).await;
}

#[test]
fn joined_remove_keeps_a_remote_while_a_run_is_unconfirmed() {
    within(|| Box::pin(a_remote_with_a_run()));
}

async fn backup_with_peer_history(root: &Path, data: &Path, caller: Caller) -> std::path::PathBuf {
    use orch_core::store::finish::{RunFinish, RunOutcome, RunResult, TaskFinish};
    use orch_core::store::leases::ClaimedRunOutcome;
    use orch_core::store::leases::restart::{
        PeerReservation, ReservationClose, ReservationOutcome,
    };
    use orch_domain::RunStatus;

    let directory = Arc::new(DataDir::acquire(data, &holder()).expect("the invented directory"));
    let storage = Arc::new(
        SqliteStorage::open(directory.clone(), StorageOptions::default())
            .expect("open the invented storage"),
    );
    {
        let db = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented database");
        db.execute(
            "INSERT INTO projects VALUES (?1,?1,'synthetic','active',0,1)",
            [&caller.project],
        )
        .expect("register the invented project");
        db.execute(
            "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)",
            [root.to_str().expect("a text project path")],
        )
        .expect("record the invented project directory");
    }
    storage
        .transaction(caller.clone(), Lane::Claims, |unit| {
            let session = unit.begin_restart_session()?;
            for (task_id, run_id, closed) in [
                ("tsk_done", "run_done", true),
                ("tsk_open", "run_open", false),
            ] {
                let mut task = orch_core::test_support::make_task();
                task.id = task_id.into();
                task.attempts = 1;
                task.status = TaskStatus::InProgress;
                let task_record = unit.create(Entity::Task(Box::new(task.clone())))?;
                let mut run = orch_core::test_support::make_run();
                run.id = run_id.into();
                run.task_id = task_id.into();
                run.agent_id = "w-agent@peer".into();
                let ClaimedRunOutcome::Granted { lease, .. } =
                    unit.allocate_claimed_run(run, NOW)?
                else {
                    panic!("the invented attempt has no competitor");
                };
                let reservation = PeerReservation {
                    lease: lease.clone(),
                    session: session.sequence,
                    controller_id: "fixture-controller".into(),
                    alias: "peer".into(),
                    execution_key: run_id.into(),
                };
                assert_eq!(
                    unit.reserve_peer(&session, &reservation)?,
                    ReservationOutcome::Created
                );
                if closed {
                    task.status = TaskStatus::Done;
                    let answer = unit.close_peer(
                        &session,
                        &reservation,
                        &RunFinish {
                            run: run_id.into(),
                            lineage: lease.lineage,
                            epoch: lease.epoch,
                            outcome: RunOutcome {
                                status: RunStatus::Succeeded,
                                finished_at: orch_core::clock::iso_from_epoch_ms(NOW),
                                error: None,
                                error_kind: None,
                                tokens: None,
                            },
                            usage: Default::default(),
                            result: Some(RunResult {
                                summary: "synthetic peer result".into(),
                            }),
                            task: Some(TaskFinish {
                                next: task,
                                expected: task_record.revision,
                            }),
                            agent: None,
                            retry: None,
                            totals: Default::default(),
                            remove_workspace: false,
                        },
                        NOW,
                    )?;
                    assert!(matches!(answer, ReservationClose::Settled(_)));
                }
            }
            Ok(())
        })
        .await
        .expect("seed the two peer histories without dispatch");
    let worker = storage.clone();
    let backup = tokio::task::spawn_blocking(move || {
        worker.backup(
            caller,
            &orch_infra::sqlite::DeletionExclusion::default(),
            "synthetic-generation1",
        )
    })
    .await
    .expect("the backup thread joins")
    .expect("make a full backup");
    storage.close().await.expect("stop the backup's writer");
    data.join("backups").join(backup)
}

async fn restored_peer_history_keeps_its_alias_until_the_owner_confirms() {
    use orch_core::store::leases::restart::PeerReservationState;
    use orch_domain::RunStatus;
    use orch_infra::sqlite::migrations::migrate;
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    let temp = tempfile::tempdir().expect("an invented project");
    let root = temp.path().canonicalize().expect("its canonical directory");
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
        .expect("make the project private");
    let paths = Paths::new(&root);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(paths.root())
        .expect("initialize the invented project privately");
    let files = FileRemoteStore::new(paths.clone());
    files
        .add_bounded(
            orch_domain::RemoteConfig {
                alias: "peer".into(),
                addr: "node:7690".into(),
                added_at: orch_core::clock::iso_from_epoch_ms(NOW),
            },
            |_| {},
        )
        .await
        .expect("register the peer before backup");
    let registry = std::fs::read(paths.remotes_path()).expect("read the original registry");
    let mut served = ServedProject::from_root(&root);
    let caller = owner(&served.key);
    let pointer = root.join(".orch-project");
    std::fs::write(&pointer, format!("{}\n", served.key)).expect("write the project pointer");
    std::fs::set_permissions(&pointer, std::fs::Permissions::from_mode(0o600))
        .expect("make the pointer private");
    let scratch = root.join("tmp");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&scratch)
        .expect("private restore scratch");
    let data = root.join("data");
    let backup = backup_with_peer_history(&root, &root.join("backup-source"), caller.clone()).await;
    // The open reservation belongs to the backup. The replacement must be a
    // readable database bound to the same project, with no open reservations.
    {
        let directory = DataDir::acquire(&data, &holder()).expect("the replacement directory");
        let mut db = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the replacement database");
        migrate(&directory, &mut db).expect("initialize the replacement schema");
        db.execute(
            "INSERT INTO projects VALUES (?1,?1,'synthetic','active',0,1)",
            [&caller.project],
        )
        .expect("register the replacement project");
        db.execute(
            "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)",
            [root.to_str().expect("a text project path")],
        )
        .expect("bind the replacement database to the project");
    }
    let restored = crate::restore_offline(
        crate::OfflinePlace {
            project: root.clone(),
            data_home: root.join("data-home"),
            data_dir: Some(data.clone()),
            tmp_dir: scratch,
            socket: None,
        },
        crate::RestoreRequest::Restore {
            backup,
            yes: true,
            stop_runs: false,
            assume_stopped: Vec::new(),
        },
        &mut |_| Ok(true),
    )
    .await;
    assert_eq!(restored.exit_code, 0, "{}", restored.detail);
    assert_eq!(restored.ended_leases, Some(1));

    let history = async || {
        let storage = open_storage(&data);
        let view = storage
            .read(caller.clone())
            .await
            .expect("read restored history");
        assert!(
            view.read_leases()
                .await
                .expect("read the leases")
                .is_empty()
        );
        let mut history = Vec::new();
        for (id, status) in [
            ("run_done", RunStatus::Succeeded),
            ("run_open", RunStatus::Cancelled),
        ] {
            let run = view
                .get(EntityKind::Run, id)
                .await
                .expect("read the run")
                .expect(id);
            assert!(
                matches!(&run.entity, Entity::Run(run) if run.status == status),
                "{run:?}"
            );
            let reservation = view
                .read_peer_reservation("peer", id)
                .await
                .expect("read the reservation")
                .expect(id);
            assert_eq!(reservation.state, PeerReservationState::Closed);
            let result = view.read_run_result(id).await.expect("read the result");
            history.push((run, reservation, result));
        }
        drop(view);
        storage.close().await.expect("release the history reader");
        history
    };
    let before = history().await;
    assert_eq!(
        before[0]
            .2
            .as_ref()
            .expect("the result survives restore")
            .summary,
        "synthetic peer result"
    );
    assert!(before[1].2.is_none());

    let image = root.join("unused-held-image");
    std::fs::write(&image, b"#!/bin/sh\nexit 127\n").expect("write the unused image");
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
        .expect("make the unused image executable");
    served.reopen_as = Some(caller.clone());
    let runtime = start(&root, &data, &served).await;
    let call = RegistryCall::new(&served.key, &runtime, &files);
    let error = call
        .remove(&remove("peer"))
        .await
        .expect_err("plain removal refuses");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(
        error.message.as_str(),
        "Remote peer cannot be removed. The end of these runs is not confirmed: \
         run_done, run_open. orch could not check whether they ended. Cancel any that are open. \
         If they have ended, repeat with --assume-stopped."
    );
    assert_eq!(
        std::fs::read(paths.remotes_path()).expect("read the unchanged registry"),
        registry
    );

    let assumed = registry_frame(
        "remote.remove",
        json!({"alias":"peer","assume_stopped":true}),
        false,
    );
    assert_eq!(
        call.remove(&assumed)
            .await
            .expect("confirm the restored closed runs"),
        Executed::Applied("null".into())
    );
    assert!(
        files
            .list_bounded()
            .await
            .expect("read the edited registry")
            .is_empty()
    );
    stop_and_reopen(runtime, &data).await;
    assert_eq!(
        history().await,
        before,
        "removal preserves the restored history"
    );
}

#[test]
fn joined_remove_after_restore_requires_owner_assumption_and_preserves_history() {
    within(|| Box::pin(restored_peer_history_keeps_its_alias_until_the_owner_confirms()));
}
