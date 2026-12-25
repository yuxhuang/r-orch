use std::cell::Cell;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
use orch_engine::container::{EngineSeams, NativeRuntime};
use orch_engine::db_status::{DbStatus, DbStatusError, Origin};
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths::default_name};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, ProjectId, SessionMode};
use tokio::io::AsyncReadExt;
use tokio::net::UnixStream;

use super::db_status::DbStatusBinding;
use super::session::{Authenticated, Served, enter};
use super::tests::{session, task, worker};
use super::{Authority, DaemonOperation, Subject, refusal};
use crate::ops::OpContext;
use crate::session::Peer;

const BOUND: Duration = Duration::from_secs(15);

struct ServedProject {
    directory: ProjectId,
    key: String,
}

impl ServedProject {
    fn from_root(root: &Path) -> Self {
        Self {
            directory: crate::discovery::project_identity(root).unwrap().0,
            key: default_name(root).unwrap(),
        }
    }
}

// Test connection owner for the inactive binding. The UID and origin are
// transport facts. CallerKind only narrows which same-user sessions are used.
fn open_session(
    stream: UnixStream,
    served: &ServedProject,
    requested: ProjectId,
    peer: Peer,
    origin: Origin,
    connection: &OpContext,
) -> Result<(UnixStream, DbStatusBinding), ErrorBody> {
    if peer.uid != Some(nix::unistd::geteuid().as_raw())
        || requested != served.directory
        || origin != Origin::Local
        || connection.session.caller.kind != CallerKind::Cli
    {
        return Err(refusal());
    }
    Ok((stream, DbStatusBinding::local_owner(connection, &served.key)))
}

#[derive(Default)]
struct ReadProbe {
    factories: Cell<usize>,
    read_calls: Cell<usize>,
}

impl ReadProbe {
    fn factory<'a>(
        &'a self,
        runtime: &'a NativeRuntime,
        authority: Authority<'_>,
    ) -> impl Future<Output = Result<DbStatus, DbStatusError>> + use<'a> {
        self.factories.set(self.factories.get() + 1);
        let caller = authority.caller.clone();
        async move {
            self.read_calls.set(self.read_calls.get() + 1);
            runtime.db_status(caller, Origin::Local).await
        }
    }

    async fn refused(
        &self,
        scenario: &str,
        result: Result<impl Future<Output = Result<DbStatus, DbStatusError>>, ErrorBody>,
    ) {
        let error = match result {
            Ok(read) => panic!("{scenario}: unexpected admission: {:?}", read.await),
            Err(error) => error,
        };
        assert_eq!(error.code, ErrorCode::NotPermitted, "{scenario}");
        assert_eq!(error.execution, Execution::NotExecuted, "{scenario}");
        assert_eq!(self.factories.get(), 0, "{scenario}: factory entered");
        assert_eq!(self.read_calls.get(), 0, "{scenario}: read API called");
    }

    async fn admitted(
        &self,
        runtime: &NativeRuntime,
        binding: &DbStatusBinding,
        project: &str,
        ctx: &OpContext,
    ) {
        let status = binding
            .admit(project, ctx, |authority| self.factory(runtime, authority))
            .unwrap()
            .await
            .unwrap();
        assert_eq!(status.tasks, 1, "the served project's invented task");
        assert_eq!(self.factories.get(), 1);
        assert_eq!(self.read_calls.get(), 1);
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

async fn seed(data: &Path, project: &str) -> Caller {
    let caller = Caller {
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
        project: project.into(),
    };
    let storage = SqliteStorage::open(
        Arc::new(DataDir::acquire(data, &holder()).unwrap()),
        StorageOptions::default(),
    )
    .unwrap();
    storage
        .saved_dispatch(caller.clone())
        .unwrap()
        .save(false)
        .await
        .unwrap();
    let row = serde_json::from_value(serde_json::json!({
        "id": "tsk_session",
        "title": "Synthetic session task",
        "description": "",
        "status": "todo",
        "priority": 2,
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0,
        "max_attempts": 3
    }))
    .unwrap();
    storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(row))).map(|_| ())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
    caller
}

fn connection(stream: &UnixStream, kind: CallerKind) -> (Peer, OpContext) {
    let peer = crate::listener::peer_of(stream);
    let mut ctx = session(kind, SessionMode::Normal);
    ctx.peer_pid = peer.pid;
    (peer, ctx)
}

async fn exercise_session() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir(root.join(".orchestry")).unwrap();
    let served = ServedProject::from_root(root);
    let other = tempfile::tempdir().unwrap();
    std::fs::create_dir(other.path().join(".orchestry")).unwrap();
    let other = ServedProject::from_root(other.path());
    assert_ne!(served.directory, other.directory);
    assert_ne!(served.key, other.key);

    let image = root.join("unused-held-image");
    std::fs::write(&image, b"#!/bin/sh\nexit 127\n").unwrap();
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    let data = root.join("data");
    // Finish fixture creation and close its writer before the runtime opens.
    let caller = seed(&data, &served.key).await;
    let runtime = NativeRuntime::build(
        root.to_path_buf(),
        Arc::new(DataDir::acquire(&data, &holder()).unwrap()),
        caller,
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), root.as_os_str().into())],
            forced: vec![],
        },
        EngineSeams {
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let (client, server) = UnixStream::pair().unwrap();
    let (peer, first) = connection(&server, CallerKind::Cli);
    let (mut server, mut binding) =
        open_session(server, &served, served.directory, peer, Origin::Local, &first).unwrap();
    ReadProbe::default()
        .admitted(&runtime, &binding, &served.key, &first)
        .await;

    for (scenario, project, uid, origin, kind) in [
        (
            "different UID",
            served.directory,
            peer.uid.map(|uid| uid ^ 1),
            Origin::Local,
            CallerKind::Cli,
        ),
        (
            "unknown UID",
            served.directory,
            None,
            Origin::Local,
            CallerKind::Cli,
        ),
        (
            "different directory",
            other.directory,
            peer.uid,
            Origin::Local,
            CallerKind::Cli,
        ),
        (
            "remote origin",
            served.directory,
            peer.uid,
            Origin::Remote,
            CallerKind::Cli,
        ),
        (
            "agent",
            served.directory,
            peer.uid,
            Origin::Local,
            CallerKind::Agent,
        ),
        (
            "MCP",
            served.directory,
            peer.uid,
            Origin::Local,
            CallerKind::Mcp,
        ),
        (
            "dashboard",
            served.directory,
            peer.uid,
            Origin::Local,
            CallerKind::Tui,
        ),
        (
            "web",
            served.directory,
            peer.uid,
            Origin::Local,
            CallerKind::Web,
        ),
    ] {
        let (mut client, server) = UnixStream::pair().unwrap();
        let (peer, ctx) = connection(&server, kind);
        let probe = ReadProbe::default();
        let result = match open_session(
            server,
            &served,
            project,
            Peer { uid, ..peer },
            origin,
            &ctx,
        ) {
            Ok((_stream, binding)) => {
                binding.admit(&served.key, &ctx, |auth| probe.factory(&runtime, auth))
            }
            Err(error) => Err(error),
        };
        probe.refused(scenario, result).await;
        assert_eq!(client.read(&mut [0]).await.unwrap(), 0, "{scenario}: no reply");
    }

    let probe = ReadProbe::default();
    probe
        .refused(
            "different served key",
            binding.admit(&other.key, &first, |auth| probe.factory(&runtime, auth)),
        )
        .await;
    let scope = Served {
        project: &served.key,
        lease: None,
        now_ms: 0,
    };
    for (scenario, mut caller) in [("worker", worker()), ("task", task())] {
        caller.project.clone_from(&served.key);
        let authenticated = Authenticated {
            session_id: first.session_id,
            caller,
            lease: None,
        };
        let probe = ReadProbe::default();
        probe
            .refused(
                scenario,
                enter(
                    &scope,
                    &first,
                    Some(&authenticated),
                    Subject::Daemon(DaemonOperation::ReadDbStatus),
                    |auth| probe.factory(&runtime, auth),
                ),
            )
            .await;
    }

    drop(client);
    assert_eq!(server.read(&mut [0]).await.unwrap(), 0, "disconnect EOF");
    binding.retire();
    let probe = ReadProbe::default();
    probe
        .refused(
            "retired binding with its old context",
            binding.admit(&served.key, &first, |auth| probe.factory(&runtime, auth)),
        )
        .await;
    drop(server);
    let (_new_client, new_server) = UnixStream::pair().unwrap();
    let (new_peer, fresh) = connection(&new_server, CallerKind::Cli);
    assert_ne!(fresh.session_id, first.session_id);
    let (new_server, mut replacement) = open_session(
        new_server,
        &served,
        served.directory,
        new_peer,
        Origin::Local,
        &fresh,
    )
    .unwrap();
    let probe = ReadProbe::default();
    probe
        .refused(
            "replacement binding with old context",
            replacement.admit(&served.key, &first, |auth| probe.factory(&runtime, auth)),
        )
        .await;
    ReadProbe::default()
        .admitted(&runtime, &replacement, &served.key, &fresh)
        .await;
    replacement.retire();
    let probe = ReadProbe::default();
    probe
        .refused(
            "retired before stop",
            replacement.admit(&served.key, &fresh, |auth| probe.factory(&runtime, auth)),
        )
        .await;
    drop(new_server);
    let mut stop = runtime.stop();
    let outcome = stop.wait().await.as_ref().unwrap();
    assert!(outcome.workspace_outstanding.is_empty());
    DataDir::acquire(&data, &holder()).expect("joined stop releases the directory immediately");
}

#[test]
fn joined_owner_session_refuses_before_read_and_retires_on_disconnect() {
    // A Tokio timer alone cannot bound synchronous startup or teardown.
    let (finished, result) = std::sync::mpsc::sync_channel(1);
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            runtime.block_on(async {
                tokio::time::timeout(BOUND, exercise_session())
                    .await
                    .expect("joined session timed out");
            });
        }));
        runtime.shutdown_timeout(BOUND);
        finished.send(outcome).unwrap();
    });
    let outcome = result
        .recv_timeout(BOUND * 3)
        .expect("joined session watchdog");
    thread.join().unwrap();
    if let Err(error) = outcome {
        resume_unwind(error);
    }
}
