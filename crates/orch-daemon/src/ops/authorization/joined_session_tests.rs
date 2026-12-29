use std::cell::Cell;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
use orch_engine::container::{EngineSeams, NativeRuntime};
use orch_engine::db_status::{self, DbStatus, DbStatusError, Origin};
use orch_infra::data_dir::{DataDir, Holder, LockKind, paths::default_name};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::bounded::Id;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
use orch_proto::handshake::{
    Caller as WireCaller, CallerKind, HandshakeReply, Hello, HelloFrame, Intent,
    MAX_HANDSHAKE_BYTES, ProjectId, Reply, SessionMode, Welcome,
};
use orch_proto::ndjson::{self, CodecError, FrameReader};
use orch_proto::ops::OpClass;
use orch_proto::path::WirePath;
use orch_proto::v3::db_status::{
    AllMissing, Completeness, DbStatusArgs, DbStatusFrame, DbStatusRequest, DbStatusResult,
    JournalMode, SyncMode,
};
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::{PROTOCOL, request::RequestError};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use super::db_status::DbStatusBinding;
use super::session::{Authenticated, Served, enter};
use super::tests::{session, task, worker};
use super::{Authority, DaemonOperation, Subject, refusal};
use crate::ops::OpContext;
use crate::session::Peer;

mod running_changes;
mod running_reads;
mod t19;
mod t22;

// Allow for slow CI runs while keeping a finite guard against hangs.
const BOUND: Duration = Duration::from_secs(60);

struct ServedProject {
    directory: ProjectId,
    key: String,
    seeded_task_position: Cell<Option<u64>>,
    reopen_as: Option<Caller>,
}

impl ServedProject {
    fn from_root(root: &Path) -> Self {
        Self {
            directory: crate::discovery::project_identity(root)
                .expect("the fixture project root has an identity")
                .0,
            key: default_name(root).expect("the fixture project root has a default name"),
            seeded_task_position: Cell::new(None),
            reopen_as: None,
        }
    }

    #[cfg(target_os = "linux")]
    fn reopening(mut self, caller: Caller) -> Self {
        assert!(
            self.seeded_task_position.get().is_some(),
            "the fixture was seeded before restarting"
        );
        self.reopen_as = Some(caller);
        self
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
    let binding = bind_status_owner(served, requested, peer, origin, connection)?;
    Ok((stream, binding))
}

fn bind_status_owner(
    served: &ServedProject,
    requested: ProjectId,
    peer: Peer,
    origin: Origin,
    connection: &OpContext,
) -> Result<DbStatusBinding, ErrorBody> {
    if peer.uid != Some(nix::unistd::geteuid().as_raw())
        || requested != served.directory
        || origin != Origin::Local
        || connection.session.caller.kind != CallerKind::Cli
    {
        return Err(refusal());
    }
    Ok(DbStatusBinding::local_owner(connection, &served.key))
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
            .expect("the served owner binding admits the status read")
            .await
            .expect("the admitted read of the fixture database succeeds");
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

async fn seed(data: &Path, project: &str) -> (Caller, u64) {
    let caller = Caller {
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
        project: project.into(),
    };
    let storage = SqliteStorage::open(
        Arc::new(DataDir::acquire(data, &holder()).expect("the fixture data directory is free")),
        StorageOptions::default(),
    )
    .expect("the fixture database opens");
    storage
        .saved_dispatch(caller.clone())
        .expect("the fixture database offers saved dispatch state")
        .save(false)
        .await
        .expect("the fixture saves dispatch off");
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
    .expect("the literal fixture row is a valid task");
    let task = storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(row)))
        })
        .await
        .expect("the fixture task row is stored");
    storage.close().await.expect("the seeding storage closes");
    (caller, task.position)
}

fn connection(stream: &UnixStream, kind: CallerKind) -> (Peer, OpContext) {
    let peer = crate::listener::peer_of(stream);
    let mut ctx = session(kind, SessionMode::Normal);
    ctx.peer_pid = peer.pid;
    (peer, ctx)
}

async fn start(root: &Path, data: &Path, served: &ServedProject) -> NativeRuntime {
    let image = root.join("unused-held-image");
    let caller = if let Some(caller) = &served.reopen_as {
        caller.clone()
    } else {
        std::fs::write(&image, b"#!/bin/sh\nexit 127\n").expect("the unused image is written");
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
            .expect("the unused image is made owner-executable");
        // Finish fixture creation and close its writer before the runtime opens.
        let (caller, position) = seed(data, &served.key).await;
        served.seeded_task_position.set(Some(position));
        caller
    };
    NativeRuntime::build(
        root.to_path_buf(),
        Arc::new(DataDir::acquire(data, &holder()).expect("the fixture data directory is free")),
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
    .expect("the joined owner builds over the seeded fixture")
}

async fn exercise_session() {
    let root = tempfile::tempdir().expect("a temporary project root");
    let root = root.path();
    std::fs::create_dir(root.join(".orchestry")).expect("the project marker directory is created");
    let served = ServedProject::from_root(root);
    let other = tempfile::tempdir().expect("a second temporary project root");
    std::fs::create_dir(other.path().join(".orchestry"))
        .expect("the second project marker directory is created");
    let other = ServedProject::from_root(other.path());
    assert_ne!(served.directory, other.directory);
    assert_ne!(served.key, other.key);

    let data = root.join("data");
    let runtime = start(root, &data, &served).await;

    let (client, server) = UnixStream::pair().expect("a private socket pair");
    let (peer, first) = connection(&server, CallerKind::Cli);
    let (mut server, mut binding) = open_session(
        server,
        &served,
        served.directory,
        peer,
        Origin::Local,
        &first,
    )
    .expect("the local same-user CLI session opens");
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
        let (mut client, server) = UnixStream::pair().expect("a private socket pair");
        let (peer, ctx) = connection(&server, kind);
        let probe = ReadProbe::default();
        let result =
            match open_session(server, &served, project, Peer { uid, ..peer }, origin, &ctx) {
                Ok((_stream, binding)) => {
                    binding.admit(&served.key, &ctx, |auth| probe.factory(&runtime, auth))
                }
                Err(error) => Err(error),
            };
        probe.refused(scenario, result).await;
        assert_eq!(
            client
                .read(&mut [0])
                .await
                .expect("the refused client reads its end of stream"),
            0,
            "{scenario}: no reply"
        );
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
    assert_eq!(
        server
            .read(&mut [0])
            .await
            .expect("the server reads after the client drops"),
        0,
        "disconnect EOF"
    );
    binding.retire();
    let probe = ReadProbe::default();
    probe
        .refused(
            "retired binding with its old context",
            binding.admit(&served.key, &first, |auth| probe.factory(&runtime, auth)),
        )
        .await;
    drop(server);
    let (_new_client, new_server) = UnixStream::pair().expect("a replacement socket pair");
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
    .expect("a replacement local CLI session opens");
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
    stop_and_reopen(runtime, &data).await;
}

async fn stop_and_reopen(runtime: NativeRuntime, data: &Path) {
    let mut stop = runtime.stop();
    let outcome = stop
        .wait()
        .await
        .as_ref()
        .expect("the joined stop succeeds");
    assert!(outcome.workspace_outstanding.is_empty());
    DataDir::acquire(data, &holder()).expect("joined stop releases the directory immediately");
}

fn within<F: Future<Output = ()>>(exercise: impl FnOnce() -> F + Send + 'static) {
    // A Tokio timer alone cannot bound synchronous startup or teardown.
    let (finished, result) = std::sync::mpsc::sync_channel(1);
    // Debug builds can need extra stack when constructing and polling joined futures.
    let thread = std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread test runtime builds");
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                runtime.block_on(async {
                    let exercise = Box::pin(exercise());
                    tokio::time::timeout(BOUND, exercise)
                        .await
                        .expect("joined session timed out");
                });
            }));
            runtime.shutdown_timeout(BOUND);
            finished
                .send(outcome)
                .expect("the watchdog still holds its receiver");
        })
        .expect("the joined session exercise thread spawns");
    let outcome = result
        .recv_timeout(BOUND * 3)
        .expect("joined session watchdog");
    thread.join().expect("the exercise thread exits cleanly");
    if let Err(error) = outcome {
        resume_unwind(error);
    }
}

#[test]
fn joined_owner_session_refuses_before_read_and_retires_on_disconnect() {
    within(exercise_session);
}

#[derive(Debug, PartialEq, Eq)]
enum StatusRefusal {
    Hello,
    Version,
    Session,
    Oversize,
    Frame,
    Request(RequestError),
    Binding,
    Storage,
    Projection,
}

fn status_result(status: &DbStatus) -> Result<DbStatusResult, StatusRefusal> {
    let oldest_read_ms = status
        .oldest_read
        .map(|age| u64::try_from(age.as_millis()))
        .transpose()
        .map_err(|_| StatusRefusal::Projection)?;
    Ok(DbStatusResult {
        completeness: Completeness::Incomplete,
        tasks: status.tasks,
        schema_version: status.schema_version,
        journal_mode: JournalMode::new(status.journal_mode.as_str())
            .map_err(|_| StatusRefusal::Projection)?,
        writer_sync: match status.writer_sync {
            db_status::SyncMode::Normal => SyncMode::Normal,
            db_status::SyncMode::Full => SyncMode::Full,
        },
        wal_backlog_bytes: status.wal_backlog_bytes,
        oldest_read_ms,
        missing: AllMissing,
    })
}

// The inactive wire entry lives only in this test. The hello and request use
// the same frames as the v3 client, on the session scaffold's private stream.
async fn serve_status(
    stream: UnixStream,
    root: &Path,
    served: &ServedProject,
    runtime: &NativeRuntime,
    probe: &ReadProbe,
) -> Result<DbStatus, StatusRefusal> {
    let peer = crate::listener::peer_of(&stream);
    let (reader, mut writer) = stream.into_split();
    let mut io = FrameReader::new(BufReader::new(reader));
    let HelloFrame { hello } = io
        .read(MAX_HANDSHAKE_BYTES)
        .await
        .map_err(|_| StatusRefusal::Hello)?
        .ok_or(StatusRefusal::Hello)?;
    hello
        .check_versions_against(PROTOCOL, orch_proto::BINARY_VERSION)
        .map_err(|_| StatusRefusal::Version)?;
    if hello.intent != Intent::Session {
        return Err(StatusRefusal::Session);
    }
    let mut ctx = OpContext::new(
        hello
            .session_identity()
            .map_err(|_| StatusRefusal::Session)?,
    );
    ctx.peer_pid = peer.pid;
    let mut binding = bind_status_owner(served, hello.project_id, peer, Origin::Local, &ctx)
        .map_err(|_| StatusRefusal::Session)?;
    let result = async {
        let welcome = HandshakeReply::welcome(Welcome {
            protocol: PROTOCOL,
            binary: hello.binary,
            project_root: WirePath::new(root).expect("the fixture root is a valid wire path"),
            project_id: served.directory,
            instance: Id::new("test-joined-status").expect("the literal instance ID is valid"),
            pid: std::process::id(),
            compatible: true,
            stop_state: None,
        });
        ndjson::write_frame(&mut writer, &welcome, MAX_HANDSHAKE_BYTES)
            .await
            .expect("the welcome is written to the test client");
        let line = match io.read_line(MAX_FRAME_BYTES).await {
            Ok(Some(line)) => line,
            Err(CodecError::Oversize { .. }) => return Err(StatusRefusal::Oversize),
            _ => return Err(StatusRefusal::Frame),
        };
        let frame = DbStatusFrame::decode(&line).map_err(StatusRefusal::Request)?;
        let request = ctx.for_request(frame.id, OpClass::Read, None);
        let status = binding
            .admit(&served.key, &request, |authority| {
                probe.factory(runtime, authority)
            })
            .map_err(|_| StatusRefusal::Binding)?
            .await
            .map_err(|_| StatusRefusal::Storage)?;
        let body = serde_json::value::to_raw_value(&status_result(&status)?)
            .expect("the projected status serializes");
        // This stand-in for the inactive transport has no commit ordinal.
        let reply = OkFrame3::applied(frame.id, body, 0);
        ndjson::write_frame(&mut writer, &reply, MAX_FRAME_BYTES)
            .await
            .expect("the status reply is written to the test client");
        Ok(status)
    }
    .await;
    binding.retire();
    result
}

async fn exchange_status(
    root: &Path,
    served: &ServedProject,
    runtime: &NativeRuntime,
    probe: &ReadProbe,
    hello: Hello,
    payload: &[u8],
) -> (Result<DbStatus, StatusRefusal>, Option<OkFrame3>) {
    let (client, server) = UnixStream::pair().expect("a private socket pair");
    let client = async {
        let (reader, mut writer) = client.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        ndjson::write_frame(&mut writer, &HelloFrame { hello }, MAX_HANDSHAKE_BYTES)
            .await
            .expect("the hello is written to the test server");
        let Some(welcome) = reader
            .read::<HandshakeReply>(MAX_HANDSHAKE_BYTES)
            .await
            .expect("the hello is answered by a frame or a clean close")
        else {
            // A refused hello is closed with no welcome. Written out because
            // `?` would leave this block's type to be inferred.
            return None;
        };
        let Some(Reply::Welcome(welcome)) = welcome.into_reply() else {
            panic!("the accepted hello must receive a welcome");
        };
        assert!(welcome.compatible);
        assert_eq!(welcome.protocol, PROTOCOL);
        assert_eq!(welcome.binary.as_str(), orch_proto::BINARY_VERSION);
        assert_eq!(welcome.project_id, served.directory);
        writer
            .write_all(payload)
            .await
            .expect("the request payload is written to the test server");
        let reply = reader
            .read(MAX_FRAME_BYTES)
            .await
            .expect("the request is answered by a frame or a clean close");
        assert!(
            reader
                .read_line(MAX_FRAME_BYTES)
                .await
                .expect("the stream stays readable after the reply")
                .is_none()
        );
        reply
    };
    tokio::join!(serve_status(server, root, served, runtime, probe), client)
}

async fn exercise_bounded_status() {
    let root = tempfile::tempdir().expect("a temporary project root");
    let root = root.path();
    std::fs::create_dir(root.join(".orchestry")).expect("the project marker directory is created");
    let served = ServedProject::from_root(root);
    let data = root.join("data");
    let runtime = start(root, &data, &served).await;
    let hello = || {
        let mut hello = Hello::session(
            WirePath::new(root).expect("the fixture root is a valid wire path"),
            served.directory,
            &WireCaller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            SessionMode::Normal,
        );
        hello.protocol = PROTOCOL;
        hello
    };
    let id = RequestId(7.try_into().expect("seven is a valid request ID"));
    let request = DbStatusFrame {
        id,
        req: DbStatusRequest::Status(DbStatusArgs {}),
    };
    let bytes = ndjson::encode(&request, MAX_FRAME_BYTES).expect("the status request encodes");
    let mut wrong_version = hello();
    wrong_version.protocol = orch_proto::LOCAL_PROTOCOL;
    let mut wrong_project = hello();
    wrong_project.project_id.ino ^= 1;
    let oversized = vec![b' '; MAX_FRAME_BYTES + 2];
    for (offer, payload, expected) in [
        (wrong_version, bytes.as_slice(), StatusRefusal::Version),
        (wrong_project, bytes.as_slice(), StatusRefusal::Session),
        (hello(), b"{\n", StatusRefusal::Request(RequestError::Shape)),
        (
            hello(),
            b"{\"id\":1,\"req\":{\"op\":\"db.verify\",\"args\":{}}}\n",
            StatusRefusal::Request(RequestError::Arguments),
        ),
        (
            hello(),
            b"{\"id\":1,\"key\":\"unexpected\",\"req\":{\"op\":\"db.status\",\"args\":{}}}\n",
            StatusRefusal::Request(RequestError::Shape),
        ),
        (
            hello(),
            b"{\"id\":1,\"req\":{\"op\":\"db.status\",\"args\":{\"project\":\"other\"}}}\n",
            StatusRefusal::Request(RequestError::Arguments),
        ),
        (hello(), oversized.as_slice(), StatusRefusal::Oversize),
    ] {
        let probe = ReadProbe::default();
        let (status, reply) =
            exchange_status(root, &served, &runtime, &probe, offer, payload).await;
        assert_eq!(status.expect_err("this offer must be refused"), expected);
        assert!(reply.is_none(), "{expected:?} leaked a success reply");
        assert_eq!(
            probe.factories.get(),
            0,
            "{expected:?}: admission factory entered"
        );
        assert_eq!(probe.read_calls.get(), 0, "{expected:?}: read API called");
    }

    let probe = ReadProbe::default();
    let (status, reply) = exchange_status(root, &served, &runtime, &probe, hello(), &bytes).await;
    let status = status.expect("the well-formed status request is served");
    let reply = reply.expect("a served request gets a success reply");
    assert_eq!(reply.id, id);
    assert!(!reply.replayed && !reply.result_truncated);
    let wire: DbStatusResult =
        ndjson::decode(reply.ok.get().as_bytes()).expect("the reply body is a status result");
    assert_eq!(wire.tasks, 1, "the one seeded task");
    assert_eq!(
        usize::try_from(wire.schema_version).expect("the schema version fits usize"),
        orch_infra::sqlite::migrations::SCHEMA_VERSION,
    );
    assert_eq!(wire.journal_mode.as_str(), "wal");
    assert_eq!(wire.writer_sync, SyncMode::Normal);
    assert_eq!(wire.wal_backlog_bytes, status.wal_backlog_bytes);
    assert_eq!(
        status.oldest_read, None,
        "the status read must not sample itself"
    );
    assert_eq!(wire.oldest_read_ms, None);
    assert_eq!(wire.completeness, Completeness::Incomplete);
    assert_eq!(status.missing, db_status::MISSING);
    assert_eq!(wire.missing, AllMissing);
    assert_eq!(probe.factories.get(), 1);
    assert_eq!(probe.read_calls.get(), 1);
    stop_and_reopen(runtime, &data).await;
}

#[test]
fn joined_owner_session_returns_one_bounded_status_frame() {
    within(exercise_bounded_status);
}
