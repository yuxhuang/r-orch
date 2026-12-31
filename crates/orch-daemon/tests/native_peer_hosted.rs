//! Hosted-only synthetic peer proofs for T24 Slice 7 (`private/s1peers`).
//!
//! # Execution boundary (NOT RUN LOCALLY)
//!
//! Every test in this file exercises the joined SQLite native runtime together
//! with the `orch_daemon::native_peer` host wrapper (`NativePeerBinding`,
//! `NativePeerSpec`, `PreparedNativePeer`, `InstalledNativePeer`,
//! `RunningNativePeer`, `NativePeerShutdown`) over invented temporary projects,
//! fake agent scripts, and loopback-only synthetic peer sockets. None of these
//! tests open any existing project, ambient home directory, real daemon, or
//! live external peer.
//!
//! **Hosted CI is the first counted execution of this file.** It is never run
//! locally; PR testing text must record it as "not run locally".
//!
//! **R89 second-host gate preserved:** Single-host loopback proofs in hosted CI
//! verify protocol compatibility, explicit project binding, admission-off
//! safety, disconnection/reconnect, stale/late result handling, and shutdown
//! ordering, but do **not** discharge the R89 Linux second-host
//! interoperability gate (1.0 peer <-> 1.1 daemon across two Linux hosts).
//!
//! # Binding amendment (verbatim from `tsk_1eH7rBy` and E561)
//!
//! For every joined piece, including 1b, 3b, 2 and 3, never call dispatch,
//! local or remote, even after stop, in private checks, or in negative
//! controls. Prove the nothing-given-out assertion can fail by writing the
//! changed row through storage or by inspection. Exclude both throwaway
//! controls and the similar-command module run entirely. E504 forbids further
//! local execution of the affected module, including via suites or variants.
//! Hosted CI is first counted execution. PR testing text for it must say
//! "not run locally". Carry this amendment verbatim into every successor brief
//! and review.
#![cfg(target_os = "linux")]

use std::fs;
use std::future::Future;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use orch_core::remote::RemoteOutcome;
use orch_core::store::leases::restart::{PeerAuthority, PeerLink};
use orch_core::store::{
    Caller, Entity, Filter, Lane, PageRequest, Principal, Storage, StorageExt, StoreError,
};
use orch_daemon::native_peer::{
    NativePeerBinding, NativePeerError, NativePeerShutdown, NativePeerSpec, PreparedNativePeer,
    RunningNativePeer,
};
use orch_domain::{
    Agent, AgentConfig, AgentStats, AgentStatus, Message, MessageChannel, MessageStatus,
    RemoteConfig, Task,
};
use orch_engine::container::{
    EngineSeams, NativeRemoteDispatch, NativeRemoteOutcome, NativeRuntime, NativeShutdown,
};
use orch_engine::peer_facade::PeerFacade;
use orch_infra::data_dir::{DataDir, DataDirError, Holder, LegacyGuard, LockKind};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use orch_peer::NativePeerRuntime;
use orch_peer::codec::{read_frame, write_frame};
use orch_peer::protocol::{Frame, PROTOCOL, SyncItem};
use serde_json::json;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const BOUND: Duration = Duration::from_secs(15);
const QUIET_WINDOW: Duration = Duration::from_millis(350);
const PROJECT_ID: &str = "prj_s1peers_hosted";
const STAMP: &str = "2026-12-29T00:00:00.000Z";
const STARTED_LINE: &[u8] = b"started\n";
const LOCAL_AGENT: &str = "agt_fake_worker";
const REMOTE_ALIAS: &str = "worker-alpha";
const REMOTE_AGENT: &str = "w-fake@worker-alpha";
const REMOTE_TASK: &str = "tsk_remote_off";

async fn within<T>(label: &str, work: impl Future<Output = T>) -> T {
    tokio::time::timeout(BOUND, work)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
}

fn owner_caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "s1peers-hosted-owner".into(),
        },
    }
}

fn holder(label: &str) -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: label.into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// Synthetic TCP peer helper over the unchanged v1 wire protocol.
struct SyntheticPeer {
    frames: mpsc::Receiver<Frame>,
    writer: OwnedWriteHalf,
    reader: JoinHandle<()>,
}

impl SyntheticPeer {
    fn new(socket: TcpStream) -> Self {
        let (read, writer) = socket.into_split();
        let (tx, frames) = mpsc::channel(128);
        let reader = tokio::spawn(async move {
            let mut reader = BufReader::new(read);
            while let Ok(Some(frame)) = read_frame(&mut reader).await {
                if tx.send(frame).await.is_err() {
                    break;
                }
            }
        });
        Self {
            frames,
            writer,
            reader,
        }
    }

    async fn send(&mut self, frame: &Frame) {
        within(
            "write synthetic peer frame",
            write_frame(&mut self.writer, frame),
        )
        .await
        .expect("write frame to native peer");
    }

    async fn send_raw_line(&mut self, raw: &[u8]) {
        within("write raw wire frame", self.writer.write_all(raw))
            .await
            .expect("write raw frame to native peer");
        within("flush raw wire frame", self.writer.flush())
            .await
            .expect("flush raw frame to native peer");
    }

    async fn next(&mut self, wait: Duration, want: impl Fn(&Frame) -> bool) -> Option<Frame> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let frame = tokio::time::timeout_at(deadline, self.frames.recv())
                .await
                .ok()??;
            if matches!(frame, Frame::Ping) {
                self.send(&Frame::Pong).await;
                continue;
            }
            if want(&frame) {
                return Some(frame);
            }
        }
    }

    async fn recv_closed(&mut self) -> bool {
        tokio::time::timeout(BOUND, async {
            while let Some(frame) = self.frames.recv().await {
                if matches!(frame, Frame::Ping) {
                    let _ = write_frame(&mut self.writer, &Frame::Pong).await;
                }
            }
        })
        .await
        .is_ok()
    }
}

impl Drop for SyntheticPeer {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// Invented temporary native project with explicit `.orch-project` binding and
/// an inert fake shell agent script (never executed locally).
struct PeerFixture {
    _root: tempfile::TempDir,
    project_id: String,
    project_root: PathBuf,
    data_dir: PathBuf,
    paths: Paths,
    fake_agent_marker: PathBuf,
}

impl PeerFixture {
    async fn new(project_id: &str) -> Self {
        let root = tempfile::tempdir().expect("create private s1peers fixture root");
        let project_root = root.path().join("project");
        let data_dir = root.path().join("data");
        let paths = Paths::new(&project_root);
        fs::create_dir_all(paths.root()).expect("create invented .orchestry directory");
        fs::write(paths.root().join(".daemon-owner.lock"), b"")
            .expect("create invented legacy lock file");
        fs::write(
            project_root.join(".orch-project"),
            format!("{project_id}\n"),
        )
        .expect("write explicit .orch-project pointer");

        let fake_agent_script = project_root.join("fake-agent");
        let fake_agent_marker = project_root.join("fake-agent.starts");
        fs::write(
            &fake_agent_script,
            b"#!/bin/sh\nset -eu\nprintf 'started\\n' >> \"$0.starts\"\n",
        )
        .expect("write fake agent script");
        fs::set_permissions(&fake_agent_script, fs::Permissions::from_mode(0o700))
            .expect("mark fake agent executable");

        let image = project_root.join("unused-bootstrap-image");
        fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert bootstrap image");
        fs::set_permissions(&image, fs::Permissions::from_mode(0o700))
            .expect("mark inert bootstrap image executable");

        let data = Arc::new(
            DataDir::acquire(&data_dir, &holder("s1peers-seed"))
                .expect("acquire fresh fixture data directory"),
        );
        let storage = SqliteStorage::open(data, StorageOptions::default())
            .expect("open fresh fixture sqlite storage");
        let caller = owner_caller(project_id);
        let command = format!(
            "exec '{}'",
            fake_agent_script
                .to_str()
                .expect("utf-8 fake agent path")
                .replace('\'', "'\\''")
        );
        within(
            "seed invented native project",
            storage.transaction(caller.clone(), Lane::Entities, move |unit| {
                let agent = Agent {
                    id: LOCAL_AGENT.into(),
                    name: "Fake Local Worker".into(),
                    adapter: "shell".into(),
                    role: None,
                    config: AgentConfig {
                        command: Some(command),
                        system_prompt: Some("private-system-prompt-must-not-leak".into()),
                        ..Default::default()
                    },
                    status: AgentStatus::Idle,
                    current_task: None,
                    autonomous: Some(true),
                    stats: AgentStats::default(),
                    last_error: None,
                    capabilities: vec!["linux".into()],
                    remote: None,
                };
                unit.create(Entity::Agent(Box::new(agent)))?;
                Ok(())
            }),
        )
        .await
        .expect("commit seeded fake agent");
        within("close seed storage", storage.close())
            .await
            .expect("close seed sqlite storage");
        drop(storage);

        Self {
            _root: root,
            project_id: project_id.into(),
            project_root,
            data_dir,
            paths,
            fake_agent_marker,
        }
    }

    fn caller(&self) -> Caller {
        owner_caller(&self.project_id)
    }

    fn binding(&self) -> NativePeerBinding {
        NativePeerBinding::new(
            self.project_root.clone(),
            self.project_id.clone(),
            self.data_dir.clone(),
        )
    }

    fn listener_status(&self) -> PathBuf {
        self.binding().listener_status_path()
    }

    fn metadata_store(&self) -> FileRemoteStore {
        self.binding().metadata_store()
    }

    fn legacy_guard(&self) -> LegacyGuard {
        LegacyGuard::acquire(&self.paths.root())
            .expect("acquire invented legacy guard")
            .expect("invented legacy lock file present")
    }

    fn data_lock(&self) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(&self.data_dir, &holder("s1peers-runtime"))
                .expect("acquire fixture data lock"),
        )
    }

    fn fake_agent_starts(&self) -> usize {
        match fs::read(&self.fake_agent_marker) {
            Ok(bytes) => {
                let (lines, remainder) = bytes.as_chunks::<{ STARTED_LINE.len() }>();
                assert!(
                    lines.iter().all(|line| line.as_slice() == STARTED_LINE),
                    "corrupt fake agent witness"
                );
                assert!(remainder.is_empty(), "partial fake agent witness");
                lines.len()
            }
            Err(error) if error.kind() == ErrorKind::NotFound => 0,
            Err(error) => panic!("read fake agent witness: {error}"),
        }
    }

    async fn build(&self, data: Arc<DataDir>) -> NativeRuntime {
        within(
            "build native runtime",
            NativeRuntime::build(
                self.project_root.clone(),
                data,
                self.caller(),
                self.project_root.join("unused-bootstrap-image"),
                EnvSnapshot {
                    base: vec![("HOME".into(), self.project_root.as_os_str().into())],
                    forced: vec![],
                },
                EngineSeams {
                    global_config_path: Some(self.project_root.join("global.yml")),
                    claude_prompt_directory: Some(self.project_root.join("claude-prompts")),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("build native runtime for peer fixture")
    }

    async fn prepare_listener(&self, owner: &NativeRuntime) -> PreparedNativePeer {
        let spec = NativePeerSpec::with_listener(self.binding(), "127.0.0.1:0".into());
        let prepared = within(
            "prepare native peer wrapper listener",
            PreparedNativePeer::prepare(
                spec,
                owner.owner(),
                owner.take_issuer().expect("take peer authority issuer"),
            ),
        )
        .await
        .expect("prepare native peer wrapper with worker");
        let addr = prepared.listen_addr().expect("loopback listener bound");
        assert!(addr.ip().is_loopback(), "listener must bind loopback only");
        assert!(
            prepared.exposure_warning().is_none(),
            "loopback listener must not emit exposure warning"
        );
        prepared
    }

    async fn install_and_open(
        &self,
        owner: &NativeRuntime,
        prepared: PreparedNativePeer,
    ) -> (RunningNativePeer, SocketAddr) {
        let installed = within(
            "install native peer wrapper into owner",
            prepared.install_with(|payload| {
                owner.install_transport(payload.bridge, payload.authority, payload.recovered)
            }),
        )
        .await
        .expect("install native peer wrapper into owner");
        let running = installed.open();
        let addr = running.listen_addr().expect("bound loopback listener");
        within("publish listener status", async {
            let status = self.listener_status();
            loop {
                match tokio::fs::metadata(&status).await {
                    Ok(_) => break,
                    Err(error) if error.kind() == ErrorKind::NotFound => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("stat listener status: {error}"),
                }
            }
        })
        .await;
        (running, addr)
    }

    async fn open_storage(&self) -> SqliteStorage {
        SqliteStorage::open(self.data_lock(), StorageOptions::default())
            .expect("open verification sqlite storage")
    }

    async fn list_tasks(&self, storage: &SqliteStorage) -> Vec<Task> {
        let view = within("open task snapshot", storage.read(self.caller()))
            .await
            .expect("open task snapshot");
        let page = within(
            "list tasks",
            view.list(
                &Filter::Tasks {
                    status: None,
                    goal: None,
                },
                &PageRequest::default(),
            ),
        )
        .await
        .expect("list fixture tasks");
        let mut tasks: Vec<Task> = page
            .items
            .into_iter()
            .map(|row| match row.entity {
                Entity::Task(task) => *task,
                other => panic!("expected task row, got {other:?}"),
            })
            .collect();
        tasks.sort_by(|left, right| left.id.cmp(&right.id));
        tasks
    }

    async fn list_messages(&self, storage: &SqliteStorage) -> Vec<Message> {
        let view = within("open message snapshot", storage.read(self.caller()))
            .await
            .expect("open message snapshot");
        let page = within(
            "list messages",
            view.list(
                &Filter::Messages {
                    recipient: None,
                    participant: None,
                },
                &PageRequest::default(),
            ),
        )
        .await
        .expect("list fixture messages");
        let mut messages: Vec<Message> = page
            .items
            .into_iter()
            .map(|row| match row.entity {
                Entity::Message(message) => *message,
                other => panic!("expected message row, got {other:?}"),
            })
            .collect();
        messages.sort_by(|left, right| left.id.cmp(&right.id));
        messages
    }

    fn assert_no_legacy_state_files(&self) {
        let state = self.paths.root();
        for forbidden in ["state.json", "tasks", "runs", "agents", "messages"] {
            assert!(
                !state.join(forbidden).exists(),
                "native peer created legacy 1.0 state entry `{forbidden}` under .orchestry"
            );
        }
    }
}

async fn stop_owner(owner: NativeRuntime) -> NativeShutdown {
    within("stop native owner", async move {
        owner
            .stop()
            .wait()
            .await
            .as_ref()
            .expect("clean native owner stop")
            .clone()
    })
    .await
}

fn legacy_1_0_hello(instance_id: &str, name: &str) -> String {
    // Exact 0.5.x–1.0 wire shape: no `version` and no `execution_authority`.
    format!(
        "{{\"t\":\"hello\",\"proto\":1,\"instance_id\":\"{instance_id}\",\"name\":\"{name}\",\"os\":\"linux\",\"agents\":[]}}\n"
    )
}

/// The synthetic 1.0 worker's side of one outbound session, up to and
/// including its initial sync.
async fn welcome_outbound(socket: TcpStream) -> SyntheticPeer {
    let mut worker_peer = SyntheticPeer::new(socket);
    let hello = worker_peer
        .next(BOUND, |frame| matches!(frame, Frame::Hello { .. }))
        .await
        .expect("native daemon sends Hello");
    let Frame::Hello { proto, agents, .. } = hello else {
        unreachable!("matched Hello above");
    };
    assert_eq!(proto, PROTOCOL);
    let local_agent = agents
        .iter()
        .find(|agent| agent.id == LOCAL_AGENT)
        .expect("seeded local agent advertised");
    assert!(
        local_agent.config.command.is_none() && local_agent.config.system_prompt.is_none(),
        "private agent config leaked in peer snapshot"
    );
    worker_peer
        .send(&Frame::Welcome {
            proto: PROTOCOL,
            instance_id: "legacy_worker_1_0".into(),
            name: REMOTE_ALIAS.into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: None,
        })
        .await;
    worker_peer
        .next(BOUND, |frame| matches!(frame, Frame::Sync { .. }))
        .await
        .expect("native daemon sends initial Sync");
    worker_peer.send(&Frame::SyncState { items: vec![] }).await;
    worker_peer
}

/// Answers every redial until the caller drops this future. A redial may carry
/// no mail at all: an acknowledged row is off the outbox.
async fn answer_redials(listener: &TcpListener, first: &Frame, phase: &mut (u32, &'static str)) {
    loop {
        phase.1 = "waiting for a redial";
        let (socket, _) = listener.accept().await.expect("accept redial");
        *phase = (phase.0 + 1, "redial handshake");
        let mut peer = welcome_outbound(socket).await;
        phase.1 = "waiting for resent mail";
        while let Some(again) = peer
            .next(BOUND, |frame| matches!(frame, Frame::Msg { .. }))
            .await
        {
            // Same id, destination and body, checked before acknowledging.
            assert_eq!(format!("{again:?}"), format!("{first:?}"));
            peer.send(&Frame::MsgAck {
                id: "msg_out_1_0".into(),
                reason: None,
            })
            .await;
            phase.1 = "resent mail acknowledged";
        }
    }
}

/// 1.1 compatibility with a 1.0 peer in both directions (inbound controller and
/// outbound worker): unchanged v1 wire protocol, public-only agent snapshot,
/// durable SQLite message settlement, and AP6 zero-1.0-state-files invariant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_peer_1_1_outbound_and_inbound_protocol_compatibility_with_1_0_peer() {
    let fixture = PeerFixture::new(PROJECT_ID).await;
    fixture
        .binding()
        .validate()
        .expect("explicit pointer binding validates");

    // Register a synthetic 1.0 remote worker on loopback.
    let remote_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind synthetic 1.0 remote worker");
    let remote_addr = remote_listener
        .local_addr()
        .expect("read synthetic remote address");
    fixture
        .metadata_store()
        .add(RemoteConfig {
            alias: REMOTE_ALIAS.into(),
            addr: remote_addr.to_string(),
            added_at: STAMP.into(),
        })
        .await
        .expect("register synthetic remote worker");

    // Seed an outbound message queued for the remote worker before start.
    {
        let storage = fixture.open_storage().await;
        within(
            "seed outbound peer message",
            storage.transaction(fixture.caller(), Lane::Entities, |unit| {
                unit.create(Entity::Message(Box::new(Message {
                    id: "msg_out_1_0".into(),
                    channel: MessageChannel::Direct,
                    from_agent_id: "cli".into(),
                    to_agent_id: Some(REMOTE_AGENT.into()),
                    subject: "hello-1-0".into(),
                    body: "outbound across unchanged wire".into(),
                    created_at: STAMP.into(),
                    expires_at: None,
                    status: MessageStatus::Pending,
                    delivered_at: None,
                    team_id: None,
                    reply_to: None,
                })))?;
                Ok(())
            }),
        )
        .await
        .expect("commit outbound message");
        within("close outbound seed storage", storage.close())
            .await
            .expect("close outbound seed storage");
    }

    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let prepared = fixture.prepare_listener(&owner).await;
    let (running, addr) = fixture.install_and_open(&owner, prepared).await;

    // Outbound leg: native daemon dials the synthetic 1.0 worker.
    let (remote_socket, _) = within("accept outbound dial", remote_listener.accept())
        .await
        .expect("accept synthetic worker socket");
    let mut worker_peer = welcome_outbound(remote_socket).await;

    let outbound_msg = worker_peer
        .next(
            BOUND,
            |frame| matches!(frame, Frame::Msg { id, .. } if id == "msg_out_1_0"),
        )
        .await
        .expect("native daemon delivers queued outbound message");
    assert!(matches!(outbound_msg, Frame::Msg { ref to, .. } if to == "w-fake"));
    worker_peer
        .send(&Frame::MsgAck {
            id: "msg_out_1_0".into(),
            reason: None,
        })
        .await;

    // Inbound leg: synthetic 1.0 controller connects to native listener.
    let inbound_socket = within("dial native listener", TcpStream::connect(addr))
        .await
        .expect("connect to native peer listener");
    let mut controller_peer = SyntheticPeer::new(inbound_socket);
    controller_peer
        .send_raw_line(legacy_1_0_hello("legacy_ctl_1_0", "ctl-1-0").as_bytes())
        .await;
    let welcome = controller_peer
        .next(BOUND, |frame| matches!(frame, Frame::Welcome { .. }))
        .await
        .expect("native listener answers 1.0 Hello with Welcome");
    let Frame::Welcome { proto, agents, .. } = welcome else {
        unreachable!("matched Welcome above");
    };
    assert_eq!(proto, PROTOCOL);
    assert!(
        agents
            .iter()
            .all(|agent| agent.config.command.is_none() && agent.config.system_prompt.is_none()),
        "inbound Welcome leaked private agent config"
    );
    controller_peer.send(&Frame::Sync { active: vec![] }).await;
    controller_peer
        .next(BOUND, |frame| matches!(frame, Frame::SyncState { .. }))
        .await
        .expect("native listener answers Sync");
    controller_peer
        .send(&Frame::Msg {
            id: "msg_in_1_0".into(),
            from: "remote-lead".into(),
            to: LOCAL_AGENT.into(),
            subject: "inbound-1-0".into(),
            body: "stored in sqlite".into(),
            reply_to: None,
        })
        .await;
    let ack = controller_peer
        .next(
            BOUND,
            |frame| matches!(frame, Frame::MsgAck { id, .. } if id == "msg_in_1_0"),
        )
        .await
        .expect("native listener acknowledges inbound message");
    assert!(matches!(ack, Frame::MsgAck { reason: None, .. }));

    // The acknowledgement was only sent. Watch storage until it shows the row
    // as delivered, answering redials alongside so that neither waits on the
    // other. Whichever is still pending is dropped with the other's result.
    let facade = owner.owner();
    let mut last_read = String::from("no read finished");
    let mut reading = false;
    let mut redial = (0, "waiting for a redial");
    let witnessed = tokio::time::timeout(BOUND, async {
        tokio::select! {
            () = async {
                loop {
                    reading = true;
                    let read = facade.message_delivered("msg_out_1_0").await;
                    reading = false;
                    match read {
                        Ok(true) => return,
                        Ok(false) => last_read = "not yet Delivered".into(),
                        Err(error) => last_read = format!("read error: {error}"),
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            } => {}
            () = answer_redials(&remote_listener, &outbound_msg, &mut redial) => {}
        }
    })
    .await;
    assert!(
        witnessed.is_ok(),
        "Delivered not witnessed by the deadline; last read: {last_read}; \
         read outstanding: {reading}; redials: {}, {}",
        redial.0,
        redial.1
    );
    drop(facade);

    drop((controller_peer, worker_peer));
    let peer_shutdown = within("shutdown native peer wrapper", running.shutdown()).await;
    assert_eq!(peer_shutdown, NativePeerShutdown::Clean);
    let shutdown = stop_owner(owner).await;
    assert_eq!(shutdown.failed, 0);
    drop(legacy_guard);

    fixture.assert_no_legacy_state_files();
    assert_eq!(fixture.fake_agent_starts(), 0);

    let storage = fixture.open_storage().await;
    let messages = fixture.list_messages(&storage).await;
    let inbound = messages
        .iter()
        .find(|message| message.id == "msg_in_1_0")
        .expect("inbound message stored durably in sqlite");
    assert_eq!(inbound.status, MessageStatus::Pending);
    let outbound = messages
        .iter()
        .find(|message| message.id == "msg_out_1_0")
        .expect("outbound message retained in sqlite");
    assert_eq!(outbound.status, MessageStatus::Delivered);
    within("close verification storage", storage.close())
        .await
        .expect("close verification storage");
}

/// Explicit project binding, bidirectional path disjointness, and metadata
/// identity checks fail closed through `PreparedNativePeer::prepare` before
/// opening admission or publishing `_listener.json`, leaving locks clean.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_peer_explicit_project_binding_and_metadata_identity_refusal() {
    struct UnreachableIssuer;
    impl PeerAuthority for UnreachableIssuer {
        fn link(&self, _: &str) -> Result<Box<dyn PeerLink>, StoreError> {
            panic!("binding validation refusal must never touch peer authority issuer")
        }
    }

    let fixture = PeerFixture::new(PROJECT_ID).await;
    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;

    // 1. Wrong project ID against `.orch-project` is refused by the wrapper before any open.
    let mismatch_binding = NativePeerBinding::new(
        fixture.project_root.clone(),
        "prj_other".into(),
        fixture.data_dir.clone(),
    );
    let mismatch = within(
        "refused project mismatch",
        PreparedNativePeer::prepare(
            NativePeerSpec::with_listener(mismatch_binding, "127.0.0.1:0".into()),
            owner.owner(),
            Box::new(UnreachableIssuer),
        ),
    )
    .await;
    assert!(
        matches!(
            mismatch,
            Err(NativePeerError::ProjectMismatch { ref expected, ref found, .. })
                if expected == "prj_other" && found == PROJECT_ID
        ),
        "mismatched project id must be refused with ProjectMismatch"
    );

    // 2. Overlapping paths in BOTH directions as well as equality and symlink aliases
    //    are refused by the wrapper before opening metadata or binding a socket.
    let nested_under_legacy = fixture.paths.root().join("nested-data");
    fs::create_dir_all(&nested_under_legacy).expect("create nested dir inside .orchestry");
    let alias_to_legacy = fixture._root.path().join("alias-legacy");
    symlink(fixture.paths.root(), &alias_to_legacy).expect("create symlink to .orchestry");
    for bad_data_dir in [
        fixture.paths.root(),
        nested_under_legacy,
        fixture.project_root.clone(),
        fixture._root.path().to_path_buf(),
        alias_to_legacy,
    ] {
        let overlap_binding = NativePeerBinding::new(
            fixture.project_root.clone(),
            PROJECT_ID.into(),
            bad_data_dir.clone(),
        );
        let refused = within(
            "refused overlapping binding",
            PreparedNativePeer::prepare(
                NativePeerSpec::with_listener(overlap_binding, "127.0.0.1:0".into()),
                owner.owner(),
                Box::new(UnreachableIssuer),
            ),
        )
        .await;
        assert!(
            matches!(refused, Err(NativePeerError::InvalidBinding(_))),
            "overlapping data_dir must be refused: {bad_data_dir:?}"
        );
    }

    // 3. Absent `.orch-project` is refused by the wrapper without guessing.
    fs::remove_file(fixture.project_root.join(".orch-project"))
        .expect("remove fixture pointer for negative control");
    let absent = within(
        "refused missing pointer",
        PreparedNativePeer::prepare(
            NativePeerSpec::with_listener(fixture.binding(), "127.0.0.1:0".into()),
            owner.owner(),
            Box::new(UnreachableIssuer),
        ),
    )
    .await;
    assert!(
        matches!(absent, Err(NativePeerError::MissingProjectPointer { .. })),
        "absent pointer must be refused with MissingProjectPointer"
    );
    fs::write(
        fixture.project_root.join(".orch-project"),
        format!("{PROJECT_ID}\n"),
    )
    .expect("restore fixture pointer");

    // 4. Metadata identity mismatch (`peer-id` from a different project directory
    //    carrying a valid matching `.orch-project`) fails through
    //    `PreparedNativePeer::prepare`, publishes no listener record, and allows clean stop.
    let foreign_root = fixture._root.path().join("foreign-project");
    let foreign_paths = Paths::new(&foreign_root);
    fs::create_dir_all(foreign_paths.root()).expect("create foreign .orchestry");
    fs::write(
        foreign_root.join(".orch-project"),
        format!("{PROJECT_ID}\n"),
    )
    .expect("write matching pointer in foreign root");
    let foreign_binding = NativePeerBinding::new(
        foreign_root.clone(),
        PROJECT_ID.into(),
        fixture.data_dir.clone(),
    );
    let result = within(
        "refused metadata identity mismatch via wrapper",
        PreparedNativePeer::prepare(
            NativePeerSpec::with_listener(foreign_binding.clone(), "127.0.0.1:0".into()),
            owner.owner(),
            owner.take_issuer().expect("take peer issuer"),
        ),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(NativePeerError::Prepare(ref error))
                if error.to_string().contains("metadata identity mismatch")
        ),
        "expected wrapper Prepare metadata identity mismatch error"
    );
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check listener status after refusal"),
        "refused preparation must not publish _listener.json"
    );
    assert!(
        !foreign_binding
            .listener_status_path()
            .try_exists()
            .expect("check foreign listener status after refusal"),
        "refused preparation must not publish foreign _listener.json"
    );
    assert_eq!(stop_owner(owner).await.failed, 0);
    drop(legacy_guard);
    fixture.assert_no_legacy_state_files();
}

/// Admission off:
/// 1. Prepared + installed transport before `start()` publishes no listener
///    record and admits zero connections.
/// 2. Saved dispatch OFF blocks `dispatch_remote` with `Blocked("switched_off")`
///    and sends zero `Frame::Submit` to the peer.
/// 3. Inbound `Submit` while dispatch is OFF stores the mirror task durably
///    without executing the fake agent program.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_peer_admission_off_blocks_remote_dispatch_and_keeps_inbound_unadmitted_before_start()
 {
    let fixture = PeerFixture::new(PROJECT_ID).await;

    // Register synthetic worker and seed saved-dispatch OFF + remote task.
    let remote_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind synthetic remote worker");
    let remote_addr = remote_listener
        .local_addr()
        .expect("read synthetic remote addr");
    fixture
        .metadata_store()
        .add(RemoteConfig {
            alias: REMOTE_ALIAS.into(),
            addr: remote_addr.to_string(),
            added_at: STAMP.into(),
        })
        .await
        .expect("register remote alias");

    {
        let storage = fixture.open_storage().await;
        let saved = storage
            .saved_dispatch(fixture.caller())
            .expect("open saved dispatch handle");
        within("save dispatch off", saved.save(false))
            .await
            .expect("commit saved dispatch off");
        drop(saved);
        within(
            "seed remote task",
            storage.transaction(fixture.caller(), Lane::Entities, |unit| {
                let task: Task = serde_json::from_value(json!({
                    "id": REMOTE_TASK,
                    "title": "Blocked remote task while dispatch off",
                    "description": "",
                    "status": "todo",
                    "priority": 2,
                    "assignee": REMOTE_AGENT,
                    "labels": [],
                    "attempts": 0,
                    "max_attempts": 3,
                    "workspace_mode": "shared",
                    "created_at": STAMP,
                    "updated_at": STAMP
                }))
                .expect("construct remote task");
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            }),
        )
        .await
        .expect("commit remote task");
        within("close seed storage", storage.close())
            .await
            .expect("close seed storage");
    }

    // Arm E723 P2 boundary counters on this exact invented listener path.
    let boundary = NativePeerRuntime::observe_test_boundaries(&fixture.listener_status())
        .expect("arm synthetic peer boundary observation");

    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let prepared = fixture.prepare_listener(&owner).await;
    let bound_addr = prepared.listen_addr().expect("listener bound");

    // Pre-open: installed via wrapper, NOT opened -> admission OFF, no `_listener.json`,
    // zero peer starts, and no Welcome sent to a probing socket.
    let installed = within(
        "install native peer wrapper before open",
        prepared.install_with(|payload| {
            owner.install_transport(payload.bridge, payload.authority, payload.recovered)
        }),
    )
    .await
    .expect("install wrapper before open");
    assert_eq!(boundary.peer_starts(), 0);
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check absent pre-open listener status")
    );
    let probe_socket = within(
        "probe bound socket before open",
        TcpStream::connect(bound_addr),
    )
    .await
    .expect("kernel backlog accepts TCP before listener task runs");
    let mut probe = SyntheticPeer::new(probe_socket);
    probe
        .send_raw_line(legacy_1_0_hello("prestart_ctl", "prestart").as_bytes())
        .await;
    assert!(
        probe
            .next(QUIET_WINDOW, |frame| matches!(frame, Frame::Welcome { .. }))
            .await
            .is_none(),
        "native listener admitted a connection before open()"
    );
    drop(probe);

    // Now open transport through the wrapper while saved dispatch remains OFF.
    let running = installed.open();
    assert_eq!(boundary.peer_starts(), 1);
    within("wait for listener status", async {
        let status = fixture.listener_status();
        while !status.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;

    // Outbound link connects to synthetic worker.
    let (remote_socket, _) = within("accept outbound link", remote_listener.accept())
        .await
        .expect("accept outbound connection");
    let mut worker_peer = SyntheticPeer::new(remote_socket);
    worker_peer
        .next(BOUND, |frame| matches!(frame, Frame::Hello { .. }))
        .await
        .expect("receive outbound Hello");
    worker_peer
        .send(&Frame::Welcome {
            proto: PROTOCOL,
            instance_id: "worker_alpha_inst".into(),
            name: REMOTE_ALIAS.into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: Some(1),
        })
        .await;
    worker_peer
        .next(BOUND, |frame| matches!(frame, Frame::Sync { .. }))
        .await
        .expect("receive outbound Sync");
    worker_peer.send(&Frame::SyncState { items: vec![] }).await;

    // Outbound automatic remote dispatch must be refused as switched_off.
    let outcome = within(
        "remote dispatch while switched off",
        owner.dispatch_remote(NativeRemoteDispatch {
            task: REMOTE_TASK.into(),
            agent: REMOTE_AGENT.into(),
            key: "req_s1peers_off1".into(),
            explicit: false,
        }),
    )
    .await
    .expect("dispatch_remote returns Blocked instead of error");
    assert_eq!(outcome, NativeRemoteOutcome::Blocked("switched_off"));
    assert_eq!(boundary.accepted_submits(), 0);
    assert!(
        worker_peer
            .next(QUIET_WINDOW, |frame| matches!(frame, Frame::Submit { .. }))
            .await
            .is_none(),
        "Submit sent to peer while dispatch is OFF"
    );

    // Inbound controller Submit while dispatch is OFF creates a durable mirror
    // task without running the fake agent program (D3).
    let ctl_socket = within("connect inbound controller", TcpStream::connect(bound_addr))
        .await
        .expect("connect inbound controller");
    let mut ctl = SyntheticPeer::new(ctl_socket);
    ctl.send_raw_line(legacy_1_0_hello("ctl_dispatch_off", "ctl-off").as_bytes())
        .await;
    ctl.next(BOUND, |frame| matches!(frame, Frame::Welcome { .. }))
        .await
        .expect("receive Welcome");
    ctl.send(&Frame::Sync { active: vec![] }).await;
    ctl.next(BOUND, |frame| matches!(frame, Frame::SyncState { .. }))
        .await
        .expect("receive SyncState");
    ctl.send(&Frame::Submit {
        exec_key: "exec_off_1".into(),
        agent_id: LOCAL_AGENT.into(),
        from: "remote-lead".into(),
        prompt: "synthetic work while dispatch off".into(),
        title: "Mirror task with dispatch off".into(),
        priority: 2,
        review_criteria: vec![],
        goal_id: None,
        execution_authority: None,
    })
    .await;
    let submitted = ctl
        .next(
            BOUND,
            |frame| matches!(frame, Frame::Submitted { exec_key, .. } if exec_key == "exec_off_1"),
        )
        .await
        .expect("inbound Submit stored durably with dispatch off");
    assert!(matches!(submitted, Frame::Submitted { .. }));

    drop((ctl, worker_peer));
    assert_eq!(
        within("shutdown native peer wrapper", running.shutdown()).await,
        NativePeerShutdown::Clean
    );
    assert_eq!(stop_owner(owner).await.failed, 0);
    boundary.disarm();
    drop(legacy_guard);

    assert_eq!(
        fixture.fake_agent_starts(),
        0,
        "fake agent executed while dispatch was OFF"
    );
    let storage = fixture.open_storage().await;
    let tasks = fixture.list_tasks(&storage).await;
    let mirrors: Vec<&Task> = tasks
        .iter()
        .filter(|task| task.labels.iter().any(|label| label == "exec:exec_off_1"))
        .collect();
    assert_eq!(mirrors.len(), 1, "expected exactly one durable mirror task");
    let view = within("open lease snapshot", storage.read(fixture.caller()))
        .await
        .expect("open lease snapshot");
    assert!(
        within("read leases", view.read_leases())
            .await
            .expect("read leases")
            .is_empty(),
        "switched-off start must create zero leases"
    );
    drop(view);
    within("close storage", storage.close())
        .await
        .expect("close verification storage");
}

/// Disconnection and reconnect preserve durable mirror state without
/// fabricating terminal failure or duplicating tasks on re-submit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_peer_disconnection_and_reconnect_preserve_durable_state_without_duplication() {
    let fixture = PeerFixture::new(PROJECT_ID).await;
    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let prepared = fixture.prepare_listener(&owner).await;
    let (running, addr) = fixture.install_and_open(&owner, prepared).await;

    // Session 1 submits one execution and abruptly disconnects.
    let mut first = SyntheticPeer::new(
        within("connect first session", TcpStream::connect(addr))
            .await
            .expect("connect session 1"),
    );
    first
        .send_raw_line(legacy_1_0_hello("ctl_reconnect", "ctl-r").as_bytes())
        .await;
    first
        .next(BOUND, |frame| matches!(frame, Frame::Welcome { .. }))
        .await
        .expect("session 1 welcome");
    first.send(&Frame::Sync { active: vec![] }).await;
    first
        .next(BOUND, |frame| matches!(frame, Frame::SyncState { .. }))
        .await
        .expect("session 1 sync");
    first
        .send(&Frame::Submit {
            exec_key: "exec_reconnect_1".into(),
            agent_id: LOCAL_AGENT.into(),
            from: "remote-lead".into(),
            prompt: "survive disconnect".into(),
            title: "Reconnect task".into(),
            priority: 2,
            review_criteria: vec![],
            goal_id: None,
            execution_authority: None,
        })
        .await;
    let Frame::Submitted {
        worker_task_id: first_task_id,
        ..
    } = first
        .next(
            BOUND,
            |frame| matches!(frame, Frame::Submitted { exec_key, .. } if exec_key == "exec_reconnect_1"),
        )
        .await
        .expect("session 1 submitted")
    else {
        unreachable!("matched Submitted above");
    };
    // Abrupt TCP disconnect.
    drop(first);

    // Session 2 reconnects with the same controller identity.
    let mut second = SyntheticPeer::new(
        within("connect second session", TcpStream::connect(addr))
            .await
            .expect("connect session 2"),
    );
    second
        .send_raw_line(legacy_1_0_hello("ctl_reconnect", "ctl-r").as_bytes())
        .await;
    second
        .next(BOUND, |frame| matches!(frame, Frame::Welcome { .. }))
        .await
        .expect("session 2 welcome");
    second
        .send(&Frame::Sync {
            active: vec!["exec_reconnect_1".into()],
        })
        .await;
    let Frame::SyncState { items } = second
        .next(BOUND, |frame| matches!(frame, Frame::SyncState { .. }))
        .await
        .expect("session 2 sync state")
    else {
        unreachable!("matched SyncState above");
    };
    let item = items
        .iter()
        .find(|entry| entry.exec_key == "exec_reconnect_1")
        .expect("sync state reports durable execution after reconnect");
    assert_eq!(item.worker_task_id.as_deref(), Some(first_task_id.as_str()));
    assert_ne!(
        item.state, "finished",
        "disconnect must not fabricate a terminal outcome"
    );

    // Re-submitting the same execution key returns the same worker_task_id.
    second
        .send(&Frame::Submit {
            exec_key: "exec_reconnect_1".into(),
            agent_id: LOCAL_AGENT.into(),
            from: "remote-lead".into(),
            prompt: "survive disconnect".into(),
            title: "Reconnect task".into(),
            priority: 2,
            review_criteria: vec![],
            goal_id: None,
            execution_authority: None,
        })
        .await;
    let Frame::Submitted {
        worker_task_id: second_task_id,
        ..
    } = second
        .next(
            BOUND,
            |frame| matches!(frame, Frame::Submitted { exec_key, .. } if exec_key == "exec_reconnect_1"),
        )
        .await
        .expect("idempotent re-submit on reconnect")
    else {
        unreachable!("matched Submitted above");
    };
    assert_eq!(second_task_id, first_task_id);

    drop(second);
    assert_eq!(
        within("shutdown native peer wrapper", running.shutdown()).await,
        NativePeerShutdown::Clean
    );
    assert_eq!(stop_owner(owner).await.failed, 0);
    drop(legacy_guard);

    let storage = fixture.open_storage().await;
    let tasks = fixture.list_tasks(&storage).await;
    assert_eq!(
        tasks
            .iter()
            .filter(|task| task
                .labels
                .iter()
                .any(|label| label == "exec:exec_reconnect_1"))
            .count(),
        1,
        "reconnect and duplicate Submit must not create duplicate mirror tasks"
    );
    within("close storage", storage.close())
        .await
        .expect("close verification storage");
}

/// Stale and late results:
/// 1. Same-controller takeover revokes the superseded session; late frames from
///    the stale session cannot create or mutate executions.
/// 2. Unsolicited / late outbound `Finished` or `State` frames from a remote
///    worker for unknown keys cannot mutate SQLite state or create runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_peer_stale_and_late_results_cannot_settle_or_corrupt_state() {
    let fixture = PeerFixture::new(PROJECT_ID).await;

    let remote_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind synthetic remote worker");
    let remote_addr = remote_listener
        .local_addr()
        .expect("read remote worker addr");
    fixture
        .metadata_store()
        .add(RemoteConfig {
            alias: REMOTE_ALIAS.into(),
            addr: remote_addr.to_string(),
            added_at: STAMP.into(),
        })
        .await
        .expect("register remote worker");

    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let prepared = fixture.prepare_listener(&owner).await;
    let (running, addr) = fixture.install_and_open(&owner, prepared).await;

    // Outbound synthetic worker sends unsolicited/stale Finished & State frames.
    let (remote_socket, _) = within("accept outbound worker", remote_listener.accept())
        .await
        .expect("accept outbound worker");
    let mut worker_peer = SyntheticPeer::new(remote_socket);
    worker_peer
        .next(BOUND, |frame| matches!(frame, Frame::Hello { .. }))
        .await
        .expect("worker receives Hello");
    worker_peer
        .send(&Frame::Welcome {
            proto: PROTOCOL,
            instance_id: "worker_stale_inst".into(),
            name: REMOTE_ALIAS.into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: Some(1),
        })
        .await;
    worker_peer
        .next(BOUND, |frame| matches!(frame, Frame::Sync { .. }))
        .await
        .expect("worker receives Sync");
    worker_peer
        .send(&Frame::SyncState {
            items: vec![SyncItem::new("exec_unknown_stale", "finished")],
        })
        .await;
    worker_peer
        .send(&Frame::State {
            exec_key: "exec_unknown_stale".into(),
            state: "running".into(),
            reason: None,
            worker_task_id: Some("tsk_forged".into()),
        })
        .await;
    worker_peer
        .send(&Frame::Finished {
            exec_key: "exec_unknown_stale".into(),
            outcome: RemoteOutcome::Succeeded {
                summary: "forged late result".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: None,
            },
        })
        .await;

    // Inbound takeover: session 1 admitted, then session 2 with the same
    // controller identity takes over.
    let mut stale_session = SyntheticPeer::new(
        within("connect stale session", TcpStream::connect(addr))
            .await
            .expect("connect session 1"),
    );
    stale_session
        .send_raw_line(legacy_1_0_hello("ctl_takeover", "ctl-t").as_bytes())
        .await;
    stale_session
        .next(BOUND, |frame| matches!(frame, Frame::Welcome { .. }))
        .await
        .expect("session 1 welcome");
    stale_session.send(&Frame::Sync { active: vec![] }).await;
    stale_session
        .next(BOUND, |frame| matches!(frame, Frame::SyncState { .. }))
        .await
        .expect("session 1 sync");

    let mut live_session = SyntheticPeer::new(
        within("connect replacement session", TcpStream::connect(addr))
            .await
            .expect("connect session 2"),
    );
    live_session
        .send_raw_line(legacy_1_0_hello("ctl_takeover", "ctl-t").as_bytes())
        .await;
    live_session
        .next(BOUND, |frame| matches!(frame, Frame::Welcome { .. }))
        .await
        .expect("session 2 welcome");
    live_session.send(&Frame::Sync { active: vec![] }).await;
    live_session
        .next(BOUND, |frame| matches!(frame, Frame::SyncState { .. }))
        .await
        .expect("session 2 sync");

    // Stale session is closed by takeover; a late Submit on it must never
    // produce a durable task.
    let _ = write_frame(
        &mut stale_session.writer,
        &Frame::Submit {
            exec_key: "exec_from_stale_session".into(),
            agent_id: LOCAL_AGENT.into(),
            from: "stale".into(),
            prompt: "must not be admitted".into(),
            title: "Stale session submission".into(),
            priority: 2,
            review_criteria: vec![],
            goal_id: None,
            execution_authority: None,
        },
    )
    .await;
    assert!(
        stale_session.recv_closed().await,
        "superseded session must be closed on takeover"
    );

    // Fence live session so any queued peer work has completed before shutdown.
    live_session.send(&Frame::Sync { active: vec![] }).await;
    live_session
        .next(BOUND, |frame| matches!(frame, Frame::SyncState { .. }))
        .await
        .expect("live session fence");

    drop((stale_session, live_session, worker_peer));
    assert_eq!(
        within("shutdown native peer wrapper", running.shutdown()).await,
        NativePeerShutdown::Clean
    );
    assert_eq!(stop_owner(owner).await.failed, 0);
    drop(legacy_guard);

    let storage = fixture.open_storage().await;
    let tasks = fixture.list_tasks(&storage).await;
    assert!(
        tasks.iter().all(|task| !task
            .labels
            .iter()
            .any(|label| label == "exec:exec_from_stale_session")),
        "stale session created a mirror task after takeover"
    );
    let view = within("open verification snapshot", storage.read(fixture.caller()))
        .await
        .expect("open verification snapshot");
    let runs = within(
        "list runs",
        view.list(
            &Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        ),
    )
    .await
    .expect("list runs");
    assert!(
        runs.items.is_empty(),
        "stale/late worker Finished frame must not create or settle runs"
    );
    drop(view);
    within("close storage", storage.close())
        .await
        .expect("close verification storage");
}

/// Transport-first shutdown drains an admitted controller, a stalled un-helloed
/// socket, and a pending outbound Welcome without hanging, clears
/// `_listener.json` before owner stop, retains `LegacyGuard` until owner stop
/// finishes, drops the last owner facade reference, and allows immediate reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_peer_shutdown_revokes_admission_clears_listener_and_preserves_locks_order() {
    let fixture = PeerFixture::new(PROJECT_ID).await;

    // Outbound worker that accepts TCP and never sends Welcome.
    let silent_remote = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind silent outbound worker");
    let silent_addr = silent_remote.local_addr().expect("read silent worker addr");
    fixture
        .metadata_store()
        .add(RemoteConfig {
            alias: "stalled-worker".into(),
            addr: silent_addr.to_string(),
            added_at: STAMP.into(),
        })
        .await
        .expect("register stalled outbound worker");

    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let weak_owner = Arc::downgrade(&owner.owner());
    let prepared = fixture.prepare_listener(&owner).await;
    let (running, addr) = fixture.install_and_open(&owner, prepared).await;

    // Outbound link connects and waits forever for Welcome.
    let (remote_socket, _) = within("accept stalled outbound link", silent_remote.accept())
        .await
        .expect("accept stalled outbound link");
    let mut outbound_peer = SyntheticPeer::new(remote_socket);
    outbound_peer
        .next(BOUND, |frame| matches!(frame, Frame::Hello { .. }))
        .await
        .expect("stalled worker receives Hello");

    // One admitted inbound session plus one stalled socket that never sends Hello.
    let mut admitted = SyntheticPeer::new(
        within("connect admitted inbound session", TcpStream::connect(addr))
            .await
            .expect("connect admitted session"),
    );
    admitted
        .send_raw_line(legacy_1_0_hello("ctl_shutdown", "ctl-sd").as_bytes())
        .await;
    admitted
        .next(BOUND, |frame| matches!(frame, Frame::Welcome { .. }))
        .await
        .expect("admitted session welcome");
    let _stalled_inbound = within("connect stalled inbound socket", TcpStream::connect(addr))
        .await
        .expect("connect stalled inbound socket");

    // Step 1: transport-first wrapper shutdown completes cleanly despite stalled peers.
    let shutdown_outcome = within(
        "transport-first wrapper shutdown",
        running.shutdown_in_task(tokio::time::Instant::now() + BOUND),
    )
    .await;
    assert_eq!(shutdown_outcome, NativePeerShutdown::Clean);
    assert!(
        !fixture
            .listener_status()
            .try_exists()
            .expect("check listener status cleared before owner stop"),
        "_listener.json survived transport shutdown"
    );
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "listener socket stayed open after transport shutdown"
    );
    assert!(
        admitted.recv_closed().await,
        "admitted inbound session survived transport shutdown"
    );
    assert!(
        outbound_peer.recv_closed().await,
        "stalled outbound link survived transport shutdown"
    );

    // Step 2: both project locks remain held until owner stop and guard drop.
    assert!(matches!(
        LegacyGuard::acquire(&fixture.paths.root()),
        Err(DataDirError::LegacyHeld)
    ));
    let report = stop_owner(owner).await;
    assert_eq!(report.failed, 0);
    assert!(report.workspace_outstanding.is_empty());
    assert!(
        weak_owner.upgrade().is_none(),
        "transport or owner retained peer facade past shutdown"
    );
    assert!(matches!(
        LegacyGuard::acquire(&fixture.paths.root()),
        Err(DataDirError::LegacyHeld)
    ));
    drop(legacy_guard);

    // Step 3: immediate reopen succeeds cleanly.
    let _reopened_legacy = fixture.legacy_guard();
    let reopened_data = fixture.data_lock();
    let storage = SqliteStorage::open(reopened_data, StorageOptions::default())
        .expect("reopen sqlite storage after clean shutdown");
    within("close reopened storage", storage.close())
        .await
        .expect("close reopened storage");
    fixture.assert_no_legacy_state_files();
    assert_eq!(fixture.fake_agent_starts(), 0);
}

/// A lower-layer cleanup failure (here `_listener.json` replaced by a
/// directory so status clearing fails with EISDIR) must yield
/// `NativePeerShutdown::DrainFailed` through the wrapper, never `Clean`,
/// while still revoking admission and allowing owner settlement and lock release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_peer_wrapper_drain_failure_cannot_yield_clean() {
    let fixture = PeerFixture::new(PROJECT_ID).await;
    let legacy_guard = fixture.legacy_guard();
    let owner = fixture.build(fixture.data_lock()).await;
    let weak_owner = Arc::downgrade(&owner.owner());
    let prepared = fixture.prepare_listener(&owner).await;
    let (running, addr) = fixture.install_and_open(&owner, prepared).await;

    let status_path = fixture.listener_status();
    fs::remove_file(&status_path).expect("remove published _listener.json");
    fs::create_dir(&status_path).expect("replace _listener.json with directory to fault cleanup");

    let outcome = within("faulted wrapper shutdown", running.shutdown_within(BOUND)).await;
    let _ = fs::remove_dir(&status_path);

    assert!(
        !outcome.is_clean(),
        "wrapper shutdown must never yield Clean when _listener.json cleanup fails"
    );
    assert!(
        matches!(outcome, NativePeerShutdown::DrainFailed(ref errors) if !errors.is_empty()),
        "expected DrainFailed with cleanup error, got {outcome:?}"
    );
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "listener socket stayed open after faulted transport shutdown"
    );

    let report = stop_owner(owner).await;
    // The owner drains the transport cleanup the wrapper retained and reports
    // it again (`PeerWorkerCleanup`: repeated drains return the same retained
    // results), so the stop settles and releases its locks while still carrying
    // exactly that one typed cleanup failure. It must not silently turn clean.
    assert_eq!(
        report.failed, 1,
        "owner stop must re-report the one retained cleanup failure"
    );
    assert!(report.workspace_outstanding.is_empty());
    assert!(
        weak_owner.upgrade().is_none(),
        "wrapper retained peer facade past faulted shutdown"
    );
    drop(legacy_guard);
    fixture.assert_no_legacy_state_files();
    assert_eq!(fixture.fake_agent_starts(), 0);
}
