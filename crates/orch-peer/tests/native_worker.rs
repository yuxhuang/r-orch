//! Synthetic owners exercise the real shared listener without a file engine.
use async_trait::async_trait;
use orch_core::error::{Error, Result};
use orch_core::store::leases::restart::{PeerAuthority, PeerLink};
use orch_domain::{Agent, Message, RemoteConfig, RemoteStatus};
use orch_engine::peer_facade::{
    PeerController, PeerFacade, PeerStartup, PeerWorker, PeerWorkerAdmission, PeerWorkerCleanup,
    PeerWorkerCleanupFailure, PeerWorkerReply as Reply, PeerWorkerRequest as Request,
};
use orch_infra::storage::{paths::Paths, remote::FileRemoteStore};
use orch_peer::{
    NativePeerRuntime,
    codec::{read_frame, write_frame},
    protocol::{Frame, PROTOCOL},
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::{
    io::BufReader,
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

#[path = "support/hang.rs"]
mod hang;
use hang::{CLOSE_LIMIT, HANG_LIMIT};

struct Issuer;
impl PeerAuthority for Issuer {
    fn link(&self, _: &str) -> orch_core::store::Result<Box<dyn PeerLink>> {
        Err(orch_core::store::StoreError::StaleEpoch)
    }
}
struct Owner {
    id: String,
    calls: Mutex<Vec<(String, Request)>>,
    errors: Mutex<Vec<String>>,
    connected: Mutex<Vec<String>>,
    disconnected: Mutex<Vec<String>>,
    messages: Mutex<Vec<(String, Message)>>,
    outgoing: Mutex<Vec<Message>>,
    agents: Mutex<Vec<Agent>>,
    acks: Mutex<Vec<(String, String, Option<String>)>>,
    prepare_error: AtomicBool,
    block: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
    stopped: AtomicBool,
    shutdown_calls: AtomicUsize,
    cleanup: Mutex<Vec<Arc<PeerWorkerCleanup>>>,
    admissions: Mutex<Vec<PeerWorkerAdmission>>,
    cleanup_error: AtomicBool,
    disconnect_error: AtomicBool,
    disconnect_panic: AtomicBool,
    shutdown_panic: AtomicBool,
    connect_error: AtomicBool,
    phase_completed: AtomicBool,
    block_shutdown: AtomicBool,
    shutdown_entered: Semaphore,
    shutdown_release: Semaphore,
}
#[async_trait]
impl PeerFacade for Owner {
    async fn prepare(&self) -> Result<PeerStartup> {
        Ok(PeerStartup {
            instance_id: self.id.clone(),
            name: "worker".into(),
            recovered: vec![],
        })
    }
    async fn remotes(&self) -> Result<Vec<RemoteConfig>> {
        Ok(vec![])
    }
    async fn local_agents(&self) -> Result<Vec<Agent>> {
        Ok(self.agents.lock().unwrap().clone())
    }
    async fn read_status(&self, _: &str) -> Result<Option<RemoteStatus>> {
        Ok(None)
    }
    async fn publish_status(&self, _: &RemoteConfig, _: &RemoteStatus) -> Result<()> {
        Ok(())
    }
    fn offline(&self, _: &str) {}
    fn now_ms(&self) -> i64 {
        0
    }
    fn report_error(&self, error: &str, _: &str) {
        self.errors.lock().unwrap().push(error.into());
    }
    async fn outbox(&self, _: &str) -> Result<Vec<Message>> {
        Ok(self.outgoing.lock().unwrap().clone())
    }
    async fn ingest(&self, alias: &str, message: Message) -> Result<Option<Option<String>>> {
        let id = message.id.clone();
        self.messages.lock().unwrap().push((alias.into(), message));
        Ok(if id == "uncertain" { None } else { Some(None) })
    }
    async fn acknowledge_message(&self, alias: &str, id: &str, reason: Option<&str>) -> Result<()> {
        self.outgoing
            .lock()
            .unwrap()
            .retain(|message| message.id != id);
        self.acks
            .lock()
            .unwrap()
            .push((alias.into(), id.into(), reason.map(str::to_owned)));
        Ok(())
    }
    async fn enqueue_message(&self, _: &Message) -> Result<()> {
        Err(Error::other("unused"))
    }
    async fn message_delivered(&self, _: &str) -> Result<bool> {
        Ok(false)
    }
}
#[async_trait]
impl PeerWorker for Owner {
    fn retain_transport(&self, cleanup: Arc<PeerWorkerCleanup>) {
        self.cleanup.lock().unwrap().push(cleanup);
    }
    async fn prepare(&self) -> Result<()> {
        if self.prepare_error.load(Ordering::SeqCst) {
            Err(Error::other("prepare refused"))
        } else {
            Ok(())
        }
    }
    async fn connected(&self, controller: &PeerController) -> Result<()> {
        assert!(
            !self.cleanup.lock().unwrap().is_empty(),
            "owner retention precedes admission"
        );
        self.admissions
            .lock()
            .unwrap()
            .push(controller.admission.clone());
        if self.connect_error.load(Ordering::SeqCst) {
            return Err(Error::invalid_arguments("connect refused"));
        }
        self.connected
            .lock()
            .unwrap()
            .push(controller.instance_id.clone());
        Ok(())
    }
    async fn disconnected(&self, controller: &PeerController) -> Result<()> {
        assert!(
            !self.disconnect_panic.load(Ordering::SeqCst),
            "synthetic cleanup panic"
        );
        self.disconnected
            .lock()
            .unwrap()
            .push(controller.instance_id.clone());
        if self.disconnect_error.load(Ordering::SeqCst) {
            return Err(Error::io(
                "disconnect failed",
                "synthetic",
                std::io::Error::from(std::io::ErrorKind::PermissionDenied),
            ));
        }
        Ok(())
    }
    async fn handle(&self, controller: &PeerController, request: Request) -> Result<Vec<Reply>> {
        self.calls
            .lock()
            .unwrap()
            .push((controller.instance_id.clone(), request.clone()));
        if self.block.load(Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            self.phase_completed.store(true, Ordering::SeqCst);
        }
        Ok(match request {
            Request::Sync { active } => active
                .into_iter()
                .map(|exec_key| Reply::State {
                    exec_key,
                    state: "unknown".into(),
                    reason: Some("no native custody".into()),
                    worker_task_id: None,
                    observation: None,
                })
                .collect(),
            Request::Submit {
                exec_key,
                agent_id,
                execution_authority,
                ..
            } => {
                if agent_id == "missing" {
                    vec![Reply::Refused {
                        exec_key,
                        reason: "unknown agent".into(),
                    }]
                } else if agent_id == "uncertain" {
                    return Err(Error::other("PRIVATE_COMMIT_UNKNOWN"));
                } else {
                    vec![Reply::Submitted {
                        exec_key,
                        worker_task_id: "task-original".into(),
                        execution_session: execution_authority
                            .then(|| "worker:12345678901234567890123456789012".into()),
                    }]
                }
            }
            Request::Attach {
                exec_key,
                after_seq,
                challenge,
            } => {
                assert_eq!(after_seq, 17);
                vec![
                    Reply::Gap {
                        exec_key: exec_key.clone(),
                    },
                    Reply::State {
                        exec_key,
                        state: "running".into(),
                        reason: None,
                        worker_task_id: Some("task-original".into()),
                        observation: challenge,
                    },
                ]
            }
            Request::Cancel { exec_key } => vec![Reply::CancelAck { exec_key }],
            Request::FinishedAck { .. } => vec![],
        })
    }
    async fn updates(&self, _: &PeerController) -> Result<Vec<Reply>> {
        Ok(vec![])
    }
    async fn shutdown(&self) -> Result<()> {
        self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
        assert!(
            !self.shutdown_panic.load(Ordering::SeqCst),
            "synthetic owner shutdown panic"
        );
        if self.block_shutdown.load(Ordering::SeqCst) {
            self.shutdown_entered.add_permits(1);
            self.shutdown_release.acquire().await.unwrap().forget();
        }
        self.stopped.store(true, Ordering::SeqCst);
        if self.cleanup_error.load(Ordering::SeqCst) {
            Err(Error::invalid_arguments("typed shutdown failure"))
        } else {
            Ok(())
        }
    }
}
struct Fixture {
    _temp: tempfile::TempDir,
    paths: Paths,
    metadata: FileRemoteStore,
    owner: Arc<Owner>,
}
impl Fixture {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(temp.path());
        let metadata = FileRemoteStore::new(paths.clone());
        let owner = Arc::new(Owner {
            id: metadata.peer_id().await.unwrap(),
            calls: Mutex::new(vec![]),
            errors: Mutex::new(vec![]),
            connected: Mutex::new(vec![]),
            disconnected: Mutex::new(vec![]),
            messages: Mutex::new(vec![]),
            outgoing: Mutex::new(vec![]),
            agents: Mutex::new(vec![]),
            acks: Mutex::new(vec![]),
            prepare_error: AtomicBool::new(false),
            block: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            stopped: AtomicBool::new(false),
            shutdown_calls: AtomicUsize::new(0),
            cleanup: Mutex::new(vec![]),
            admissions: Mutex::new(vec![]),
            cleanup_error: AtomicBool::new(false),
            disconnect_error: AtomicBool::new(false),
            disconnect_panic: AtomicBool::new(false),
            shutdown_panic: AtomicBool::new(false),
            connect_error: AtomicBool::new(false),
            phase_completed: AtomicBool::new(false),
            block_shutdown: AtomicBool::new(false),
            shutdown_entered: Semaphore::new(0),
            shutdown_release: Semaphore::new(0),
        });
        Self {
            _temp: temp,
            paths,
            metadata,
            owner,
        }
    }
    async fn prepare(&self, addr: &str) -> Result<NativePeerRuntime> {
        NativePeerRuntime::prepare_with_worker(
            self.owner.clone(),
            Box::new(Issuer),
            self.metadata.clone(),
            self.paths.remotes_dir().join("_listener.json"),
            addr,
        )
        .await
    }
    async fn start(&self) -> NativePeerRuntime {
        let mut runtime = self.prepare("127.0.0.1:0").await.unwrap();
        runtime.start();
        runtime
    }
}
async fn recv(peer: &mut BufReader<TcpStream>) -> Option<Frame> {
    let began = std::time::Instant::now();
    let frame = tokio::time::timeout(HANG_LIMIT, read_frame(peer))
        .await
        .unwrap()
        .unwrap();
    assert!(
        frame.is_some() || began.elapsed() < CLOSE_LIMIT,
        "closed only after {:?}",
        began.elapsed()
    );
    frame
}
async fn send(peer: &mut BufReader<TcpStream>, frame: Frame) {
    write_frame(peer.get_mut(), &frame).await.unwrap();
}
async fn hello(
    addr: std::net::SocketAddr,
    id: &str,
    name: &str,
    native: bool,
) -> BufReader<TcpStream> {
    let mut peer = BufReader::new(TcpStream::connect(addr).await.unwrap());
    send(
        &mut peer,
        Frame::Hello {
            proto: PROTOCOL,
            instance_id: id.into(),
            name: name.into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: native.then_some(1),
        },
    )
    .await;
    peer
}
async fn connect(runtime: &NativePeerRuntime, native: bool) -> BufReader<TcpStream> {
    let mut peer = hello(
        runtime.listen_addr().unwrap(),
        "original-controller",
        "controller",
        native,
    )
    .await;
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::Welcome { execution_authority, .. }) if execution_authority == native.then_some(1))
    );
    assert!(matches!(recv(&mut peer).await, Some(Frame::Agents { .. })));
    send(&mut peer, Frame::Sync { active: vec![] }).await;
    assert!(matches!(recv(&mut peer).await, Some(Frame::SyncState { items }) if items.is_empty()));
    peer
}
fn submit(key: &str, agent: &str) -> Frame {
    Frame::Submit {
        exec_key: key.into(),
        agent_id: agent.into(),
        from: "original-from".into(),
        prompt: "prompt".into(),
        title: "title".into(),
        priority: 2,
        review_criteria: vec![],
        goal_id: Some("goal-original".into()),
        execution_authority: Some(1),
    }
}
#[tokio::test]
async fn native_listener_dispatches_original_operations_and_messages() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut peer = connect(&runtime, true).await;
    // Exact UTF-8 bytes, including historical controls, are not normalized.
    let key = "key\né";
    send(&mut peer, submit(key, "agent-local")).await;
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::Submitted { exec_key, worker_task_id, execution_session: Some(_) }) if exec_key == key && worker_task_id == "task-original")
    );
    let observation = orch_peer::protocol::ExecutionObservation {
        session: "worker:12345678901234567890123456789012".into(),
        nonce: "12345678901234567890123456789012".into(),
    };
    send(
        &mut peer,
        Frame::Attach {
            exec_key: key.into(),
            after_seq: 17,
            authority_challenge: Some(observation.clone()),
        },
    )
    .await;
    assert!(matches!(recv(&mut peer).await, Some(Frame::Gap { exec_key }) if exec_key == key));
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::SyncState { items }) if items[0].execution_observation == Some(observation))
    );
    send(
        &mut peer,
        Frame::Cancel {
            exec_key: key.into(),
        },
    )
    .await;
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::CancelAck { exec_key }) if exec_key == key)
    );
    send(
        &mut peer,
        Frame::FinishedAck {
            exec_key: key.into(),
        },
    )
    .await;
    send(
        &mut peer,
        Frame::Msg {
            id: "msg-original".into(),
            from: "sender".into(),
            to: "local".into(),
            subject: "subject".into(),
            body: "body".into(),
            reply_to: Some("parent".into()),
        },
    )
    .await;
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::MsgAck { id, reason: None }) if id == "msg-original")
    );
    send(
        &mut peer,
        Frame::MsgAck {
            id: "outgoing-original".into(),
            reason: None,
        },
    )
    .await;
    send(&mut peer, Frame::Ping).await;
    assert!(matches!(recv(&mut peer).await, Some(Frame::Pong)));
    let calls = f.owner.calls.lock().unwrap().clone();
    assert!(calls.iter().all(|(id, _)| id == "original-controller"));
    assert!(
        matches!(&calls[1].1, Request::Submit { exec_key, from, goal_id: Some(goal), .. } if exec_key == key && from == "original-from" && goal == "goal-original")
    );
    assert!(matches!(&calls[4].1, Request::FinishedAck { exec_key } if exec_key == key));
    assert_eq!(f.owner.messages.lock().unwrap()[0].0, "controller");
    assert_eq!(
        f.owner.messages.lock().unwrap()[0].1.reply_to.as_deref(),
        Some("parent")
    );
    assert_eq!(f.owner.acks.lock().unwrap()[0].1, "outgoing-original");
    runtime.shutdown().await;
    assert!(f.owner.stopped.load(Ordering::SeqCst));
    assert_eq!(
        *f.owner.disconnected.lock().unwrap(),
        vec!["original-controller"]
    );
    assert!(!f.paths.remotes_dir().join("_listener.json").exists());
}
#[tokio::test]
async fn native_worker_refusal_unknown_and_legacy_negotiation_remain_distinct() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut peer = connect(&runtime, false).await;
    send(&mut peer, submit("legacy", "agent-local")).await;
    assert!(matches!(
        recv(&mut peer).await,
        Some(Frame::Submitted {
            execution_session: None,
            ..
        })
    ));
    send(&mut peer, submit("refused", "missing")).await;
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::Rejected { exec_key, reason }) if exec_key == "refused" && reason == "unknown agent")
    );
    send(
        &mut peer,
        Frame::Sync {
            active: vec!["absent".into()],
        },
    )
    .await;
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::SyncState { items }) if items[0].state == "unknown" && items[0].outcome.is_none())
    );
    send(&mut peer, submit("uncertain", "uncertain")).await;
    assert!(
        recv(&mut peer).await.is_none(),
        "uncertain commit must not fabricate a rejection or Submitted"
    );
    assert!(
        f.owner
            .errors
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.contains("PRIVATE_COMMIT_UNKNOWN"))
    );
    runtime.shutdown().await;
}
#[tokio::test]
async fn failed_worker_preparation_never_binds_or_dispatches() {
    let f = Fixture::new().await;
    f.owner.prepare_error.store(true, Ordering::SeqCst);
    // An occupied address makes a premature bind distinguishable from the
    // owner's preparation refusal, without racing another test for a port.
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let result = f.prepare(&occupied.local_addr().unwrap().to_string()).await;
    assert!(matches!(result, Err(error) if error.to_string().contains("prepare refused")));
    assert!(f.owner.calls.lock().unwrap().is_empty());
    assert!(!f.paths.remotes_dir().join("_listener.json").exists());
}
#[tokio::test]
async fn native_admission_preserves_collision_busy_and_sync_first_refusals() {
    let f = Fixture::new().await;
    f.metadata
        .add(RemoteConfig {
            alias: "collision".into(),
            addr: "127.0.0.1:9".into(),
            added_at: "now".into(),
        })
        .await
        .unwrap();
    let runtime = f.start().await;
    let mut collision = hello(
        runtime.listen_addr().unwrap(),
        "collision-id",
        "collision",
        true,
    )
    .await;
    assert!(matches!(
        recv(&mut collision).await,
        Some(Frame::Error { .. })
    ));
    assert!(recv(&mut collision).await.is_none());
    assert!(f.owner.connected.lock().unwrap().is_empty());
    assert!(f.owner.admissions.lock().unwrap().is_empty());
    let mut peer = connect(&runtime, true).await;
    let mut rival = hello(
        runtime.listen_addr().unwrap(),
        "other-controller",
        "other",
        true,
    )
    .await;
    assert!(matches!(recv(&mut rival).await, Some(Frame::Busy { .. })));
    // Same identity replaces the old session; its old socket cannot submit.
    let mut replacement = connect(&runtime, true).await;
    assert!(recv(&mut peer).await.is_none());
    {
        let admissions = f.owner.admissions.lock().unwrap();
        assert!(!admissions[0].is_open());
        assert!(admissions[1].is_open());
        assert!(f.owner.disconnected.lock().unwrap().is_empty());
    }
    send(&mut replacement, Frame::Ping).await;
    assert!(matches!(recv(&mut replacement).await, Some(Frame::Pong)));
    runtime.shutdown().await;

    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut unsynced = hello(
        runtime.listen_addr().unwrap(),
        "controller-two",
        "controller",
        false,
    )
    .await;
    assert!(matches!(
        recv(&mut unsynced).await,
        Some(Frame::Welcome { .. })
    ));
    assert!(matches!(
        recv(&mut unsynced).await,
        Some(Frame::Agents { .. })
    ));
    let before = f.owner.calls.lock().unwrap().len();
    send(&mut unsynced, submit("not-admitted", "local")).await;
    assert!(
        matches!(recv(&mut unsynced).await, Some(Frame::Error { msg }) if msg == "expected sync")
    );
    assert!(recv(&mut unsynced).await.is_none());
    assert_eq!(f.owner.calls.lock().unwrap().len(), before);
    runtime.shutdown().await;
}
#[tokio::test]
async fn shutdown_joins_native_phase_before_owner_shutdown_or_metadata_cleanup() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut peer = connect(&runtime, true).await;
    f.owner.block.store(true, Ordering::SeqCst);
    send(&mut peer, submit("retained", "local")).await;
    tokio::time::timeout(HANG_LIMIT, f.owner.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let mut shutdown = tokio::spawn(runtime.shutdown());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut shutdown)
            .await
            .is_err()
    );
    assert!(!f.owner.stopped.load(Ordering::SeqCst));
    assert!(f.paths.remotes_dir().join("_listener.json").exists());
    f.owner.release.add_permits(1);
    tokio::time::timeout(HANG_LIMIT, shutdown)
        .await
        .unwrap()
        .unwrap();
    assert!(f.owner.stopped.load(Ordering::SeqCst));
    assert!(!f.paths.remotes_dir().join("_listener.json").exists());
}
#[tokio::test]
async fn unknown_commit_closes_without_positive_ack_or_error_disclosure() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut peer = connect(&runtime, true).await;
    send(&mut peer, submit("uncertain-original", "uncertain")).await;
    // No Submitted, Rejected, Finished or CancelAck may be invented for an
    // unknown owner result. A reconnect is not an implicit resubmission.
    assert!(recv(&mut peer).await.is_none());
    let count = f.owner.calls.lock().unwrap().len();
    let mut peer = connect(&runtime, true).await;
    send(&mut peer, Frame::Ping).await;
    assert!(matches!(recv(&mut peer).await, Some(Frame::Pong)));
    assert_eq!(f.owner.calls.lock().unwrap().len(), count + 1); // Sync only.
    assert!(
        f.owner
            .errors
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.contains("PRIVATE_COMMIT_UNKNOWN"))
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn native_snapshots_and_message_delivery_use_owner_ports_only() {
    let f = Fixture::new().await;
    let mut agent = orch_core::test_support::make_agent();
    agent.config.command = Some("PRIVATE_COMMAND".into());
    f.owner.agents.lock().unwrap().push(agent.clone());
    f.owner.outgoing.lock().unwrap().push(Message {
        id: "outgoing".into(),
        channel: orch_domain::MessageChannel::Direct,
        from_agent_id: "sender".into(),
        to_agent_id: Some("recipient@controller".into()),
        subject: "subject".into(),
        body: "body".into(),
        reply_to: None,
        created_at: "now".into(),
        expires_at: None,
        status: orch_domain::MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
    });
    let runtime = f.start().await;
    let mut peer = hello(
        runtime.listen_addr().unwrap(),
        "controller-original",
        "controller",
        false,
    )
    .await;
    let welcome = recv(&mut peer).await.unwrap();
    assert!(
        !serde_json::to_string(&welcome)
            .unwrap()
            .contains("PRIVATE_COMMAND")
    );
    assert!(matches!(welcome, Frame::Welcome { agents, .. } if agents[0].id == agent.id));
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::Agents { agents }) if agents[0].id == agent.id)
    );
    send(&mut peer, Frame::Sync { active: vec![] }).await;
    assert!(matches!(
        recv(&mut peer).await,
        Some(Frame::SyncState { .. })
    ));
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::Msg { id, to, .. }) if id == "outgoing" && to == "recipient")
    );
    send(
        &mut peer,
        Frame::MsgAck {
            id: "outgoing".into(),
            reason: None,
        },
    )
    .await;
    send(
        &mut peer,
        Frame::Msg {
            id: "uncertain".into(),
            from: "sender".into(),
            to: "local".into(),
            subject: "s".into(),
            body: "b".into(),
            reply_to: None,
        },
    )
    .await;
    send(&mut peer, Frame::Ping).await;
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::Pong)),
        "unknown ingest must emit no ack"
    );
    assert!(f.owner.outgoing.lock().unwrap().is_empty());
    runtime.shutdown().await;
    // Execution state never creates a legacy task/run/state store.
    assert!(!f.paths.tasks_dir().exists());
    assert!(!f.paths.runs_dir().exists());
}

#[tokio::test]
async fn mismatched_metadata_identity_is_refused_before_binding() {
    let f = Fixture::new().await;
    let other = Fixture::new().await;
    let result = NativePeerRuntime::prepare_with_worker(
        f.owner.clone(),
        Box::new(Issuer),
        other.metadata.clone(),
        other.paths.remotes_dir().join("_listener.json"),
        "127.0.0.1:0",
    )
    .await;
    assert!(matches!(result, Err(error) if error.to_string().contains("identity mismatch")));
    assert!(f.owner.connected.lock().unwrap().is_empty());
    assert!(!other.paths.remotes_dir().join("_listener.json").exists());
}

#[tokio::test]
async fn direct_drop_revokes_and_drains_native_owner() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut peer = connect(&runtime, true).await;
    drop(runtime);
    assert!(!f.owner.admissions.lock().unwrap()[0].is_open());
    assert!(recv(&mut peer).await.is_none());
    tokio::time::timeout(HANG_LIMIT, async {
        while !f.owner.stopped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("transport Drop must retain owner cleanup");
    assert_eq!(
        *f.owner.disconnected.lock().unwrap(),
        vec!["original-controller"]
    );
}

#[tokio::test]
async fn cancelled_shutdown_retains_admitted_phase_and_revocation() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut peer = connect(&runtime, true).await;
    f.owner.block.store(true, Ordering::SeqCst);
    send(&mut peer, submit("pending", "local")).await;
    tokio::time::timeout(HANG_LIMIT, f.owner.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let mut shutdown = tokio::spawn(runtime.shutdown());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut shutdown)
            .await
            .is_err()
    );
    shutdown.abort();
    assert!(shutdown.await.unwrap_err().is_cancelled());
    assert!(!f.owner.admissions.lock().unwrap()[0].is_open());
    f.owner.release.add_permits(1);
    tokio::time::timeout(HANG_LIMIT, async {
        while !f.owner.stopped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled shutdown must retain owner cleanup");
    assert_eq!(
        *f.owner.disconnected.lock().unwrap(),
        vec!["original-controller"]
    );
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    assert!(cleanup.drain().await.is_empty());
    assert!(!f.paths.remotes_dir().join("_listener.json").exists());
}

#[tokio::test]
async fn direct_drop_during_phase_revokes_immediately_without_aborting_write() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let mut peer = connect(&runtime, true).await;
    f.owner.block.store(true, Ordering::SeqCst);
    send(&mut peer, submit("pending", "local")).await;
    tokio::time::timeout(HANG_LIMIT, f.owner.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    drop(runtime);
    assert!(!f.owner.admissions.lock().unwrap()[0].is_open());
    assert!(!f.owner.phase_completed.load(Ordering::SeqCst));
    assert!(!f.owner.stopped.load(Ordering::SeqCst));
    assert!(f.paths.remotes_dir().join("_listener.json").exists());
    f.owner.release.add_permits(1);
    assert!(
        tokio::time::timeout(HANG_LIMIT, cleanup.drain())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(f.owner.phase_completed.load(Ordering::SeqCst));
    assert!(f.owner.stopped.load(Ordering::SeqCst));
    assert_eq!(f.owner.disconnected.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn normal_disconnect_revokes_only_its_session() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let peer = connect(&runtime, true).await;
    let original = f.owner.admissions.lock().unwrap()[0].clone();
    drop(peer);
    tokio::time::timeout(HANG_LIMIT, async {
        while f.owner.disconnected.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!original.is_open());
    assert!(!f.owner.stopped.load(Ordering::SeqCst));
    let mut replacement = connect(&runtime, true).await;
    assert!(f.owner.admissions.lock().unwrap()[1].is_open());
    send(&mut replacement, submit("replacement", "local")).await;
    assert!(matches!(
        recv(&mut replacement).await,
        Some(Frame::Submitted { .. })
    ));
    runtime.shutdown().await;
}

#[tokio::test]
async fn refused_admission_revokes_exposed_capability() {
    let f = Fixture::new().await;
    f.owner.connect_error.store(true, Ordering::SeqCst);
    let runtime = f.start().await;
    let mut peer = hello(
        runtime.listen_addr().unwrap(),
        "original-controller",
        "controller",
        true,
    )
    .await;
    assert!(recv(&mut peer).await.is_none());
    assert!(!f.owner.admissions.lock().unwrap()[0].is_open());
    assert!(f.owner.calls.lock().unwrap().is_empty());
    runtime.shutdown().await;
}

#[tokio::test]
async fn cancelled_and_concurrent_cleanup_retain_all_typed_failures() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let _peer = connect(&runtime, true).await;
    f.owner.disconnect_error.store(true, Ordering::SeqCst);
    f.owner.cleanup_error.store(true, Ordering::SeqCst);
    f.owner.block_shutdown.store(true, Ordering::SeqCst);
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    let shutdown = tokio::spawn(runtime.shutdown());
    tokio::time::timeout(HANG_LIMIT, f.owner.shutdown_entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    // The disconnect failure is already completed; owner shutdown is pending.
    shutdown.abort();
    assert!(shutdown.await.unwrap_err().is_cancelled());
    let mut cancelled = Box::pin(cleanup.drain());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut cancelled)
            .await
            .is_err()
    );
    drop(cancelled);
    f.owner.shutdown_release.add_permits(1);
    let (first, second) = tokio::time::timeout(HANG_LIMIT, async {
        tokio::join!(cleanup.drain(), cleanup.drain())
    })
    .await
    .unwrap();
    assert_eq!(first.len(), 2);
    assert!(
        matches!(&*first[0], PeerWorkerCleanupFailure::Operation(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::PermissionDenied)
    );
    assert!(matches!(
        &*first[1],
        PeerWorkerCleanupFailure::Operation(Error::Domain(
            orch_domain::DomainError::InvalidArguments(_)
        ))
    ));
    let repeated = cleanup.drain().await;
    assert!(Arc::ptr_eq(&first[0], &second[0]));
    assert!(Arc::ptr_eq(&first[1], &repeated[1]));
    assert_eq!(f.owner.disconnected.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn cleanup_retains_typed_join_failure() {
    let task: tokio::task::JoinHandle<Vec<PeerWorkerCleanupFailure>> = tokio::spawn(async {
        panic!("synthetic transport panic");
    });
    let cleanup = PeerWorkerCleanup::new(task);
    let errors = cleanup.drain().await;
    assert!(matches!(&*errors[0], PeerWorkerCleanupFailure::Join(error) if error.is_panic()));
    assert!(Arc::ptr_eq(&errors[0], &cleanup.drain().await[0]));
}

#[tokio::test]
async fn metadata_cleanup_failures_remain_typed_with_owner_failures() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let _peer = connect(&runtime, true).await;
    f.owner.disconnect_error.store(true, Ordering::SeqCst);
    f.owner.cleanup_error.store(true, Ordering::SeqCst);
    let status = f.paths.remotes_dir().join("_listener.json");
    tokio::fs::remove_file(&status).await.unwrap();
    tokio::fs::create_dir(&status).await.unwrap();
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    drop(runtime);
    let errors = tokio::time::timeout(HANG_LIMIT, cleanup.drain())
        .await
        .unwrap();
    assert_eq!(errors.len(), 4);
    assert_eq!(
        errors
            .iter()
            .filter(|error| matches!(
                &***error,
                PeerWorkerCleanupFailure::Operation(Error::Io { .. })
            ))
            .count(),
        3
    );
    assert!(matches!(
        &*errors[2],
        PeerWorkerCleanupFailure::Operation(Error::Domain(
            orch_domain::DomainError::InvalidArguments(_)
        ))
    ));
}

#[tokio::test]
async fn native_session_cleanup_join_failure_is_retained_by_owner() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let _peer = connect(&runtime, true).await;
    f.owner.disconnect_panic.store(true, Ordering::SeqCst);
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    drop(runtime);
    assert!(!f.owner.admissions.lock().unwrap()[0].is_open());
    let errors = tokio::time::timeout(HANG_LIMIT, cleanup.drain())
        .await
        .unwrap();
    assert_eq!(errors.len(), 1);
    assert!(matches!(&*errors[0], PeerWorkerCleanupFailure::Join(error) if error.is_panic()));
    assert!(f.owner.stopped.load(Ordering::SeqCst));
    assert!(Arc::ptr_eq(&errors[0], &cleanup.drain().await[0]));
}

#[tokio::test]
async fn prepared_shutdown_drains_owner_once_and_retains_typed_error() {
    let f = Fixture::new().await;
    f.owner.cleanup_error.store(true, Ordering::SeqCst);
    let runtime = f.prepare("127.0.0.1:0").await.unwrap();
    runtime.shutdown().await;
    assert!(f.owner.stopped.load(Ordering::SeqCst));
    assert_eq!(f.owner.shutdown_calls.load(Ordering::SeqCst), 1);
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    let errors = cleanup.drain().await;
    assert_eq!(errors.len(), 1);
    assert!(matches!(
        &*errors[0],
        PeerWorkerCleanupFailure::Operation(Error::Domain(
            orch_domain::DomainError::InvalidArguments(_)
        ))
    ));
    assert!(Arc::ptr_eq(&errors[0], &cleanup.drain().await[0]));
    assert_eq!(f.owner.shutdown_calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.owner.errors.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn prepared_drop_retains_owner_cleanup_without_accepting() {
    let f = Fixture::new().await;
    let runtime = f.prepare("127.0.0.1:0").await.unwrap();
    let addr = runtime.listen_addr().unwrap();
    drop(runtime);
    tokio::time::timeout(HANG_LIMIT, async {
        while !f.owner.stopped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("prepared Drop must drain owner");
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    assert!(cleanup.drain().await.is_empty());
    assert_eq!(f.owner.shutdown_calls.load(Ordering::SeqCst), 1);
    assert!(f.owner.connected.lock().unwrap().is_empty());
    assert!(TcpStream::connect(addr).await.is_err());
    assert!(!f.paths.remotes_dir().join("_listener.json").exists());
}

#[tokio::test]
async fn prepared_cancelled_shutdown_retains_pending_owner_and_errors() {
    let f = Fixture::new().await;
    f.owner.block_shutdown.store(true, Ordering::SeqCst);
    f.owner.cleanup_error.store(true, Ordering::SeqCst);
    let runtime = f.prepare("127.0.0.1:0").await.unwrap();
    let shutdown = tokio::spawn(runtime.shutdown());
    tokio::time::timeout(HANG_LIMIT, f.owner.shutdown_entered.acquire())
        .await
        .expect("prepared shutdown must reach owner")
        .unwrap()
        .forget();
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    shutdown.abort();
    assert!(shutdown.await.unwrap_err().is_cancelled());
    let mut drain = Box::pin(cleanup.drain());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut drain)
            .await
            .is_err()
    );
    drop(drain);
    f.owner.shutdown_release.add_permits(1);
    let (first, second) = tokio::time::timeout(HANG_LIMIT, async {
        tokio::join!(cleanup.drain(), cleanup.drain())
    })
    .await
    .unwrap();
    assert_eq!(first.len(), 1);
    assert!(matches!(
        &*first[0],
        PeerWorkerCleanupFailure::Operation(Error::Domain(
            orch_domain::DomainError::InvalidArguments(_)
        ))
    ));
    assert!(Arc::ptr_eq(&first[0], &second[0]));
    assert!(Arc::ptr_eq(&first[0], &cleanup.drain().await[0]));
    assert_eq!(f.owner.shutdown_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn started_shutdown_is_exactly_once_after_repeated_start() {
    let f = Fixture::new().await;
    let mut runtime = f.start().await;
    runtime.start();
    let _peer = connect(&runtime, true).await;
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    runtime.shutdown().await;
    assert!(cleanup.drain().await.is_empty());
    assert_eq!(f.owner.cleanup.lock().unwrap().len(), 1);
    assert_eq!(f.owner.shutdown_calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.owner.disconnected.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn old_departure_and_cleanup_cannot_replace_new_listener_status() {
    let f = Fixture::new().await;
    let old = f.start().await;
    let mut peer = connect(&old, true).await;
    f.owner.block.store(true, Ordering::SeqCst);
    send(&mut peer, submit("pending-status", "local")).await;
    f.owner.entered.acquire().await.unwrap().forget();
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    drop(old);
    let replacement = f.start().await;
    // Handshake waits for initialize/publication before returning Welcome.
    f.owner.block.store(false, Ordering::SeqCst);
    let _new_peer = connect(&replacement, true).await;
    let path = f.paths.remotes_dir().join("_listener.json");
    let published = tokio::fs::read(&path).await.unwrap();
    f.owner.release.add_permits(1);
    assert!(
        tokio::time::timeout(HANG_LIMIT, cleanup.drain())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(tokio::fs::read(&path).await.unwrap(), published);
    replacement.shutdown().await;
    assert!(!path.exists());
}

#[tokio::test]
async fn bind_failure_after_worker_prepare_still_retains_cleanup() {
    let f = Fixture::new().await;
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let result = f.prepare(&occupied.local_addr().unwrap().to_string()).await;
    assert!(result.is_err());
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    assert!(
        tokio::time::timeout(HANG_LIMIT, cleanup.drain())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(f.owner.shutdown_calls.load(Ordering::SeqCst), 1);
    assert!(f.owner.connected.lock().unwrap().is_empty());
}

#[tokio::test]
async fn owner_shutdown_panic_retains_join_but_not_task_local_errors() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    let _peer = connect(&runtime, true).await;
    f.owner.disconnect_error.store(true, Ordering::SeqCst);
    f.owner.shutdown_panic.store(true, Ordering::SeqCst);
    let cleanup = f.owner.cleanup.lock().unwrap()[0].clone();
    drop(runtime);
    let errors = tokio::time::timeout(HANG_LIMIT, cleanup.drain())
        .await
        .unwrap();
    // The completed disconnect error was local to the now-unwound task.
    // This documents the callback-panic limit, not an all-errors promise.
    assert_eq!(f.owner.disconnected.lock().unwrap().len(), 1);
    assert_eq!(f.owner.shutdown_calls.load(Ordering::SeqCst), 1);
    assert_eq!(errors.len(), 1);
    assert!(matches!(&*errors[0], PeerWorkerCleanupFailure::Join(error) if error.is_panic()));
    assert!(Arc::ptr_eq(&errors[0], &cleanup.drain().await[0]));
}
