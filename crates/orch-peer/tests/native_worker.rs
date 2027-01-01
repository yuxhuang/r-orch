//! Synthetic owners exercise the real shared listener without a file engine.
use async_trait::async_trait;
use orch_core::error::{Error, Result};
use orch_core::store::leases::restart::{PeerAuthority, PeerLink};
use orch_domain::{Agent, Message, RemoteConfig, RemoteStatus};
use orch_engine::peer_facade::{
    LinkTicket, PeerController, PeerFacade, PeerStartup, PeerWorker, PeerWorkerAdmission,
    PeerWorkerCleanup, PeerWorkerCleanupFailure, PeerWorkerReply as Reply,
    PeerWorkerRequest as Request,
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
    remotes: Mutex<Vec<RemoteConfig>>,
    pause_poll: AtomicBool,
    poll_entered: Semaphore,
    poll_release: Semaphore,
    poll_refusal: AtomicBool,
    poll_refused: Semaphore,
    outbox_refusal: AtomicBool,
    outbox_refused: Semaphore,
    ack_refusal: AtomicBool,
    ack_refused: Semaphore,
    ack_hold: AtomicBool,
    ack_held: Semaphore,
    ack_release: Semaphore,
    ack_unknown: AtomicBool,
    ack_refusal_delay: AtomicUsize,
    durable_mail: Option<Arc<dyn PeerFacade>>,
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
        Ok(self.remotes.lock().unwrap().clone())
    }
    fn link_numbers(&self) -> std::collections::BTreeMap<String, u64> {
        Default::default()
    }
    fn link_begin(&self, _: &RemoteConfig, _: u64) -> Option<LinkTicket> {
        Some(LinkTicket::default())
    }
    fn link_ready(&self, _: &LinkTicket, _: &RemoteStatus) {}
    fn link_unsaved(&self, _: &LinkTicket) {}
    fn link_gone(&self, _: &LinkTicket) {}
    fn stop_acknowledged(&self, _: &str, _: &str) {}
    async fn local_agents(&self) -> Result<Vec<Agent>> {
        if self.pause_poll.swap(false, Ordering::SeqCst) {
            self.poll_entered.add_permits(1);
            self.poll_release.acquire().await.unwrap().forget();
        }
        if self.poll_refusal.load(Ordering::SeqCst) {
            self.poll_refused.add_permits(1);
            return Err(Error::other("overloaded"));
        }
        Ok(self.agents.lock().unwrap().clone())
    }
    async fn read_status(&self, _: &str) -> Result<Option<RemoteStatus>> {
        Ok(None)
    }
    async fn publish_status(&self, _: &RemoteConfig, _: &RemoteStatus) -> Result<bool> {
        Ok(true)
    }
    fn offline(&self, _: &str) {}
    fn now_ms(&self) -> i64 {
        0
    }
    fn report_error(&self, error: &str, _: &str) {
        self.errors.lock().unwrap().push(error.into());
    }
    async fn outbox(&self, alias: &str) -> Result<Vec<Message>> {
        if self.outbox_refusal.load(Ordering::SeqCst) {
            self.outbox_refused.add_permits(1);
            return Err(Error::other("overloaded"));
        }
        if let Some(mail) = &self.durable_mail {
            return mail.outbox(alias).await;
        }
        Ok(self.outgoing.lock().unwrap().clone())
    }
    async fn ingest(&self, alias: &str, message: Message) -> Result<Option<Option<String>>> {
        let id = message.id.clone();
        self.messages.lock().unwrap().push((alias.into(), message));
        Ok(if id == "uncertain" { None } else { Some(None) })
    }
    async fn acknowledge_message(&self, alias: &str, id: &str, reason: Option<&str>) -> Result<()> {
        if self.ack_hold.load(Ordering::SeqCst) {
            self.ack_held.add_permits(1);
            self.ack_release
                .acquire()
                .await
                .expect("ack release semaphore stays open")
                .forget();
        }
        if self.ack_unknown.load(Ordering::SeqCst) {
            return Err(Error::other("overloaded"));
        }
        if self.ack_refusal.load(Ordering::SeqCst) {
            let delay = self.ack_refusal_delay.load(Ordering::SeqCst);
            if delay != 0 {
                tokio::time::sleep(Duration::from_millis(delay as u64)).await;
            }
            self.ack_refused.add_permits(1);
            return Err(Error::Io {
                context: "peer acknowledgement refused before start".into(),
                path: None,
                source: std::io::ErrorKind::WouldBlock.into(),
            });
        }
        if let Some(mail) = &self.durable_mail {
            mail.acknowledge_message(alias, id, reason).await?;
        } else {
            self.outgoing
                .lock()
                .unwrap()
                .retain(|message| message.id != id);
        }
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
            remotes: Mutex::new(vec![]),
            pause_poll: AtomicBool::new(false),
            poll_entered: Semaphore::new(0),
            poll_release: Semaphore::new(0),
            poll_refusal: AtomicBool::new(false),
            poll_refused: Semaphore::new(0),
            outbox_refusal: AtomicBool::new(false),
            outbox_refused: Semaphore::new(0),
            ack_refusal: AtomicBool::new(false),
            ack_refused: Semaphore::new(0),
            ack_hold: AtomicBool::new(false),
            ack_held: Semaphore::new(0),
            ack_release: Semaphore::new(0),
            ack_unknown: AtomicBool::new(false),
            ack_refusal_delay: AtomicUsize::new(0),
            durable_mail: None,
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
async fn live_listener_tracks_bound_port_controller_replacement_disconnect_and_stop() {
    let f = Fixture::new().await;
    let mut runtime = f
        .prepare("127.0.0.1:0")
        .await
        .expect("bind a loopback listener");
    let mut observation = runtime
        .listener_observation()
        .expect("listener observation");
    let bound = runtime.listen_addr().expect("bound address");
    assert_ne!(bound.port(), 0);
    assert_eq!(
        observation.borrow().as_ref().expect("bound listener").bound,
        bound
    );
    assert_eq!(
        observation
            .borrow()
            .as_ref()
            .expect("bound listener")
            .controller,
        None
    );
    runtime.start();

    let mut first = hello(bound, "original-controller", "first", true).await;
    assert!(matches!(
        recv(&mut first).await,
        Some(Frame::Welcome { .. })
    ));
    assert!(matches!(recv(&mut first).await, Some(Frame::Agents { .. })));
    assert_eq!(
        observation
            .borrow()
            .as_ref()
            .and_then(|live| live.controller.as_deref()),
        Some("first")
    );

    let mut refused = hello(bound, "other-controller", "other", true).await;
    assert!(
        matches!(recv(&mut refused).await, Some(Frame::Busy { controller }) if controller == "first")
    );
    assert_eq!(
        observation
            .borrow()
            .as_ref()
            .and_then(|live| live.controller.as_deref()),
        Some("first")
    );

    // Quotes and backslashes are valid and each costs two bytes when encoded.
    let longest = "\"\\".repeat(32);
    let mut replacement = hello(bound, "original-controller", &longest, true).await;
    assert!(matches!(
        recv(&mut replacement).await,
        Some(Frame::Welcome { .. })
    ));
    assert!(matches!(
        recv(&mut replacement).await,
        Some(Frame::Agents { .. })
    ));
    assert!(recv(&mut first).await.is_none());
    // The replacement's Sync also crosses the session lock used by departure.
    send(&mut replacement, Frame::Sync { active: vec![] }).await;
    assert!(matches!(
        recv(&mut replacement).await,
        Some(Frame::SyncState { .. })
    ));
    assert_eq!(
        observation
            .borrow()
            .as_ref()
            .and_then(|live| live.controller.as_deref()),
        Some(longest.as_str())
    );

    drop(replacement);
    let disconnected = tokio::time::timeout(
        HANG_LIMIT,
        observation.wait_for(|live| live.as_ref().is_some_and(|live| live.controller.is_none())),
    )
    .await
    .expect("disconnect clears the live controller")
    .expect("listener is still held");
    assert_eq!(disconnected.as_ref().expect("still bound").bound, bound);
    drop(disconnected);

    let _current = connect(&runtime, true).await;
    runtime.shutdown().await;
    assert!(observation.borrow().is_none(), "stop clears both fields");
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
    f.owner
        .outgoing
        .lock()
        .unwrap()
        .push(refusal_message("outgoing-original"));
    expect_mail(&mut peer, "outgoing-original").await;
    send_ack(&mut peer, "outgoing-original", None).await;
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

/// Use the same service fault fixture behind both native TCP session loops.
async fn refusal_peer(f: &Fixture, outbound: bool) -> (NativePeerRuntime, BufReader<TcpStream>) {
    if !outbound {
        let runtime = f.start().await;
        let peer = connect(&runtime, true).await;
        return (runtime, peer);
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    f.owner.remotes.lock().unwrap().push(RemoteConfig {
        alias: "controller".into(),
        addr: listener.local_addr().unwrap().to_string(),
        added_at: "now".into(),
    });
    let mut runtime = NativePeerRuntime::prepare(f.owner.clone(), Box::new(Issuer))
        .await
        .unwrap();
    runtime.start();
    let (socket, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = BufReader::new(socket);
    assert!(matches!(recv(&mut peer).await, Some(Frame::Hello { .. })));
    send(
        &mut peer,
        Frame::Welcome {
            proto: PROTOCOL,
            instance_id: "synthetic-worker".into(),
            name: "worker".into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: None,
        },
    )
    .await;
    assert!(matches!(recv(&mut peer).await, Some(Frame::Sync { .. })));
    assert!(matches!(recv(&mut peer).await, Some(Frame::Ping)));
    send(&mut peer, Frame::SyncState { items: vec![] }).await;
    send(&mut peer, Frame::Pong).await;
    (runtime, peer)
}

fn refusal_message(id: &str) -> Message {
    Message {
        id: id.into(),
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
    }
}

async fn refused(semaphore: &Semaphore) {
    tokio::time::timeout(Duration::from_secs(4), semaphore.acquire())
        .await
        .expect("refused operation reached")
        .unwrap()
        .forget();
}

async fn heartbeat(peer: &mut BufReader<TcpStream>) {
    send(peer, Frame::Ping).await;
    loop {
        match recv(peer).await {
            Some(Frame::Ping) => send(peer, Frame::Pong).await,
            Some(Frame::Pong) => break,
            other => panic!("expected heartbeat without an outbox batch, got {other:?}"),
        }
    }
}

async fn native_refusals_recover_on_the_same_socket(outbound: bool) {
    let f = Fixture::new().await;
    f.owner.outbox_refusal.store(true, Ordering::SeqCst);
    let (runtime, mut peer) = refusal_peer(&f, outbound).await;
    refused(&f.owner.outbox_refused).await;

    f.owner.poll_refusal.store(true, Ordering::SeqCst);
    let agent = orch_core::test_support::make_agent();
    f.owner.agents.lock().unwrap().push(agent.clone());
    f.owner
        .outgoing
        .lock()
        .unwrap()
        .push(refusal_message("first"));
    refused(&f.owner.poll_refused).await;
    heartbeat(&mut peer).await;

    f.owner.poll_refusal.store(false, Ordering::SeqCst);
    f.owner.outbox_refusal.store(false, Ordering::SeqCst);
    assert!(
        matches!(recv(&mut peer).await, Some(Frame::Agents { agents }) if agents[0].id == agent.id)
    );
    assert!(matches!(recv(&mut peer).await, Some(Frame::Msg { id, .. }) if id == "first"));

    f.owner.ack_refusal.store(true, Ordering::SeqCst);
    send(
        &mut peer,
        Frame::MsgAck {
            id: "first".into(),
            reason: Some("rejected".into()),
        },
    )
    .await;
    refused(&f.owner.ack_refused).await;
    heartbeat(&mut peer).await;
    // The next tick reaches the pending Ack again before it may return any
    // newly queued mail or resend the acknowledged message.
    f.owner
        .outgoing
        .lock()
        .unwrap()
        .push(refusal_message("second"));
    refused(&f.owner.ack_refused).await;
    heartbeat(&mut peer).await;
    f.owner.ack_refusal.store(false, Ordering::SeqCst);
    loop {
        match recv(&mut peer).await {
            Some(Frame::Ping) => send(&mut peer, Frame::Pong).await,
            Some(Frame::Msg { id, .. }) => {
                assert_eq!(id, "second");
                break;
            }
            frame => panic!("unexpected frame while awaiting the recovered batch: {frame:?}"),
        }
    }
    assert_eq!(
        f.owner.acks.lock().unwrap().as_slice(),
        &[("controller".into(), "first".into(), Some("rejected".into()))],
    );
    runtime.shutdown().await;
}

async fn send_ack(peer: &mut BufReader<TcpStream>, id: &str, reason: Option<&str>) {
    send(
        peer,
        Frame::MsgAck {
            id: id.into(),
            reason: reason.map(str::to_owned),
        },
    )
    .await;
}

async fn expect_mail(peer: &mut BufReader<TcpStream>, expected: &str) {
    loop {
        match recv(peer).await {
            Some(Frame::Ping) => send(peer, Frame::Pong).await,
            Some(Frame::Msg { id, .. }) => {
                assert_eq!(id, expected);
                return;
            }
            frame => panic!("expected outbox mail, got {frame:?}"),
        }
    }
}

async fn same_batch_acks_survive_refusal_and_expiry(outbound: bool) {
    use orch_core::{
        clock::{Clock, iso_from_epoch_ms},
        store::{Caller, Entity, EntityKind, Principal, Storage},
        test_support::FixedClock,
    };
    use orch_engine::{EngineSeams, NativeRuntime};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        process::EnvSnapshot,
        sqlite::{SqliteStorage, StorageOptions},
    };
    use std::os::unix::fs::PermissionsExt;

    let mut f = Fixture::new().await;
    let dir = f._temp.path();
    let data = Arc::new(
        DataDir::acquire(
            &dir.join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            },
        )
        .unwrap(),
    );
    let caller = Caller {
        project: "native-owner".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let image = dir.join("held-image");
    std::fs::copy(std::env::current_exe().unwrap(), &image).unwrap();
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    let clock = Arc::new(FixedClock::new());
    let owner = NativeRuntime::build(
        dir.into(),
        data.clone(),
        caller.clone(),
        image,
        EnvSnapshot {
            base: vec![],
            forced: vec![],
        },
        EngineSeams {
            clock: clock.clone(),
            global_config_path: Some(dir.join("global.yml")),
            claude_prompt_directory: Some(dir.join("claude-prompts")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mail = owner.owner();
    let ids = ["msg_first", "msg_second", "msg_third"];
    for id in ids {
        let mut message = refusal_message(id);
        message.created_at = clock.now_iso();
        message.expires_at = Some(iso_from_epoch_ms(clock.now_ms() + 1_000));
        mail.enqueue_message(&message).await.unwrap();
    }
    Arc::get_mut(&mut f.owner).unwrap().durable_mail = Some(mail.clone());
    let (runtime, mut peer) = refusal_peer(&f, outbound).await;
    for id in ids {
        expect_mail(&mut peer, id).await;
    }

    f.owner.ack_refusal.store(true, Ordering::SeqCst);
    send_ack(&mut peer, ids[0], None).await;
    refused(&f.owner.ack_refused).await;
    let first_reason = "é".repeat(127);
    let raw_reason = format!("\n{first_reason}\u{2028}€discarded");
    send_ack(&mut peer, ids[1], Some(&raw_reason)).await;
    send_ack(&mut peer, ids[1], Some("duplicate reason")).await;
    send_ack(&mut peer, ids[2], None).await;
    heartbeat(&mut peer).await;
    // A further outbox read for this alias would now expire all three rows.
    clock.advance_ms(1_001);
    assert!(mail.outbox("another").await.unwrap().is_empty());
    let mut next = refusal_message("msg_next");
    next.created_at = clock.now_iso();
    mail.enqueue_message(&next).await.unwrap();
    f.owner.ack_refusal.store(false, Ordering::SeqCst);
    expect_mail(&mut peer, "msg_next").await;

    assert_eq!(
        f.owner.acks.lock().unwrap().as_slice(),
        &[
            ("controller".into(), ids[0].into(), None),
            (
                "controller".into(),
                ids[1].into(),
                Some(first_reason.clone())
            ),
            ("controller".into(), ids[2].into(), None),
        ],
    );
    runtime.shutdown().await;
    assert_eq!(owner.shutdown().await.failed, 0);
    drop(mail);
    drop(owner);
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let view = storage.read(caller).await.unwrap();
    for (index, id) in ids.into_iter().enumerate() {
        let row = view.get(EntityKind::Message, id).await.unwrap().unwrap();
        let Entity::Message(message) = row.entity else {
            panic!("expected message")
        };
        assert_eq!(message.status, orch_domain::MessageStatus::Delivered);
        assert_eq!(
            row.revision.get(),
            2,
            "exactly one durable acknowledgement for {id}"
        );
        let expected_body = if index == 1 {
            format!("[rejected by controller: {first_reason}]\n\nbody")
        } else {
            "body".to_owned()
        };
        assert_eq!(message.body, expected_body);
    }
    drop(view);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn issue_838_controller_sends_mail_before_the_ordinary_backlog_clears() {
    let f = Fixture::new().await;
    f.owner
        .outgoing
        .lock()
        .unwrap()
        .push(refusal_message("first"));
    let (runtime, mut peer) = refusal_peer(&f, true).await;
    expect_mail(&mut peer, "first").await;

    f.owner.pause_poll.store(true, Ordering::SeqCst);
    jump_time(2).await;
    refused(&f.owner.poll_entered).await;
    f.owner
        .outgoing
        .lock()
        .unwrap()
        .push(refusal_message("next"));

    // Queue the Ack ahead of enough ordinary frames to fill the existing
    // receiver while the controller is parked in the agent poll.
    peer.get_ref().set_nodelay(true).unwrap();
    send(&mut peer, Frame::Ping).await;
    send_ack(&mut peer, "first", None).await;
    const PINGS: usize = 160;
    for _ in 1..PINGS {
        send(&mut peer, Frame::Ping).await;
    }
    tokio::task::yield_now().await;
    f.owner.poll_release.add_permits(1);

    let mut pongs = 0;
    loop {
        match recv(&mut peer).await {
            Some(Frame::Pong) => {
                pongs += 1;
                assert!(pongs < PINGS, "outbox waited for the entire backlog");
            }
            Some(Frame::Msg { id, .. }) => {
                assert_eq!(id, "next", "queued Ack must settle before the outbox read");
                break;
            }
            frame => panic!("expected heartbeat or new mail, got {frame:?}"),
        }
    }
    assert_eq!(
        f.owner.acks.lock().unwrap().as_slice(),
        &[("controller".into(), "first".into(), None)]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn issue_838_outbound_settles_same_batch_acks_in_order_before_expiry() {
    same_batch_acks_survive_refusal_and_expiry(true).await;
}

#[tokio::test]
async fn issue_838_inbound_settles_same_batch_acks_in_order_before_expiry() {
    same_batch_acks_survive_refusal_and_expiry(false).await;
}

#[tokio::test]
async fn issue_838_late_proved_ack_refusal_ends_both_transports() {
    for outbound in [true, false] {
        let f = Fixture::new().await;
        f.owner
            .outgoing
            .lock()
            .unwrap()
            .push(refusal_message("late"));
        let (runtime, mut peer) = refusal_peer(&f, outbound).await;
        expect_mail(&mut peer, "late").await;
        f.owner.ack_refusal.store(true, Ordering::SeqCst);
        f.owner.ack_refusal_delay.store(225, Ordering::SeqCst);
        send_ack(&mut peer, "late", None).await;
        refused(&f.owner.ack_refused).await;
        assert!(recv(&mut peer).await.is_none());
        assert!(f.owner.acks.lock().unwrap().is_empty());
        runtime.shutdown().await;
    }
}

#[tokio::test]
async fn issue_838_pending_ack_deadline_names_the_cause_on_both_transports() {
    for outbound in [true, false] {
        let f = Fixture::new().await;
        f.owner
            .outgoing
            .lock()
            .unwrap()
            .push(refusal_message("pending"));
        let (runtime, mut peer) = refusal_peer(&f, outbound).await;
        expect_mail(&mut peer, "pending").await;
        f.owner.ack_refusal.store(true, Ordering::SeqCst);
        send_ack(&mut peer, "pending", None).await;
        refused(&f.owner.ack_refused).await;
        for _ in 0..11 {
            jump_time(5).await;
            heartbeat(&mut peer).await;
        }
        jump_time(6).await;
        while let Some(frame) = recv(&mut peer).await {
            assert!(matches!(frame, Frame::Ping));
        }
        runtime.shutdown().await;
        assert!(
            f.owner
                .errors
                .lock()
                .unwrap()
                .iter()
                .any(|error| error == "Peer message acknowledgement overloaded for 60 s"),
            "expiry must log the acknowledgement refusal cause",
        );
    }
}

#[tokio::test]
async fn issue_838_listener_retries_and_expires_before_queued_ordinary_frames() {
    for elapsed in [2, 61] {
        let f = Fixture::new().await;
        f.owner
            .outgoing
            .lock()
            .unwrap()
            .push(refusal_message("pending"));
        let (runtime, mut peer) = refusal_peer(&f, false).await;
        expect_mail(&mut peer, "pending").await;
        f.owner.ack_refusal.store(true, Ordering::SeqCst);
        send_ack(&mut peer, "pending", None).await;
        refused(&f.owner.ack_refused).await;

        f.owner.block.store(true, Ordering::SeqCst);
        send(&mut peer, submit("ordinary-first", "worker")).await;
        refused(&f.owner.entered).await;
        for index in 0..32 {
            send(&mut peer, submit(&format!("ordinary-{index}"), "worker")).await;
        }
        jump_time(elapsed).await;
        f.owner.release.add_permits(1);
        let retried_first = tokio::select! {
            biased;
            () = refused(&f.owner.ack_refused) => true,
            () = refused(&f.owner.entered) => false,
        };

        f.owner.block.store(false, Ordering::SeqCst);
        f.owner.release.add_permits(1);
        if elapsed == 61 {
            assert!(matches!(
                recv(&mut peer).await,
                Some(Frame::Submitted { .. })
            ));
            assert!(recv(&mut peer).await.is_none());
        }
        runtime.shutdown().await;
        assert!(
            retried_first,
            "a ready Ack retry must precede ordinary dispatch"
        );
        if elapsed == 61 {
            assert!(
                f.owner
                    .errors
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|error| error == "Peer message acknowledgement overloaded for 60 s")
            );
        }
    }
}

#[tokio::test]
async fn issue_838_outbound_refusals_retry_before_the_next_batch() {
    native_refusals_recover_on_the_same_socket(true).await;
}

#[tokio::test]
async fn issue_838_inbound_refusals_retry_before_the_next_batch() {
    native_refusals_recover_on_the_same_socket(false).await;
}

#[tokio::test]
async fn issue_838_unproven_ack_overload_ends_both_transports() {
    for outbound in [true, false] {
        let f = Fixture::new().await;
        f.owner
            .outgoing
            .lock()
            .unwrap()
            .push(refusal_message("unknown"));
        let (runtime, mut peer) = refusal_peer(&f, outbound).await;
        expect_mail(&mut peer, "unknown").await;
        f.owner.ack_unknown.store(true, Ordering::SeqCst);
        send(
            &mut peer,
            Frame::MsgAck {
                id: "unknown".into(),
                reason: None,
            },
        )
        .await;
        assert!(recv(&mut peer).await.is_none());
        assert!(f.owner.acks.lock().unwrap().is_empty());
        runtime.shutdown().await;
    }
}

async fn jump_time(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn issue_838_continuous_overload_ends_both_transports_after_sixty_seconds() {
    for outbound in [true, false] {
        let f = Fixture::new().await;
        f.owner.outbox_refusal.store(true, Ordering::SeqCst);
        let (runtime, mut peer) = refusal_peer(&f, outbound).await;
        refused(&f.owner.outbox_refused).await;
        heartbeat(&mut peer).await;

        for _ in 0..11 {
            jump_time(5).await;
            heartbeat(&mut peer).await;
        }
        jump_time(6).await;
        loop {
            match recv(&mut peer).await {
                Some(Frame::Ping) => {}
                None => break,
                frame => panic!("expected outbox refusal to close the socket: {frame:?}"),
            }
        }
        runtime.shutdown().await;
        assert!(
            f.owner
                .errors
                .lock()
                .unwrap()
                .iter()
                .any(|error| error == "Peer outbox read overloaded for 60 s"),
            "expiry must log the refusal cause",
        );
    }
}

#[tokio::test]
async fn issue_838_takeover_leaves_the_old_sessions_refused_ack_unwritten() {
    let f = Fixture::new().await;
    let runtime = f.start().await;
    f.owner
        .outgoing
        .lock()
        .unwrap()
        .push(refusal_message("old"));
    let mut original = connect(&runtime, true).await;
    expect_mail(&mut original, "old").await;
    f.owner.ack_refusal.store(true, Ordering::SeqCst);
    send(
        &mut original,
        Frame::MsgAck {
            id: "old".into(),
            reason: None,
        },
    )
    .await;
    refused(&f.owner.ack_refused).await;

    let mut replacement = connect(&runtime, true).await;
    assert!(recv(&mut original).await.is_none());
    f.owner.ack_refusal.store(false, Ordering::SeqCst);
    *f.owner.outgoing.lock().unwrap() = vec![refusal_message("replacement")];
    // The replacement may have polled before this swap and resent "old", which
    // is still unacknowledged.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match recv(&mut replacement).await {
                Some(Frame::Ping) => send(&mut replacement, Frame::Pong).await,
                Some(Frame::Msg { id, .. }) if id == "old" => {}
                Some(Frame::Msg { id, .. }) if id == "replacement" => break,
                frame => panic!("expected the replacement mail, got {frame:?}"),
            }
        }
    })
    .await
    .expect("replacement mail");
    send(
        &mut replacement,
        Frame::MsgAck {
            id: "replacement".into(),
            reason: None,
        },
    )
    .await;
    heartbeat(&mut replacement).await;
    assert_eq!(
        f.owner.acks.lock().unwrap().as_slice(),
        &[("controller".into(), "replacement".into(), None)]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn issue_838_shutdown_ends_both_transports_with_a_refused_ack_pending() {
    for outbound in [true, false] {
        let f = Fixture::new().await;
        f.owner
            .outgoing
            .lock()
            .unwrap()
            .push(refusal_message("pending"));
        let (runtime, mut peer) = refusal_peer(&f, outbound).await;
        expect_mail(&mut peer, "pending").await;
        f.owner.ack_refusal.store(true, Ordering::SeqCst);
        send(
            &mut peer,
            Frame::MsgAck {
                id: "pending".into(),
                reason: None,
            },
        )
        .await;
        refused(&f.owner.ack_refused).await;
        tokio::time::timeout(Duration::from_secs(3), runtime.shutdown())
            .await
            .unwrap();
        assert!(recv(&mut peer).await.is_none());
        assert!(f.owner.acks.lock().unwrap().is_empty());
    }
}

/// Takes the data directory lock, waiting for a stopped owner's last holder.
async fn data_lock(project: &std::path::Path) -> Arc<orch_infra::data_dir::DataDir> {
    use orch_infra::data_dir::{DataDir, Holder, LockKind};

    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    };
    tokio::time::timeout(HANG_LIMIT, async {
        loop {
            if let Ok(data) = DataDir::acquire(&project.join("data"), &holder) {
                return Arc::new(data);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("data directory lock released")
}

async fn mail_owner(
    project: &std::path::Path,
    data: Arc<orch_infra::data_dir::DataDir>,
    caller: orch_core::store::Caller,
) -> orch_engine::NativeRuntime {
    use orch_engine::{EngineSeams, NativeRuntime};
    use orch_infra::process::EnvSnapshot;
    use std::os::unix::fs::PermissionsExt;

    std::fs::create_dir_all(project.join(".orchestry")).expect("create state directory");
    let image = project.join("held-image");
    std::fs::copy(std::env::current_exe().expect("locate test binary"), &image)
        .expect("copy held image");
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
        .expect("make held image executable");
    NativeRuntime::build(
        project.into(),
        data,
        caller,
        image,
        EnvSnapshot {
            base: vec![],
            forced: vec![],
        },
        EngineSeams {
            clock: Arc::new(orch_core::test_support::FixedClock::new()),
            global_config_path: Some(project.join("global.yml")),
            claude_prompt_directory: Some(project.join("claude-prompts")),
            ..Default::default()
        },
    )
    .await
    .expect("build mail owner")
}

/// Status and revision of each mail row, read after its owner has stopped.
async fn stored_mail(
    data: Arc<orch_infra::data_dir::DataDir>,
    caller: orch_core::store::Caller,
    ids: [&str; 2],
) -> Vec<(orch_domain::MessageStatus, u64)> {
    use orch_core::store::{Entity, EntityKind, Storage};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};

    let storage =
        SqliteStorage::open(data, StorageOptions::default()).expect("open stopped owner's storage");
    let view = storage.read(caller).await.expect("open mail snapshot");
    let mut rows = Vec::new();
    for id in ids {
        let row = view
            .get(EntityKind::Message, id)
            .await
            .expect("read mail row")
            .expect("mail row is stored");
        let Entity::Message(message) = row.entity else {
            panic!("expected message")
        };
        rows.push((message.status, row.revision.get()));
    }
    drop(view);
    storage.close().await.expect("close mail storage");
    rows
}

/// A stop must wait for an acknowledgement the transport has already taken.
/// After a restart only the unacknowledged mail goes out again.
async fn taken_ack_is_stored_before_stop_returns(outbound: bool) {
    use orch_core::store::{Caller, Principal};
    use orch_domain::MessageStatus::{Delivered, Pending};

    let project = tempfile::tempdir().expect("create temporary project");
    let data = data_lock(project.path()).await;
    let caller = Caller {
        project: "native-owner".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let ids = ["msg_acked", "msg_unacked"];

    let owner = mail_owner(project.path(), data.clone(), caller.clone()).await;
    let mail = owner.owner();
    for id in ids {
        mail.enqueue_message(&refusal_message(id))
            .await
            .expect("queue mail");
    }
    let mut f = Fixture::new().await;
    Arc::get_mut(&mut f.owner)
        .expect("fixture owner is not yet shared")
        .durable_mail = Some(mail.clone());
    let (runtime, mut peer) = refusal_peer(&f, outbound).await;
    for id in ids {
        expect_mail(&mut peer, id).await;
    }
    f.owner.ack_hold.store(true, Ordering::SeqCst);
    send_ack(&mut peer, ids[0], None).await;
    tokio::time::timeout(HANG_LIMIT, f.owner.ack_held.acquire())
        .await
        .expect("transport takes the acknowledgement")
        .expect("ack held semaphore stays open")
        .forget();
    // Poll the stop once before timing it. `NativePeerRuntime::shutdown`
    // signals every task to stop before its first await, so from here the
    // stop is in force while the acknowledgement is still held. The bounded
    // wait is evidence by elapsed time only: it shows the stop did not finish
    // within it, not that every task was scheduled.
    let mut shutdown = std::pin::pin!(runtime.shutdown());
    let first = std::future::poll_fn(|cx| std::task::Poll::Ready(shutdown.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "stop finished on its first poll");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), shutdown.as_mut())
            .await
            .is_err(),
        "stop returned while a taken acknowledgement was still unwritten"
    );
    f.owner.ack_release.add_permits(1);
    tokio::time::timeout(HANG_LIMIT, shutdown)
        .await
        .expect("stop finishes once the acknowledgement is released");
    assert_eq!(owner.shutdown().await.failed, 0);
    drop((f, mail, owner, peer));
    assert_eq!(
        stored_mail(data, caller.clone(), ids).await,
        [(Delivered, 2), (Pending, 1)]
    );

    let data = data_lock(project.path()).await;
    let owner = mail_owner(project.path(), data.clone(), caller.clone()).await;
    let mail = owner.owner();
    let mut f = Fixture::new().await;
    Arc::get_mut(&mut f.owner)
        .expect("fixture owner is not yet shared")
        .durable_mail = Some(mail.clone());
    let (runtime, mut peer) = refusal_peer(&f, outbound).await;
    // Mail goes out oldest first, so a resent `msg_acked` would come before
    // each copy of `msg_unacked`. Two copies cover one whole later batch.
    for _ in 0..2 {
        loop {
            match recv(&mut peer).await {
                Some(Frame::Ping) => send(&mut peer, Frame::Pong).await,
                Some(Frame::Msg { id, body, .. }) => {
                    assert_eq!((id.as_str(), body.as_str()), (ids[1], "body"));
                    break;
                }
                frame => panic!("expected redelivered mail, got {frame:?}"),
            }
        }
    }
    send_ack(&mut peer, ids[1], None).await;
    tokio::time::timeout(HANG_LIMIT, async {
        while f.owner.acks.lock().expect("ack log lock").is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("redelivered mail acknowledged");
    runtime.shutdown().await;
    assert_eq!(owner.shutdown().await.failed, 0);
    drop((f, mail, owner));
    assert_eq!(
        stored_mail(data, caller, ids).await,
        [(Delivered, 2), (Delivered, 2)]
    );
}

#[tokio::test]
async fn outbound_stop_stores_a_taken_ack_before_it_returns() {
    taken_ack_is_stored_before_stop_returns(true).await;
}

#[tokio::test]
async fn inbound_stop_stores_a_taken_ack_before_it_returns() {
    taken_ack_is_stored_before_stop_returns(false).await;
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
