use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use orch_core::error::{Error, Result};
use orch_core::remote::{RemoteRecovery, RemoteRunEvent};
use orch_core::store::leases::restart::{PeerAuthority, PeerLink};
use orch_domain::{Agent, Message, RemoteConfig, RemoteStatus};
use orch_engine::peer_facade::{PeerFacade, PeerStartup};
use orch_peer::{
    NativePeerRuntime,
    codec::{read_frame, write_frame},
    protocol::Frame,
};
use tokio::io::BufReader;

struct Issuer;
impl PeerAuthority for Issuer {
    fn link(&self, _: &str) -> orch_core::store::Result<Box<dyn PeerLink>> {
        Err(orch_core::store::StoreError::StaleEpoch)
    }
}
struct Owner {
    config: RemoteConfig,
    startup: Mutex<Option<Result<PeerStartup>>>,
}
#[async_trait]
impl PeerFacade for Owner {
    async fn prepare(&self) -> Result<PeerStartup> {
        self.startup.lock().unwrap().take().unwrap()
    }
    async fn remotes(&self) -> Result<Vec<RemoteConfig>> {
        Ok(vec![self.config.clone()])
    }
    async fn local_agents(&self) -> Result<Vec<Agent>> {
        Ok(vec![])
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
    fn report_error(&self, _: &str, _: &str) {}
    async fn outbox(&self, _: &str) -> Result<Vec<Message>> {
        Ok(vec![])
    }
    async fn ingest(&self, _: &str, _: Message) -> Result<Option<Option<String>>> {
        Err(Error::other("disabled"))
    }
    async fn acknowledge_message(&self, _: &str, _: &str, _: Option<&str>) -> Result<()> {
        Err(Error::other("disabled"))
    }
    async fn enqueue_message(&self, _: &Message) -> Result<()> {
        Err(Error::other("disabled"))
    }
    async fn message_delivered(&self, _: &str) -> Result<bool> {
        Ok(false)
    }
}
async fn fixture(recovered: Vec<RemoteRecovery>) -> (tokio::net::TcpListener, Arc<Owner>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let owner = Arc::new(Owner {
        config: RemoteConfig {
            alias: "w1".into(),
            addr: listener.local_addr().unwrap().to_string(),
            added_at: "now".into(),
        },
        startup: Mutex::new(Some(Ok(PeerStartup {
            instance_id: "native-controller".into(),
            name: "controller".into(),
            recovered,
        }))),
    });
    (listener, owner)
}
#[tokio::test]
async fn failed_complete_discovery_refuses_before_dial() {
    let (listener, owner) = fixture(vec![]).await;
    *owner.startup.lock().unwrap() = Some(Err(Error::other("incomplete discovery")));
    assert!(
        NativePeerRuntime::prepare(owner, Box::new(Issuer))
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}
#[tokio::test]
async fn recovered_unknown_is_registered_before_first_dial_and_never_submitted() {
    let (listener, owner) = fixture(vec![RemoteRecovery::Uncertain {
        alias: "w1".into(),
        exec_key: "original".into(),
    }])
    .await;
    let mut transport = NativePeerRuntime::prepare(
        owner,
        Box::new(WorkingIssuer(Arc::new(
            std::sync::atomic::AtomicUsize::new(0),
        ))),
    )
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
    let mut streams = transport.take_recovered();
    assert_eq!(streams.len(), 1);
    transport.start();
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut io = BufReader::new(socket);
        assert!(matches!(
            read_frame(&mut io).await.unwrap(),
            Some(Frame::Hello {
                execution_authority: Some(1),
                ..
            })
        ));
        write_frame(
            io.get_mut(),
            &Frame::Welcome {
                proto: 1,
                instance_id: "worker".into(),
                name: "worker".into(),
                os: "linux".into(),
                agents: vec![],
                version: None,
                execution_authority: Some(1),
            },
        )
        .await
        .unwrap();
        assert!(
            matches!(read_frame(&mut io).await.unwrap(), Some(Frame::Sync { active }) if active == vec!["original"])
        );
        assert!(matches!(
            read_frame(&mut io).await.unwrap(),
            Some(Frame::Ping)
        ));
        write_frame(io.get_mut(), &Frame::Pong).await.unwrap();
        write_frame(
            io.get_mut(),
            &Frame::SyncState {
                items: vec![orch_peer::protocol::SyncItem::new("original", "unknown")],
            },
        )
        .await
        .unwrap();
        loop {
            match read_frame(&mut io).await.unwrap() {
                None => break,
                Some(Frame::Ping) => write_frame(io.get_mut(), &Frame::Pong).await.unwrap(),
                Some(Frame::Attach { .. }) => {}
                other => panic!("recovery resubmitted or unexpectedly acknowledged: {other:?}"),
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(
                streams[0].events.next().await,
                Some(RemoteRunEvent::Unknown)
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(
        transport
            .execution_authority()
            .submit_original(request("original"))
            .is_err(),
        "uncertain recovery must remain a no-resubmit tombstone after Unknown"
    );
    assert!(transport.bridge().submit(request("original")).is_err());
    transport.shutdown().await;
    tokio::time::timeout(Duration::from_secs(3), peer)
        .await
        .unwrap()
        .unwrap();
}

struct WorkingIssuer(Arc<std::sync::atomic::AtomicUsize>);
struct WorkingLink(Arc<std::sync::atomic::AtomicUsize>);
impl PeerAuthority for WorkingIssuer {
    fn link(&self, _: &str) -> orch_core::store::Result<Box<dyn PeerLink>> {
        Ok(Box::new(WorkingLink(self.0.clone())))
    }
}
impl PeerLink for WorkingLink {
    fn invalidate(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn invalidate_execution(&self, _: &str) {}
    fn challenge(
        &self,
        _: orch_core::store::leases::restart::PeerTransition,
    ) -> orch_core::store::Result<Box<dyn orch_core::store::leases::restart::PeerChallenge>> {
        Err(orch_core::store::StoreError::StaleEpoch)
    }
}
fn request(key: &str) -> orch_core::remote::RemoteSubmit {
    orch_core::remote::RemoteSubmit {
        alias: "w1".into(),
        exec_key: key.into(),
        agent_id: "agent".into(),
        from: "controller".into(),
        prompt: "synthetic".into(),
        title: "synthetic".into(),
        priority: 1,
        review_criteria: vec![],
        goal_id: None,
    }
}
async fn handshake(
    listener: &tokio::net::TcpListener,
    capability: Option<u32>,
) -> BufReader<tokio::net::TcpStream> {
    let (socket, _) = listener.accept().await.unwrap();
    let mut io = BufReader::new(socket);
    assert!(matches!(
        read_frame(&mut io).await.unwrap(),
        Some(Frame::Hello { .. })
    ));
    write_frame(
        io.get_mut(),
        &Frame::Welcome {
            proto: 1,
            instance_id: "worker".into(),
            name: "worker".into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: capability,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        read_frame(&mut io).await.unwrap(),
        Some(Frame::Sync { .. })
    ));
    assert!(matches!(
        read_frame(&mut io).await.unwrap(),
        Some(Frame::Ping)
    ));
    write_frame(io.get_mut(), &Frame::SyncState { items: vec![] })
        .await
        .unwrap();
    write_frame(io.get_mut(), &Frame::Pong).await.unwrap();
    io
}
async fn ready_submit(
    authority: &Arc<dyn orch_core::remote::RemoteExecutionAuthority>,
    key: &str,
) -> orch_core::remote::RemoteExecuteHandle {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(handle) = authority.submit_original(request(key)) {
                break handle;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn normal_native_original_ack_correlates_and_shutdown_revokes_retained_handles() {
    let (listener, owner) = fixture(vec![]).await;
    // Actual held SQLite issuer; the controller transport itself has no file
    // engine, file registry, or mirrored legacy state. SQLite reservation and
    // settlement transactions remain the consuming runtime's responsibility.
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    let temp = tempfile::tempdir().unwrap();
    let data = Arc::new(
        DataDir::acquire(
            &temp.path().join("native"),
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
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let issuer = storage.install_peer_authority(&data).unwrap();
    let mut transport = NativePeerRuntime::prepare(owner, issuer).await.unwrap();
    let authority = transport.execution_authority();
    let bridge = transport.bridge();
    assert!(authority.submit_original(request("fresh")).is_err());
    transport.start();
    transport.start(); // one manager, no duplicate sockets
    let mut io = tokio::time::timeout(Duration::from_secs(3), handshake(&listener, Some(1)))
        .await
        .unwrap();
    let mut handle = ready_submit(&authority, "fresh").await;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_frame(&mut io).await.unwrap() {
                Some(Frame::Submit {
                    exec_key,
                    execution_authority: Some(1),
                    ..
                }) => {
                    assert_eq!(exec_key, "fresh");
                    break;
                }
                Some(Frame::Ping) => write_frame(io.get_mut(), &Frame::Pong).await.unwrap(),
                other => panic!("unexpected submit frame: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    let session = format!("worker:{}", "a".repeat(32));
    write_frame(
        io.get_mut(),
        &Frame::Submitted {
            exec_key: "fresh".into(),
            worker_task_id: "tsk_original".into(),
            execution_session: Some(session.clone()),
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(binding) = authority.original_binding("w1", "fresh") {
                assert!(matches!(binding, orch_core::store::leases::restart::ExecutionIdentity::PeerV2 { worker_task_id, session: actual, .. } if worker_task_id == "tsk_original" && actual == session));
                break;
            }
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert!(bridge.submit(request("fresh")).is_err());
    write_frame(
        io.get_mut(),
        &Frame::Finished {
            exec_key: "fresh".into(),
            outcome: orch_core::remote::RemoteOutcome::Succeeded {
                summary: "done".into(),
                files_changed: vec![],
                branch: None,
                review_results: None,
                tokens: None,
            },
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(
                handle.events.next().await,
                Some(RemoteRunEvent::Finished(_))
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), read_frame(&mut io))
            .await
            .is_err(),
        "transport must await owner settlement acknowledgement"
    );
    bridge.ack_finished("w1", "fresh").await.unwrap();
    assert!(
        matches!(tokio::time::timeout(Duration::from_secs(3), read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::FinishedAck { exec_key }) if exec_key == "fresh")
    );
    transport.shutdown().await;
    assert!(authority.submit_original(request("after")).is_err());
    assert!(bridge.submit(request("after")).is_err());
    assert!(bridge.rehydrate("w1", "after").is_err());
    assert!(read_frame(&mut io).await.unwrap().is_none());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_discovery_refuses_whole_prepare_before_any_dial() {
    let (listener, owner) = fixture(vec![
        RemoteRecovery::Uncertain {
            alias: "w1".into(),
            exec_key: "same".into(),
        },
        RemoteRecovery::Uncertain {
            alias: "w1".into(),
            exec_key: "same".into(),
        },
    ])
    .await;
    assert!(
        NativePeerRuntime::prepare(owner, Box::new(Issuer))
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn native_controller_to_legacy_worker_keeps_legacy_submit_and_refuses_native() {
    let (listener, owner) = fixture(vec![]).await;
    let mut transport = NativePeerRuntime::prepare(owner, Box::new(Issuer))
        .await
        .unwrap();
    transport.start();
    let mut io = tokio::time::timeout(Duration::from_secs(3), handshake(&listener, None))
        .await
        .unwrap();
    let authority = transport.execution_authority();
    let bridge = transport.bridge();
    let mut handle = bridge.submit(request("legacy")).unwrap();
    assert!(authority.submit_original(request("native")).is_err());
    assert!(
        matches!(tokio::time::timeout(Duration::from_secs(3), read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::Submit { exec_key, execution_authority: None, .. }) if exec_key == "legacy")
    );
    write_frame(
        io.get_mut(),
        &Frame::Rejected {
            exec_key: "legacy".into(),
            reason: "synthetic refusal".into(),
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(tokio::time::timeout(Duration::from_secs(3), handle.events.next()).await.unwrap(), Some(RemoteRunEvent::Finished(orch_core::remote::RemoteOutcome::Failed { error, .. })) if error.contains("synthetic refusal"))
    );
    transport.shutdown().await;
}

#[tokio::test]
async fn drop_stops_live_socket_and_revokes_authority_even_with_external_handles() {
    let (listener, owner) = fixture(vec![]).await;
    let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut transport =
        NativePeerRuntime::prepare(owner, Box::new(WorkingIssuer(invalidations.clone())))
            .await
            .unwrap();
    transport.start();
    let mut io = tokio::time::timeout(Duration::from_secs(3), handshake(&listener, Some(1)))
        .await
        .unwrap();
    let authority = transport.execution_authority();
    let bridge = transport.bridge();
    let _stream = ready_submit(&authority, "drop").await;
    drop(transport);
    assert!(authority.submit_original(request("after")).is_err());
    assert!(bridge.submit(request("after")).is_err());
    tokio::time::timeout(Duration::from_secs(3), async {
        while read_frame(&mut io).await.unwrap().is_some() {}
    })
    .await
    .unwrap();
    assert!(invalidations.load(std::sync::atomic::Ordering::SeqCst) > 0);
}

#[tokio::test]
async fn bound_and_uncertain_streams_are_retained_until_taken_after_start() {
    let binding = orch_core::store::leases::restart::ExecutionIdentity::PeerV2 {
        controller_id: "native-controller".into(),
        alias: "w1".into(),
        execution_key: "bound".into(),
        worker_task_id: "tsk_original".into(),
        session: format!("worker:{}", "a".repeat(32)),
    };
    let (listener, owner) = fixture(vec![
        RemoteRecovery::Bound(binding.clone()),
        RemoteRecovery::Uncertain {
            alias: "w1".into(),
            exec_key: "uncertain".into(),
        },
    ])
    .await;
    let mut transport = NativePeerRuntime::prepare(
        owner,
        Box::new(WorkingIssuer(Arc::new(
            std::sync::atomic::AtomicUsize::new(0),
        ))),
    )
    .await
    .unwrap();
    transport.start();
    let (socket, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut io = BufReader::new(socket);
    assert!(matches!(
        read_frame(&mut io).await.unwrap(),
        Some(Frame::Hello { .. })
    ));
    write_frame(
        io.get_mut(),
        &Frame::Welcome {
            proto: 1,
            instance_id: "worker".into(),
            name: "worker".into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: Some(1),
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(read_frame(&mut io).await.unwrap(), Some(Frame::Sync { active }) if active == vec!["bound", "uncertain"])
    );
    assert!(matches!(
        read_frame(&mut io).await.unwrap(),
        Some(Frame::Ping)
    ));
    write_frame(
        io.get_mut(),
        &Frame::SyncState {
            items: vec![
                orch_peer::protocol::SyncItem::new("bound", "queued"),
                orch_peer::protocol::SyncItem::new("uncertain", "queued"),
            ],
        },
    )
    .await
    .unwrap();
    write_frame(io.get_mut(), &Frame::Pong).await.unwrap();
    write_frame(io.get_mut(), &Frame::Ping).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_frame(&mut io).await.unwrap() {
                Some(Frame::Pong) => break,
                Some(Frame::Attach { .. }) => {}
                other => panic!("recovered key resubmitted: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    let mut streams = transport.take_recovered();
    assert_eq!(streams.len(), 2);
    assert!(transport.take_recovered().is_empty());
    assert_eq!(
        transport
            .execution_authority()
            .original_binding("w1", "bound")
            .unwrap(),
        binding
    );
    assert!(
        transport
            .execution_authority()
            .original_binding("w1", "uncertain")
            .is_err()
    );
    assert!(
        transport
            .execution_authority()
            .submit_original(request("bound"))
            .is_err()
    );
    for stream in &mut streams {
        assert_eq!(stream.pid, 0);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if matches!(stream.events.next().await, Some(RemoteRunEvent::Phase(_))) {
                    break;
                }
            }
        })
        .await
        .unwrap();
    }
    transport.shutdown().await;
}

#[tokio::test]
async fn malformed_later_discovery_refuses_without_partial_network_or_stream_handoff() {
    for bad in [
        RemoteRecovery::Uncertain {
            alias: "w1".into(),
            exec_key: "".into(),
        },
        RemoteRecovery::Uncertain {
            alias: "bad/path".into(),
            exec_key: "key".into(),
        },
        RemoteRecovery::Uncertain {
            alias: "w1".into(),
            exec_key: "x".repeat(257),
        },
        RemoteRecovery::Bound(orch_core::store::leases::restart::ExecutionIdentity::Peer {
            alias: "w1".into(),
            execution_key: "legacy".into(),
            session: "discovery".into(),
        }),
    ] {
        let (listener, owner) = fixture(vec![
            RemoteRecovery::Uncertain {
                alias: "w1".into(),
                exec_key: "valid".into(),
            },
            bad,
        ])
        .await;
        assert!(
            NativePeerRuntime::prepare(owner, Box::new(Issuer))
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), listener.accept())
                .await
                .is_err()
        );
    }
    // Uncertain keys retain canonical exact UTF-8 bytes; display sanitization
    // must not rewrite storage discovery, including a historical control byte.
    let (_listener, owner) = fixture(vec![RemoteRecovery::Uncertain {
        alias: "w1".into(),
        exec_key: format!("{}\n", "界".repeat(85)),
    }])
    .await;
    let mut transport = NativePeerRuntime::prepare(owner, Box::new(Issuer))
        .await
        .unwrap();
    assert_eq!(transport.take_recovered().len(), 1);
    transport.shutdown().await;
}

#[tokio::test]
async fn lost_original_ack_reconnects_with_same_sync_key_without_another_submit() {
    let (listener, owner) = fixture(vec![]).await;
    let mut transport = NativePeerRuntime::prepare(
        owner,
        Box::new(WorkingIssuer(Arc::new(
            std::sync::atomic::AtomicUsize::new(0),
        ))),
    )
    .await
    .unwrap();
    let authority = transport.execution_authority();
    let bridge = transport.bridge();
    transport.start();
    let mut io = tokio::time::timeout(Duration::from_secs(3), handshake(&listener, Some(1)))
        .await
        .unwrap();
    let mut stream = ready_submit(&authority, "lost-ack").await;
    assert!(
        matches!(tokio::time::timeout(Duration::from_secs(3), read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::Submit { exec_key, .. }) if exec_key == "lost-ack")
    );
    drop(io); // Original write happened; no Submitted acknowledgement reached us.
    assert!(authority.original_binding("w1", "lost-ack").is_err());
    let (socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut io = BufReader::new(socket);
    assert!(matches!(
        read_frame(&mut io).await.unwrap(),
        Some(Frame::Hello { .. })
    ));
    write_frame(
        io.get_mut(),
        &Frame::Welcome {
            proto: 1,
            instance_id: "worker".into(),
            name: "worker".into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: Some(1),
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(read_frame(&mut io).await.unwrap(), Some(Frame::Sync { active }) if active == vec!["lost-ack"])
    );
    assert!(matches!(
        read_frame(&mut io).await.unwrap(),
        Some(Frame::Ping)
    ));
    write_frame(io.get_mut(), &Frame::Pong).await.unwrap();
    write_frame(
        io.get_mut(),
        &Frame::SyncState {
            items: vec![orch_peer::protocol::SyncItem::new("lost-ack", "unknown")],
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(stream.events.next().await, Some(RemoteRunEvent::Unknown)) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(authority.original_binding("w1", "lost-ack").is_err());
    assert!(authority.submit_original(request("lost-ack")).is_err());
    assert!(bridge.submit(request("lost-ack")).is_err());
    tokio::time::timeout(Duration::from_millis(50), async {
        loop {
            match read_frame(&mut io).await.unwrap() {
                Some(Frame::Attach { .. }) => {}
                other => panic!("lost acknowledgement resubmitted or acknowledged: {other:?}"),
            }
        }
    })
    .await
    .unwrap_err();
    transport.shutdown().await;
}
