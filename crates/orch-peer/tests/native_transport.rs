use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use orch_core::error::{Error, Result};
use orch_core::remote::{RemoteOutcome, RemoteRecovery, RemoteRunEvent};
use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt,
    leases::{
        ClaimedRunOutcome,
        restart::{
            KnownPeerClosure, PeerAction, PeerAuthority, PeerLink, PeerReservation,
            PeerReservationRecord, PeerTransition, ReservationClose,
        },
    },
};
use orch_domain::{Agent, Message, RemoteConfig, RemoteStatus};
use orch_engine::peer_facade::{PeerFacade, PeerStartup};
use orch_infra::sqlite::SqliteStorage;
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
    storage: Option<Arc<SqliteStorage>>,
    refuse_lookup: std::sync::atomic::AtomicBool,
}
#[async_trait]
impl PeerFacade for Owner {
    async fn prepare(&self) -> Result<PeerStartup> {
        self.startup.lock().unwrap().take().unwrap()
    }
    async fn lookup_reservation(
        &self,
        controller: &str,
        alias: &str,
        key: &str,
    ) -> Result<Option<PeerReservationRecord>> {
        if self
            .refuse_lookup
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(Error::other("synthetic lookup unavailable"));
        }
        let storage = self
            .storage
            .as_ref()
            .ok_or_else(|| Error::other("lookup disabled"))?;
        let view = storage
            .read(native_caller())
            .await
            .map_err(|e| Error::other(e.to_string()))?;
        let row = view
            .read_peer_reservation(alias, key)
            .await
            .map_err(|e| Error::other(e.to_string()))?;
        if row
            .as_ref()
            .is_some_and(|row| row.reservation.controller_id != controller)
        {
            return Err(Error::other("controller differs"));
        }
        Ok(row)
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
        storage: None,
        refuse_lookup: Default::default(),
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
    handshake_with_active(listener, capability, None).await
}

async fn handshake_with_active(
    listener: &tokio::net::TcpListener,
    capability: Option<u32>,
    expected: Option<&[&str]>,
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
    let Some(Frame::Sync { active }) = read_frame(&mut io).await.unwrap() else {
        panic!("expected Sync before the heartbeat");
    };
    if let Some(expected) = expected {
        assert_eq!(active, expected);
    }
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

fn native_caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

#[tokio::test]
async fn normal_native_original_ack_correlates_and_shutdown_revokes_retained_handles() {
    let (listener, mut owner) = fixture(vec![]).await;
    // Actual held SQLite issuer; the controller transport itself has no file
    // engine, file registry, or mirrored legacy state. SQLite reservation and
    // settlement transactions remain the consuming runtime's responsibility.
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::StorageOptions,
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
    let storage = Arc::new(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap());
    Arc::get_mut(&mut owner).unwrap().storage = Some(storage.clone());
    let issuer = storage.install_peer_authority(&data).unwrap();
    let mut transport = NativePeerRuntime::prepare(owner.clone(), issuer)
        .await
        .unwrap();
    let authority = transport.execution_authority();
    let bridge = transport.bridge();
    assert!(authority.submit_original(request("fresh")).is_err());
    transport.start();
    transport.start(); // one manager, no duplicate sockets
    let mut io = tokio::time::timeout(Duration::from_secs(3), handshake(&listener, Some(1)))
        .await
        .unwrap();
    let (current, reservation) = storage
        .transaction(native_caller(), Lane::Entities, |unit| {
            let current = unit.begin_restart_session()?;
            let mut task = orch_core::test_support::make_task();
            task.id = "task".into();
            task.status = orch_domain::TaskStatus::InProgress;
            unit.create(Entity::Task(Box::new(task)))?;
            let mut run = orch_core::test_support::make_run();
            run.id = "run".into();
            run.task_id = "task".into();
            run.agent_id = "agent".into();
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("expected original lease");
            };
            let reservation = PeerReservation {
                lease,
                session: current.sequence,
                controller_id: "native-controller".into(),
                alias: "w1".into(),
                execution_key: "fresh".into(),
            };
            unit.reserve_peer(&current, &reservation)?;
            Ok((current, reservation))
        })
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
    let binding = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(binding) = authority.original_binding("w1", "fresh") {
                assert!(matches!(&binding, orch_core::store::leases::restart::ExecutionIdentity::PeerV2 { worker_task_id, session: actual, .. } if worker_task_id == "tsk_original" && actual == &session));
                break binding;
            }
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert!(bridge.submit(request("fresh")).is_err());

    let hint = Frame::Finished {
        exec_key: "fresh".into(),
        outcome: RemoteOutcome::Cancelled {
            reason: "unverified hint".into(),
        },
    };
    write_frame(
        io.get_mut(),
        &Frame::Rejected {
            exec_key: "fresh".into(),
            reason: "synthetic rejection hint".into(),
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let event = handle.events.next().await.expect("held stream");
            assert!(!matches!(event, RemoteRunEvent::Finished(_)));
            if event.is_terminal_hint() {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(bridge.ack_finished("w1", "fresh").await.is_err());
    assert!(
        KnownPeerClosure::read(storage.as_ref(), native_caller(), &reservation)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), read_frame(&mut io))
            .await
            .is_err()
    );

    let exact = RemoteOutcome::Cancelled {
        reason: "verified outcome".into(),
    };
    let observation = authority.observe_terminal(PeerTransition {
        project: native_caller().project,
        current: current.clone(),
        prior: None,
        lease: reservation.lease.clone(),
        evidence: binding.clone(),
        action: PeerAction::Terminal,
    });
    let reply = async {
        let Some(Frame::Attach {
            exec_key,
            authority_challenge: Some(challenge),
            ..
        }) = read_frame(&mut io).await.unwrap()
        else {
            panic!("expected terminal Attach");
        };
        assert_eq!(exec_key, "fresh");
        assert_eq!(challenge.session, session);
        let mut item = orch_peer::protocol::SyncItem::new(&exec_key, "finished");
        item.worker_task_id = Some("tsk_original".into());
        item.execution_observation = Some(challenge);
        item.outcome = Some(exact.clone());
        write_frame(io.get_mut(), &Frame::SyncState { items: vec![item] })
            .await
            .unwrap();
    };
    let (observed, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(observation, reply)
    })
    .await
    .unwrap();
    let observed = observed.unwrap();
    assert_eq!(*observed, exact);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), read_frame(&mut io))
            .await
            .is_err()
    );
    let (outcome, result) = observed.finish_fields("2026-11-30T00:00:00Z".into());
    let mut finish = orch_core::store::finish::RunFinish {
        run: reservation.lease.run.clone(),
        lineage: reservation.lease.lineage.clone(),
        epoch: reservation.lease.epoch,
        outcome,
        result,
        usage: Default::default(),
        task: None,
        agent: None,
        retry: None,
        totals: Default::default(),
        remove_workspace: false,
    };
    let (closure, close) = KnownPeerClosure::commit(
        storage.as_ref(),
        native_caller(),
        reservation.clone(),
        move |unit, original| {
            let row = unit.get(EntityKind::Task, &original.lease.task)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                panic!("expected original task");
            };
            task.status = orch_domain::TaskStatus::Cancelled;
            finish.task = Some(orch_core::store::finish::TaskFinish {
                next: *task,
                expected: row.revision,
            });
            unit.close_peer_terminal(&current, original, &binding, &observed, &finish, 1)
        },
    )
    .await
    .unwrap();
    assert!(matches!(close, ReservationClose::Settled(_)));

    let mut wrong = reservation.clone();
    wrong.controller_id = "different-controller".into();
    assert!(
        KnownPeerClosure::read(storage.as_ref(), native_caller(), &wrong)
            .await
            .is_err()
    );
    owner
        .refuse_lookup
        .store(true, std::sync::atomic::Ordering::Release);
    authority.acknowledge_closed(&closure).unwrap();
    assert!(
        matches!(tokio::time::timeout(Duration::from_secs(3), read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::FinishedAck { exec_key }) if exec_key == "fresh")
    );
    assert!(authority.original_binding("w1", "fresh").is_err());
    owner
        .refuse_lookup
        .store(false, std::sync::atomic::Ordering::Release);
    drop(io);
    let mut io = tokio::time::timeout(
        Duration::from_secs(5),
        handshake_with_active(&listener, Some(1), Some(&[])),
    )
    .await
    .unwrap();
    write_frame(io.get_mut(), &hint).await.unwrap();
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
