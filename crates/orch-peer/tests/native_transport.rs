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
    request_keys::KeyCheck,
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
            .pin_original("w1", "original")
            .is_err(),
        "an Uncertain key cannot be pinned for an original Submit"
    );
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
    handshake_as(listener, capability, "worker", expected)
        .await
        .0
}
/// The worker side of a ready link, under one chosen worker instance id. Also
/// returns the controller instance id the link's Hello carried.
async fn handshake_as(
    listener: &tokio::net::TcpListener,
    capability: Option<u32>,
    worker: &str,
    expected: Option<&[&str]>,
) -> (BufReader<tokio::net::TcpStream>, String) {
    handshake_advertising(listener, capability, worker, expected, vec![]).await
}
/// As [`handshake_as`], with the agents this worker advertises in its Welcome.
async fn handshake_advertising(
    listener: &tokio::net::TcpListener,
    capability: Option<u32>,
    worker: &str,
    expected: Option<&[&str]>,
    agents: Vec<Agent>,
) -> (BufReader<tokio::net::TcpStream>, String) {
    let (socket, _) = listener.accept().await.unwrap();
    let mut io = BufReader::new(socket);
    let Some(Frame::Hello { instance_id, .. }) = read_frame(&mut io).await.unwrap() else {
        panic!("missing Hello");
    };
    write_frame(
        io.get_mut(),
        &Frame::Welcome {
            proto: 1,
            instance_id: worker.into(),
            name: "worker".into(),
            os: "linux".into(),
            agents,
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
    (io, instance_id)
}
async fn ready_submit(
    authority: &Arc<dyn orch_core::remote::RemoteExecutionAuthority>,
    key: &str,
) -> orch_core::remote::RemoteExecuteHandle {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(handle) = authority
                .pin_original("w1", key)
                .and_then(|()| authority.submit_original(request(key)))
            {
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

/// A real worker connection that has finished its handshake and has answered
/// a controller ping, so the link is certainly ready when this returns.
async fn ready_link(
    listener: &tokio::net::TcpListener,
    worker: &str,
) -> (BufReader<tokio::net::TcpStream>, String) {
    let (mut io, controller) = tokio::time::timeout(
        Duration::from_secs(3),
        handshake_as(listener, Some(1), worker, None),
    )
    .await
    .unwrap();
    // A controller Pong for this Ping shows its reader consumed the Pong
    // above, which is what marks the link ready.
    write_frame(io.get_mut(), &Frame::Ping).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_frame(&mut io).await.unwrap() {
                Some(Frame::Pong) => break,
                Some(Frame::Ping) => write_frame(io.get_mut(), &Frame::Pong).await.unwrap(),
                other => panic!("unexpected frame before ready: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    (io, controller)
}

/// The next Submit this worker is sent within `wait`, answering pings.
async fn next_submit(
    io: &mut BufReader<tokio::net::TcpStream>,
    wait: Duration,
) -> Option<(String, Option<u32>)> {
    tokio::time::timeout(wait, async {
        loop {
            match read_frame(io).await {
                Ok(Some(Frame::Submit {
                    exec_key,
                    execution_authority,
                    ..
                })) => break Some((exec_key, execution_authority)),
                Ok(Some(Frame::Ping)) => write_frame(io.get_mut(), &Frame::Pong).await.unwrap(),
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break None,
            }
        }
    })
    .await
    .unwrap_or(None)
}

/// Commit a real original reservation for `key` on a real SQLite storage, as
/// the runtime does before it enqueues the Submit, and return it.
async fn commit_reservation(
    storage: &orch_infra::sqlite::SqliteStorage,
    controller: &str,
    key: &str,
) -> orch_core::store::leases::restart::PeerReservation {
    use orch_core::store::{
        Caller, Entity, Lane, Principal, StorageExt,
        leases::{ClaimOutcome, NewLease, restart::*},
    };
    let caller = Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let (controller, key) = (controller.to_string(), key.to_string());
    storage
        .transaction(caller, Lane::Entities, move |u| {
            let session = u.get_restart_session()?.expect("restart session");
            let mut task = orch_core::test_support::make_task();
            task.id = "reserved-task".into();
            task.status = orch_domain::TaskStatus::InProgress;
            let mut run = orch_core::test_support::make_run();
            run.id = "reserved-run".into();
            run.task_id = "reserved-task".into();
            run.agent_id = "agent".into();
            run.status = orch_domain::RunStatus::Running;
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "reserved-task".into(),
                    agent: "agent".into(),
                    run: "reserved-run".into(),
                },
                0,
            )?
            else {
                panic!("synthetic lease held");
            };
            let reservation = PeerReservation {
                lease,
                session: session.sequence,
                controller_id: controller,
                alias: "w1".into(),
                execution_key: key,
            };
            assert_eq!(
                u.reserve_peer(&session, &reservation)?,
                ReservationOutcome::Created
            );
            Ok(reservation)
        })
        .await
        .unwrap()
}

/// One real storage, a started restart session and a prepared transport.
struct Joined {
    listener: tokio::net::TcpListener,
    transport: NativePeerRuntime,
    authority: Arc<dyn orch_core::remote::RemoteExecutionAuthority>,
    storage: orch_infra::sqlite::SqliteStorage,
    _temp: tempfile::TempDir,
}
async fn joined() -> Joined {
    use orch_core::store::{Lane, StorageExt};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    let (listener, owner) = fixture(vec![]).await;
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
    storage
        .transaction(
            orch_core::store::Caller {
                project: "p".into(),
                principal: orch_core::store::Principal::Owner {
                    identity: "synthetic".into(),
                },
            },
            Lane::Entities,
            |u| u.begin_restart_session(),
        )
        .await
        .unwrap();
    let issuer = storage.install_peer_authority(&data).unwrap();
    let mut transport = NativePeerRuntime::prepare(owner, issuer).await.unwrap();
    let authority = transport.execution_authority();
    transport.start();
    Joined {
        listener,
        transport,
        authority,
        storage,
        _temp: temp,
    }
}

/// Reservation commits while link A is the live link; link A is then replaced
/// by a different worker instance under the same alias; the original Submit
/// that the earlier commit permitted must not reach the replacement.
#[tokio::test]
async fn replaced_link_cannot_receive_a_previously_reserved_original_submit() {
    let j = joined().await;
    let (original, controller) = ready_link(&j.listener, "original-worker").await;
    // The runtime captures the link before its reservation commits.
    j.authority.pin_original("w1", "reserved").unwrap();
    let reservation = commit_reservation(&j.storage, &controller, "reserved").await;
    // The reservation is durable, and no Submit has been enqueued yet. The
    // original worker now goes away and a different instance takes the alias.
    drop(original);
    let (mut replacement, _) = ready_link(&j.listener, "replacement-worker").await;

    let result = j
        .authority
        .submit_original(request(&reservation.execution_key));
    assert!(
        result.is_err(),
        "a replaced link accepted the original Submit"
    );
    let delivered = next_submit(&mut replacement, Duration::from_secs(1)).await;
    assert!(
        delivered.is_none(),
        "the replacement worker received an original Submit reserved for the replaced link: {delivered:?}"
    );
    // The refusal is permanent for this key: the held reservation is never
    // submitted later, even once the original worker returns.
    drop(replacement);
    let (mut again, _) = ready_link(&j.listener, "original-worker").await;
    assert!(
        j.authority
            .submit_original(request(&reservation.execution_key))
            .is_err()
    );
    assert!(
        next_submit(&mut again, Duration::from_secs(1))
            .await
            .is_none()
    );
    j.transport.shutdown().await;
    j.storage.close().await.unwrap();
}

/// A reservation only permits a Submit on the link it was pinned to: with no
/// pin the original Submit is refused and nothing reaches the worker.
#[tokio::test]
async fn original_submit_without_a_pinned_link_is_refused() {
    let j = joined().await;
    let (mut link, controller) = ready_link(&j.listener, "original-worker").await;
    let reservation = commit_reservation(&j.storage, &controller, "unpinned").await;
    assert!(
        j.authority
            .submit_original(request(&reservation.execution_key))
            .is_err()
    );
    assert!(
        next_submit(&mut link, Duration::from_secs(1))
            .await
            .is_none()
    );
    j.transport.shutdown().await;
    j.storage.close().await.unwrap();
}

/// Control: the same worker instance reconnecting is the same worker, so its
/// pinned reservation is still delivered, once.
#[tokio::test]
async fn same_worker_reconnecting_still_receives_its_pinned_original_submit() {
    let j = joined().await;
    let (first, controller) = ready_link(&j.listener, "original-worker").await;
    j.authority.pin_original("w1", "reserved").unwrap();
    let reservation = commit_reservation(&j.storage, &controller, "reserved").await;
    drop(first);
    let (mut again, _) = ready_link(&j.listener, "original-worker").await;
    let _stream = j
        .authority
        .submit_original(request(&reservation.execution_key))
        .unwrap();
    assert_eq!(
        next_submit(&mut again, Duration::from_secs(3)).await,
        Some(("reserved".into(), Some(1)))
    );
    // One pin buys one Submit.
    assert!(
        j.authority
            .submit_original(request(&reservation.execution_key))
            .is_err()
    );
    j.transport.shutdown().await;
    j.storage.close().await.unwrap();
}

/// Pinning needs a ready link, and a finished key cannot be pinned again.
#[tokio::test]
async fn pin_requires_a_ready_link_and_an_unattempted_key() {
    let j = joined().await;
    assert!(j.authority.pin_original("w1", "early").is_err());
    let (_link, _) = ready_link(&j.listener, "original-worker").await;
    j.authority.pin_original("w1", "once").unwrap();
    let _stream = j.authority.submit_original(request("once")).unwrap();
    assert!(j.authority.pin_original("w1", "once").is_err());
    j.transport.shutdown().await;
    assert!(j.authority.pin_original("w1", "late").is_err());
    j.storage.close().await.unwrap();
}

/// Accept the controller's next connection as `worker`, with or without the
/// SyncState reply. With `synced = false` the link still becomes ready at the
/// first Pong, but the controller's writer holds every Submit until a SyncState
/// arrives (`synced && sync_fenced`, crates/orch-peer/src/link.rs:1125).
async fn handshake_holding_submits(
    listener: &tokio::net::TcpListener,
    worker: &str,
    synced: bool,
) -> (BufReader<tokio::net::TcpStream>, String) {
    let (socket, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut io = BufReader::new(socket);
    let Some(Frame::Hello { instance_id, .. }) = read_frame(&mut io).await.unwrap() else {
        panic!("missing Hello");
    };
    write_frame(
        io.get_mut(),
        &Frame::Welcome {
            proto: 1,
            instance_id: worker.into(),
            name: "worker".into(),
            os: "linux".into(),
            agents: vec![],
            version: None,
            execution_authority: Some(1),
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
    if synced {
        write_frame(io.get_mut(), &Frame::SyncState { items: vec![] })
            .await
            .unwrap();
    }
    write_frame(io.get_mut(), &Frame::Pong).await.unwrap();
    (io, instance_id)
}

/// The controller answers this Ping only in its live session loop, which is
/// what marks the link ready.
async fn settled(io: &mut BufReader<tokio::net::TcpStream>) {
    write_frame(io.get_mut(), &Frame::Ping).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match read_frame(io).await.unwrap() {
                Some(Frame::Pong) => break,
                Some(Frame::Ping) => write_frame(io.get_mut(), &Frame::Pong).await.unwrap(),
                other => panic!("unexpected frame while settling: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
}

/// The Submit is accepted while link A is live and sits queued, unflushed. A
/// then goes away and a different worker instance takes the alias before the
/// writer runs. The replacement must not receive it; the instance the
/// reservation was pinned to receives it exactly once when it returns.
#[tokio::test]
async fn replacement_between_enqueue_and_write_never_receives_the_original_submit() {
    let j = joined().await;
    let (mut original, controller) =
        handshake_holding_submits(&j.listener, "original-worker", false).await;
    settled(&mut original).await;
    j.authority.pin_original("w1", "queued").unwrap();
    let reservation = commit_reservation(&j.storage, &controller, "queued").await;
    let _stream = j
        .authority
        .submit_original(request(&reservation.execution_key))
        .unwrap();
    // Several writer ticks pass while the original is live but unsynced.
    assert!(
        next_submit(&mut original, Duration::from_millis(700))
            .await
            .is_none(),
        "an unsynced link received a Submit"
    );
    drop(original);
    let (mut replacement, _) =
        handshake_holding_submits(&j.listener, "replacement-worker", true).await;
    let delivered = next_submit(&mut replacement, Duration::from_millis(1500)).await;
    assert!(
        delivered.is_none(),
        "the replacement worker received an original Submit queued for the replaced link: {delivered:?}"
    );
    drop(replacement);
    let (mut again, _) = handshake_holding_submits(&j.listener, "original-worker", true).await;
    assert_eq!(
        next_submit(&mut again, Duration::from_secs(5)).await,
        Some(("queued".into(), Some(1))),
        "the pinned worker instance returning did not receive its Submit"
    );
    assert!(
        next_submit(&mut again, Duration::from_millis(700))
            .await
            .is_none(),
        "delivered twice"
    );
    j.transport.shutdown().await;
    j.storage.close().await.unwrap();
}

/// The native runtime, assembled over synthetic owner data, with the real
/// transport installed and one loopback worker that advertises `agent`. The
/// worker side only decodes: it answers Pings and records every Submit it is
/// sent, whole, so a count is a count of frames that crossed the socket.
mod owner {
    use super::*;
    use orch_engine::{
        EngineSeams, NativeRemoteDispatch, NativeRemoteError, NativeRemoteOutcome, NativeRuntime,
    };
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        process::EnvSnapshot,
        storage::{FileRemoteStore, Paths},
    };
    use std::os::unix::fs::PermissionsExt;

    pub(super) const WORKER: &str = "worker-instance-1";

    pub(super) fn holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "synthetic".into(),
        }
    }
    pub(super) fn caller() -> Caller {
        Caller {
            project: "native-owner".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }
    pub(super) fn advertised() -> Agent {
        let mut agent = orch_core::test_support::make_agent();
        agent.id = "w-agent".into();
        agent.name = "WAgent".into();
        agent.capabilities = vec!["linux".into()];
        agent
    }

    /// One accepted worker connection, read until it closes.
    pub(super) struct Worker {
        pub submits: Arc<Mutex<Vec<Frame>>>,
        _pump: tokio::task::JoinHandle<()>,
    }
    impl Worker {
        pub fn spawn(mut io: BufReader<tokio::net::TcpStream>) -> Self {
            let submits = Arc::new(Mutex::new(Vec::new()));
            let seen = submits.clone();
            let pump = tokio::spawn(async move {
                loop {
                    match read_frame(&mut io).await {
                        Ok(Some(Frame::Ping)) => {
                            if write_frame(io.get_mut(), &Frame::Pong).await.is_err() {
                                break;
                            }
                        }
                        Ok(Some(frame @ Frame::Submit { .. })) => seen.lock().unwrap().push(frame),
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    }
                }
            });
            Self {
                submits,
                _pump: pump,
            }
        }
        pub fn count(&self) -> usize {
            self.submits.lock().unwrap().len()
        }
        /// Wait, bounded, until at least `n` Submits have been decoded.
        pub async fn until(&self, n: usize) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while self.count() < n {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the Submit crossed the socket");
        }
    }
    impl Drop for Worker {
        fn drop(&mut self) {
            self._pump.abort();
        }
    }

    pub(super) struct Owner {
        pub root: tempfile::TempDir,
        pub runtime: NativeRuntime,
        pub transport: NativePeerRuntime,
        pub worker: Worker,
    }

    /// Seed two Todo tasks in the directory before any owner exists: the
    /// owner data is synthetic and isolated, in this test's own temp dir.
    pub(super) async fn seed(root: &std::path::Path, data: Arc<DataDir>, tasks: Vec<Entity>) {
        let storage =
            SqliteStorage::open(data, orch_infra::sqlite::StorageOptions::default()).unwrap();
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                for task in tasks {
                    u.create(task)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
        let _ = root;
    }

    /// The Todo task a dispatch can name.
    pub(super) fn task(id: &str, description: String) -> Entity {
        let mut task = orch_core::test_support::make_task();
        task.id = id.into();
        task.description = description;
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
        Entity::Task(Box::new(task))
    }

    /// Build the owner on `root` (tasks seeded the first time), install the
    /// real transport, and join one worker on `listener`.
    pub(super) async fn open(
        root: tempfile::TempDir,
        data: Arc<DataDir>,
        listener: &tokio::net::TcpListener,
    ) -> Owner {
        let dir = root.path();
        let image = dir.join("held-image");
        if !image.exists() {
            std::fs::copy(std::env::current_exe().unwrap(), &image).unwrap();
            std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let environment = EnvSnapshot {
            base: vec![
                ("PATH".into(), dir.as_os_str().into()),
                ("HOME".into(), dir.as_os_str().into()),
            ],
            forced: vec![],
        };
        let seams = EngineSeams {
            global_config_path: Some(dir.join("global.yml")),
            claude_prompt_directory: Some(dir.join("claude-prompts")),
            ..Default::default()
        };
        let runtime = NativeRuntime::build(dir.into(), data, caller(), image, environment, seams)
            .await
            .unwrap();
        let paths = Paths::new(dir);
        let metadata = FileRemoteStore::new(paths.clone());
        if metadata.list().await.unwrap().is_empty() {
            metadata
                .add(RemoteConfig {
                    alias: "w1".into(),
                    addr: listener.local_addr().unwrap().to_string(),
                    added_at: "now".into(),
                })
                .await
                .unwrap();
        }
        // The file daemon's liveness stands in as a lock held by this process.
        tokio::fs::write(paths.lock_path(), std::process::id().to_string())
            .await
            .unwrap();
        let mut transport =
            NativePeerRuntime::prepare(runtime.owner(), runtime.take_issuer().unwrap())
                .await
                .unwrap();
        runtime
            .install_transport(
                transport.bridge(),
                transport.execution_authority(),
                transport.take_recovered(),
            )
            .unwrap();
        transport.start();
        let (io, _controller) = tokio::time::timeout(
            Duration::from_secs(5),
            handshake_advertising(listener, Some(1), WORKER, None, vec![advertised()]),
        )
        .await
        .unwrap();
        Owner {
            root,
            runtime,
            transport,
            worker: Worker::spawn(io),
        }
    }

    impl Owner {
        /// Dispatch, retrying only while the answer is "not ready yet" (no
        /// online worker or ready link): those leave nothing behind.
        pub async fn dispatch(
            &self,
            task: &str,
            key: &str,
        ) -> std::result::Result<NativeRemoteOutcome, NativeRemoteError> {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let outcome = self
                        .runtime
                        .dispatch_remote(NativeRemoteDispatch {
                            task: task.into(),
                            agent: "w-agent@w1".into(),
                            key: format!("request-{key}-0123456789"),
                            explicit: false,
                        })
                        .await;
                    match outcome {
                        Ok(NativeRemoteOutcome::Blocked("unavailable" | "remote")) => {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        other => break other,
                    }
                }
            })
            .await
            .expect("the worker became selectable")
        }

        /// Transport first, then the owner, then the data directory, as E137
        /// contract 1 orders them. Returns the root for a reopen.
        pub async fn close(self) -> (tempfile::TempDir, Arc<DataDir>) {
            let Owner {
                root,
                runtime,
                transport,
                worker,
            } = self;
            transport.shutdown().await;
            drop(worker);
            runtime.shutdown().await;
            drop(runtime);
            let data = acquire(root.path()).await;
            (root, data)
        }
    }

    /// A fresh guard on the root's data directory, once every earlier holder
    /// has released it. A restart session is issued once per guard, so a
    /// directory that was seeded with one needs a new guard before an owner.
    pub(super) async fn acquire(root: &std::path::Path) -> Arc<DataDir> {
        let path = root.join("data");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(data) = DataDir::acquire(&path, &holder()) {
                    break Arc::new(data);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the previous holder released its data directory")
    }

    /// A Retrying task whose retry is already due, so that a claim would
    /// consume the retry row: only a refusal leaves it in place.
    pub(super) fn retrying(id: &str, description: String) -> Entity {
        let Entity::Task(mut task) = task(id, description) else {
            unreachable!()
        };
        task.status = orch_domain::TaskStatus::Retrying;
        task.attempts = 1;
        Entity::Task(task)
    }
    pub(super) async fn seed_retry(data: Arc<DataDir>, task: &str) {
        let storage =
            SqliteStorage::open(data, orch_infra::sqlite::StorageOptions::default()).unwrap();
        let task = task.to_owned();
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.put_retry(&orch_core::store::retries::Retry {
                    task,
                    attempt: 1,
                    due_at: 1,
                    error: "seeded".into(),
                })
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
    }

    /// The identity of the closed reservation seeded beside the dispatches.
    pub(super) const CLOSED_TASK: &str = "tsk_closed";
    pub(super) const CLOSED_KEY: &str = "tombstone/key";

    /// Seed one identifiable, retired reservation through the real port: a
    /// claimed run, an uncertain reservation committed on its own, and the
    /// close that retires it. Discovery omits it from then on, so only an
    /// exact lookup or a read of the whole relation can see it again.
    pub(super) async fn seed_closed(data: Arc<DataDir>) -> PeerReservation {
        use orch_core::store::{
            finish::{RunFinish, RunOutcome, RunResult, TaskFinish, TotalsDelta},
            leases::restart::PeerReservationState,
        };
        let storage =
            SqliteStorage::open(data, orch_infra::sqlite::StorageOptions::default()).unwrap();
        let (session, lease, task) = storage
            .transaction(caller(), Lane::Entities, |u| {
                let session = u.begin_restart_session()?;
                let mut task = orch_core::test_support::make_task();
                task.id = CLOSED_TASK.into();
                task.status = orch_domain::TaskStatus::InProgress;
                let task = u.create(Entity::Task(Box::new(task)))?;
                let mut run = orch_core::test_support::make_run();
                run.id = "run_closed".into();
                run.task_id = CLOSED_TASK.into();
                run.agent_id = "closed-agent".into();
                let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(run, 0)?
                else {
                    panic!("the closed run's lease is held")
                };
                Ok((session, lease, task))
            })
            .await
            .unwrap();
        let reservation = PeerReservation {
            lease: lease.clone(),
            session: session.sequence,
            controller_id: "controller-closed".into(),
            alias: "w1".into(),
            execution_key: CLOSED_KEY.into(),
        };
        let (current, original) = (session.clone(), reservation.clone());
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.reserve_peer(&current, &original)
            })
            .await
            .unwrap();
        let Entity::Task(mut next) = task.entity else {
            panic!("expected the closed task")
        };
        next.status = orch_domain::TaskStatus::Cancelled;
        let finish = RunFinish {
            run: lease.run,
            lineage: lease.lineage,
            epoch: lease.epoch,
            outcome: RunOutcome {
                status: orch_domain::RunStatus::Cancelled,
                finished_at: "2026-11-30T00:00:00Z".into(),
                error: None,
                error_kind: None,
                tokens: None,
            },
            usage: Default::default(),
            result: Some(RunResult {
                summary: "closed before the oversize refusal".into(),
            }),
            task: Some(TaskFinish {
                next: *next,
                expected: task.revision,
            }),
            agent: None,
            retry: None,
            totals: TotalsDelta {
                runs: 1,
                ..Default::default()
            },
            remove_workspace: false,
        };
        let (current, original) = (session, reservation.clone());
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.close_peer(&current, &original, &finish, 1)
            })
            .await
            .unwrap();
        let view = storage.read(caller()).await.unwrap();
        let stored = view
            .read_peer_reservation(&reservation.alias, &reservation.execution_key)
            .await
            .unwrap()
            .expect("the seeded reservation is stored");
        assert_eq!(stored.reservation, reservation);
        assert_eq!(stored.state, PeerReservationState::Closed);
        assert!(
            view.read_peer_discovery().await.unwrap().is_empty(),
            "discovery is blind to a closed reservation: it cannot witness it"
        );
        drop(view);
        storage.close().await.unwrap();
        reservation
    }

    /// One stored value with its storage class and every byte kept: a TEXT
    /// holding a NUL keeps what follows it, and TEXT and BLOB of the same
    /// bytes are different. REAL is its bit pattern.
    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    pub(super) enum Cell {
        Null,
        Integer(i64),
        Real(u64),
        Text(Vec<u8>),
        Blob(Vec<u8>),
    }

    impl Cell {
        pub(super) fn text(text: &str) -> Cell {
            Cell::Text(text.as_bytes().to_vec())
        }
    }

    pub(super) type Row = Vec<Cell>;
    pub(super) type Inventory = std::collections::BTreeMap<String, Vec<Row>>;

    /// Every row of every application table in the directory, each declared
    /// column typed and byte-exact, the rows of a table sorted and duplicates
    /// kept. Read while no owner holds the directory; the caller's guard keeps
    /// any other off. It does not read SQLite's own tables, the implicit rowid
    /// of a table that has one, or any file outside the database.
    pub(super) fn inventory(data: &DataDir) -> Inventory {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let tables: Vec<String> = conn
            .prepare(
                "SELECT name FROM sqlite_schema WHERE type='table' \
                 AND name NOT LIKE 'sqlite_%' ORDER BY name",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        let mut inventory = Inventory::new();
        for table in tables {
            let columns: Vec<String> = conn
                .prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")
                .unwrap()
                .query_map([&table], |row| row.get(0))
                .unwrap()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
            let select = columns
                .iter()
                .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let mut rows: Vec<Row> = conn
                .prepare(&format!(
                    "SELECT {select} FROM \"{}\"",
                    table.replace('"', "\"\"")
                ))
                .unwrap()
                .query_map([], |row| {
                    Ok((0..columns.len())
                        .map(|at| {
                            let value = row.get_ref(at).unwrap();
                            match format!("{:?}", value.data_type()).as_str() {
                                "Null" => Cell::Null,
                                "Integer" => Cell::Integer(value.as_i64().unwrap()),
                                "Real" => Cell::Real(value.as_f64().unwrap().to_bits()),
                                "Text" => Cell::Text(value.as_bytes().unwrap().to_vec()),
                                "Blob" => Cell::Blob(value.as_bytes().unwrap().to_vec()),
                                other => panic!("unknown storage class {other}"),
                            }
                        })
                        .collect::<Row>())
                })
                .unwrap()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
            rows.sort();
            inventory.insert(table, rows);
        }
        inventory
    }

    /// Change the directory with one statement, while no owner holds it: the
    /// sensitivity control for the inventory, never a path a product takes.
    pub(super) fn tamper(data: &DataDir, statement: &str) {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        assert_eq!(conn.execute(statement, []).unwrap(), 1, "{statement}");
    }

    /// The rows of `rows` that `other` does not account for: a row held twice
    /// here and once there is one row left over.
    pub(super) fn surplus(rows: &[Row], other: &[Row]) -> Vec<Row> {
        let mut spare = std::collections::BTreeMap::<&Row, usize>::new();
        for row in other {
            *spare.entry(row).or_default() += 1;
        }
        rows.iter()
            .filter(|row| match spare.get_mut(row) {
                Some(count) if *count > 0 => {
                    *count -= 1;
                    false
                }
                _ => true,
            })
            .cloned()
            .collect()
    }

    /// The tables whose rows differ between two inventories, with the rows
    /// each side holds that the other does not, multiplicity counted.
    pub(super) fn difference(
        before: &Inventory,
        after: &Inventory,
    ) -> std::collections::BTreeMap<String, (Vec<Row>, Vec<Row>)> {
        let empty = Vec::new();
        before
            .keys()
            .chain(after.keys())
            .filter_map(|table| {
                let (was, now) = (
                    before.get(table).unwrap_or(&empty),
                    after.get(table).unwrap_or(&empty),
                );
                let (removed, added) = (surplus(was, now), surplus(now, was));
                (!removed.is_empty() || !added.is_empty())
                    .then(|| (table.clone(), (removed, added)))
            })
            .collect()
    }

    /// How SQLite's quote() renders the closed row's controller: the rendering
    /// the first version of this fixture compared, which stops at a NUL.
    pub(super) fn quoted_controller(data: &DataDir) -> String {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        conn.query_row(
            "SELECT quote(controller_id) FROM peer_reservations WHERE state='closed'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    /// The seeded closed reservation, looked up by the identity it was
    /// created under, while no owner holds the directory.
    pub(super) async fn lookup(
        data: Arc<DataDir>,
        closed: &PeerReservation,
    ) -> Option<orch_core::store::leases::restart::PeerReservationRecord> {
        let storage =
            SqliteStorage::open(data, orch_infra::sqlite::StorageOptions::default()).unwrap();
        let view = storage.read(caller()).await.unwrap();
        let stored = view
            .read_peer_reservation(&closed.alias, &closed.execution_key)
            .await
            .unwrap();
        drop(view);
        storage.close().await.unwrap();
        stored
    }

    /// The seeded reservation is found by its original identity, whole, and
    /// still closed.
    pub(super) async fn assert_closed(data: Arc<DataDir>, closed: &PeerReservation) {
        use orch_core::store::leases::restart::PeerReservationState;
        let stored = lookup(data, closed)
            .await
            .expect("the seeded reservation is found by its original identity");
        assert_eq!(&stored.reservation, closed);
        assert_eq!(stored.state, PeerReservationState::Closed);
    }

    /// Every durable row a refused dispatch must leave exactly as it found it.
    #[derive(Debug, PartialEq)]
    pub(super) struct Durable {
        pub tasks: Vec<orch_core::store::Record>,
        pub runs: Vec<orch_core::store::Record>,
        pub leases: Vec<orch_core::store::leases::Lease>,
        pub reservations: Vec<orch_core::store::leases::restart::PeerDiscovery>,
        pub retries: Vec<orch_core::store::retries::Retry>,
        pub key: orch_core::store::request_keys::KeyCheck,
    }

    /// Read the directory while no owner holds it, and look the request key
    /// up without recording it.
    pub(super) async fn durable(data: Arc<DataDir>, key: &str) -> Durable {
        use orch_core::store::{Filter, PageRequest, request_keys::RequestScope};
        let storage =
            SqliteStorage::open(data, orch_infra::sqlite::StorageOptions::default()).unwrap();
        let view = storage.read(caller()).await.unwrap();
        let rows = |filter: Filter| {
            let view = &view;
            async move {
                let mut request = PageRequest::default();
                let mut rows = Vec::new();
                loop {
                    let page = view.list(&filter, &request).await.unwrap();
                    rows.extend(page.items);
                    match page.next_cursor {
                        Some(cursor) => request.cursor = Some(cursor),
                        None => break rows,
                    }
                }
            }
        };
        let tasks = rows(Filter::Tasks {
            status: None,
            goal: None,
        })
        .await;
        let runs = rows(Filter::Runs {
            task: None,
            agent: None,
        })
        .await;
        let mut retries = Vec::new();
        let mut after = None;
        loop {
            let page = view.read_retries(after.as_ref(), 100).await.unwrap();
            retries.extend(page.rows);
            match page.next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        let leases = view.read_leases().await.unwrap();
        let reservations = view.read_peer_discovery().await.unwrap();
        drop(view);
        let scope = RequestScope::of(&caller(), &format!("request-{key}-0123456789")).unwrap();
        let key = storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.check_request_key(&scope, "run.start", &"0".repeat(64), 1_000)
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
        Durable {
            tasks,
            runs,
            leases,
            reservations,
            retries,
            key,
        }
    }

    pub(super) fn root() -> (tempfile::TempDir, Arc<DataDir>) {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        (root, data)
    }
}

/// The actual oversize branch, on a real link and the real codec's measure:
/// a due retry for the oversized task, and everything else the directory
/// holds, is byte-for-byte what it was before the refusal, and the request key
/// was never recorded. A retired reservation seeded beside it is part of that:
/// every declared column of every application table is compared, typed and
/// byte for byte, so a closed row, which discovery never lists, cannot change
/// unseen, and is still found under the identity it was created with. The
/// refusal is the only reason: the same dispatch of a small task beside it
/// commits, and consumes its own retry.
#[tokio::test]
async fn an_oversized_dispatch_changes_no_durable_row_and_a_fitting_one_beside_it_does() {
    use orch_engine::NativeRemoteOutcome as Outcome;
    let (root, data) = owner::root();
    owner::seed(
        root.path(),
        data.clone(),
        vec![
            owner::retrying("tsk_wide", "\\".repeat(560_000)),
            owner::retrying("tsk_fits", "small".into()),
        ],
    )
    .await;
    owner::seed_retry(data.clone(), "tsk_wide").await;
    owner::seed_retry(data.clone(), "tsk_fits").await;
    // Seeding the closed reservation starts a restart session, which a guard
    // may do once: the owner below takes a new guard, as a restarted daemon does.
    let closed = owner::seed_closed(data).await;
    let data = owner::acquire(root.path()).await;
    let before = owner::durable(data.clone(), "wide").await;
    assert_eq!(before.retries.len(), 2, "both retries are seeded and due");
    assert!(matches!(before.key, KeyCheck::New));
    assert!(before.leases.is_empty() && before.reservations.is_empty());
    let inventory_before = owner::inventory(&data);
    let [row] = &inventory_before["peer_reservations"][..] else {
        panic!("the directory holds exactly the seeded reservation");
    };
    for identity in [
        closed.lease.task.as_str(),
        closed.lease.run.as_str(),
        closed.controller_id.as_str(),
        closed.alias.as_str(),
        closed.execution_key.as_str(),
        "closed",
    ] {
        assert!(
            row.contains(&owner::Cell::text(identity)),
            "{identity} is in {row:?}"
        );
    }
    owner::assert_closed(data.clone(), &closed).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let e = owner::open(root, data, &listener).await;
    let wide = e.dispatch("tsk_wide", "wide").await.unwrap();
    assert!(matches!(wide, Outcome::Unsendable(_)), "{wide:?}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(e.worker.count(), 0, "nothing was put on the wire");
    let (root, data) = e.close().await;
    // Task rows with their revisions, runs, leases, original reservations,
    // retry rows and the request key: all unchanged.
    let after = owner::durable(data.clone(), "wide").await;
    assert_eq!(after, before);
    // The seeded closed record is still addressable under its original
    // identity, whole and still closed.
    owner::assert_closed(data.clone(), &closed).await;
    // So is every declared column of every application table, closed
    // reservations included, typed and byte for byte, except the restart
    // session that the owner's own startup issued, which is not the refusal's:
    // one new session row, the head moved to it, nothing else.
    let inventory_after = owner::inventory(&data);
    assert_eq!(
        inventory_after["peer_reservations"], inventory_before["peer_reservations"],
        "the retired reservation, row for row"
    );
    let changed = owner::difference(&inventory_before, &inventory_after);
    assert_eq!(
        changed.keys().map(String::as_str).collect::<Vec<_>>(),
        ["restart_head", "restart_sessions"],
        "{changed:#?}"
    );
    use owner::Cell::Integer;
    let (removed, added) = &changed["restart_head"];
    assert_eq!(
        (removed.as_slice(), added.as_slice()),
        (
            &[vec![Integer(1), Integer(1)]][..],
            &[vec![Integer(1), Integer(2)]][..]
        )
    );
    let (removed, added) = &changed["restart_sessions"];
    assert!(removed.is_empty(), "{removed:?}");
    let [session] = &added[..] else {
        panic!("exactly one session was issued: {added:?}")
    };
    assert!(
        matches!(&session[..], [Integer(2), _, _, Integer(1)]),
        "session 2 follows the seeded session 1: {session:?}"
    );
    // The control: the fitting task is claimed on the same fixture, which
    // consumes its due retry, so the unchanged retry above is the refusal's.
    let e = owner::open(root, data, &listener).await;
    assert!(matches!(
        e.dispatch("tsk_fits", "fits").await.unwrap(),
        Outcome::Submitted { .. }
    ));
    e.worker.until(1).await;
    let (_root, data) = e.close().await;
    let claimed = owner::durable(data.clone(), "wide").await;
    let retried: Vec<_> = claimed.retries.iter().map(|r| r.task.as_str()).collect();
    assert_eq!(retried, ["tsk_wide"], "only the claimed task's retry went");
    assert_eq!(claimed.leases.len(), 1);
    // The same comparison sees a real claim: the retired row is still its
    // original self beside the claim's own new reservation.
    let inventory_claimed = owner::inventory(&data);
    let (removed, added) =
        &owner::difference(&inventory_after, &inventory_claimed)["peer_reservations"];
    assert!(removed.is_empty(), "{removed:?}");
    assert_eq!(added.len(), 1, "the claim's own reservation: {added:?}");
    assert!(
        inventory_claimed["peer_reservations"].contains(&inventory_before["peer_reservations"][0]),
        "the retired reservation survived the claim unchanged"
    );
    owner::assert_closed(data.clone(), &closed).await;
    // Sensitivity: a change to the seeded closed row alone is seen by the
    // inventory, one table and one row replaced, and is not seen by the
    // discovery snapshot the comparison used to rely on.
    //
    // First a rewrite that SQLite's quote() cannot show: the text up to an
    // embedded NUL is unchanged and only what follows it differs. The first
    // rewrite appends a suffix past the NUL to the original controller, the
    // second changes that suffix. The rendering the first version of this
    // fixture used reads the original and both rewrites as the same text, so
    // they were one row to it. The typed, byte-exact rows tell them apart.
    let one_row_replaced = |was: &owner::Inventory, now: &owner::Inventory| {
        let changed = owner::difference(was, now);
        assert_eq!(
            changed.keys().map(String::as_str).collect::<Vec<_>>(),
            ["peer_reservations"],
            "{changed:#?}"
        );
        let (removed, added) = changed["peer_reservations"].clone();
        assert_eq!((removed.len(), added.len()), (1, 1), "{changed:#?}");
        (
            removed.into_iter().next().unwrap(),
            added.into_iter().next().unwrap(),
        )
    };
    let controller = |suffix: &str| {
        format!(
            "UPDATE peer_reservations SET controller_id=\
             CAST(X'636F6E74726F6C6C65722D636C6F73656400' || X'{suffix}' AS TEXT) \
             WHERE state='closed'"
        )
    };
    let quoted_original = owner::quoted_controller(&data);
    assert_eq!(quoted_original, "'controller-closed'");
    owner::tamper(&data, &controller("41"));
    let inventory_nul_a = owner::inventory(&data);
    assert_eq!(owner::quoted_controller(&data), quoted_original);
    let (_, added) = one_row_replaced(&inventory_claimed, &inventory_nul_a);
    assert!(
        added.contains(&owner::Cell::Text(b"controller-closed\0A".to_vec())),
        "{added:?}"
    );
    owner::tamper(&data, &controller("42"));
    let inventory_nul_b = owner::inventory(&data);
    assert_eq!(owner::quoted_controller(&data), quoted_original);
    let (_, added) = one_row_replaced(&inventory_nul_a, &inventory_nul_b);
    assert!(
        added.contains(&owner::Cell::Text(b"controller-closed\0B".to_vec())),
        "{added:?}"
    );
    // The ordinary rewrite, a visibly different controller.
    owner::tamper(
        &data,
        "UPDATE peer_reservations SET controller_id='controller-tampered' WHERE state='closed'",
    );
    let inventory_tampered = owner::inventory(&data);
    let (removed, added) = one_row_replaced(&inventory_nul_b, &inventory_tampered);
    assert!(
        removed.contains(&owner::Cell::Text(b"controller-closed\0B".to_vec()))
            && added.contains(&owner::Cell::text("controller-tampered")),
        "{removed:?} {added:?}"
    );
    // And a deletion.
    owner::tamper(&data, "DELETE FROM peer_reservations WHERE state='closed'");
    let inventory_gone = owner::inventory(&data);
    let (removed, added) =
        &owner::difference(&inventory_tampered, &inventory_gone)["peer_reservations"];
    assert_eq!(
        (removed.len(), added.len()),
        (1, 0),
        "a deleted closed row is seen"
    );
    assert!(
        owner::lookup(data.clone(), &closed).await.is_none(),
        "and it is no longer found under its original identity"
    );
    assert_eq!(
        owner::durable(data, "wide").await,
        claimed,
        "discovery, leases, runs and the rest do not notice any of these changes"
    );
}

/// The inventory counts a row as many times as it is stored, and tells a TEXT
/// from a BLOB of the same bytes and a value past a NUL from the value before.
#[test]
fn the_inventory_compares_multiplicity_storage_class_and_bytes_past_a_nul() {
    use owner::Cell::{Blob, Integer, Null, Text};
    let row = |cell| vec![cell, Integer(1)];
    let one = vec![row(Text(b"a".to_vec()))];
    let two = vec![row(Text(b"a".to_vec())), row(Text(b"a".to_vec()))];
    assert_eq!(owner::surplus(&two, &one), one);
    assert!(owner::surplus(&one, &two).is_empty());
    assert!(owner::surplus(&two, &two).is_empty());
    for (a, b) in [
        (Text(b"a".to_vec()), Blob(b"a".to_vec())),
        (Text(b"a\0x".to_vec()), Text(b"a\0y".to_vec())),
        (Text(b"a\0x".to_vec()), Text(b"a".to_vec())),
        (Integer(0), Null),
    ] {
        assert_eq!(
            owner::surplus(&[row(a.clone())], &[row(b.clone())]),
            [row(a)]
        );
        assert_eq!(owner::surplus(&[row(b.clone())], &[]), [row(b)]);
    }
}

/// G7's positive control on a real link: one dispatch commits one claim and
/// puts exactly one decoded Submit on the selected worker's socket; the same
/// key again, and a reopen of the same directory, put no second one there; and
/// the oversized request beside it is refused with nothing queued or sent.
#[tokio::test]
async fn one_real_dispatch_sends_exactly_one_submit_and_replay_and_reopen_send_none() {
    use orch_engine::NativeRemoteOutcome as Outcome;
    let (root, data) = owner::root();
    // 560k backslashes are under the 1 MiB frame as characters and over it
    // once escaped, so only the real codec's measure can tell the two apart.
    owner::seed(
        root.path(),
        data.clone(),
        vec![
            owner::task("tsk_ok", "small".into()),
            owner::task("tsk_wide", "\\".repeat(560_000)),
            owner::task("tsk_after", "later".into()),
        ],
    )
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let e = owner::open(root, data, &listener).await;

    // Positive control: committed, then exactly one Submit for that run.
    let Outcome::Submitted { run, agent, .. } = e.dispatch("tsk_ok", "one").await.unwrap() else {
        panic!("not submitted")
    };
    assert_eq!(agent, "w-agent@w1");
    e.worker.until(1).await;
    {
        let submits = e.worker.submits.lock().unwrap();
        let Frame::Submit {
            exec_key,
            agent_id,
            execution_authority,
            ..
        } = &submits[0]
        else {
            unreachable!()
        };
        assert_eq!(
            (exec_key.as_str(), agent_id.as_str(), *execution_authority),
            (run.as_str(), "w-agent", Some(1))
        );
    }
    // The same key is its receipt: no second claim, no second frame.
    assert_eq!(
        e.dispatch("tsk_ok", "one").await.unwrap(),
        Outcome::Replay(Some(run.clone()))
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(e.worker.count(), 1, "the replay sent nothing");

    // The same fixture, the oversized request: refused before any pin or
    // claim, and nothing reaches the worker.
    let wide = e.dispatch("tsk_wide", "wide").await.unwrap();
    assert!(matches!(wide, Outcome::Unsendable(_)), "{wide:?}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(e.worker.count(), 1, "the oversized request sent nothing");

    // Transport first, then the owner; the same directory reopens.
    let (root, data) = e.close().await;
    let e = owner::open(root, data, &listener).await;
    assert_eq!(
        e.dispatch("tsk_ok", "one").await.unwrap(),
        Outcome::Replay(Some(run))
    );
    // A fresh key waits for the held lease's recovery; it is never a resend.
    assert_eq!(
        e.dispatch("tsk_after", "after").await.unwrap(),
        Outcome::Blocked("recovery")
    );
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(e.worker.count(), 0, "the reopened link was sent nothing");
    let (root, data) = e.close().await;
    // The oversized task was never claimed, whatever the key.
    let storage = SqliteStorage::open(data, orch_infra::sqlite::StorageOptions::default()).unwrap();
    let view = storage.read(owner::caller()).await.unwrap();
    assert_eq!(view.read_leases().await.unwrap().len(), 1);
    for task in ["tsk_wide", "tsk_after"] {
        let row = view.get(EntityKind::Task, task).await.unwrap().unwrap();
        assert!(
            matches!(&row.entity, Entity::Task(t) if t.status == orch_domain::TaskStatus::Todo && t.attempts == 0 && t.assignee.is_none()),
            "{task}"
        );
    }
    drop(view);
    storage.close().await.unwrap();
    drop(root);
}
