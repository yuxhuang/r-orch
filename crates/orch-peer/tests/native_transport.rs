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
use orch_engine::peer_facade::{LinkTicket, PeerFacade, PeerStartup};
use orch_infra::sqlite::SqliteStorage;
use orch_peer::{
    NativePeerRuntime,
    codec::{read_frame, write_frame},
    protocol::Frame,
};
use tokio::io::BufReader;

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
        Ok(vec![])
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
    tokio::time::timeout(HANG_LIMIT, async {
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
    tokio::time::timeout(CLOSE_LIMIT, peer)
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
    tokio::time::timeout(HANG_LIMIT, async {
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
    let mut io = tokio::time::timeout(HANG_LIMIT, handshake(&listener, Some(1)))
        .await
        .unwrap();
    let (current, reservation) = storage
        .transaction(native_caller(), Lane::Entities, |unit| {
            let current = unit.begin_restart_session()?;
            let mut task = orch_core::test_support::make_task();
            task.id = "task".into();
            task.status = orch_domain::TaskStatus::InProgress;
            // A claim sets the task's count and the run's attempt together,
            // and the closing transaction compares them.
            task.attempts = 1;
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
    tokio::time::timeout(HANG_LIMIT, async {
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
    let binding = tokio::time::timeout(HANG_LIMIT, async {
        loop {
            if let Ok(binding) = authority.original_binding("w1", "fresh") {
                assert!(matches!(&binding, orch_core::store::leases::restart::ExecutionIdentity::PeerV2 { worker_task_id, session: actual, .. } if worker_task_id == "tsk_original" && actual == &session));
                break binding;
            }
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert!(bridge.submit(request("fresh")).is_err());

    // A worker's result closes only a bound row. The pinned `Submitted` alone
    // allows the one `Reserve`, sent as a plain Attach.
    authority
        .observe(PeerTransition {
            project: native_caller().project,
            current: current.clone(),
            prior: None,
            lease: reservation.lease.clone(),
            evidence: binding.clone(),
            action: PeerAction::Reserve,
        })
        .await
        .expect("Submitted allows one Reserve");
    assert!(matches!(
        tokio::time::timeout(HANG_LIMIT, read_frame(&mut io))
            .await
            .expect("a plain Attach in time")
            .expect("readable frame"),
        Some(Frame::Attach {
            authority_challenge: None,
            ..
        })
    ));
    let (session_row, original, evidence) = (current.clone(), reservation.clone(), binding.clone());
    storage
        .transaction(native_caller(), Lane::Entities, move |unit| {
            unit.bind_peer(&session_row, &original, &evidence)
        })
        .await
        .expect("bind the original execution");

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
    tokio::time::timeout(HANG_LIMIT, async {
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
    let (observed, ()) =
        tokio::time::timeout(HANG_LIMIT, async { tokio::join!(observation, reply) })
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
        matches!(tokio::time::timeout(HANG_LIMIT, read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::FinishedAck { exec_key }) if exec_key == "fresh")
    );
    assert!(authority.original_binding("w1", "fresh").is_err());
    owner
        .refuse_lookup
        .store(false, std::sync::atomic::Ordering::Release);
    drop(io);
    let mut io = tokio::time::timeout(
        HANG_LIMIT,
        handshake_with_active(&listener, Some(1), Some(&[])),
    )
    .await
    .unwrap();
    write_frame(io.get_mut(), &hint).await.unwrap();
    assert!(
        matches!(tokio::time::timeout(HANG_LIMIT, read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::FinishedAck { exec_key }) if exec_key == "fresh")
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
    let mut io = tokio::time::timeout(HANG_LIMIT, handshake(&listener, None))
        .await
        .unwrap();
    let authority = transport.execution_authority();
    let bridge = transport.bridge();
    let mut handle = bridge.submit(request("legacy")).unwrap();
    assert!(authority.submit_original(request("native")).is_err());
    assert!(
        matches!(tokio::time::timeout(HANG_LIMIT, read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::Submit { exec_key, execution_authority: None, .. }) if exec_key == "legacy")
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
        matches!(tokio::time::timeout(HANG_LIMIT, handle.events.next()).await.unwrap(), Some(RemoteRunEvent::Finished(orch_core::remote::RemoteOutcome::Failed { error, .. })) if error.contains("synthetic refusal"))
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
    let mut io = tokio::time::timeout(HANG_LIMIT, handshake(&listener, Some(1)))
        .await
        .unwrap();
    let authority = transport.execution_authority();
    let bridge = transport.bridge();
    let _stream = ready_submit(&authority, "drop").await;
    drop(transport);
    assert!(authority.submit_original(request("after")).is_err());
    assert!(bridge.submit(request("after")).is_err());
    tokio::time::timeout(CLOSE_LIMIT, async {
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
        RemoteRecovery::Bound(binding.clone(), 0),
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
    let (socket, _) = tokio::time::timeout(HANG_LIMIT, listener.accept())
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
    tokio::time::timeout(HANG_LIMIT, async {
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
        tokio::time::timeout(HANG_LIMIT, async {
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
        RemoteRecovery::Bound(
            orch_core::store::leases::restart::ExecutionIdentity::Peer {
                alias: "w1".into(),
                execution_key: "legacy".into(),
                session: "discovery".into(),
            },
            0,
        ),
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
    let mut io = tokio::time::timeout(HANG_LIMIT, handshake(&listener, Some(1)))
        .await
        .unwrap();
    let mut stream = ready_submit(&authority, "lost-ack").await;
    assert!(
        matches!(tokio::time::timeout(HANG_LIMIT, read_frame(&mut io)).await.unwrap().unwrap(), Some(Frame::Submit { exec_key, .. }) if exec_key == "lost-ack")
    );
    drop(io); // Original write happened; no Submitted acknowledgement reached us.
    assert!(authority.original_binding("w1", "lost-ack").is_err());
    let (socket, _) = tokio::time::timeout(HANG_LIMIT, listener.accept())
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
    tokio::time::timeout(HANG_LIMIT, async {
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
    let (mut io, controller) =
        tokio::time::timeout(HANG_LIMIT, handshake_as(listener, Some(1), worker, None))
            .await
            .unwrap();
    // A controller Pong for this Ping shows its reader consumed the Pong
    // above, which is what marks the link ready.
    write_frame(io.get_mut(), &Frame::Ping).await.unwrap();
    tokio::time::timeout(HANG_LIMIT, async {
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
        next_submit(&mut again, HANG_LIMIT).await,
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
    let (socket, _) = tokio::time::timeout(HANG_LIMIT, listener.accept())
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
    tokio::time::timeout(HANG_LIMIT, async {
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
        next_submit(&mut again, HANG_LIMIT).await,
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
    use orch_core::store::leases::restart::PeerReservationState;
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
            tokio::time::timeout(HANG_LIMIT, async {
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
        // Dispatch on: a new database has no saved state, which is off (R44).
        // A fixture seed only. Callers that dispatch need it served; the setup
        // is shared with a negative that fails at the link, before any dispatch.
        storage
            .saved_dispatch(caller())
            .expect("the owner may open its own saved switch")
            .save(true)
            .await
            .expect("the fixture saves dispatch on");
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
        let (runtime, transport, io) = open_socket(root.path(), data, listener).await;
        Owner {
            root,
            runtime,
            transport,
            worker: Worker::spawn(io),
        }
    }

    async fn open_socket(
        dir: &std::path::Path,
        data: Arc<DataDir>,
        listener: &tokio::net::TcpListener,
    ) -> (
        NativeRuntime,
        NativePeerRuntime,
        BufReader<tokio::net::TcpStream>,
    ) {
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
            HANG_LIMIT,
            handshake_advertising(listener, Some(1), WORKER, None, vec![advertised()]),
        )
        .await
        .unwrap();
        (runtime, transport, io)
    }

    async fn progress_snapshot(
        runtime: &NativeRuntime,
        run: &str,
    ) -> (
        orch_domain::RunStatus,
        Vec<orch_core::store::events::SequencedEvent>,
        PeerReservationState,
    ) {
        let run = run.to_owned();
        runtime
            .read(caller(), move |view| {
                Box::pin(async move {
                    let row = view
                        .get(EntityKind::Run, &run)
                        .await
                        .expect("read the durable run")
                        .expect("the original run exists");
                    let Entity::Run(entity) = row.entity else {
                        panic!("the durable record is a run");
                    };
                    let events = view
                        .read_events(&run, 0, 10)
                        .await
                        .expect("read durable events");
                    let reservation = view
                        .read_peer_reservation("w1", &run)
                        .await
                        .expect("read the durable reservation")
                        .expect("the original reservation exists");
                    (entity.status, events, reservation.state)
                })
            })
            .await
            .expect("read from the controller's SQLite writer")
    }

    async fn next_protocol_frame(io: &mut BufReader<tokio::net::TcpStream>) -> Frame {
        tokio::time::timeout(HANG_LIMIT, async {
            loop {
                match read_frame(io)
                    .await
                    .expect("read controller frame")
                    .expect("live socket")
                {
                    Frame::Ping => write_frame(io.get_mut(), &Frame::Pong)
                        .await
                        .expect("heartbeat"),
                    frame => return frame,
                }
            }
        })
        .await
        .expect("controller protocol progress")
    }

    async fn socket_fence(io: &mut BufReader<tokio::net::TcpStream>, run: &str) {
        write_frame(io.get_mut(), &Frame::Ping)
            .await
            .expect("enqueue the fence");
        loop {
            match next_protocol_frame(io).await {
                Frame::Pong => return,
                Frame::Attach {
                    exec_key,
                    authority_challenge: None,
                    ..
                } => assert_eq!(exec_key, run),
                frame => panic!("unexpected frame before the fence: {frame:?}"),
            }
        }
    }

    // Hosted only: the real joined controller admits one remote dispatch.
    #[tokio::test]
    async fn replacement_worker_cannot_change_progress_and_original_replay_is_durable_before_ack() {
        use orch_core::adapter::{AgentEvent, AgentEventKind};
        use orch_domain::RunStatus;

        let (root, data) = root();
        let task = "tsk_replay_custody";
        seed(
            root.path(),
            data.clone(),
            vec![self::task(task, "original".into())],
        )
        .await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("synthetic listener");
        let (runtime, transport, mut io) = open_socket(root.path(), data, &listener).await;
        socket_fence(&mut io, "").await;

        let outcome = runtime
            .dispatch_remote(NativeRemoteDispatch {
                task: task.into(),
                agent: "w-agent@w1".into(),
                key: "replacement-custody-0123456789".into(),
                explicit: false,
            })
            .await
            .expect("admit the original remote claim");
        let NativeRemoteOutcome::Submitted { run, .. } = outcome else {
            panic!("the original claim enqueues one Submit: {outcome:?}");
        };
        assert!(matches!(next_protocol_frame(&mut io).await,
            Frame::Submit { exec_key, execution_authority: Some(1), .. } if exec_key == run));
        let session = format!("{WORKER}:{}", "a".repeat(32));
        let mirror = "tsk_original_mirror";
        write_frame(
            io.get_mut(),
            &Frame::Submitted {
                exec_key: run.clone(),
                worker_task_id: mirror.into(),
                execution_session: Some(session.clone()),
            },
        )
        .await
        .expect("the original worker acknowledges");
        let running = Frame::State {
            exec_key: run.clone(),
            state: "running".into(),
            reason: None,
            worker_task_id: Some(mirror.into()),
        };
        let event = |seq, text| Frame::Event {
            exec_key: run.clone(),
            seq,
            event: AgentEvent::new(
                AgentEventKind::Output,
                "2027-01-01T00:00:00Z",
                serde_json::json!({"text": text}),
            ),
        };
        write_frame(io.get_mut(), &event(1, "first"))
            .await
            .expect("first event");
        let initial = tokio::time::timeout(HANG_LIMIT, async {
            loop {
                let snapshot = progress_snapshot(&runtime, &run).await;
                if snapshot.0 == RunStatus::Preparing
                    && snapshot.1.len() == 1
                    && snapshot.2 == PeerReservationState::Bound
                {
                    break snapshot;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the real writer stores original progress");
        assert_eq!(initial.1[0].seq, 1);
        drop(io);

        let active = [run.as_str()];
        let (mut replacement, _) = tokio::time::timeout(
            HANG_LIMIT,
            handshake_as(&listener, Some(1), "replacement-worker", Some(&active)),
        )
        .await
        .expect("another worker occupies the same alias");
        write_frame(replacement.get_mut(), &running)
            .await
            .expect("synthetic replacement phase");
        write_frame(replacement.get_mut(), &event(2, "replacement"))
            .await
            .expect("synthetic replacement progress");
        socket_fence(&mut replacement, &run).await;
        assert_eq!(progress_snapshot(&runtime, &run).await, initial);
        drop(replacement);

        let (mut original, _) = tokio::time::timeout(
            HANG_LIMIT,
            handshake_as(&listener, Some(1), WORKER, Some(&active)),
        )
        .await
        .expect("the original worker reconnects");
        write_frame(original.get_mut(), &running)
            .await
            .expect("the original worker reports Running");
        tokio::time::timeout(HANG_LIMIT, async {
            while progress_snapshot(&runtime, &run).await.0 != RunStatus::Running {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("only the original worker advances the durable run status");
        let outcome = RemoteOutcome::Cancelled {
            reason: "original finished".into(),
        };
        write_frame(
            original.get_mut(),
            &Frame::Finished {
                exec_key: run.clone(),
                outcome: outcome.clone(),
            },
        )
        .await
        .expect("single terminal hint after reconnect");
        let challenge = loop {
            match next_protocol_frame(&mut original).await {
                Frame::Attach {
                    exec_key,
                    after_seq: 1,
                    authority_challenge,
                } => {
                    assert_eq!(exec_key, run);
                    if let Some(challenge) = authority_challenge {
                        break challenge;
                    }
                }
                frame => {
                    panic!("the original must resume after its durable first event: {frame:?}")
                }
            }
        };
        assert_eq!(challenge.session, session);
        write_frame(original.get_mut(), &event(2, "original replay"))
            .await
            .expect("the original replays its event before terminal proof");
        let mut item = orch_peer::protocol::SyncItem::new(&run, "finished");
        item.worker_task_id = Some(mirror.into());
        item.execution_observation = Some(challenge);
        item.outcome = Some(outcome);
        write_frame(original.get_mut(), &Frame::SyncState { items: vec![item] })
            .await
            .expect("deliver exact terminal proof");
        assert!(matches!(next_protocol_frame(&mut original).await,
            Frame::FinishedAck { exec_key } if exec_key == run));
        let settled = progress_snapshot(&runtime, &run).await;
        assert_eq!(settled.0, RunStatus::Cancelled);
        assert_eq!(settled.2, PeerReservationState::Closed);
        assert_eq!(settled.1.len(), 2);
        assert_eq!(settled.1[0], initial.1[0]);
        assert_eq!(settled.1[1].seq, 2);
        assert_eq!(settled.1[1].event.data["text"], "original replay");
        socket_fence(&mut original, &run).await;
        assert_eq!(progress_snapshot(&runtime, &run).await, settled);
        transport.shutdown().await;
        assert_eq!(runtime.shutdown().await.failed, 0);
    }

    impl Owner {
        /// Dispatch, retrying only while the answer is "not ready yet" (no
        /// online worker or ready link): those leave nothing behind.
        pub async fn dispatch(
            &self,
            task: &str,
            key: &str,
        ) -> std::result::Result<NativeRemoteOutcome, NativeRemoteError> {
            tokio::time::timeout(HANG_LIMIT, async {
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
        tokio::time::timeout(HANG_LIMIT, async {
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
                task.attempts = 1;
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

    /// Copy the task row `from` under the id `to`: a row beyond the seed, for
    /// the controls of the durable checks, never a path a product takes.
    pub(super) fn tamper_copy_task(data: &DataDir, from: &str, to: &str) {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let columns: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info('tasks') ORDER BY cid")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        let list = columns
            .iter()
            .map(|column| format!("\"{column}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let select = columns
            .iter()
            .map(|column| match column.as_str() {
                "id" => "?1".to_string(),
                other => format!("\"{other}\""),
            })
            .collect::<Vec<_>>()
            .join(", ");
        let copied = conn
            .execute(
                &format!("INSERT INTO tasks ({list}) SELECT {select} FROM tasks WHERE id = ?2"),
                [to, from],
            )
            .unwrap();
        assert_eq!(copied, 1, "copy {from} to {to}");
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
            finished_since: None,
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
    // reservations included, typed and byte for byte, except what the owner's
    // own startup wrote, which is not the refusal's: the copy ID row, and one
    // new restart session row with the head moved to it, nothing else.
    let inventory_after = owner::inventory(&data);
    assert_eq!(
        inventory_after["peer_reservations"], inventory_before["peer_reservations"],
        "the retired reservation, row for row"
    );
    let changed = owner::difference(&inventory_before, &inventory_after);
    assert_eq!(
        changed.keys().map(String::as_str).collect::<Vec<_>>(),
        ["daemon_config", "restart_head", "restart_sessions"],
        "{changed:#?}"
    );
    use owner::Cell::{Integer, Text};
    let (removed, added) = &changed["daemon_config"];
    assert!(removed.is_empty(), "{removed:?}");
    let [copy] = &added[..] else {
        panic!("exactly one setting was written: {added:?}")
    };
    assert!(
        matches!(
            &copy[..],
            [key, Text(id), Integer(1)]
                if *key == owner::Cell::text("generation") && id.len() == 21
        ),
        "the copy ID the start recorded: {copy:?}"
    );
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
    let fits = e.dispatch("tsk_fits", "fits").await.unwrap();
    assert!(matches!(fits, Outcome::Submitted { .. }), "{fits:?}");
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

/// R39, integrated: the real native owner (`NativeRuntime`) with the real
/// transport (`NativePeerRuntime`) installed over one loopback worker, shut
/// down in the order the public API requires: transport first, then the
/// owner's peer and lifecycle drains, then the caller's own handles, then the
/// owner itself, and finally the exclusive data directory is acquired again.
///
/// The hub is observed through the caller's two handles and the transport's
/// owner through a delegating `PeerFacade`. The feature-gated claim barrier
/// holds only the committed pre-Submit phase in the lost-caller witness.
/// The worker is a decoder on a loopback socket.
mod r39 {
    use super::*;
    use orch_core::remote::{RemoteBridge, RemoteExecutionAuthority};
    use orch_engine::{
        EngineSeams, NativePeerOwner, NativeRemoteDispatch, NativeRemoteError, NativeRemoteOutcome,
        NativeRuntime,
    };
    use orch_infra::{
        data_dir::{DataDir, DataDirError},
        process::EnvSnapshot,
        storage::{FileRemoteStore, Paths},
    };
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Weak;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TASK_ONE: &str = "tsk_r39_one";
    const TASK_TWO: &str = "tsk_r39_two";
    const TASK_THREE: &str = "tsk_r39_three";

    /// The one alias and the one disposable key the fixture probes custody with.
    /// The key never gets a claim or a Submit.
    const LINK_ALIAS: &str = "w1";
    const READINESS_PIN: &str = "r39-readiness-only";

    /// How long a wait for an observable event may take before it is reported
    /// as a hang. It is a diagnostic bound, never a timing assumption: every
    /// wait below ends at its event, so on a healthy host this is never
    /// approached, and on a loaded one it must not be what decides a result.
    const HANG: Duration = super::HANG_LIMIT;

    /// What the transport reported of its own link, as the hub's owner
    /// reference sees it: each time the link went offline, and each error it
    /// reported. A session that ends is the product's own event, and without
    /// this a lost link reads as an unexplained timeout downstream.
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum LinkEvent {
        Handshake,
        Negotiated,
        OutboxOverloaded,
        Offline,
        OutboxDisconnectReported,
        OtherError(String),
    }

    // R39's held-unsent control needs a fatal outbox phase. A bare read
    // overload now leaves the socket live, so inject an expiry-write fault.
    const OUTBOX_OVERLOAD: &str = "expire peer outbox: overloaded";
    const MISSING_CUSTODY: &str =
        "Peer execution authority unavailable: missing current negotiated custody";

    #[derive(Clone, Default)]
    pub(super) struct LinkWatch(tokio::sync::watch::Sender<Vec<LinkEvent>>);
    impl LinkWatch {
        fn note(&self, event: LinkEvent) {
            self.0.send_modify(|events| events.push(event));
        }
        fn notes(&self) -> Vec<LinkEvent> {
            self.0.borrow().clone()
        }
    }

    /// The one ordered record of what happened, written by whichever side saw
    /// it. Every entry is a fact observed at that point, never a plan.
    #[derive(Clone, Default)]
    pub(super) struct Log(Arc<Mutex<Vec<&'static str>>>);
    impl Log {
        pub(super) fn mark(&self, event: &'static str) {
            self.0.lock().unwrap().push(event);
        }
        pub(super) fn events(&self) -> Vec<&'static str> {
            self.0.lock().unwrap().clone()
        }
        pub(super) fn position(&self, event: &'static str) -> Option<usize> {
            self.events().iter().position(|seen| *seen == event)
        }
        pub(super) fn count(&self, event: &'static str) -> usize {
            self.events().iter().filter(|seen| **seen == event).count()
        }
    }

    type OutboxControl = (
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    );

    /// The transport hub's owner reference. Every operation is the real native
    /// facade's unless the setup control parks and refuses a single poll.
    struct Observed {
        inner: Arc<NativePeerOwner>,
        log: Log,
        link: LinkWatch,
        outbox_control: Mutex<Option<OutboxControl>>,
    }
    impl Drop for Observed {
        fn drop(&mut self) {
            self.log.mark("hub-owner-dropped");
        }
    }
    #[async_trait]
    impl PeerFacade for Observed {
        async fn prepare(&self) -> Result<PeerStartup> {
            self.inner.prepare().await
        }
        async fn lookup_reservation(
            &self,
            controller: &str,
            alias: &str,
            key: &str,
        ) -> Result<Option<PeerReservationRecord>> {
            self.inner.lookup_reservation(controller, alias, key).await
        }
        fn retire_closed_reservation(&self, record: &PeerReservationRecord) {
            self.inner.retire_closed_reservation(record);
        }
        async fn remotes(&self) -> Result<Vec<RemoteConfig>> {
            self.inner.remotes().await
        }
        fn link_numbers(&self) -> std::collections::BTreeMap<String, u64> {
            self.inner.link_numbers()
        }
        fn link_begin(&self, expected: &RemoteConfig, number: u64) -> Option<LinkTicket> {
            self.inner.link_begin(expected, number)
        }
        fn link_ready(&self, ticket: &LinkTicket, status: &RemoteStatus) {
            self.inner.link_ready(ticket, status);
        }
        fn link_unsaved(&self, ticket: &LinkTicket) {
            self.inner.link_unsaved(ticket);
        }
        fn link_gone(&self, ticket: &LinkTicket) {
            self.inner.link_gone(ticket);
        }
        fn stop_acknowledged(&self, alias: &str, key: &str) {
            self.inner.stop_acknowledged(alias, key);
        }
        async fn local_agents(&self) -> Result<Vec<Agent>> {
            self.inner.local_agents().await.inspect_err(|error| {
                self.link
                    .note(LinkEvent::OtherError(format!("local_agents: {error}")));
            })
        }
        async fn read_status(&self, alias: &str) -> Result<Option<RemoteStatus>> {
            self.inner.read_status(alias).await
        }
        async fn publish_status(
            &self,
            expected: &RemoteConfig,
            status: &RemoteStatus,
        ) -> Result<bool> {
            self.inner.publish_status(expected, status).await
        }
        fn offline(&self, alias: &str) {
            self.inner.offline(alias);
            self.link.note(if alias == LINK_ALIAS {
                LinkEvent::Offline
            } else {
                LinkEvent::OtherError(format!("{alias} offline"))
            });
        }
        fn now_ms(&self) -> i64 {
            self.inner.now_ms()
        }
        fn report_error(&self, error: &str, context: &str) {
            self.link.note(
                if error == OUTBOX_OVERLOAD
                    && context == "Peer w1 disconnected; dispatch unavailable, reconnecting"
                {
                    LinkEvent::OutboxDisconnectReported
                } else {
                    LinkEvent::OtherError(format!("error {error:?}: {context}"))
                },
            );
            self.inner.report_error(error, context)
        }
        async fn outbox(&self, alias: &str) -> Result<Vec<Message>> {
            let control = self.outbox_control.lock().unwrap().take();
            let result = if let Some((entered, release)) = control {
                entered.send(()).unwrap();
                release.await.unwrap();
                Err(Error::Domain(orch_domain::DomainError::Other(
                    OUTBOX_OVERLOAD.into(),
                )))
            } else {
                self.inner.outbox(alias).await
            };
            result.inspect_err(|error| {
                if matches!(error, Error::Domain(orch_domain::DomainError::Other(reason))
                    if reason == "overloaded")
                {
                    return;
                }
                self.link.note(
                    if alias == LINK_ALIAS
                        && matches!(error, Error::Domain(orch_domain::DomainError::Other(reason))
                        if reason == OUTBOX_OVERLOAD)
                    {
                        LinkEvent::OutboxOverloaded
                    } else {
                        LinkEvent::OtherError(format!("outbox {alias}: {error}"))
                    },
                );
            })
        }
        async fn ingest(&self, alias: &str, message: Message) -> Result<Option<Option<String>>> {
            self.inner.ingest(alias, message).await
        }
        async fn acknowledge_message(
            &self,
            alias: &str,
            id: &str,
            reason: Option<&str>,
        ) -> Result<()> {
            self.inner.acknowledge_message(alias, id, reason).await
        }
        async fn enqueue_message(&self, message: &Message) -> Result<()> {
            self.inner.enqueue_message(message).await
        }
        async fn message_delivered(&self, id: &str) -> Result<bool> {
            self.inner.message_delivered(id).await
        }
    }

    /// One accepted worker connection. It answers Pings, counts every Submit
    /// that crossed the socket and keeps each one's exec key, and records the
    /// moment the controller closed it.
    struct Worker {
        submits: Arc<AtomicUsize>,
        keys: Arc<Mutex<Vec<String>>>,
        /// The number of Submits decoded so far, published as each is decoded,
        /// so a waiter wakes at the Submit itself.
        arrived: tokio::sync::watch::Receiver<usize>,
        /// Whether the socket has reached its end.
        closed: tokio::sync::watch::Receiver<bool>,
        pump: tokio::task::JoinHandle<()>,
    }
    impl Worker {
        fn spawn(mut io: BufReader<tokio::net::TcpStream>, log: Log, link: LinkWatch) -> Self {
            let submits = Arc::new(AtomicUsize::new(0));
            let keys = Arc::new(Mutex::new(Vec::new()));
            let (seen, seen_keys) = (submits.clone(), keys.clone());
            let (arrived_tx, arrived) = tokio::sync::watch::channel(0);
            let (closed_tx, closed) = tokio::sync::watch::channel(false);
            let pump = tokio::spawn(async move {
                let ended = loop {
                    match read_frame(&mut io).await {
                        Ok(Some(Frame::Ping)) => {
                            if let Err(error) = write_frame(io.get_mut(), &Frame::Pong).await {
                                break Err(error);
                            }
                        }
                        Ok(Some(Frame::Submit { exec_key, .. })) => {
                            seen_keys.lock().unwrap().push(exec_key);
                            let total = seen.fetch_add(1, Ordering::SeqCst) + 1;
                            arrived_tx.send_replace(total);
                        }
                        Ok(Some(_)) => {}
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                };
                match ended {
                    Ok(()) => log.mark("worker-eof"),
                    Err(error) => {
                        link.note(LinkEvent::OtherError(format!("worker frame I/O: {error}")))
                    }
                }
                closed_tx.send_replace(true);
            });
            Self {
                submits,
                keys,
                arrived,
                closed,
                pump,
            }
        }
        fn count(&self) -> usize {
            self.submits.load(Ordering::SeqCst)
        }
        fn keys(&self) -> Vec<String> {
            self.keys.lock().unwrap().clone()
        }
    }
    impl Drop for Worker {
        fn drop(&mut self) {
            self.pump.abort();
        }
    }

    /// The owner and everything a caller keeps of it, before any shutdown.
    pub(super) struct Live {
        root: tempfile::TempDir,
        runtime: Option<NativeRuntime>,
        transport: Option<NativePeerRuntime>,
        bridge: Option<Arc<dyn RemoteBridge>>,
        authority: Option<Arc<dyn RemoteExecutionAuthority>>,
        facade: Weak<NativePeerOwner>,
        hub_owner: Weak<Observed>,
        log: Log,
        link: LinkWatch,
        worker: Worker,
        setup_listener: Option<tokio::net::TcpListener>,
        // A facade-injected refusal exercises the real link disconnect but
        // never entered the native owner and is absent from its drain report.
        injected_outbox_refusal: bool,
        /// Every task id the fixture seeded, so the reopened directory can be
        /// required to hold each one. The wide task is there only when the
        /// fixture seeded it.
        seeded: Vec<String>,
    }

    impl Live {
        /// The directory is held by this owner and nobody else.
        pub(super) fn data_dir_is_held(&self) -> bool {
            data_dir_is_held(self.root.path())
        }
        /// Every strong reference to the transport hub: the transport's own
        /// and its tasks', the owner's retained install, and the two handles
        /// this test holds.
        pub(super) fn hub_strong(&self) -> usize {
            Arc::strong_count(self.bridge.as_ref().expect("the bridge handle is held"))
        }
        pub(super) fn runtime(&self) -> &NativeRuntime {
            self.runtime.as_ref().expect("the owner is held")
        }
        pub(super) fn submits(&self) -> usize {
            self.worker.count()
        }
        /// The exec key of every Submit the worker decoded, in arrival order.
        pub(super) fn submitted_keys(&self) -> Vec<String> {
            self.worker.keys()
        }
        /// What the transport reported of its own link, and what the worker saw,
        /// for the message of a failed wait.
        pub(super) fn trace(&self) -> String {
            format!(
                "worker decoded {} Submit(s), socket closed: {}, link reported {:?}",
                self.worker.count(),
                *self.worker.closed.borrow(),
                self.link.notes()
            )
        }
        async fn first_dispatch(&self) -> std::result::Result<NativeRemoteOutcome, String> {
            match tokio::time::timeout(HANG, self.selectable_dispatch(TASK_ONE, "one")).await {
                Ok(Ok(outcome @ NativeRemoteOutcome::Submitted { .. })) => Ok(outcome),
                other => Err(format!("first dispatch: {other:?}")),
            }
        }

        async fn finish_setup(
            &mut self,
            dispatch: std::result::Result<NativeRemoteOutcome, String>,
        ) -> std::result::Result<NativeRemoteOutcome, SetupFailure> {
            let outcome = match dispatch {
                Ok(outcome) => outcome,
                Err(error) => return Err(self.submit_setup_failure(error, false).await),
            };
            let NativeRemoteOutcome::Submitted { ref run, .. } = outcome else {
                unreachable!("first dispatch requires Submitted");
            };
            self.decoded_submit(run, HANG, true).await?;
            Ok(outcome)
        }

        async fn dispatch_selectable(
            &self,
            task: &str,
            key: &str,
        ) -> std::result::Result<NativeRemoteOutcome, NativeRemoteError> {
            tokio::time::timeout(HANG, self.selectable_dispatch(task, key))
                .await
                .unwrap_or_else(|_| panic!("the worker never became selectable: {}", self.trace()))
        }

        async fn selectable_dispatch(
            &self,
            task: &str,
            key: &str,
        ) -> std::result::Result<NativeRemoteOutcome, NativeRemoteError> {
            loop {
                let outcome = self
                    .runtime()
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
                    other => return other,
                }
            }
        }

        async fn require_decoded_submit(
            &mut self,
            run: &str,
            budget: Duration,
        ) -> std::result::Result<(), String> {
            self.decoded_submit(run, budget, false)
                .await
                .map_err(|failure| failure.trace)
        }

        async fn decoded_submit(
            &mut self,
            run: &str,
            budget: Duration,
            before_scenario: bool,
        ) -> std::result::Result<(), SetupFailure> {
            let deadline = tokio::time::Instant::now() + budget;
            let mut arrived = self.worker.arrived.clone();
            let mut events = self.link.0.subscribe();
            let (failure, retry) =
                match tokio::time::timeout_at(deadline, arrived.wait_for(|total| *total > 0)).await
                {
                    Ok(Ok(_)) => {
                        let keys = self.submitted_keys();
                        if keys == [run] {
                            return Ok(());
                        }
                        (
                            format!("expected one decoded Submit for {run}, got {keys:?}"),
                            false,
                        )
                    }
                    Ok(Err(_)) => {
                        // EOF can wake the observer just before the controller records
                        // Offline. Use the original wait deadline for that evidence.
                        let retry = before_scenario
                            && self.log.position("worker-eof").is_some()
                            && self.submitted_keys().is_empty()
                            && matches!(
                                events.borrow().as_slice(),
                                [
                                    LinkEvent::Handshake,
                                    LinkEvent::Negotiated,
                                    LinkEvent::OutboxOverloaded,
                                    ..
                                ]
                            )
                            && matches!(
                                tokio::time::timeout_at(deadline, events.wait_for(|trace| {
                                    trace.len() >= 5
                                })).await,
                                Ok(Ok(trace)) if pre_submit_overload(&trace)
                            );
                        (
                            format!("the worker's socket ended before decoding Submit for {run}"),
                            retry,
                        )
                    }
                    Err(_) => (
                        format!("timed out before the worker decoded Submit for {run}"),
                        false,
                    ),
                };
            Err(self.submit_setup_failure(failure, retry).await)
        }

        /// Join in owner-safe order. A timeout only bounds the caller and
        /// requests best-effort abort. Only a verified release allows rebuilding.
        async fn submit_setup_failure(&mut self, failure: String, retry: bool) -> SetupFailure {
            let before = self.trace();
            let retry = retry && pre_submit_overload(&self.link.notes());
            let deadline = tokio::time::Instant::now() + HANG;
            let cleanup = tokio::time::timeout_at(deadline, async {
                self.transport.take().unwrap().shutdown().await;
                let report = self.runtime().shutdown().await;
                let worker = (&mut self.worker.pump).await;
                (report, worker)
            })
            .await;
            if cleanup.is_err() {
                self.worker.pump.abort();
            }
            drop(self.bridge.take());
            drop(self.authority.take());
            drop(self.runtime.take());
            let expected_failures = usize::from(retry && !self.injected_outbox_refusal);
            let joined = matches!(&cleanup, Ok((report, Ok(())))
                if report.completed == 0 && report.failed == expected_failures
                && report.restart_remaining == 0 && report.workspace_outstanding.is_empty());
            let holders_gone =
                self.facade.upgrade().is_none() && self.hub_owner.upgrade().is_none();
            let directory = if joined && holders_gone {
                loop {
                    if tokio::time::Instant::now() >= deadline {
                        break None;
                    }
                    match DataDir::acquire(&self.root.path().join("data"), &owner::holder()) {
                        // The retired owner hands the lock back
                        // when its storage threads finish releasing it.
                        Err(DataDirError::Held(_)) => {
                            tokio::time::sleep_until(
                                (tokio::time::Instant::now() + Duration::from_millis(5))
                                    .min(deadline),
                            )
                            .await;
                        }
                        other => break Some(other.map(drop)),
                    }
                }
            } else {
                None
            };
            let released =
                matches!(directory, Some(Ok(()))) && tokio::time::Instant::now() < deadline;
            let trace = self.link.notes();
            // The joined link records Offline again when its run loop drops.
            let same_disconnect = pre_submit_overload(&trace)
                || trace
                    .strip_suffix(&[LinkEvent::Offline])
                    .is_some_and(pre_submit_overload);
            SetupFailure {
                retry: retry && released && self.submitted_keys().is_empty() && same_disconnect,
                trace: format!(
                    "R39 Submit setup failed: {failure}; before cleanup: {before}; cleanup: {cleanup:?}; released: {released}; directory reacquire: {directory:?}; after cleanup: {}",
                    self.trace()
                ),
            }
        }
        /// Wait until the controller closed the worker's socket.
        pub(super) async fn until_eof(&self) {
            let mut closed = self.worker.closed.clone();
            tokio::time::timeout(HANG, closed.wait_for(|ended| *ended))
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "the stopped transport never closed the worker's socket: {}",
                        self.trace()
                    )
                })
                .expect("the pump publishes its end before it drops the channel");
            assert!(
                self.log.position("worker-eof").is_some(),
                "{}",
                self.trace()
            );
        }
    }

    fn pre_submit_overload(trace: &[LinkEvent]) -> bool {
        use LinkEvent::*;
        matches!(
            trace,
            [
                Handshake,
                Negotiated,
                OutboxOverloaded,
                Offline,
                OutboxDisconnectReported
            ]
        )
    }

    struct SetupFailure {
        retry: bool,
        trace: String,
    }

    async fn try_claimed_fixture(
        mut attempt: impl AsyncFnMut(usize) -> (Live, std::result::Result<NativeRemoteOutcome, String>),
    ) -> std::result::Result<(Live, NativeRemoteOutcome), String> {
        const ATTEMPTS: usize = 3;
        let mut failures = Vec::new();
        for number in 1..=ATTEMPTS {
            eprintln!("R39 Submit setup attempt {number}/{ATTEMPTS}");
            let (mut live, dispatch) = attempt(number).await;
            match live.finish_setup(dispatch).await {
                Ok(outcome) => return Ok((live, outcome)),
                Err(failure) => {
                    eprintln!("attempt {number}/{ATTEMPTS}: {}", failure.trace);
                    failures.push(format!("attempt {number}/{ATTEMPTS}: {}", failure.trace));
                    if !failure.retry {
                        return Err(failures.join("\n"));
                    }
                    if let Err(error) = live.root.close() {
                        failures.push(format!(
                            "attempt {number}/{ATTEMPTS}: fixture removal failed: {error}"
                        ));
                        return Err(failures.join("\n"));
                    }
                }
            }
        }
        Err(format!(
            "R39 Submit setup exhausted:\n{}",
            failures.join("\n")
        ))
    }

    async fn claimed_fixture(
        mut build: impl AsyncFnMut(&tokio::net::TcpListener) -> Live,
    ) -> (Live, NativeRemoteOutcome) {
        try_claimed_fixture(async |_| {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut live = build(&listener).await;
            live.setup_listener = Some(listener);
            let dispatch = live.first_dispatch().await;
            (live, dispatch)
        })
        .await
        .unwrap_or_else(|error| panic!("{error}"))
    }

    async fn claimed() -> (Live, NativeRemoteOutcome) {
        claimed_fixture(open).await
    }

    /// Whether another acquisition of the exclusive directory is refused for
    /// being held. Any other outcome is a different fact and fails here.
    pub(super) fn data_dir_is_held(root: &std::path::Path) -> bool {
        match DataDir::acquire(&root.join("data"), &owner::holder()) {
            Ok(_released) => false,
            Err(DataDirError::Held(_)) => true,
            Err(other) => panic!("the data directory refused for another reason: {other:?}"),
        }
    }

    /// Bounded wait for a condition that a joined drain has already made true
    /// and only a scheduler tick can still hide.
    pub(super) async fn settled(what: &str, mut done: impl FnMut() -> bool) {
        tokio::time::timeout(HANG, async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("never settled: {what}"));
    }

    /// The same construction as `owner::open`, with the transport's owner
    /// reference wrapped so its drop is observable, and the caller's two
    /// handles kept.
    pub(super) async fn open(listener: &tokio::net::TcpListener) -> Live {
        open_advertising(listener, Some(1)).await
    }

    /// As [`open`], with the execution-authority version the worker advertises
    /// in its Welcome. Only `Some(1)` negotiates native custody.
    pub(super) async fn open_advertising(
        listener: &tokio::net::TcpListener,
        capability: Option<u32>,
    ) -> Live {
        let (root, data) = owner::root();
        owner::seed(
            root.path(),
            data.clone(),
            vec![
                owner::task(TASK_ONE, "one".into()),
                owner::task(TASK_TWO, "two".into()),
                owner::task(TASK_THREE, "three".into()),
            ],
        )
        .await;
        let dir = root.path();
        let image = dir.join("held-image");
        std::fs::copy(std::env::current_exe().unwrap(), &image).unwrap();
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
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
        let runtime =
            NativeRuntime::build(dir.into(), data, owner::caller(), image, environment, seams)
                .await
                .unwrap();
        let paths = Paths::new(dir);
        FileRemoteStore::new(paths.clone())
            .add(RemoteConfig {
                alias: "w1".into(),
                addr: listener.local_addr().unwrap().to_string(),
                added_at: "now".into(),
            })
            .await
            .unwrap();
        // The file daemon's liveness stands in as a lock held by this process.
        tokio::fs::write(paths.lock_path(), std::process::id().to_string())
            .await
            .unwrap();

        let log = Log::default();
        let link = LinkWatch::default();
        let facade = Arc::downgrade(&runtime.owner());
        let observed = Arc::new(Observed {
            inner: runtime.owner(),
            log: log.clone(),
            link: link.clone(),
            outbox_control: Mutex::default(),
        });
        let hub_owner = Arc::downgrade(&observed);
        let mut transport = NativePeerRuntime::prepare(observed, runtime.take_issuer().unwrap())
            .await
            .unwrap();
        let bridge = transport.bridge();
        let authority = transport.execution_authority();
        runtime
            .install_transport(
                bridge.clone(),
                authority.clone(),
                transport.take_recovered(),
            )
            .unwrap();
        transport.start();
        let (mut io, _controller) = tokio::time::timeout(
            HANG,
            handshake_advertising(
                listener,
                capability,
                owner::WORKER,
                None,
                vec![owner::advertised()],
            ),
        )
        .await
        .expect("the controller dialed and completed the handshake");
        link.note(LinkEvent::Handshake);
        fence(&mut io, &link, authority.as_ref()).await;
        Live {
            root,
            runtime: Some(runtime),
            transport: Some(transport),
            bridge: Some(bridge),
            authority: Some(authority),
            facade,
            hub_owner,
            log: log.clone(),
            link: link.clone(),
            worker: Worker::spawn(io, log, link.clone()),
            setup_listener: None,
            injected_outbox_refusal: false,
            seeded: vec![TASK_ONE.into(), TASK_TWO.into(), TASK_THREE.into()],
        }
    }

    /// Return once the controller holds current negotiated custody for this
    /// worker, which is established by the controller itself rather than
    /// guessed at. The controller reads this socket one frame at a time and
    /// marks the link ready on the handshake's Pong, so a Pong it sends in
    /// answer to a Ping written after that one proves it has processed every
    /// frame the handshake wrote. The selected instance must then accept a
    /// disposable key, and that is checked once with nothing to retry: a link
    /// that is negotiated and ready has no reason to refuse it.
    pub(super) async fn fence(
        io: &mut BufReader<tokio::net::TcpStream>,
        link: &LinkWatch,
        authority: &dyn RemoteExecutionAuthority,
    ) {
        tokio::time::timeout(HANG, async {
            write_frame(io.get_mut(), &Frame::Ping)
                .await
                .expect("the controller's socket takes the fence Ping");
            loop {
                match read_frame(io).await {
                    Ok(Some(Frame::Pong)) => break,
                    // Its own heartbeat, which the worker answers as ever.
                    Ok(Some(Frame::Ping)) => write_frame(io.get_mut(), &Frame::Pong)
                        .await
                        .expect("the controller's socket takes a Pong"),
                    Ok(Some(_)) => {}
                    other => panic!("the controller ended before it answered the fence: {other:?}"),
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the controller never answered the fence: {:?}",
                link.notes()
            )
        });
        authority
            .pin_selected(LINK_ALIAS, READINESS_PIN, owner::WORKER)
            .unwrap_or_else(|refusal| {
                panic!(
                    "the controller answered the fence without current negotiated custody: {refusal:?}; link reported {:?}",
                    link.notes()
                )
            });
        link.note(LinkEvent::Negotiated);
    }

    /// What stopping the transport must leave refused to every handle the
    /// caller kept. All of it is observable only through those handles.
    pub(super) fn assert_handles_revoked(live: &Live, key: &str) {
        let (bridge, authority) = (
            live.bridge.as_ref().unwrap(),
            live.authority.as_ref().unwrap(),
        );
        assert!(authority.submit_original(request(key)).is_err());
        assert!(bridge.submit(request(key)).is_err());
        assert!(bridge.rehydrate("w1", key).is_err());
    }

    /// What the caller observes of every phase, in order. `retain` keeps the
    /// `authority` handle after the owner is gone (the negative control): a
    /// retained handle must keep the whole owner, and the data directory, alive.
    async fn scenario(retain: bool) -> Log {
        let (mut live, _) = claimed().await;
        let log = live.log.clone();
        let root = live.root.path().to_path_buf();

        // Live: one real remote dispatch crossed the socket exactly once. The
        // owner, the transport hub's owner reference and the directory are all
        // live, and the hub is held by the transport, the owner and the caller.
        assert_eq!(live.submits(), 1);
        assert!(live.data_dir_is_held(), "a live owner holds the directory");
        assert!(live.facade.upgrade().is_some());
        assert!(live.hub_owner.upgrade().is_some());
        let hub_live = live.hub_strong();
        assert!(hub_live > 2, "transport, owner and caller all hold the hub");
        eprintln!("R39 live: hub strong {hub_live}, retain {retain}");
        log.mark("live");

        // Transport first. Afterwards the worker saw its socket close, every
        // handle the caller kept is refused, and the owner has not been asked to
        // drain: it is alive, still holds the hub, the directory and the
        // facade, and its own refusal is the transport's, not a stopped owner's.
        log.mark("transport-stop-begin");
        live.transport.take().unwrap().shutdown().await;
        live.until_eof().await;
        assert_handles_revoked(&live, "after-transport");
        let hub_after_transport = live.hub_strong();
        assert!(
            hub_after_transport < hub_live,
            "the transport's own tasks and reference are gone: {hub_after_transport} < {hub_live}"
        );
        assert!(
            hub_after_transport > 2,
            "the owner's peer drain has not been joined, so it still holds the hub: {hub_after_transport}"
        );
        assert!(live.hub_owner.upgrade().is_some());
        assert!(live.facade.upgrade().is_some());
        assert!(live.data_dir_is_held());
        let refused = live.runtime().dispatch_remote(NativeRemoteDispatch {
            task: TASK_TWO.into(),
            agent: "w-agent@w1".into(),
            key: "request-two-0123456789".into(),
            explicit: false,
        });
        let refused = tokio::time::timeout(HANG, refused)
            .await
            .expect("a stopped transport answers at once");
        assert!(
            matches!(refused, Ok(NativeRemoteOutcome::Blocked("unavailable"))),
            "a live owner over a stopped transport reports the transport unavailable: {refused:?}"
        );
        eprintln!(
            "R39 after transport stop: hub strong {hub_after_transport}, refusal {refused:?}"
        );
        log.mark("transport-refusal-observed");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(live.submits(), 1, "nothing crossed the closed socket");

        // Owner drains: the peer drain joined and the lifecycle drain joined.
        // The hub is now held by the caller's two handles alone.
        log.mark("runtime-shutdown-begin");
        let report = live.runtime().shutdown().await;
        log.mark("runtime-shutdown-end");
        eprintln!("R39 owner drained: {report:?}");
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(report.restart_remaining, 0, "{report:?}");
        assert!(report.workspace_outstanding.is_empty(), "{report:?}");
        settled("only the caller holds the hub", || live.hub_strong() == 2).await;
        assert_handles_revoked(&live, "after-owner");
        // Stopped, not merely unreachable: the owner itself now refuses.
        let stopped = tokio::time::timeout(
            HANG,
            live.runtime().dispatch_remote(NativeRemoteDispatch {
                task: TASK_THREE.into(),
                agent: "w-agent@w1".into(),
                key: "request-three-0123456789".into(),
                explicit: false,
            }),
        )
        .await
        .expect("a stopped owner answers at once");
        assert!(
            stopped.is_err(),
            "a drained owner refuses with its own typed stop, not a transport answer: {stopped:?}"
        );
        eprintln!("R39 after owner drain: stopped owner refusal {stopped:?}");
        assert_eq!(live.submits(), 1);
        // The caller's handles still pin the canary, the facade and the lock.
        assert!(live.hub_owner.upgrade().is_some());
        assert!(live.facade.upgrade().is_some());
        assert!(live.data_dir_is_held());

        // The caller releases its handles. The retained handle (control) is
        // kept; otherwise the hub, and with it the transport's owner reference,
        // is gone. The owner itself is still held by the caller, so the facade
        // and the directory still are too.
        log.mark("caller-release-begin");
        live.bridge.take();
        assert!(
            live.hub_owner.upgrade().is_some(),
            "one handle still pins the hub"
        );
        let mut kept = live.authority.take();
        if !retain {
            kept.take();
        }
        if retain {
            assert!(kept.is_some());
            assert!(
                live.hub_owner.upgrade().is_some(),
                "the retained handle pins the hub"
            );
        } else {
            settled("the hub's owner reference is gone", || {
                live.hub_owner.upgrade().is_none()
            })
            .await;
            assert!(
                live.facade.upgrade().is_some(),
                "the owner itself is still held"
            );
            assert!(
                live.data_dir_is_held(),
                "the owner still holds the directory"
            );
        }

        // The last native owner is dropped by its caller.
        live.runtime.take();
        log.mark("owner-dropped");
        if retain {
            // Nothing the caller dropped is the last holder: the retained
            // handle keeps the hub, its owner reference, the facade and the
            // data directory, however long it is given to go away.
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert!(live.hub_owner.upgrade().is_some());
            assert!(
                live.facade.upgrade().is_some(),
                "the retained handle keeps the facade"
            );
            assert!(
                live.data_dir_is_held(),
                "the retained handle keeps the directory locked"
            );
            assert!(
                log.position("hub-owner-dropped").is_none(),
                "{:?}",
                log.events()
            );
            log.mark("retained-release-begin");
            drop(kept);
        }
        settled("the hub's owner reference is gone", || {
            live.hub_owner.upgrade().is_none()
        })
        .await;
        settled("the last native owner is gone", || {
            live.facade.upgrade().is_none()
        })
        .await;
        // Reacquisition is the proof that the last holder dropped the guard.
        let data = owner::acquire(&root).await;
        log.mark("data-dir-reacquired");
        // The drain kept custody and invented nothing: the one claimed lease is
        // still held, its task is still the claim's, and the two tasks whose
        // dispatch was refused were never touched.
        let storage =
            SqliteStorage::open(data, orch_infra::sqlite::StorageOptions::default()).unwrap();
        let view = storage.read(owner::caller()).await.unwrap();
        assert_eq!(
            view.read_leases().await.unwrap().len(),
            1,
            "neither drain released or settled the claimed lease"
        );
        let status = |row: orch_core::store::Record| match row.entity {
            Entity::Task(task) => (task.status, task.attempts, task.assignee),
            other => panic!("{other:?}"),
        };
        let one = status(view.get(EntityKind::Task, TASK_ONE).await.unwrap().unwrap());
        assert_eq!(
            one.0,
            orch_domain::TaskStatus::InProgress,
            "the drain did not finish the claimed task: {one:?}"
        );
        for task in [TASK_TWO, TASK_THREE] {
            let row = status(view.get(EntityKind::Task, task).await.unwrap().unwrap());
            assert_eq!(
                (row.0, row.1, row.2),
                (orch_domain::TaskStatus::Todo, 0, None),
                "{task}: a refused dispatch changed a row"
            );
        }
        drop(view);
        storage.close().await.unwrap();
        log.mark("rows-read");
        drop(live);
        log
    }

    #[tokio::test]
    async fn native_transport_first_drain_then_caller_release_then_last_drop_reacquires_the_data_directory()
     {
        let log = scenario(false).await;
        let order: Vec<_> = log.events();
        let at = |event| {
            log.position(event)
                .unwrap_or_else(|| panic!("{event} missing: {order:?}"))
        };
        assert!(at("live") < at("transport-stop-begin"));
        assert!(at("transport-stop-begin") < at("worker-eof"));
        assert!(at("worker-eof") < at("runtime-shutdown-begin"), "{order:?}");
        assert!(at("runtime-shutdown-begin") < at("runtime-shutdown-end"));
        assert!(at("runtime-shutdown-end") < at("caller-release-begin"));
        assert!(
            at("caller-release-begin") < at("hub-owner-dropped"),
            "{order:?}"
        );
        assert!(at("hub-owner-dropped") < at("owner-dropped"), "{order:?}");
        assert!(at("owner-dropped") < at("data-dir-reacquired"));
        assert_eq!(log.count("hub-owner-dropped"), 1);
        assert_eq!(log.count("worker-eof"), 1);
    }

    #[tokio::test]
    async fn a_retained_caller_handle_keeps_the_native_owner_and_data_directory_past_every_drain() {
        let log = scenario(true).await;
        let order: Vec<_> = log.events();
        let at = |event| {
            log.position(event)
                .unwrap_or_else(|| panic!("{event} missing: {order:?}"))
        };
        // Both drains finished and the owner was dropped, and still nothing
        // released until the retained handle did.
        assert!(at("runtime-shutdown-end") < at("owner-dropped"));
        assert!(
            at("owner-dropped") < at("retained-release-begin"),
            "{order:?}"
        );
        assert!(
            at("retained-release-begin") < at("hub-owner-dropped"),
            "{order:?}"
        );
        assert!(
            at("hub-owner-dropped") < at("data-dir-reacquired"),
            "{order:?}"
        );
    }
    /// The order is a requirement, not a convention: drained first, an owner
    /// leaves the transport running. The worker's socket stays open, the hub is
    /// still held by the transport, and the owner's own refusal is already the
    /// stopped one. Only stopping the transport afterwards releases the hub to
    /// the caller's handles alone.
    #[tokio::test]
    async fn draining_the_owner_before_the_transport_leaves_the_transport_holding_the_hub() {
        let (mut live, _) = claimed().await;
        let hub_live = live.hub_strong();

        let report = live.runtime().shutdown().await;
        assert_eq!(report.failed, 0, "{report:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let hub_after_owner = live.hub_strong();
        eprintln!("R39 wrong order: hub strong {hub_live} then {hub_after_owner}");
        assert!(
            hub_after_owner > 2,
            "the running transport still holds the hub: {hub_after_owner}"
        );
        assert!(
            live.log.position("worker-eof").is_none(),
            "{:?}",
            live.log.events()
        );
        assert!(live.hub_owner.upgrade().is_some());

        live.transport.take().unwrap().shutdown().await;
        live.until_eof().await;
        settled("only the caller holds the hub", || live.hub_strong() == 2).await;
        live.bridge.take();
        live.authority.take();
        settled("the hub's owner reference is gone", || {
            live.hub_owner.upgrade().is_none()
        })
        .await;
        live.runtime.take();
        settled("the last native owner is gone", || {
            live.facade.upgrade().is_none()
        })
        .await;
        drop(owner::acquire(live.root.path()).await);
    }

    /// R39 under adverse schedules, on the same real native owner and real
    /// native transport as above. Nothing here reaches the product through a
    /// new seam: the caller is lost, a caller task panics or is aborted, the
    /// worker dies, a drain is cancelled, and the observations are the ones a
    /// caller already has: its handles, weak canaries on the hub, the
    /// transport's owner reference and the native owner, the exclusive
    /// directory lock, the Submits the worker decoded, and the durable rows
    /// read back once the lock is reacquired. Where a dispatch's caller is
    /// lost, the points are spread over a measured dispatch, and the same
    /// invariants are asserted at every point. No local child is in flight, so
    /// every lifecycle drain below reports `completed: 0`.
    ///
    /// The caller always keeps a custodian (its owner, its transport and its
    /// two handles) until the drain it is exercising has returned, and the
    /// order it exercises is the required one: the transport is joined first.
    mod adverse {
        use super::*;
        use orch_core::remote::{RemoteExecuteHandle, RemoteSubmit};
        use orch_core::store::{
            Filter, PageRequest,
            leases::{Lease, restart::PeerReservationState},
        };
        use std::future::Future;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        const ALIAS: &str = "w1";
        const AGENT: &str = "w-agent@w1";

        /// Let every ready task take one turn, `n` times.
        async fn turns(n: usize) {
            for _ in 0..n {
                tokio::task::yield_now().await;
            }
        }

        /// Remembers a wake that arrives between one poll and the wait for it.
        struct Waken(tokio::sync::Notify);
        impl std::task::Wake for Waken {
            fn wake(self: Arc<Self>) {
                self.0.notify_one();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.notify_one();
            }
        }

        /// A future polled by hand, one poll at a time, that waits for its own
        /// wake between polls and is dropped whenever its holder says so. On
        /// this single-threaded runtime a task the future spawned does not run
        /// until the holder next awaits something.
        struct Hand {
            wake: Arc<Waken>,
            waker: std::task::Waker,
        }
        impl Hand {
            fn new() -> Self {
                let wake = Arc::new(Waken(tokio::sync::Notify::new()));
                Self {
                    waker: std::task::Waker::from(wake.clone()),
                    wake,
                }
            }
            fn poll<F: Future + ?Sized>(&self, future: Pin<&mut F>) -> Poll<F::Output> {
                future.poll(&mut Context::from_waker(&self.waker))
            }
            async fn woken(&self) {
                tokio::time::timeout(HANG, self.wake.0.notified())
                    .await
                    .expect("the pending future made no progress");
            }
        }

        /// Poll `future` by hand at most `polls` times, waiting for its own wake
        /// between polls. Returns its output and the poll that produced it, or
        /// `None` when it is dropped unfinished right after the last poll with
        /// no turn in between. On this single-threaded runtime whatever that
        /// last poll spawned is then admitted and has not yet run.
        async fn drive<F: Future>(future: F, polls: usize) -> (Option<F::Output>, usize) {
            let hand = Hand::new();
            let mut future = std::pin::pin!(future);
            for at in 1..=polls {
                if at > 1 {
                    hand.woken().await;
                }
                if let Poll::Ready(output) = hand.poll(future.as_mut()) {
                    return (Some(output), at);
                }
            }
            (None, polls)
        }

        /// Where the dispatching caller is lost. Each is a point the dispatch
        /// is observed to have reached, never a count of polls: how many polls
        /// a dispatch takes depends on how often its awaits are woken, which
        /// the host's load decides.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        enum Loss {
            /// After the dispatch's first poll, before it has claimed anything.
            FirstPoll,
            /// Right after the poll that spawned the claim phase, with no turn
            /// in between: the phase is admitted and has not run.
            Spawned,
            /// The claim phase is admitted, has committed and is parked at the
            /// test barrier, which the caller's loss is what released.
            Parked,
            /// The dispatch finished, and its caller heard the outcome.
            Told,
        }

        /// Poll `future` by hand, waiting for its own wake between polls, until
        /// it reaches `loss`, and return its output if it finished first. On
        /// this single-threaded runtime nothing else runs during a poll, so a
        /// task spawned while it ran is exactly the one that poll spawned. The
        /// future is not dropped here: the caller drops it at its point, with
        /// no turn in between.
        async fn drive_to<F: Future>(mut future: Pin<&mut F>, loss: Loss) -> Option<F::Output> {
            assert!(
                matches!(loss, Loss::FirstPoll | Loss::Spawned | Loss::Told),
                "{loss:?} is reached through the claim barrier, not by polling"
            );
            let hand = Hand::new();
            let alive = || {
                tokio::runtime::Handle::current()
                    .metrics()
                    .num_alive_tasks()
            };
            let mut at = 0usize;
            loop {
                at += 1;
                if at > 1 {
                    hand.woken().await;
                }
                let before = alive();
                if let Poll::Ready(output) = hand.poll(future.as_mut()) {
                    return Some(output);
                }
                match loss {
                    Loss::FirstPoll => return None,
                    Loss::Spawned if alive() > before => return None,
                    _ => {}
                }
            }
        }

        /// Begin the transport's stop and keep the rest of it to be joined.
        /// The first poll revokes admission and stops the hub before the stop
        /// first waits, and nothing else runs until the caller awaits, so a
        /// task spawned earlier and not yet polled is polled after the revoke.
        fn begin_stop(transport: NativePeerRuntime) -> Pin<Box<impl Future<Output = bool>>> {
            let mut stop = Box::pin(transport.shutdown());
            let _ = Hand::new().poll(stop.as_mut());
            stop
        }

        fn remote(task: &str, key: &str) -> NativeRemoteDispatch {
            NativeRemoteDispatch {
                task: task.into(),
                agent: AGENT.into(),
                key: format!("request-{key}-0123456789"),
                explicit: false,
            }
        }

        /// Weak references to everything the last release is about, taken
        /// while the caller still holds the strong ones. Each holder is its own
        /// assertion, so a failure names the one holder that is still there.
        struct Canaries {
            hub: Weak<dyn RemoteBridge>,
            hub_owner: Weak<Observed>,
            facade: Weak<NativePeerOwner>,
            root: std::path::PathBuf,
            seeded: Vec<String>,
        }
        impl Canaries {
            fn of(live: &Live) -> Self {
                Self {
                    hub: Arc::downgrade(live.bridge.as_ref().expect("the bridge handle is held")),
                    hub_owner: live.hub_owner.clone(),
                    facade: live.facade.clone(),
                    root: live.root.path().to_path_buf(),
                    seeded: live.seeded.clone(),
                }
            }
            fn assert_held(&self, when: &str) {
                assert!(self.hub.upgrade().is_some(), "{when}: the hub is gone");
                assert!(
                    self.hub_owner.upgrade().is_some(),
                    "{when}: the hub's owner reference is gone"
                );
                assert!(
                    self.facade.upgrade().is_some(),
                    "{when}: the native owner is gone"
                );
                assert!(
                    data_dir_is_held(&self.root),
                    "{when}: the data directory is not locked"
                );
            }
            /// A joined release is complete when the call returns, so the hub,
            /// its owner reference and the native owner are checked with no turn
            /// in between. The directory lock is released by the storage's own
            /// teardown after the last holder, so it is the one waited for.
            fn assert_joined_absent(&self, when: &str) {
                assert!(self.hub.upgrade().is_none(), "{when}: the hub is held");
                assert!(
                    self.hub_owner.upgrade().is_none(),
                    "{when}: the hub's owner reference is held"
                );
                assert!(
                    self.facade.upgrade().is_none(),
                    "{when}: the native owner is held"
                );
            }
            /// For an abort, which releases at the task's next turn rather than
            /// at a join: each holder is waited for on its own.
            async fn settle_absent(&self, when: &str) {
                settled(&format!("{when}: the hub"), || self.hub.upgrade().is_none()).await;
                settled(&format!("{when}: the hub's owner reference"), || {
                    self.hub_owner.upgrade().is_none()
                })
                .await;
                settled(&format!("{when}: the native owner"), || {
                    self.facade.upgrade().is_none()
                })
                .await;
                settled(&format!("{when}: the data directory lock"), || {
                    !data_dir_is_held(&self.root)
                })
                .await;
            }
            /// The final state, checked again after more turns than any release
            /// needs: nothing came back, and the directory is still free.
            async fn assert_stays_absent(&self, when: &str) {
                turns(32).await;
                self.assert_joined_absent(when);
                assert!(
                    !data_dir_is_held(&self.root),
                    "{when}: the data directory was locked again"
                );
            }
        }

        type TaskRow = (String, orch_domain::TaskStatus, u32, Option<String>);

        /// A claim as far as the caller can name it from what it observed. A
        /// field the caller could not observe is `None`, and is then checked
        /// only for agreement among the durable rows.
        #[derive(Clone, Debug)]
        struct Claim {
            task: String,
            /// The run, when a `Submitted`, `Held` or replay reply, or the exec
            /// key of a Submit the worker decoded, names it.
            run: Option<String>,
            /// Only a `Submitted` or `Held` reply carries the epoch.
            epoch: Option<u64>,
        }
        impl Claim {
            /// A reply that named the task, the run and the epoch.
            fn named((task, run, epoch): (String, String, u64)) -> Self {
                Self {
                    task,
                    run: Some(run),
                    epoch: Some(epoch),
                }
            }
            /// A reply the caller lost, and no Submit crossed: the task is the
            /// one the caller asked for and everything else is durable only.
            fn lost(task: &str) -> Self {
                Self {
                    task: task.into(),
                    run: None,
                    epoch: None,
                }
            }
        }

        /// What the reopened directory holds, once the lock is reacquired.
        #[derive(Debug)]
        struct Terminal {
            /// Every lease, ordered by task.
            leases: Vec<Lease>,
            /// Every Run row, whatever task it names, ordered by id.
            runs: Vec<orch_domain::Run>,
            /// The original reservation stored under each lease's run, in the
            /// order of the leases.
            reservations: Vec<Option<PeerReservationRecord>>,
            /// The seeded tasks, the wide one only when it was seeded.
            tasks: Vec<TaskRow>,
            /// Rows of every application table that holds any.
            rows: std::collections::BTreeMap<String, usize>,
            /// Every task the fixture seeded; each must be in `tasks`.
            seeded: Vec<String>,
        }
        impl Terminal {
            fn task(&self, id: &str) -> Option<&TaskRow> {
                self.tasks.iter().find(|row| row.0 == id)
            }
            fn lease(&self, id: &str) -> Option<&Lease> {
                self.leases.iter().find(|row| row.task == id)
            }
            /// The directory holds exactly `claims`, each whole and each
            /// matching what the caller observed of it, and nothing else: no
            /// Run without a lease, no lease without its Run, no reservation
            /// or request key beyond them, and the unclaimed seeded tasks are
            /// exactly what the seed was.
            fn assert_claims(&self, claims: &[Claim], tag: &str) {
                for claim in claims {
                    assert!(
                        self.seeded.contains(&claim.task),
                        "{tag}: a claim for {}, which the fixture never seeded: {self:?}",
                        claim.task
                    );
                }
                for id in &self.seeded {
                    match claims.iter().find(|claim| &claim.task == id) {
                        Some(claim) => self.assert_claimed(claim, tag),
                        None => self.assert_untouched(id, tag),
                    }
                }
                assert_eq!(
                    self.rows.get("tasks").copied().unwrap_or(0),
                    self.seeded.len(),
                    "{tag}: a task row beyond or short of the seed: {self:?}"
                );
                assert_eq!(
                    self.leases.len(),
                    claims.len(),
                    "{tag}: a lease beyond the claims: {self:?}"
                );
                let mut lease_runs: Vec<&str> =
                    self.leases.iter().map(|lease| lease.run.as_str()).collect();
                lease_runs.sort();
                let run_rows: Vec<&str> = self.runs.iter().map(|run| run.id.as_str()).collect();
                assert_eq!(
                    run_rows, lease_runs,
                    "{tag}: a Run without a lease, or a lease without its Run: {self:?}"
                );
                for table in ["runs", "leases", "peer_reservations", "request_keys"] {
                    assert_eq!(
                        self.rows.get(table).copied().unwrap_or(0),
                        claims.len(),
                        "{tag}: {table} rows beyond the claims: {self:?}"
                    );
                }
            }
            fn assert_untouched(&self, id: &str, tag: &str) {
                let task = self
                    .task(id)
                    .unwrap_or_else(|| panic!("{tag}: the seeded {id} row is missing: {self:?}"));
                assert_eq!(
                    (&task.1, task.2, task.3.as_deref()),
                    (&orch_domain::TaskStatus::Todo, 0, None),
                    "{tag}: {id} holds no claim and must be untouched: {self:?}"
                );
                assert!(
                    self.lease(id).is_none(),
                    "{tag}: {id}: stray lease: {self:?}"
                );
                assert!(
                    self.runs.iter().all(|run| run.task_id != id),
                    "{tag}: {id}: a Run with no claim: {self:?}"
                );
            }
            fn assert_claimed(&self, claim: &Claim, tag: &str) {
                let id = claim.task.as_str();
                let task = self.task(id).expect("seeded");
                assert_eq!(
                    (&task.1, task.2, task.3.as_deref()),
                    (&orch_domain::TaskStatus::InProgress, 1, Some(AGENT)),
                    "{tag}: {id} holds a lease and must be in progress: {self:?}"
                );
                let lease = self
                    .lease(id)
                    .unwrap_or_else(|| panic!("{tag}: {id}: no lease: {self:?}"));
                if let Some(run) = &claim.run {
                    assert_eq!(&lease.run, run, "{tag}: {id}: not the run observed");
                }
                if let Some(epoch) = claim.epoch {
                    assert_eq!(lease.epoch, epoch, "{tag}: {id}: not the epoch observed");
                }
                assert_eq!(lease.agent, AGENT, "{tag}: {id}");
                let run = self
                    .runs
                    .iter()
                    .find(|run| run.id == lease.run)
                    .unwrap_or_else(|| panic!("{tag}: {id}: the lease has no Run: {self:?}"));
                assert_eq!(
                    (
                        run.task_id.as_str(),
                        run.agent_id.as_str(),
                        run.attempt,
                        run.status,
                        run.workspace_path.as_str(),
                    ),
                    (id, AGENT, 1, orch_domain::RunStatus::Preparing, "remote:w1"),
                    "{tag}: {id}: the Run is not what a claim creates: {run:?}"
                );
                assert!(
                    run.finished_at.is_none() && run.pid.is_none() && run.error.is_none(),
                    "{tag}: {id}: the drain finished or started the Run: {run:?}"
                );
                let at = self
                    .leases
                    .iter()
                    .position(|other| other.task == id)
                    .expect("found above");
                let record = self.reservations[at]
                    .as_ref()
                    .unwrap_or_else(|| panic!("{tag}: {id}: no reservation: {self:?}"));
                assert_eq!(
                    record.reservation.lease, *lease,
                    "{tag}: {id}: the reservation names another lease"
                );
                assert_eq!(record.reservation.alias, ALIAS, "{tag}: {id}");
                assert_eq!(record.reservation.execution_key, lease.run, "{tag}: {id}");
                assert!(record.reservation.valid(), "{tag}: {id}: {record:?}");
                assert_ne!(
                    record.state,
                    PeerReservationState::Closed,
                    "{tag}: {id}: a drain closed the reservation"
                );
            }
        }

        async fn terminal(root: &std::path::Path, seeded: &[String]) -> Terminal {
            let data = owner::acquire(root).await;
            let storage =
                SqliteStorage::open(data.clone(), orch_infra::sqlite::StorageOptions::default())
                    .unwrap();
            let view = storage.read(owner::caller()).await.unwrap();
            let leases = view.read_leases().await.unwrap();
            let mut runs = Vec::new();
            let mut request = PageRequest::default();
            loop {
                let page = view
                    .list(
                        &Filter::Runs {
                            task: None,
                            agent: None,
                            finished_since: None,
                        },
                        &request,
                    )
                    .await
                    .unwrap();
                for row in page.items {
                    let Entity::Run(run) = row.entity else {
                        panic!("a Run listing returned {:?}", row.entity)
                    };
                    runs.push(*run);
                }
                match page.next_cursor {
                    Some(cursor) => request.cursor = Some(cursor),
                    None => break,
                }
            }
            runs.sort_by(|a, b| a.id.cmp(&b.id));
            let mut reservations = Vec::new();
            for lease in &leases {
                reservations.push(view.read_peer_reservation(ALIAS, &lease.run).await.unwrap());
            }
            let mut tasks = Vec::new();
            for id in seeded {
                let Some(row) = view.get(EntityKind::Task, id).await.unwrap() else {
                    continue;
                };
                let Entity::Task(task) = row.entity else {
                    panic!("{id} is not a task")
                };
                tasks.push((id.clone(), task.status, task.attempts, task.assignee));
            }
            drop(view);
            storage.close().await.unwrap();
            let rows = owner::inventory(&data)
                .into_iter()
                .filter(|(_, rows)| !rows.is_empty())
                .map(|(table, rows)| (table, rows.len()))
                .collect();
            Terminal {
                leases,
                runs,
                reservations,
                tasks,
                rows,
                seeded: seeded.to_vec(),
            }
        }

        /// What a `Submitted` or `Held` reply says of the claim it reports,
        /// every field it carries bound: the task the caller asked for, the one
        /// agent and alias the fixture selects, and (for `Held`) that a refusal
        /// says why. The run and the epoch go back in the claim, which the
        /// durable rows are then required to hold. Any other reply names no
        /// claim.
        fn named_reply(asked: &str, reply: &NativeRemoteOutcome, tag: &str) -> Option<Claim> {
            let (task, run, agent, alias, epoch) = match reply {
                NativeRemoteOutcome::Submitted {
                    task,
                    run,
                    agent,
                    alias,
                    epoch,
                } => (task, run, agent, alias, epoch),
                NativeRemoteOutcome::Held {
                    task,
                    run,
                    agent,
                    alias,
                    epoch,
                    reason,
                } => {
                    assert!(!reason.is_empty(), "{tag}: a refusal says why: {reply:?}");
                    (task, run, agent, alias, epoch)
                }
                _ => return None,
            };
            assert_eq!(
                task, asked,
                "{tag}: the reply names another task: {reply:?}"
            );
            assert_eq!(
                (agent.as_str(), alias.as_str()),
                (AGENT, ALIAS),
                "{tag}: the reply names another agent or alias: {reply:?}"
            );
            assert!(!run.is_empty(), "{tag}: the reply names no run: {reply:?}");
            Some(Claim::named((task.clone(), run.clone(), *epoch)))
        }

        /// The lease a `Submitted` outcome promised for `asked`: task, run, epoch.
        fn submitted(asked: &str, outcome: NativeRemoteOutcome) -> (String, String, u64) {
            match named_reply(asked, &outcome, "submitted") {
                Some(claim) if matches!(outcome, NativeRemoteOutcome::Submitted { .. }) => (
                    claim.task,
                    claim.run.expect("a reply names its run"),
                    claim.epoch.expect("a reply names its epoch"),
                ),
                _ => panic!("not submitted: {outcome:?}"),
            }
        }

        /// Owner and transport, drained in the required order, and the
        /// handles released one at a time. The assertion at each step is made
        /// at the moment the call returned, with no turn in between.
        #[tokio::test]
        async fn each_drain_has_joined_when_it_returns_and_each_holder_is_absent_at_its_own_check()
        {
            let (mut live, outcome) = claimed().await;
            let first = submitted(TASK_ONE, outcome);
            assert_eq!(live.submitted_keys(), vec![first.1.clone()]);
            let canaries = Canaries::of(&live);
            let hub_live = live.hub_strong();

            live.transport.take().unwrap().shutdown().await;
            let hub_after_transport = live.hub_strong();
            assert!(
                hub_after_transport < hub_live && hub_after_transport > 2,
                "the transport's tasks have all ended: {hub_live} then {hub_after_transport}"
            );
            canaries.assert_held("transport joined, owner not drained");
            assert_handles_revoked(&live, "joined-transport");

            let report = live.runtime().shutdown().await;
            assert_eq!(
                report,
                orch_engine::NativeShutdown {
                    completed: 0,
                    failed: 0,
                    restart_remaining: 0,
                    workspace_outstanding: vec![],
                }
            );
            assert_eq!(
                live.hub_strong(),
                2,
                "the owner's drain returned while it still held the hub"
            );
            canaries.assert_held("owner drained, caller handles held");
            assert_handles_revoked(&live, "joined-owner");

            drop(live.bridge.take());
            assert!(
                canaries.hub.upgrade().is_some() && canaries.hub_owner.upgrade().is_some(),
                "the authority handle alone still holds the hub"
            );
            drop(live.authority.take());
            assert!(
                canaries.hub.upgrade().is_none(),
                "the last handle was released and the hub is still held"
            );
            assert!(
                canaries.hub_owner.upgrade().is_none(),
                "the hub is gone and the transport's owner reference is still held"
            );
            assert!(
                canaries.facade.upgrade().is_some(),
                "the native owner is still held by the caller"
            );
            assert!(data_dir_is_held(&canaries.root));

            drop(live.runtime.take());
            assert!(
                canaries.facade.upgrade().is_none(),
                "the last native owner was dropped and is still held"
            );
            canaries.settle_absent("last owner dropped").await;
            canaries.assert_stays_absent("after further turns").await;
            assert_eq!(live.log.count("hub-owner-dropped"), 1);

            let rows = terminal(&canaries.root, &canaries.seeded).await;
            rows.assert_claims(&[Claim::named(first)], "orderly");
        }

        /// The one independently witnessed exception to live delivery.
        /// Classification uses the facade's typed outbox error, its session's
        /// offline and error callbacks, and the independent socket decoder.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Delivery {
            SubmitDecoded,
            NativeOutboxOverloadDisconnected,
        }

        fn classify_delivery(
            events: &[LinkEvent],
            eof: bool,
            keys: &[String],
            run: &str,
        ) -> Option<Delivery> {
            match (events, keys) {
                ([LinkEvent::Handshake, LinkEvent::Negotiated], [key]) if key == run => {
                    Some(Delivery::SubmitDecoded)
                }
                _ if outbox_disconnect(events, eof, keys) => {
                    Some(Delivery::NativeOutboxOverloadDisconnected)
                }
                _ => None,
            }
        }

        fn outbox_disconnect(events: &[LinkEvent], eof: bool, keys: &[String]) -> bool {
            use LinkEvent::*;
            eof && keys.is_empty()
                && matches!(
                    events,
                    [
                        Handshake,
                        Negotiated,
                        OutboxOverloaded,
                        Offline,
                        OutboxDisconnectReported
                    ]
                )
        }

        fn joined_outbox_disconnect(events: &[LinkEvent], eof: bool, keys: &[String]) -> bool {
            // run_link's scope guard marks the alias offline once more on exit.
            matches!(events.split_last(), Some((LinkEvent::Offline, session))
                if outbox_disconnect(session, eof, keys))
        }

        fn assert_joined_outbox_disconnect(live: &Live, tag: &str) {
            assert!(
                joined_outbox_disconnect(
                    &live.link.notes(),
                    live.log.position("worker-eof").is_some(),
                    &live.submitted_keys(),
                ),
                "{tag}: joined transport changed the disconnect evidence: {}",
                live.trace()
            );
        }

        async fn live_delivery(live: &Live, run: &str) -> Delivery {
            let mut arrived = live.worker.arrived.clone();
            let delivered = tokio::time::timeout(HANG, arrived.wait_for(|count| *count != 0))
                .await
                .unwrap_or_else(|_| panic!("no Submit or socket end: {}", live.trace()))
                .is_ok();
            if !delivered {
                live.until_eof().await;
                let mut events = live.link.0.subscribe();
                // EOF and offline reporting can be observed in either order.
                // Wait for the report only after this facade observed overload.
                if events.borrow().contains(&LinkEvent::OutboxOverloaded) {
                    tokio::time::timeout(
                        HANG,
                        events.wait_for(|events| {
                            events.iter().any(|event| {
                                matches!(
                                    event,
                                    LinkEvent::OutboxDisconnectReported | LinkEvent::OtherError(_)
                                )
                            })
                        }),
                    )
                    .await
                    .expect("the outbox error has a session disposition")
                    .expect("the link observation is still held");
                }
            }
            let delivery = classify_delivery(
                &live.link.notes(),
                live.log.position("worker-eof").is_some(),
                &live.submitted_keys(),
                run,
            )
            .unwrap_or_else(|| panic!("unclassified delivery for {run}: {}", live.trace()));
            if delivery == Delivery::NativeOutboxOverloadDisconnected {
                assert_offline(live);
            }
            delivery
        }

        fn assert_offline(live: &Live) {
            let refusal = live
                .authority
                .as_ref()
                .unwrap()
                .pin_selected(LINK_ALIAS, "r39-after-outbox", owner::WORKER)
                .expect_err("the lost link must not grant new custody");
            assert!(
                matches!(refusal, Error::Domain(orch_domain::DomainError::Other(reason))
                if reason == MISSING_CUSTODY)
            );
        }

        /// A held unsent claim is a refusal on record, not a failed phase
        /// (E869): the stop report counts one native outbox failure and
        /// nothing else, whatever became of the claim.
        fn assert_outbox_shutdown(report: &orch_engine::NativeShutdown, tag: &str) {
            assert_eq!(
                report,
                &orch_engine::NativeShutdown {
                    completed: 0,
                    failed: 1,
                    restart_remaining: 0,
                    workspace_outstanding: vec![],
                },
                "{tag}: one native outbox failure and no other drain work",
            );
        }

        async fn replay_after_disconnect(live: &Live, key: &str) -> NativeRemoteOutcome {
            tokio::time::timeout(HANG, live.runtime().dispatch_remote(remote(TASK_ONE, key)))
                .await
                .expect("the replay answers after the link goes offline")
                .unwrap()
        }

        fn assert_replay(replay: Option<&NativeRemoteOutcome>, run: &str, tag: &str) {
            assert!(
                matches!(replay, Some(NativeRemoteOutcome::Replay(Some(key))) if key == run),
                "{tag}: same-key replay after loss of custody: expected {run}, got {replay:?}"
            );
        }

        async fn assert_same_key_replay(live: &Live, key: &str, run: &str, tag: &str) {
            let replay = replay_after_disconnect(live, key).await;
            assert_replay(Some(&replay), run, tag);
        }

        #[test]
        fn delivery_classifier_requires_the_named_submit_or_the_complete_outbox_disconnect() {
            use LinkEvent::*;
            let ready = [Handshake, Negotiated];
            let run = "run_r39";
            assert_eq!(
                classify_delivery(&ready, false, &[run.into()], run),
                Some(Delivery::SubmitDecoded)
            );
            let overload = [
                Handshake,
                Negotiated,
                OutboxOverloaded,
                Offline,
                OutboxDisconnectReported,
            ];
            assert_eq!(
                classify_delivery(&overload, true, &[], run),
                Some(Delivery::NativeOutboxOverloadDisconnected)
            );
            let mut joined = overload.to_vec();
            joined.push(Offline);
            assert!(joined_outbox_disconnect(&joined, true, &[]));
            assert!(!joined_outbox_disconnect(&overload, true, &[]));
            // A planned stop can leave both offline callbacks while cutting
            // off the session error report. The extra Offline is no substitute.
            joined.remove(4);
            assert!(!joined_outbox_disconnect(&joined, true, &[]));
            for omitted in 0..overload.len() {
                let mut incomplete = overload.to_vec();
                incomplete.remove(omitted);
                assert_eq!(
                    classify_delivery(&incomplete, true, &[], run),
                    None,
                    "{incomplete:?}"
                );
            }
            let mut wrong_order = overload.clone();
            wrong_order.swap(2, 3);
            let mut other_error = overload.to_vec();
            other_error.push(OtherError("worker frame I/O".into()));
            for (events, eof, keys) in [
                (&overload[..], false, vec![]),
                (&overload[..], true, vec![run.into()]),
                (&wrong_order[..], true, vec![]),
                (&other_error[..], true, vec![]),
                (&ready[..], false, vec!["run_other".into()]),
                (&ready[..], false, vec![run.into(), run.into()]),
            ] {
                assert_eq!(
                    classify_delivery(events, eof, &keys, run),
                    None,
                    "{events:?}, {eof}, {keys:?}"
                );
            }
        }

        #[test]
        fn outbox_shutdown_requires_one_extra_failure_and_no_other_drain_work() {
            let receipt = |failed| orch_engine::NativeShutdown {
                completed: 0,
                failed,
                restart_remaining: 0,
                workspace_outstanding: vec![],
            };
            let good = receipt(1);
            assert_outbox_shutdown(&good, "exact");
            for bad in [
                receipt(0),
                // The count a held unsent claim used to add (E869).
                receipt(2),
                orch_engine::NativeShutdown {
                    completed: 1,
                    ..good.clone()
                },
                orch_engine::NativeShutdown {
                    restart_remaining: 1,
                    ..good.clone()
                },
                orch_engine::NativeShutdown {
                    workspace_outstanding: vec!["run_r39".into()],
                    ..good.clone()
                },
            ] {
                assert!(
                    std::panic::catch_unwind(|| {
                        assert_outbox_shutdown(&bad, "wrong shutdown receipt");
                    })
                    .is_err(),
                    "{bad:?}"
                );
            }
        }

        fn assert_outbox_custody(rows: &Terminal, tag: &str) {
            assert_eq!(
                rows.reservations[0].as_ref().unwrap().state,
                PeerReservationState::Uncertain,
                "{tag}: the unsent reservation remains uncertain"
            );
        }

        fn announce_outbox(tag: &str) {
            eprintln!("R39 named outcome NativeOutboxOverloadDisconnected: {tag}");
        }

        fn live_claim_reply(reply: &NativeRemoteOutcome, tag: &str) -> (Claim, bool) {
            let accepted = match reply {
                NativeRemoteOutcome::Submitted { .. } => true,
                NativeRemoteOutcome::Held { reason, .. } if reason == MISSING_CUSTODY => false,
                other => panic!("{tag}: unexpected dispatch reply {other:?}"),
            };
            (
                named_reply(TASK_ONE, reply, tag).expect("the reply identifies a claim"),
                accepted,
            )
        }

        /// The three things a caller can lose.
        #[derive(Clone, Copy, Debug)]
        enum Custodian {
            Owner,
            Transport,
            Handles,
        }

        /// The caller is lost with no drain at all: its owner, its transport
        /// and its two handles are simply dropped, in this order. The data
        /// directory, the hub, its owner reference and the native owner each
        /// stay held until the last of the three is gone, and none stays held
        /// after it.
        async fn caller_loss(order: [Custodian; 3]) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let submits = SubmitLedger::default();
            let mut live = open_with(
                &listener,
                vec![],
                Weight::Light.description(),
                Some(submits.clone()),
            )
            .await;
            let tag = format!("{order:?}");
            let (first, accepted) = live_claim_reply(
                &live.dispatch_selectable(TASK_ONE, "one").await.unwrap(),
                &tag,
            );
            let run = first.run.as_deref().unwrap();
            let canaries = Canaries::of(&live);
            submits.assert_attempt(Some((run, live_enqueue(accepted))), &tag);
            if live_delivery(&live, run).await == Delivery::NativeOutboxOverloadDisconnected {
                assert_same_key_replay(&live, "one", run, &tag).await;
                live.transport.take().unwrap().shutdown().await;
                assert_handles_revoked(&live, &tag);
                canaries.assert_held(&tag);
                let report = live.runtime().shutdown().await;
                assert_joined_outbox_disconnect(&live, &tag);
                assert_outbox_shutdown(&report, &tag);
                assert_eq!(
                    live.hub_strong(),
                    2,
                    "{tag}: the owner drain retained the hub"
                );
                canaries.assert_held(&tag);
                drop(live.bridge.take());
                drop(live.authority.take());
                drop(live.runtime.take());
                canaries.settle_absent(&tag).await;
                canaries.assert_stays_absent(&tag).await;
                assert_eq!(live.log.count("hub-owner-dropped"), 1, "{tag}");
                submits.assert_attempt(Some((run, live_enqueue(accepted))), &tag);
                assert!(live.submitted_keys().is_empty(), "{tag}");
                let rows = terminal(&canaries.root, &canaries.seeded).await;
                rows.assert_claims(&[first], &tag);
                assert_outbox_custody(&rows, &tag);
                announce_outbox(&format!("{tag}: joined overload, drop order did not run"));
                return;
            }
            assert!(
                accepted,
                "{tag}: a decoded Submit needs a successful enqueue"
            );
            for (at, lost) in order.iter().enumerate() {
                match lost {
                    Custodian::Owner => drop(live.runtime.take()),
                    Custodian::Transport => drop(live.transport.take()),
                    Custodian::Handles => {
                        drop(live.bridge.take());
                        drop(live.authority.take());
                    }
                }
                if matches!(lost, Custodian::Transport) {
                    // A dropped transport closes its socket whatever else the
                    // caller still holds, and refuses what is still held.
                    live.until_eof().await;
                    if live.bridge.is_some() {
                        assert_handles_revoked(&live, "transport dropped");
                    }
                }
                if at < 2 {
                    turns(16).await;
                    canaries.assert_held(&format!(
                        "{order:?}: {lost:?} lost, {:?} still held",
                        &order[at + 1..]
                    ));
                }
            }
            canaries
                .settle_absent(&format!("{order:?}: the last custodian lost"))
                .await;
            canaries.assert_stays_absent(&format!("{order:?}")).await;
            assert_eq!(live.log.count("hub-owner-dropped"), 1, "{order:?}");
            assert_eq!(live.submits(), 1, "{order:?}: nothing was resent");
            assert_eq!(live.submitted_keys(), vec![run], "{tag}");
            submits.assert_attempt(Some((run, Ok(()))), &tag);
            let rows = terminal(&canaries.root, &canaries.seeded).await;
            rows.assert_claims(&[first], &tag);
        }

        macro_rules! caller_loss_in_order {
            ($name:ident, $a:ident, $b:ident, $c:ident) => {
                #[tokio::test]
                async fn $name() {
                    caller_loss([Custodian::$a, Custodian::$b, Custodian::$c]).await;
                }
            };
        }
        caller_loss_in_order!(
            a_lost_caller_dropping_owner_then_transport_then_handles_releases_only_at_the_last,
            Owner,
            Transport,
            Handles
        );
        caller_loss_in_order!(
            a_lost_caller_dropping_owner_then_handles_then_transport_releases_only_at_the_last,
            Owner,
            Handles,
            Transport
        );
        caller_loss_in_order!(
            a_lost_caller_dropping_transport_then_owner_then_handles_releases_only_at_the_last,
            Transport,
            Owner,
            Handles
        );
        caller_loss_in_order!(
            a_lost_caller_dropping_transport_then_handles_then_owner_releases_only_at_the_last,
            Transport,
            Handles,
            Owner
        );
        caller_loss_in_order!(
            a_lost_caller_dropping_handles_then_owner_then_transport_releases_only_at_the_last,
            Handles,
            Owner,
            Transport
        );
        caller_loss_in_order!(
            a_lost_caller_dropping_handles_then_transport_then_owner_releases_only_at_the_last,
            Handles,
            Transport,
            Owner
        );

        const TASK_WIDE: &str = "tsk_r39_wide";
        const RUNTIME_STOPPING: &str = "Peer runtime stopping";

        fn live_enqueue(accepted: bool) -> std::result::Result<(), &'static str> {
            if accepted {
                Ok(())
            } else {
                Err(MISSING_CUSTODY)
            }
        }

        #[derive(Clone, Debug)]
        enum SubmitRefusal {
            DomainOther(String),
            Unexpected { diagnostic: String },
        }

        impl std::fmt::Display for SubmitRefusal {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    Self::DomainOther(reason) => write!(f, "DomainError::Other({reason:?})"),
                    Self::Unexpected { diagnostic } => f.write_str(diagnostic),
                }
            }
        }

        #[derive(Clone, Debug)]
        struct SubmitAttempt {
            alias: String,
            key: String,
            result: std::result::Result<(), SubmitRefusal>,
        }

        #[derive(Clone, Default)]
        struct SubmitLedger(Arc<Mutex<Vec<SubmitAttempt>>>);

        impl SubmitLedger {
            fn accepted_count(&self) -> usize {
                self.0
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|row| row.result.is_ok())
                    .count()
            }

            fn assert_live_attempt(&self, run: &str, accepted: bool, tag: &str) {
                self.assert_attempt(Some((run, live_enqueue(accepted))), tag);
            }

            fn attempted_run(&self) -> Option<String> {
                self.0.lock().unwrap().first().map(|row| row.key.clone())
            }

            fn assert_attempt(
                &self,
                expected: Option<(&str, std::result::Result<(), &str>)>,
                tag: &str,
            ) {
                let rows = self.0.lock().unwrap().clone();
                match (rows.as_slice(), expected) {
                    ([], None) => {}
                    ([row], Some((key, result))) if row.alias == ALIAS && row.key == key => {
                        match (&row.result, result) {
                            (Ok(()), Ok(())) => {}
                            (Err(SubmitRefusal::DomainOther(actual)), Err(expected))
                                if actual == expected => {}
                            (Err(actual), _) => {
                                panic!("{tag}: Submit {key} expected {result:?}, got {actual}")
                            }
                            (Ok(()), Err(expected)) => {
                                panic!(
                                    "{tag}: Submit {key} expected refusal {expected:?}, got acceptance"
                                )
                            }
                        }
                    }
                    _ => panic!(
                        "{tag}: original Submit attempts: expected {expected:?}, got {rows:?}"
                    ),
                }
            }
        }

        #[test]
        fn outbox_evidence_does_not_credit_an_unrelated_submit_refusal() {
            use LinkEvent::*;
            let run = "run_r39";
            let events = [
                Handshake,
                Negotiated,
                OutboxOverloaded,
                Offline,
                OutboxDisconnectReported,
                Offline,
            ];
            assert!(joined_outbox_disconnect(&events, true, &[]));
            assert_outbox_shutdown(
                &orch_engine::NativeShutdown {
                    completed: 0,
                    failed: 1,
                    restart_remaining: 0,
                    workspace_outstanding: vec![],
                },
                "outbox failure",
            );
            let ledger = SubmitLedger::default();
            for reason in [MISSING_CUSTODY, RUNTIME_STOPPING, "unrelated frame refusal"] {
                *ledger.0.lock().unwrap() = vec![SubmitAttempt {
                    alias: ALIAS.into(),
                    key: run.into(),
                    result: Err(SubmitRefusal::DomainOther(reason.into())),
                }];
                let live = std::panic::catch_unwind(|| {
                    ledger.assert_live_attempt(run, false, "live outbox");
                });
                assert_eq!(live.is_ok(), reason == MISSING_CUSTODY, "{reason}");
                let stopped = std::panic::catch_unwind(|| {
                    ledger.assert_attempt(Some((run, Err(RUNTIME_STOPPING))), "after stop");
                });
                assert_eq!(stopped.is_ok(), reason == RUNTIME_STOPPING, "{reason}");
            }
        }

        // Record the native authority's answer at the enqueue boundary. The
        // socket reader records delivery independently.
        struct ObservedAuthority {
            inner: Arc<dyn RemoteExecutionAuthority>,
            submits: SubmitLedger,
        }

        #[async_trait]
        impl RemoteExecutionAuthority for ObservedAuthority {
            fn pin_original(&self, alias: &str, key: &str) -> Result<()> {
                self.inner.pin_original(alias, key)
            }

            fn pin_selected(&self, alias: &str, key: &str, worker: &str) -> Result<()> {
                self.inner.pin_selected(alias, key, worker)
            }

            fn release_selected_pin(&self, alias: &str, key: &str, worker: &str) -> Result<bool> {
                self.inner.release_selected_pin(alias, key, worker)
            }

            fn preflight_original(&self, request: &RemoteSubmit) -> Result<()> {
                self.inner.preflight_original(request)
            }

            fn submit_original(&self, request: RemoteSubmit) -> Result<RemoteExecuteHandle> {
                let alias = request.alias.clone();
                let key = request.exec_key.clone();
                let result = self.inner.submit_original(request);
                self.submits.0.lock().unwrap().push(SubmitAttempt {
                    alias,
                    key,
                    result: result.as_ref().map(|_| ()).map_err(|error| {
                        // The actual error still goes back to the owner. Retain
                        // the domain variant and exact reason at the boundary.
                        match error {
                            Error::Domain(orch_domain::DomainError::Other(reason)) => {
                                SubmitRefusal::DomainOther(reason.clone())
                            }
                            other => SubmitRefusal::Unexpected {
                                diagnostic: format!("{other:?}"),
                            },
                        }
                    }),
                });
                result
            }

            fn original_binding(
                &self,
                alias: &str,
                key: &str,
            ) -> Result<orch_core::store::leases::restart::ExecutionIdentity> {
                self.inner.original_binding(alias, key)
            }

            fn rehydrate_original(
                &self,
                binding: orch_core::store::leases::restart::ExecutionIdentity,
            ) -> Result<RemoteExecuteHandle> {
                self.inner.rehydrate_original(binding)
            }

            fn acknowledge_closed(&self, closure: &KnownPeerClosure) -> Result<()> {
                self.inner.acknowledge_closed(closure)
            }

            async fn observe_terminal(
                &self,
                transition: PeerTransition,
            ) -> Result<Arc<RemoteOutcome>> {
                self.inner.observe_terminal(transition).await
            }

            async fn observe(&self, transition: PeerTransition) -> Result<()> {
                self.inner.observe(transition).await
            }
        }

        /// The same construction as `open`, with `extra` tasks seeded beside
        /// the three, and the first task's description as given.
        async fn open_with(
            listener: &tokio::net::TcpListener,
            extra: Vec<Entity>,
            one: String,
            submits: Option<SubmitLedger>,
        ) -> Live {
            let (root, data) = owner::root();
            let mut tasks = vec![
                owner::task(TASK_ONE, one),
                owner::task(TASK_TWO, "two".into()),
                owner::task(TASK_THREE, "three".into()),
            ];
            tasks.extend(extra);
            let seeded: Vec<String> = tasks
                .iter()
                .map(|entity| match entity {
                    Entity::Task(task) => task.id.clone(),
                    other => panic!("the fixture seeds tasks only, not {other:?}"),
                })
                .collect();
            owner::seed(root.path(), data.clone(), tasks).await;
            let dir = root.path();
            let image = dir.join("held-image");
            std::fs::copy(std::env::current_exe().unwrap(), &image).unwrap();
            std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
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
            let runtime =
                NativeRuntime::build(dir.into(), data, owner::caller(), image, environment, seams)
                    .await
                    .unwrap();
            let paths = Paths::new(dir);
            FileRemoteStore::new(paths.clone())
                .add(RemoteConfig {
                    alias: ALIAS.into(),
                    addr: listener.local_addr().unwrap().to_string(),
                    added_at: "now".into(),
                })
                .await
                .unwrap();
            // The file daemon's liveness stands in as a lock held by this process.
            tokio::fs::write(paths.lock_path(), std::process::id().to_string())
                .await
                .unwrap();

            let log = Log::default();
            let link = LinkWatch::default();
            let facade = Arc::downgrade(&runtime.owner());
            let observed = Arc::new(Observed {
                inner: runtime.owner(),
                log: log.clone(),
                link: link.clone(),
                outbox_control: Mutex::default(),
            });
            let hub_owner = Arc::downgrade(&observed);
            let mut transport =
                NativePeerRuntime::prepare(observed, runtime.take_issuer().unwrap())
                    .await
                    .unwrap();
            let bridge = transport.bridge();
            let authority = transport.execution_authority();
            let installed: Arc<dyn RemoteExecutionAuthority> = match submits {
                Some(submits) => Arc::new(ObservedAuthority {
                    inner: authority.clone(),
                    submits,
                }),
                None => authority.clone(),
            };
            runtime
                .install_transport(bridge.clone(), installed, transport.take_recovered())
                .unwrap();
            transport.start();
            let (mut io, _controller) = tokio::time::timeout(
                HANG,
                handshake_advertising(
                    listener,
                    Some(1),
                    owner::WORKER,
                    None,
                    vec![owner::advertised()],
                ),
            )
            .await
            .expect("the controller dialed and completed the handshake");
            link.note(LinkEvent::Handshake);
            fence(&mut io, &link, authority.as_ref()).await;
            Live {
                root,
                runtime: Some(runtime),
                transport: Some(transport),
                bridge: Some(bridge),
                authority: Some(authority),
                facade,
                hub_owner,
                log: log.clone(),
                link: link.clone(),
                worker: Worker::spawn(io, log, link.clone()),
                setup_listener: None,
                injected_outbox_refusal: false,
                seeded,
            }
        }

        async fn open_ready(listener: &tokio::net::TcpListener, weight: Weight) -> Live {
            open_ready_with(listener, weight, None).await
        }

        async fn open_ready_with(
            listener: &tokio::net::TcpListener,
            weight: Weight,
            submits: Option<SubmitLedger>,
        ) -> Live {
            let live = open_with(
                listener,
                vec![owner::task(TASK_WIDE, "\\".repeat(560_000))],
                weight.description(),
                submits,
            )
            .await;
            // Custody is already established by the fixture's own fence. This
            // is the one thing it cannot show: that the engine selects the
            // worker, which an oversized request, refused before any pin or
            // claim, reports without leaving a claim or a Submit behind.
            tokio::time::timeout(HANG, async {
                loop {
                    match live
                        .runtime()
                        .dispatch_remote(remote(TASK_WIDE, "ready"))
                        .await
                    {
                        Ok(NativeRemoteOutcome::Unsendable(_)) => break,
                        Ok(NativeRemoteOutcome::Blocked("unavailable" | "remote")) => {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        other => panic!("the readiness probe was {other:?}"),
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("the engine never selected the worker: {}", live.trace()));
            live
        }

        async fn open_observed(
            listener: &tokio::net::TcpListener,
            weight: Weight,
        ) -> (Live, SubmitLedger) {
            let submits = SubmitLedger::default();
            let live = open_ready_with(listener, weight, Some(submits.clone())).await;
            (live, submits)
        }

        /// How heavy the claimed task is. A heavy task's description, and so
        /// the Run's prompt that the claim stores, is large enough that the
        /// writer takes far longer to commit its claim than the scheduler takes
        /// to join the transport. That only makes an admitted phase more likely
        /// to still be unfinished when the owner's drain begins, and nothing
        /// below depends on it for correctness.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Weight {
            Light,
            Heavy,
        }
        impl Weight {
            fn description(self) -> String {
                match self {
                    Weight::Light => "one".into(),
                    Weight::Heavy => "a".repeat(400_000),
                }
            }
        }

        /// The only dispatch's caller is lost at `loss`, so it may have claimed
        /// nothing, or claimed and been lost before it heard. Replaying the
        /// same key is its own receipt: exactly one claim and one Submit for it
        /// either way. The transport is then joined first, then the owner, then
        /// every holder is released and the rows are read back. Returns what the
        /// replay found.
        async fn lost_dispatch_caller_then_replay(loss: Loss) -> &'static str {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (mut live, submits) = open_observed(&listener, Weight::Light).await;
            let canaries = Canaries::of(&live);
            let tag = format!("lost at {loss:?}");

            let (lost, parked) = if loss == Loss::Parked {
                let ParkedClaim {
                    claim,
                    release,
                    caller,
                } = park_claim(live.runtime(), "lost", false).await;
                drop(caller);
                (None, Some((claim, release)))
            } else {
                let mut dispatch =
                    std::pin::pin!(live.runtime().dispatch_remote(remote(TASK_ONE, "lost")));
                (drive_to(dispatch.as_mut(), loss).await, None)
            };
            // The point must be the one named: a caller lost at a point the
            // dispatch had already passed would test another point.
            assert_eq!(
                lost.is_some(),
                loss == Loss::Told,
                "{tag}: the dispatch finished before its point, or not by its end: {lost:?}"
            );
            let (run, epoch, saw) = match live.dispatch_selectable(TASK_ONE, "lost").await {
                Ok(ref reply)
                    if matches!(reply, NativeRemoteOutcome::Submitted { .. })
                        || matches!(reply, NativeRemoteOutcome::Held { reason, .. } if reason == MISSING_CUSTODY) =>
                {
                    let (named, _) = live_claim_reply(reply, &tag);
                    (
                        named.run.expect("a reply names its run"),
                        named.epoch,
                        "claimed by the replay",
                    )
                }
                Ok(NativeRemoteOutcome::Replay(Some(run))) => {
                    (run, None, "claimed by the lost caller")
                }
                other => panic!("{tag}: the replay of a lost dispatch was {other:?}"),
            };
            // A caller that was not lost before it heard was told which claim
            // it made, and that is the claim the replay is the receipt of.
            let epoch = match (&lost, &parked) {
                (Some(Ok(told)), _) => {
                    let (told, _) = live_claim_reply(told, &tag);
                    assert_eq!(
                        told.run.as_deref(),
                        Some(run.as_str()),
                        "{tag}: the lost caller's reply and the replay name different runs"
                    );
                    if let Some(replayed) = epoch {
                        assert_eq!(told.epoch, Some(replayed), "{tag}: epochs differ");
                    }
                    epoch.or(told.epoch)
                }
                (Some(Err(error)), _) => panic!("{tag}: the dispatch finished with {error:?}"),
                (None, Some((claim, _))) => {
                    assert_eq!(
                        claim.run.as_deref(),
                        Some(run.as_str()),
                        "{tag}: the parked claim and the replay name different runs"
                    );
                    claim.epoch
                }
                (None, None) => epoch,
            };
            eprintln!("R39 {tag}: lost {lost:?}, {saw}");
            if let Some((_, release)) = parked {
                // Nothing crossed while the claim was parked; releasing it is
                // what lets its one Submit be enqueued.
                assert_eq!(live.submits(), 0, "{tag}: a parked claim was sent");
                release
                    .send(())
                    .expect("the claim is still parked at its barrier");
            }

            let delivery = live_delivery(&live, &run).await;
            let accepted = submits.accepted_count() == 1;
            submits.assert_live_attempt(&run, accepted, &tag);
            if delivery == Delivery::NativeOutboxOverloadDisconnected {
                assert_same_key_replay(&live, "lost", &run, &tag).await;
            }
            live.transport.take().unwrap().shutdown().await;
            live.until_eof().await;
            match delivery {
                Delivery::SubmitDecoded => {
                    assert!(accepted, "{tag}: the decoded Submit was accepted");
                    assert_eq!(
                        live.submitted_keys(),
                        vec![run.clone()],
                        "{tag}: one Submit for the claim"
                    );
                }
                Delivery::NativeOutboxOverloadDisconnected => {
                    assert!(live.submitted_keys().is_empty(), "{tag}");
                }
            }
            submits.assert_live_attempt(&run, accepted, &tag);
            assert_handles_revoked(&live, &tag);
            canaries.assert_held(&format!("{tag}: transport joined, owner not drained"));
            let report = live.runtime().shutdown().await;
            match delivery {
                Delivery::SubmitDecoded => assert_eq!(
                    report,
                    orch_engine::NativeShutdown {
                        completed: 0,
                        failed: 0,
                        restart_remaining: 0,
                        workspace_outstanding: vec![],
                    },
                    "{tag}"
                ),
                Delivery::NativeOutboxOverloadDisconnected => {
                    assert_joined_outbox_disconnect(&live, &tag);
                    assert_outbox_shutdown(&report, &tag)
                }
            }
            assert_eq!(
                live.hub_strong(),
                2,
                "{tag}: the owner's drain returned while it still held the hub"
            );
            drop(live.bridge.take());
            drop(live.authority.take());
            assert!(
                canaries.hub.upgrade().is_none() && canaries.hub_owner.upgrade().is_none(),
                "{tag}: both handles released and the hub is still held"
            );
            drop(live.runtime.take());
            canaries
                .settle_absent(&format!("{tag}: last owner dropped"))
                .await;
            canaries.assert_stays_absent(&tag).await;

            let rows = terminal(&canaries.root, &canaries.seeded).await;
            rows.assert_claims(
                &[Claim {
                    task: TASK_ONE.into(),
                    run: Some(run),
                    epoch,
                }],
                &tag,
            );
            if delivery == Delivery::NativeOutboxOverloadDisconnected {
                assert_outbox_custody(&rows, &tag);
                announce_outbox(&tag);
            }
            saw
        }

        /// A lost caller leaves one claim and one Submit for its key wherever
        /// it is lost. Where the claim stands at each point is fixed by what the
        /// dispatch is observed to have reached, so the replay's answer at each
        /// is asserted, not collected.
        #[tokio::test]
        async fn a_dispatch_caller_lost_at_any_poll_leaves_one_claim_and_one_submit_for_its_key() {
            let mut saw = std::collections::BTreeMap::new();
            for loss in [Loss::FirstPoll, Loss::Spawned, Loss::Parked, Loss::Told] {
                saw.insert(loss, lost_dispatch_caller_then_replay(loss).await);
            }
            eprintln!("R39 what the replay found: {saw:?}");
            assert_eq!(
                saw[&Loss::FirstPoll],
                "claimed by the replay",
                "a caller lost before it claimed anything left no claim to find"
            );
            assert_eq!(
                saw[&Loss::Parked],
                "claimed by the lost caller",
                "a caller lost after its claim was admitted left its claim for the replay"
            );
            assert_eq!(
                saw[&Loss::Told],
                "claimed by the lost caller",
                "a caller lost after it heard its claim left that claim for the replay"
            );
        }

        #[tokio::test]
        async fn a_committed_claim_from_a_lost_caller_stays_parked_through_transport_join() {
            use orch_engine::peer_facade::R39ClaimBarrier;

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut live = open_ready(&listener, Weight::Light).await;
            let canaries = Canaries::of(&live);
            let (admitted, admission) = tokio::sync::oneshot::channel();
            let (lost, caller_lost) = tokio::sync::oneshot::channel();
            let (committed, commitment) = tokio::sync::oneshot::channel();
            let (release, released) = tokio::sync::oneshot::channel();
            {
                let dispatch = R39ClaimBarrier {
                    admitted,
                    caller_lost,
                    committed,
                    release: released,
                }
                .scope(live.runtime().dispatch_remote(remote(TASK_ONE, "barrier")));
                tokio::select! {
                    arrived = admission => arrived.expect("the claim was admitted"),
                    reply = dispatch => panic!("dispatch returned before caller loss: {reply:?}"),
                    _ = tokio::time::sleep(HANG) => panic!("claim admission timed out"),
                }
            }
            lost.send(())
                .expect("the admitted claim survives caller loss");
            let (task, execution_key, epoch) = tokio::time::timeout(HANG, commitment)
                .await
                .expect("the claim committed after caller loss")
                .expect("the claim reached the barrier");
            assert_eq!(task, TASK_ONE);
            assert!(!execution_key.is_empty());
            assert!(epoch > 0);
            eprintln!("R39 parked after caller loss: {task} {execution_key} epoch {epoch}");
            assert!(
                live.submitted_keys().is_empty(),
                "Submit before transport stop"
            );

            tokio::time::timeout(HANG, live.transport.take().unwrap().shutdown())
                .await
                .expect("transport joins while the committed claim is parked");
            live.until_eof().await;
            assert_handles_revoked(&live, "transport joined with claim parked");
            canaries.assert_held("transport joined with surviving custodian");
            assert!(
                !release.is_closed(),
                "claim left the barrier before transport joined"
            );
            assert!(
                live.submitted_keys().is_empty(),
                "Submit before transport joined"
            );
            eprintln!("R39 transport joined with the claim still parked");

            assert!(
                drive(live.runtime().shutdown(), 1).await.0.is_none(),
                "owner drain must still be pending with the claim parked"
            );
            release
                .send(())
                .expect("the same claim is still parked at cancellation");
            let report = tokio::time::timeout(HANG, live.runtime().shutdown())
                .await
                .expect("a new drain joins the released claim");
            // The released claim's one Submit was refused by the stopped
            // transport: a refusal on record, not a failed phase (E869).
            assert_eq!(report.failed, 0, "{report:?}");
            assert_eq!(report.completed, 0, "{report:?}");
            assert_eq!(report.restart_remaining, 0, "{report:?}");
            assert!(report.workspace_outstanding.is_empty(), "{report:?}");
            assert_eq!(
                live.hub_strong(),
                2,
                "owner must release its hub at drain return"
            );

            canaries.assert_held("owner drained with caller handles still held");
            drop(live.bridge.take());
            drop(live.authority.take());
            assert!(canaries.hub.upgrade().is_none(), "last hub handle released");
            assert!(
                canaries.hub_owner.upgrade().is_none(),
                "last hub owner released"
            );
            drop(live.runtime.take());
            canaries.assert_joined_absent("last owner dropped");
            settled("data directory unlocked", || {
                !data_dir_is_held(&canaries.root)
            })
            .await;
            canaries
                .assert_stays_absent("after the last owner dropped")
                .await;
            assert!(
                live.submitted_keys().is_empty(),
                "the stopped transport decoded a Submit"
            );
            let rows = terminal(&canaries.root, &canaries.seeded).await;
            rows.assert_claims(
                &[Claim::named((task, execution_key, epoch))],
                "same committed claim",
            );
            assert_eq!(
                rows.reservations[0].as_ref().unwrap().state,
                PeerReservationState::Uncertain,
                "an unsent claim stays uncertain for recovery"
            );
            eprintln!(
                "R39 resumed owner drain: {report:?}; no Submit; durable claim and canaries verified"
            );
        }

        struct ParkedClaim<F> {
            claim: Claim,
            release: tokio::sync::oneshot::Sender<()>,
            caller: Option<F>,
        }

        async fn park_claim(
            runtime: &NativeRuntime,
            key: &'static str,
            keep: bool,
        ) -> ParkedClaim<
            impl Future<Output = std::result::Result<NativeRemoteOutcome, NativeRemoteError>>,
        > {
            let (admitted, admission) = tokio::sync::oneshot::channel();
            let (proceed, caller_lost) = tokio::sync::oneshot::channel();
            let (committed, commitment) = tokio::sync::oneshot::channel();
            let (release, released) = tokio::sync::oneshot::channel();
            let mut dispatch = Box::pin(
                orch_engine::peer_facade::R39ClaimBarrier {
                    admitted,
                    caller_lost,
                    committed,
                    release: released,
                }
                .scope(runtime.dispatch_remote(remote(TASK_ONE, key))),
            );
            tokio::select! {
                arrived = admission => arrived.expect("the claim was admitted"),
                reply = &mut dispatch => panic!("dispatch returned before admission: {reply:?}"),
                _ = tokio::time::sleep(HANG) => panic!("claim admission timed out"),
            }
            let caller = if keep {
                Some(dispatch)
            } else {
                drop(dispatch);
                None
            };
            // In the kept case this signal only lets the barrier report the
            // commit. The dispatch future is still owned by the test.
            proceed
                .send(())
                .expect("admitted phase still owns the barrier");
            let identity = tokio::time::timeout(HANG, commitment)
                .await
                .expect("the claim committed")
                .expect("the claim reached the barrier");
            assert_eq!(identity.0, TASK_ONE);
            assert!(!identity.1.is_empty());
            assert!(identity.2 > 0);
            ParkedClaim {
                claim: Claim::named(identity),
                release,
                caller,
            }
        }

        fn release_after_join(
            live: &Live,
            submits: &SubmitLedger,
            release: tokio::sync::oneshot::Sender<()>,
            tag: &str,
        ) {
            assert_handles_revoked(live, tag);
            submits.assert_attempt(None, tag);
            assert!(
                live.submitted_keys().is_empty(),
                "{tag}: wire before release"
            );
            release
                .send(())
                .expect("claim still parked after transport join");
        }

        fn assert_wire(keys: &[String], accepted: Option<&str>, require_delivery: bool, tag: &str) {
            match keys {
                [] if !require_delivery => {}
                [key] if Some(key.as_str()) == accepted => {}
                _ => panic!("{tag}: wire keys {keys:?} for accepted enqueue {accepted:?}"),
            }
        }

        /// Where a claim ended, as the enqueue boundary and durable rows say.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        enum Ended {
            /// No lease, no Run, no Submit.
            Nowhere,
            /// Committed, and the stopped transport refused the one Submit.
            HeldUnsent,
            /// Committed, and the transport accepted the one Submit.
            Submitted,
        }

        /// Where the transport's stop begins against the admitted claim phase.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Stop {
            /// Revoked before the phase's first poll: the phase finds a stopped
            /// transport and must commit nothing.
            BeforeFirstPhasePoll,
            /// Revoked after the phase's first poll, which pinned the link and
            /// handed the claim to the writer, and before anything that follows
            /// the commit: the claim may still commit, and its one Submit must
            /// then be refused.
            AfterFirstPhasePoll,
        }

        /// How the owner is drained once the transport is joined.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Drain {
            Once,
            /// Polled once and cancelled, then called again.
            CancelledThenResumed,
        }

        /// The only dispatch's caller is lost after `polls` polls, with the
        /// owner, the transport and both handles still held by the caller. The
        /// transport's stop begins at `stop`, and is joined first. Then the
        /// owner is drained as `drain` says, and only after it has returned are
        /// the handles released. Whatever the lost caller left admitted is the
        /// owner's to join: the claim it left is read back whole, with no
        /// Submit beyond the one that crossed before the stop.
        /// Returns where the claim ended and whether the first drain was
        /// cancelled still pending.
        async fn lost_caller_then_transport_first(
            loss: Loss,
            stop: Stop,
            drain: Drain,
            weight: Weight,
        ) -> (Ended, bool, bool) {
            lost_caller_at(loss, stop, drain, weight).await
        }

        async fn lost_caller_at(
            loss: Loss,
            stop: Stop,
            drain: Drain,
            weight: Weight,
        ) -> (Ended, bool, bool) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (mut live, submits) = open_observed(&listener, weight).await;
            let canaries = Canaries::of(&live);
            let tag = format!("{weight:?}, {stop:?}, {drain:?}, lost at {loss:?}");

            let (lost, committed, release, delivery, attempted_before_stop) = if loss
                != Loss::Parked
            {
                let lost = {
                    let mut dispatch =
                        std::pin::pin!(live.runtime().dispatch_remote(remote(TASK_ONE, "lost")));
                    drive_to(dispatch.as_mut(), loss).await
                };
                assert_eq!(
                    lost.is_some(),
                    loss == Loss::Told,
                    "{tag}: the dispatch finished before its point, or not by its end: {lost:?}"
                );
                let delivery = lost.as_ref().map(|reply| {
                    live_claim_reply(
                        reply.as_ref().expect("the finished dispatch succeeded"),
                        &tag,
                    )
                    .0
                });
                let delivery = if let Some(claim) = delivery {
                    Some(live_delivery(&live, claim.run.as_deref().unwrap()).await)
                } else {
                    None
                };
                if stop == Stop::AfterFirstPhasePoll {
                    turns(1).await;
                }
                // Record the enqueue boundary before the first poll revokes
                // admission. No other task can run between these observations.
                let attempted_before_stop = submits.attempted_run();
                begin_stop(live.transport.take().unwrap()).await;
                live.until_eof().await;
                (lost, None, None, delivery, attempted_before_stop)
            } else {
                let parked = park_claim(live.runtime.as_ref().unwrap(), "lost", false).await;
                submits.assert_attempt(None, &tag);
                tokio::time::timeout(HANG, live.transport.take().unwrap().shutdown())
                    .await
                    .expect("transport joins while the lost claim is parked");
                live.until_eof().await;
                canaries.assert_held(&tag);
                assert_eq!(live.submits(), 0, "{tag}: wire before release");
                (None, Some(parked.claim), Some(parked.release), None, None)
            };
            assert_handles_revoked(&live, &tag);
            canaries.assert_held(&format!("{tag}: transport joined, owner not drained"));
            let submits_at_join = live.submits();
            let events = live.link.notes();
            let joined_overload = joined_outbox_disconnect(
                &events,
                live.log.position("worker-eof").is_some(),
                &live.submitted_keys(),
            );
            let original_run = committed
                .as_ref()
                .and_then(|claim| claim.run.clone())
                .or_else(|| attempted_before_stop.clone())
                .or_else(|| joined_overload.then(|| submits.attempted_run()).flatten());
            // Check replay before even polling the owner drain. The parked
            // barrier also remains closed across replay and drain cancellation.
            if joined_overload || committed.is_some() {
                let run = original_run
                    .as_deref()
                    .expect("original run before owner drain");
                let replay = Some(replay_after_disconnect(&live, "lost").await);
                assert_replay(replay.as_ref(), run, &tag);
            }

            let first_drain = match drain {
                Drain::Once => None,
                Drain::CancelledThenResumed => {
                    let (report, _) = drive(live.runtime().shutdown(), 1).await;
                    if release.is_some() {
                        assert!(
                            report.is_none(),
                            "{tag}: owner drained while the claim was parked"
                        );
                    }
                    report
                }
            };
            if let Some(release) = release {
                release
                    .send(())
                    .expect("claim still parked after transport join");
            }
            let cancelled = drain == Drain::CancelledThenResumed && first_drain.is_none();
            let report = match first_drain {
                Some(report) => report,
                None => live.runtime().shutdown().await,
            };
            assert_eq!(report.restart_remaining, 0, "{tag}: {report:?}");
            assert!(report.workspace_outstanding.is_empty(), "{tag}: {report:?}");
            assert_eq!(
                live.hub_strong(),
                2,
                "{tag}: the owner's drain returned while it still held the hub"
            );
            canaries.assert_held(&format!("{tag}: owner drained, caller handles held"));
            assert_handles_revoked(&live, &format!("{tag}: owner drained"));
            drop(live.bridge.take());
            drop(live.authority.take());
            assert!(
                canaries.hub.upgrade().is_none() && canaries.hub_owner.upgrade().is_none(),
                "{tag}: both handles released and the hub is still held"
            );
            drop(live.runtime.take());
            canaries.settle_absent(&tag).await;
            canaries.assert_stays_absent(&tag).await;

            let keys = live.submitted_keys();
            assert_eq!(
                keys.len(),
                live.submits(),
                "{tag}: every Submit the worker decoded has its key"
            );
            assert_eq!(
                live.submits(),
                submits_at_join,
                "{tag}: the stopped transport sent nothing after it was joined"
            );
            let rows = terminal(&canaries.root, &canaries.seeded).await;
            let (ended, mut claims) = match (rows.leases.len(), submits.accepted_count()) {
                (0, 0) => (Ended::Nowhere, vec![]),
                (1, 0) => (Ended::HeldUnsent, vec![Claim::lost(TASK_ONE)]),
                (1, 1) => (Ended::Submitted, vec![Claim::lost(TASK_ONE)]),
                other => panic!("{tag}: leases and accepted Submits {other:?}: {rows:?}"),
            };
            let run = rows.lease(TASK_ONE).map(|lease| lease.run.as_str());
            submits.assert_attempt(
                run.map(|run| {
                    let expected = match ended {
                        Ended::Submitted => Ok(()),
                        Ended::HeldUnsent if attempted_before_stop.is_none() => {
                            Err(RUNTIME_STOPPING)
                        }
                        Ended::HeldUnsent => {
                            assert!(
                                joined_overload,
                                "{tag}: refusal before the planned stop without overload"
                            );
                            Err(MISSING_CUSTODY)
                        }
                        Ended::Nowhere => unreachable!("no run without a claim"),
                    };
                    (run, expected)
                }),
                &tag,
            );
            assert_wire(
                &keys,
                run.filter(|_| ended == Ended::Submitted),
                delivery == Some(Delivery::SubmitDecoded),
                &tag,
            );
            if let Some(finished) = &lost {
                let told = finished.as_ref().expect("the finished dispatch succeeded");
                let (claim, accepted) = live_claim_reply(told, &tag);
                assert_eq!(
                    ended,
                    if accepted {
                        Ended::Submitted
                    } else {
                        Ended::HeldUnsent
                    },
                    "{tag}: {told:?}"
                );
                if delivery == Some(Delivery::SubmitDecoded) {
                    assert!(
                        accepted,
                        "{tag}: a decoded Submit needs a successful enqueue"
                    );
                }
                claims = vec![claim];
            }
            let parked = committed.is_some();
            if let Some(committed) = committed {
                assert_eq!(ended, Ended::HeldUnsent, "{tag}: parked committed claim");
                claims = vec![committed];
            }
            rows.assert_claims(&claims, &tag);
            if parked {
                assert_eq!(
                    rows.reservations[0].as_ref().unwrap().state,
                    PeerReservationState::Uncertain,
                    "{tag}: the unsent claim stays uncertain for recovery"
                );
            }
            // A held unsent claim is a refusal on record, not a failed phase
            // (E869): it adds nothing to the stop report's failures.
            let events = live.link.notes();
            let outbox_disconnect = if joined_overload {
                let run = run.expect("joined overload left its original claim");
                assert_eq!(
                    Some(run),
                    original_run.as_deref(),
                    "{tag}: durable replay run"
                );
                assert_joined_outbox_disconnect(&live, &tag);
                assert_outbox_shutdown(&report, &tag);
                assert_outbox_custody(&rows, &tag);
                announce_outbox(&tag);
                true
            } else {
                assert!(
                    matches!(
                        events.as_slice(),
                        [LinkEvent::Handshake, LinkEvent::Negotiated]
                            | [
                                LinkEvent::Handshake,
                                LinkEvent::Negotiated,
                                LinkEvent::Offline
                            ]
                            | [
                                LinkEvent::Handshake,
                                LinkEvent::Negotiated,
                                LinkEvent::Offline,
                                LinkEvent::Offline
                            ]
                    ),
                    "{tag}: unclassified link events {events:?}"
                );
                assert_ne!(
                    delivery,
                    Some(Delivery::NativeOutboxOverloadDisconnected),
                    "{tag}: disconnect evidence changed after join"
                );
                assert_eq!(
                    report.failed,
                    0,
                    "{tag}: ended {ended:?}, {report:?}: {}",
                    live.trace()
                );
                false
            };
            eprintln!("R39 {tag}: ended {ended:?}, first drain cancelled {cancelled}");
            (ended, cancelled, outbox_disconnect)
        }

        /// The claim phase has run once when the transport stops, and the
        /// caller is lost. What the stop finds is fixed at three of the points
        /// and asserted there; at the point right after the phase was spawned
        /// the phase may or may not have committed before the stop, and the one
        /// requirement is that the rows say whatever it did.
        #[tokio::test]
        async fn a_lost_caller_whose_claim_phase_ran_once_before_the_transport_stopped_is_held_unsent_and_joined_by_the_owner()
         {
            for (loss, expected) in [
                (Loss::FirstPoll, Some(Ended::Nowhere)),
                (Loss::Spawned, None),
                (Loss::Told, Some(Ended::Submitted)),
                (Loss::Parked, Some(Ended::HeldUnsent)),
            ] {
                let (ended, _, outbox_disconnect) = lost_caller_then_transport_first(
                    loss,
                    Stop::AfterFirstPhasePoll,
                    Drain::Once,
                    Weight::Light,
                )
                .await;
                eprintln!("R39 lost at {loss:?}: ended {ended:?}");
                if let Some(expected) = expected {
                    let expected =
                        if loss == Loss::Told && outbox_disconnect && ended == Ended::HeldUnsent {
                            Ended::HeldUnsent
                        } else {
                            expected
                        };
                    assert_eq!(ended, expected, "lost at {loss:?}");
                }
            }
        }

        /// The transport has stopped before the claim phase ran its first
        /// poll. The phase finds a stopped transport and commits nothing, and
        /// that holds for a caller lost before the phase was spawned as for one
        /// lost right after it was.
        #[tokio::test]
        async fn a_lost_caller_whose_claim_phase_had_not_run_when_the_transport_stopped_commits_nothing()
         {
            for loss in [Loss::FirstPoll, Loss::Spawned] {
                let (ended, _, _) = lost_caller_then_transport_first(
                    loss,
                    Stop::BeforeFirstPhasePoll,
                    Drain::Once,
                    Weight::Light,
                )
                .await;
                assert_eq!(ended, Ended::Nowhere, "lost at {loss:?}");
            }
        }

        /// A drain that is cancelled while the lost caller's claim is admitted
        /// is joined by the next call. The parked claim is what makes the
        /// admitted phase still pending when the drain is first polled, so the
        /// cancellation and the refused Submit it ends in are asserted there.
        #[tokio::test]
        async fn an_owner_drain_cancelled_with_a_lost_caller_admitted_is_joined_by_the_next_call() {
            let (ended, cancelled, _) = lost_caller_then_transport_first(
                Loss::Parked,
                Stop::AfterFirstPhasePoll,
                Drain::CancelledThenResumed,
                Weight::Heavy,
            )
            .await;
            assert!(
                cancelled,
                "the drain over a parked admitted claim was not pending"
            );
            assert_eq!(
                ended,
                Ended::HeldUnsent,
                "the resumed drain joined an admitted claim the stopped transport refused"
            );
            // The same drain over a caller lost where the phase has only been
            // spawned: whatever it had reached, the rows must say.
            lost_caller_then_transport_first(
                Loss::Spawned,
                Stop::AfterFirstPhasePoll,
                Drain::CancelledThenResumed,
                Weight::Heavy,
            )
            .await;
        }

        /// The dispatch's caller is kept this time, and the transport's stop
        /// begins after the phase's first poll, as in the lost-caller sweep.
        /// What the caller is told is exact, so it binds the durable rows: a
        /// `Held` or `Submitted` names task, run and epoch.
        async fn kept_caller_then_transport_first(loss: Loss) -> Ended {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (mut live, submits) = open_observed(&listener, Weight::Light).await;
            let canaries = Canaries::of(&live);
            let tag = format!("kept caller, stop at {loss:?}");

            let (outcome, committed, live_delivery) = if loss != Loss::Parked {
                let runtime = live.runtime.as_ref().expect("the owner is held");
                let mut dispatch = Box::pin(runtime.dispatch_remote(remote(TASK_ONE, "kept")));
                let early = drive_to(dispatch.as_mut(), loss).await;
                match early {
                    Some(outcome) => {
                        drop(dispatch);
                        let live_delivery =
                            if let Ok(NativeRemoteOutcome::Submitted { run, .. }) = &outcome {
                                if let Err(error) = live.require_decoded_submit(run, HANG).await {
                                    panic!("{error}");
                                }
                                true
                            } else {
                                false
                            };
                        live.transport.take().unwrap().shutdown().await;
                        (outcome, None, live_delivery)
                    }
                    None => {
                        turns(1).await;
                        begin_stop(live.transport.take().unwrap()).await;
                        (dispatch.await, None, false)
                    }
                }
            } else {
                let parked = park_claim(live.runtime.as_ref().unwrap(), "kept", true).await;
                submits.assert_attempt(None, &tag);
                tokio::time::timeout(HANG, live.transport.take().unwrap().shutdown())
                    .await
                    .expect("transport joins while the kept claim is parked");
                live.until_eof().await;
                canaries.assert_held(&tag);
                release_after_join(&live, &submits, parked.release, &tag);
                let reply = tokio::time::timeout(HANG, parked.caller.unwrap())
                    .await
                    .expect("kept caller receives the refused enqueue");
                (reply, Some(parked.claim), false)
            };
            live.until_eof().await;
            assert_handles_revoked(&live, &tag);
            canaries.assert_held(&format!("{tag}: transport joined, owner not drained"));
            let report = live.runtime().shutdown().await;
            assert_eq!(report.restart_remaining, 0, "{tag}: {report:?}");
            assert!(report.workspace_outstanding.is_empty(), "{tag}: {report:?}");
            assert_eq!(
                live.hub_strong(),
                2,
                "{tag}: the owner's drain returned while it still held the hub"
            );
            drop(live.bridge.take());
            drop(live.authority.take());
            drop(live.runtime.take());
            canaries.settle_absent(&tag).await;
            canaries.assert_stays_absent(&tag).await;

            let keys = live.submitted_keys();
            let rows = terminal(&canaries.root, &canaries.seeded).await;
            eprintln!("R39 {tag}: {outcome:?}");
            let (ended, claims) = match outcome {
                Ok(reply @ NativeRemoteOutcome::Held { .. }) => {
                    let named = named_reply(TASK_ONE, &reply, &tag).expect("a Held names it");
                    assert!(keys.is_empty(), "{tag}: a held claim sent {keys:?}");
                    (Ended::HeldUnsent, vec![named])
                }
                Ok(reply @ NativeRemoteOutcome::Submitted { .. }) => {
                    let named = named_reply(TASK_ONE, &reply, &tag).expect("a Submitted names it");
                    (Ended::Submitted, vec![named])
                }
                // A refusal before any commit: nothing at all, and an error
                // says nothing about a claim, so only the rows may.
                Ok(NativeRemoteOutcome::Blocked(_) | NativeRemoteOutcome::Unsendable(_)) => {
                    assert!(keys.is_empty(), "{tag}: {keys:?}");
                    (Ended::Nowhere, vec![])
                }
                other => panic!("{tag}: the kept caller was told {other:?}"),
            };
            let run = claims.first().and_then(|claim| claim.run.as_deref());
            submits.assert_attempt(
                run.map(|run| {
                    let expected = if ended == Ended::Submitted {
                        Ok(())
                    } else {
                        Err(RUNTIME_STOPPING)
                    };
                    (run, expected)
                }),
                &tag,
            );
            assert_wire(
                &keys,
                run.filter(|_| ended == Ended::Submitted),
                live_delivery,
                &tag,
            );
            rows.assert_claims(&claims, &tag);
            if let Some(committed) = committed {
                assert_eq!(ended, Ended::HeldUnsent, "{tag}: parked committed claim");
                assert_eq!(
                    (&claims[0].run, claims[0].epoch),
                    (&committed.run, committed.epoch),
                    "{tag}: the Held reply names the parked claim"
                );
                assert_eq!(
                    rows.reservations[0].as_ref().unwrap().state,
                    PeerReservationState::Uncertain,
                    "{tag}: the unsent claim stays uncertain for recovery"
                );
            }
            // A held unsent claim is a refusal on record, not a failed phase
            // (E869): it adds nothing to the stop report's failures.
            assert_eq!(
                report.failed,
                0,
                "{tag}: ended {ended:?}, {report:?}: {}",
                live.trace()
            );
            ended
        }

        /// A caller that is kept is told exactly what the durable rows hold,
        /// wherever the transport's stop meets its dispatch. Where the dispatch
        /// is observed to have been is what fixes the answer at three points;
        /// at the one right after the claim phase was spawned the phase may
        /// have committed before the stop, and the rows must say whichever it
        /// did.
        #[tokio::test]
        async fn a_kept_caller_whose_claim_phase_ran_once_before_the_transport_stopped_is_told_exactly_what_the_rows_hold()
         {
            for (loss, expected) in [
                (Loss::FirstPoll, Some(Ended::Nowhere)),
                (Loss::Spawned, None),
                (Loss::Told, Some(Ended::Submitted)),
                (Loss::Parked, Some(Ended::HeldUnsent)),
            ] {
                let ended = kept_caller_then_transport_first(loss).await;
                if let Some(expected) = expected {
                    assert_eq!(ended, expected, "kept caller, stop at {loss:?}");
                }
            }
        }

        /// The hub's strong count once the transport is joined and nothing
        /// else has been released: the caller's two handles and the two the
        /// owner installed.
        async fn hub_count_with_only_the_owner_and_the_handles() -> usize {
            let (mut live, _) = claimed().await;
            live.transport.take().unwrap().shutdown().await;
            live.hub_strong()
        }

        /// The transport's shutdown is cancelled after `polls` polls, which
        /// drops the transport. A drop aborts rather than joins, so the tasks'
        /// hold on the hub ends at their next turn, which is its own, eventual
        /// witness. The socket is closed, every retained handle is refused, and
        /// then the owner's joined drain ends the owner's own hold at the
        /// moment it returns. Returns whether the shutdown was cancelled.
        async fn cancelled_transport_shutdown(polls: usize, owner_and_handles: usize) -> bool {
            let (mut live, outcome) = claimed().await;
            let first = submitted(TASK_ONE, outcome);
            let canaries = Canaries::of(&live);

            let transport = live.transport.take().unwrap();
            let (finished, _) = drive(transport.shutdown(), polls).await;
            let cancelled = finished.is_none();
            eprintln!(
                "R39 transport shutdown cancelled after {polls} polls: finished {finished:?}"
            );
            live.until_eof().await;
            assert_handles_revoked(&live, "transport shutdown cancelled");
            // Eventual: the aborted tasks let the hub go.
            settled("the transport's tasks released the hub", || {
                live.hub_strong() == owner_and_handles
            })
            .await;
            canaries.assert_held(&format!("polls {polls}: transport gone, owner not drained"));

            // Immediate: what the owner held, it released before it returned.
            let report = live.runtime().shutdown().await;
            assert_eq!(report.failed, 0, "polls {polls}: {report:?}");
            assert_eq!(report.restart_remaining, 0, "polls {polls}: {report:?}");
            assert_eq!(
                live.hub_strong(),
                2,
                "polls {polls}: the owner's drain returned while it still held the hub"
            );
            drop(live.bridge.take());
            drop(live.authority.take());
            assert!(
                canaries.hub.upgrade().is_none() && canaries.hub_owner.upgrade().is_none(),
                "polls {polls}: both handles released and the hub is still held"
            );
            drop(live.runtime.take());
            canaries
                .settle_absent(&format!("polls {polls}: last owner dropped"))
                .await;
            canaries
                .assert_stays_absent(&format!("polls {polls}"))
                .await;
            assert_eq!(live.log.count("hub-owner-dropped"), 1, "polls {polls}");
            assert_eq!(live.submits(), 1, "polls {polls}: nothing was resent");
            assert_eq!(
                live.submitted_keys(),
                vec![first.1.clone()],
                "polls {polls}"
            );

            let rows = terminal(&canaries.root, &canaries.seeded).await;
            rows.assert_claims(&[Claim::named(first)], &format!("polls {polls}"));
            cancelled
        }

        #[tokio::test]
        async fn a_transport_shutdown_cancelled_at_any_poll_still_closes_the_socket_and_ends_in_the_same_custody()
         {
            let baseline = hub_count_with_only_the_owner_and_the_handles().await;
            assert!(baseline > 2, "the owner holds the hub: {baseline}");
            let mut cancelled = Vec::new();
            for polls in [1, 2, 3] {
                cancelled.push(cancelled_transport_shutdown(polls, baseline).await);
            }
            eprintln!("R39 transport shutdown cancelled at polls 1, 2, 3: {cancelled:?}");
            assert!(
                cancelled[0],
                "the first poll of a join cannot finish it, so it was cancelled"
            );
        }

        /// After the controller observes the worker offline, it must refuse
        /// a new dispatch. Both drains and the last release leave the first
        /// claim as the only durable claim.
        #[tokio::test]
        async fn a_worker_that_dies_after_its_claim_leaves_the_lease_and_ends_in_the_same_custody()
        {
            let (mut live, outcome) = claimed().await;
            let first = submitted(TASK_ONE, outcome);
            let canaries = Canaries::of(&live);

            live.worker.pump.abort();
            assert!(
                (&mut live.worker.pump)
                    .await
                    .expect_err("the worker was aborted")
                    .is_cancelled()
            );
            let mut events = live.link.0.subscribe();
            tokio::time::timeout(
                HANG,
                events.wait_for(|events| events.contains(&LinkEvent::Offline)),
            )
            .await
            .expect("the controller observes the stopped worker")
            .expect("the link observation is still held");
            let second = tokio::time::timeout(
                HANG,
                live.runtime().dispatch_remote(remote(TASK_TWO, "dead")),
            )
            .await
            .expect("a dead worker answers at once");
            eprintln!("R39 dispatch after the worker died: {second:?}");
            assert!(
                matches!(second, Ok(NativeRemoteOutcome::Blocked("unavailable"))),
                "dispatch after fenced Offline must be unavailable: {second:?}"
            );

            tokio::time::timeout(HANG, live.transport.take().unwrap().shutdown())
                .await
                .expect("the transport joined with its worker already gone");
            canaries.assert_held("transport joined, worker dead");
            assert_handles_revoked(&live, "worker died");
            let report = live.runtime().shutdown().await;
            assert_eq!(report.restart_remaining, 0, "{report:?}");
            assert!(report.workspace_outstanding.is_empty(), "{report:?}");
            assert_eq!(live.hub_strong(), 2, "the drain returned holding the hub");
            drop(live.bridge.take());
            drop(live.authority.take());
            assert!(
                canaries.hub.upgrade().is_none() && canaries.hub_owner.upgrade().is_none(),
                "both handles released and the hub is still held"
            );
            drop(live.runtime.take());
            canaries.settle_absent("last owner dropped").await;
            canaries.assert_stays_absent("worker died").await;

            let rows = terminal(&canaries.root, &canaries.seeded).await;
            rows.assert_claims(&[Claim::named(first)], "worker died");
        }

        /// How the task that holds every custodian ends.
        #[derive(Clone, Copy, Debug)]
        enum End {
            Panic,
            Abort,
        }

        /// One task holds the owner, the transport and both handles, and is
        /// ended by force: it panics, or it is aborted while parked. The
        /// unwinding or the abort drops all four, with no drain.
        async fn forced_end(end: End) {
            let (mut live, outcome) = claimed().await;
            let first = submitted(TASK_ONE, outcome);
            let canaries = Canaries::of(&live);

            let custody = (
                live.runtime.take().unwrap(),
                live.transport.take().unwrap(),
                live.bridge.take().unwrap(),
                live.authority.take().unwrap(),
            );
            let task = tokio::spawn(async move {
                let _custody = custody;
                match end {
                    End::Panic => std::panic::resume_unwind(Box::new("forced failure")),
                    End::Abort => std::future::pending::<()>().await,
                }
            });
            if matches!(end, End::Abort) {
                turns(8).await;
                canaries.assert_held("the holder task is parked, not ended");
                task.abort();
            }
            let ended = task
                .await
                .expect_err("the holder task did not finish normally");
            assert_eq!(
                (ended.is_panic(), ended.is_cancelled()),
                (matches!(end, End::Panic), matches!(end, End::Abort)),
                "{end:?}"
            );
            live.until_eof().await;
            canaries.settle_absent(&format!("{end:?}")).await;
            canaries.assert_stays_absent(&format!("{end:?}")).await;
            assert_eq!(live.log.count("hub-owner-dropped"), 1, "{end:?}");
            assert_eq!(live.submits(), 1, "{end:?}: nothing was resent");
            assert_eq!(live.submitted_keys(), vec![first.1.clone()], "{end:?}");

            let rows = terminal(&canaries.root, &canaries.seeded).await;
            rows.assert_claims(&[Claim::named(first)], &format!("{end:?}"));
        }

        #[tokio::test]
        async fn a_holder_task_that_panics_releases_every_custodian_it_held() {
            forced_end(End::Panic).await;
        }

        #[tokio::test]
        async fn a_holder_task_aborted_while_parked_releases_every_custodian_it_held() {
            forced_end(End::Abort).await;
        }

        /// One claim, completed and released in the required order, whose rows
        /// the controls below then change.
        async fn after_one_clean_claim(wide: bool) -> (Live, Claim) {
            let (mut live, outcome) = claimed_fixture(async |listener| {
                if wide {
                    open_ready(listener, Weight::Light).await
                } else {
                    open(listener).await
                }
            })
            .await;
            let first = submitted(TASK_ONE, outcome);
            let canaries = Canaries::of(&live);
            live.transport.take().unwrap().shutdown().await;
            live.runtime().shutdown().await;
            drop(live.bridge.take());
            drop(live.authority.take());
            drop(live.runtime.take());
            canaries.settle_absent("the clean claim is released").await;
            (live, Claim::named(first))
        }

        // Park the real link in its outbox poll before queueing the first
        // Submit. Release that poll with a refusal instead of letting the link
        // send the queued frame. The worker and the Offline trace are real.
        async fn overloaded_first_dispatch(
            live: &Live,
        ) -> std::result::Result<NativeRemoteOutcome, String> {
            let (entered, waiting) = tokio::sync::oneshot::channel();
            let (release, parked) = tokio::sync::oneshot::channel();
            *live
                .hub_owner
                .upgrade()
                .unwrap()
                .outbox_control
                .lock()
                .unwrap() = Some((entered, parked));
            tokio::time::timeout(HANG, waiting).await.unwrap().unwrap();
            let result = live.first_dispatch().await;
            release.send(()).unwrap();
            assert!(result.is_ok(), "{result:?}");
            result
        }

        async fn controlled_setup(
            refuse: usize,
            retain_holder: bool,
        ) -> std::result::Result<(Live, NativeRemoteOutcome), String> {
            let mut roots: Vec<std::path::PathBuf> = Vec::new();
            let mut retained = None;
            let result = try_claimed_fixture(async |attempt| {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut live = open(&listener).await;
                live.setup_listener = Some(listener);
                let root = live.root.path().to_path_buf();
                assert!(!roots.contains(&root), "fixture directory was reused");
                if let Some(previous) = roots.last() {
                    assert!(!previous.exists(), "retired fixture directory still exists");
                }
                roots.push(root);
                if retain_holder {
                    retained = live.hub_owner.upgrade();
                }
                let dispatch = if attempt <= refuse {
                    live.injected_outbox_refusal = true;
                    overloaded_first_dispatch(&live).await
                } else {
                    live.first_dispatch().await
                };
                (live, dispatch)
            })
            .await;
            drop(retained);
            result
        }

        #[tokio::test]
        async fn submit_setup_recovers_on_a_fresh_fixture_after_two_overloads() {
            let (mut live, outcome) = controlled_setup(2, false).await.unwrap();
            let (_, run, _) = submitted(TASK_ONE, outcome);
            assert_eq!(live.submitted_keys(), [run]);
            let retired = live
                .submit_setup_failure("control finished".into(), false)
                .await;
            assert!(
                retired.trace.contains("released: true"),
                "{}",
                retired.trace
            );
        }

        #[tokio::test]
        async fn submit_setup_exhaustion_reports_all_three_overloads() {
            let Err(error) = controlled_setup(3, false).await else {
                panic!("three failed fixtures must exhaust setup");
            };
            assert!(error.contains("setup exhausted"), "{error}");
            assert_eq!(error.matches("before cleanup: worker decoded 0 Submit(s), socket closed: true, link reported [Handshake, Negotiated, OutboxOverloaded, Offline").count(), 3, "{error}");
        }

        #[tokio::test]
        async fn submit_setup_does_not_rebuild_when_cleanup_leaves_a_holder() {
            let Err(error) = controlled_setup(1, true).await else {
                panic!("a retained holder makes setup replacement unsafe");
            };
            assert!(
                error.contains("attempt 1/3")
                    && error.contains("released: false")
                    && !error.contains("attempt 2/3"),
                "{error}"
            );
        }

        #[test]
        fn submit_setup_refuses_unrelated_or_incomplete_link_evidence() {
            use LinkEvent::*;
            for trace in [
                vec![Handshake, Negotiated, OutboxOverloaded],
                vec![Handshake, Negotiated, Offline, OutboxOverloaded],
                vec![Handshake, Negotiated, Offline],
                vec![
                    Handshake,
                    Negotiated,
                    OutboxOverloaded,
                    Offline,
                    OtherError("unrelated".into()),
                ],
            ] {
                assert!(!pre_submit_overload(&trace), "{trace:?}");
            }
        }

        #[tokio::test]
        async fn submit_setup_rejects_duplicate_decoded_keys() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut live = open(&listener).await;
            let dispatch = live.first_dispatch().await;
            let mut arrived = live.worker.arrived.clone();
            tokio::time::timeout(HANG, arrived.wait_for(|count| *count > 0))
                .await
                .unwrap()
                .unwrap();
            let keys = live.submitted_keys();
            live.worker.keys.lock().unwrap().extend(keys);
            let Err(failure) = live.finish_setup(dispatch).await else {
                panic!("duplicate keys cannot establish setup");
            };
            assert!(
                !failure.retry && failure.trace.contains("expected one decoded Submit"),
                "{}",
                failure.trace
            );
        }

        #[tokio::test]
        async fn submit_setup_without_a_frame_times_out_and_releases_the_fixture() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut live = open(&listener).await;
            let canaries = Canaries::of(&live);

            let error = live
                .require_decoded_submit("run_missing", Duration::ZERO)
                .await
                .expect_err("setup needs an actual Submit");
            assert!(
                error.contains("timed out before the worker decoded Submit for run_missing"),
                "{error}"
            );
            assert!(error.contains("cleanup: Ok"), "{error}");
            canaries.assert_joined_absent("missing Submit");
            canaries.settle_absent("missing Submit").await;
            assert!(live.worker.pump.is_finished());
        }

        #[tokio::test]
        async fn submit_setup_rejects_a_decoded_frame_for_a_different_run() {
            let (mut live, outcome) = claimed().await;
            let first = submitted(TASK_ONE, outcome);
            let canaries = Canaries::of(&live);

            let error = live
                .require_decoded_submit("run_other", HANG)
                .await
                .expect_err("a real Submit for another run must not satisfy setup");
            assert!(
                error.contains(&format!(
                    "expected one decoded Submit for run_other, got {:?}",
                    [first.1]
                )),
                "{error}"
            );
            assert!(error.contains("cleanup: Ok"), "{error}");
            canaries.assert_joined_absent("wrong Submit");
        }

        /// The durable checks must be able to fail: a clean claim passes them,
        /// and each of these changes to its rows, made while no owner holds
        /// the directory, is refused by the check named for it. Nothing here
        /// is a path the product takes.
        #[tokio::test]
        async fn the_durable_checks_refuse_a_clean_claim_whose_rows_are_changed_one_way_each() {
            let cases = [
                ("a lease deleted", "DELETE FROM leases", "no lease"),
                (
                    "a lease repointed at another run",
                    "UPDATE leases SET run_id = 'run_nowhere'",
                    "not the run observed",
                ),
                (
                    "a reservation of another epoch",
                    "UPDATE peer_reservations SET epoch = epoch + 1",
                    "the reservation names another lease",
                ),
                (
                    "a reservation closed by the drain",
                    "UPDATE peer_reservations SET state = 'closed'",
                    "a drain closed the reservation",
                ),
                (
                    "an unclaimed seeded task deleted",
                    "DELETE FROM tasks WHERE id = 'tsk_r39_two'",
                    "the seeded tsk_r39_two row is missing",
                ),
            ];
            for (what, statement, expected) in cases {
                refused_after_tampering(
                    false,
                    what,
                    |data| owner::tamper(data, statement),
                    expected,
                )
                .await;
            }
        }

        /// A task row beyond the seed is as much a change as a missing one.
        #[tokio::test]
        async fn the_durable_checks_refuse_a_task_row_beyond_the_seed() {
            refused_after_tampering(
                false,
                "a task row beyond the seed",
                |data| owner::tamper_copy_task(data, TASK_TWO, "tsk_r39_stray"),
                "a task row beyond or short of the seed",
            )
            .await;
        }

        /// The fixture's own readiness check must be able to fail: a worker that
        /// does not offer native custody leaves the controller with a link and
        /// no negotiated custody, and opening the fixture refuses it rather
        /// than handing a test a link on which the first claim would be held.
        #[tokio::test]
        async fn the_fixture_refuses_a_link_whose_custody_was_not_negotiated() {
            use futures::FutureExt;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let refused = std::panic::AssertUnwindSafe(open_advertising(&listener, None))
                .catch_unwind()
                .await
                .err()
                .expect("a link without negotiated custody must not open");
            let message = refused
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| refused.downcast_ref::<&str>().copied())
                .unwrap_or_default();
            assert!(
                message.contains("without current negotiated custody"),
                "refused for another reason: {message}"
            );
        }

        /// A claim names a seeded task or the check refuses it.
        #[test]
        fn the_durable_checks_refuse_a_claim_for_a_task_the_fixture_never_seeded() {
            let rows = Terminal {
                leases: vec![],
                runs: vec![],
                reservations: vec![],
                tasks: vec![],
                rows: std::collections::BTreeMap::new(),
                seeded: vec![TASK_ONE.into()],
            };
            let claim = Claim::lost(TASK_WIDE);
            let message = refusal(|| rows.assert_claims(std::slice::from_ref(&claim), "control"));
            assert!(
                message.contains("which the fixture never seeded"),
                "refused for another reason: {message}"
            );
        }

        /// The wide task is seeded only by the fixtures that need it, and
        /// there it is as much a seeded row as the three: losing it is refused,
        /// and a fixture without it is not asked for it.
        #[tokio::test]
        async fn the_durable_checks_require_the_wide_row_exactly_when_the_fixture_seeded_it() {
            refused_after_tampering(
                true,
                "the wide task deleted from a fixture that seeded it",
                |data| owner::tamper(data, "DELETE FROM tasks WHERE id = 'tsk_r39_wide'"),
                "the seeded tsk_r39_wide row is missing",
            )
            .await;
            let (live, claim) = after_one_clean_claim(false).await;
            let seeded = live.seeded.clone();
            assert!(
                !seeded.iter().any(|id| id == TASK_WIDE),
                "the plain fixture seeds no wide task: {seeded:?}"
            );
            terminal(live.root.path(), &seeded)
                .await
                .assert_claims(std::slice::from_ref(&claim), "no wide row, none expected");
        }

        /// A clean claim passes the durable checks; after `tamper` changes
        /// its rows, made while no owner holds the directory, the check named
        /// by `expected` refuses it.
        async fn refused_after_tampering(
            wide: bool,
            what: &str,
            tamper: impl FnOnce(&DataDir),
            expected: &str,
        ) {
            let (live, claim) = after_one_clean_claim(wide).await;
            let root = live.root.path().to_path_buf();
            let seeded = live.seeded.clone();
            terminal(&root, &seeded)
                .await
                .assert_claims(std::slice::from_ref(&claim), "the control, unchanged");
            let data = owner::acquire(&root).await;
            tamper(&data);
            drop(data);
            let rows = terminal(&root, &seeded).await;
            let message = refusal(|| rows.assert_claims(std::slice::from_ref(&claim), what));
            assert!(
                message.contains(expected),
                "{what}: refused for another reason: {message}"
            );
        }

        /// What a check refused with, and a failure when it did not refuse.
        fn refusal(check: impl FnOnce()) -> String {
            let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(check))
                .expect_err("the check must refuse");
            refused
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| refused.downcast_ref::<&str>().copied())
                .unwrap_or_default()
                .to_owned()
        }

        /// The reply checks must be able to fail: a reply whose task, agent,
        /// alias, run or reason is not what the caller asked and the fixture
        /// selects is refused by the check named for it, and a reply that is
        /// no claim names none.
        #[test]
        fn the_reply_checks_refuse_a_reply_that_names_another_task_agent_alias_or_nothing() {
            let submitted =
                |task: &str, agent: &str, alias: &str, run: &str| NativeRemoteOutcome::Submitted {
                    task: task.into(),
                    run: run.into(),
                    agent: agent.into(),
                    alias: alias.into(),
                    epoch: 3,
                };
            let held = |reason: &str| NativeRemoteOutcome::Held {
                task: TASK_ONE.into(),
                run: "run_x".into(),
                agent: AGENT.into(),
                alias: ALIAS.into(),
                epoch: 3,
                reason: reason.into(),
            };
            let good = submitted(TASK_ONE, AGENT, ALIAS, "run_x");
            let named = named_reply(TASK_ONE, &good, "control").expect("a Submitted names it");
            assert_eq!(
                (named.task.as_str(), named.run.as_deref(), named.epoch),
                (TASK_ONE, Some("run_x"), Some(3))
            );
            assert!(named_reply(TASK_ONE, &held("refused"), "control").is_some());
            let cases = [
                (
                    "another task",
                    submitted(TASK_TWO, AGENT, ALIAS, "run_x"),
                    "the reply names another task",
                ),
                (
                    "another agent",
                    submitted(TASK_ONE, "w-agent@w2", ALIAS, "run_x"),
                    "another agent or alias",
                ),
                (
                    "another alias",
                    submitted(TASK_ONE, AGENT, "w2", "run_x"),
                    "another agent or alias",
                ),
                (
                    "no run",
                    submitted(TASK_ONE, AGENT, ALIAS, ""),
                    "names no run",
                ),
                ("no reason", held(""), "a refusal says why"),
            ];
            for (what, reply, expected) in cases {
                let message = refusal(|| {
                    named_reply(TASK_ONE, &reply, what);
                });
                assert!(
                    message.contains(expected),
                    "{what}: refused for another reason: {message}"
                );
            }
            for reply in [
                NativeRemoteOutcome::Replay(Some("run_x".into())),
                NativeRemoteOutcome::Blocked("unavailable"),
                NativeRemoteOutcome::Unsendable("wide".into()),
            ] {
                assert!(
                    named_reply(TASK_ONE, &reply, "no claim").is_none(),
                    "{reply:?}"
                );
            }
        }

        /// The late canary check must be able to fail: when the data directory
        /// is locked again after the release, the check named for it fails.
        #[tokio::test]
        #[should_panic(expected = "the data directory was locked again")]
        async fn the_late_canary_check_fails_when_the_data_directory_is_locked_again_after_the_release()
         {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut live = open(&listener).await;
            let canaries = Canaries::of(&live);
            drop(live.transport.take());
            drop(live.bridge.take());
            drop(live.authority.take());
            drop(live.runtime.take());
            canaries.settle_absent("released").await;
            let _again = owner::acquire(&canaries.root).await;
            canaries.assert_stays_absent("released").await;
        }
    }
}
