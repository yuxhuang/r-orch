#![cfg(target_os = "linux")]
use super::*;
use crate::data_dir::{DataDir, Holder, LockKind};
use orch_core::store::leases::{ClaimOutcome, Lease, NewLease, restart::*};
use orch_core::store::{Lane, Principal, StorageExt};

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    }
}
async fn start(storage: &SqliteStorage) -> (Option<RestartSession>, RestartSession) {
    storage
        .transaction(owner(), Lane::Entities, |u| {
            let prior = u.get_restart_session()?;
            Ok((prior, u.begin_restart_session()?))
        })
        .await
        .unwrap()
}
async fn reserve(
    storage: &SqliteStorage,
    session: RestartSession,
    evidence: ExecutionIdentity,
) -> Lease {
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )?
            else {
                panic!("held")
            };
            u.reserve_restart_binding(&session, &lease, &evidence)?;
            Ok(lease)
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn authority_owned_reopen_valid_reattach_replay_second_restart_and_wake_renewal() {
    let (temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, first) = start(&storage).await;
    let identity = crate::clock::observe_local_process(std::process::id()).unwrap();
    let lease = reserve(&storage, first.clone(), identity.clone()).await;
    storage.close().await.unwrap();
    drop(storage);
    let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (prior, second) = start(&storage).await;
    assert_eq!(prior, Some(first.clone()));
    let (f, s, l, i) = (
        first.clone(),
        second.clone(),
        lease.clone(),
        identity.clone(),
    );
    let renewed = storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.reattach_restart_binding(&f, &s, &l, &i, 300_000)
        })
        .await
        .unwrap();
    assert_eq!(renewed.expires_at, 420_000); // past old deadline is supervised, not expired
    for old in [lease.clone(), renewed.clone()] {
        let (f, s, i) = (first.clone(), second.clone(), identity.clone());
        assert!(matches!(
            storage
                .transaction(owner(), Lane::Entities, move |u| u
                    .reattach_restart_binding(&f, &s, &old, &i, 300_001))
                .await,
            Err(StoreError::StaleEpoch)
        ));
    }
    let (s, l, i) = (second.clone(), renewed.clone(), identity.clone());
    let wake = storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.renew_restart_binding(&s, &l, &i, 600_000)
        })
        .await
        .unwrap();
    assert_eq!(wake.expires_at, 720_000);
    let binding = storage
        .transaction(owner(), Lane::Entities, |u| u.get_restart_binding("t"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(binding.lease, wake);
    assert_eq!(binding.evidence, identity);
    storage.close().await.unwrap();
    drop(storage);
    let storage = SqliteStorage::open(
        Arc::new(DataDir::acquire(&temp.path().join("data"), &holder()).unwrap()),
        tests::without_admission_expiry(),
    )
    .unwrap();
    let (_, third) = start(&storage).await;
    let (f, i) = (first, identity);
    assert!(matches!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u
                .reattach_restart_binding(&f, &third, &wake, &i, 700_000))
            .await,
        Err(StoreError::StaleEpoch)
    ));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn authority_same_guard_reopen_and_startup_rollback_never_issue_twice() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let result: store::Result<()> = storage
        .transaction(owner(), Lane::Entities, |u| {
            u.begin_restart_session()?;
            Err(StoreError::StaleEpoch)
        })
        .await;
    assert!(result.is_err());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, |u| u.get_restart_session())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        storage
            .transaction(owner(), Lane::Entities, |u| u.begin_restart_session())
            .await
            .is_err()
    );
    storage.close().await.unwrap();
    drop(storage);
    let storage = SqliteStorage::open(data, tests::without_admission_expiry()).unwrap();
    assert!(
        storage
            .transaction(owner(), Lane::Entities, |u| u.begin_restart_session())
            .await
            .is_err()
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn authority_missing_reused_peer_and_changed_tuple_refuse_with_outer_rollback() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, session) = start(&storage).await;
    let identity = crate::clock::observe_local_process(std::process::id()).unwrap();
    let ExecutionIdentity::Local {
        boot_id,
        pid,
        start_ticks,
    } = identity.clone()
    else {
        panic!()
    };
    let bad = [
        ExecutionIdentity::Local {
            boot_id: boot_id.clone(),
            pid,
            start_ticks: start_ticks + 1,
        },
        ExecutionIdentity::Local {
            boot_id,
            pid: u32::MAX,
            start_ticks,
        },
        ExecutionIdentity::Peer {
            alias: "peer".into(),
            execution_key: "key".into(),
            session: "asserted".into(),
        },
    ];
    for evidence in bad {
        let s = session.clone();
        assert!(
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    let ClaimOutcome::Granted(l) = u.claim_lease(
                        &NewLease {
                            task: "t".into(),
                            agent: "a".into(),
                            run: "r".into(),
                        },
                        0,
                    )?
                    else {
                        panic!()
                    };
                    u.reserve_restart_binding(&s, &l, &evidence)
                })
                .await
                .is_err()
        );
        assert!(
            storage
                .transaction(owner(), Lane::Entities, |u| u.get_lease("t"))
                .await
                .unwrap()
                .is_none()
        );
    }
    let lease = reserve(&storage, session.clone(), identity.clone()).await;
    let mut wrong = lease.clone();
    wrong.expires_at += 1;
    let (s, i) = (session.clone(), identity.clone());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u
                .renew_restart_binding(&s, &wrong, &i, 100))
            .await
            .is_err()
    );
    let (s, l, i) = (session, lease.clone(), identity);
    let result: store::Result<()> = storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.renew_restart_binding(&s, &l, &i, 900_000)?;
            Err(StoreError::StaleEpoch)
        })
        .await;
    assert!(result.is_err());
    let binding = storage
        .transaction(owner(), Lane::Entities, |u| u.get_restart_binding("t"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(binding.lease, lease);
    assert_eq!(
        storage
            .transaction(owner(), Lane::Entities, |u| u.get_lease("t"))
            .await
            .unwrap(),
        Some(lease)
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn authority_reference_and_fake_refuse_restart_without_fabricating_evidence() {
    let temp = tempfile::tempdir().unwrap();
    let backends: Vec<Box<dyn Storage>> = vec![
        Box::new(orch_core::store::fake::FakeStorage::default()),
        Box::new(crate::storage::v2::FileStorage::new(temp.path())),
    ];
    for backend in backends {
        let result = backend
            .write(
                owner(),
                Lane::Entities,
                Box::new(|u| {
                    assert!(matches!(
                        u.begin_restart_session(),
                        Err(StoreError::StaleEpoch)
                    ));
                    assert!(matches!(
                        u.get_restart_session(),
                        Err(StoreError::StaleEpoch)
                    ));
                    assert!(matches!(
                        u.get_restart_binding("t"),
                        Err(StoreError::StaleEpoch)
                    ));
                    Ok(())
                }),
            )
            .await;
        assert!(result.is_ok());
    }
}

// Called only by the two existing, independently audited subprocess fixtures.
// The writer child observes the live parent; the parent is independently
// verified again after the child exits and SQLite reopens. No AI CLI or signals.
pub(in crate::sqlite) fn authority_child(path: &std::path::Path, rollback: bool) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let parent: u32 = std::env::var("ORCH_RESTART_PARENT_PID")
            .unwrap()
            .parse()
            .unwrap();
        let identity = crate::clock::observe_local_process(parent).unwrap();
        let storage = SqliteStorage::open(
            Arc::new(DataDir::acquire(path, &holder()).unwrap()),
            tests::without_admission_expiry(),
        )
        .unwrap();
        storage
            .transaction(owner(), Lane::Entities, move |u| {
                let session = u.begin_restart_session()?;
                let ClaimOutcome::Granted(lease) = u.claim_lease(
                    &NewLease {
                        task: "t".into(),
                        agent: "a".into(),
                        run: "r".into(),
                    },
                    0,
                )?
                else {
                    panic!()
                };
                u.reserve_restart_binding(&session, &lease, &identity)?;
                let exited_identity =
                    crate::clock::observe_local_process(std::process::id()).unwrap();
                let ClaimOutcome::Granted(exited_lease) = u.claim_lease(
                    &NewLease {
                        task: "exited".into(),
                        agent: "exited-agent".into(),
                        run: "exited-run".into(),
                    },
                    0,
                )?
                else {
                    panic!()
                };
                u.reserve_restart_binding(&session, &exited_lease, &exited_identity)?;
                // Share the already audited self-test child and its private
                // environment; no new process construction or exclusion.
                let mut task = orch_core::test_support::make_task();
                task.id = "uncertain-task".into();
                task.status = orch_domain::TaskStatus::InProgress;
                let mut run = orch_core::test_support::make_run();
                run.id = "uncertain-run".into();
                run.task_id = task.id.clone();
                run.agent_id = "uncertain-agent".into();
                run.status = orch_domain::RunStatus::Running;
                u.create(Entity::Task(Box::new(task)))?;
                u.create(Entity::Run(Box::new(run)))?;
                let ClaimOutcome::Granted(uncertain) = u.claim_lease(
                    &NewLease {
                        task: "uncertain-task".into(),
                        agent: "uncertain-agent".into(),
                        run: "uncertain-run".into(),
                    },
                    0,
                )?
                else {
                    panic!("held")
                };
                u.reserve_peer(
                    &session,
                    &PeerReservation {
                        lease: uncertain,
                        session: session.sequence,
                        controller_id: "controller".into(),
                        alias: "uncertain".into(),
                        execution_key: "uncertain-key".into(),
                    },
                )?;
                if rollback {
                    std::process::exit(0);
                }
                Ok(())
            })
            .await
            .unwrap();
        // Retain the owned connections and lock until actual process exit.
        std::mem::forget(storage);
    });
}

pub(in crate::sqlite) fn authority_parent(path: &std::path::Path, rollback: bool) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let storage = SqliteStorage::open(
            Arc::new(DataDir::acquire(path, &holder()).unwrap()),
            tests::without_admission_expiry(),
        )
        .unwrap();
        if rollback {
            storage
                .transaction(owner(), Lane::Entities, |u| {
                    assert!(u.get_restart_session()?.is_none());
                    assert!(u.get_restart_binding("t")?.is_none());
                    assert!(u.get_lease("t")?.is_none());
                    assert!(
                        u.get_peer_reservation("uncertain", "uncertain-key")?
                            .is_none()
                    );
                    assert!(u.peer_discovery()?.is_empty());
                    Ok(())
                })
                .await
                .unwrap();
        } else {
            let identity = crate::clock::observe_local_process(std::process::id()).unwrap();
            let (prior, current) = start(&storage).await;
            let prior = prior.unwrap();
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    let uncertain = u
                        .get_peer_reservation("uncertain", "uncertain-key")?
                        .unwrap();
                    assert_eq!(uncertain.state, PeerReservationState::Uncertain);
                    assert_eq!(uncertain.reservation.session, prior.sequence);
                    assert_eq!(
                        u.peer_discovery()?,
                        vec![PeerDiscovery::Uncertain(uncertain.reservation.clone())]
                    );
                    assert!(matches!(
                        u.reserve_peer(&current, &uncertain.reservation),
                        Err(StoreError::StaleEpoch)
                    ));
                    let binding = u.get_restart_binding("t")?.unwrap();
                    assert_eq!(binding.evidence, identity);
                    let exited = u.get_restart_binding("exited")?.unwrap();
                    assert!(
                        u.reattach_restart_binding(
                            &prior,
                            &current,
                            &exited.lease,
                            &exited.evidence,
                            300_000
                        )
                        .is_err()
                    );
                    assert_eq!(u.get_lease("exited")?, Some(exited.lease));
                    let lease = u.reattach_restart_binding(
                        &prior,
                        &current,
                        &binding.lease,
                        &identity,
                        300_000,
                    )?;
                    assert_eq!(lease.expires_at, 420_000);
                    assert!(
                        u.reattach_restart_binding(&prior, &current, &lease, &identity, 300_001)
                            .is_err()
                    );
                    Ok(())
                })
                .await
                .unwrap();
        }
        storage.close().await.unwrap();
    });
}

#[tokio::test]
async fn authority_unknown_startup_never_activates_discovered_or_leaked_session() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let (storage, control) = open(Arc::new(data), tests::without_admission_expiry()).unwrap();
        control.arm(fault).unwrap();
        let leaked = Arc::new(Mutex::new(None));
        let cached = leaked.clone();
        let initial_identity = crate::clock::observe_local_process(std::process::id()).unwrap();
        assert!(
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    let session = u.begin_restart_session()?;
                    let ClaimOutcome::Granted(lease) = u.claim_lease(
                        &NewLease {
                            task: "initial".into(),
                            agent: "initial-agent".into(),
                            run: "initial-run".into(),
                        },
                        0,
                    )?
                    else {
                        panic!()
                    };
                    u.reserve_restart_binding(&session, &lease, &initial_identity)?;
                    *cached.lock().unwrap() = Some((session, lease));
                    Ok(())
                })
                .await
                .is_err()
        );
        let discovered = storage
            .transaction(owner(), Lane::Entities, |u| u.get_restart_session())
            .await
            .unwrap();
        assert_eq!(discovered.is_some(), fault == CommitFault::CommittedUnknown);
        let (session, initial_lease) = leaked.lock().unwrap().clone().unwrap();
        assert!(storage.restart_elapsed(owner(), &session).await.is_err());
        let identity = crate::clock::observe_local_process(std::process::id()).unwrap();
        let (s, i) = (session.clone(), identity.clone());
        assert!(matches!(
            storage
                .transaction(owner(), Lane::Entities, move |u| u.renew_restart_binding(
                    &s,
                    &initial_lease,
                    &i,
                    10
                ))
                .await,
            Err(StoreError::StaleEpoch)
        ));
        let (s, i) = (session.clone(), identity.clone());
        assert!(matches!(
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    let ClaimOutcome::Granted(lease) = u.claim_lease(
                        &NewLease {
                            task: "t".into(),
                            agent: "a".into(),
                            run: "r".into(),
                        },
                        0,
                    )?
                    else {
                        panic!()
                    };
                    u.reserve_restart_binding(&s, &lease, &i)
                })
                .await,
            Err(StoreError::StaleEpoch)
        ));
        assert!(
            storage
                .transaction(owner(), Lane::Entities, |u| u.get_lease("t"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            storage
                .transaction(owner(), Lane::Entities, |u| u.begin_restart_session())
                .await
                .is_err()
        );
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn authority_initial_reservation_shares_startup_transaction_then_activates_after_commit() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let identity = crate::clock::observe_local_process(std::process::id()).unwrap();
    let i = identity.clone();
    let (session, lease) = storage
        .transaction(owner(), Lane::Entities, move |u| {
            let session = u.begin_restart_session()?;
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )?
            else {
                panic!()
            };
            u.reserve_restart_binding(&session, &lease, &i)?;
            Ok((session, lease))
        })
        .await
        .unwrap();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.renew_restart_binding(&session, &lease, &identity, 10)
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn authority_elapsed_factory_requires_committed_current_owned_session() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, session) = start(&storage).await;
    let mut elapsed = storage.restart_elapsed(owner(), &session).await.unwrap();
    let (sample, _) = elapsed.sample().unwrap();
    assert_eq!(sample.origin.session, session.identity);
    let mut forged = session.clone();
    forged.identity.push('x');
    assert!(storage.restart_elapsed(owner(), &forged).await.is_err());
    let mut worker = owner();
    worker.principal = Principal::Worker {
        identity: "worker".into(),
    };
    assert!(storage.restart_elapsed(worker, &session).await.is_err());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn authority_unknown_recovery_startup_cannot_reattach_on_retained_guard() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (temp, data) = crate::sqlite::test_data();
        let storage =
            SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
        let (_, first) = start(&storage).await;
        let identity = crate::clock::observe_local_process(std::process::id()).unwrap();
        let lease = reserve(&storage, first.clone(), identity.clone()).await;
        storage.close().await.unwrap();
        drop(storage);
        let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
        let (storage, control) = open(Arc::new(data), tests::without_admission_expiry()).unwrap();
        control.arm(fault).unwrap();
        let leaked = Arc::new(Mutex::new(None));
        let cached = leaked.clone();
        assert!(
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    *cached.lock().unwrap() = Some(u.begin_restart_session()?);
                    Ok(())
                })
                .await
                .is_err()
        );
        let second = leaked.lock().unwrap().clone().unwrap();
        let (f, s, l, i) = (
            first.clone(),
            second.clone(),
            lease.clone(),
            identity.clone(),
        );
        assert!(matches!(
            storage
                .transaction(owner(), Lane::Entities, move |u| u
                    .reattach_restart_binding(&f, &s, &l, &i, 100))
                .await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(
            storage
                .transaction(owner(), Lane::Entities, |u| u.get_lease("t"))
                .await
                .unwrap(),
            Some(lease)
        );
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn authority_known_commit_activates_after_startup_waiter_is_dropped() {
    let (_temp, data) = crate::sqlite::test_data();
    let (ready, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let mut ready = Some(ready);
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_commit_probe: Some(Box::new(move |_| {
                if let Some(ready) = ready.take() {
                    ready.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                None
            })),
            ..tests::without_admission_expiry()
        },
    )
    .unwrap();
    let other = storage.clone();
    let pending = tokio::spawn(async move {
        other
            .transaction(owner(), Lane::Entities, |u| u.begin_restart_session())
            .await
    });
    entered.await.unwrap();
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    let session = storage
        .transaction(owner(), Lane::Entities, |u| u.get_restart_session())
        .await
        .unwrap()
        .unwrap();
    let mut elapsed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match storage.restart_elapsed(owner(), &session).await {
                Ok(elapsed) => break elapsed,
                Err(StoreError::StaleEpoch) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected activation error: {error}"),
            }
        }
    })
    .await
    .unwrap();
    assert!(elapsed.sample().is_ok());
    storage.close().await.unwrap();
}

fn peer_v2() -> ExecutionIdentity {
    ExecutionIdentity::PeerV2 {
        controller_id: "controller-original".into(),
        alias: "worker-alias".into(),
        execution_key: "original/key".into(),
        worker_task_id: "tsk_mirror".into(),
        session: format!("worker-original:{}", "n".repeat(32)),
    }
}

#[tokio::test]
async fn peer_authority_consumes_reserve_and_refuses_replay() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    assert!(storage.install_peer_authority(&data).is_err());
    let (_, session) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let request = PeerTransition {
        project: "p".into(),
        current: session.clone(),
        prior: None,
        lease: lease.clone(),
        evidence: peer_v2(),
        action: PeerAction::Reserve,
    };
    let link = authority.link("worker-alias").unwrap();
    link.challenge(request).unwrap().confirm().unwrap();
    let (s, l) = (session.clone(), lease.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.reserve_restart_binding(&s, &l, &peer_v2())
        })
        .await
        .unwrap();
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| {
                u.reserve_restart_binding(&session, &lease, &peer_v2())
            })
            .await
            .is_err()
    );
    storage.close().await.unwrap();
}

async fn peer_claim(storage: &SqliteStorage) -> Lease {
    storage
        .transaction(owner(), Lane::Entities, |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = "t".into();
            task.status = orch_domain::TaskStatus::InProgress;
            let mut run = orch_core::test_support::make_run();
            run.id = "r".into();
            run.task_id = "t".into();
            run.agent_id = "a".into();
            run.status = orch_domain::RunStatus::Running;
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )?
            else {
                panic!("held")
            };
            Ok(lease)
        })
        .await
        .unwrap()
}

fn peer_request(session: &RestartSession, lease: &Lease, action: PeerAction) -> PeerTransition {
    PeerTransition {
        project: "p".into(),
        current: session.clone(),
        prior: None,
        lease: lease.clone(),
        evidence: peer_v2(),
        action,
    }
}
async fn peer_apply(storage: &SqliteStorage, request: PeerTransition) -> store::Result<Lease> {
    storage
        .transaction(owner(), Lane::Entities, move |u| match request.action {
            PeerAction::Reserve => {
                u.reserve_restart_binding(&request.current, &request.lease, &request.evidence)?;
                Ok(request.lease)
            }
            PeerAction::Renew => {
                u.renew_restart_binding(&request.current, &request.lease, &request.evidence, 2000)
            }
            PeerAction::Terminal => Err(StoreError::StaleEpoch),
            PeerAction::Reattach => u.reattach_restart_binding(
                request.prior.as_ref().unwrap(),
                &request.current,
                &request.lease,
                &request.evidence,
                1000,
            ),
        })
        .await
}
async fn peer_snapshot(storage: &SqliteStorage) -> (Option<Lease>, Option<RestartBinding>, i64) {
    let (lease, binding) = storage
        .transaction(owner(), Lane::Entities, |u| {
            Ok((u.get_lease("t")?, u.get_restart_binding("t")?))
        })
        .await
        .unwrap();
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let connection = rusqlite::Connection::open(data.database_path()).unwrap();
    let effects = connection
        .query_row("SELECT count(*) FROM intents", [], |r| r.get(0))
        .unwrap();
    (lease, binding, effects)
}

#[tokio::test]
async fn peer_authority_reopen_reattach_renew_duplicate_and_conflicting_ack() {
    let (temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link("worker-alias").unwrap();
    let (_, first) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let request = peer_request(&first, &lease, PeerAction::Reserve);
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    peer_apply(&storage, request.clone()).await.unwrap();
    let before = peer_snapshot(&storage).await;
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    peer_apply(&storage, request).await.unwrap();
    assert_eq!(peer_snapshot(&storage).await, before);
    for field in [
        "controller_id",
        "alias",
        "execution_key",
        "worker_task_id",
        "session",
    ] {
        let mut request = peer_request(&first, &lease, PeerAction::Reserve);
        let mut value = serde_json::to_value(&request.evidence).unwrap();
        value[field] = format!("{}x", value[field].as_str().unwrap()).into();
        request.evidence = serde_json::from_value(value).unwrap();
        let alias = match &request.evidence {
            ExecutionIdentity::PeerV2 { alias, .. } => alias.clone(),
            _ => unreachable!(),
        };
        let alternate = authority.link(&alias).unwrap();
        alternate
            .challenge(request.clone())
            .unwrap()
            .confirm()
            .unwrap();
        assert!(peer_apply(&storage, request).await.is_err());
        assert_eq!(peer_snapshot(&storage).await, before);
    }
    storage.close().await.unwrap();
    drop(storage);
    drop(data);
    drop(authority);
    drop(link);
    let data = Arc::new(DataDir::acquire(&temp.path().join("data"), &holder()).unwrap());
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let (prior, second) = start(&storage).await;
    assert_eq!(prior, Some(first.clone()));
    let mut request = peer_request(&second, &lease, PeerAction::Reattach);
    request.prior = Some(first);
    // Durable tuple alone and discovery under a new incarnation cannot qualify.
    assert!(peer_apply(&storage, request.clone()).await.is_err());
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link("worker-alias").unwrap();
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    let renewed = peer_apply(&storage, request.clone()).await.unwrap();
    assert_eq!(renewed.expires_at, 121_000);
    assert!(peer_apply(&storage, request).await.is_err());
    let request = peer_request(&second, &renewed, PeerAction::Renew);
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    peer_apply(&storage, request.clone()).await.unwrap();
    let before = peer_snapshot(&storage).await;
    assert!(peer_apply(&storage, request).await.is_err());
    assert_eq!(peer_snapshot(&storage).await, before);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn peer_authority_lost_ack_keeps_unbound_reservation_and_never_resubmits() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let (_, session) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let before = peer_snapshot(&storage).await;
    assert_eq!(before, (Some(lease.clone()), None, 0));
    // No Submitted tuple: the native lease remains held and is not released.
    let request = peer_request(&session, &lease, PeerAction::Reserve);
    assert!(peer_apply(&storage, request).await.is_err());
    assert_eq!(peer_snapshot(&storage).await, before);
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(
                u.claim_lease(
                    &NewLease {
                        task: "t".into(),
                        agent: "a".into(),
                        run: "different".into()
                    },
                    900_000
                )?,
                ClaimOutcome::Held(lease)
            );
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(peer_snapshot(&storage).await, before);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn peer_authority_refusals_preserve_lease_binding_and_effects() {
    for case in [
        "unconfirmed",
        "dropped_challenge",
        "replaced",
        "disconnect",
        "terminal_link",
        "superseded",
        "deadline",
        "regression",
        "clock_failure",
        "issuer_loss",
        "wrong_action",
        "wrong_project",
        "wrong_session",
        "wrong_epoch",
        "terminal_task",
        "terminal_run",
        "approval",
        "released",
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
        let authority = storage.install_peer_authority(&data).unwrap();
        let link = authority.link("worker-alias").unwrap();
        let (_, session) = start(&storage).await;
        let lease = peer_claim(&storage).await;
        let request = peer_request(&session, &lease, PeerAction::Reserve);
        let challenge = link.challenge(request.clone()).unwrap();
        let mut challenge = Some(challenge);
        if case != "unconfirmed" && case != "dropped_challenge" {
            challenge.take().unwrap().confirm().unwrap();
        }
        let mut submitted = request.clone();
        match case {
            "dropped_challenge" => {
                drop(challenge.take());
            }
            "replaced" => {
                let replacement = authority.link("worker-alias").unwrap();
                drop(replacement);
            }
            "disconnect" => link.invalidate(),
            "terminal_link" => link.invalidate_execution("original/key"),
            "superseded" => {
                let next = link.challenge(request.clone()).unwrap();
                drop(next);
            }
            "deadline" | "regression" => {
                let state = storage
                    .owner
                    .shared
                    .peer_authority
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap();
                let mut state = state.lock().unwrap();
                state.expire_for_test(case == "regression");
            }
            "clock_failure" => {
                let state = storage
                    .owner
                    .shared
                    .peer_authority
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap();
                state.lock().unwrap().fail_sample_for_test(true);
            }
            "wrong_action" => submitted.action = PeerAction::Renew,
            "wrong_project" => {
                let mut wrong = request.clone();
                wrong.project = "other-project".into();
                link.challenge(wrong).unwrap().confirm().unwrap();
            }
            "wrong_session" => submitted.current.identity.push('x'),
            "wrong_epoch" => submitted.lease.epoch += 1,
            "terminal_task" | "terminal_run" | "approval" => {
                let case = case.to_owned();
                storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        let kind = if case == "terminal_run" {
                            EntityKind::Run
                        } else {
                            EntityKind::Task
                        };
                        let id = if case == "terminal_run" { "r" } else { "t" };
                        let mut record = u.get(kind, id)?.unwrap();
                        match &mut record.entity {
                            Entity::Task(task) if case == "approval" => task
                                .labels
                                .push(orch_domain::AWAITING_APPROVAL_LABEL.into()),
                            Entity::Task(task) => task.status = orch_domain::TaskStatus::Done,
                            Entity::Run(run) => run.status = orch_domain::RunStatus::Succeeded,
                            _ => unreachable!(),
                        }
                        u.update(record.entity, record.revision)?;
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            "released" => {
                let l = lease.clone();
                storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        u.release_lease(&l.task, &l.lineage, l.epoch)
                    })
                    .await
                    .unwrap();
            }
            _ => {}
        }
        if case == "issuer_loss" {
            drop(authority);
        }
        let before = peer_snapshot(&storage).await;
        assert!(
            peer_apply(&storage, submitted).await.is_err(),
            "accepted {case}"
        );
        assert_eq!(peer_snapshot(&storage).await, before, "changed {case}");
        if case == "clock_failure" {
            let state = storage
                .owner
                .shared
                .peer_authority
                .lock()
                .unwrap()
                .clone()
                .unwrap();
            state.lock().unwrap().fail_sample_for_test(false);
            assert!(link.challenge(request).is_err()); // permanent refusal
        }
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn peer_authority_concurrent_consumption_and_invalidation_linearize() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = Arc::new(authority.link("worker-alias").unwrap());
    let (_, session) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let reserve = peer_request(&session, &lease, PeerAction::Reserve);
    link.challenge(reserve.clone()).unwrap().confirm().unwrap();
    peer_apply(&storage, reserve).await.unwrap();
    let request = peer_request(&session, &lease, PeerAction::Renew);
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    let (first, second) = tokio::join!(
        peer_apply(&storage, request.clone()),
        peer_apply(&storage, request.clone())
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let current = first.or(second).unwrap();
    let request = peer_request(&session, &current, PeerAction::Renew);
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let (release, wait) = std::sync::mpsc::sync_channel(1);
    let l = link.clone();
    let b = barrier.clone();
    let invalidator = std::thread::spawn(move || {
        b.wait();
        l.invalidate();
        release.send(()).unwrap();
    });
    barrier.wait();
    let result = peer_apply(&storage, request.clone()).await;
    wait.recv().unwrap();
    invalidator.join().unwrap();
    // Either ordering is legal; after invalidation no evidence remains usable.
    if let Ok(lease) = result {
        assert_eq!(peer_snapshot(&storage).await.0, Some(lease));
    }
    let before = peer_snapshot(&storage).await;
    assert!(peer_apply(&storage, request).await.is_err());
    assert_eq!(peer_snapshot(&storage).await, before);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn peer_authority_commit_unknown_burns_proof_and_preserves_whole_binding() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let (storage, control) = open(data.clone(), tests::without_admission_expiry()).unwrap();
        let authority = storage.install_peer_authority(&data).unwrap();
        let link = authority.link("worker-alias").unwrap();
        let (_, session) = start(&storage).await;
        let lease = peer_claim(&storage).await;
        let request = peer_request(&session, &lease, PeerAction::Reserve);
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        control.arm(fault).unwrap();
        assert!(peer_apply(&storage, request.clone()).await.is_err());
        let after = peer_snapshot(&storage).await;
        assert_eq!(after.0, Some(lease.clone()));
        assert_eq!(after.2, 0);
        assert_eq!(after.1.is_some(), fault == CommitFault::CommittedUnknown);
        if let Some(binding) = &after.1 {
            assert_eq!(binding.evidence, peer_v2());
            assert_eq!(binding.lease, lease);
        }
        assert!(peer_apply(&storage, request.clone()).await.is_err());
        assert_eq!(peer_snapshot(&storage).await, after);
        // Verified resolution obtains fresh custody; never Submit again.
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        peer_apply(&storage, request).await.unwrap();
        assert_eq!(peer_snapshot(&storage).await.1.unwrap().evidence, peer_v2());
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn peer_authority_wrong_owner_default_refusal_legacy_and_bounded_challenges() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let (_other_temp, other_data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    assert!(
        storage
            .install_peer_authority(&Arc::new(other_data))
            .is_err()
    );
    let (_, session) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let request = peer_request(&session, &lease, PeerAction::Reserve);
    let before = peer_snapshot(&storage).await;
    assert!(peer_apply(&storage, request.clone()).await.is_err());
    assert_eq!(peer_snapshot(&storage).await, before);
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link("worker-alias").unwrap();
    let mut legacy = request.clone();
    legacy.evidence = ExecutionIdentity::Peer {
        alias: "worker-alias".into(),
        execution_key: "original/key".into(),
        session: "discovery".into(),
    };
    assert!(link.challenge(legacy.clone()).is_err());
    assert!(peer_apply(&storage, legacy).await.is_err());
    let mut challenges = Vec::new();
    for n in 0..1024 {
        let mut request = request.clone();
        if let ExecutionIdentity::PeerV2 { execution_key, .. } = &mut request.evidence {
            *execution_key = format!("key-{n}");
        }
        challenges.push(link.challenge(request).unwrap());
    }
    assert!(link.challenge(request.clone()).is_err());
    drop(challenges);
    let challenge = link.challenge(request).unwrap();
    link.invalidate();
    assert!(challenge.confirm().is_err());
    assert_eq!(peer_snapshot(&storage).await, before);
    storage.close().await.unwrap();
    assert!(storage.install_peer_authority(&data).is_err());
}

#[tokio::test]
async fn peer_authority_wrong_owner_session_predecessor_lease_and_binding_refuse() {
    let (temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let (_other_temp, other) = crate::sqlite::test_data();
    assert!(storage.install_peer_authority(&Arc::new(other)).is_err());
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link("worker-alias").unwrap();
    let (_, first) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let request = peer_request(&first, &lease, PeerAction::Reserve);
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    peer_apply(&storage, request).await.unwrap();
    for field in [
        "controller_id",
        "alias",
        "execution_key",
        "worker_task_id",
        "session",
    ] {
        let mut request = peer_request(&first, &lease, PeerAction::Renew);
        let mut json = serde_json::to_value(&request.evidence).unwrap();
        json[field] = format!("{}x", json[field].as_str().unwrap()).into();
        request.evidence = serde_json::from_value(json).unwrap();
        let alias = match &request.evidence {
            ExecutionIdentity::PeerV2 { alias, .. } => alias.clone(),
            _ => unreachable!(),
        };
        let test_link = authority.link(&alias).unwrap();
        test_link
            .challenge(request.clone())
            .unwrap()
            .confirm()
            .unwrap();
        let before = peer_snapshot(&storage).await;
        assert!(
            peer_apply(&storage, request).await.is_err(),
            "renew accepted {field}"
        );
        assert_eq!(peer_snapshot(&storage).await, before);
    }
    storage.close().await.unwrap();
    drop(storage);
    drop(data);
    drop(link);
    drop(authority);
    let data = Arc::new(DataDir::acquire(&temp.path().join("data"), &holder()).unwrap());
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link("worker-alias").unwrap();
    let (_, second) = start(&storage).await;
    for field in [
        "prior_identity",
        "prior_sequence",
        "prior_lineage",
        "prior_previous",
        "current_identity",
        "current_sequence",
        "current_lineage",
        "current_previous",
        "task",
        "agent",
        "run",
        "lineage",
        "epoch",
        "expires",
    ] {
        let mut request = peer_request(&second, &lease, PeerAction::Reattach);
        request.prior = Some(first.clone());
        match field {
            "prior_identity" => request.prior.as_mut().unwrap().identity.push('x'),
            "prior_sequence" => request.prior.as_mut().unwrap().sequence += 10,
            "prior_lineage" => request.prior.as_mut().unwrap().lineage.push('x'),
            "prior_previous" => request.prior.as_mut().unwrap().previous = Some(999),
            "current_identity" => request.current.identity.push('x'),
            "current_sequence" => request.current.sequence += 1,
            "current_lineage" => request.current.lineage.push('x'),
            "current_previous" => request.current.previous = Some(999),
            "task" => request.lease.task.push('x'),
            "agent" => request.lease.agent.push('x'),
            "run" => request.lease.run.push('x'),
            "lineage" => request.lease.lineage.push('x'),
            "epoch" => request.lease.epoch += 1,
            "expires" => request.lease.expires_at += 1,
            _ => unreachable!(),
        }
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        let before = peer_snapshot(&storage).await;
        assert!(
            peer_apply(&storage, request).await.is_err(),
            "reattach accepted {field}"
        );
        assert_eq!(peer_snapshot(&storage).await, before);
    }
    storage.close().await.unwrap();
}

#[tokio::test]
#[ignore = "private previous-binary evidence export; explicit synthetic destination required"]
async fn peer_authority_export_previous_reader_fixture() {
    let destination = std::env::var_os("ORCH_NATIVE_COMPAT_OUT").expect("synthetic destination");
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link("worker-alias").unwrap();
    let (_, session) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let request = peer_request(&session, &lease, PeerAction::Reserve);
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    peer_apply(&storage, request).await.unwrap();
    let s = session.clone();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            let ClaimOutcome::Granted(l) = u.claim_lease(
                &NewLease {
                    task: "local".into(),
                    agent: "local-a".into(),
                    run: "local-r".into(),
                },
                0,
            )?
            else {
                panic!()
            };
            let identity = crate::clock::observe_local_process(std::process::id()).unwrap();
            u.reserve_restart_binding(&s, &l, &identity)
        })
        .await
        .unwrap();
    let before = peer_snapshot(&storage).await;
    storage.close().await.unwrap();
    let connection = rusqlite::Connection::open(data.database_path()).unwrap();
    let legacy = serde_json::to_string(&ExecutionIdentity::Peer {
        alias: "legacy".into(),
        execution_key: "legacy-key".into(),
        session: "legacy-session".into(),
    })
    .unwrap();
    connection.execute("INSERT INTO restart_bindings SELECT project_id,'legacy',agent_id,run_id,lineage,epoch,expires_at,session,?1 FROM restart_bindings WHERE task_id='t'", [legacy]).unwrap();
    connection
        .execute(
            "VACUUM INTO ?1",
            [std::path::PathBuf::from(destination).to_str().unwrap()],
        )
        .unwrap();
    assert!(before.1.is_some());
}

#[tokio::test]
async fn peer_authority_outer_rollback_burns_proof_without_partial_binding() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link("worker-alias").unwrap();
    let (_, session) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let request = peer_request(&session, &lease, PeerAction::Reserve);
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    let before = peer_snapshot(&storage).await;
    let copy = request.clone();
    let rolled_back: store::Result<()> = storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.reserve_restart_binding(&copy.current, &copy.lease, &copy.evidence)?;
            Err(StoreError::StaleEpoch)
        })
        .await;
    assert!(rolled_back.is_err());
    assert_eq!(peer_snapshot(&storage).await, before);
    assert!(peer_apply(&storage, request.clone()).await.is_err());
    link.challenge(request.clone()).unwrap().confirm().unwrap();
    peer_apply(&storage, request).await.unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn peer_authority_terminal_rows_race_consumption_without_late_renewal() {
    async fn terminal(storage: &SqliteStorage) {
        storage
            .transaction(owner(), Lane::Entities, |u| {
                let mut record = u.get(EntityKind::Run, "r")?.unwrap();
                let Entity::Run(run) = &mut record.entity else {
                    unreachable!()
                };
                run.status = orch_domain::RunStatus::Succeeded;
                u.update(record.entity, record.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    for terminal_first in [true, false] {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
        let authority = storage.install_peer_authority(&data).unwrap();
        let link = authority.link("worker-alias").unwrap();
        let (_, session) = start(&storage).await;
        let lease = peer_claim(&storage).await;
        let request = peer_request(&session, &lease, PeerAction::Reserve);
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        peer_apply(&storage, request).await.unwrap();
        let request = peer_request(&session, &lease, PeerAction::Renew);
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        let result = if terminal_first {
            let (_, result) = tokio::join!(terminal(&storage), peer_apply(&storage, request));
            result
        } else {
            let (result, _) = tokio::join!(peer_apply(&storage, request), terminal(&storage));
            result
        };
        let current = result.unwrap_or(lease);
        let before = peer_snapshot(&storage).await;
        let request = peer_request(&session, &current, PeerAction::Renew);
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        assert!(peer_apply(&storage, request).await.is_err());
        assert_eq!(peer_snapshot(&storage).await, before);
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn peer_authority_malformed_and_legacy_rows_never_supply_native_authority() {
    for json in [
        r#"{"kind":"peer","alias":"worker-alias","execution_key":"original/key","session":"discovery"}"#,
        r#"{"kind":"peer_v2","controller_id":"controller-original","alias":"worker-alias","execution_key":"original/key","session":"missing-mirror"}"#,
        r#"{"kind":"peer_v2","extra":"unknown"}"#,
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry()).unwrap();
        let authority = storage.install_peer_authority(&data).unwrap();
        let link = authority.link("worker-alias").unwrap();
        let (_, session) = start(&storage).await;
        let lease = peer_claim(&storage).await;
        let request = peer_request(&session, &lease, PeerAction::Reserve);
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        peer_apply(&storage, request).await.unwrap();
        let connection = rusqlite::Connection::open(data.database_path()).unwrap();
        connection
            .execute(
                "UPDATE restart_bindings SET evidence=?1 WHERE task_id='t'",
                [json],
            )
            .unwrap();
        let request = peer_request(&session, &lease, PeerAction::Renew);
        link.challenge(request.clone()).unwrap().confirm().unwrap();
        assert!(peer_apply(&storage, request).await.is_err());
        let stored: String = connection
            .query_row(
                "SELECT evidence FROM restart_bindings WHERE task_id='t'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let effects: i64 = connection
            .query_row("SELECT count(*) FROM intents", [], |r| r.get(0))
            .unwrap();
        assert_eq!(stored, json);
        assert_eq!(effects, 0);
        storage
            .transaction(owner(), Lane::Entities, move |u| {
                assert_eq!(u.get_lease("t")?, Some(lease));
                Ok(())
            })
            .await
            .unwrap();
        storage.close().await.unwrap();
    }
}

// These instance-local fixtures use the existing writer hooks, as retained-write
// tests do. No public test-support or daemon-owned-write dependency is needed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitFault {
    CommittedUnknown,
    RolledBackUnknown,
}
struct CommitControl(Arc<Mutex<Option<CommitFault>>>);
impl CommitControl {
    fn arm(&self, fault: CommitFault) -> Result<()> {
        let mut pending = self.0.lock().unwrap();
        assert!(pending.is_none());
        *pending = Some(fault);
        Ok(())
    }
}
fn open(data: Arc<DataDir>, mut options: StorageOptions) -> Result<(SqliteStorage, CommitControl)> {
    let pending = Arc::new(Mutex::new(None));
    let next = pending.clone();
    // Hide rollback observation to exercise Unknown after either real settlement.
    // This hook belongs only to this synthetic storage instance.
    options.writer_setup = Some(Box::new(|connection| {
        connection.rollback_hook(None::<fn()>).unwrap();
    }));
    options.writer_commit_probe = Some(Box::new(move |tx| {
        let fault = next.lock().unwrap().take()?;
        tx.execute_batch(match fault {
            CommitFault::CommittedUnknown => "COMMIT",
            CommitFault::RolledBackUnknown => "ROLLBACK",
        })
        .unwrap();
        Some(Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
            None,
        )))
    }));
    Ok((SqliteStorage::open(data, options)?, CommitControl(pending)))
}

#[path = "reservation_tests.rs"]
mod reservation_tests;
