use super::*;

#[tokio::test]
async fn reservation_schema_is_additive() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='peer_reservations'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        count, 1,
        "durable uncertain reservations need their own relation"
    );
    storage.close().await.unwrap();
}

fn reservation(session: &RestartSession, lease: &Lease) -> PeerReservation {
    PeerReservation {
        lease: lease.clone(),
        session: session.sequence,
        controller_id: "controller-original".into(),
        alias: "worker-alias".into(),
        execution_key: "original/key".into(),
    }
}

#[tokio::test]
async fn reservation_duplicate_and_conflicting_keys_are_inert() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, s) = start(&storage).await;
    let l = peer_claim(&storage).await;
    let r = reservation(&s, &l);
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(u.reserve_peer(&s, &r)?, ReservationOutcome::Created);
            assert_eq!(u.reserve_peer(&s, &r)?, ReservationOutcome::Existing);
            for field in 0..7 {
                let mut wrong = r.clone();
                match field {
                    0 => wrong.controller_id.push('x'),
                    1 => wrong.execution_key.push('x'),
                    2 => wrong.alias.push('x'),
                    3 => wrong.lease.run.push('x'),
                    4 => wrong.lease.epoch += 1,
                    5 => wrong.session += 1,
                    _ => wrong.lease.expires_at += 1,
                }
                assert!(matches!(
                    u.reserve_peer(&s, &wrong),
                    Err(StoreError::StaleEpoch)
                ));
            }
            assert_eq!(u.peer_discovery()?, vec![PeerDiscovery::Uncertain(r)]);
            Ok(())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
}

async fn reserved() -> (
    tempfile::TempDir,
    SqliteStorage,
    RestartSession,
    PeerReservation,
) {
    let (temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, session) = start(&storage).await;
    let lease = peer_claim(&storage).await;
    let r = reservation(&session, &lease);
    let (s, copy) = (session.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&s, &copy))
        .await
        .unwrap();
    (temp, storage, session, r)
}

#[tokio::test]
async fn reservation_promotion_is_atomic_and_correlated() {
    let (_temp, storage, s, r) = reserved().await;
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link(&r.alias).unwrap();
    let (copy_s, copy_r) = (s.clone(), r.clone());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.bind_peer(
                &copy_s,
                &copy_r,
                &peer_v2()
            ))
            .await
            .is_err()
    );
    link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    let (copy_s, copy_r) = (s.clone(), r.clone());
    let rollback: store::Result<()> = storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.bind_peer(&copy_s, &copy_r, &peer_v2())?;
            Err(StoreError::StaleEpoch)
        })
        .await;
    assert!(rollback.is_err());
    assert_eq!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap(),
        vec![PeerDiscovery::Uncertain(r.clone())]
    );
    // SQL rollback does not restore the one-use custody proof.
    let (copy_s, copy_r) = (s.clone(), r.clone());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.bind_peer(
                &copy_s,
                &copy_r,
                &peer_v2()
            ))
            .await
            .is_err()
    );
    link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    let (copy_s, copy_r) = (s.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.bind_peer(&copy_s, &copy_r, &peer_v2())
        })
        .await
        .unwrap();
    let found = storage
        .read(owner())
        .await
        .unwrap()
        .read_peer_discovery()
        .await
        .unwrap();
    assert_eq!(
        found,
        vec![PeerDiscovery::Bound(RestartBinding {
            lease: r.lease.clone(),
            session: s.sequence,
            evidence: peer_v2()
        })]
    );
    // Matching duplicate is inert, not another proof or renewed lease.
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.bind_peer(&s, &r, &peer_v2())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_complete_discovery_is_snapshot_consistent_and_refuses_damage() {
    let (_temp, storage, s, r) = reserved().await;
    let snapshot = storage.read(owner()).await.unwrap();
    assert_eq!(
        snapshot.read_peer_discovery().await.unwrap(),
        vec![PeerDiscovery::Uncertain(r.clone())]
    );
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    conn.execute("UPDATE peer_reservations SET alias='BAD'", [])
        .unwrap();
    assert_eq!(
        snapshot.read_peer_discovery().await.unwrap(),
        vec![PeerDiscovery::Uncertain(r)]
    );
    drop(snapshot);
    assert!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .is_err()
    );
    drop(s);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_reopen_retains_uncertainty_without_submit_authority() {
    let (temp, storage, s, r) = reserved().await;
    storage.close().await.unwrap();
    drop(storage);
    let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    assert_eq!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap(),
        vec![PeerDiscovery::Uncertain(r.clone())]
    );
    let (_, current) = start(&storage).await;
    let (old, copy) = (s, r.clone());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u
                .reserve_peer(&old, &copy))
            .await
            .is_err()
    );
    let (now, copy) = (current.clone(), r.clone());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u
                .reserve_peer(&now, &copy))
            .await
            .is_err()
    );
    // Discovery does not supply worker custody, even on the immediate successor.
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.bind_peer(
                &current,
                &r,
                &peer_v2()
            ))
            .await
            .is_err()
    );
    storage.close().await.unwrap();
}

async fn close_fixture() -> (
    tempfile::TempDir,
    SqliteStorage,
    RestartSession,
    PeerReservation,
    orch_core::store::finish::RunFinish,
) {
    let (temp, storage, s, r, f, _) = close_fixture_with_faults().await;
    (temp, storage, s, r, f)
}
async fn close_fixture_with_faults() -> (
    tempfile::TempDir,
    SqliteStorage,
    RestartSession,
    PeerReservation,
    orch_core::store::finish::RunFinish,
    CommitControl,
) {
    use orch_core::store::finish::*;
    use orch_core::store::leases::ClaimedRunOutcome;
    let (temp, data) = crate::sqlite::test_data();
    let (storage, control) = open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, s) = start(&storage).await;
    let (l, task) = storage
        .transaction(owner(), Lane::Entities, |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = "t".into();
            task.status = orch_domain::TaskStatus::InProgress;
            // A claim sets the task's count and the run's attempt together,
            // and the closing transaction compares them.
            task.attempts = 1;
            let task = u.create(Entity::Task(Box::new(task)))?;
            let mut run = orch_core::test_support::make_run();
            run.id = "r".into();
            run.task_id = "t".into();
            run.agent_id = "a".into();
            let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(run, 0)? else {
                panic!("held")
            };
            Ok((lease, task))
        })
        .await
        .unwrap();
    let r = reservation(&s, &l);
    let (cs, cr) = (s.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&cs, &cr))
        .await
        .unwrap();
    let Entity::Task(mut next) = task.entity else {
        panic!("task")
    };
    next.status = orch_domain::TaskStatus::Done;
    let f = RunFinish {
        run: l.run,
        lineage: l.lineage,
        epoch: l.epoch,
        outcome: RunOutcome {
            status: orch_domain::RunStatus::Cancelled,
            finished_at: "2026-11-30T00:00:00Z".into(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        usage: Default::default(),
        result: Some(RunResult {
            summary: "cancelled by supervisor".into(),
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
        remove_workspace: true,
    };
    (temp, storage, s, r, f, control)
}

#[tokio::test]
async fn reservation_close_rolls_back_and_duplicate_settles_once() {
    let (_temp, storage, s, r, f) = close_fixture().await;
    let (cs, cr, cf) = (s.clone(), r.clone(), f.clone());
    let rollback: store::Result<()> = storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.close_peer(&cs, &cr, &cf, 1)?,
                ReservationClose::Settled(_)
            ));
            Err(StoreError::StaleEpoch)
        })
        .await;
    assert!(rollback.is_err());
    let (cs, cr) = (s.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(u.get_totals()?.runs, 0);
            assert_eq!(u.get_lease("t")?, Some(cr.lease.clone()));
            assert_eq!(u.peer_discovery()?, vec![PeerDiscovery::Uncertain(cr)]);
            drop(cs);
            Ok(())
        })
        .await
        .unwrap();
    let (cs, cr, cf) = (s.clone(), r.clone(), f.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.close_peer(&cs, &cr, &cf, 2)?,
                ReservationClose::Settled(_)
            ));
            assert_eq!(
                u.close_peer(&cs, &cr, &cf, 3)?,
                ReservationClose::AlreadyClosed
            );
            assert_eq!(u.get_totals()?.runs, 1);
            assert_eq!(u.get_lease("t")?, None);
            assert!(u.peer_discovery()?.is_empty());
            Ok(())
        })
        .await
        .unwrap();
    let (cs, cr) = (s.clone(), r.clone());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.bind_peer(
                &cs,
                &cr,
                &peer_v2()
            ))
            .await
            .is_err()
    );
    // A replacement lease must survive late closure and duplicate completion.
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            let ClaimOutcome::Granted(next) = u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "new-run".into(),
                },
                10,
            )?
            else {
                panic!("held")
            };
            assert!(next.epoch > r.lease.epoch);
            assert_eq!(
                u.close_peer(&s, &r, &f, 11)?,
                ReservationClose::AlreadyClosed
            );
            assert_eq!(u.get_lease("t")?, Some(next));
            Ok(())
        })
        .await
        .unwrap();
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM peer_reservations WHERE state='closed'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_direct_complete_binding_cannot_bypass_uncertainty() {
    let (_temp, storage, s, r) = reserved().await;
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link(&r.alias).unwrap();
    link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.reserve_restart_binding(
                &s,
                &r.lease,
                &peer_v2()
            ))
            .await
            .is_err()
    );
    storage.close().await.unwrap();
}

fn table_dump(storage: &SqliteStorage) -> Vec<(String, Vec<String>)> {
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    let names = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    names
        .into_iter()
        .map(|name| {
            let mut stmt = conn
                .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                .unwrap();
            let n = stmt.column_count();
            let mut rows = stmt
                .query_map([], |r| {
                    Ok(format!(
                        "{:?}",
                        (0..n)
                            .map(|i| r.get::<_, rusqlite::types::Value>(i))
                            .collect::<rusqlite::Result<Vec<_>>>()?
                    ))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            rows.sort();
            (name, rows)
        })
        .collect()
}

#[tokio::test]
async fn reservation_each_wrong_fence_refuses_without_effects() {
    let (_temp, storage, s, r) = reserved().await;
    let before = table_dump(&storage);
    for field in 0..12 {
        let (mut cs, mut cr) = (s.clone(), r.clone());
        match field {
            0 => cs.identity.push('x'),
            1 => cs.lineage.push('x'),
            2 => cs.sequence += 1,
            3 => cs.previous = Some(99),
            4 => cr.lease.task.push('x'),
            5 => cr.lease.agent.push('x'),
            6 => cr.lease.run.push('x'),
            7 => cr.lease.epoch += 1,
            8 => cr.lease.lineage.push('x'),
            9 => cr.session += 1,
            10 => cr.lease.expires_at += 1,
            _ => cr.execution_key.push('\n'),
        }
        assert!(
            storage
                .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&cs, &cr))
                .await
                .is_err()
        );
        assert_eq!(table_dump(&storage), before, "field {field}");
    }
    for caller in [
        Caller {
            project: "other".into(),
            ..owner()
        },
        Caller {
            principal: Principal::Worker {
                identity: "untrusted".into(),
            },
            ..owner()
        },
    ] {
        let (cs, cr) = (s.clone(), r.clone());
        assert!(
            storage
                .transaction(caller, Lane::Entities, move |u| u.reserve_peer(&cs, &cr))
                .await
                .is_err()
        );
        assert_eq!(table_dump(&storage), before);
    }
    // Key owned by another live attempt cannot be reassigned, even when all
    // other supplied lease fields are internally consistent.
    let (cs, cr) = (s.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = "other".into();
            task.status = orch_domain::TaskStatus::InProgress;
            let mut run = orch_core::test_support::make_run();
            run.id = "other-run".into();
            run.task_id = "other".into();
            run.agent_id = "other-agent".into();
            run.status = orch_domain::RunStatus::Running;
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(l) = u.claim_lease(
                &NewLease {
                    task: "other".into(),
                    agent: "other-agent".into(),
                    run: "other-run".into(),
                },
                0,
            )?
            else {
                panic!("held")
            };
            let mut wrong = cr;
            wrong.lease = l;
            assert!(matches!(
                u.reserve_peer(&cs, &wrong),
                Err(StoreError::StaleEpoch)
            ));
            Ok(())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_write_boundaries_rollback_whole_transition() {
    for boundary in [
        "reserve",
        "binding",
        "promotion",
        "terminal",
        "release",
        "close",
    ] {
        let (_temp, storage, s, r, f) = close_fixture().await;
        let data = storage.owner.data.lock().unwrap().clone().unwrap();
        let authority = storage.install_peer_authority(&data).unwrap();
        let link = authority.link(&r.alias).unwrap();
        let (event, table) = match boundary {
            "reserve" => ("INSERT", "peer_reservations"),
            "binding" => ("INSERT", "restart_bindings"),
            "promotion" | "close" => ("UPDATE", "peer_reservations"),
            "terminal" => ("UPDATE", "runs"),
            _ => ("DELETE", "leases"),
        };
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        if boundary == "reserve" {
            conn.execute("DELETE FROM peer_reservations", []).unwrap();
        }
        conn.execute_batch(&format!("CREATE TRIGGER reservation_fault AFTER {event} ON {table} BEGIN SELECT RAISE(ABORT,'synthetic reservation boundary'); END;")).unwrap();
        let before = table_dump(&storage);
        if matches!(boundary, "binding" | "promotion") {
            link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
                .unwrap()
                .confirm()
                .unwrap();
        }
        let result = storage
            .transaction(owner(), Lane::Entities, move |u| {
                match boundary {
                    "reserve" => {
                        assert!(u.reserve_peer(&s, &r).is_err());
                    }
                    "binding" | "promotion" => {
                        assert!(u.bind_peer(&s, &r, &peer_v2()).is_err());
                    }
                    _ => {
                        assert!(u.close_peer(&s, &r, &f, 1).is_err());
                    }
                }
                // A caught ordinary constraint refusal may commit unrelated work;
                // the operation savepoint must nevertheless preserve every table.
                Ok(())
            })
            .await;
        result.unwrap();
        assert_eq!(table_dump(&storage), before, "boundary {boundary}");
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn reservation_unknown_commit_and_lost_ack_reconcile_without_rebuild() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (temp, data) = crate::sqlite::test_data();
        let (storage, control) = open(Arc::new(data), tests::without_admission_expiry()).unwrap();
        let (_, s) = start(&storage).await;
        let l = peer_claim(&storage).await;
        let r = reservation(&s, &l);
        let mut retained = storage.retained_write(owner(), Lane::Entities, None);
        let (cs, cr) = (s.clone(), r.clone());
        control.arm(fault).unwrap();
        let attempt = retained
            .attempt(Box::new(move |u| {
                u.reserve_peer(&cs, &cr)?;
                Ok(())
            }))
            .await
            .unwrap();
        assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::Unknown);
        assert!(!attempt.retryable());
        assert!(
            retained
                .attempt(Box::new(|_| panic!("unknown operation rebuilt")))
                .await
                .is_err()
        );
        drop(retained);
        storage.close().await.unwrap();
        drop(storage);
        let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
        let storage =
            SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
        let conn = rusqlite::Connection::open(
            storage
                .owner
                .data
                .lock()
                .unwrap()
                .clone()
                .unwrap()
                .database_path(),
        )
        .unwrap();
        let count: i64 = conn
            .query_row("SELECT count(*) FROM peer_reservations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, i64::from(fault == CommitFault::CommittedUnknown));
        if count == 1 {
            assert_eq!(
                storage
                    .read(owner())
                    .await
                    .unwrap()
                    .read_peer_discovery()
                    .await
                    .unwrap(),
                vec![PeerDiscovery::Uncertain(r)]
            );
        } else {
            assert!(
                storage
                    .read(owner())
                    .await
                    .unwrap()
                    .read_peer_discovery()
                    .await
                    .is_err()
            );
        }
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn reservation_racing_closes_have_one_winner() {
    let (_temp, storage, s, r, f) = close_fixture().await;
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (storage, s, r, f) = (storage.clone(), s.clone(), r.clone(), f.clone());
        jobs.spawn(async move {
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    u.close_peer(&s, &r, &f, 1)
                })
                .await
                .unwrap()
        });
    }
    let mut settled = 0;
    while let Some(answer) = jobs.join_next().await {
        if matches!(answer.unwrap(), ReservationClose::Settled(_)) {
            settled += 1;
        }
    }
    assert_eq!(settled, 1);
    assert_eq!(
        storage
            .transaction(owner(), Lane::Entities, |u| u.get_totals())
            .await
            .unwrap()
            .runs,
        1
    );
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_correlated_fields_and_revoked_links_refuse_without_effects() {
    let (_temp, storage, s, r) = reserved().await;
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let before = table_dump(&storage);
    for field in 0..5 {
        let link = authority.link(&r.alias).unwrap();
        let mut evidence = peer_v2();
        if let ExecutionIdentity::PeerV2 {
            controller_id,
            alias,
            execution_key,
            worker_task_id,
            session,
        } = &mut evidence
        {
            match field {
                0 => controller_id.push('x'),
                1 => alias.push('x'),
                2 => execution_key.push('x'),
                3 => worker_task_id.clear(),
                _ => session.clear(),
            }
        }
        // Even a producer challenge confirmed for a different valid tuple
        // cannot replace the immutable original association.
        if field == 0 || field == 2 {
            let mut request = peer_request(&s, &r.lease, PeerAction::Reserve);
            request.evidence = evidence.clone();
            link.challenge(request).unwrap().confirm().unwrap();
        }
        let (cs, cr) = (s.clone(), r.clone());
        assert!(
            storage
                .transaction(owner(), Lane::Entities, move |u| u
                    .bind_peer(&cs, &cr, &evidence))
                .await
                .is_err()
        );
        assert_eq!(table_dump(&storage), before);
    }
    let link = authority.link(&r.alias).unwrap();
    link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    link.invalidate_execution(&r.execution_key);
    let (cs, cr) = (s.clone(), r.clone());
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.bind_peer(
                &cs,
                &cr,
                &peer_v2()
            ))
            .await
            .is_err()
    );
    assert_eq!(table_dump(&storage), before);
    let link = authority.link(&r.alias).unwrap();
    link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    let replacement = authority.link(&r.alias).unwrap();
    assert!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.bind_peer(
                &s,
                &r,
                &peer_v2()
            ))
            .await
            .is_err()
    );
    assert_eq!(table_dump(&storage), before);
    drop(replacement);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_bind_close_and_duplicate_bind_races_arbitrate_durably() {
    for race_close in [false, true] {
        let (_temp, storage, s, r, f) = close_fixture().await;
        let data = storage.owner.data.lock().unwrap().clone().unwrap();
        let authority = storage.install_peer_authority(&data).unwrap();
        let link = authority.link(&r.alias).unwrap();
        link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
            .unwrap()
            .confirm()
            .unwrap();
        let (other, cs, cr) = (storage.clone(), s.clone(), r.clone());
        let bind = tokio::spawn(async move {
            other
                .transaction(owner(), Lane::Entities, move |u| {
                    u.bind_peer(&cs, &cr, &peer_v2())
                })
                .await
        });
        let (other, cs, cr) = (storage.clone(), s.clone(), r.clone());
        let competing = tokio::spawn(async move {
            other
                .transaction(owner(), Lane::Entities, move |u| {
                    if race_close {
                        u.close_peer(&cs, &cr, &f, 1).map(|_| ())
                    } else {
                        u.bind_peer(&cs, &cr, &peer_v2())
                    }
                })
                .await
        });
        let first = bind.await.unwrap();
        competing.await.unwrap().unwrap();
        let found = storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap();
        if race_close {
            assert!(found.is_empty());
            assert_eq!(
                storage
                    .transaction(owner(), Lane::Entities, |u| u.get_totals())
                    .await
                    .unwrap()
                    .runs,
                1
            );
        } else {
            first.unwrap();
            assert!(matches!(found.as_slice(), [PeerDiscovery::Bound(_)]));
        }
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn reservation_unknown_promotion_and_close_reopen_whole_state() {
    for promote in [true, false] {
        for fault in [
            CommitFault::CommittedUnknown,
            CommitFault::RolledBackUnknown,
        ] {
            let (temp, storage, s, r, f, control) = close_fixture_with_faults().await;
            let data = storage.owner.data.lock().unwrap().clone().unwrap();
            let authority = storage.install_peer_authority(&data).unwrap();
            let link = authority.link(&r.alias).unwrap();
            if promote {
                link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
                    .unwrap()
                    .confirm()
                    .unwrap();
            }
            let (cs, cr) = (s.clone(), r.clone());
            control.arm(fault).unwrap();
            assert!(
                storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        if promote {
                            u.bind_peer(&cs, &cr, &peer_v2())
                        } else {
                            u.close_peer(&cs, &cr, &f, 1).map(|_| ())
                        }
                    })
                    .await
                    .is_err()
            );
            drop(link);
            drop(authority);
            drop(data);
            storage.close().await.unwrap();
            drop(storage);
            let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
            let storage =
                SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
            let found = storage
                .read(owner())
                .await
                .unwrap()
                .read_peer_discovery()
                .await
                .unwrap();
            if fault == CommitFault::RolledBackUnknown {
                assert_eq!(found, vec![PeerDiscovery::Uncertain(r)]);
                assert_eq!(
                    storage
                        .transaction(owner(), Lane::Entities, |u| u.get_totals())
                        .await
                        .unwrap()
                        .runs,
                    0
                );
            } else if promote {
                assert!(matches!(found.as_slice(), [PeerDiscovery::Bound(_)]));
            } else {
                assert!(found.is_empty());
                assert_eq!(
                    storage
                        .transaction(owner(), Lane::Entities, |u| u.get_totals())
                        .await
                        .unwrap()
                        .runs,
                    1
                );
                assert!(
                    storage
                        .transaction(owner(), Lane::Entities, |u| u.get_lease("t"))
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            storage.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn reservation_dropped_waiter_keeps_admitted_commit_receipt() {
    let (_temp, data) = crate::sqlite::test_data();
    let (ready, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let armed = Arc::new(AtomicBool::new(false));
    let gate = armed.clone();
    let mut ready = Some(ready);
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_commit_probe: Some(Box::new(move |_| {
                if gate.swap(false, Ordering::SeqCst) {
                    ready.take().unwrap().send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                None
            })),
            ..tests::without_admission_expiry()
        },
    )
    .unwrap();
    let (_, s) = start(&storage).await;
    let l = peer_claim(&storage).await;
    let r = reservation(&s, &l);
    let (other, cs, cr) = (storage.clone(), s.clone(), r.clone());
    armed.store(true, Ordering::SeqCst);
    let pending = tokio::spawn(async move {
        other
            .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&cs, &cr))
            .await
    });
    entered.await.unwrap();
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    let (cs, cr) = (s.clone(), r.clone());
    assert_eq!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&cs, &cr))
            .await
            .unwrap(),
        ReservationOutcome::Existing
    );
    assert_eq!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap(),
        vec![PeerDiscovery::Uncertain(r)]
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_retired_key_and_attempt_cannot_be_reassigned() {
    let (_temp, storage, s, r, f) = close_fixture().await;
    let (cs, cr) = (s.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.close_peer(&cs, &cr, &f, 1)?;
            assert_eq!(u.reserve_peer(&cs, &cr)?, ReservationOutcome::Existing);
            Ok(())
        })
        .await
        .unwrap();
    let before = table_dump(&storage);
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = "later".into();
            task.status = orch_domain::TaskStatus::InProgress;
            let mut run = orch_core::test_support::make_run();
            run.id = "later-run".into();
            run.task_id = "later".into();
            run.agent_id = "later-agent".into();
            run.status = orch_domain::RunStatus::Running;
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(l) = u.claim_lease(
                &NewLease {
                    task: "later".into(),
                    agent: "later-agent".into(),
                    run: "later-run".into(),
                },
                0,
            )?
            else {
                panic!("held")
            };
            let mut wrong = r;
            wrong.lease = l;
            assert!(matches!(
                u.reserve_peer(&s, &wrong),
                Err(StoreError::StaleEpoch)
            ));
            // Roll back fixture additions too; compare every durable table below.
            Err::<(), _>(StoreError::StaleEpoch)
        })
        .await
        .unwrap_err();
    assert_eq!(table_dump(&storage), before);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_racing_reserves_return_created_once() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, s) = start(&storage).await;
    let l = peer_claim(&storage).await;
    let r = reservation(&s, &l);
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (other, cs, cr) = (storage.clone(), s.clone(), r.clone());
        jobs.spawn(async move {
            other
                .transaction(owner(), Lane::Entities, move |u| u.reserve_peer(&cs, &cr))
                .await
                .unwrap()
        });
    }
    let mut created = 0;
    let mut existing = 0;
    while let Some(answer) = jobs.join_next().await {
        match answer.unwrap() {
            ReservationOutcome::Created => created += 1,
            ReservationOutcome::Existing => existing += 1,
        }
    }
    assert_eq!((created, existing), (1, 7));
    assert_eq!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap(),
        vec![PeerDiscovery::Uncertain(r)]
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_lookup_retains_original_after_renewal_close_and_reopen() {
    let (temp, storage, s, r, f) = close_fixture().await;
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link(&r.alias).unwrap();
    link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    let (cs, cr) = (s.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.bind_peer(&cs, &cr, &peer_v2())
        })
        .await
        .unwrap();
    link.challenge(peer_request(&s, &r.lease, PeerAction::Renew))
        .unwrap()
        .confirm()
        .unwrap();
    let (cs, cr) = (s.clone(), r.clone());
    let renewed = storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.renew_restart_binding(&cs, &cr.lease, &peer_v2(), 300_000)
        })
        .await
        .unwrap();
    assert_ne!(renewed.expires_at, r.lease.expires_at);
    assert_eq!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap(),
        vec![PeerDiscovery::Bound(RestartBinding {
            lease: renewed.clone(),
            session: s.sequence,
            evidence: peer_v2(),
        })]
    );
    let snapshot = storage.read(owner()).await.unwrap();
    let original = snapshot
        .read_peer_reservation(&r.alias, &r.execution_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        original,
        PeerReservationRecord {
            reservation: r.clone(),
            state: PeerReservationState::Bound
        }
    );
    drop(snapshot);
    let (cs, cr, cf) = (s.clone(), r.clone(), f.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(
                u.get_peer_reservation(&cr.alias, &cr.execution_key)?
                    .unwrap()
                    .reservation,
                cr
            );
            assert!(matches!(
                u.close_peer(&cs, &cr, &cf, 300_001)?,
                ReservationClose::Settled(_)
            ));
            Ok(())
        })
        .await
        .unwrap();
    drop(link);
    drop(authority);
    drop(data);
    storage.close().await.unwrap();
    drop(storage);
    let data = DataDir::acquire(&temp.path().join("data"), &holder()).unwrap();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, current) = start(&storage).await;
    let found = storage
        .read(owner())
        .await
        .unwrap()
        .read_peer_reservation(&r.alias, &r.execution_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        found,
        PeerReservationRecord {
            reservation: r.clone(),
            state: PeerReservationState::Closed
        }
    );
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(
                u.close_peer(&current, &r, &f, 300_002)?,
                ReservationClose::AlreadyClosed
            );
            assert_eq!(u.get_totals()?.runs, 1);
            Ok(())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_authorized_close_preserves_already_cancelled_task() {
    let (_temp, storage, s, r, mut f) = close_fixture().await;
    let updated = storage
        .transaction(owner(), Lane::Entities, |u| {
            let old = u.get(EntityKind::Task, "t")?.unwrap();
            let Entity::Task(mut task) = old.entity else {
                panic!("task")
            };
            task.status = orch_domain::TaskStatus::Cancelled;
            u.update(Entity::Task(task), old.revision)
        })
        .await
        .unwrap();
    let Entity::Task(next) = updated.entity else {
        panic!("task")
    };
    f.task = Some(orch_core::store::finish::TaskFinish {
        next: *next,
        expected: updated.revision,
    });
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.close_peer(&s, &r, &f, 1)?,
                ReservationClose::Settled(_)
            ));
            let Entity::Task(task) = u.get(EntityKind::Task, "t")?.unwrap().entity else {
                panic!("task")
            };
            assert_eq!(task.status, orch_domain::TaskStatus::Cancelled);
            assert!(u.get_lease("t")?.is_none());
            Ok(())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_missing_coverage_refuses_without_poisoning_local_work() {
    let (_temp, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), tests::without_admission_expiry()).unwrap();
    let (_, s) = start(&storage).await;
    let l = peer_claim(&storage).await;
    let r = reservation(&s, &l);
    assert!(matches!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await,
        Err(StoreError::StaleEpoch)
    ));
    // An older/native preparing lease may legitimately lack discovery evidence.
    // Keep dialing refused, while allowing its owner to finish persisting it.
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(u.reserve_peer(&s, &r)?, ReservationOutcome::Created);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        storage
            .read(owner())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap()
            .len(),
        1
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn reservation_discovery_refuses_contradictory_attempt_without_writes() {
    let (_temp, storage, s, r) = reserved().await;
    let data = storage.owner.data.lock().unwrap().clone().unwrap();
    let authority = storage.install_peer_authority(&data).unwrap();
    let link = authority.link(&r.alias).unwrap();
    link.challenge(peer_request(&s, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    let (cs, cr) = (s.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.bind_peer(&cs, &cr, &peer_v2())
        })
        .await
        .unwrap();
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    fn rows(conn: &rusqlite::Connection) -> Vec<Vec<rusqlite::types::Value>> {
        let mut result = Vec::new();
        for table in ["peer_reservations", "restart_bindings", "leases"] {
            let mut statement = conn.prepare(&format!("SELECT * FROM {table}")).unwrap();
            let columns = statement.column_count();
            result.extend(
                statement
                    .query_map([], |row| {
                        (0..columns)
                            .map(|i| row.get(i))
                            .collect::<rusqlite::Result<Vec<_>>>()
                    })
                    .unwrap()
                    .map(|row| row.unwrap()),
            );
        }
        result
    }
    for (agent, run, key) in [
        (
            "different-agent",
            r.lease.run.as_str(),
            r.execution_key.as_str(),
        ),
        (
            r.lease.agent.as_str(),
            "different-run",
            r.execution_key.as_str(),
        ),
        ("different-agent", r.lease.run.as_str(), "different-key"),
        (r.lease.agent.as_str(), "different-run", "different-key"),
        ("different-agent", "different-run", "different-key"),
    ] {
        // Synthetic corruption: normal reservation ports cannot rewrite identity.
        conn.execute(
            "UPDATE peer_reservations SET agent_id=?1,run_id=?2,execution_key=?3",
            rusqlite::params![agent, run, key],
        )
        .unwrap();
        let before = rows(&conn);
        assert!(
            storage
                .read(owner())
                .await
                .unwrap()
                .read_peer_discovery()
                .await
                .is_err(),
            "accepted contradictory agent={agent}, run={run}, key={key}"
        );
        assert!(
            storage
                .transaction(owner(), Lane::Entities, |u| u.peer_discovery())
                .await
                .is_err()
        );
        assert_eq!(rows(&conn), before, "discovery must not repair stored rows");
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn terminal_close_requires_its_exact_outcome_and_burns_proof_on_refusal() {
    use orch_core::remote::RemoteOutcome;
    let (_temp, storage, session, r, mut finish) = close_fixture().await;
    let data = storage.synthetic_data().unwrap();
    let issuer = storage.install_peer_authority(&data).unwrap();
    let link = issuer.link(&r.alias).unwrap();
    let outcome = RemoteOutcome::Cancelled {
        reason: "exact terminal response".into(),
    };
    (finish.outcome, finish.result) = outcome.finish_fields(finish.outcome.finished_at.clone());
    link.challenge(peer_request(&session, &r.lease, PeerAction::Reserve))
        .unwrap()
        .confirm()
        .unwrap();
    let (current, original) = (session.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |unit| {
            unit.bind_peer(&current, &original, &peer_v2())
        })
        .await
        .unwrap();
    let apply = |proof: Arc<RemoteOutcome>, finish: orch_core::store::finish::RunFinish| {
        let (session, r) = (session.clone(), r.clone());
        storage.transaction(owner(), Lane::Entities, move |unit| {
            unit.close_peer_terminal(&session, &r, &peer_v2(), &proof, &finish, 1)
        })
    };
    link.challenge(peer_request(&session, &r.lease, PeerAction::Renew))
        .unwrap()
        .confirm()
        .unwrap();
    assert!(matches!(
        apply(Arc::new(outcome.clone()), finish.clone()).await,
        Err(StoreError::StaleEpoch)
    ));
    assert!(
        link.challenge(peer_request(&session, &r.lease, PeerAction::Terminal))
            .unwrap()
            .confirm()
            .is_err()
    );

    let confirm_terminal = || {
        link.challenge(peer_request(&session, &r.lease, PeerAction::Terminal))
            .unwrap()
            .confirm_terminal(outcome.clone())
            .unwrap()
    };
    let proof = confirm_terminal();
    let (current, lease) = (session.clone(), r.lease.clone());
    assert!(matches!(
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.renew_restart_binding(&current, &lease, &peer_v2(), 2)
            })
            .await,
        Err(StoreError::StaleEpoch)
    ));
    let mut incorrect = finish.clone();
    incorrect.outcome.error = Some("different terminal response".into());
    assert!(matches!(
        apply(proof.clone(), incorrect).await,
        Err(StoreError::StaleEpoch)
    ));
    assert!(matches!(
        apply(proof, finish.clone()).await,
        Err(StoreError::StaleEpoch)
    ));

    let proof = confirm_terminal();
    assert!(matches!(
        apply(proof, finish).await,
        Ok(ReservationClose::Settled(_))
    ));
    let view = storage.read(owner()).await.unwrap();
    assert!(matches!(
        view.read_peer_reservation(&r.alias, &r.execution_key).await.unwrap(),
        Some(row) if row.state == PeerReservationState::Closed && row.reservation == r
    ));
}

#[tokio::test]
async fn terminal_proof_instance_and_review_policy_are_fenced() {
    use orch_core::remote::RemoteOutcome;
    use orch_domain::TaskStatus;

    let (_temp, storage, session, r, mut finish) = close_fixture().await;
    let data = storage.synthetic_data().unwrap();
    let issuer = storage.install_peer_authority(&data).unwrap();
    let link = issuer.link(&r.alias).unwrap();
    // A result closes only a bound row, so bind before any Terminal proof.
    link.challenge(peer_request(&session, &r.lease, PeerAction::Reserve))
        .expect("challenge the original execution")
        .confirm()
        .expect("confirm the original execution");
    let (current, original) = (session.clone(), r.clone());
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.bind_peer(&current, &original, &peer_v2())
        })
        .await
        .expect("bind the original execution");
    let confirmation = |outcome| {
        link.challenge(peer_request(&session, &r.lease, PeerAction::Terminal))
            .unwrap()
            .confirm_terminal(outcome)
            .unwrap()
    };
    let succeeded = RemoteOutcome::Succeeded {
        summary: "same summary".into(),
        files_changed: vec![],
        branch: None,
        review_results: None,
        tokens: None,
    };
    let review = RemoteOutcome::ReviewFailed {
        summary: "same summary".into(),
        review_results: vec![],
    };
    let projected =
        |outcome: &RemoteOutcome| outcome.finish_fields(finish.outcome.finished_at.clone());
    assert_eq!(projected(&succeeded), projected(&review));
    (finish.outcome, finish.result) = projected(&succeeded);
    finish.remove_workspace = false;

    let current = confirmation(review.clone());
    let apply = |proof: Arc<RemoteOutcome>, finish: orch_core::store::finish::RunFinish| {
        let (session, r) = (session.clone(), r.clone());
        storage.transaction(owner(), Lane::Entities, move |unit| {
            unit.close_peer_terminal(&session, &r, &peer_v2(), &proof, &finish, 1)
        })
    };
    let mut review_finish = finish.clone();
    review_finish.task.as_mut().unwrap().next.status = TaskStatus::Review;
    assert!(matches!(
        apply(current.clone(), finish).await,
        Err(StoreError::StaleEpoch)
    ));
    assert!(matches!(
        apply(current, review_finish.clone()).await,
        Err(StoreError::StaleEpoch)
    ));

    let mut removing = review_finish.clone();
    removing.remove_workspace = true;
    assert!(matches!(
        apply(confirmation(review.clone()), removing).await,
        Err(StoreError::StaleEpoch)
    ));
    let previous = confirmation(succeeded);
    let current = confirmation(review);
    assert!(matches!(
        apply(previous, review_finish.clone()).await,
        Err(StoreError::StaleEpoch)
    ));
    // An equal outcome the authority never issued is not the confirmed proof.
    assert!(matches!(
        apply(Arc::new((*current).clone()), review_finish.clone()).await,
        Err(StoreError::StaleEpoch)
    ));
    assert!(matches!(
        apply(current.clone(), review_finish.clone()).await,
        Ok(ReservationClose::Settled(_))
    ));
    assert!(matches!(
        apply(current, review_finish).await,
        Err(StoreError::StaleEpoch)
    ));
    let view = storage.read(owner()).await.unwrap();
    let task = view
        .get(EntityKind::Task, &r.lease.task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(task.entity, Entity::Task(task) if task.status == TaskStatus::Review));
    assert!(view.read_pending_intents(0, 64).await.unwrap().is_empty());
}

#[tokio::test]
async fn registry_alias_runs_name_every_stored_association() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry())
        .expect("initialize the synthetic storage");
    storage
        .close()
        .await
        .expect("close before writing the fixture");
    {
        let db = crate::sqlite::open_connection(
            &data,
            crate::sqlite::ConnectionRole::Writer,
            crate::sqlite::Synchronous::Normal,
        )
        .expect("open the synthetic database for seeding");
        db.execute_batch(
            r#"INSERT INTO restart_sessions(sequence,identity,lineage)
             VALUES(1,'0123456789abcdef0123456789abcdef','lineage');
             INSERT INTO peer_reservations VALUES
                 ('project','u','a','u','lineage',1,100,1,'c','uncertain','key','uncertain'),
                 ('project','b','a','b','lineage',1,100,1,'c','bound','key','bound'),
                 ('project','c','a','c','lineage',1,100,1,'c','closed','key','closed'),
                 ('foreign','u','a','u','lineage',1,100,1,'c','other','key','uncertain');
             INSERT INTO restart_bindings VALUES
                 ('project','legacy','a','r1','lineage',1,100,1,
                  '{"kind":"peer","alias":"legacy",
                    "execution_key":"key","session":"session"}'),
                 ('project','stale','b','r2','lineage',1,100,1,
                  '{"kind":"peer_v2","controller_id":"c","alias":"stale",
                    "execution_key":"key","worker_task_id":"t",
                    "session":"w:0123456789abcdef0123456789abcdef"}'),
                 ('project','orphan','a','gone','lineage',1,100,1,
                  '{"kind":"peer","alias":"orphan",
                    "execution_key":"key","session":"session"}'),
                 ('foreign','foreign','a','r1','lineage',1,100,1,
                  '{"kind":"peer","alias":"foreign",
                    "execution_key":"key","session":"session"}');
             INSERT INTO leases
                 (project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at)
             VALUES ('project','legacy','r1','a','w',1,'lineage','active',1,1,200),
                    ('project','stale','r2','b','w',2,'lineage','active',1,1,200),
                    ('foreign','foreign','r1','a','w',1,'lineage','active',1,1,200),
                    ('project','held','r3','a@leased','w',1,'lineage','active',1,1,200);
             INSERT INTO runs(project_id,id,task_id,agent_id,status,revision) VALUES
                 ('project','c','c','a@closed','succeeded',1),
                 ('project','f1','f','a@ended','failed',1),
                 ('project','f2','f','a@ended','timed_out',1),
                 ('project','f3','f','a@ended','cancelled',1),
                 ('project','g1','g','a@unfinished','preparing',1),
                 ('project','g2','g','a@unfinished','running',1),
                 ('project','g3','g','a@unfinished','unheard_of',1),
                 ('project','r3','held','a@leased','succeeded',1),
                 ('project','imported','i','a@imported','succeeded',1),
                 ('project','other','o','a@ximported','failed',1),
                 ('project','local','l','imported','succeeded',1),
                 ('foreign','elsewhere','e','a@imported','succeeded',1);
             INSERT INTO runs(project_id,id,task_id,agent_id,agent_id_form,agent_id_sha256,
                 agent_id_bytes,status,revision) VALUES
                 ('hidden','long','h',printf('%064d',0),1,printf('%064d',0),65537,'succeeded',1);"#,
        )
        .expect("seed reservations and bindings without dispatch");
    }
    let storage = SqliteStorage::open(data, tests::without_admission_expiry())
        .expect("reopen the synthetic storage");
    let mut caller = owner();
    caller.project = "project".into();
    // Before the complete snapshot, "closed" and "stale" did not protect
    // their alias, and no run or lease of a remote agent did.
    // Open while a lease names the run, a reservation is not closed or its run
    // row is not in a final status; a binding alone holds nothing open.
    for (alias, expected) in [
        ("uncertain", &[("u", true)][..]),
        ("bound", &[("b", true)]),
        ("closed", &[("c", false)]),
        ("legacy", &[("r1", true)]),
        ("stale", &[("r2", true)]),
        ("leased", &[("r3", true)]),
        ("imported", &[("imported", false)]),
        ("ended", &[("f1", false), ("f2", false), ("f3", false)]),
        ("unfinished", &[("g1", true), ("g2", true), ("g3", true)]),
        ("orphan", &[("gone", false)]),
        ("other", &[]),
        ("foreign", &[]),
        ("never", &[]),
    ] {
        let found = storage
            .peer_alias_runs(caller.clone(), alias.into())
            .await
            .expect("read the alias history");
        let found: Vec<(&str, bool)> = found
            .iter()
            .map(|run| (run.run.as_str(), run.open))
            .collect();
        assert_eq!(found, expected, "{alias}");
    }
    // A run whose agent cannot be read back counts against every alias.
    let mut hidden = caller.clone();
    hidden.project = "hidden".into();
    assert_eq!(
        storage
            .peer_alias_runs(hidden, "never".into())
            .await
            .expect("read the alias history"),
        [orch_core::store::leases::restart::AliasRun {
            run: "long".into(),
            open: false
        }]
    );
    caller.principal = store::Principal::Worker {
        identity: "worker".into(),
    };
    assert!(matches!(
        storage.peer_alias_runs(caller, "legacy".into()).await,
        Err(StoreError::Unrepresentable)
    ));
    storage.close().await.expect("close the synthetic storage");
}

#[tokio::test]
async fn registry_alias_runs_refuse_a_damaged_association() {
    for damage in [
        r#"INSERT INTO restart_bindings VALUES
               ('project','t','a','r','lineage',1,100,1,'{"kind":"peer"}');"#,
        "INSERT INTO peer_reservations VALUES
             ('project','t','a','r','another-lineage',1,100,1,'c','w1','key','closed');",
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), tests::without_admission_expiry())
            .expect("initialize the synthetic storage");
        storage.close().await.expect("close before seeding");
        {
            let db = crate::sqlite::open_connection(
                &data,
                crate::sqlite::ConnectionRole::Writer,
                crate::sqlite::Synchronous::Normal,
            )
            .expect("open the synthetic database for seeding");
            db.execute_batch(
                "INSERT INTO restart_sessions(sequence,identity,lineage)
                 VALUES(1,'0123456789abcdef0123456789abcdef','lineage');",
            )
            .expect("seed a session");
            db.execute_batch(damage).expect("seed the damaged row");
        }
        let storage = SqliteStorage::open(data, tests::without_admission_expiry())
            .expect("reopen the synthetic storage");
        let mut caller = owner();
        caller.project = "project".into();
        // Also for an alias the damaged row does not name.
        assert!(
            storage
                .peer_alias_runs(caller, "elsewhere".into())
                .await
                .is_err(),
            "{damage}"
        );
        storage.close().await.expect("close the synthetic storage");
    }
}
