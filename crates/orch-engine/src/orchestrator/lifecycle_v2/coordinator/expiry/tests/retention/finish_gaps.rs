use super::*;
use crate::container::{diagnostic_fixture, finish_spool::port::FinishTraversal};
use crate::orchestrator::lifecycle_v2::{
    coordinator::{FinishGate, replay},
    finish::{
        disposal_test_spool as spool,
        owner::{Disposition, Owner},
        tests::seed_for,
    },
};

fn collector(lines: u64) -> Collector {
    let mut collector = Collector::default();
    push(&mut collector, 1..=lines);
    collector
}

fn owner(claim: &Claimed, spool: Arc<dyn FinishSpool>) -> Arc<Owner> {
    Owner::new(
        claim.storage.clone(),
        spool,
        caller(),
        claim.record.lineage.clone(),
    )
}

async fn finish_after_fault(backend: Backend, lines: u64, fault: Fault, closure: bool) -> Stored {
    let claim = claimed(backend).await;
    let mut record = claim.record.clone();
    record.policy.remove_workspace = false;
    if closure {
        // A finish cannot set a run back to Running. The shared closure can
        // still retire the exact lease and account for its collector.
        record.outcome.status = RunStatus::Running;
    }
    let fixture = diagnostic_fixture::Fixture::new("memory").await;
    let spool = spool(&fixture).await;
    let owner = owner(&claim, spool.clone());
    claim.storage.arm(0, fault);
    let answer = owner.submit_collected(record, collector(lines)).await;
    owner.shutdown().await.expect("join the finish owner");
    drop(owner);
    let stored = claim.reopened().await;
    assert_eq!(
        answer,
        Ok(if closure {
            Disposition::Closed
        } else {
            Disposition::Committed
        }),
        "{backend:?}"
    );
    assert_eq!(stored.leases, 0, "{backend:?}");
    assert_eq!(
        spool
            .traverse(&FinishTraversal::default())
            .await
            .expect("inspect the finish spool")
            .pending,
        0
    );
    stored
}

#[tokio::test]
async fn t16_small_unconfirmed_finish_keeps_rows_without_a_gap() {
    for backend in STORES {
        let stored = finish_after_fault(backend, 3, Fault::LostReply, false).await;
        assert_lines(&stored, 1, 3);
    }
}

#[tokio::test]
async fn t16_full_unconfirmed_finish_keeps_only_the_stored_gap() {
    for backend in STORES {
        let stored = finish_after_fault(backend, 300, Fault::LostReply, false).await;
        assert_lines(&stored, 45, 300);
    }
}

#[tokio::test]
async fn t16_replay_settles_the_uncut_record_and_the_record_after_it() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let mut record = claim.record.clone();
        record.policy.remove_workspace = false;
        claim.storage.arm(0, Fault::LostReply);
        assert!(
            collector(300)
                .drain(claim.storage.as_ref(), caller(), &mut record)
                .await
        );
        assert_eq!(record.event_gaps, [(0, 300)]);
        let later = seed_for(
            claim.storage.as_ref(),
            &caller().project,
            "r2",
            "t2",
            "second-agent",
        )
        .await;
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let spool = spool(&fixture).await;
        spool.persist(record).await.unwrap();
        spool.persist(later).await.unwrap();
        let owner = owner(&claim, spool.clone());
        let report = owner.recover().await;
        owner.shutdown().await.unwrap();
        drop(owner);
        let stored = claim.reopened().await;
        report.unwrap();
        assert_lines(&stored, 45, 300);
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_eq!(
            spool
                .traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
    }
}

#[tokio::test]
async fn t16_sqlite_finish_preserves_interior_coverage_across_inventory_pages() {
    assert_paged_finish_coverage(false).await;
}

#[tokio::test]
async fn t16_sqlite_replay_preserves_interior_coverage_across_inventory_pages() {
    assert_paged_finish_coverage(true).await;
}

async fn assert_paged_finish_coverage(replay_record: bool) {
    let claim = claimed(Backend::Port).await;
    let mut record = claim.record.clone();
    record.policy.remove_workspace = false;
    record.last_event_number = Some(268);
    record.event_gaps = vec![(1, 266)]; // Offer loss for sequences 2 through 267.
    let expected_status = record.outcome.status;

    // The first inventory page inside the offer is exactly 256 rows (3..=258).
    // A hole at 259 separates it from the first row of page two, at 260.
    // The two prior gaps (261..=262 and 265..=266) are strictly inside the offer.
    let original_rows: Vec<_> = [1]
        .into_iter()
        .chain(3..=258)
        .chain([260, 264, 268])
        .map(|seq| SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: "2025-01-01T00:00:00.000Z".into(),
                event_type: RunEventType::AgentOutput,
                data: serde_json::json!(mark(seq)),
            },
        })
        .collect();
    let rows = original_rows.clone();
    let lease = claim.lease.clone();
    claim
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.append_events("r1", &lease.lineage, lease.epoch, &rows)?;
            unit.record_event_gap("r1", 260, 2)?;
            unit.record_event_gap("r1", 264, 2)
        })
        .await
        .expect("seed SQLite with stored events and prior gaps");

    let fixture = diagnostic_fixture::Fixture::new("memory").await;
    let spool = spool(&fixture).await;
    let owner = owner(&claim, spool.clone());
    if replay_record {
        spool
            .persist(record)
            .await
            .expect("spool the paged finish for replay");
        let gate = FinishGate::for_test().await;
        within("replay the paged finish", replay(&owner, gate))
            .await
            .expect("replay the paged finish");
    } else {
        assert_eq!(
            within("submit the paged finish", owner.submit(record)).await,
            Ok(Disposition::Committed)
        );
    }
    within("join the finish owner", owner.shutdown())
        .await
        .expect("join the finish owner");
    drop(owner);
    assert_eq!(
        within(
            "inspect the finish spool",
            spool.traverse(&FinishTraversal::default())
        )
        .await
        .expect("inspect the finish spool")
        .pending,
        0
    );

    let stored = within("reopen the finished SQLite run", claim.reopened()).await;
    assert_eq!(stored.status, expected_status);
    assert_eq!(stored.leases, 0);
    assert_eq!(stored.events, original_rows);
    let (_, gaps) = numbers(&stored);
    let coverage_error = |gaps: &[(u64, u64)]| {
        let mut counts = [0; 269];
        for row in &stored.events {
            counts[row.seq as usize] += 1;
        }
        for &(after, dropped) in gaps {
            for seq in (after + 1)..=(after + dropped) {
                counts[seq as usize] += 1;
            }
        }
        counts
            .into_iter()
            .enumerate()
            .skip(1)
            .find(|&(_, count)| count != 1)
    };
    assert_eq!(coverage_error(&gaps), None, "sequence and coverage count");
    assert_eq!(
        gaps,
        [(1, 1), (258, 1), (260, 2), (262, 1), (264, 2), (266, 1)]
    );

    // Negative control: ending inventory after page one would count 260
    // as missing as well as stored.
    let mut first_page_only = gaps;
    first_page_only[1] = (258, 2);
    assert_eq!(coverage_error(&first_page_only), Some((260, 2)));
}

#[tokio::test]
async fn t16_unconfirmed_closure_keeps_rows_and_releases_the_lease() {
    for backend in STORES {
        let stored = finish_after_fault(backend, 300, Fault::LostReply, true).await;
        assert_lines(&stored, 45, 300);

        let claim = claimed(backend).await;
        claim
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Run, "r1")?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    panic!("expected a run");
                };
                run.status = RunStatus::Succeeded;
                run.finished_at = Some("2026-01-01T00:00:00.000Z".into());
                unit.update(Entity::Run(run), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let mut refused = claim.record.clone();
        // Invalid finish evidence forces the shared closure even though the
        // run is already terminal and still holds its exact lease.
        refused.policy.attempt += 1;
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let owner = owner(&claim, spool(&fixture).await);
        claim.storage.arm(0, Fault::LostReply);
        assert_eq!(
            owner.submit_collected(refused, collector(300)).await,
            Ok(Disposition::Closed),
            "{backend:?}"
        );
        owner.shutdown().await.unwrap();
        drop(owner);
        let stored = claim.reopened().await;
        assert_eq!(stored.status, RunStatus::Succeeded, "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_lines(&stored, 45, 300);
    }
}

#[tokio::test]
async fn t16_refused_flush_keeps_the_gap_for_unwritten_rows() {
    for backend in STORES {
        let stored = finish_after_fault(backend, 3, Fault::Stale, false).await;
        assert_eq!(numbers(&stored), (vec![], vec![(0, 3)]), "{backend:?}");
    }
}

#[tokio::test]
async fn t16_inventory_failure_keeps_the_record_and_retries_before_submitting() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let spool = spool(&fixture).await;
        let owner = owner(&claim, spool.clone());
        let mut record = claim.record.clone();
        record.policy.remove_workspace = false;
        record.last_event_number = Some(3);
        record.event_gaps = vec![(0, 3)];
        spool.persist(record.clone()).await.unwrap();
        let (observed, resume) = claim.storage.hold_read();
        claim.storage.read_fault.store(true, Ordering::SeqCst);
        let mut recovery = Box::pin(owner.recover());
        tokio::select! {
            observed = within("the inventory retry read", observed) => observed.unwrap(),
            result = &mut recovery => panic!("recovery ended before retrying inventory: {result:?}"),
        }
        assert_eq!(
            claim.storage.writes.load(Ordering::SeqCst),
            0,
            "{backend:?}"
        );
        assert!(spool.select_exact(record).await.unwrap().is_some());
        resume.send(()).unwrap();
        within("the inventory retry", recovery).await.unwrap();
        owner.shutdown().await.unwrap();
        drop(owner);
        let stored = claim.reopened().await;
        assert_eq!(numbers(&stored), (vec![], vec![(0, 3)]), "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_eq!(
            spool
                .traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
    }
}

#[tokio::test]
async fn t16_gap_free_entry_refuses_gaps_and_skips_inventory() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let owner = owner(&claim, spool(&fixture).await);
        let mut record = claim.record.clone();
        record.policy.remove_workspace = false;
        record.last_event_number = Some(3);
        record.event_gaps = vec![(0, 3)];
        assert_eq!(
            owner.submit_gap_free(record.clone()).await,
            Err(Failure::Invalid)
        );
        assert_eq!(claim.storage.writes.load(Ordering::SeqCst), 0);
        record.event_gaps.clear();
        assert_eq!(
            owner.submit_gap_free(record).await,
            Ok(Disposition::Committed)
        );
        assert_eq!(claim.storage.reads.load(Ordering::SeqCst), 0, "{backend:?}");
        owner.shutdown().await.unwrap();
        drop(owner);
        let stored = claim.reopened().await;
        assert_eq!(numbers(&stored), (vec![], vec![]), "{backend:?}");
        assert_eq!(stored.leases, 0, "{backend:?}");
    }
}

#[tokio::test]
async fn t16_same_run_settlement_waits_for_the_collected_finish() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let spool = spool(&fixture).await;
        let owner = owner(&claim, spool.clone());
        let serial = Arc::new(tokio::sync::Mutex::new(()));
        let gate = Arc::new(FinishGate(serial.clone().lock_owned().await));
        let mut record = claim.record.clone();
        record.policy.remove_workspace = false;
        let expected_status = record.outcome.status;
        let batch = collector(300);
        let retained = batch.share();
        let (observed, resume) = claim.storage.hold_read();
        claim.storage.arm(0, Fault::LostReply);
        let mut finish = Box::pin(owner.submit_collected_gated(record, batch, &gate));
        tokio::select! {
            observed = within("the collected finish inventory", observed) => observed.unwrap(),
            result = &mut finish => panic!("finish ended before reading inventory: {result:?}"),
        }
        // Only the worker should keep the gate while the inventory is held.
        drop(finish);
        drop(gate);
        let mut second_gate = Box::pin(serial.lock());
        assert!(futures::poll!(&mut second_gate).is_pending(), "{backend:?}");
        assert_eq!(
            claim.storage.writes.load(Ordering::SeqCst),
            1,
            "{backend:?}"
        );
        resume.send(()).unwrap();
        let second = async {
            let _gate = second_gate.await;
            claim.settle(&retained).await
        };
        assert!(matches!(
            within("second settlement", second).await,
            Err(StoreError::StaleEpoch)
        ));
        let report = within("join the collected finish", owner.shutdown())
            .await
            .expect("join the finish owner");
        assert_eq!(report.last_error, None, "{backend:?}");
        assert_eq!(report.removed, 1, "{backend:?}");
        drop(owner);
        let stored = within("reopen the finished run", claim.reopened()).await;
        assert_eq!(stored.status, expected_status, "{backend:?}");
        assert_lines(&stored, 45, 300);
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_eq!(
            within(
                "inspect the finish spool",
                spool.traverse(&FinishTraversal::default())
            )
            .await
            .expect("inspect the finish spool")
            .pending,
            0,
            "{backend:?}"
        );
    }
}

#[tokio::test]
async fn t16_dropped_replay_waiter_leaves_the_gate_with_recovery() {
    for backend in STORES {
        let claim = claimed(backend).await;
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let spool = spool(&fixture).await;
        let owner = owner(&claim, spool.clone());
        let serial = Arc::new(tokio::sync::Mutex::new(()));
        let gate = FinishGate(serial.clone().lock_owned().await);
        let mut record = claim.record.clone();
        record.policy.remove_workspace = false;
        let batch = collector(300);
        let retained = batch.share();
        claim.storage.arm(0, Fault::LostReply);
        assert!(
            batch
                .drain(claim.storage.as_ref(), caller(), &mut record)
                .await
        );
        spool.persist(record).await.unwrap();
        let (observed, resume) = claim.storage.hold_read();
        let mut replay = Box::pin(replay(&owner, gate));
        tokio::select! {
            observed = within("the replay inventory", observed) => observed.unwrap(),
            result = &mut replay => panic!("replay ended before reading inventory: {result:?}"),
        }
        drop(replay);
        let mut second_gate = Box::pin(serial.lock());
        assert!(futures::poll!(&mut second_gate).is_pending(), "{backend:?}");
        assert_eq!(
            claim.storage.writes.load(Ordering::SeqCst),
            1,
            "{backend:?}"
        );
        resume.send(()).unwrap();
        let second = async {
            let _gate = second_gate.await;
            claim.settle(&retained).await
        };
        assert!(matches!(
            within("second settlement", second).await,
            Err(StoreError::StaleEpoch)
        ));
        owner.shutdown().await.unwrap();
        drop(owner);
        let stored = claim.reopened().await;
        assert_lines(&stored, 45, 300);
        assert_eq!(stored.leases, 0, "{backend:?}");
        assert_eq!(
            spool
                .traverse(&FinishTraversal::default())
                .await
                .unwrap()
                .pending,
            0
        );
    }
}
