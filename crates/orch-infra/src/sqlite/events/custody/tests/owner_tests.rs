//! The custody owner on the real producer, writer and storage.

use super::super::owner::{CustodyClaim, CustodyOwner};
use super::composed::writer_of;
use super::*;
use crate::sqlite::{CustodyRefused, ProducerHeld, WriteReceipt};
use orch_core::store::events::EventGap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;

async fn owned(
    fx: &Fixture,
    storage: &SqliteStorage,
    options: EventProducerOptions,
) -> (CustodyOwner, WriterHandle) {
    let writer = writer_of(storage, fx).await;
    let owner = CustodyOwner::new(storage.clone(), writer.clone(), options).unwrap();
    (owner, writer)
}

fn claim_of(owner: &CustodyOwner, fx: &Fixture, high: u64) -> CustodyClaim {
    owner
        .claim(&fx.claim.caller, &fx.claim.lease, high)
        .unwrap()
}

/// The second seeded lease of project `p`.
fn other_lease(fx: &Fixture) -> Lease {
    let mut lease = fx.claim.lease.clone();
    lease.task = "other-task".into();
    lease.agent = "other-task".into();
    lease.run = "other-run".into();
    lease.epoch = 3;
    lease
}

fn next_rows(claim: &mut CustodyClaim, count: usize) -> Vec<SequencedEvent> {
    (0..count)
        .map(|_| numbered(claim.number().unwrap(), output()))
        .collect()
}

/// Occupies the writer until the returned sender is used or dropped.
fn hold(writer: &WriterHandle) -> (mpsc::SyncSender<()>, WriteReceipt<()>) {
    let (entered, running) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel::<()>(1);
    let receipt = writer
        .submit(Lane::Entities, None, move |_| {
            entered.send(()).unwrap();
            let _ = released.recv_timeout(WATCHDOG);
            Ok(())
        })
        .unwrap();
    running.recv_timeout(WATCHDOG).unwrap();
    (release, receipt)
}

fn soon() -> std::time::Instant {
    std::time::Instant::now() + WATCHDOG
}

async fn until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(WATCHDOG, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the state was never reached");
}

async fn settled(claim: &mut CustodyClaim) -> orch_core::store::Result<()> {
    tokio::time::timeout(WATCHDOG, claim.settled())
        .await
        .expect("settlement stopped making progress")
}

/// Whether the wait is still pending after a moment. The wait is then dropped.
async fn still_waiting(claim: &mut CustodyClaim) -> bool {
    tokio::time::timeout(Duration::from_millis(100), claim.settled())
        .await
        .is_err()
}

fn refused_once(claim: &CustodyClaim) -> bool {
    matches!(
        claim.state.lock().unwrap().pending.front(),
        Some(Piece::Offer(_, true))
    )
}

#[tokio::test]
async fn claims_and_numbers_racing_the_cutoff_are_captured_or_refused() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the synthetic storage");
    let owner = storage.custody_owner().expect("get the owner");
    let mut original = claim_of(owner, &fx, 0);
    let other = other_lease(&fx);
    let ready = std::sync::Barrier::new(3);
    let (given, number, registration) = std::thread::scope(|scope| {
        let number = scope.spawn(|| {
            ready.wait();
            original.number()
        });
        let registration = scope.spawn(|| {
            ready.wait();
            owner
                .claim(&fx.claim.caller, &other, 0)
                .map(|mut claim| claim.number())
        });
        ready.wait();
        (
            owner.cutoff(&[], &mut Default::default()),
            number.join().expect("join the numbering thread"),
            registration.join().expect("join the registration thread"),
        )
    });
    let captured = |run: &str| {
        given.iter().find(|claim| claim.run == run).map(|claim| {
            assert_eq!(claim.project, fx.claim.caller.project);
            assert_eq!(claim.span.first, 1);
            claim.span.last
        })
    };
    assert_eq!(captured(&fx.claim.lease.run), number);
    assert_eq!(captured(&other.run), registration.ok().flatten());
    assert!(original.number().is_none());
    let mut never_registered = fx.claim.caller.clone();
    never_registered.project = "q".into();
    assert!(
        owner.claim(&never_registered, &fx.claim.lease, 0).is_err(),
        "a claim cannot enter after the cutoff"
    );
    let beyond = number.unwrap_or(0) + 1;
    let refused = original
        .rows(vec![numbered(beyond, output())])
        .expect_err("rows beyond the cutoff are refused");
    assert_eq!(refused.rows[0].seq, beyond);
    assert!(
        original
            .lost(EventGap {
                after_seq: beyond - 1,
                dropped: 1
            })
            .is_err(),
        "loss beyond the cutoff is refused"
    );
    let report = owner.stop(fx.data.clone(), &[], soon(), soon(), None).await;
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
}

/// Commit the prefix through the real producer before removing synthetic rows.
async fn stop_after_pruning(removed: u64, missing_suffix: bool) {
    use super::super::stop::recover_stop_record;
    use super::stopping::{ranges, record_bytes};

    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open synthetic storage");
    let (owner, writer) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    let rows = next_rows(&mut claim, 3);
    claim.rows(rows).expect("submit the contiguous prefix");
    settled(&mut claim)
        .await
        .expect("receive the commit answer");
    assert_eq!(fx.coverage(), (vec![1, 2, 3], vec![]));
    writer
        .submit(Lane::Entities, None, move |tx| {
            tx.execute(
                "DELETE FROM run_events WHERE project_id='p' AND run_id='run' AND seq<=?1",
                [i64::try_from(removed).expect("the synthetic sequence fits SQLite")],
            )?;
            Ok(())
        })
        .expect("queue synthetic pruning")
        .wait()
        .expect("commit synthetic pruning");
    if missing_suffix {
        assert_eq!(claim.number(), Some(4));
        assert_eq!(claim.number(), Some(5));
    }
    drop(claim);

    let report = owner.stop(fx.data.clone(), &[], soon(), soon(), None).await;
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
    let expected: &[(&str, &str, u64, u64)] = if missing_suffix {
        &[("p", "run", 4, 5)]
    } else {
        &[]
    };
    assert_eq!(ranges(&report.recorded), expected);
    assert_eq!(record_bytes(&fx).is_some(), missing_suffix);
    let recovered = recover_stop_record(&fx.data).expect("recover the stopped fixture");
    assert_eq!(recovered.written, usize::from(missing_suffix));
    assert_eq!(
        fx.coverage(),
        (
            ((removed as i64 + 1)..=3).collect(),
            if missing_suffix { vec![(3, 2)] } else { vec![] },
        )
    );
    assert_eq!(
        recover_stop_record(&fx.data)
            .expect("repeat recovery")
            .written,
        0
    );
}

#[tokio::test]
async fn stop_excludes_a_fully_pruned_confirmed_prefix() {
    stop_after_pruning(3, false).await;
}

#[tokio::test]
async fn stop_excludes_a_partially_pruned_confirmed_prefix() {
    stop_after_pruning(1, false).await;
}

#[tokio::test]
async fn stop_keeps_a_missing_suffix_of_a_partially_pruned_run() {
    stop_after_pruning(1, true).await;
}

async fn admitted_prune_during_stop(confirm_late: bool) {
    use super::super::stop::recover_stop_record;
    use super::stopping::ranges;
    use crate::data_dir::stop_record::StopRange;
    use crate::sqlite::EventPruneAdmission;
    use orch_core::store::Entity;
    use std::task::Poll;

    const CUTOFF: i64 = 1_767_225_600_000; // 2026-01-01 UTC
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the synthetic storage");
    let caller = &fx.claim.caller;
    let run = serde_json::from_value(serde_json::json!({
        "id":"run", "task_id":"task", "agent_id":"task", "attempt":1,
        "status":"succeeded", "started_at":"2025-01-01T00:00:00Z",
        "finished_at":"2025-01-02T00:00:00Z",
        "workspace_path":"/synthetic", "prompt":"synthetic"
    }))
    .expect("an old terminal run");
    storage
        .transaction(
            caller.clone(),
            orch_core::store::Lane::Entities,
            move |unit| {
                unit.create(Entity::Run(Box::new(run)))?;
                Ok(())
            },
        )
        .await
        .expect("seed a run eligible for retention");
    let writer = writer_of(&storage, &fx).await;
    let owner = storage.custody_owner().expect("get the registered owner");
    let mut claim = claim_of(owner, &fx, 0);
    let first = next_rows(&mut claim, 2);
    claim.rows(first).expect("submit rows 1 and 2");
    settled(&mut claim).await.expect("confirm rows 1 and 2");
    assert_eq!(claim.number(), Some(3));
    claim
        .lost(EventGap {
            after_seq: 2,
            dropped: 1,
        })
        .expect("lose 3");
    settled(&mut claim).await.expect("confirm gap 3");
    {
        let preview = storage
            .begin_event_prune(caller.clone())
            .expect("preview confirmed rows");
        let (runs, events, _) = preview
            .run_at(CUTOFF, Some(90), None, None, true)
            .await
            .expect("two confirmed rows are eligible");
        assert_eq!((runs, events), (1, 2));
    }
    writer
        .submit(Lane::Entities, None, |tx| {
            tx.execute(
                "DELETE FROM run_events WHERE project_id='p' AND run_id='run' AND seq=1",
                [],
            )?;
            Ok(())
        })
        .expect("queue partial prefix removal")
        .wait()
        .expect("commit partial prefix removal");
    assert_eq!(fx.coverage(), (vec![2], vec![(2, 1)]));

    let fourth = next_rows(&mut claim, 1);
    claim
        .state
        .lock()
        .expect("lock the inventory")
        .collect(
            &Envelope::for_producer(&EventProducerOptions::default()),
            fourth,
        )
        .expect("hand over just row 4");
    owner.submit_fragment_for_test(&claim);
    let tails = if confirm_late {
        // With 5 in the tail, applying the answer for 4 fully covers the live
        // inventory. The capture must still pin row 4 for its own final read.
        vec![StopRange {
            project: "p".into(),
            run: "run".into(),
            first: 5,
            last: 5,
        }]
    } else {
        assert_eq!(claim.number(), Some(5));
        Vec::new()
    };
    until(|| fx.coverage().0 == [2, 4]).await;
    assert_eq!(
        claim
            .state
            .lock()
            .expect("lock the inventory")
            .covered_through,
        3
    );
    let preview = storage
        .begin_event_prune(caller.clone())
        .expect("preview open custody");
    let (runs, events, _) = preview
        .run_at(CUTOFF, Some(90), None, None, true)
        .await
        .expect("preview skips the open claim");
    assert_eq!((runs, events), (0, 0));

    let (release_writer, held_writer) = hold(&writer);
    let pass = storage
        .begin_event_prune(caller.clone())
        .expect("begin a real pass");
    let (submitted, release_receipt) = pass.hold_next_receipt();
    let prune = tokio::spawn(pass.run_at(CUTOFF, Some(90), None, None, false));
    tokio::time::timeout(WATCHDOG, submitted)
        .await
        .expect("prune reaches the writer before the watchdog")
        .expect("the eligible batch was admitted");

    storage.seal_event_prune(&caller.project);
    let mut stopping = std::pin::pin!(owner.stop(fx.data.clone(), &tails, soon(), soon(), None));
    assert!(matches!(
        poll_fn(|cx| Poll::Ready(stopping.as_mut().poll(cx))).await,
        Poll::Pending
    ));
    assert_eq!(
        claim.number(),
        None,
        "Stop captured before the admitted prune can run"
    );
    if confirm_late {
        tokio::time::timeout(
            WATCHDOG,
            poll_fn(|cx| {
                claim
                    .state
                    .lock()
                    .expect("lock the inventory")
                    .poll_receipt(cx)
            }),
        )
        .await
        .expect("apply the real commit answer after capture");
        assert_eq!(
            claim
                .state
                .lock()
                .expect("lock the inventory")
                .covered_through,
            4
        );
    }
    release_writer
        .send(())
        .expect("let the admitted prune execute");
    held_writer.wait().expect("the blocking transaction ends");
    release_receipt
        .send(())
        .expect("collect the admitted prune receipt");
    let interrupted = tokio::time::timeout(WATCHDOG, prune)
        .await
        .expect("the admitted batch settles before the watchdog")
        .expect("join the prune pass")
        .expect_err("the sealed pass admits no further work");
    assert!(EventPruneAdmission::is_interruption(&interrupted));
    let report = stopping.await;
    assert!(report.closed && report.unrecorded.is_empty(), "{report:?}");
    assert_eq!(ranges(&report.recorded), [("p", "run", 5, 5)]);
    assert_eq!(fx.coverage(), (vec![2, 4], vec![(2, 1)]));

    let recovered = recover_stop_record(&fx.data).expect("recover after Stop");
    assert_eq!((recovered.written, recovered.retired), (1, true));
    assert_eq!(fx.coverage(), (vec![2, 4], vec![(2, 1), (4, 1)]));
    let again = recover_stop_record(&fx.data).expect("recover after a second reopen");
    assert_eq!(again.written, 0);
    assert_eq!(fx.coverage(), (vec![2, 4], vec![(2, 1), (4, 1)]));

    let reopened = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("reopen with a fresh custody registry");
    let pass = reopened
        .begin_event_prune(caller.clone())
        .expect("begin the next pass");
    let (runs, events, _) = pass
        .run_at(CUTOFF, Some(90), None, None, false)
        .await
        .expect("prune the two rows after Stop");
    assert_eq!((runs, events), (1, 2));
    assert_eq!(fx.coverage(), (vec![], vec![(2, 1), (4, 1)]));
    reopened.close().await.expect("close reopened storage");
}

#[tokio::test]
async fn stop_protects_an_unanswered_commit_from_admitted_prune() {
    admitted_prune_during_stop(false).await;
}

#[tokio::test]
async fn stop_protects_a_captured_span_when_confirmation_arrives_late() {
    admitted_prune_during_stop(true).await;
}

#[tokio::test]
async fn stop_merges_overlapping_tails_and_names_unknown_or_invalid_runs() {
    use super::super::stop::recover_stop_record;
    use super::stopping::ranges;
    use crate::data_dir::stop_record::StopRange;

    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open synthetic storage");
    let (owner, _) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    let rows = next_rows(&mut claim, 2);
    claim.rows(rows).expect("submit the confirmed prefix");
    settled(&mut claim)
        .await
        .expect("receive the commit answer");
    assert_eq!(claim.number(), Some(3));
    assert_eq!(claim.number(), Some(4));
    drop(claim);

    let range = |run: &str, first, last| StopRange {
        project: "p".into(),
        run: run.into(),
        first,
        last,
    };
    // The other seeded run has no admitted inventory in this owner.
    let tails = [
        range("run", 4, 6),
        range("run", 2, 5),
        range("run", 5, 6),
        range("run", 8, 8),
        range("other-run", 1, 2),
        range("run", MAX_STORED, u64::MAX),
    ];
    for _ in 0..2 {
        let report = owner
            .stop(fx.data.clone(), &tails, soon(), soon(), None)
            .await;
        assert!(report.closed, "{report:?}");
        assert_eq!(
            report.unrecorded,
            [("p".into(), "other-run".into()), ("p".into(), "run".into())].into()
        );
        assert_eq!(
            ranges(&report.recorded),
            [("p", "run", 3, 6), ("p", "run", 8, 8)]
        );
    }
    let recovered = recover_stop_record(&fx.data).expect("recover the merged ranges");
    assert_eq!(recovered.written, 2);
    assert_eq!(fx.coverage(), (vec![1, 2], vec![(2, 4), (7, 1)]));
    assert_eq!(
        recover_stop_record(&fx.data)
            .expect("repeat recovery")
            .written,
        0
    );
    assert_eq!(fx.coverage(), (vec![1, 2], vec![(2, 4), (7, 1)]));
}

#[tokio::test]
async fn repeated_stop_accounts_for_a_dropped_claim_after_the_writer_ends() {
    use super::super::stop::recover_stop_record;
    use super::stopping::{SHORT, ranges};

    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default())
        .expect("open the synthetic storage");
    let (owner, writer) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    assert_eq!(claim.number(), Some(1));
    drop(claim);
    let (release, receipt) = hold(&writer);

    let now = std::time::Instant::now();
    let first = owner
        .stop(fx.data.clone(), &[], now, now + SHORT, None)
        .await;
    assert!(!first.closed);
    assert!(first.recorded.is_empty());
    assert_eq!(
        first.unrecorded,
        [(fx.claim.caller.project.clone(), fx.claim.lease.run.clone())].into()
    );

    release.send(()).expect("release the held writer");
    tokio::task::spawn_blocking(|| receipt.wait())
        .await
        .expect("join the writer receipt")
        .expect("the held writer finishes");
    let second = owner.stop(fx.data.clone(), &[], soon(), soon(), None).await;
    assert!(second.closed && second.unrecorded.is_empty(), "{second:?}");
    assert_eq!(ranges(&second.recorded), [("p", "run", 1, 1)]);
    let third = owner.stop(fx.data.clone(), &[], soon(), soon(), None).await;
    assert!(third.closed && third.unrecorded.is_empty(), "{third:?}");
    let recovered = recover_stop_record(&fx.data).expect("recover the publication");
    assert_eq!((recovered.written, recovered.retired), (1, true));
    let again = recover_stop_record(&fx.data).expect("repeat recovery");
    assert_eq!(again.written, 0);
    assert_eq!(fx.coverage(), (vec![], vec![(0, 1)]));
}

#[tokio::test]
async fn a_storage_hands_out_one_owner() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let handle = storage.clone();
    let owner = storage.custody_owner().unwrap();
    assert!(std::ptr::eq(owner, handle.custody_owner().unwrap()));
    assert!(std::ptr::eq(owner, storage.custody_owner().unwrap()));

    // So a run has one counter, whichever handle asks.
    let _claim = owner.claim(&fx.claim.caller, &fx.claim.lease, 0).unwrap();
    let again = handle.custody_owner().unwrap();
    assert!(again.claim(&fx.claim.caller, &fx.claim.lease, 0).is_err());
    assert!(owner.close(soon()).await);
    storage.close().await.unwrap();
    assert!(handle.custody_owner().is_err());
}

/// The owner is not a client of its storage: the last handle still stops it.
#[tokio::test]
async fn the_owner_does_not_keep_its_storage_running() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let mut claim = storage
        .custody_owner()
        .unwrap()
        .claim(&fx.claim.caller, &fx.claim.lease, 0)
        .unwrap();
    drop(storage);

    let rows = next_rows(&mut claim, 1);
    claim.rows(rows).unwrap();
    assert!(settled(&mut claim).await.is_err());
    assert_eq!(fx.coverage(), (vec![], vec![]));
}

#[tokio::test]
async fn a_run_has_one_claim_in_an_owner() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let (owner, _) = owned(&fx, &storage, EventProducerOptions::default()).await;

    let first = claim_of(&owner, &fx, 0);
    assert!(owner.claim(&fx.claim.caller, &fx.claim.lease, 0).is_err());
    // A dropped handle does not free the run for a second counter.
    drop(first);
    assert!(owner.claim(&fx.claim.caller, &fx.claim.lease, 0).is_err());
    assert!(owner.claim(&fx.claim.caller, &other_lease(&fx), 0).is_ok());
    assert!(owner.close(soon()).await);
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admitted_work_is_stored_after_its_waiter_left() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let (owner, writer) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    let (release, held) = hold(&writer);

    let rows = next_rows(&mut claim, 3);
    claim.rows(rows).unwrap();
    assert!(still_waiting(&mut claim).await);
    // One fragment at a time: the next one is refused, comes back as it was
    // and changes nothing.
    let next = next_rows(&mut claim, 1);
    let refused = claim.rows(next.clone()).unwrap_err();
    assert_eq!(refused.rows, next);
    assert_eq!(fx.coverage(), (vec![], vec![]));

    release.send(()).unwrap();
    held.wait().unwrap();
    // Nobody waits here: the owner's own task stores the rows.
    until(|| fx.coverage().0 == [1, 2, 3]).await;
    settled(&mut claim).await.unwrap();
    claim.rows(refused.rows).unwrap();
    settled(&mut claim).await.unwrap();
    assert_eq!(fx.coverage(), (vec![1, 2, 3, 4], vec![]));
    assert!(owner.close(soon()).await);
    storage.close().await.unwrap();
}

/// A refusal that is made before anything is taken leaves the caller with the
/// same rows, and the claim ready for them once their turn has come.
#[tokio::test]
async fn rows_refused_at_the_door_come_back_and_are_stored_once() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let (owner, _) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    let first = next_rows(&mut claim, 1);
    let later = next_rows(&mut claim, 2);

    let refused = claim.rows(later.clone()).unwrap_err();
    assert_eq!(refused.rows, later);
    assert_eq!(fx.coverage(), (vec![], vec![]));

    claim.rows(first).unwrap();
    settled(&mut claim).await.unwrap();
    claim.rows(refused.rows).unwrap();
    settled(&mut claim).await.unwrap();
    assert_eq!(fx.coverage(), (vec![1, 2, 3], vec![]));
    assert!(owner.close(soon()).await);
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_batch_is_offered_again_whole_until_the_cut() {
    for cut in [false, true] {
        let fx = Fixture::new();
        let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
        let options = EventProducerOptions {
            queue_limit: 4,
            ..EventProducerOptions::default()
        };
        let (owner, writer) = owned(&fx, &storage, options).await;
        let mut other = owner.claim(&fx.claim.caller, &other_lease(&fx), 0).unwrap();
        let mut claim = claim_of(&owner, &fx, 0);
        let (release, held) = hold(&writer);
        let rows = next_rows(&mut other, 4);
        other.rows(rows).unwrap();
        until(|| other.state.lock().unwrap().admitted.is_some()).await;

        let rows = next_rows(&mut claim, 4);
        claim.rows(rows).unwrap();
        until(|| refused_once(&claim)).await;
        if cut {
            // Another project's precheck seals nothing.
            assert!(matches!(
                claim.seal("q", &fx.claim.lease),
                Err(StoreError::StaleEpoch)
            ));
            assert!(claim.state.lock().unwrap().seal.is_none());
            claim.seal("p", &fx.claim.lease).unwrap();
        }

        release.send(()).unwrap();
        held.wait().unwrap();
        settled(&mut other).await.unwrap();
        settled(&mut claim).await.unwrap();
        let expected = if cut {
            (vec![], vec![(0, 4)])
        } else {
            (vec![1, 2, 3, 4], vec![])
        };
        assert_eq!(fx.coverage(), expected, "cut={cut}");
        assert!(owner.close(soon()).await);
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_known_partial_result_keeps_the_prefix_and_covers_the_rest() {
    let fx = Fixture::new();
    fx.write(|tx| {
        tx.execute(
            "CREATE TRIGGER refuse_late BEFORE INSERT ON run_events WHEN NEW.seq > 32
             BEGIN SELECT RAISE(ABORT, 'synthetic refusal'); END",
            [],
        )?;
        Ok(())
    })
    .unwrap();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    // Each clock read is past the work budget, so a transaction is cut after
    // its first statement of 32 events.
    let start = std::time::Instant::now();
    let reads = AtomicUsize::new(0);
    let options = EventProducerOptions {
        now: Arc::new(move || {
            start + Duration::from_secs(reads.fetch_add(1, Ordering::SeqCst) as u64)
        }),
        ..EventProducerOptions::default()
    };
    let (owner, _) = owned(&fx, &storage, options).await;
    let mut claim = claim_of(&owner, &fx, 0);

    let rows = next_rows(&mut claim, 40);
    claim.rows(rows).unwrap();
    settled(&mut claim).await.unwrap();

    assert_eq!(fx.coverage(), ((1..=32).collect(), vec![(32, 8)]));
    assert!(owner.close(soon()).await);
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_and_failed_reread_are_settled_from_presence() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    for (fault, earlier, expected) in [
        (
            CommitFault::CommittedUnknown,
            vec![],
            (vec![1, 2, 3], vec![]),
        ),
        (
            CommitFault::RolledBackUnknown,
            vec![],
            (vec![], vec![(0, 3)]),
        ),
        (
            CommitFault::RolledBackUnknown,
            vec![2],
            (vec![2], vec![(0, 1), (2, 1)]),
        ),
    ] {
        let fx = Fixture::new();
        fx.write(move |tx| seed_events(tx, &earlier)).unwrap();
        let deny = Arc::new(AtomicBool::new(false));
        let denied = Arc::new(AtomicUsize::new(0));
        let armed = deny.clone();
        let counted = denied.clone();
        let first_read_failed = denied.clone();
        let (storage, arm) = crate::sqlite::test_support::open(
            fx.data.clone(),
            StorageOptions {
                reader_setup: Some(Box::new(move |connection| {
                    let armed = armed.clone();
                    let counted = counted.clone();
                    connection
                        .authorizer(Some(move |context: AuthContext<'_>| {
                            if armed.load(Ordering::SeqCst)
                                && matches!(
                                    context.action,
                                    AuthAction::Read {
                                        table_name: "run_events",
                                        ..
                                    }
                                )
                            {
                                counted.fetch_add(1, Ordering::SeqCst);
                                Authorization::Deny
                            } else {
                                Authorization::Allow
                            }
                        }))
                        .unwrap();
                })),
                // A failed read retires its connection and the replacement has
                // no test authorizer. Keep later rereads refused at pin.
                pin_now: Some(Arc::new(move || {
                    let now = std::time::Instant::now();
                    if first_read_failed.load(Ordering::SeqCst) == 0 {
                        now
                    } else {
                        now + Duration::from_secs(60)
                    }
                })),
                ..StorageOptions::default()
            },
        )
        .unwrap();
        let (owner, _) = owned(&fx, &storage, EventProducerOptions::default()).await;
        let mut claim = claim_of(&owner, &fx, 0);
        arm.arm(fault).unwrap();
        deny.store(true, Ordering::SeqCst);

        let rows = next_rows(&mut claim, 3);
        claim.rows(rows).unwrap();
        settled(&mut claim).await.unwrap();

        assert!(denied.load(Ordering::SeqCst) > 0);
        assert!(claim.state.lock().unwrap().degraded);
        assert_eq!(fx.coverage(), expected, "fault={fault:?}");
        // The failed reread stopped the producer, so nothing drained.
        assert!(!owner.close(soon()).await);
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_failed_settlement_keeps_the_inventory_for_the_next_wait() {
    let fx = Fixture::new();
    fx.write(|tx| {
        tx.execute(
            "UPDATE leases SET epoch=9 WHERE project_id='p' AND task_id='task'",
            [],
        )?;
        Ok(())
    })
    .unwrap();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let (owner, writer) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    let numbers = [claim.number(), claim.number(), claim.number()];
    assert_eq!(numbers, [Some(1), Some(2), Some(3)]);
    claim
        .lost(EventGap {
            after_seq: 0,
            dropped: 2,
        })
        .unwrap();

    assert!(matches!(
        settled(&mut claim).await,
        Err(StoreError::StaleEpoch)
    ));
    assert!(
        claim
            .lost(EventGap {
                after_seq: 2,
                dropped: 1,
            })
            .is_err()
    );
    assert_eq!(fx.coverage(), (vec![], vec![]));
    writer
        .submit(Lane::Entities, None, |tx| {
            tx.execute(
                "UPDATE leases SET epoch=2 WHERE project_id='p' AND task_id='task'",
                [],
            )?;
            Ok(())
        })
        .unwrap()
        .wait()
        .unwrap();
    settled(&mut claim).await.unwrap();
    assert_eq!(fx.coverage(), (vec![], vec![(0, 2)]));
    assert!(owner.close(soon()).await);
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_writer_delays_a_settlement_and_does_not_fail_it() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(
        fx.data.clone(),
        StorageOptions {
            writer_capacity: 1,
            ..StorageOptions::default()
        },
    )
    .unwrap();
    let (owner, writer) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    let mut other = owner.claim(&fx.claim.caller, &other_lease(&fx), 0).unwrap();
    let (release, held) = hold(&writer);
    // The only queue slot, so the one custody slot goes to the first claim and
    // the second is refused at the door.
    let queued = writer.submit(Lane::Events, None, |_| Ok(())).unwrap();
    let gap = EventGap {
        after_seq: 0,
        dropped: 1,
    };
    assert_eq!(claim.number(), Some(1));
    claim.lost(gap).unwrap();
    assert!(writer.wait_for_custody_for_test(WATCHDOG));
    assert_eq!(other.number(), Some(1));
    other.lost(gap).unwrap();
    assert!(still_waiting(&mut other).await);

    release.send(()).unwrap();
    held.wait().unwrap();
    queued.wait().unwrap();
    settled(&mut claim).await.unwrap();
    settled(&mut other).await.unwrap();
    assert_eq!(fx.coverage(), (vec![], vec![(0, 1)]));
    let others: i64 = fx.reopen(|db| {
        db.query_row(
            "SELECT count(*) FROM run_event_gaps WHERE project_id='p' AND run_id='other-run'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    });
    assert_eq!(others, 1);
    assert!(owner.close(soon()).await);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_closed_producer_is_covered_by_gaps() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let (owner, _) = owned(&fx, &storage, EventProducerOptions::default()).await;
    let mut claim = claim_of(&owner, &fx, 0);
    assert!(owner.close(soon()).await);

    let rows = next_rows(&mut claim, 3);
    claim.rows(rows).unwrap();
    settled(&mut claim).await.unwrap();
    assert_eq!(fx.coverage(), (vec![], vec![(0, 3)]));
    storage.close().await.unwrap();
}

/// A clock that holds one admitted unit. Its first read is the one that the
/// transaction body makes on the writer's thread: it reports that the unit
/// runs, then waits until the sender is used or dropped.
fn held_unit() -> (
    EventProducerOptions,
    tokio::sync::oneshot::Receiver<()>,
    mpsc::SyncSender<()>,
) {
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::sync_channel::<()>(1);
    let gate = std::sync::Mutex::new(Some((entered, released)));
    let options = EventProducerOptions {
        now: Arc::new(move || {
            let first = gate.lock().unwrap().take();
            if let Some((entered, released)) = first {
                let _ = entered.send(());
                let _ = released.recv_timeout(WATCHDOG);
            }
            std::time::Instant::now()
        }),
        ..EventProducerOptions::default()
    };
    (options, running, release)
}

fn one_event(fx: &Fixture, seq: u64) -> EventBatch {
    EventBatch {
        caller: fx.claim.caller.clone(),
        run: fx.claim.lease.run.clone(),
        lineage: fx.claim.lease.lineage.clone(),
        epoch: fx.claim.lease.epoch,
        events: vec![MaskedEvent::mask(numbered(seq, output()))],
    }
}

/// Every way to another producer of this writer is refused.
fn no_successor(storage: &SqliteStorage, writer: &WriterHandle) {
    let options = EventProducerOptions::default;
    assert_eq!(
        EventProducer::try_new(storage.clone(), options()).err(),
        Some(ProducerHeld)
    );
    assert_eq!(
        CustodyOwner::new(storage.clone(), writer.clone(), options()).err(),
        Some(ProducerHeld)
    );
    assert!(matches!(
        storage.custody_owner(),
        Err(CustodyRefused::ProducerHeld(_))
    ));
}

/// A close that ends the producer at its deadline does not end the unit that
/// the writer admitted. The writer takes no successor while that unit is open,
/// and none after it has committed; only a storage opened anew does.
#[tokio::test]
async fn a_forced_close_leaves_the_writer_without_a_successor() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    let (options, running, release) = held_unit();
    let producer = EventProducer::new(storage.clone(), options);
    let submission = producer.submit(one_event(&fx, 1)).unwrap();
    tokio::time::timeout(WATCHDOG, running)
        .await
        .unwrap()
        .unwrap();

    let deadline = std::time::Instant::now() + Duration::from_millis(50);
    assert!(!producer.close_by(deadline).await);
    // The first call took the task: a second one saw no drain either.
    assert!(!producer.close_by(soon()).await);
    // The batch is answered as the ended task is dropped.
    let answer = tokio::time::timeout(WATCHDOG, submission).await.unwrap();
    assert!(answer.unwrap_err().outcome_unknown);
    assert_eq!(fx.coverage(), (vec![], vec![]));
    no_successor(&storage, &writer);

    release.send(()).unwrap();
    until(|| fx.coverage().0 == [1]).await;
    no_successor(&storage, &writer);
    assert!(!producer.close_by(soon()).await);
    drop(producer);
    no_successor(&storage, &writer);
    storage.close().await.unwrap();

    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    assert!(storage.custody_owner().unwrap().close(soon()).await);
    storage.close().await.unwrap();
}

/// A stop that completes within its deadline has drained what was admitted.
/// It does not give the writer's place back.
#[tokio::test]
async fn a_completed_stop_and_drain_admits_no_successor() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    let (options, running, release) = held_unit();
    let producer = EventProducer::new(storage.clone(), options);
    let submission = producer.submit(one_event(&fx, 1)).unwrap();
    tokio::time::timeout(WATCHDOG, running)
        .await
        .unwrap()
        .unwrap();

    {
        let closing = producer.close_by(soon());
        tokio::pin!(closing);
        // The stop has begun and waits for the unit.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), closing.as_mut())
                .await
                .is_err()
        );
        no_successor(&storage, &writer);
        release.send(()).unwrap();
        assert!(closing.await);
    }
    assert!(submission.await.is_ok());
    // Only the call that took the task saw the drain.
    assert!(!producer.close_by(soon()).await);
    assert_eq!(fx.coverage(), (vec![1], vec![]));
    no_successor(&storage, &writer);
    drop(producer);
    no_successor(&storage, &writer);
    storage.close().await.unwrap();
}

/// A cancelled wait ends nothing: the drain goes on and answers what was
/// admitted. No successor follows it.
#[tokio::test]
async fn a_cancelled_close_leaves_the_drain_to_finish() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    let (options, running, release) = held_unit();
    let producer = EventProducer::new(storage.clone(), options);
    let submission = producer.submit(one_event(&fx, 1)).unwrap();
    tokio::time::timeout(WATCHDOG, running)
        .await
        .unwrap()
        .unwrap();

    assert!(
        tokio::time::timeout(Duration::from_millis(50), producer.close_by(soon()))
            .await
            .is_err()
    );
    assert!(!producer.close_by(soon()).await);
    no_successor(&storage, &writer);

    release.send(()).unwrap();
    // An ended task would have answered that the outcome is unknown.
    let answer = tokio::time::timeout(WATCHDOG, submission).await.unwrap();
    assert!(answer.is_ok());
    assert_eq!(fx.coverage(), (vec![1], vec![]));
    no_successor(&storage, &writer);
    storage.close().await.unwrap();
}
