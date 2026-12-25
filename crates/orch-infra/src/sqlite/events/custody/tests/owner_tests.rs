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
        events: vec![numbered(seq, output())],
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

/// A stop that completes within its deadline has drained what was admitted,
/// and gives the writer's place to one successor.
#[tokio::test]
async fn a_completed_stop_and_drain_admits_a_successor() {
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
        // The stop has begun and waits for the unit: the place is not free.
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

    let successor =
        EventProducer::try_new(storage.clone(), EventProducerOptions::default()).unwrap();
    assert!(successor.submit(one_event(&fx, 2)).unwrap().await.is_ok());
    assert_eq!(fx.coverage(), (vec![1, 2], vec![]));
    assert!(successor.close_by(soon()).await);
    storage.close().await.unwrap();
}

/// A cancelled wait ends nothing: the drain goes on, holds the place until it
/// has completed, and then gives it back.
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
    let successor = tokio::time::timeout(WATCHDOG, async {
        loop {
            let options = EventProducerOptions::default();
            if let Ok(next) = EventProducer::try_new(storage.clone(), options) {
                break next;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the drain never gave up the place");
    assert!(submission.await.is_ok());
    assert_eq!(fx.coverage(), (vec![1], vec![]));
    assert!(successor.close_by(soon()).await);
    storage.close().await.unwrap();
}
