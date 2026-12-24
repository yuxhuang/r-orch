//! Synthetic join. Compile the collector buffer itself without exporting
//! either disabled slice or changing the storage port.
use super::*;

#[allow(
    dead_code,
    reason = "this bridge exercises transfer; engine tests cover the other helpers"
)]
#[path = "../../../../../../orch-engine/src/orchestrator/collect/custody/buffer.rs"]
mod buffer;
mod failed_settlement;
/// The engine's handle to the owner, compiled here the same way.
#[allow(
    dead_code,
    reason = "this bridge exercises transfer; engine tests cover the other helpers"
)]
#[path = "../../../../../../orch-engine/src/orchestrator/collect/custody/handle.rs"]
mod handle;
mod owner_join;

use buffer::{Budget, ClaimBuffer, MAX_RANGES, Offered, Piece};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use tokio::task;

pub(super) async fn writer_of(storage: &SqliteStorage, fx: &Fixture) -> WriterHandle {
    storage
        .transaction(
            fx.claim.caller.clone(),
            orch_core::store::Lane::Entities,
            |_| Ok(WriterHandle::current_for_custody_test().unwrap()),
        )
        .await
        .unwrap()
}

fn collector(fx: &Fixture, after: u64) -> ClaimBuffer {
    ClaimBuffer::new(
        buffer::Claim::new(&fx.claim.caller, &fx.claim.lease),
        Budget::new(buffer::AGGREGATE_BYTES),
        after,
    )
}

fn line(claim: &mut Custody, collector: &mut ClaimBuffer, lost: bool) -> Offered {
    let mut event = output();
    if lost {
        event.data = serde_json::Value::String("x".repeat(buffer::BATCH_BYTES));
    }
    let numbered = match claim.number().1 {
        Some(seq) => Ok(numbered(seq, event)),
        None => Err(event),
    };
    collector.offer(numbered).unwrap()
}

async fn proof(plan: settlement::Plan, writer: &WriterHandle) -> Result<settlement::Proof> {
    let writer = writer.clone();
    tokio::time::timeout(WATCHDOG, task::spawn_blocking(move || plan.settle(&writer)))
        .await
        .expect("claim-local settlement stopped making progress")
        .unwrap()
}

enum Charge {
    Rows(buffer::Held),
    Loss(buffer::Loss),
}

impl Charge {
    fn release(self) {
        match self {
            Self::Rows(held) => drop(held),
            Self::Loss(loss) => drop(loss),
        }
    }
}

struct FailedTransfer {
    error: SqliteError,
    charge: Charge,
}

async fn transfer(
    claim: &mut Custody,
    piece: Piece,
    envelope: &Envelope,
    producer: &EventProducer,
    writer: &WriterHandle,
    offers: &mut Vec<u64>,
) -> std::result::Result<(), FailedTransfer> {
    // Keep the charge outside the fallible work, including the settlement
    // await. An error returns it to the scripted owner with the pending claim.
    let (charge, result) = match piece {
        Piece::Rows(batch) => {
            let (rows, held) = batch.into_parts();
            let result = async {
                claim.collect(envelope, rows)?;
                while !claim.pending.is_empty() {
                    claim.offer_next(|batch| {
                        offers.extend(batch.events.iter().map(|row| row.seq));
                        producer.submit(batch)
                    });
                    receipt(claim).await;
                    if let Some(plan) = claim.fragment_plan() {
                        claim.fragment_settled(proof(plan, writer).await?)?;
                    }
                    assert!(!claim.defect);
                }
                Ok(())
            }
            .await;
            (Charge::Rows(held), result)
        }
        Piece::Loss(loss) => {
            let result = async {
                let (first, last) = loss.range();
                claim.loss(Span::new(first, last)?)?;
                claim.offer_next(|_| panic!("closed loss is never offered"));
                let plan = claim
                    .fragment_plan()
                    .expect("one closed loss is settleable");
                claim.fragment_settled(proof(plan, writer).await?)
            }
            .await;
            (Charge::Loss(loss), result)
        }
    };
    match result {
        Ok(()) => {
            charge.release();
            Ok(())
        }
        Err(error) => Err(FailedTransfer { error, charge }),
    }
}

fn append_other(tx: &Transaction<'_>, seq: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO run_events(project_id,run_id,seq,at,type,payload)
         VALUES ('p','other-run',?1,0,'agent_output','{}')",
        [seq],
    )?;
    Ok(())
}

fn compete(
    writer: WriterHandle,
    lane: Lane,
    stop: Arc<AtomicBool>,
    done: Arc<AtomicUsize>,
) -> task::JoinHandle<()> {
    task::spawn_blocking(move || {
        let mut seq = 2;
        while !stop.load(Ordering::Acquire) {
            let result = writer.submit(lane, None, move |tx| match lane {
                Lane::Events => append_other(tx, seq),
                Lane::Entities => {
                    tx.execute(
                        "UPDATE leases SET renewed_at=?1 WHERE project_id='p' AND run_id='other-run'",
                        [seq],
                    )?;
                    Ok(())
                }
                _ => unreachable!(),
            });
            match result {
                Ok(receipt) => {
                    receipt.wait().unwrap();
                    done.fetch_add(1, Ordering::Release);
                    seq += 1;
                }
                Err(SqliteError::Overloaded) => {}
                Err(err) => panic!("{err:?}"),
            }
            // Keep sending traffic while allowing the ordinary retained
            // producer to use its existing retry policy. No assertion depends
            // on this cadence; the full-queue handoff is forced separately.
            std::thread::park_timeout(Duration::from_millis(2));
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joined_cap_resumes_and_releases_with_exact_reopened_coverage() {
    tokio::time::timeout(Duration::from_secs(45), joined_cap())
        .await
        .expect("composed cap scenario exceeded its watchdog");
}

async fn joined_cap() {
    let fx = Fixture::new();
    let storage = SqliteStorage::open(
        fx.data.clone(),
        StorageOptions {
            writer_capacity: 1,
            ..StorageOptions::default()
        },
    )
    .unwrap();
    let writer = writer_of(&storage, &fx).await;
    let options = EventProducerOptions::default();
    let envelope = Envelope::for_producer(&options);
    let producer = EventProducer::new(storage.clone(), options);
    let mut claim = fx.custody();
    let mut buffer = collector(&fx, 0);
    let mut offers = Vec::new();

    assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    assert_eq!(line(&mut claim, &mut buffer, true), Offered::Lost);
    assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    let first = buffer.take_handover().unwrap();
    assert_eq!(buffer.pending_losses(), 2, "row covers a possible new loss");
    transfer(
        &mut claim,
        first,
        &envelope,
        &producer,
        &writer,
        &mut offers,
    )
    .await
    .map_err(|failure| failure.error)
    .unwrap();
    let Some(Piece::Loss(loss)) = buffer.take_handover() else {
        panic!("loss 2 must precede row 3");
    };
    for _ in 0..MAX_RANGES - 1 {
        assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
        assert_eq!(line(&mut claim, &mut buffer, true), Offered::Lost);
    }
    assert_eq!(buffer.pending_losses(), MAX_RANGES);
    assert!(buffer.take_handover().is_none());
    assert!(claim.seal.is_none());
    claim.loss(Span::new(2, 2).unwrap()).unwrap();
    claim.offer_next(|_| panic!("loss must not be offered"));

    // Capacity one, with a running Entities transaction and a waiting Events
    // transaction. The unrelated Events callback probes the exact vacancy
    // after dequeue, when the custody unit must already own it.
    let (entered, running) = mpsc::sync_channel(1);
    let (resume, paused) = mpsc::sync_channel(1);
    let entity = writer
        .submit(Lane::Entities, None, move |_| {
            entered.send(()).unwrap();
            paused.recv_timeout(WATCHDOG).unwrap();
            Ok(())
        })
        .unwrap();
    running.recv_timeout(WATCHDOG).unwrap();
    let check = writer.clone();
    let event = writer
        .submit(Lane::Events, None, move |tx| {
            assert!(matches!(
                check.submit(Lane::Events, None, |_| Ok(())),
                Err(SqliteError::Overloaded)
            ));
            assert!(matches!(
                check.submit(Lane::Entities, None, |_| Ok(())),
                Err(SqliteError::Overloaded)
            ));
            append_other(tx, 1)
        })
        .unwrap();
    let plan = claim
        .fragment_plan()
        .expect("single closed fragment at capacity");
    let tx_writer = writer.clone();
    let (answer, waiter) = tokio::sync::oneshot::channel();
    let owner = task::spawn_blocking(move || {
        let proof = plan.settle(&tx_writer);
        // The original caller can detach without dropping this owner's proof
        // or its charged loss.
        assert!(answer.send(()).is_err());
        (loss, proof)
    });
    assert!(writer.wait_for_custody_for_test(WATCHDOG));
    drop(waiter);
    assert_eq!(buffer.pending_losses(), MAX_RANGES);
    assert_eq!(fx.coverage(), (vec![1], vec![]));

    let stop = Arc::new(AtomicBool::new(false));
    struct Stop(Arc<AtomicBool>);
    impl Drop for Stop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let stop_guard = Stop(stop.clone());
    let event_count = Arc::new(AtomicUsize::new(0));
    let entity_count = Arc::new(AtomicUsize::new(0));
    let events = compete(
        writer.clone(),
        Lane::Events,
        stop.clone(),
        event_count.clone(),
    );
    let entities = compete(writer.clone(), Lane::Entities, stop, entity_count.clone());
    resume.send(()).unwrap();
    entity.wait().unwrap();
    event.wait().unwrap();
    let (loss, committed) = tokio::time::timeout(WATCHDOG, owner)
        .await
        .unwrap()
        .unwrap();
    claim.fragment_settled(committed.unwrap()).unwrap();
    assert_eq!(buffer.pending_losses(), MAX_RANGES);
    drop(loss);
    assert_eq!(buffer.pending_losses(), MAX_RANGES - 1);
    assert_eq!(fx.coverage(), (vec![1], vec![(1, 1)]));

    let next = buffer
        .take_handover()
        .expect("pre-seal resume after durable proof");
    transfer(&mut claim, next, &envelope, &producer, &writer, &mut offers)
        .await
        .map_err(|failure| failure.error)
        .unwrap();
    assert_eq!(offers, [1, 3, 4]);
    let first = join(&mut claim);
    let second = join(&mut claim);
    buffer.seal();
    let high = claim.high;
    assert_eq!(line(&mut claim, &mut buffer, false), Offered::AfterCut);
    assert_eq!(line(&mut claim, &mut buffer, false), Offered::AfterCut);
    while let Some(piece) = buffer.take_handover() {
        transfer(
            &mut claim,
            piece,
            &envelope,
            &producer,
            &writer,
            &mut offers,
        )
        .await
        .map_err(|failure| failure.error)
        .unwrap();
    }
    assert_eq!(buffer.pending_losses(), 0);
    assert!(claim.release(first, Route::Cancel).is_err());
    let settled = proof(claim.settlement().unwrap(), &writer).await.unwrap();
    claim.settled(settled).unwrap();
    drop(stop_guard);
    events.await.unwrap();
    entities.await.unwrap();
    assert!(event_count.load(Ordering::Acquire) > 0);
    assert!(entity_count.load(Ordering::Acquire) > 0);

    let release = claim.release(first, Route::Cancel).unwrap();
    let before_release = fx.coverage();
    let failed = writer
        .submit(Lane::Entities, None, move |tx| {
            release.apply(tx, mark_released)?;
            Err::<Holder, _>(stale())
        })
        .unwrap()
        .wait();
    assert_eq!(fx.coverage(), before_release);
    assert_eq!(fx.lease_and_intent(), (1, 0));
    assert!(failed.is_err());
    claim.resolve(first, Outcome::Noncommit).unwrap();
    let release = claim.release(second, Route::Finish).unwrap();
    writer
        .submit(Lane::Entities, None, move |tx| {
            release.apply(tx, mark_released)
        })
        .unwrap()
        .wait()
        .unwrap();
    claim.resolve(second, Outcome::Committed).unwrap();
    producer.close().await;
    storage.close().await.unwrap();

    let (rows, gaps) = fx.coverage();
    let expected_rows: Vec<u64> = [1, 3].into_iter().chain((4..high).step_by(2)).collect();
    assert_eq!(offers, expected_rows);
    assert_eq!(
        rows,
        expected_rows
            .into_iter()
            .map(|n| n as i64)
            .collect::<Vec<_>>()
    );
    let expected_gaps: Vec<_> = [(1, 1)]
        .into_iter()
        .chain((4..high as i64).step_by(2).map(|n| (n, 1)))
        .chain([(high as i64, 2)])
        .collect();
    assert_eq!(gaps, expected_gaps);
    assert_eq!(fx.lease_and_intent(), (0, 1));
}

#[tokio::test]
async fn joined_resumed_sealed_sparse_handover_keeps_exact_coverage() {
    let fx = Fixture::new();
    fx.write(|tx| seed_events(tx, &[40])).unwrap();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    let options = EventProducerOptions::default();
    let envelope = Envelope::for_producer(&options);
    let producer = EventProducer::new(storage.clone(), options);
    let mut claim = Custody::from_stored(fx.claim.clone(), 40);
    let mut buffer = collector(&fx, 40);

    assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    assert_eq!(line(&mut claim, &mut buffer, true), Offered::Lost);
    assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    join(&mut claim);
    buffer.seal();

    let mut offers = Vec::new();
    for _ in 0..3 {
        let piece = buffer.take_handover().expect("missing sparse fragment");
        transfer(
            &mut claim,
            piece,
            &envelope,
            &producer,
            &writer,
            &mut offers,
        )
        .await
        .map_err(|failure| failure.error)
        .expect("sealed sparse fragments must settle in sequence order");
    }
    assert!(buffer.take_handover().is_none());
    assert_eq!(offers, [41, 43]);
    claim
        .settled(proof(claim.settlement().unwrap(), &writer).await.unwrap())
        .unwrap();

    producer.close().await;
    storage.close().await.unwrap();
    assert_eq!(fx.coverage(), (vec![40, 41, 43], vec![(41, 1)]));
}

#[tokio::test]
async fn joined_resumed_sealed_refusals_do_not_offer_the_same_number_twice() {
    for (full, before_cut) in [(false, false), (false, true), (true, false), (true, true)] {
        let fx = Fixture::new();
        fx.write(|tx| seed_events(tx, &[40])).unwrap();
        let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
        let writer = writer_of(&storage, &fx).await;
        let options = EventProducerOptions {
            queue_limit: 2,
            ..EventProducerOptions::default()
        };
        let producer = EventProducer::new(storage.clone(), options);
        let other = full.then(|| {
            let mut other = fx.claim.clone();
            other.lease.task = "other-task".into();
            other.lease.agent = "other-task".into();
            other.lease.run = "other-run".into();
            other.lease.epoch = 3;
            producer
                .submit(other.batch(vec![numbered(1, output()), numbered(2, output())]))
                .unwrap()
        });
        let mut claim = Custody::from_stored(fx.claim.clone(), 40);
        let mut buffer = collector(&fx, 40);
        let count = if full { 2 } else { 3 };
        for _ in 0..count {
            assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
        }
        let Some(Piece::Rows(batch)) = buffer.take_handover() else {
            panic!("missing retained fragment");
        };
        let (rows, held) = batch.into_parts();
        claim
            .collect(
                &Envelope::for_producer(&EventProducerOptions::default()),
                rows,
            )
            .unwrap();
        if !before_cut {
            join(&mut claim);
            buffer.seal();
        }
        let mut offers = Vec::new();
        claim.offer_next(|batch| {
            offers.extend(batch.events.iter().map(|row| row.seq));
            let result = producer.submit(batch);
            assert!(if full {
                matches!(result, Err(Rejected::Full(_)))
            } else {
                matches!(result, Err(Rejected::TooLarge(_)))
            });
            result
        });
        if before_cut {
            join(&mut claim);
            buffer.seal();
        }
        if let Some(other) = other {
            tokio::time::timeout(WATCHDOG, other)
                .await
                .unwrap()
                .unwrap();
        }
        while claim.coverage.is_some() || !claim.pending.is_empty() {
            assert_eq!(buffer.pending_losses(), 1);
            assert!(buffer.take_handover().is_none());
            if let Some(plan) = claim.fragment_plan() {
                claim
                    .fragment_settled(proof(plan, &writer).await.unwrap())
                    .unwrap();
            } else {
                claim.offer_next(|_| panic!("an already-refused number was offered after the cut"));
            }
        }
        let charge = buffer.pending_losses();
        assert_eq!(charge, 1);
        drop(held);
        assert_eq!(buffer.pending_losses(), 0);
        claim
            .settled(proof(claim.settlement().unwrap(), &writer).await.unwrap())
            .unwrap();
        producer.close().await;
        storage.close().await.unwrap();
        assert_eq!(offers, (41..=40 + count).collect::<Vec<_>>());
        let gaps = if !full && before_cut {
            vec![(40, 1), (41, 2)]
        } else {
            vec![(40, count as i64)]
        };
        assert_eq!(fx.coverage(), (vec![40], gaps));
    }
}

#[tokio::test]
async fn joined_unknown_keeps_the_range_until_writer_finality_and_conflict_refuses() {
    let fx = Fixture::new();
    fx.write(|tx| seed_events(tx, &[1])).unwrap();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    let options = EventProducerOptions {
        now: Arc::new(|| panic!("synthetic receipt loss")),
        ..EventProducerOptions::default()
    };
    let envelope = Envelope::for_producer(&options);
    let producer = EventProducer::new(storage.clone(), options);
    let mut claim = fx.custody();
    let mut buffer = collector(&fx, 0);
    for _ in 0..3 {
        assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    }
    let Some(Piece::Rows(batch)) = buffer.take_handover() else {
        panic!("missing retained fragment");
    };
    let (rows, held) = batch.into_parts();
    claim.collect(&envelope, rows).unwrap();
    claim.drive(&producer);
    let holder = join(&mut claim);
    buffer.seal();
    assert!(claim.fragment_plan().is_none(), "receipt is still owned");
    assert!(claim.release(holder, Route::Cancel).is_err());
    receipt(&mut claim).await;
    assert!(matches!(
        claim.coverage,
        Some(settlement::Coverage::Unknown(_))
    ));
    let mut bad = claim.fragment_plan().unwrap();
    bad.coverage = Some(settlement::Coverage::Missing(Span::new(1, 3).unwrap()));
    assert!(matches!(
        proof(bad, &writer).await,
        Err(SqliteError::EventCorrupt(_))
    ));
    assert_eq!(buffer.pending_losses(), 1);
    assert!(buffer.take_handover().is_none());
    assert!(claim.release(holder, Route::Cancel).is_err());
    assert_eq!(fx.coverage(), (vec![1], vec![]));
    assert_eq!(fx.lease_and_intent(), (1, 0));
    let plan = claim.fragment_plan().unwrap();
    claim
        .fragment_settled(proof(plan, &writer).await.unwrap())
        .unwrap();
    drop(held);
    assert_eq!(buffer.pending_losses(), 0);
    claim
        .settled(proof(claim.settlement().unwrap(), &writer).await.unwrap())
        .unwrap();
    producer.close().await;
    storage.close().await.unwrap();
    assert_eq!(fx.coverage(), (vec![1], vec![(1, 2)]));
    assert_eq!(fx.lease_and_intent(), (1, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_record_holds_only_proven_missing() {
    use super::stopping::{
        AMPLE, SHORT, halt, held_commit, open, ranges, record_bytes, record_path,
    };
    use crate::sqlite::events::custody::stop::recover_stop_record;

    let fx = Fixture::new();
    let (options, held) = held_commit();
    let (storage, producer) = open(&fx, options);
    let envelope = Envelope::for_producer(&EventProducerOptions::default());
    let mut claims = [fx.custody()];
    let mut buffer = collector(&fx, 0);
    for _ in 0..3 {
        assert_eq!(line(&mut claims[0], &mut buffer, false), Offered::Retained);
    }
    let Some(Piece::Rows(batch)) = buffer.take_handover() else {
        panic!("missing retained fragment");
    };
    let (rows, kept) = batch.into_parts();
    claims[0].collect(&envelope, rows).unwrap();
    held.arm.store(true, Ordering::SeqCst);
    claims[0].drive(&producer);
    held.entered.recv_timeout(WATCHDOG).unwrap();
    // Numbers the collector still holds, one of them already lost.
    line(&mut claims[0], &mut buffer, false);
    line(&mut claims[0], &mut buffer, true);
    line(&mut claims[0], &mut buffer, false);
    std::fs::write(record_path(&fx), b"not a stop record").unwrap();

    // The writer outlives the bound: no proof, so no range and no change.
    let first = halt(&fx, &storage, &producer, &mut claims, SHORT, SHORT * 2).await;
    assert!(!first.closed);
    assert!(first.recorded.is_empty());
    assert_eq!(first.unrecorded.len(), 1);
    assert_eq!(record_bytes(&fx).unwrap(), b"not a stop record");

    // The held transaction commits late; the repeated stop sees its rows.
    held.release.send(()).unwrap();
    let second = halt(&fx, &storage, &producer, &mut claims, AMPLE, AMPLE).await;
    assert!(second.closed);
    assert!(second.unrecorded.is_empty(), "{:?}", second.cause);
    assert_eq!(second.replaced, 1);
    assert_eq!(ranges(&second.recorded), [("p", "run", 4, 6)]);
    assert_eq!(fx.coverage(), (vec![1, 2, 3], vec![]));

    drop(kept);
    let recovery = recover_stop_record(&fx.data).unwrap();
    assert_eq!((recovery.written, recovery.retired), (1, true));
    assert_eq!(fx.coverage(), (vec![1, 2, 3], vec![(3, 3)]));
    let high = recovery.record.unwrap().recorded_high("p", "run");
    let mut next = Custody::from_stored(fx.claim.clone(), high);
    assert_eq!(next.number(), (Intake::Open, Some(7)));
}
