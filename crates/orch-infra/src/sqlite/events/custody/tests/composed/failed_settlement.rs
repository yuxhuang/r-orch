use super::*;
use crate::sqlite::test_support::{CommitFault, open};
use tokio::sync::oneshot;

#[tokio::test]
async fn failed_settlement_keeps_the_charge_after_caller_detaches() {
    tokio::time::timeout(WATCHDOG, detached_settlement())
        .await
        .expect("detached settlement exceeded its watchdog");
}

async fn detached_settlement() {
    let fx = Fixture::new();
    fx.write(|tx| seed_events(tx, &[40])).unwrap();
    let (storage, faults) = open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    // A wider fixture envelope lets the sealed offer reach the real
    // producer's TooLarge refusal instead of being split up front.
    let envelope = Envelope::for_producer(&EventProducerOptions::default());
    let producer = EventProducer::new(
        storage.clone(),
        EventProducerOptions {
            queue_limit: 1,
            ..EventProducerOptions::default()
        },
    );
    let mut claim = Custody::from_stored(fx.claim.clone(), 40);
    let mut buffer = collector(&fx, 40);
    assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    assert_eq!(line(&mut claim, &mut buffer, true), Offered::Lost);
    assert_eq!(line(&mut claim, &mut buffer, false), Offered::Retained);
    let piece = buffer.take_handover().unwrap();
    join(&mut claim);
    buffer.seal();

    // At the cut the two-row offer is refused once by the real producer.
    // Its gap write reaches COMMIT, rolls back and returns an uncertain error.
    faults.arm(CommitFault::RolledBackUnknown).unwrap();
    let (failed, saw_failure) = oneshot::channel();
    let (answer, waiter) = oneshot::channel();
    let (resolve, reopened) = oneshot::channel::<WriterHandle>();
    let (accepted, saw_proof) = oneshot::channel();
    let (release, may_release) = oneshot::channel();
    let owner = task::spawn(async move {
        let mut offers = Vec::new();
        let Err(FailedTransfer { error, charge }) = transfer(
            &mut claim,
            piece,
            &envelope,
            &producer,
            &writer,
            &mut offers,
        )
        .await
        else {
            panic!("settlement must return the injected error");
        };
        assert!(
            writer.failure_state().failure().is_some(),
            "settlement must fail closed after uncertain COMMIT: {error:?}"
        );
        assert_eq!(offers, [41, 42]);
        producer.close().await;
        failed.send(()).unwrap();

        // Resolve only the existing fragment in this script. The row payload
        // has already been offered, so recovery uses the recorded coverage.
        let writer = reopened.await.unwrap();
        assert!(answer.is_closed());
        let plan = claim
            .fragment_plan()
            .expect("failed fragment stays pending");
        claim
            .fragment_settled(proof(plan, &writer).await.unwrap())
            .unwrap();
        accepted.send(()).unwrap();
        may_release.await.unwrap();
        charge.release();
        assert!(answer.send(()).is_err());
        (claim, offers)
    });

    saw_failure.await.unwrap();
    assert_eq!(fx.coverage(), (vec![40], vec![]));
    assert_eq!(
        buffer.pending_losses(),
        2,
        "failed settlement freed capacity"
    );
    assert!(buffer.take_handover().is_none());

    drop(waiter);
    storage.close().await.unwrap();
    let storage = SqliteStorage::open(fx.data.clone(), StorageOptions::default()).unwrap();
    let writer = writer_of(&storage, &fx).await;
    assert_eq!(buffer.pending_losses(), 2, "caller detach freed capacity");
    assert!(buffer.take_handover().is_none());
    assert!(resolve.send(writer.clone()).is_ok());

    saw_proof.await.unwrap();
    assert_eq!(fx.coverage(), (vec![40], vec![(40, 2)]));
    assert_eq!(
        buffer.pending_losses(),
        2,
        "proof did not consume the charge"
    );
    assert!(buffer.take_handover().is_none());
    release.send(()).unwrap();
    let (mut claim, mut offers) = owner.await.unwrap();
    assert_eq!(
        buffer.pending_losses(),
        1,
        "exactly one charge was released"
    );

    let options = EventProducerOptions::default();
    let envelope = Envelope::for_producer(&options);
    let producer = EventProducer::new(storage.clone(), options);
    for _ in 0..2 {
        let piece = buffer
            .take_handover()
            .expect("handover resumes after release");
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
    assert_eq!(offers, [41, 42, 44]);
    assert_eq!(buffer.pending_losses(), 0);
    assert!(buffer.take_handover().is_none());
    claim
        .settled(proof(claim.settlement().unwrap(), &writer).await.unwrap())
        .unwrap();
    producer.close().await;
    storage.close().await.unwrap();
    assert_eq!(fx.coverage(), (vec![40, 44], vec![(40, 2), (42, 1)]));
}
