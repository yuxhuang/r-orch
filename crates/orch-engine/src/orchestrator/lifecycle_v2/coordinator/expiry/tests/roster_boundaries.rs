use super::*;
use crate::orchestrator::lifecycle_v2::coordinator::recovery::tests::expiry_storage::match_offline_binding;
use orch_core::store::leases::{ClaimOutcome, LEASE_MS, NewLease};

#[tokio::test]
async fn the_driver_retries_roster_overflow_without_writing_or_advancing_due() {
    let f = Fixture::new(Identity::Matching).await;
    f.authority
        .expire_complete(&mut *f.writer.lock().await)
        .await
        .expect("establish a committed deadline");
    let job = f.job().await.expect("the committed expiry job");
    let due = job.due_at.expect("the committed deadline");
    f.clock.set_ms(due);

    // r1 is a real, eligible member at the head. Only the last page puts
    // the roster over the cap. The other slots need only lease rows.
    f.store
        .transaction(caller(), Lane::Entities, move |unit| {
            for index in 0..4_096 {
                let claim = unit.claim_lease(
                    &NewLease {
                        task: format!("z-task-{index:04}"),
                        agent: format!("agent-{index:04}"),
                        run: format!("run-{index:04}"),
                    },
                    due - LEASE_MS - 1,
                )?;
                assert!(matches!(claim, ClaimOutcome::Granted(_)));
            }
            Ok(())
        })
        .await
        .expect("seed the overflowing roster");
    let before = f.run().await;
    let leases = f
        .view()
        .await
        .read_leases()
        .await
        .expect("read seeded leases");
    assert_eq!(leases.len(), 4_097);
    assert_eq!(leases[0], f.binding.lease);
    assert!(leases.iter().all(|lease| lease.expires_at < due));

    let stop = CancellationToken::new();
    let binding = bind(&f, &stop);
    let (answers, mut answered) = mpsc::unbounded_channel();
    let reported = Arc::new(Reported {
        binding: binding.clone(),
        answers,
    });
    let saves = Arc::new(Saves::default());
    // Each expiry row or completion samples this clock inside its write
    // unit. Disconnection lets an unexpected write proceed without blocking.
    let (mut entered_write, release_clock) = f.storage_clock.arm_next();
    drop(release_clock);
    let stopped = drive(
        &f,
        reported,
        &stop,
        Arc::default(),
        saves.clone(),
        [(Job::LeaseExpiry, due)],
        async {
            for attempt in 1..=2 {
                assert_eq!(
                    within("the overflow attempt", answered.recv()).await,
                    Some(Err("expiry roster over cap".into())),
                    "driver attempt {attempt}"
                );
            }
        },
    )
    .await;

    within("the expiry binding settles", binding.settled()).await;
    assert!(matches!(
        entered_write.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(stopped.due[&Job::LeaseExpiry], due);
    assert!(stopped.interrupted.is_empty());
    assert!(saves.0.lock().expect("due saves").is_empty());
    let writer = f.writer.lock().await;
    assert_eq!(writer.due_at(), Some(due));
    assert!(writer.roster.is_none());
    drop(writer);
    assert_eq!(f.job().await, Some(job));
    f.assert_retained(before).await;
    assert_eq!(
        f.view()
            .await
            .read_leases()
            .await
            .expect("read retained leases"),
        leases
    );
    f.close().await;
}

#[tokio::test]
async fn renewal_after_roster_capture_keeps_the_lease_through_its_new_deadline() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    let (reached, release) = arm(&f.faults.lookup, "r1");
    let pass = f.start_pass();
    // The nominated member has reached custody lookup. Its fresh read
    // and writer decision are still ahead.
    within("the nominated member reaches lookup", reached)
        .await
        .expect("the pass is held");
    let captured = f.binding.lease.clone();
    let at = f.at;
    let renewed = f
        .store
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.renew_lease(&captured.task, &captured.lineage, captured.epoch, at)
        })
        .await
        .expect("renew the nominated lease");
    // Model the matching binding change while the pass is held. Native
    // bound renewal requires live kernel evidence, which this fixture lacks.
    match_offline_binding(&f.data, &renewed);
    assert!(renewed.expires_at > f.at);
    assert_eq!(renewed.epoch, f.binding.lease.epoch);
    // On equality the new deadline still owns the lease, while the old
    // deadline is past. The pass may write completion but no member row.
    f.clock.set_ms(renewed.expires_at);
    release.send(()).expect("release the nominated member");
    assert!(
        within("the expiry pass", pass)
            .await
            .expect("join pass")
            .expect("complete pass")
    );
    assert_eq!(f.run().await, before);
    assert_eq!(
        f.view()
            .await
            .read_lease("t1")
            .await
            .expect("read the renewed lease"),
        Some(renewed.clone())
    );
    let complete = f.job().await.expect("the pass completed");
    assert_eq!(complete.step, ExpiryStepKind::Complete);
    assert_eq!(complete.submission, 1, "no member step preceded completion");

    // Control: the same member can be expired once its new deadline passes.
    f.clock.set_ms(renewed.expires_at + 1);
    f.coordinator
        .expire_member(&mut *f.writer.lock().await, renewed)
        .await
        .expect("judge the now-expired lease");
    f.assert_ended("r1", "t1").await;
    f.close().await;
}

#[tokio::test]
async fn a_previous_nomination_cannot_expire_a_new_epoch_of_the_same_task() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    let nominated = f.binding.lease.clone();
    let old = nominated.clone();
    let replacement = f
        .store
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.release_lease(&old.task, &old.lineage, old.epoch)?;
            let claim = unit.claim_lease(
                &NewLease {
                    task: old.task,
                    agent: old.agent,
                    run: old.run,
                },
                old.expires_at - LEASE_MS,
            )?;
            let ClaimOutcome::Granted(lease) = claim else {
                panic!("the new epoch must be granted");
            };
            Ok(lease)
        })
        .await
        .expect("replace the nominated lease");
    // Retain every other identity field and deadline to isolate the epoch fence.
    assert!(replacement.epoch > nominated.epoch);
    assert_eq!(
        Lease {
            epoch: replacement.epoch,
            ..nominated
        },
        replacement
    );
    match_offline_binding(&f.data, &replacement);
    let observed = RestartBinding {
        lease: replacement.clone(),
        ..f.binding.clone()
    };
    // Give the writer a fresh observation, with only the nomination stale.
    let session = f.authority.session.clone();
    let stale = f.binding.lease.clone();
    let record = before.clone();
    assert!(
        !f.authority
            .expire_row(&mut *f.writer.lock().await, move |unit, at| {
                decide(unit, &caller(), &session, &stale, &observed, &record, at)
            })
            .await
            .expect("settle the old decision")
    );
    assert_eq!(f.run().await, before);
    assert_eq!(
        f.view()
            .await
            .read_lease("t1")
            .await
            .expect("read the replacement"),
        Some(replacement.clone())
    );
    assert!(f.job().await.is_none());

    // Control: a fresh nomination of that epoch can expire it.
    f.coordinator
        .expire_member(&mut *f.writer.lock().await, replacement)
        .await
        .expect("judge the replacement under its own epoch");
    f.assert_ended("r1", "t1").await;
    f.close().await;
}
