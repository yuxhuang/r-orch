use super::*;
use crate::container::held_launch::HoldGate;
use crate::orchestrator::lifecycle_v2::assembly::typed::{Core, Failure, Settled, Store};
use futures::FutureExt;
use std::panic::AssertUnwindSafe;

enum AfterRefusal {
    Renew,
    Expire,
    Replace,
    Cancel,
    /// The cancel arrives while the refused worker is still reading its row.
    CancelDuringRead,
    Exit,
    ExitExpire,
}

#[tokio::test]
async fn not_started_renewal_retries_without_signalling_the_child() {
    exercise(AfterRefusal::Renew).await;
}

#[tokio::test]
async fn not_started_refusals_cannot_extend_the_original_grant() {
    exercise(AfterRefusal::Expire).await;
}

#[tokio::test]
async fn live_renewal_stale_without_exit_proof_fails_closed_at_the_cutoff() {
    exercise(AfterRefusal::Replace).await;
}

#[tokio::test]
async fn cancellation_while_awaiting_original_exit_reaps_before_the_cutoff() {
    exercise(AfterRefusal::Cancel).await;
}

/// The read is never let through: a cancel that waited for it would let the
/// paused clock run past the observation.
#[tokio::test]
async fn cancellation_during_the_advisory_read_reaps_without_waiting_for_it() {
    exercise(AfterRefusal::CancelDuringRead).await;
}

#[tokio::test]
async fn exit_during_not_started_grace_confirms_and_finishes_once() {
    exercise(AfterRefusal::Exit).await;
}

#[tokio::test]
async fn exit_confirmation_expires_at_the_original_renewal_cutoff() {
    exercise(AfterRefusal::ExitExpire).await;
}

async fn exercise(after: AfterRefusal) {
    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let (owner, _) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let scenario = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let control = child.control.await.unwrap();
        let (notify, mut refused) = tokio::sync::mpsc::unbounded_channel();
        *control.seams.supervision_events.lock().unwrap() = Some(notify);
        let effects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed_effects = effects.clone();
        *control.seams.criteria_before_run.lock().unwrap() = Some(Box::new(move || {
            observed_effects.fetch_add(1, Ordering::SeqCst);
        }));
        let launch = held.recv().await.unwrap();
        let signals = launch.reap_faults();
        launch.proceed();
        assert!(matches!(refused.recv().await, Some(SupervisionEvent::InitialConfirmed(_))));
        assert!(matches!(refused.recv().await, Some(SupervisionEvent::ReleaseChecked(_))));
        let (lease, proof) = child.proof.await.unwrap();
        let proof = proof.unwrap();
        marker(root, "original.ready", b"ready").await;

        let stale_retry = matches!(
            after,
            AfterRefusal::Replace | AfterRefusal::Cancel | AfterRefusal::CancelDuringRead
        );
        let revocation = stale_retry.then(|| lease.clone());
        let (release, writer, queued) = park_writer(owner.storage.clone(), revocation).await;
        let result = job.wait();
        tokio::pin!(result);
        let (refused_lease, cutoff) = tokio::select! {
            Some(SupervisionEvent::LiveRefused(lease, cutoff)) = refused.recv() => (lease, cutoff),
            ended = &mut result => panic!("child settled before grace: {:?}", ended.unwrap().typed()),
        };
        assert_eq!(refused_lease, lease);
        let retry_barrier = if stale_retry {
            let (entered, waiting) = oneshot::channel();
            let (proceed, release) = oneshot::channel();
            *control.seams.before_live_renewal.lock().unwrap() = Some((entered, release));
            Some((waiting, proceed))
        } else {
            None
        };
        assert_eq!(proof.state(), Proof::Pending);
        assert_eq!(signals.signals_sent(), 0);
        assert_eq!(
            owner
                .storage
                .read(caller())
                .await
                .unwrap()
                .read_lease(ORIGINAL_TASK)
                .await
                .unwrap(),
            Some(lease.clone()),
        );

        drop(child.trigger);
        let exiting = matches!(after, AfterRefusal::Exit | AfterRefusal::ExitExpire);
        if exiting {
            std::fs::write(root.join("original.exit"), []).unwrap();
            let mut submitted = 0;
            loop {
                let event = tokio::select! {
                    event = refused.recv() => event.expect("original completion attempt"),
                    ended = &mut result => panic!("finished without a refused completion: {:?}", ended.unwrap().typed()),
                };
                match event {
                    SupervisionEvent::CompletionSubmitted(observed) => {
                        assert_eq!(observed, lease);
                        submitted += 1;
                    }
                    SupervisionEvent::CompletionRefused(observed) => {
                        assert_eq!(observed, lease);
                        break;
                    }
                    _ => {}
                }
            }
            assert_eq!(submitted, 1);
            assert!(matches!(proof.state(), Proof::Reaped(_)));
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        }

        if matches!(after, AfterRefusal::Expire | AfterRefusal::ExitExpire) {
            if !exiting {
                assert!(matches!(refused.recv().await, Some(SupervisionEvent::LiveRefused(..))));
            }
            tokio::time::pause();
            tokio::time::advance(cutoff - tokio::time::Instant::now()).await;
            tokio::time::resume();
            let result = if exiting {
                tokio::select! {
                    biased;
                    event = refused.recv() => {
                        assert!(event.is_none(), "completion resubmitted at the original cutoff");
                        result.await
                    }
                    ended = &mut result => ended,
                }
            } else {
                result.await
            }.unwrap();
            assert_eq!(
                result.typed(),
                Settled::Failed(Failure::Store(Store::Backend(Core::DomainOther(
                    "supervised lease renewal deadline elapsed".into(),
                )))),
            );
            assert_eq!(signals.signals_sent(), usize::from(!exiting));
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            assert!(!std::iter::from_fn(|| refused.try_recv().ok()).any(|event|
                matches!(event, SupervisionEvent::CompletionSubmitted(_))));
            drop(release);
            writer.await.unwrap();
            futures::future::join_all(queued).await;
            // Read using the writer's clock after artificial Tokio advancement.
            assert_eq!(
                owner.storage.transaction(caller(), Lane::Claims, |unit| {
                    unit.get_lease(ORIGINAL_TASK)
                }).await.unwrap(),
                Some(lease),
            );
            return;
        }

        drop(release);
        writer.await.unwrap();
        futures::future::join_all(queued).await;
        if let Some((waiting, proceed)) = retry_barrier {
            waiting.await.unwrap();
            assert!(owner.storage.transaction(caller(), Lane::Claims, |unit| {
                unit.get_lease(ORIGINAL_TASK)
            }).await.unwrap().is_none());
            assert_eq!(proof.state(), Proof::Pending);
            let held_read = matches!(after, AfterRefusal::CancelDuringRead).then(|| {
                let (entered, waiting) = oneshot::channel();
                let (proceed, release) = oneshot::channel();
                *control.seams.before_cancel_advisory.lock().unwrap() = Some((entered, release));
                (waiting, proceed)
            });
            proceed.send(()).unwrap();
            let Some(SupervisionEvent::AwaitingOriginalExit(exit_cutoff)) = refused.recv().await else {
                panic!("expected a passive wait for proof after StaleEpoch");
            };
            assert_eq!(exit_cutoff, cutoff);
            assert_eq!(proof.state(), Proof::Pending);
            assert_eq!(signals.signals_sent(), 0);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            // The sender is kept, so the read stays held until the worker drops it.
            let _held_read = match held_read {
                Some((waiting, proceed)) => {
                    waiting.await.unwrap();
                    Some(proceed)
                }
                None => None,
            };
            let cancelled = matches!(
                after,
                AfterRefusal::Cancel | AfterRefusal::CancelDuringRead
            );
            tokio::time::pause();
            let terminal = if cancelled {
                assert!(owner.lifecycle.cancel(ORIGINAL_TASK).await);
                // Bound the observation in virtual time while the child stays live.
                tokio::time::timeout(std::time::Duration::from_secs(1), refused.recv())
                    .await
                    .ok()
                    .flatten()
            } else {
                tokio::time::advance(cutoff.saturating_duration_since(tokio::time::Instant::now())).await;
                refused.recv().await
            };
            let reap = if terminal.is_some() {
                refused.recv().await
            } else {
                None
            };
            tokio::time::resume();
            let Some(SupervisionEvent::LiveTerminal(refused_at)) = terminal else {
                panic!("expected the terminal live refusal before the cancellation observation timed out");
            };
            if cancelled {
                assert!(refused_at < cutoff);
            } else {
                assert!(refused_at >= cutoff);
            }
            let Some(SupervisionEvent::Reaping(reaped, reap_started_at)) = reap else {
                panic!("expected the immediate reap of the original");
            };
            assert_eq!(&reaped, proof.identity());
            if cancelled {
                assert!(reap_started_at < cutoff);
            } else {
                assert_eq!(reap_started_at, refused_at);
            }
            let result = result.await.unwrap();
            assert_eq!(result.typed(), Settled::Failed(Failure::Store(Store::StaleEpoch)));
            if !cancelled {
                assert_eq!(signals.signals_sent(), 1);
            }
            assert!(matches!(proof.state(), Proof::Reaped(_)));
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            let snapshot = control.seams.renewal.snapshot();
            assert_eq!(snapshot.attempts, 2);
            assert_eq!(snapshot.reaps.len(), 1);
            assert_eq!(snapshot.reaps[0].cancelled, cancelled);
            assert_eq!(
                snapshot.reaps[0].renewal,
                Some(crate::container::restart_authority::renewal_witness::Cause::OtherStore),
            );
            return;
        }

        if matches!(after, AfterRefusal::Renew) {
            control.seams.renewal.entered().await;
            // Synchronize with the completed renewal before letting the
            // child exit. Callback entry alone is not a receipt.
            owner.storage.transaction(caller(), Lane::Claims, |_| Ok(())).await.unwrap();
            assert_eq!(proof.state(), Proof::Pending);
            std::fs::write(root.join("original.exit"), []).unwrap();
        }
        let result = result.await.unwrap();
        if exiting {
            assert_eq!(effects.load(Ordering::SeqCst), 1);
            let events = std::iter::from_fn(|| refused.try_recv().ok()).collect::<Vec<_>>();
            assert!(matches!(events.as_slice(), [SupervisionEvent::CompletionSubmitted(observed)] if *observed == lease));
        }
        assert!(!result.failed(), "{:?}", result.typed());
        assert_eq!(signals.signals_sent(), 0);
        assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, scenario).await;
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    outcome
        .expect("supervision scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

pub(super) type QueuedWrite = futures::future::BoxFuture<'static, ()>;

pub(super) async fn park_writer(
    storage: Arc<SqliteStorage>,
    revoke: Option<Lease>,
) -> (
    std::sync::mpsc::Sender<()>,
    tokio::task::JoinHandle<()>,
    Vec<QueuedWrite>,
) {
    // Fill the real bounded queue behind a parked transaction.
    let (entered, parked) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let active = storage.clone();
    let writer = tokio::spawn(async move {
        active
            .transaction(caller(), Lane::Claims, move |unit| {
                let _ = entered.send(());
                let _ = wait.recv();
                if let Some(lease) = revoke {
                    unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                }
                Ok(())
            })
            .await
            .unwrap();
    });
    parked.await.unwrap();
    let capacity = StorageOptions::default().writer_capacity;
    let mut queued = Vec::with_capacity(capacity);
    for _ in 0..capacity {
        let storage = storage.clone();
        let mut write: QueuedWrite = Box::pin(async move {
            let mut operation = storage.retained_write(caller(), Lane::Claims, None);
            operation
                .attempt(Box::new(|_| Ok(())))
                .await
                .unwrap()
                .result
                .unwrap();
        });
        assert!(futures::poll!(&mut write).is_pending());
        queued.push(write);
    }
    (release, writer, queued)
}

enum InitialRelease {
    AfterSetup(Duration),
    BeforeDeadline,
    AtDeadline,
    Retry,
}

#[tokio::test]
async fn setup_longer_than_half_a_lease_can_release() {
    initial_release(InitialRelease::AfterSetup(Duration::from_secs(61))).await;
}

#[tokio::test]
async fn setup_longer_than_a_lease_can_release_if_the_original_row_remains() {
    initial_release(InitialRelease::AfterSetup(Duration::from_secs(121))).await;
}

#[tokio::test]
async fn initial_release_immediately_before_the_confirmed_deadline_runs() {
    initial_release(InitialRelease::BeforeDeadline).await;
}

#[tokio::test]
async fn initial_release_at_the_confirmed_deadline_reaps_without_a_frame() {
    initial_release(InitialRelease::AtDeadline).await;
}

#[tokio::test]
async fn refused_initial_confirmation_keeps_the_child_held_until_renewal() {
    initial_release(InitialRelease::Retry).await;
}

async fn initial_release(mode: InitialRelease) {
    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let clock = Arc::new(FixedClock::new());
    let engine_clock = clock.clone();
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        deps.clock = engine_clock;
        spool
    }));
    let (owner, _) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let scenario = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let control = child.control.await.unwrap();
        drop(child.trigger);
        let (send, mut events) = tokio::sync::mpsc::unbounded_channel();
        *control.seams.supervision_events.lock().unwrap() = Some(send);
        let (send, boundary) = oneshot::channel();
        let (proceed, wait) = oneshot::channel();
        *control.seams.before_release.lock().unwrap() = Some((send, wait));
        let (send, renewal_boundary) = oneshot::channel();
        let (renew, wait) = oneshot::channel();
        *control.seams.before_start_renewal.lock().unwrap() = Some((send, wait));
        let launch = held.recv().await.unwrap();
        let identity = launch.identity.clone();
        let faults = launch.reap_faults();
        let original = owner
            .storage
            .transaction(caller(), Lane::Claims, |unit| unit.get_lease(ORIGINAL_TASK))
            .await
            .unwrap()
            .unwrap();
        if let InitialRelease::AfterSetup(delay) = mode {
            // The actual claim and child hold have happened, but no renewal or
            // release may use the time that elapsed while the launch was held.
            clock.advance_ms(delay.as_millis().try_into().unwrap());
            tokio::time::pause();
            tokio::time::advance(delay).await;
            tokio::time::resume();
        }
        launch.proceed();
        renewal_boundary.await.unwrap();
        let before = owner
            .storage
            .transaction(caller(), Lane::Claims, |unit| unit.get_lease(ORIGINAL_TASK))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before, original);
        if matches!(mode, InitialRelease::Retry) {
            let (release, writer, queued) = park_writer(owner.storage.clone(), None).await;
            renew.send(()).unwrap();
            assert!(matches!(
                events.recv().await,
                Some(SupervisionEvent::InitialRefused)
            ));
            assert!(faults.release_frames().is_empty());
            assert_eq!(faults.signals_sent(), 0);
            drop(release);
            writer.await.unwrap();
            futures::future::join_all(queued).await;
        } else {
            renew.send(()).unwrap();
        }
        let Some(SupervisionEvent::InitialConfirmed(cutoff)) = events.recv().await else {
            panic!("held child requires a confirmed initial renewal");
        };
        boundary.await.unwrap();
        let renewed = owner
            .storage
            .transaction(caller(), Lane::Claims, |unit| unit.get_lease(ORIGINAL_TASK))
            .await
            .unwrap()
            .unwrap();
        assert!(start::same_lease(&renewed, &original));
        assert_eq!(
            renewed.expires_at,
            clock.now_ms() + orch_core::store::leases::LEASE_MS
        );
        assert!(faults.release_frames().is_empty());
        let expire = matches!(mode, InitialRelease::AtDeadline);
        if matches!(
            mode,
            InitialRelease::BeforeDeadline | InitialRelease::AtDeadline
        ) {
            tokio::time::pause();
            let release_at = if expire {
                cutoff
            } else {
                cutoff - Duration::from_millis(1)
            };
            tokio::time::advance(release_at - tokio::time::Instant::now()).await;
            proceed.send(()).unwrap();
            let checked = events.recv().await;
            assert!(
                matches!(checked, Some(SupervisionEvent::ReleaseChecked(at)) if at == release_at)
            );
            if !expire {
                // Hold the injected clock while the real helper receives the
                // frame and the original payload writes its ready marker.
                let until = std::time::Instant::now() + Duration::from_secs(5);
                while !root.join("original.ready").exists() && std::time::Instant::now() < until {
                    tokio::task::yield_now().await;
                }
            }
            tokio::time::resume();
        } else {
            proceed.send(()).unwrap();
        }
        if expire {
            // The refused release fails the start after its child was reaped:
            // a failed run its finish settles, not a failed worker.
            let refused = job.wait().await.unwrap();
            assert!(
                matches!(refused.typed(), Settled::Finished(_)) && !refused.failed(),
                "{:?}",
                refused.typed()
            );
            assert!(faults.release_frames().is_empty());
            assert_eq!(
                *control.seams.completed_b2_aborts.lock().unwrap(),
                [identity]
            );
            assert!(!root.join("original.ready").exists());
        } else {
            let (lease, proof) = child.proof.await.unwrap();
            assert_eq!(lease, renewed);
            assert_eq!(proof.unwrap().identity(), &identity);
            if matches!(mode, InitialRelease::BeforeDeadline) {
                assert!(root.join("original.ready").exists());
            } else {
                marker(root, "original.ready", b"ready").await;
            }
            if matches!(mode, InitialRelease::AfterSetup(_)) {
                // The startup proof ends at a live payload. Cancel to reap it
                // without running success effects on the advanced fixture clock.
                assert!(owner.lifecycle.cancel(ORIGINAL_TASK).await);
            }
            std::fs::write(root.join("original.exit"), []).unwrap();
            let result = job.wait().await.unwrap();
            if !matches!(mode, InitialRelease::BeforeDeadline) {
                assert!(!result.failed(), "{:?}", result.typed());
            }
            assert_eq!(faults.release_frames(), [identity]);
        }
    })
    .catch_unwind();
    // Includes the test's deliberate 121-second clock jump.
    let outcome = tokio::time::timeout(Duration::from_secs(300), scenario).await;
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    outcome
        .expect("initial release scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

#[tokio::test(start_paused = true)]
async fn blocked_or_late_renewal_cannot_cross_the_grace_deadline() {
    let grant = tokio::time::Instant::now();
    let grace = SupervisionGrace::new(grant);
    assert!(grace.bounded(std::future::pending::<()>()).await.is_err());
    assert_eq!(tokio::time::Instant::now(), grant + SUPERVISION_GRACE);
    let mut polled = false;
    assert!(grace.bounded(async { polled = true }).await.is_err());
    assert!(!polled);
}

#[tokio::test(start_paused = true)]
async fn only_confirmed_renewal_reanchors_grace_and_refusal_waits_a_full_tick() {
    let grant = tokio::time::Instant::now();
    let mut grace = SupervisionGrace::new(grant);
    tokio::time::advance(Duration::from_secs(10)).await;
    let submitted = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(grace.defer(), tokio::time::Instant::now() + RENEWAL_TICK);
    assert_eq!(grace.deadline, grant + SUPERVISION_GRACE);
    grace.confirm_renewal(submitted);
    assert_eq!(grace.deadline, submitted + SUPERVISION_GRACE);
}

// A real clock: a paused one would hide any time added for a free gate.
#[tokio::test]
async fn a_free_gate_leaves_the_grace_cutoff_where_it_was() {
    let grant = tokio::time::Instant::now();
    let mut grace = SupervisionGrace::new(grant);
    let serial = Arc::new(Mutex::new(()));
    let mut left = GATE_WAIT;
    drop(grace.wait_for_gate(&serial, &mut left).await.unwrap());
    assert_eq!(grace.deadline, grant + SUPERVISION_GRACE);
    assert_eq!(left, GATE_WAIT);
}

#[tokio::test(start_paused = true)]
async fn waiting_for_the_gate_spends_no_grace_and_is_capped_in_total() {
    let grant = tokio::time::Instant::now();
    let mut grace = SupervisionGrace::new(grant);
    let serial = Arc::new(Mutex::new(()));
    let mut left = GATE_WAIT;
    let held = serial.lock().await;
    let release = async {
        tokio::time::sleep(Duration::from_secs(40)).await;
        drop(held);
    };
    let (waited, ()) = tokio::join!(grace.wait_for_gate(&serial, &mut left), release);
    drop(waited.unwrap());
    assert_eq!(
        grace.deadline,
        grant + SUPERVISION_GRACE + Duration::from_secs(40)
    );
    // A later wait gets only what the first one left.
    let held = serial.lock().await;
    let asked = tokio::time::Instant::now();
    assert!(grace.wait_for_gate(&serial, &mut left).await.is_err());
    assert_eq!(asked.elapsed(), Duration::from_secs(20));
    drop(held);
}

#[tokio::test]
async fn overload_text_from_a_callback_cannot_supply_a_not_started_receipt() {
    let fixture = BoundFixture::new();
    let (owner, _) = fixture.build(None).await;
    let file = FileStorage::new(fixture.root.path().join("reference"));
    let error = |_: &mut dyn orch_core::store::UnitOfWork| {
        Err::<(), _>(StoreError::Backend(orch_core::Error::other("overloaded")))
    };
    let sql_result =
        observe_not_started(owner.storage.transaction(caller(), Lane::Entities, error)).await;
    let file_result = observe_not_started(file.transaction(caller(), Lane::Entities, error)).await;
    fixture.close(owner).await;
    for (result, receipt) in [sql_result, file_result] {
        assert_eq!(result.unwrap_err().to_string(), "overloaded");
        assert!(!receipt);
    }
}

#[tokio::test]
async fn expired_queued_write_has_a_not_started_receipt() {
    let fixture = BoundFixture::new();
    let (owner, _) = fixture.build(None).await;
    let mut write = owner.storage.retained_write(
        caller(),
        Lane::Entities,
        Some(Instant::now() - Duration::from_secs(1)),
    );
    let (answer, receipt) = observe_not_started(
        write.attempt(Box::new(|_| panic!("expired request entered its callback"))),
    )
    .await;
    drop(write);
    fixture.close(owner).await;
    assert_eq!(answer.unwrap().outcome, WriteOutcome::NotStarted);
    assert!(receipt);
}
