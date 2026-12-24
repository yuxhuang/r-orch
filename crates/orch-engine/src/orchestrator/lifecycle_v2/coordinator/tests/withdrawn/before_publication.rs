//! Claims already queued at the serial gate when a released child has no
//! published supervision yet.

use super::*;

#[derive(Clone, Copy, Debug)]
enum Cut {
    BeforeRelease,
    BeforeDelivery,
    AfterDelivery,
}

struct Starting {
    job: Job,
    control: Arc<Control>,
    launch: LaunchRecord,
    resume: oneshot::Sender<()>,
    lease: Lease,
    running: Record,
}

async fn starting(rig: &Entries, cut: Cut) -> Starting {
    let runtime = rig.lifecycle.runtime();
    let (reached, parked) = oneshot::channel();
    let (resume, wait) = oneshot::channel();
    let (launch, launched) = oneshot::channel();
    runtime
        .bound_test
        .as_ref()
        .unwrap()
        .controls
        .lock()
        .unwrap()
        .insert(
            TASK.into(),
            Box::new(move |control| {
                let seam = match cut {
                    Cut::BeforeRelease => &control.seams.before_release,
                    Cut::BeforeDelivery => &control.seams.before_delivery,
                    Cut::AfterDelivery => &control.seams.after_delivery,
                };
                *seam.lock().unwrap() = Some((reached, wait));
                *control.seams.launch_observer.lock().unwrap() = Some(launch);
            }),
        );
    let (job, control) = rig.running(TASK, AGENT, "starting").await;
    within("start parked before supervision publication", parked)
        .await
        .unwrap();
    let (launch, _) = within("original launch record", launched).await.unwrap();
    let view = rig.held.storage.read(caller()).await.unwrap();
    let lease = view.read_lease(TASK).await.unwrap().unwrap();
    let running = view
        .get(EntityKind::Run, &lease.run)
        .await
        .unwrap()
        .unwrap();
    let settlement = launch.settle_within(Duration::ZERO).await;
    let LaunchSettlement::Uncertain {
        pid: Some(pid),
        state: Proof::Pending,
    } = settlement
    else {
        panic!("expected the original child pending at {cut:?}: {settlement:?}");
    };
    assert!(matches!(&running.entity, Entity::Run(run)
        if run.status == RunStatus::Running && run.pid == Some(pid) && run.process_start.is_some()));
    if matches!(cut, Cut::BeforeRelease) {
        assert!(!rig.root.path().join(format!("up-{AGENT}")).exists());
    } else {
        rig.up(AGENT).await;
    }
    assert!(control.supervision().is_none());
    assert!(!runtime.continuations.claims_held());
    assert!(runtime.serial.try_lock().is_err());
    Starting {
        job,
        control,
        launch,
        resume,
        lease,
        running,
    }
}

async fn assert_original_reaped(rig: &Entries, launch: &LaunchRecord) {
    assert!(matches!(
        launch.settle_within(WAIT).await,
        LaunchSettlement::Reaped(_)
    ));
    within("native worker returns its admission", async {
        while !rig.work.is_idle() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn loss(kind: &str, cut: Cut) {
    let rig = entries(kind, None, Duration::from_secs(2)).await;
    let runtime = rig.lifecycle.runtime();
    let latch = rig.manager.reap_faults().arm_publication_latch();
    let _release = latch.release_on_drop();
    let Starting {
        job,
        control,
        launch,
        resume,
        lease,
        running,
    } = starting(&rig, cut).await;
    let next_before = rig.revision(EntityKind::Task, NEXT).await;
    let third_before = rig.revision(EntityKind::Task, THIRD).await;
    let idle_before = rig.revision(EntityKind::Agent, IDLE).await;
    let mut outbound = std::pin::pin!(rig.lifecycle.admit_task_claim(THIRD));
    assert!(futures::poll!(outbound.as_mut()).is_pending());
    let local = rig.queued(NEXT, IDLE, "local-contender").await;

    // Before delivery an abort drops the continuation. After delivery, closing
    // the test barrier unwinds the worker with the delivered child in hand.
    // Both paths destroy the owner of the gate without returning a start result.
    let worker = job.worker.as_ref().unwrap().clone();
    if matches!(cut, Cut::AfterDelivery) {
        drop(resume);
    } else {
        worker.abort();
    }
    assert!(matches!(
        within("lost worker response", job.wait()).await,
        Err(Error::WorkerLost)
    ));
    within("lost worker dropped its start future", async {
        while !worker.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await;

    // No join, drain or dispatch has classified the loss. Both claims were
    // already waiting before it, and neither can write while reap proof is held.
    let outbound = within("outbound admission before join", outbound).await;
    let outbound = outbound.map(|admission| admission.map(drop));
    let local = within("local admission before join", local.wait())
        .await
        .unwrap();
    assert!(!runtime.admission_failed());
    assert!(control.supervision().is_none());
    assert!(matches!(
        launch.settle_within(Duration::ZERO).await,
        LaunchSettlement::Uncertain {
            state: Proof::Pending,
            ..
        }
    ));
    let next_after = rig.revision(EntityKind::Task, NEXT).await;
    let third_after = rig.revision(EntityKind::Task, THIRD).await;
    let idle_after = rig.revision(EntityKind::Agent, IDLE).await;

    latch.release();
    assert_original_reaped(&rig, &launch).await;
    let report = within("join and drain after original reap", runtime.shutdown()).await;
    assert_eq!(report.failed, 1);
    let view = rig.held.storage.read(caller()).await.unwrap();
    assert_eq!(view.read_lease(TASK).await.unwrap(), Some(lease.clone()));
    let after = view
        .get(EntityKind::Run, &lease.run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.revision, running.revision);
    assert_eq!(after.entity, running.entity);
    assert!(
        matches!(outbound, Err(Error::Stopped))
            && matches!(local.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
        "{kind} {cut:?}: outbound={outbound:?}, local={local:?}",
    );
    assert_eq!(
        (next_after, third_after, idle_after),
        (next_before, third_before, idle_before)
    );
    assert_eq!(rig.status(NEXT).await, TaskStatus::Todo);
    assert_eq!(rig.status(THIRD).await, TaskStatus::Todo);
}

#[derive(Clone, Copy, Debug)]
enum Handoff {
    Finished,
    CancelledInDelivery,
    LostWhileHeld,
}

async fn healthy_admission(kind: &str, handoff: Handoff) {
    let rig = entries(kind, None, Duration::from_secs(2)).await;
    let runtime = rig.lifecycle.runtime();
    let cut = match handoff {
        Handoff::Finished => Cut::AfterDelivery,
        Handoff::CancelledInDelivery => Cut::BeforeDelivery,
        Handoff::LostWhileHeld => Cut::BeforeRelease,
    };
    let Starting {
        job,
        control,
        launch,
        resume,
        lease,
        ..
    } = starting(&rig, cut).await;
    let mut outbound = std::pin::pin!(rig.lifecycle.admit_task_claim(THIRD));
    assert!(futures::poll!(outbound.as_mut()).is_pending());
    let local = rig.queued(NEXT, IDLE, "local-contender").await;

    match handoff {
        Handoff::Finished => resume.send(()).unwrap(),
        Handoff::CancelledInDelivery => {
            assert!(runtime.cancel(TASK).await);
            resume.send(()).unwrap();
        }
        Handoff::LostWhileHeld => job.worker.as_ref().unwrap().abort(),
    }
    let outbound = within("unrelated outbound admission", outbound)
        .await
        .unwrap()
        .unwrap();
    drop(outbound);
    let local = within("unrelated local finish", local.wait())
        .await
        .unwrap();
    assert!(
        matches!(
            local.as_ref(),
            Ok(Outcome::Finished(Disposition::Committed))
        ),
        "{local:?}"
    );
    assert!(!runtime.continuations.claims_held());
    assert!(!runtime.admission_failed());
    match handoff {
        Handoff::Finished => {
            assert!(start::same_lease(
                &control.supervision().unwrap().lease,
                &lease
            ));
            assert!(matches!(
                launch.settle_within(Duration::ZERO).await,
                LaunchSettlement::Uncertain {
                    state: Proof::Pending,
                    ..
                }
            ));
            std::fs::write(rig.root.path().join("release"), []).unwrap();
            let result = within("original finishes", job.wait()).await.unwrap();
            assert!(
                matches!(
                    result.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{result:?}"
            );
        }
        Handoff::CancelledInDelivery => {
            let result = within("cancelled delivery settles", job.wait())
                .await
                .unwrap();
            assert!(
                matches!(result.as_ref(), Ok(Outcome::Cancelled)),
                "{result:?}"
            );
            assert!(control.supervision().is_none());
        }
        Handoff::LostWhileHeld => {
            assert!(matches!(
                within("lost held worker", job.wait()).await,
                Err(Error::WorkerLost)
            ));
            assert!(!rig.root.path().join(format!("up-{AGENT}")).exists());
        }
    }
    assert_original_reaped(&rig, &launch).await;
    let expected = match handoff {
        Handoff::Finished => RunStatus::Succeeded,
        Handoff::CancelledInDelivery => RunStatus::Cancelled,
        Handoff::LostWhileHeld => RunStatus::Running,
    };
    let view = rig.held.storage.read(caller()).await.unwrap();
    let row = view
        .get(EntityKind::Run, &lease.run)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(row.entity, Entity::Run(run) if run.status == expected));
    assert_eq!(
        view.read_lease(TASK).await.unwrap().is_some(),
        matches!(handoff, Handoff::LostWhileHeld),
    );
    let report = within("shutdown", runtime.shutdown()).await;
    assert_eq!(
        report.failed,
        usize::from(matches!(handoff, Handoff::LostWhileHeld))
    );
    assert!(rig.work.is_idle());
}

held_on_both_stores! {
    abort_before_delivery_refuses_both_queued_claims: loss(Cut::BeforeDelivery);
    unwind_after_delivery_refuses_both_queued_claims: loss(Cut::AfterDelivery);
    normal_publication_admits_both_queued_claims: healthy_admission(Handoff::Finished);
    cancelled_delivery_admits_both_queued_claims: healthy_admission(Handoff::CancelledInDelivery);
    abort_before_release_preserves_queued_admission: healthy_admission(Handoff::LostWhileHeld);
}
