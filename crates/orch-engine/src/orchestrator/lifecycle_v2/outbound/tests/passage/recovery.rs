use super::*;
use orch_core::store::{
    finish::{FinishOutcome, RunFinish, TaskFinish},
    leases::restart::ReservationClose,
};
#[derive(Clone, Copy)]
enum Settlement {
    Live { commit: bool },
    Missing { commit: bool },
    Unknown(CommitFault),
}

impl Settlement {
    fn durable(self) -> bool {
        matches!(
            self,
            Self::Live { commit: true }
                | Self::Missing { commit: true }
                | Self::Unknown(CommitFault::CommittedUnknown)
        )
    }

    fn rolls_back_in_callback(self) -> bool {
        matches!(
            self,
            Self::Live { commit: false } | Self::Missing { commit: false }
        )
    }
}

fn successor_session(previous: &RestartSession, current: &RestartSession) {
    assert_eq!(current.previous, Some(previous.sequence));
    assert!(current.sequence > previous.sequence);
    assert_eq!(current.lineage, previous.lineage);
    assert_ne!(current.identity, previous.identity);
}

async fn retire_original(storage: &dyn Storage, session: RestartSession, staged: &Created) {
    let original = staged.reservation.clone();
    let Entity::Task(task) = &staged.task.entity else {
        unreachable!()
    };
    let mut next = *task.clone();
    next.status = TaskStatus::Cancelled;
    let finish = RunFinish {
        run: original.lease.run.clone(),
        lineage: original.lease.lineage.clone(),
        epoch: original.lease.epoch,
        outcome: RunOutcome {
            status: orch_domain::RunStatus::Cancelled,
            finished_at: orch_core::clock::iso_from_epoch_ms(NOW),
            error: None,
            error_kind: None,
            tokens: None,
        },
        usage: Default::default(),
        result: None,
        task: Some(TaskFinish {
            next,
            expected: staged.task.revision,
        }),
        agent: None,
        retry: None,
        totals: Default::default(),
        remove_workspace: false,
    };
    let settled = storage
        .transaction(caller(), Lane::Entities, move |unit| {
            assert_eq!(unit.get_restart_session()?.as_ref(), Some(&session));
            unit.close_peer(&session, &original, &finish, NOW)
        })
        .await
        .unwrap();
    assert!(matches!(settled, ReservationClose::Settled(result)
        if matches!(*result, FinishOutcome::Finished(_))));
}

async fn recovery(settlement: Settlement) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let (owner, faults) = open(root, data.clone()).await;
    let link = install(&owner).await;
    let task = seed(owner.storage.as_ref(), TASK).await;
    let baseline = rows(owner.storage.as_ref(), TASK, ORIGINAL).await;
    let first = head(owner.storage.as_ref()).await;

    // Single-thread executor: receiving stage runs only after the phase's
    // Claims future yields, while the real writer still waits for release.
    let (job, staged, release, exited) =
        stage_claim(&owner, &task, settlement.rolls_back_in_callback());
    let (staged, issued) = within(staged).await.unwrap();
    assert_eq!(first, issued);
    assert_eq!(staged.reservation.session, issued.sequence);
    assert_eq!(staged.reservation.lease, staged.lease);
    assert!(
        matches!(&staged.run.entity, Entity::Run(run) if run.status == orch_domain::RunStatus::Preparing)
    );
    assert_eq!(rows(owner.storage.as_ref(), TASK, ORIGINAL).await, baseline);

    if matches!(settlement, Settlement::Missing { .. }) {
        owner.peer.abandon();
        assert!(matches!(
            within(job.wait()).await,
            Err(runtime::Error::Stopped)
        ));
        let joined = within(owner.peer.shutdown()).await;
        assert!(
            matches!(joined.as_slice(), [Err(error)] if error.is_cancelled()),
            "{joined:?}"
        );
        assert_unsent(&link);
        release.send(()).unwrap();
        within(exited).await.unwrap();
    } else {
        if let Settlement::Unknown(fault) = settlement {
            faults.arm(fault).unwrap();
        }
        release.send(()).unwrap();
        within(exited).await.unwrap();
        let result = within(job.wait()).await.unwrap();
        let joined = within(owner.peer.shutdown()).await;
        assert!(matches!(joined.as_slice(), [Ok(phase)] if Arc::ptr_eq(phase, &result)));
        match settlement {
            Settlement::Live { commit: true } => {
                let made = created(&result);
                assert_eq!(made.reservation, staged.reservation);
                assert_send(&link, ORIGINAL, "w-agent");
            }
            Settlement::Live { commit: false } => {
                assert!(
                    matches!(
                        result.as_ref(),
                        Err(runtime::Error::Store(StoreError::Unrepresentable))
                    ),
                    "{result:?}"
                );
                assert_unsent(&link);
            }
            Settlement::Unknown(_) => {
                assert!(
                    matches!(
                        result.as_ref(),
                        Err(runtime::Error::Store(StoreError::Backend(_)))
                    ),
                    "{result:?}"
                );
                assert_unsent(&link);
            }
            Settlement::Missing { .. } => unreachable!(),
        }
    }
    close(owner, link, data, root).await;

    let mut data = acquire(root);
    let (mut owner, _) = open(root, data.clone()).await;
    let mut link = install(&owner).await;
    let mut current = head(owner.storage.as_ref()).await;
    successor_session(&first, &current);
    let recovered = rows(owner.storage.as_ref(), TASK, ORIGINAL).await;
    let receipt = owner
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let scope = RequestScope::of(unit.caller(), &full(ORIGINAL_KEY))?;
            let hash = crate::container::held_launch::request_hash(b"original");
            unit.check_request_key(&scope, "run.start", &hash, NOW)
        })
        .await
        .unwrap();
    assert_eq!(
        receipt,
        if settlement.durable() {
            KeyCheck::Replay(ORIGINAL.into())
        } else {
            KeyCheck::New
        }
    );
    if settlement.durable() {
        assert_present(&recovered, &staged);
        let lookups = Arc::new(Lookups {
            storage: owner.storage.clone(),
            trace: Default::default(),
            hold: Mutex::new(None),
        });
        let directory = Directory::new(vec![projection()]);
        let outbound = outbound(&owner, lookups.clone(), directory.clone());
        assert_eq!(
            outbound
                .dispatch(request(TASK, REMOTE, "recovery-refusal", false))
                .await
                .unwrap(),
            Dispatched::Blocked("recovery")
        );
        assert!(lookups.saw(Lookup::Return(1)), "first lookup must return");
        // SR-1: the gate looks for a receipt before Recovery refuses.
        assert!(
            lookups.saw(Lookup::Return(2)),
            "the lookup at the gate must return"
        );
        assert!(
            !lookups.saw(Lookup::Enter(3)),
            "Recovery must refuse before a third lookup"
        );
        assert_eq!(directory.observations.load(Ordering::SeqCst), 0);
        assert!(link.calls().is_empty());
        drop(outbound);

        owner.peer.shutdown().await;
        assert_eq!(owner.lifecycle.shutdown().await.restart_remaining(), 1);
        retire_original(owner.storage.as_ref(), current.clone(), &staged).await;
        let retired = rows(owner.storage.as_ref(), TASK, ORIGINAL).await;
        assert!(retired.leases.is_empty() && retired.discovery.is_empty());
        assert!(matches!(retired.reservation.as_ref(), Some(record)
            if record.reservation == staged.reservation && record.state == PeerReservationState::Closed));
        assert!(
            matches!(&retired.task.entity, Entity::Task(task) if task.status == TaskStatus::Cancelled)
        );
        assert!(
            matches!(&retired.run.as_ref().unwrap().entity, Entity::Run(run) if run.status == orch_domain::RunStatus::Cancelled)
        );
        close(owner, link, data, root).await;
        data = acquire(root);
        owner = open(root, data.clone()).await.0;
        let third = head(owner.storage.as_ref()).await;
        successor_session(&current, &third);
        current = third;
        assert_eq!(rows(owner.storage.as_ref(), TASK, ORIGINAL).await, retired);
        link = install(&owner).await;
    } else {
        assert_eq!(recovered, baseline);
    }

    let outbound = outbound(
        &owner,
        owner.storage.clone(),
        Directory::new(vec![projection()]),
    );
    let dispatched =
        within(outbound.dispatch(request(TASK, REMOTE, "successor", settlement.durable())))
            .await
            .unwrap();
    let Dispatched::Submitted {
        task,
        run,
        agent,
        alias,
        epoch,
    } = dispatched
    else {
        panic!("fresh successor did not submit: {dispatched:?}");
    };
    assert_eq!(
        (task.as_str(), run.as_str(), agent.as_str(), alias.as_str()),
        (TASK, "run_0000001", REMOTE, ALIAS)
    );
    if settlement.durable() {
        assert!(epoch > staged.lease.epoch);
    }
    let joined = owner.peer.shutdown().await;
    assert!(matches!(joined.as_slice(), [Ok(phase)] if created(phase).lease.run == run));
    let Ok(phase) = &joined[0] else {
        unreachable!()
    };
    let successor = created(phase);
    assert_eq!(successor.reservation.session, current.sequence);
    assert_eq!(successor.lease.epoch, epoch);
    assert_present(&rows(owner.storage.as_ref(), TASK, &run).await, successor);
    assert_send(&link, &run, "w-agent");
    drop(outbound);
    close(owner, link, data, root).await;
}

#[tokio::test]
async fn live_commit_is_known_and_reopens_with_the_exact_original() {
    recovery(Settlement::Live { commit: true }).await;
}

#[tokio::test]
async fn live_callback_error_is_known_and_reopens_without_the_original() {
    recovery(Settlement::Live { commit: false }).await;
}

#[tokio::test]
async fn cancelled_phase_can_commit_without_submitting_and_reopens_with_the_original() {
    recovery(Settlement::Missing { commit: true }).await;
}

#[tokio::test]
async fn cancelled_phase_can_roll_back_and_reopen_without_the_original() {
    recovery(Settlement::Missing { commit: false }).await;
}

#[tokio::test]
async fn unknown_commit_error_reopens_with_the_original() {
    recovery(Settlement::Unknown(CommitFault::CommittedUnknown)).await;
}

#[tokio::test]
async fn unknown_rollback_reports_the_same_error_and_reopens_without_the_original() {
    recovery(Settlement::Unknown(CommitFault::RolledBackUnknown)).await;
}
