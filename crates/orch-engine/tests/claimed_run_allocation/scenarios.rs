use orch_core::store::{leases::*, *};
use orch_core::test_support::make_run;
use orch_domain::Run;
use std::error::Error;

pub(super) fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
pub(super) fn run(id: &str, task: &str, agent: &str) -> Run {
    Run {
        id: id.into(),
        task_id: task.into(),
        agent_id: agent.into(),
        attempt: 57,
        ..make_run()
    }
}
pub(super) fn granted(outcome: ClaimedRunOutcome) -> (Lease, Record) {
    match outcome {
        ClaimedRunOutcome::Granted { lease, record } => (lease, record),
        ClaimedRunOutcome::Held(lease) => panic!("unexpected holder {lease:?}"),
    }
}
pub(super) async fn allocate(s: &dyn Storage, project: &str, value: Run) -> (Lease, Record) {
    granted(
        s.transaction(owner(project), Lane::Claims, move |u| {
            u.allocate_claimed_run(value, 100)
        })
        .await
        .unwrap(),
    )
}
pub(super) async fn release(s: &dyn Storage, project: &str, lease: &Lease) {
    let lease = lease.clone();
    s.transaction(owner(project), Lane::Claims, move |u| {
        u.release_lease(&lease.task, &lease.lineage, lease.epoch)
    })
    .await
    .unwrap();
}
pub(super) async fn read(s: &dyn Storage, project: &str, id: &str) -> Option<Record> {
    s.read(owner(project))
        .await
        .unwrap()
        .get(EntityKind::Run, id)
        .await
        .unwrap()
}

pub async fn claimed_run_grant_returns_the_lease_and_the_created_record(s: &dyn Storage) {
    let value = run("r", "t", "a");
    let (lease, record) = allocate(s, "p", value.clone()).await;
    assert_eq!(record.entity, Entity::Run(Box::new(value)));
    assert_eq!(record.revision, Revision::ONE);
    assert_eq!(record.position, 1);
    assert_eq!(
        (
            lease.task.as_str(),
            lease.agent.as_str(),
            lease.run.as_str(),
            lease.epoch,
            lease.expires_at
        ),
        ("t", "a", "r", 1, 120100)
    );
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_lease("t")
            .await
            .unwrap(),
        Some(lease)
    );
    assert_eq!(read(s, "p", "r").await, Some(record));
    let (second, record) = allocate(s, "p", run("r2", "t2", "a2")).await;
    assert_eq!((second.epoch, record.position), (1, 2));
}

pub async fn claimed_run_held_returns_the_conflicting_lease_and_consumes_nothing(s: &dyn Storage) {
    let (first, _) = allocate(s, "p", run("r1", "t1", "a1")).await;
    let (second, _) = allocate(s, "p", run("r2", "t2", "a2")).await;
    for (value, expected) in [
        (run("x", "t1", "a2"), first.clone()),   // task wins over agent
        (run("r1", "t3", "a2"), second.clone()), // agent wins over run
        (run("r1", "t3", "a3"), first.clone()),  // run alone
    ] {
        let outcome = s
            .transaction(owner("p"), Lane::Claims, move |u| {
                u.allocate_claimed_run(value, 100)
            })
            .await
            .unwrap();
        assert_eq!(outcome, ClaimedRunOutcome::Held(expected));
    }
    assert!(read(s, "p", "x").await.is_none());
    release(s, "p", &first).await;
    release(s, "p", &second).await;
    let (next, record) = allocate(s, "p", run("r3", "t3", "a3")).await;
    assert_eq!((next.epoch, record.position), (1, 3));
    release(s, "p", &next).await;
    assert_eq!(allocate(s, "p", run("r4", "t1", "a1")).await.0.epoch, 2);
}

pub async fn claimed_run_duplicate_is_refused_and_a_caught_refusal_restores_everything(
    s: &dyn Storage,
) {
    let original = s
        .transaction(owner("p"), Lane::Entities, |u| {
            u.create(Entity::Run(Box::new(run("duplicate", "ordinary", "other"))))
        })
        .await
        .unwrap();
    s.transaction(owner("p"), Lane::Claims, |u| {
        let error = u.allocate_claimed_run(run("duplicate", "t", "a"), 100).unwrap_err();
        assert!(matches!(error, StoreError::AlreadyExists { kind: EntityKind::Run, ref id } if id == "duplicate"));
        assert!(u.get_lease("t")?.is_none());
        u.create(Entity::Run(Box::new(run("unrelated", "other", "other"))))?;
        Ok(())
    }).await.unwrap();
    assert_eq!(read(s, "p", "duplicate").await, Some(original));
    assert!(read(s, "p", "unrelated").await.is_some());
    let (lease, record) = allocate(s, "p", run("ok", "t", "a")).await;
    assert_eq!((lease.epoch, record.position), (1, 3));
    // The failed allocation must not bind the pre-existing ordinary Run.
    let old = read(s, "p", "duplicate").await.unwrap();
    s.transaction(owner("p"), Lane::Entities, move |u| {
        u.update(
            Entity::Run(Box::new(run("duplicate", "reassigned", "reassigned"))),
            old.revision,
        )
    })
    .await
    .unwrap();
}

pub async fn claimed_run_outer_rollback_undoes_a_successful_grant(s: &dyn Storage) {
    let result = s
        .transaction(owner("p"), Lane::Claims, |u| {
            granted(u.allocate_claimed_run(run("r", "t", "a"), 100)?);
            Err::<(), _>(StoreError::StaleEpoch)
        })
        .await;
    assert!(matches!(result, Err(StoreError::StaleEpoch)));
    assert!(read(s, "p", "r").await.is_none());
    assert!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_leases()
            .await
            .unwrap()
            .is_empty()
    );
    let (lease, record) = allocate(s, "p", run("r", "t", "a")).await;
    assert_eq!(
        (lease.epoch, record.position, record.revision),
        (1, 1, Revision::ONE)
    );
}

pub(super) async fn identity_guard(s: &dyn Storage, task: bool, released: bool) {
    let (lease, before) = allocate(s, "p", run("r", "t", "a")).await;
    if released {
        release(s, "p", &lease).await;
    }
    check_guard(s, before, task).await;
}
pub(super) async fn check_guard(s: &dyn Storage, before: Record, task: bool) {
    let Entity::Run(value) = &before.entity else {
        panic!("not a Run")
    };
    let mut changed = value.as_ref().clone();
    if task {
        changed.task_id = "new-task".into();
    } else {
        changed.agent_id = "new-agent".into();
    }
    let revision = before.revision;
    s.transaction(owner("p"), Lane::Entities, move |u| {
        let error = u
            .update(Entity::Run(Box::new(changed)), revision)
            .unwrap_err();
        assert!(matches!(error, StoreError::Unrepresentable));
        assert_eq!(error.to_string(), "input cannot be represented by storage");
        assert_eq!(format!("{error:?}"), "Unrepresentable");
        assert!(error.source().is_none());
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(read(s, "p", &value.id).await, Some(before.clone()));
    let mut same = value.as_ref().clone();
    same.prompt = "updated prompt".into();
    same.attempt = 58;
    let expected = same.clone();
    let updated = s
        .transaction(owner("p"), Lane::Entities, move |u| {
            u.update(Entity::Run(Box::new(same)), revision)
        })
        .await
        .unwrap();
    assert_eq!(updated.entity, Entity::Run(Box::new(expected)));
    assert_eq!(updated.revision, revision.next().unwrap());
    assert_eq!(updated.position, before.position);
    assert_eq!(read(s, "p", &value.id).await, Some(updated));
}
pub async fn claimed_run_task_change_is_refused_while_the_lease_is_held(s: &dyn Storage) {
    identity_guard(s, true, false).await;
}
pub async fn claimed_run_agent_change_is_refused_while_the_lease_is_held(s: &dyn Storage) {
    identity_guard(s, false, false).await;
}
pub async fn claimed_run_task_change_is_refused_after_release(s: &dyn Storage) {
    identity_guard(s, true, true).await;
}
pub async fn claimed_run_agent_change_is_refused_after_release(s: &dyn Storage) {
    identity_guard(s, false, true).await;
}

pub async fn claimed_run_ordinary_runs_stay_unclaimed_and_reassignable(s: &dyn Storage) {
    for claimed in [false, true] {
        let id = if claimed {
            "with-lease"
        } else {
            "without-lease"
        };
        s.transaction(owner("p"), Lane::Claims, move |u| {
            if claimed {
                u.claim_lease(
                    &NewLease {
                        task: "t".into(),
                        agent: "a".into(),
                        run: id.into(),
                    },
                    100,
                )?;
            }
            let record = u.create(Entity::Run(Box::new(run(id, "t", "a"))))?;
            let record = u.update(
                Entity::Run(Box::new(run(id, "changed-task", "a"))),
                record.revision,
            )?;
            u.update(
                Entity::Run(Box::new(run(id, "changed-task", "changed-agent"))),
                record.revision,
            )?;
            Ok(())
        })
        .await
        .unwrap();
        let Entity::Run(value) = read(s, "p", id).await.unwrap().entity else {
            panic!("not a Run")
        };
        assert_eq!(
            (value.task_id.as_str(), value.agent_id.as_str()),
            ("changed-task", "changed-agent")
        );
    }
}

pub async fn claimed_run_stale_tokens_stay_fenced(s: &dyn Storage) {
    let (first, _) = allocate(s, "p", run("r", "t", "a")).await;
    for (lineage, epoch) in [
        ("wrong".to_string(), first.epoch),
        (first.lineage.clone(), first.epoch + 1),
    ] {
        s.transaction(owner("p"), Lane::Claims, move |u| {
            assert!(matches!(
                u.renew_lease("t", &lineage, epoch, 200),
                Err(StoreError::StaleEpoch)
            ));
            assert!(matches!(
                u.release_lease("t", &lineage, epoch),
                Err(StoreError::StaleEpoch)
            ));
            Ok(())
        })
        .await
        .unwrap();
    }
    release(s, "p", &first).await;
    let (next, _) = allocate(s, "p", run("r2", "t", "a")).await;
    s.transaction(owner("p"), Lane::Claims, move |u| {
        assert!(matches!(
            u.renew_lease("t", &first.lineage, first.epoch, 200),
            Err(StoreError::StaleEpoch)
        ));
        assert!(matches!(
            u.release_lease("t", &first.lineage, first.epoch),
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(u.get_lease("t")?, Some(next));
        Ok(())
    })
    .await
    .unwrap();
}

pub async fn claimed_run_projects_are_isolated(s: &dyn Storage) {
    let (first, record) = allocate(s, "p", run("r", "t", "a")).await;
    let (second, twin) = allocate(s, "other", run("r", "t", "a")).await;
    assert_eq!(
        (first.epoch, second.epoch, record.position, twin.position),
        (1, 1, 1, 1)
    );
    release(s, "p", &first).await;
    assert_eq!(
        s.read(owner("other"))
            .await
            .unwrap()
            .read_lease("t")
            .await
            .unwrap(),
        Some(second)
    );
    assert_eq!(allocate(s, "p", run("r2", "t", "a")).await.0.epoch, 2);
}

pub async fn claimed_run_delete_removes_the_binding_and_keeps_the_counters(s: &dyn Storage) {
    let (lease, record) = allocate(s, "p", run("r", "t", "a")).await;
    release(s, "p", &lease).await;
    s.transaction(owner("p"), Lane::Entities, move |u| {
        u.delete(EntityKind::Run, "r", record.revision)
    })
    .await
    .unwrap();
    let (next, record) = allocate(s, "p", run("r2", "t", "a")).await;
    assert_eq!((next.epoch, record.position), (2, 2));
    s.transaction(owner("p"), Lane::Entities, |u| {
        let recreated = u.create(Entity::Run(Box::new(run("r", "new-task", "new-agent"))))?;
        u.update(
            Entity::Run(Box::new(run("r", "changed-task", "changed-agent"))),
            recreated.revision,
        )?;
        Ok(())
    })
    .await
    .unwrap();
}

pub async fn claimed_run_caught_clock_overflow_restores_everything(s: &dyn Storage) {
    s.transaction(owner("p"), Lane::Claims, |u| {
        assert!(matches!(
            u.allocate_claimed_run(run("r", "t", "a"), i64::MAX),
            Err(StoreError::CounterExhausted)
        ));
        assert!(u.get_lease("t")?.is_none());
        u.create(Entity::Run(Box::new(run("other", "other", "other"))))?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(read(s, "p", "r").await.is_none());
    let (lease, record) = allocate(s, "p", run("r", "t", "a")).await;
    assert_eq!((lease.epoch, record.position), (1, 2));
}
