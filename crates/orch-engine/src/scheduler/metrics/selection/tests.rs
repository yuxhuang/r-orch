use std::collections::BTreeSet;
use std::time::Duration;

use orch_core::store::fake::FakeStorage;
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, ConfigEntry, Entity, EntityKind, Lane, Principal, Storage, StorageExt,
};
use orch_core::test_support::{FixedClock, make_agent, make_task};
use orch_domain::TaskStatus::{InProgress, Retrying, Review, Todo};

use super::*;
use crate::joined_controls::Origin;
use crate::scheduler::LegacyScheduler;
use crate::scheduler::stored::{AdmissionPolicy, ClaimAttempt, Pass, Planned};

const DUE: i64 = 5_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Touch {
    Read(u64),
    Decide(i64),
}

#[derive(Clone, Default)]
struct Witness(Arc<Mutex<(u64, Vec<Touch>)>>);

impl MonotonicClock for Witness {
    fn now(&self) -> Duration {
        let mut state = self.0.lock().unwrap();
        let ms = state.0;
        state.1.push(Touch::Read(ms));
        Duration::from_millis(ms)
    }
}

impl Scheduler for Witness {
    fn decide(&self, view: &SchedulerView) -> Decision {
        let mut state = self.0.lock().unwrap();
        state.1.push(Touch::Decide(view.now_ms));
        state.0 += if view.now_ms == DUE { 7 } else { 11 };
        LegacyScheduler.decide(view)
    }
}

fn owner() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    }
}

/// Store the project's run cap as `value`, whether or not it has one.
async fn put_cap(storage: &dyn Storage, value: &'static str) {
    storage
        .transaction(owner(), Lane::Entities, move |unit| {
            let entry = Entity::Config(ConfigEntry {
                key: "run_cap".into(),
                value: value.into(),
            });
            match unit.get(EntityKind::Config, "run_cap")? {
                Some(row) => unit.update(entry, row.revision)?,
                None => unit.create(entry)?,
            };
            Ok(())
        })
        .await
        .expect("the cap is stored");
}

#[tokio::test]
async fn the_joined_plan_records_its_first_decision_and_keeps_the_proposal() {
    let store = FakeStorage::default();
    let task = make_task();
    let agent = make_agent();
    let expected = (task.id.clone(), agent.id.clone());
    store
        .transaction(owner(), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .expect("the planning rows are stored");
    let caller = owner();
    let provider =
        Provider::bind(&store, caller.clone(), AdmissionPolicy::new()).expect("an owner");
    let witness = Witness::default();
    let mut recorder = TickRecorder::new(witness.clone());
    let none = BTreeSet::new();
    let facts = Pass {
        origin: Origin::Automatic,
        controller: None,
        below_disk_floor: false,
        skip_tasks: &none,
        skip_agents: &none,
    };
    let mut pass = recorder.pass();
    for now_ms in [DUE, DUE - 1] {
        let plan = pass
            .plan_admitted(
                &provider,
                witness.clone(),
                PlanInput {
                    caller: &caller,
                    request: Request::Tick,
                    pass: &facts,
                    remote: &[],
                    page_limit: 1,
                    now_ms,
                },
            )
            .await
            .expect("complete planning evidence");
        let AdmittedPlan::Proposed(evidence) = plan else {
            panic!("expected a proposal: {plan:?}")
        };
        assert_eq!(
            (
                evidence.pair.task_id.as_str(),
                evidence.pair.agent_id.as_str()
            ),
            (expected.0.as_str(), expected.1.as_str())
        );
        assert_eq!(
            pass.sample().expect("the first sample stays").duration,
            Duration::from_millis(7)
        );
    }
    assert_eq!(
        witness.0.lock().expect("an unpoisoned witness").1,
        [
            Touch::Read(0),
            Touch::Decide(DUE),
            Touch::Read(7),
            Touch::Decide(DUE - 1)
        ]
    );
}

#[tokio::test]
async fn a_pass_records_its_first_decided_plan_alone() {
    let store = FakeStorage::default();
    let storage: &dyn Storage = &store;
    storage
        .transaction(owner(), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(make_task())))?;
            unit.create(Entity::Agent(Box::new(make_agent())))?;
            Ok(())
        })
        .await
        .expect("seeded");
    let provider = Provider::bind(&store, owner(), AdmissionPolicy::new()).expect("an owner");
    let witness = Witness::default();
    let mut recorder = TickRecorder::new(witness.clone());
    let none = BTreeSet::new();
    let facts = Pass {
        origin: Origin::Automatic,
        controller: None,
        below_disk_floor: false,
        skip_tasks: &none,
        skip_agents: &none,
    };

    // Planning again within a pass, as after a refused pair, is not another tick.
    let mut pass = recorder.pass();
    for now_ms in [DUE, DUE - 1] {
        let planned = pass
            .plan(&provider, witness.clone(), 1, Request::Tick, &facts, now_ms)
            .await
            .expect("complete inputs");
        assert!(matches!(planned, Planned::Decided(_)), "{planned:?}");
    }
    let first = recorder.last().expect("the pass was measured").clone();
    assert_eq!(first.duration, Duration::from_millis(7));
    let mut touches = vec![
        Touch::Read(0),
        Touch::Decide(DUE),
        Touch::Read(7),
        Touch::Decide(DUE - 1),
    ];
    let seen = witness.0.lock().expect("an unpoisoned witness").1.clone();
    assert_eq!(seen, touches);

    // A pass with no tick decision keeps the last good sample: a failed read,
    // a refusal and a launch.
    put_cap(storage, "not a number").await;
    let mut pass = recorder.pass();
    let failed = pass
        .plan(
            &provider,
            witness.clone(),
            1,
            Request::Tick,
            &facts,
            DUE - 1,
        )
        .await;
    assert!(failed.is_err(), "{failed:?}");
    put_cap(storage, "6").await;
    let full = Pass {
        below_disk_floor: true,
        ..facts.clone()
    };
    let refused = pass
        .plan(&provider, witness.clone(), 1, Request::Tick, &full, DUE - 1)
        .await
        .expect("complete inputs");
    assert_eq!(refused, Planned::NotAdmitted);
    let launch = Request::Launch {
        task_id: make_task().id,
        override_retry_wait: false,
    };
    pass.plan(&provider, witness.clone(), 1, launch, &facts, DUE - 1)
        .await
        .expect("complete inputs");
    assert_eq!(recorder.last(), Some(&first));
    touches.push(Touch::Decide(DUE - 1));
    let seen = witness.0.lock().expect("an unpoisoned witness").1.clone();
    assert_eq!(seen, touches);

    // The first plan that is decided is the one measured, also after a failure.
    put_cap(storage, "not a number").await;
    let mut pass = recorder.pass();
    let failed = pass
        .plan(
            &provider,
            witness.clone(),
            1,
            Request::Tick,
            &facts,
            DUE - 1,
        )
        .await;
    assert!(failed.is_err(), "{failed:?}");
    put_cap(storage, "6").await;
    for now_ms in [DUE - 1, DUE] {
        pass.plan(&provider, witness.clone(), 1, Request::Tick, &facts, now_ms)
            .await
            .expect("complete inputs");
    }
    let next = recorder.last().expect("the pass was measured");
    assert_eq!(next.duration, Duration::from_millis(11));
}

#[tokio::test]
async fn stored_selection_records_once_across_writer_refusal() {
    let store = FakeStorage::default();
    let storage: &dyn Storage = &store;
    storage
        .transaction(owner(), Lane::Entities, |unit| {
            for (id, status) in [("tsk_retry", Retrying), ("tsk_review", Review)] {
                let mut task = make_task();
                task.id = id.into();
                task.status = status;
                task.attempts = u32::from(status == Retrying);
                unit.create(Entity::Task(Box::new(task)))?;
            }
            for id in ["agt_z", "agt_a"] {
                let mut agent = make_agent();
                agent.id = id.into();
                agent.name = id.into();
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            unit.put_retry(&Retry {
                task: "tsk_retry".into(),
                attempt: 1,
                due_at: DUE,
                error: "synthetic".into(),
            })?;
            Ok(())
        })
        .await
        .unwrap();

    let before = storage.read(owner()).await.unwrap();
    let task_before = before.get(EntityKind::Task, "tsk_retry").await.unwrap();
    drop(before);

    let provider = Provider::bind(&store, owner(), AdmissionPolicy::new()).unwrap();
    let witness = Witness::default();
    let mut recorder = TickRecorder::new(witness.clone());
    let selection = recorder
        .select(&provider, witness.clone(), 1, Request::Tick, DUE)
        .await
        .unwrap()
        .expect("the retry is due at selection");
    assert_eq!(selection.pair().task_id, "tsk_retry");
    assert_eq!(selection.pair().agent_id, "agt_z");
    let sample = recorder.last().unwrap().clone();
    assert_eq!(sample.duration, Duration::from_millis(7));
    assert_eq!(
        sample.open_tasks.iter().collect::<Vec<_>>(),
        [(Todo, 0), (InProgress, 0), (Retrying, 1), (Review, 1)]
    );

    // The retry is one millisecond early on the writer's wall clock. The
    // scheduler must recheck and refuse, leaving the first decision measured.
    let refusal = provider
        .claim(
            selection,
            owner(),
            "run_refused".into(),
            Arc::new(FixedClock::at(DUE - 1)),
        )
        .await
        .unwrap();
    assert!(matches!(refusal, ClaimAttempt::Stale));
    assert_eq!(recorder.last(), Some(&sample));
    assert_eq!(
        witness.0.lock().unwrap().1,
        [
            Touch::Read(0),
            Touch::Decide(DUE),
            Touch::Read(7),
            Touch::Decide(DUE - 1)
        ]
    );
    let after = storage.read(owner()).await.unwrap();
    assert_eq!(
        after.get(EntityKind::Task, "tsk_retry").await.unwrap(),
        task_before
    );
    assert!(
        after
            .get(EntityKind::Run, "run_refused")
            .await
            .unwrap()
            .is_none()
    );
    assert!(after.read_leases().await.unwrap().is_empty());
    drop(after);

    assert!(
        recorder
            .select(&provider, witness, 1, Request::Tick, DUE - 1)
            .await
            .unwrap()
            .is_none()
    );
    let next = recorder.last().unwrap();
    assert_eq!(next.duration, Duration::from_millis(11));
    assert_eq!(next.open_tasks, sample.open_tasks);
}
