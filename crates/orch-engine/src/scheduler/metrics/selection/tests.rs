use std::time::Duration;

use orch_core::store::fake::FakeStorage;
use orch_core::store::retries::Retry;
use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, StorageExt};
use orch_core::test_support::{FixedClock, make_agent, make_task};
use orch_domain::TaskStatus::{InProgress, Retrying, Review, Todo};

use super::*;
use crate::scheduler::LegacyScheduler;
use crate::scheduler::stored::{AdmissionPolicy, ClaimAttempt};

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

    let provider = Provider::bind(storage, owner(), AdmissionPolicy::new()).unwrap();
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
