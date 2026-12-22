//! The pause through the assembled lifecycle entry, behind the claim gate.
use orch_core::store::{
    Principal, Revision,
    leases::{ClaimOutcome, NewLease},
    request_keys::KeyCheck,
};

use super::*;
use crate::{
    container::assembly::Inactive,
    orchestrator::lifecycle_v2::assembly::{Request as Dispatch, recovery_fixture},
};

const GOAL: &str = "gol_assembled";
const AGENT: &str = "assembled-agent";
const TASK: &str = "tsk_asm0038";

fn caller() -> Caller {
    Caller {
        project: "synthetic-assembled-pause".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

fn request() -> Request {
    Request {
        goal: GOAL.into(),
        revision: Revision::ONE,
        key: "synthetic-assembled-pause".into(),
    }
}

async fn seeded() -> (tempfile::TempDir, Inactive) {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let data = recovery_fixture::data(&root.path().join("data"));
    let engine = recovery_fixture::assembled(root.path(), data, caller()).await;
    engine
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let goal = serde_json::from_value(serde_json::json!({
                "id": GOAL, "title": "synthetic", "description": "", "status": "active",
                "created_at": iso_from_epoch_ms(0)
            }))
            .unwrap();
            unit.create(Entity::Goal(Box::new(goal)))?;
            Ok(())
        })
        .await
        .unwrap();
    (root, engine)
}

async fn goal_row(engine: &Inactive) -> orch_core::store::Record {
    let view = engine.storage.read(caller()).await.unwrap();
    view.get(EntityKind::Goal, GOAL).await.unwrap().unwrap()
}

#[tokio::test]
async fn assembled_entry_pauses_once_and_dispatch_claims_nothing_it_cancelled() {
    let (root, engine) = seeded().await;
    engine
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let agent = serde_json::from_value(serde_json::json!({
                "id": AGENT, "name": "synthetic", "adapter": "shell", "status": "idle",
                "config": {"command": "printf unexpected > forbidden-marker"},
                "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                    "total_runtime_ms": 0}
            }))
            .unwrap();
            unit.create(Entity::Agent(Box::new(agent)))?;
            let task = serde_json::from_value(serde_json::json!({
                "id": TASK, "title": "synthetic", "description": "", "status": "todo",
                "priority": 2, "assignee": AGENT, "goalId": GOAL, "labels": ["autonomous"],
                "depends_on": [], "created_at": iso_from_epoch_ms(0),
                "updated_at": iso_from_epoch_ms(0), "attempts": 0, "max_attempts": 3
            }))
            .unwrap();
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        })
        .await
        .unwrap();
    // The goal is assigned only now, so that its row has one later revision.
    let row = goal_row(&engine).await;
    let revision = engine
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let Entity::Goal(mut goal) = row.entity else {
                return Err(StoreError::Unrepresentable);
            };
            goal.assignee = Some(AGENT.into());
            Ok(unit.update(Entity::Goal(goal), row.revision)?.revision)
        })
        .await
        .unwrap();
    let pause = Request {
        revision,
        ..request()
    };
    assert_eq!(
        engine.lifecycle.pause_goal(pause.clone()).await.unwrap(),
        Outcome::Paused
    );
    assert_eq!(
        engine.lifecycle.pause_goal(pause).await.unwrap(),
        Outcome::Replay
    );

    for explicit in [false, true] {
        let completion = engine
            .lifecycle
            .dispatch(Dispatch {
                task: TASK.into(),
                agent: AGENT.into(),
                key: format!("synthetic-claim-{explicit}"),
                explicit,
            })
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(completion.blocked(), "{completion:?}");
    }

    let view = engine.storage.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty());
    assert!(matches!(
        view.get(EntityKind::Task, TASK).await.unwrap().unwrap().entity,
        Entity::Task(task) if task.status == TaskStatus::Cancelled
    ));
    drop(view);
    assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
    assert!(!root.path().join("forbidden-marker").exists());
}

#[tokio::test]
async fn assembled_entry_refuses_while_a_prior_lease_awaits_recovery() {
    let (root, engine) = seeded().await;
    engine
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let claim = NewLease {
                task: "prior-task".into(),
                agent: "prior-agent".into(),
                run: "prior-run".into(),
            };
            assert!(matches!(
                unit.claim_lease(&claim, 0)?,
                ClaimOutcome::Granted(_)
            ));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
    drop(engine);
    let data = recovery_fixture::reacquired(&root.path().join("data")).await;
    let engine = recovery_fixture::assembled(root.path(), data, caller()).await;
    assert_eq!(engine.lifecycle.drain().await.restart_remaining(), 1);
    let before = goal_row(&engine).await;

    let outcome = engine.lifecycle.pause_goal(request()).await.unwrap();

    assert_eq!(outcome, Outcome::RecoveryPending);
    assert_eq!(goal_row(&engine).await, before);
    let scope = RequestScope::of(&caller(), &request().key).unwrap();
    let receipt = engine
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            // A stored key would answer replay or mismatch, whatever this hash.
            unit.check_request_key(&scope, "goal.status", &"0".repeat(64), 0)
        })
        .await
        .unwrap();
    assert_eq!(receipt, KeyCheck::New);
    assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
}
