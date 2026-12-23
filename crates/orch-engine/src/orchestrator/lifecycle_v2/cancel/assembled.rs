//! The leased cancellation through the assembled lifecycle entry, behind the
//! claim gate, beside a removal left over from earlier work.
use orch_core::{
    process::{NoopSpawnAdmission, SpawnAdmission},
    store::{Principal, intents::IntentPayload},
};
use orch_domain::RunStatus;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::orchestrator::{
    claim_v2::ClaimRequest,
    lifecycle_v2::{
        assembly::recovery_fixture,
        start::{PrepareOutcome, StartRequest, prepare_start},
    },
};

const AGENT: &str = "assembled-agent";
const TASK: &str = "tsk_asm0037";
const RUN: &str = "run_asm0037";

fn caller() -> Caller {
    Caller {
        project: "synthetic-assembled-cancel".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

#[tokio::test]
async fn assembled_entry_cancels_a_leased_task_and_keeps_the_leftover_removal() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let data = recovery_fixture::data(&root.path().join("data"));
    let engine = recovery_fixture::assembled(root.path(), data, caller()).await;
    // The first admission judges what earlier work left. The execution below
    // is this lifetime's own.
    drop(engine.lifecycle.admit_claim().await.unwrap().unwrap());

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
                "priority": 2, "assignee": AGENT, "depends_on": [],
                "created_at": iso_from_epoch_ms(0), "updated_at": iso_from_epoch_ms(0),
                "attempts": 0, "max_attempts": 3
            }))
            .unwrap();
            unit.create(Entity::Task(Box::new(task)))?;
            unit.add_intent(&IntentPayload::WorkspaceRemove { task: TASK.into() }, 0)?;
            Ok(())
        })
        .await
        .unwrap();
    let Ok(PrepareOutcome::Prepared(claim)) = prepare_start(
        engine.storage.as_ref(),
        caller(),
        StartRequest {
            selection: ClaimRequest {
                task_id: TASK.into(),
                task_revision: Revision::ONE,
                agent_id: AGENT.into(),
                agent_revision: Revision::ONE,
                run_id: RUN.into(),
                now_ms: 1_000,
            },
            explicit: false,
            run_cap: None,
            key: "synthetic-assembled-start".into(),
            request_sha256: "a".repeat(64),
        },
        NoopSpawnAdmission.reserve().await,
        CancellationToken::new(),
    )
    .await
    else {
        panic!("expected a claim")
    };
    let revision = engine
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, RUN)?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                return Err(StoreError::Unrepresentable);
            };
            run.status = RunStatus::Running;
            run.pid = Some(1234);
            run.process_start = Some("synthetic-start".into());
            unit.update(Entity::Run(run), row.revision)?;
            unit.finish_intent(claim.intent.id, 1_000)?;
            Ok(claim.task.revision)
        })
        .await
        .unwrap();
    let cancel = Request {
        task: TASK.into(),
        revision,
        key: "synthetic-assembled-cancel".into(),
    };

    assert_eq!(
        engine
            .lifecycle
            .cancel_unleased(cancel.clone())
            .await
            .unwrap(),
        Outcome::Cancelled
    );
    assert_eq!(
        engine.lifecycle.cancel_unleased(cancel).await.unwrap(),
        Outcome::Replay
    );

    let view = engine.storage.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty());
    let pending: Vec<_> = view
        .read_pending_intents(0, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|intent| intent.payload)
        .collect();
    assert_eq!(
        pending,
        [
            IntentPayload::WorkspaceRemove { task: TASK.into() },
            IntentPayload::ProcessStop { run: RUN.into() },
        ]
    );
    drop(view);
    // The leftover still holds its own task, and no other.
    assert!(matches!(
        engine.lifecycle.admit_task_claim(TASK).await.unwrap(),
        Err(super::super::coordinator::Blocked::Recovery)
    ));
    assert!(
        engine
            .lifecycle
            .admit_task_claim("tsk_elsewhere")
            .await
            .unwrap()
            .is_ok()
    );
    assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
    assert!(!root.path().join("forbidden-marker").exists());
}
