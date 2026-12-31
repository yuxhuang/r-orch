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

// V-C2: these orders have their own SQLite writers. A local start must reach
// the disk gate in the same assembly before we exercise any of the orders.
mod low_space {
    use std::{
        path::{Path, PathBuf},
        sync::Mutex,
        time::Duration,
    };

    use super::*;
    use crate::{
        attention::inputs::DiskProbe,
        disk_floor::FilesystemSpace,
        orchestrator::lifecycle_v2::{
            assembly::{self, admission::DiskAdmission, recovery_fixture::SqliteStorage},
            coordinator::{self, Blocked, rows},
        },
    };
    use orch_core::{
        store::{Filter, intents::Intent, retries::Retry},
        test_support::{assert_hermetic, make_agent, make_task},
    };
    use orch_domain::WorkspaceMode;

    const COMPETING_TASK: &str = "tsk_asm0038";
    const COMPETING_AGENT: &str = "agt_asm0038";
    const GIB: u64 = 1024 * 1024 * 1024;

    struct Space {
        available: u64,
        paths: Mutex<Vec<PathBuf>>,
    }

    #[async_trait::async_trait]
    impl DiskProbe for Space {
        async fn space(&self, path: &Path) -> std::io::Result<FilesystemSpace> {
            self.paths.lock().expect("disk samples").push(path.into());
            Ok(FilesystemSpace {
                available_bytes: self.available,
                total_bytes: 20 * GIB,
            })
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Order {
        TodoCancel,
        RunningCancel,
        BusyStop,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Stored {
        task: Record,
        agent: Record,
        runs: Vec<Record>,
        leases: Vec<Lease>,
        retry: Option<Retry>,
        intents: Vec<Intent>,
    }

    async fn read(store: &SqliteStorage) -> Stored {
        let view = store
            .read(caller())
            .await
            .expect("read the invented project");
        Stored {
            task: view
                .get(EntityKind::Task, TASK)
                .await
                .expect("task read")
                .expect("target task"),
            agent: view
                .get(EntityKind::Agent, AGENT)
                .await
                .expect("agent read")
                .expect("target agent"),
            runs: rows(
                view.as_ref(),
                Filter::Runs {
                    task: None,
                    agent: None,
                    finished_since: None,
                },
            )
            .await
            .expect("all runs"),
            leases: view.read_leases().await.expect("all leases"),
            retry: view.read_retry(TASK).await.expect("target retry"),
            intents: view
                .read_pending_intents(0, 10)
                .await
                .expect("pending intents"),
        }
    }

    async fn competitor(store: &SqliteStorage) -> [Record; 2] {
        let view = store.read(caller()).await.expect("read competing pair");
        [
            view.get(EntityKind::Task, COMPETING_TASK)
                .await
                .expect("task read")
                .expect("competing task"),
            view.get(EntityKind::Agent, COMPETING_AGENT)
                .await
                .expect("agent read")
                .expect("competing agent"),
        ]
    }

    async fn seed_running(store: &SqliteStorage) {
        let Ok(PrepareOutcome::Prepared(claim)) = prepare_start(
            store,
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
                key: "vc2-synthetic-preparation".into(),
                request_sha256: "a".repeat(64),
            },
            NoopSpawnAdmission.reserve().await,
            CancellationToken::new(),
        )
        .await
        else {
            panic!("expected a prepared target lease");
        };
        store
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Run, RUN)?.expect("preparing run");
                let Entity::Run(mut run) = row.entity else {
                    panic!("expected a run");
                };
                // An invented process identity. This fixture never starts or signals it.
                run.status = RunStatus::Running;
                run.pid = Some(10_000_000);
                run.process_start = Some("vc2-synthetic-process".into());
                unit.update(Entity::Run(run), row.revision)?;
                unit.finish_intent(claim.intent.id, 1_000)?;
                Ok(())
            })
            .await
            .expect("record the synthetic running execution");
    }

    async fn run(order: Order, low: bool) -> Stored {
        let root = tempfile::tempdir().expect("invented V-C2 project");
        assert_hermetic(root.path());
        let workspaces = root.path().join(".orchestry");
        std::fs::create_dir(&workspaces).expect("invented workspace path");
        let data = root.path().join("data");
        let engine =
            recovery_fixture::assembled(root.path(), recovery_fixture::data(&data), caller()).await;
        drop(
            engine
                .lifecycle
                .admit_claim()
                .await
                .expect("initial recovery")
                .expect("claim gate"),
        );
        engine
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                for (task_id, agent_id) in [(TASK, AGENT), (COMPETING_TASK, COMPETING_AGENT)] {
                    let mut agent = make_agent();
                    agent.id = agent_id.into();
                    agent.name = agent_id.into();
                    agent.config.command = Some("printf unexpected > forbidden-marker".into());
                    let mut task = make_task();
                    task.id = task_id.into();
                    task.assignee = Some(agent.id.clone());
                    task.workspace_mode = Some(WorkspaceMode::Shared);
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    unit.create(Entity::Task(Box::new(task)))?;
                }
                Ok(())
            })
            .await
            .expect("seed target and competing pairs");

        if order != Order::TodoCancel {
            seed_running(&engine.storage).await;
        }
        let before = read(&engine.storage).await;
        if order == Order::TodoCancel {
            assert!(
                matches!(&before.task.entity, Entity::Task(task) if task.status == TaskStatus::Todo)
            );
            assert!(before.leases.is_empty() && before.runs.is_empty());
        } else {
            let [lease] = before.leases.as_slice() else {
                panic!("one active lease");
            };
            assert_eq!(
                (&*lease.task, &*lease.agent, &*lease.run),
                (TASK, AGENT, RUN)
            );
            assert!(
                matches!(&before.task.entity, Entity::Task(task) if task.status == TaskStatus::InProgress)
            );
            assert!(matches!(&before.agent.entity, Entity::Agent(agent)
                if agent.status == AgentStatus::Running && agent.current_task.as_deref() == Some(TASK)));
            assert!(matches!(&before.runs[0].entity, Entity::Run(run)
                if run.status == RunStatus::Running && run.finished_at.is_none()));
        }

        let probe = Arc::new(Space {
            available: if low { 5 * GIB - 1 } else { 5 * GIB },
            paths: Mutex::new(Vec::new()),
        });
        engine.lifecycle.ask_disk(Arc::new(DiskAdmission::new(
            probe.clone(),
            data.clone(),
            workspaces.clone(),
        )));
        let competing_before = competitor(&engine.storage).await;
        if low {
            let job = engine
                .lifecycle
                .dispatch(assembly::Request {
                    task: COMPETING_TASK.into(),
                    agent: COMPETING_AGENT.into(),
                    key: "vc2-synthetic-competing-start".into(),
                    explicit: false,
                })
                .await
                .expect("submit the eligible competing start");
            let result = tokio::time::timeout(Duration::from_secs(10), job.wait())
                .await
                .expect("the competing start settles")
                .expect("read its result");
            assert!(
                matches!(
                    result.0.as_ref(),
                    Ok(coordinator::Outcome::Blocked(Blocked::DiskFloor))
                ),
                "the competing start must be refused by the disk floor: {result:?}"
            );
            let mut sampled = probe.paths.lock().expect("disk samples").clone();
            sampled.sort();
            let mut expected = [data.clone(), workspaces];
            expected.sort();
            assert_eq!(
                sampled.as_slice(),
                expected,
                "both fixture filesystems were sampled"
            );
            assert_eq!(competitor(&engine.storage).await, competing_before);
            assert_eq!(
                read(&engine.storage).await,
                before,
                "the refused start wrote no execution rows"
            );
        }

        let cancel = Request {
            task: TASK.into(),
            revision: before.task.revision,
            key: "vc2-synthetic-cancel".into(),
        };
        match order {
            Order::TodoCancel | Order::RunningCancel => {
                assert_eq!(
                    engine
                        .lifecycle
                        .cancel_unleased(cancel.clone())
                        .await
                        .expect("cancel order"),
                    Outcome::Cancelled
                );
                assert_eq!(
                    engine
                        .lifecycle
                        .cancel_unleased(cancel)
                        .await
                        .expect("same cancel key"),
                    Outcome::Replay
                );
            }
            Order::BusyStop => {
                let attempt = engine
                    .lifecycle
                    .stop_agent(
                        engine.storage.clone(),
                        caller(),
                        AGENT.into(),
                        Box::new(|_| Ok(())),
                    )
                    .await
                    .expect("agent stop write attempt");
                attempt.result.expect("stop order succeeded");
            }
        }

        let committed = read(&engine.storage).await;
        assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
        engine
            .storage
            .close()
            .await
            .expect("close the original SQLite owner");
        drop(engine);
        let lock = recovery_fixture::reacquired(&data).await;
        let (reopened, _) = recovery_fixture::sqlite(&lock);
        let durable = read(&reopened).await;
        assert_eq!(
            durable, committed,
            "physical reopen preserves the committed rows"
        );
        assert_eq!(
            competitor(&reopened).await,
            competing_before,
            "the competing pair is unchanged"
        );
        reopened.close().await.expect("close reopened SQLite");
        assert!(!root.path().join("forbidden-marker").exists());

        let expected_task = if order == Order::BusyStop {
            TaskStatus::Failed
        } else {
            TaskStatus::Cancelled
        };
        assert!(
            matches!(&durable.task.entity, Entity::Task(task) if task.status == expected_task),
            "the reopened task must have the order's terminal status"
        );
        assert_eq!(
            durable.task.revision,
            before.task.revision.next().expect("one task update")
        );
        assert!(
            durable.leases.is_empty(),
            "the reopened execution owns no lease"
        );
        assert!(durable.retry.is_none());
        if order == Order::TodoCancel {
            assert_eq!(durable.agent, before.agent);
            assert!(durable.runs.is_empty());
            assert!(durable.intents.is_empty());
        } else {
            assert!(matches!(&durable.agent.entity, Entity::Agent(agent)
                if agent.status == AgentStatus::Idle && agent.current_task.is_none()));
            let [run] = durable.runs.as_slice() else {
                panic!("one terminal run");
            };
            assert!(
                matches!(&run.entity, Entity::Run(run)
                if run.id == RUN && run.status == RunStatus::Cancelled && run.finished_at.is_some()),
                "the reopened run must be cancelled and finished"
            );
            let [intent] = durable.intents.as_slice() else {
                panic!("one process-stop intent");
            };
            assert_eq!(
                intent.payload,
                IntentPayload::ProcessStop { run: RUN.into() }
            );
        }
        durable
    }

    // The two independently opened databases use real wall time. Compare the
    // complete persistent rows after removing only the clock-generated values.
    fn without_write_times(mut stored: Stored) -> Stored {
        if let Entity::Task(task) = &mut stored.task.entity {
            task.updated_at.clear();
        }
        for record in &mut stored.runs {
            if let Entity::Run(run) = &mut record.entity {
                run.finished_at = run.finished_at.as_ref().map(|_| String::new());
            }
        }
        for intent in &mut stored.intents {
            intent.created_at = 0;
        }
        stored
    }

    async fn matches_healthy(order: Order) {
        let healthy = run(order, false).await;
        let low = run(order, true).await;
        assert_eq!(without_write_times(low), without_write_times(healthy));
    }

    #[tokio::test]
    async fn todo_cancel_is_durable_after_disk_floor_refuses_a_start() {
        matches_healthy(Order::TodoCancel).await;
    }

    #[tokio::test]
    async fn running_cancel_is_durable_after_disk_floor_refuses_a_start() {
        matches_healthy(Order::RunningCancel).await;
    }

    #[tokio::test]
    async fn busy_agent_stop_is_durable_after_disk_floor_refuses_a_start() {
        matches_healthy(Order::BusyStop).await;
    }
}
