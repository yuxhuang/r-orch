use super::*;
use crate::container::diagnostic_fixture::Fixture;
use async_trait::async_trait;
use orch_core::{
    process::{
        EnvInheritance, HeldEntry, HeldSpawn, NoopSpawnAdmission, SpawnAdmission, StdioMode,
    },
    scheduler::Request,
    store::{ReadSnapshot, WriteWork, retries::Retry},
    test_support::process::FakeHeldProcessManager,
};
use orch_domain::{RunEvent, RunEventType};
use std::sync::atomic::{AtomicUsize, Ordering};

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

fn request() -> StartRequest {
    StartRequest {
        selection: ClaimRequest {
            task_id: "task".into(),
            task_revision: orch_core::store::Revision::ONE,
            agent_id: "agent".into(),
            agent_revision: orch_core::store::Revision::ONE,
            run_id: "run".into(),
            now_ms: 1000,
        },
        explicit: false,
        key: "synthetic-start-1".into(),
        request_sha256: "a".repeat(64),
    }
}

async fn seed(storage: &dyn Storage, status: TaskStatus, attempts: u32, retry: bool) {
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            let task = serde_json::from_value(serde_json::json!({
                "id":"task", "title":"synthetic", "description":"", "status":status,
                "priority":2, "labels":[], "depends_on":[], "created_at":"1970-01-01T00:00:00.000Z",
                "updated_at":"1970-01-01T00:00:00.000Z", "attempts":attempts,"max_attempts":3
            }))
            .unwrap();
            u.create(Entity::Task(Box::new(task)))?;
            let agent = serde_json::from_value(serde_json::json!({
                "id":"agent", "name":"synthetic", "adapter":"shell", "status":"idle", "config":{},
                "stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}
            }))
            .unwrap();
            u.create(Entity::Agent(Box::new(agent)))?;
            if retry {
                u.put_retry(&Retry {
                    task: "task".into(),
                    attempt: 99,
                    due_at: 10000,
                    error: "x".repeat(65537),
                })?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn plan_for_writer(fixture: &Fixture, writer_ms: i64, replaced_context: bool) -> Arc<Gate> {
    gate_for_writer(
        fixture,
        writer_ms,
        replaced_context,
        Request::Launch {
            task_id: "task".into(),
            override_retry_wait: false,
        },
        Origin::Owner,
        Origin::Owner,
    )
    .await
}

async fn gate_for_writer(
    fixture: &Fixture,
    writer_ms: i64,
    replaced_context: bool,
    request: Request,
    planned_origin: Origin,
    writer_origin: Origin,
) -> Arc<Gate> {
    use crate::joined_controls::{Controls, Row};
    use crate::scheduler::{
        LegacyScheduler,
        stored::{AdmissionPolicy, AdmittedPlan, Pass, PlanInput, Provider},
    };
    use orch_core::test_support::clock::FixedClock;

    let owner = caller();
    let storage = fixture
        .sqlite
        .clone()
        .expect("the writer fixture is SQLite");
    let policy = AdmissionPolicy {
        dispatch: planned_origin == Origin::Automatic,
        ..AdmissionPolicy::new()
    };
    let provider = Provider::bind(Arc::new(storage), owner.clone(), policy.clone())
        .expect("the fixture caller is the project owner");
    let skip = std::collections::BTreeSet::new();
    let AdmittedPlan::Proposed(evidence) = provider
        .plan_admitted(
            LegacyScheduler,
            PlanInput {
                caller: &owner,
                request,
                pass: &Pass {
                    origin: planned_origin,
                    controller: None,
                    below_disk_floor: false,
                    skip_tasks: &skip,
                    skip_agents: &skip,
                },
                remote: &[],
                page_limit: 1,
                now_ms: 10_000,
            },
        )
        .await
        .expect("the planner can read the fixture")
    else {
        panic!("expected an admitted pair");
    };
    if replaced_context {
        provider
            .refresh(&owner, policy)
            .await
            .expect("replace the admitted context without changing its policy");
    }
    let controls = Arc::new(Controls::new(std::time::Instant::now));
    controls.step(|book, seen| book.activate(seen));
    let row = match writer_origin {
        Origin::Automatic => Row::On,
        Origin::Owner | Origin::Batch(_) => Row::Off,
    };
    let launch = Arc::new(Launch::open(controls, writer_origin, row).expect("launch log"));
    let gate = Gate::new(
        launch,
        writer_origin,
        Some(PlanFence::new(evidence, move |evidence| {
            provider.plan_context_is_current(evidence)
        })),
        Arc::new(FixedClock::at(writer_ms)),
        None,
    );
    gate.bind_preapproval(false);
    Arc::new(gate)
}

#[tokio::test]
async fn tx1_reserves_a_nonexplicit_tick_from_each_admitted_origin() {
    for origin in [Origin::Owner, Origin::Batch(7), Origin::Automatic] {
        let fixture = Fixture::new("sqlite").await;
        let storage = fixture.storage.as_ref();
        seed(storage, TaskStatus::Todo, 0, false).await;
        let gate = gate_for_writer(&fixture, 10_000, false, Request::Tick, origin, origin).await;
        let answer = settled_prepare(storage, caller(), request(), Some(gate.clone()))
            .await
            .expect("writer answers the tick");
        let Reserved::Prepared(staged) = answer else {
            panic!("{origin:?} tick did not reserve a run");
        };
        let after = state(storage).await;
        assert_eq!(
            after.0,
            [staged.0.clone(), staged.4.clone(), staged.1.clone()]
        );
        assert_eq!(after.1.as_slice(), std::slice::from_ref(&staged.2));
        assert_eq!(after.2.as_slice(), std::slice::from_ref(&staged.3));
        let replay = settled_prepare(storage, caller(), request(), Some(gate))
            .await
            .expect("the same tick's key replays");
        assert!(matches!(replay, Reserved::Replay(Some(run)) if run == "run"));
        assert_eq!(state(storage).await, after);
    }
}

#[tokio::test]
async fn tx1_records_tick_exhaustion_from_each_admitted_origin() {
    for origin in [Origin::Batch(7), Origin::Owner, Origin::Automatic] {
        let fixture = Fixture::new("sqlite").await;
        let storage = fixture.storage.as_ref();
        seed(storage, TaskStatus::Retrying, 3, true).await;
        let gate = gate_for_writer(&fixture, 9_999, false, Request::Tick, origin, origin).await;
        let before = state(storage).await;
        let answer = settled_prepare(storage, caller(), request(), Some(gate))
            .await
            .expect("writer answers the exhausted tick");
        assert!(
            matches!(answer, Reserved::ExhaustionCommitted { events, .. }
            if matches!(events.as_slice(), [orch_domain::OrchestratorEvent::TaskStatusChanged {
                to: TaskStatus::Failed, ..
            }])),
            "{origin:?} tick did not record exhaustion"
        );
        let (records, leases, intents, retry, events) = state(storage).await;
        let [task, agent] = records.as_slice() else {
            panic!("exhaustion must leave only the task and agent");
        };
        assert!(matches!(&task.entity,
            Entity::Task(task) if task.status == TaskStatus::Failed && task.attempts == 3));
        assert_eq!(*agent, before.0[1]);
        assert!(leases.is_empty() && intents.is_empty() && retry.is_none() && events.is_empty());
        assert_no_tick_key(storage).await;
    }
}

#[tokio::test]
async fn tx1_refuses_tick_origin_mismatch_wrong_batch_and_explicit_mode() {
    for (planned, writer, explicit) in [
        (Origin::Owner, Origin::Automatic, false),
        (Origin::Batch(7), Origin::Batch(8), false),
        (Origin::Automatic, Origin::Automatic, true),
        (Origin::Owner, Origin::Owner, true),
        (Origin::Batch(7), Origin::Batch(7), true),
    ] {
        for (status, attempts, retry) in [
            (TaskStatus::Todo, 0, false),
            (TaskStatus::Retrying, 3, true),
        ] {
            let fixture = Fixture::new("sqlite").await;
            let storage = fixture.storage.as_ref();
            seed(storage, status, attempts, retry).await;
            let gate =
                gate_for_writer(&fixture, 10_000, false, Request::Tick, planned, writer).await;
            let before = state(storage).await;
            let mut start = request();
            start.explicit = explicit;
            let answer = settled_prepare(storage, caller(), start, Some(gate))
                .await
                .expect("writer answers the mismatched tick");
            assert!(
                matches!(answer, Reserved::Refused(Refusal::TaskUnavailable)),
                "{planned:?} to {writer:?}, explicit={explicit}, status={status:?}"
            );
            assert_eq!(state(storage).await, before);
            assert_no_tick_key(storage).await;
        }
    }
}

async fn assert_no_tick_key(storage: &dyn Storage) {
    let request = request();
    let replay = replay_start(
        storage,
        caller(),
        request.key,
        request.request_sha256,
        10_000,
    )
    .await
    .expect("the key lookup succeeds");
    assert_eq!(replay, None);
}

#[tokio::test]
async fn tx1_refuses_each_recreated_row_with_the_same_revision() {
    for (kind, id) in [(EntityKind::Task, "task"), (EntityKind::Agent, "agent")] {
        let fixture = Fixture::new("sqlite").await;
        let storage = fixture.storage.as_ref();
        seed(storage, TaskStatus::Todo, 0, false).await;
        let gate = plan_for_writer(&fixture, 10_000, false).await;
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let old = unit.get(kind, id)?.expect("the planned record");
                unit.delete(kind, id, old.revision)?;
                let replacement = unit.create(old.entity)?;
                assert_eq!(replacement.revision, old.revision);
                assert_ne!(replacement.position, old.position);
                Ok(())
            })
            .await
            .expect("the fixture replaces the selected row");

        let before = state(storage).await;
        let answer = settled_prepare(storage, caller(), request(), Some(gate))
            .await
            .expect("writer answers the admitted request");
        assert!(matches!(
            answer,
            Reserved::Refused(Refusal::TaskUnavailable)
        ));
        assert_eq!(state(storage).await, before);
        let request = request();
        let replay = replay_start(
            storage,
            caller(),
            request.key,
            request.request_sha256,
            10_000,
        )
        .await
        .expect("the key lookup succeeds");
        assert_eq!(replay, None);
    }
}

#[tokio::test]
async fn tx1_refuses_a_replaced_admission_with_equal_policy() {
    let fixture = Fixture::new("sqlite").await;
    let storage = fixture.storage.as_ref();
    seed(storage, TaskStatus::Todo, 0, false).await;
    let gate = plan_for_writer(&fixture, 10_000, true).await;
    let before = state(storage).await;
    let answer = settled_prepare(storage, caller(), request(), Some(gate))
        .await
        .expect("writer answers the stale proposal");
    assert!(matches!(
        answer,
        Reserved::Refused(Refusal::TaskUnavailable)
    ));
    assert_eq!(state(storage).await, before);
}

#[tokio::test]
async fn tx1_checks_the_retry_deadline_at_writer_time_and_replays_before_evidence() {
    let fixture = Fixture::new("sqlite").await;
    let storage = fixture.storage.as_ref();
    seed(storage, TaskStatus::Retrying, 1, true).await;
    let gate = plan_for_writer(&fixture, 9_999, false).await;
    let before = state(storage).await;
    let answer = settled_prepare(storage, caller(), request(), Some(gate))
        .await
        .expect("writer answers before the deadline");
    assert!(matches!(
        answer,
        Reserved::Refused(Refusal::RetryNotDue { due_at: 10_000 })
    ));
    assert_eq!(state(storage).await, before);

    let gate = plan_for_writer(&fixture, 10_000, false).await;
    let committed = settled_prepare(storage, caller(), request(), Some(gate.clone()))
        .await
        .expect("writer answers at the deadline");
    assert!(matches!(committed, Reserved::Prepared(_)));
    let after = state(storage).await;
    assert_eq!(after.1.len(), 1);
    assert_eq!(after.2.len(), 1);
    assert!(after.3.is_none());

    let replay = settled_prepare(storage, caller(), request(), Some(gate.clone()))
        .await
        .expect("the already-used evidence has a receipt");
    assert!(matches!(replay, Reserved::Replay(Some(run)) if run == "run"));
    let mut changed = request();
    changed.request_sha256 = "b".repeat(64);
    let mismatch = settled_prepare(storage, caller(), changed, Some(gate))
        .await
        .expect("a changed body returns a key conflict");
    assert!(matches!(mismatch, Reserved::KeyConflict));
    assert_eq!(state(storage).await, after);
}

#[tokio::test]
async fn tx1_records_admitted_exhaustion_without_allocating_a_run() {
    let fixture = Fixture::new("sqlite").await;
    let storage = fixture.storage.as_ref();
    seed(storage, TaskStatus::Retrying, 3, true).await;
    let gate = plan_for_writer(&fixture, 9_999, false).await;
    let answer = settled_prepare(storage, caller(), request(), Some(gate))
        .await
        .expect("writer answers the exhaustion proposal");
    assert!(
        matches!(answer, Reserved::ExhaustionCommitted { events, .. }
        if matches!(events.as_slice(), [orch_domain::OrchestratorEvent::TaskStatusChanged {
            to: TaskStatus::Failed, ..
        }]))
    );
    let (records, leases, intents, retry, events) = state(storage).await;
    assert!(records.iter().any(|row| matches!(&row.entity,
        Entity::Task(task) if task.status == TaskStatus::Failed && task.attempts == 3)));
    assert!(leases.is_empty() && intents.is_empty() && retry.is_none() && events.is_empty());
    let request = request();
    assert_eq!(
        replay_start(
            storage,
            caller(),
            request.key,
            request.request_sha256,
            10_000
        )
        .await
        .expect("the key lookup succeeds"),
        None
    );
}

#[tokio::test]
async fn tx1_orders_lost_answers_before_releasing_or_retaining_the_plan() {
    for mode in [1, 2, 3, 5] {
        let fixture = Fixture::new("sqlite").await;
        let inner = fixture.storage.as_ref();
        seed(inner, TaskStatus::Todo, 0, false).await;
        let gate = plan_for_writer(&fixture, 10_000, false).await;
        let before = state(inner).await;
        let fault = FaultStorage {
            inner: fixture.storage.clone(),
            mode,
            writes: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
        };
        let answer = settled_prepare(&fault, caller(), request(), Some(gate.clone())).await;
        assert_eq!(
            fault.writes.load(Ordering::SeqCst),
            1,
            "only the original claim"
        );
        let after = state(inner).await;
        match (mode, answer) {
            (1, Ok(Reserved::Prepared(staged))) => {
                assert_eq!(after.1.as_slice(), std::slice::from_ref(&staged.2));
                assert_eq!(after.2.as_slice(), std::slice::from_ref(&staged.3));
            }
            (2 | 3 | 5, Err(error @ StartError::PrepareUnknown { .. })) => {
                assert!(error.has_unsettled_plan());
                let StartError::PrepareUnknown { attempt, .. } = error else {
                    unreachable!("matched an unsettled attempt")
                };
                assert!(Arc::ptr_eq(
                    attempt.gate.as_ref().expect("the original gate"),
                    &gate
                ));
                let staged = attempt.staged.lock().expect("preserved staged result");
                assert!(matches!(staged.as_ref(), Some(Reserved::Prepared(_))));
                if mode == 2 {
                    assert_eq!(after, before, "the rollback has no durable effect");
                } else {
                    assert_ne!(after, before, "an unconfirmed effect cannot be refunded");
                }
            }
            (mode, _) => panic!("unexpected settlement for fixture mode {mode}"),
        }
    }
}

/// Store the project's limit row.
async fn set_run_cap(storage: &dyn Storage, value: &str) {
    let value = value.to_owned();
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            let entry = Entity::Config(orch_core::store::ConfigEntry {
                key: run_cap::KEY.into(),
                value,
            });
            match u.get(EntityKind::Config, run_cap::KEY)? {
                Some(row) => u.update(entry, row.revision)?,
                None => u.create(entry)?,
            };
            Ok(())
        })
        .await
        .unwrap();
}

async fn prepare(storage: &dyn Storage, req: StartRequest) -> PrepareOutcome {
    prepare_start(
        storage,
        caller(),
        req,
        NoopSpawnAdmission.reserve().await,
        CancellationToken::new(),
    )
    .await
    .unwrap()
}

async fn held(prepared: &mut PreparedStart, manager: &FakeHeldProcessManager) -> HeldChild {
    manager
        .spawn_held(
            prepared.admission.take().unwrap(),
            HeldSpawn {
                command: "synthetic-never-executed",
                args: &[],
                entry: HeldEntry::SharedRoot(std::path::Path::new("/synthetic")),
                env: Default::default(),
                stdin: StdioMode::Ignore,
                inherit_env: EnvInheritance::WithoutSecrets,
            },
        )
        .await
        .unwrap()
}

fn events() -> Vec<SequencedEvent> {
    vec![SequencedEvent {
        seq: 1,
        event: RunEvent {
            timestamp: "1970-01-01T00:00:01.000Z".into(),
            event_type: RunEventType::CommandRun,
            data: serde_json::json!("synthetic start"),
        },
    }]
}

async fn complete(
    storage: &dyn Storage,
    prepared: PreparedStart,
    child: HeldChild,
    manager: Arc<FakeHeldProcessManager>,
) -> Result<ReleasedStart> {
    commit_held_start(
        storage,
        caller(),
        prepared,
        child,
        manager,
        HeldPublication {
            branch: None,
            prompt: "π".repeat(65537),
            workspace_display: "display-only".into(),
            events: events(),
        },
        CancellationToken::new(),
    )
    .await
}

async fn state(
    storage: &dyn Storage,
) -> (
    Vec<Record>,
    Vec<Lease>,
    Vec<Intent>,
    Option<Retry>,
    Vec<SequencedEvent>,
) {
    let view = storage.read(caller()).await.unwrap();
    let mut records = vec![];
    for (kind, id) in [
        (EntityKind::Task, "task"),
        (EntityKind::Agent, "agent"),
        (EntityKind::Run, "run"),
    ] {
        if let Some(row) = view.get(kind, id).await.unwrap() {
            records.push(row);
        }
    }
    (
        records,
        view.read_leases().await.unwrap(),
        view.read_pending_intents(0, 1000).await.unwrap(),
        view.read_retry("task").await.unwrap(),
        view.read_events("run", 0, 1000).await.unwrap(),
    )
}

#[tokio::test]
async fn start_transactions_keep_prompt_identity_fence_and_intent_atomic_on_three_backends() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, true).await;
        let PrepareOutcome::Prepared(mut preparing) =
            prepare(fixture.storage.as_ref(), request()).await
        else {
            panic!("prepare")
        };
        let snapshot = state(fixture.storage.as_ref()).await;
        assert_eq!(snapshot.1.len(), 1);
        assert_eq!(snapshot.2, [preparing.intent.clone()]);
        assert!(
            snapshot.3.is_none(),
            "stray retry row survived normal start"
        );
        let Entity::Run(run) = &preparing.run.entity else {
            panic!("run")
        };
        assert_eq!(run.status, RunStatus::Preparing);
        assert_eq!((run.pid, run.process_start.as_ref()), (None, None));
        assert!(run.prompt.is_empty());
        let manager = Arc::new(FakeHeldProcessManager::new());
        let child = held(&mut preparing, &manager).await;
        let identity = child.identity().clone();
        assert!(manager.markers().is_empty());
        let running = complete(fixture.storage.as_ref(), *preparing, child, manager.clone())
            .await
            .unwrap();
        let Entity::Run(run) = &running.run.entity else {
            panic!("run")
        };
        assert_eq!(run.status, RunStatus::Running);
        assert_eq!(run.pid, Some(identity.pid));
        assert_eq!(run.process_start.as_deref(), Some(identity.start.as_str()));
        assert_eq!(run.prompt, "π".repeat(65537));
        assert_eq!(running.run.revision.get(), 2);
        assert_eq!(running.child.pid, identity.pid);
        assert_eq!(manager.markers(), [identity]);
        assert_eq!(manager.counts(), (1, 1, 0, 1));
        let committed = state(fixture.storage.as_ref()).await;
        assert_eq!(committed.1, [running.lease]);
        assert!(committed.2.is_empty());
        assert_eq!(committed.4, events());
        assert!(committed.0.contains(&running.run));
        if kind == "file" {
            let reopened =
                orch_infra::storage::v2::FileStorage::new(fixture.root.path().join("file"));
            assert_eq!(state(&reopened).await, committed);
        }
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

fn sqlite_fixture() -> (
    tempfile::TempDir,
    Arc<orch_infra::data_dir::DataDir>,
    orch_infra::sqlite::SqliteStorage,
) {
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    let root = tempfile::tempdir().unwrap();
    let data = Arc::new(
        DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap(),
    );
    let storage =
        orch_infra::sqlite::SqliteStorage::open(data.clone(), Default::default()).unwrap();
    (root, data, storage)
}

#[tokio::test]
async fn damaged_sqlite_allocation_retains_accepted_held_precedence_and_backend_detail() {
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    let (_root, data, storage) = sqlite_fixture();
    seed(&storage, TaskStatus::Todo, 0, false).await;
    let PrepareOutcome::Prepared(prepared) = prepare(&storage, request()).await else {
        panic!("prepare")
    };
    let task = storage
        .transaction(caller(), Lane::Entities, |u| {
            let mut row = u.get(EntityKind::Task, "task")?.unwrap();
            let Entity::Task(task) = &mut row.entity else {
                panic!("task")
            };
            task.status = TaskStatus::Todo;
            task.assignee = None;
            // The real start now binds the original agent atomically. Keep
            // this allocation-precedence probe eligible via a distinct idle
            // agent, rather than resetting an agent that still owns a lease.
            let original = u.get(EntityKind::Agent, "agent")?.unwrap();
            let Entity::Agent(mut other) = original.entity else {
                panic!("agent")
            };
            other.id = "agent-other".into();
            other.status = orch_domain::AgentStatus::Idle;
            other.current_task = None;
            u.create(Entity::Agent(other))?;
            u.update(row.entity, row.revision)
        })
        .await
        .unwrap();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    // Counter damage is synthetic and confined to this private database.
    assert_eq!(conn.execute("UPDATE counters SET value=0 WHERE project_id='synthetic' AND name='claimed_run:run_no:0:7461736b'",[]).unwrap(),1);
    let before = state(&storage).await;
    let Entity::Run(mut run) = prepared.run.entity else {
        panic!("run")
    };
    run.id = "next".into();
    run.attempt = 2;
    let direct = storage
        .transaction(caller(), Lane::Claims, move |u| {
            u.allocate_claimed_run(*run, 1000)
        })
        .await
        .unwrap();
    assert!(
        matches!(direct, orch_core::store::leases::ClaimedRunOutcome::Held(ref lease) if *lease == before.1[0])
    );
    let mut req = request();
    req.selection.task_revision = task.revision;
    req.selection.agent_id = "agent-other".into();
    req.selection.run_id = "next".into();
    req.key = "synthetic-start-2".into();
    let result = prepare_start(
        &storage,
        caller(),
        req,
        NoopSpawnAdmission.reserve().await,
        CancellationToken::new(),
    )
    .await;
    assert!(
        matches!(result,Ok(PrepareOutcome::Refused(Refusal::Held(ref lease))) if *lease==before.1[0])
    );
    assert_eq!(state(&storage).await, before);
    // Native SQLite checks a Held lease before allocation watermarks. Held is
    // not evidence that the allocation state was checked (#576/Q1).
    let lease = before.1[0].clone();
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await
        .unwrap();
    let without_lease = state(&storage).await;
    let mut req = request();
    req.selection.task_revision = task.revision;
    req.selection.agent_id = "agent-other".into();
    req.selection.run_id = "next".into();
    req.key = "synthetic-start-2".into();
    let result = prepare_start(
        &storage,
        caller(),
        req,
        NoopSpawnAdmission.reserve().await,
        CancellationToken::new(),
    )
    .await;
    assert!(
        matches!(result,Err(StartError::Store(StoreError::Backend(ref e))) if e.to_string()=="SQLite storage operation failed")
    );
    assert_eq!(state(&storage).await, without_lease);
    assert_eq!(conn.query_row("SELECT value FROM counters WHERE project_id='synthetic' AND name='claimed_run:run_no:0:7461736b'",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    drop(conn);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn running_prompt_identity_and_receipt_survive_sqlite_reopen() {
    let (_root, data, storage) = sqlite_fixture();
    seed(&storage, TaskStatus::Todo, 0, false).await;
    let PrepareOutcome::Prepared(mut prepared) = prepare(&storage, request()).await else {
        panic!("prepare")
    };
    let manager = Arc::new(FakeHeldProcessManager::new());
    let child = held(&mut prepared, &manager).await;
    complete(&storage, *prepared, child, manager).await.unwrap();
    let before = state(&storage).await;
    storage.close().await.unwrap();
    let reopened = orch_infra::sqlite::SqliteStorage::open(data, Default::default()).unwrap();
    assert_eq!(state(&reopened).await, before);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn retry_start_preserves_missing_row_and_explicit_override_without_spending_exhausted_budget()
{
    enum Expected {
        Prepared(u32),
        Exhausted,
        Unavailable,
    }
    use Expected::{Exhausted, Prepared, Unavailable};
    use TaskStatus::{Cancelled, Failed, Retrying, Todo};

    super::super::exhaustion_tests::exhaustion_cascade_proof().await;
    for kind in ["memory", "file", "sqlite"] {
        for (row, status, attempts, retry, explicit, expected) in [
            ("V1.1", Retrying, 1, false, false, Prepared(2)),
            ("V1.2", Retrying, 1, true, true, Prepared(2)),
            ("V1.3", Failed, 3, true, true, Prepared(1)),
            ("V1.4", Retrying, 3, true, true, Exhausted),
            ("V1.5", Todo, 3, false, false, Prepared(4)),
            ("V1.6", Todo, 3, true, true, Prepared(4)),
            ("V1.7", Cancelled, 3, false, true, Prepared(1)),
            ("V1.8", Failed, 3, false, false, Unavailable),
            ("V1.9", Retrying, 3, false, false, Exhausted),
            // The last permitted attempt distinguishes M1-b's early exhaustion.
            ("final automatic", Retrying, 2, false, false, Prepared(3)),
            ("final explicit", Retrying, 2, true, true, Prepared(3)),
        ] {
            let fixture = Fixture::new(kind).await;
            let storage = fixture.storage.as_ref();
            let case = format!("{kind} {row}");
            seed(storage, status, attempts, retry).await;
            let before = state(storage).await;
            let mut req = request();
            req.explicit = explicit;
            assert!(
                matches!(&before.0[0].entity, Entity::Task(task)
                    if task.status == status && task.attempts == attempts && task.max_attempts == 3),
                "{case}: seeded task and attempt budget"
            );
            assert_eq!(
                before.3.as_ref().map(|retry| retry.due_at),
                retry.then_some(10000),
                "{case}: seeded retry"
            );
            assert_eq!(req.selection.now_ms, 1000, "{case}: prepare time");
            let outcome = prepare(storage, req).await;
            let after = state(storage).await;
            match (expected, outcome) {
                (Prepared(attempt), PrepareOutcome::Prepared(prepared)) => {
                    assert_eq!(
                        after.0,
                        [prepared.task, prepared.agent, prepared.run],
                        "{case}: durable claim"
                    );
                    let [task, _, run] = after.0.as_slice() else {
                        panic!("{case}: expected task, agent and run");
                    };
                    assert!(
                        matches!(&task.entity, Entity::Task(task)
                            if task.attempts == attempt && task.max_attempts == 3),
                        "{case}: stored task attempts and budget"
                    );
                    assert!(
                        matches!(&run.entity, Entity::Run(run) if run.attempt == attempt),
                        "{case}: stored run attempt"
                    );
                    assert_eq!(after.1, [prepared.lease], "{case}: one lease");
                    assert_eq!(after.2, [prepared.intent], "{case}: one start intent");
                    assert_eq!(after.3, None, "{case}: no retry");
                    assert!(after.4.is_empty(), "{case}: no run events");
                }
                (Exhausted, PrepareOutcome::Exhausted(task)) => {
                    assert_eq!(task, before.0[0], "{case}: original exhausted task");
                    assert_eq!(after, before, "{case}: no writes");
                    let mut same = request();
                    same.explicit = explicit;
                    assert!(
                        matches!(prepare(storage, same).await, PrepareOutcome::Exhausted(task)
                            if task == before.0[0]),
                        "{case}: same key is still exhausted"
                    );
                    assert_no_tick_key(storage).await;
                    assert_eq!(
                        state(storage).await,
                        before,
                        "{case}: repeat made no writes"
                    );
                }
                (Unavailable, PrepareOutcome::Refused(Refusal::TaskUnavailable)) => {
                    assert_no_tick_key(storage).await;
                    assert_eq!(after, before, "{case}: unavailable made no writes");
                }
                _ => panic!("{case}: wrong retry outcome"),
            }
            if let Some(sql) = fixture.sqlite {
                sql.close().await.expect("close the synthetic SQLite store");
            }
        }
    }
}

/// No stored `run_cap` is six at once; a stored one, below or above six, is the
/// limit exactly (T21-O1). Another project's limit never counts.
#[tokio::test]
async fn start_holds_six_when_no_limit_is_stored_and_the_stored_limit_otherwise() {
    for kind in ["memory", "file", "sqlite"] {
        for (stored, limit) in [(None, 6), (Some("6"), 6), (Some("2"), 2), (Some("12"), 12)] {
            let fixture = Fixture::new(kind).await;
            let storage = fixture.storage.as_ref();
            seed(storage, TaskStatus::Todo, 0, false).await;
            let mut other = caller();
            other.project = "other".into();
            storage
                .transaction(other, Lane::Entities, |u| {
                    u.create(Entity::Config(orch_core::store::ConfigEntry {
                        key: run_cap::KEY.into(),
                        value: "1".into(),
                    }))?;
                    Ok(())
                })
                .await
                .unwrap();
            if let Some(value) = stored {
                set_run_cap(storage, value).await;
            }
            let last = storage
                .transaction(caller(), Lane::Claims, move |u| {
                    let mut last = None;
                    for n in 0..limit {
                        let new = orch_core::store::leases::NewLease {
                            task: format!("held-{n}"),
                            agent: format!("held-agent-{n}"),
                            run: format!("held-run-{n}"),
                        };
                        let orch_core::store::leases::ClaimOutcome::Granted(lease) =
                            u.claim_lease(&new, 1000)?
                        else {
                            panic!("synthetic lease refused")
                        };
                        last = Some(lease);
                    }
                    Ok(last.expect("a lease"))
                })
                .await
                .unwrap();
            let before = state(storage).await;
            assert!(
                matches!(
                    prepare(storage, request()).await,
                    PrepareOutcome::AtCapacity
                ),
                "{kind} {stored:?}: full at {limit}"
            );
            assert_eq!(state(storage).await, before);
            storage
                .transaction(caller(), Lane::Entities, move |u| {
                    u.release_lease(&last.task, &last.lineage, last.epoch)?;
                    Ok(())
                })
                .await
                .unwrap();
            let before = state(storage).await;
            assert!(
                matches!(
                    prepare(storage, request()).await,
                    PrepareOutcome::Prepared(_)
                ),
                "{kind} {stored:?}: room for the last of {limit}"
            );
            // The same comparison sees a grant.
            assert_ne!(state(storage).await, before);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

/// A peer's run takes no local place (T21-O1), with nothing stored and with a
/// stored six: beside it six local runs are still the limit. Its stored agent
/// names a remote here; the outbound claim's own association is covered beside
/// the recovery claims.
#[tokio::test]
async fn a_start_does_not_count_a_peers_run() {
    for kind in ["memory", "file", "sqlite"] {
        for stored in [None, Some("6")] {
            let fixture = Fixture::new(kind).await;
            let storage = fixture.storage.as_ref();
            seed(storage, TaskStatus::Todo, 0, false).await;
            if let Some(value) = stored {
                set_run_cap(storage, value).await;
            }
            let local = storage
                .transaction(caller(), Lane::Claims, |u| {
                    let peer = serde_json::from_value(serde_json::json!({
                        "id":"peer-agent", "name":"peer", "adapter":"remote", "status":"idle",
                        "config":{}, "remote":{"alias":"peer","online":true},
                        "stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}
                    }))
                    .unwrap();
                    u.create(Entity::Agent(Box::new(peer)))?;
                    let held = |name: &str, agent: String| orch_core::store::leases::NewLease {
                        task: format!("{name}-task"),
                        agent,
                        run: format!("{name}-run"),
                    };
                    u.claim_lease(&held("peer", "peer-agent".into()), 1000)?;
                    let mut last = None;
                    for n in 0..6 {
                        let name = format!("held-{n}");
                        let new = held(&name, format!("{name}-agent"));
                        let orch_core::store::leases::ClaimOutcome::Granted(lease) =
                            u.claim_lease(&new, 1000)?
                        else {
                            panic!("synthetic lease refused")
                        };
                        last = Some(lease);
                    }
                    Ok(last.expect("a lease"))
                })
                .await
                .unwrap();
            let before = state(storage).await;
            assert!(
                matches!(
                    prepare(storage, request()).await,
                    PrepareOutcome::AtCapacity
                ),
                "{kind} {stored:?}: a seventh local run"
            );
            assert_eq!(state(storage).await, before);
            storage
                .transaction(caller(), Lane::Entities, move |u| {
                    u.release_lease(&local.task, &local.lineage, local.epoch)?;
                    Ok(())
                })
                .await
                .unwrap();
            assert!(
                matches!(
                    prepare(storage, request()).await,
                    PrepareOutcome::Prepared(_)
                ),
                "{kind} {stored:?}: five local runs and a peer's"
            );
            assert_eq!(state(storage).await.1.len(), 7);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

/// Beside six runs, a todo task, a retry started early and an explicit rerun
/// are each refused with no stored limit and admitted with a stored twelve
/// (T21-O1).
#[tokio::test]
async fn every_start_takes_a_seventh_run_only_with_a_higher_stored_limit() {
    for kind in ["memory", "file", "sqlite"] {
        for (status, attempts, retry, explicit) in [
            (TaskStatus::Todo, 0, false, false),
            (TaskStatus::Retrying, 1, true, true),
            (TaskStatus::Failed, 1, false, true),
        ] {
            let fixture = Fixture::new(kind).await;
            let storage = fixture.storage.as_ref();
            seed(storage, status, attempts, retry).await;
            storage
                .transaction(caller(), Lane::Claims, |u| {
                    for n in 0..6 {
                        u.claim_lease(
                            &orch_core::store::leases::NewLease {
                                task: format!("held-{n}"),
                                agent: format!("held-agent-{n}"),
                                run: format!("held-run-{n}"),
                            },
                            1000,
                        )?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            let start = || {
                let mut req = request();
                req.explicit = explicit;
                req
            };
            let before = state(storage).await;
            assert_eq!(before.1.len(), 6);
            assert!(
                matches!(prepare(storage, start()).await, PrepareOutcome::AtCapacity),
                "{kind} {status:?}"
            );
            assert_eq!(state(storage).await, before);
            set_run_cap(storage, "12").await;
            assert!(
                matches!(prepare(storage, start()).await, PrepareOutcome::Prepared(_)),
                "{kind} {status:?}"
            );
            assert_eq!(state(storage).await.1.len(), 7);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn waiting_retry_approval_cap_and_task_authority_refuse_without_writes() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Retrying, 1, true).await;
        let before = state(fixture.storage.as_ref()).await;
        assert!(matches!(
            prepare(fixture.storage.as_ref(), request()).await,
            PrepareOutcome::Refused(Refusal::RetryNotDue { due_at: 10000 })
        ));
        assert_eq!(state(fixture.storage.as_ref()).await, before);
        set_run_cap(fixture.storage.as_ref(), "0").await;
        let mut req = request();
        req.explicit = true;
        assert!(matches!(
            prepare(fixture.storage.as_ref(), req).await,
            PrepareOutcome::AtCapacity
        ));
        assert_eq!(state(fixture.storage.as_ref()).await, before);
        // The refusals below are not the limit's.
        set_run_cap(fixture.storage.as_ref(), "6").await;
        let mut task_caller = caller();
        task_caller.principal = Principal::Task {
            identity: "task".into(),
            task: "task".into(),
            run: "old".into(),
            lineage: "old".into(),
            epoch: 1,
        };
        assert!(matches!(
            prepare_start(
                fixture.storage.as_ref(),
                task_caller,
                request(),
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new()
            )
            .await,
            Err(StartError::Store(StoreError::StaleEpoch))
        ));
        fixture
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let mut row = u.get(EntityKind::Task, "task")?.unwrap();
                let Entity::Task(task) = &mut row.entity else {
                    panic!("task")
                };
                task.labels.push("awaiting-approval".into());
                u.update(row.entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let before = state(fixture.storage.as_ref()).await;
        let mut req = request();
        req.explicit = true;
        req.selection.task_revision = before.0[0].revision;
        assert!(matches!(
            prepare(fixture.storage.as_ref(), req).await,
            PrepareOutcome::Refused(Refusal::TaskUnavailable)
        ));
        assert_eq!(state(fixture.storage.as_ref()).await, before);
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn duplicate_key_replays_without_another_lease_and_mismatch_keeps_every_row() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        assert!(matches!(
            prepare(fixture.storage.as_ref(), request()).await,
            PrepareOutcome::Prepared(_)
        ));
        let before = state(fixture.storage.as_ref()).await;
        assert!(
            matches!(prepare(fixture.storage.as_ref(),request()).await,PrepareOutcome::Replay(Some(ref id)) if id=="run")
        );
        let mut req = request();
        req.request_sha256 = "b".repeat(64);
        let error = prepare_start(
            fixture.storage.as_ref(),
            caller(),
            req,
            NoopSpawnAdmission.reserve().await,
            CancellationToken::new(),
        )
        .await
        .err()
        .expect("mismatch must be refused");
        assert_eq!(
            error.to_string(),
            "start request key conflicts with an earlier body"
        );
        assert_eq!(state(fixture.storage.as_ref()).await, before);
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

// Only the fresh receipt sees the synthetic discrepancy. The writer and
// independent durable readback still use the real backend.
struct ReceiptView {
    inner: Box<dyn ReadSnapshot>,
    caller: Caller,
    mode: usize,
}

#[async_trait::async_trait]
impl orch_core::store::finish::FinishRead for ReceiptView {
    async fn read_run_usage(
        &self,
        run: &str,
    ) -> orch_core::store::Result<Option<orch_core::RunUsage>> {
        self.inner.read_run_usage(run).await
    }
    async fn read_run_result(
        &self,
        run: &str,
    ) -> orch_core::store::Result<Option<orch_core::store::finish::RunResult>> {
        self.inner.read_run_result(run).await
    }
    async fn read_totals(
        &self,
    ) -> orch_core::store::Result<orch_core::store::finish::ProjectTotals> {
        self.inner.read_totals().await
    }
}
#[async_trait::async_trait]
impl orch_core::store::retries::stream::RetryTextRead for ReceiptView {
    async fn read_retry_text(
        &self,
        after: Option<&orch_core::store::retries::RetryCursor>,
        limit: usize,
        sink: Box<dyn orch_core::store::retries::stream::RetryTextSink>,
        cancellation: CancellationToken,
    ) -> std::result::Result<
        orch_core::store::retries::stream::RetryTextPage,
        orch_core::store::retries::stream::RetryStreamError,
    > {
        self.inner
            .read_retry_text(after, limit, sink, cancellation)
            .await
    }
}
#[async_trait::async_trait]
impl orch_core::store::attention::AttentionRead for ReceiptView {
    async fn read_attention(
        &self,
        id: u64,
    ) -> orch_core::store::Result<Option<orch_core::store::attention::Attention>> {
        self.inner.read_attention(id).await
    }
    async fn read_attention_page(
        &self,
        filter: orch_core::store::attention::AttentionFilter,
        after: Option<&orch_core::store::attention::AttentionCursor>,
        limit: usize,
    ) -> orch_core::store::Result<orch_core::store::attention::AttentionPage> {
        self.inner.read_attention_page(filter, after, limit).await
    }
}
#[async_trait::async_trait]
impl orch_core::store::events::EventRead for ReceiptView {
    async fn read_events(
        &self,
        run: &str,
        after_seq: u64,
        limit: usize,
    ) -> orch_core::store::Result<Vec<orch_core::store::events::SequencedEvent>> {
        self.inner.read_events(run, after_seq, limit).await
    }
    async fn read_events_tail(
        &self,
        run: &str,
        count: usize,
    ) -> orch_core::store::Result<Vec<orch_core::store::events::SequencedEvent>> {
        self.inner.read_events_tail(run, count).await
    }
    async fn read_event_gaps(
        &self,
        run: &str,
    ) -> orch_core::store::Result<Vec<orch_core::store::events::EventGap>> {
        self.inner.read_event_gaps(run).await
    }
}
#[async_trait::async_trait]
impl orch_core::store::intents::IntentRead for ReceiptView {
    async fn read_intent(
        &self,
        id: u64,
    ) -> orch_core::store::Result<Option<orch_core::store::intents::Intent>> {
        self.inner.read_intent(id).await
    }
    async fn read_pending_intents(
        &self,
        after: u64,
        limit: usize,
    ) -> orch_core::store::Result<Vec<orch_core::store::intents::Intent>> {
        self.inner.read_pending_intents(after, limit).await
    }
}
#[async_trait::async_trait]
impl orch_core::store::leases::LeaseRead for ReceiptView {
    async fn read_lease(&self, task: &str) -> orch_core::store::Result<Option<Lease>> {
        if self.mode == 12 {
            return self.inner.read_lease(task).await;
        }
        Ok(self
            .read_leases()
            .await?
            .into_iter()
            .find(|lease| lease.task == task))
    }
    async fn read_agent_lease(&self, agent: &str) -> orch_core::store::Result<Option<Lease>> {
        self.inner.read_agent_lease(agent).await
    }
    async fn read_leases(&self) -> orch_core::store::Result<Vec<Lease>> {
        if self.mode == 12 {
            return Err(StoreError::Backend(orch_core::Error::other(
                "unreadable lease inventory",
            )));
        }
        let mut leases = self.inner.read_leases().await?;
        if matches!(self.mode, 10 | 11 | 13) {
            let lease = leases
                .iter_mut()
                .find(|lease| lease.run == "run")
                .expect("original receipt lease");
            if self.mode == 13 {
                lease.epoch += 1;
            } else {
                let mut other = lease.clone();
                other.task = "other-task".into();
                if self.mode == 10 {
                    leases.push(other);
                } else {
                    *lease = other;
                }
            }
        }
        Ok(leases)
    }
}
#[async_trait::async_trait]
impl orch_core::store::retries::RetryRead for ReceiptView {
    async fn read_retry(
        &self,
        task: &str,
    ) -> orch_core::store::Result<Option<orch_core::store::retries::Retry>> {
        self.inner.read_retry(task).await
    }
    async fn read_due_retries(
        &self,
        now_ms: i64,
        limit: usize,
    ) -> orch_core::store::Result<Vec<orch_core::store::retries::Retry>> {
        self.inner.read_due_retries(now_ms, limit).await
    }
    async fn read_retries(
        &self,
        after: Option<&orch_core::store::retries::RetryCursor>,
        limit: usize,
    ) -> orch_core::store::Result<orch_core::store::retries::RetryPage> {
        self.inner.read_retries(after, limit).await
    }
}

impl orch_core::store::expiry::ExpiryRead for ReceiptView {}

#[async_trait]
impl ReadSnapshot for ReceiptView {
    fn caller(&self) -> &Caller {
        &self.caller
    }

    async fn get(&self, kind: EntityKind, id: &str) -> orch_core::store::Result<Option<Record>> {
        let mut row = self.inner.get(kind, id).await?;
        if kind == EntityKind::Run && id == "run" && matches!(self.mode, 14..=19) {
            let record = row.as_mut().expect("committed run");
            let Entity::Run(run) = &mut record.entity else {
                panic!("run record")
            };
            match self.mode {
                14 => run.process_start = None,
                15 => run.process_start = Some("linux:other:1".into()),
                16 => run
                    .process_start
                    .as_mut()
                    .expect("committed identity")
                    .push('1'),
                17 => *run.pid.as_mut().expect("committed pid") += 1,
                18 => record.revision = record.revision.next().expect("next revision"),
                19 => run.prompt = "different prompt".into(),
                _ => unreachable!("matched a run discrepancy"),
            }
        }
        Ok(row)
    }

    async fn list(
        &self,
        filter: &orch_core::store::Filter,
        page: &orch_core::store::PageRequest,
    ) -> orch_core::store::Result<orch_core::store::Page<Record>> {
        self.inner.list(filter, page).await
    }
}

/// Return an error after the underlying backend commits, or roll it back after
/// the real callback. This exercises the actual receipt boundary, not a mock UoW.
struct FaultStorage {
    inner: Arc<dyn Storage>,
    mode: usize,
    writes: AtomicUsize,
    reads: AtomicUsize,
}
#[async_trait]
impl Storage for FaultStorage {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.mode == 3 {
            return Err(StoreError::Backend(orch_core::Error::other(
                "unreadable fresh snapshot",
            )));
        }
        let view = self.inner.read(caller).await?;
        if matches!(self.mode, 10..=20) {
            let mut caller = view.caller().clone();
            if self.mode == 20 {
                caller.project = "other-project".into();
            }
            return Ok(Box::new(ReceiptView {
                inner: view,
                caller,
                mode: self.mode,
            }));
        }
        Ok(view)
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        // Claims is the owned Running publication: its answer is faulted like
        // any other. The barriers pass through.
        if lane != Lane::Claims {
            return self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
        }
        self.faulted(caller, lane, work, Some(evidence)).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.faulted(caller, lane, work, None).await
    }
}
impl FaultStorage {
    async fn faulted(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Option<Arc<dyn orch_core::store::CommitEvidence>>,
    ) -> orch_core::store::Result<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        let work: WriteWork = if self.mode == 2 {
            Box::new(move |u| {
                work(u)?;
                Err(StoreError::Backend(orch_core::Error::other(
                    "exact rolled back commit",
                )))
            })
        } else {
            work
        };
        match evidence {
            Some(evidence) => {
                self.inner
                    .write_daemon_owned(caller.clone(), lane, work, evidence)
                    .await?
            }
            None => self.inner.write(caller.clone(), lane, work).await?,
        }
        if matches!(self.mode, 4..=6 | 8) {
            let mode = self.mode;
            self.inner
                .transaction(caller, Lane::Entities, move |u| {
                    if mode == 4 {
                        // Whenever it completed, it is past retention now.
                        assert_eq!(u.delete_finished_intents(i64::MAX, 1000)?, 1);
                    } else if mode == 6 {
                        let row = u.get(EntityKind::Agent, "agent")?.unwrap();
                        let Entity::Agent(mut agent) = row.entity else {
                            panic!("agent")
                        };
                        agent.current_task = Some("reassigned".into());
                        u.update(Entity::Agent(agent), row.revision)?;
                    } else if mode == 8 {
                        let row = u.get(EntityKind::Task, "task")?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            panic!("task")
                        };
                        assert_eq!(
                            task.proof.as_ref().unwrap().branch.as_deref(),
                            Some("orch/task")
                        );
                        task.proof.as_mut().unwrap().branch = Some("orch/changed".into());
                        u.update(Entity::Task(task), row.revision)?;
                    } else {
                        let lease = u.get_lease("task")?.unwrap();
                        u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                    }
                    Ok(())
                })
                .await?;
        }
        Err(StoreError::Backend(orch_core::Error::other(
            "exact lost commit receipt",
        )))
    }
}

#[tokio::test]
async fn lost_receipt_releases_only_after_exact_fresh_snapshot_and_never_retries() {
    for kind in ["memory", "file", "sqlite"] {
        for mode in [1, 2, 3, 4, 5, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let PrepareOutcome::Prepared(mut prepared) =
                prepare(fixture.storage.as_ref(), request()).await
            else {
                panic!("prepare")
            };
            let before = state(fixture.storage.as_ref()).await;
            let manager = Arc::new(FakeHeldProcessManager::new());
            let child = held(&mut prepared, &manager).await;
            let storage = FaultStorage {
                inner: fixture.storage.clone(),
                mode,
                writes: AtomicUsize::new(0),
                reads: AtomicUsize::new(0),
            };
            let result = complete(&storage, *prepared, child, manager.clone()).await;
            assert_eq!(storage.writes.load(Ordering::SeqCst), 1);
            assert_eq!(storage.reads.load(Ordering::SeqCst), 1);
            if mode == 1 {
                result.unwrap();
                assert_eq!(manager.counts(), (1, 1, 0, 1));
            } else {
                let StartError::AfterClaim(failure) = result.err().unwrap() else {
                    panic!("claim handoff")
                };
                assert!(
                    matches!(*failure.cause, StartError::Store(StoreError::Backend(ref e)) if e.to_string()==if mode==2 {"exact rolled back commit"} else {"exact lost commit receipt"})
                );
                assert_eq!(failure.phase, StartPhase::CommitUnknown);
                assert_eq!(failure.claim.lease, before.1[0]);
                assert_eq!(failure.claim.intent, before.2[0]);
                assert_eq!(manager.counts(), (1, 0, 1, 1));
                assert!(manager.markers().is_empty());
                if mode == 2 {
                    assert_eq!(state(fixture.storage.as_ref()).await, before);
                }
            }
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn tx2_aborts_a_held_child_when_the_staged_prompt_differs() {
    let fixture = Fixture::new("sqlite").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let PrepareOutcome::Prepared(mut prepared) = prepare(fixture.storage.as_ref(), request()).await
    else {
        panic!("prepare")
    };
    let sql = fixture.sqlite.as_ref().expect("native storage");
    prepared.staged_prompt = Some(Box::new(
        sql.stage_run_prompt(
            "different bytes",
            &orch_infra::sqlite::DeletionExclusion::default(),
        )
        .expect("stage a deliberately mismatched prompt"),
    ));
    let manager = Arc::new(FakeHeldProcessManager::new());
    let child = held(&mut prepared, &manager).await;
    let before = state(fixture.storage.as_ref()).await;
    let result = complete(fixture.storage.as_ref(), *prepared, child, manager.clone()).await;
    let StartError::AfterClaim(failure) = result.err().expect("TX2 must refuse") else {
        panic!("claim handoff")
    };
    assert_eq!(failure.phase, StartPhase::Preparing);
    assert!(
        matches!(*failure.cause, StartError::Store(StoreError::Backend(ref error))
        if error.to_string() == "staged run prompt does not match TX2")
    );
    assert_eq!(manager.counts(), (1, 0, 1, 1));
    assert!(manager.markers().is_empty());
    assert_eq!(state(fixture.storage.as_ref()).await, before);
    sql.close().await.expect("close invented storage");
}

#[tokio::test]
async fn stale_revision_epoch_and_cancel_abort_the_held_owner_without_events() {
    for kind in ["memory", "file", "sqlite"] {
        for fault in [0, 1, 2] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let PrepareOutcome::Prepared(mut prepared) =
                prepare(fixture.storage.as_ref(), request()).await
            else {
                panic!("prepare")
            };
            let manager = Arc::new(FakeHeldProcessManager::new());
            let child = held(&mut prepared, &manager).await;
            let identity = child.identity().clone();
            let expected = prepared.identity(caller());
            let lease = prepared.lease.clone();
            if fault < 2 {
                fixture
                    .storage
                    .transaction(caller(), Lane::Entities, move |u| {
                        if fault == 0 {
                            let row = u.get(EntityKind::Run, "run")?.unwrap();
                            u.update(row.entity, row.revision)?;
                        } else {
                            u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                        }
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            let before = state(fixture.storage.as_ref()).await;
            let token = CancellationToken::new();
            if fault == 2 {
                token.cancel();
            }
            let result = commit_held_start(
                fixture.storage.as_ref(),
                caller(),
                *prepared,
                child,
                manager.clone(),
                HeldPublication {
                    branch: None,
                    prompt: "prompt".into(),
                    workspace_display: "display".into(),
                    events: events(),
                },
                token,
            )
            .await;
            let StartError::AfterClaim(failure) = result.err().unwrap() else {
                panic!("claim handoff")
            };
            assert_eq!(failure.phase, StartPhase::Preparing);
            assert_eq!(failure.claim.task, expected.task);
            assert_eq!(failure.claim.run, expected.run);
            assert_eq!(failure.claim.lease, expected.lease);
            assert_eq!(failure.claim.intent, expected.intent);
            assert_eq!(failure.claim.process, Some(identity));
            if fault == 2 {
                assert!(matches!(*failure.cause, StartError::Cancelled));
            }
            assert_eq!(manager.counts(), (1, 0, 1, 1));
            assert!(manager.markers().is_empty());
            assert_eq!(state(fixture.storage.as_ref()).await, before);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn full_start_lifecycle_consumes_and_drops_pages_before_claim_and_held_release() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        fixture
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                for n in 0..3 {
                    u.put_retry(&Retry {
                        task: format!("t{n}"),
                        attempt: 1,
                        due_at: n,
                        error: "abc".into(),
                    })?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let consumed = Arc::new(AtomicUsize::new(0));
        let count = consumed.clone();
        let scratch = fixture.scratch.clone();
        let manager = Arc::new(FakeHeldProcessManager::new());
        let process = manager.clone();
        let preparation_scratch = scratch.clone();
        let outcome = start_lifecycle(
            StartContext {
                owned: false,
                storage: fixture.storage.as_ref(),
                caller: caller(),
                scratch: fixture.scratch.clone(),
                diagnostic_limit: 2,
                cancellation: CancellationToken::new(),
            },
            request(),
            NoopSpawnAdmission.reserve().await,
            move |reader| {
                // Each page owns three slots. A previous retained owner would make
                // this 58, even if the old page's text had already been consumed.
                assert_eq!(
                    crate::container::diagnostic_fixture::available(&scratch),
                    61
                );
                let mut bytes = vec![];
                reader.read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes.len() % 33, 0);
                count.fetch_add(bytes.len() / 33, Ordering::SeqCst);
                Ok(())
            },
            move |mut prepared| async move {
                assert_eq!(consumed.load(Ordering::SeqCst), 3);
                assert_eq!(
                    crate::container::diagnostic_fixture::available(&preparation_scratch),
                    64
                );
                assert!(process.markers().is_empty());
                let child = held(&mut prepared, &process).await;
                Ok(PreparedLaunch {
                    prepared,
                    child,
                    publication: HeldPublication {
                        branch: None,
                        prompt: "full lifecycle prompt".into(),
                        workspace_display: "display".into(),
                        events: events(),
                    },
                })
            },
            manager.clone(),
        )
        .await
        .unwrap();
        let LifecycleOutcome::Released(started) = outcome else {
            panic!("lifecycle refused")
        };
        assert_eq!(started.run.revision.get(), 2);
        assert_eq!(manager.counts(), (1, 1, 0, 1));
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn dropping_the_actual_lifecycle_during_preparation_reaps_the_owned_held_child() {
    let fixture = Fixture::new("memory").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let manager = Arc::new(FakeHeldProcessManager::new());
    let process = manager.clone();
    let (entered, entry) = tokio::sync::oneshot::channel();
    let mut future = Box::pin(start_lifecycle(
        StartContext {
            owned: false,
            storage: fixture.storage.as_ref(),
            caller: caller(),
            scratch: fixture.scratch.clone(),
            diagnostic_limit: 2,
            cancellation: CancellationToken::new(),
        },
        request(),
        NoopSpawnAdmission.reserve().await,
        |_| Ok(()),
        move |mut prepared| async move {
            let child = held(&mut prepared, &process).await;
            entered.send(()).unwrap();
            std::future::pending::<()>().await;
            Ok(PreparedLaunch {
                prepared,
                child,
                publication: HeldPublication {
                    branch: None,
                    prompt: String::new(),
                    workspace_display: String::new(),
                    events: vec![],
                },
            })
        },
        manager.clone(),
    ));
    tokio::select! {
        result=&mut future=>panic!("unexpected lifecycle result: {}",result.is_ok()),
        result=entry=>result.unwrap(),
    }
    assert_eq!(manager.counts(), (1, 0, 0, 0));
    drop(future);
    assert_eq!(manager.counts(), (1, 0, 1, 1));
    let current = state(fixture.storage.as_ref()).await;
    let row = current
        .0
        .iter()
        .find(|r| r.entity.kind() == EntityKind::Run)
        .unwrap();
    assert!(
        matches!(&row.entity,Entity::Run(r) if r.status==RunStatus::Preparing && r.pid.is_none() && r.process_start.is_none())
    );
    assert!(current.4.is_empty());
}

#[tokio::test]
async fn damaged_file_allocation_precedes_held_and_preserves_exact_backend_detail() {
    let fixture = Fixture::new("file").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    assert!(matches!(
        prepare(fixture.storage.as_ref(), request()).await,
        PrepareOutcome::Prepared(_)
    ));
    let path = fixture
        .root
        .path()
        .join("file/p-73796e746865746963/state.json");
    let mut document: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
    assert_eq!(document["leases"]["leases"].as_object().unwrap().len(), 1);
    document["allocations"]["watermarks"]["task"]["run_no"] = serde_json::json!(0);
    let damaged = serde_json::to_vec(&document).unwrap();
    tokio::fs::write(&path, &damaged).await.unwrap();
    let original = fixture.storage.read(caller()).await.err().unwrap();
    assert!(matches!(original, StoreError::Backend(_)));
    let mut req = request();
    req.selection.run_id = "next".into();
    req.key = "synthetic-start-2".into();
    let result = prepare_start(
        fixture.storage.as_ref(),
        caller(),
        req,
        NoopSpawnAdmission.reserve().await,
        CancellationToken::new(),
    )
    .await;
    assert!(
        matches!(result,Err(StartError::Store(StoreError::Backend(ref e))) if e.to_string()==original.to_string())
    );
    assert_eq!(tokio::fs::read(path).await.unwrap(), damaged);
}

#[tokio::test]
async fn task_only_revision_change_aborts_before_running_write() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        let PrepareOutcome::Prepared(mut prepared) =
            prepare(fixture.storage.as_ref(), request()).await
        else {
            panic!("prepare")
        };
        let manager = Arc::new(FakeHeldProcessManager::new());
        let child = held(&mut prepared, &manager).await;
        fixture
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Task, "task")?.unwrap();
                u.update(row.entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let before = state(fixture.storage.as_ref()).await;
        let error = complete(fixture.storage.as_ref(), *prepared, child, manager.clone())
            .await
            .err()
            .unwrap();
        let StartError::AfterClaim(failure) = error else {
            panic!("claim handoff")
        };
        assert_eq!(failure.phase, StartPhase::Preparing);
        assert!(matches!(
            *failure.cause,
            StartError::Store(StoreError::StaleRevision { .. })
        ));
        assert_eq!(state(fixture.storage.as_ref()).await, before);
        assert_eq!(manager.counts(), (1, 0, 1, 1));
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn agent_only_revision_change_aborts_before_running_write() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        let PrepareOutcome::Prepared(mut prepared) =
            prepare(fixture.storage.as_ref(), request()).await
        else {
            panic!("prepare")
        };
        let manager = Arc::new(FakeHeldProcessManager::new());
        let child = held(&mut prepared, &manager).await;
        fixture
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Agent, "agent")?.unwrap();
                u.update(row.entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let before = state(fixture.storage.as_ref()).await;
        let error = complete(fixture.storage.as_ref(), *prepared, child, manager.clone())
            .await
            .err()
            .unwrap();
        let StartError::AfterClaim(failure) = error else {
            panic!("claim handoff")
        };
        assert_eq!(failure.phase, StartPhase::Preparing);
        assert!(matches!(
            *failure.cause,
            StartError::Store(StoreError::StaleRevision { .. })
        ));
        assert_eq!(state(fixture.storage.as_ref()).await, before);
        assert_eq!(manager.counts(), (1, 0, 1, 1));
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

/// The contender that does not win a start race. Every backend refuses it with
/// the stale task revision. SQLite's claims lane also queues the second request
/// behind the winner's commit under a 50 ms wait budget (R128); a winner whose
/// commit is slow (a stalled disk, a loaded host) makes the writer refuse the
/// still-queued loser with exactly this error before it runs. That refusal ran
/// no body, so the persisted-state assertions below still hold. The claim
/// tests accept it the same way (`claim_v2::tests::RaceLoser`).
#[derive(Clone, Copy)]
enum StartLoser {
    RevisionOnly,
    SqliteClaims,
}

impl StartLoser {
    fn for_backend(kind: &str) -> Self {
        if kind == "sqlite" {
            Self::SqliteClaims
        } else {
            Self::RevisionOnly
        }
    }

    fn accepts(self, outcome: &Result<PrepareOutcome>) -> bool {
        matches!(
            outcome,
            Err(StartError::Store(StoreError::StaleRevision { .. }))
        ) || (matches!(self, Self::SqliteClaims)
            && matches!(outcome,
                Err(StartError::Store(StoreError::Backend(orch_core::Error::Domain(
                    orch_domain::DomainError::Other(message))))) if message == "overloaded"))
    }
}

#[test]
fn start_loser_accepts_only_a_stale_revision_or_the_exact_sqlite_overload() {
    let overloaded = || {
        Err(StartError::Store(StoreError::Backend(
            orch_core::Error::other("overloaded"),
        )))
    };
    assert!(StartLoser::SqliteClaims.accepts(&overloaded()));
    assert!(!StartLoser::RevisionOnly.accepts(&overloaded()));
    for outcome in [
        Err(StartError::Store(StoreError::Backend(
            orch_core::Error::other("storage_unavailable"),
        ))),
        Err(StartError::Store(StoreError::Backend(
            orch_core::Error::other("SQLite storage operation failed"),
        ))),
        Err(StartError::Store(StoreError::Backend(
            orch_core::Error::other("not overloaded"),
        ))),
        Err(StartError::Store(StoreError::Backend(
            orch_core::Error::invalid_arguments("overloaded"),
        ))),
        Err(StartError::Store(StoreError::CounterExhausted)),
        Err(StartError::Admission),
        Err(StartError::Cancelled),
    ] {
        assert!(
            !StartLoser::SqliteClaims.accepts(&outcome),
            "{:?}",
            outcome.map(|_| "outcome")
        );
    }
}

#[tokio::test]
async fn automatic_and_explicit_start_contention_has_one_distinct_agent_winner() {
    for kind in ["memory", "file", "sqlite"] {
        for explicit in [false, true] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            fixture
                .storage
                .transaction(caller(), Lane::Entities, |u| {
                    let row = u.get(EntityKind::Agent, "agent")?.unwrap();
                    let Entity::Agent(mut agent) = row.entity else {
                        panic!("agent")
                    };
                    agent.id = "agent-other".into();
                    u.create(Entity::Agent(agent))?;
                    Ok(())
                })
                .await
                .unwrap();
            let contender = |other: bool| {
                let mut req = request();
                req.explicit = explicit;
                if other {
                    req.selection.agent_id = "agent-other".into();
                    req.selection.run_id = "run-other".into();
                    req.key = "synthetic-start-2".into();
                }
                req
            };
            let (a, b) = tokio::join!(
                prepare_start(
                    fixture.storage.as_ref(),
                    caller(),
                    contender(false),
                    NoopSpawnAdmission.reserve().await,
                    CancellationToken::new()
                ),
                prepare_start(
                    fixture.storage.as_ref(),
                    caller(),
                    contender(true),
                    NoopSpawnAdmission.reserve().await,
                    CancellationToken::new()
                )
            );
            let results = [a, b];
            let loser = StartLoser::for_backend(kind);
            let describe = || {
                results
                    .iter()
                    .map(|r| r.as_ref().map(|_| "outcome").map_err(|e| format!("{e:?}")))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                results
                    .iter()
                    .filter(|r| matches!(r, Ok(PrepareOutcome::Prepared(_))))
                    .count(),
                1,
                "{kind} {:?}",
                describe()
            );
            assert_eq!(
                results.iter().filter(|r| loser.accepts(r)).count(),
                1,
                "{kind} {:?}",
                describe()
            );
            let view = fixture.storage.read(caller()).await.unwrap();
            let leases = view.read_leases().await.unwrap();
            assert_eq!(leases.len(), 1);
            let intents = view.read_pending_intents(0, 1000).await.unwrap();
            assert_eq!(intents.len(), 1);
            assert_eq!(
                intents[0].payload,
                IntentPayload::ProcessStart {
                    run: leases[0].run.clone()
                }
            );
            let mut runs = 0;
            for id in ["run", "run-other"] {
                runs += usize::from(view.get(EntityKind::Run, id).await.unwrap().is_some());
            }
            assert_eq!(runs, 1);
            drop(view);
            // However the loser was refused, its own request must now fail
            // deterministically on the stale task revision and change nothing.
            let winner = leases[0].run.clone();
            let loser_request = contender(winner == "run");
            let retried = prepare_start(
                fixture.storage.as_ref(),
                caller(),
                loser_request,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
            )
            .await;
            assert!(
                matches!(
                    retried,
                    Err(StartError::Store(StoreError::StaleRevision { .. }))
                ),
                "{kind} {:?}",
                retried.map(|_| "outcome")
            );
            let view = fixture.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_leases().await.unwrap(), leases);
            assert_eq!(view.read_pending_intents(0, 1000).await.unwrap(), intents);
            drop(view);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

// Count actual user callback entry under real Claims admission, distinguishing
// pre-callback deadline refusal from a transactional revision conflict.
struct CountClaims {
    inner: Arc<dyn Storage>,
    callbacks: Arc<AtomicUsize>,
    callback_error: bool,
}
#[async_trait]
impl Storage for CountClaims {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let callbacks = self.callbacks.clone();
        let callback_error = self.callback_error;
        self.inner
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    if lane == Lane::Claims {
                        callbacks.fetch_add(1, Ordering::SeqCst);
                        if callback_error {
                            return Err(StoreError::Backend(orch_core::Error::other("overloaded")));
                        }
                    }
                    work(unit)
                }),
            )
            .await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
fn classified_loser(
    result: &std::result::Result<PrepareOutcome, StartError>,
    callbacks: usize,
    sqlite: bool,
) -> bool {
    match result {
        Err(StartError::Store(StoreError::StaleRevision {
            kind: EntityKind::Task,
            id,
            expected,
            actual,
        })) => {
            callbacks == 1
                && id == "task"
                && *expected == orch_core::store::Revision::ONE
                && *actual == Some(orch_core::store::Revision::ONE.next().unwrap())
        }
        Err(StartError::Store(StoreError::Backend(orch_core::Error::Domain(
            orch_domain::DomainError::Other(message),
        )))) => sqlite && callbacks == 0 && message == "overloaded",
        _ => false,
    }
}
#[tokio::test]
async fn automatic_and_explicit_start_contention_classifies_the_loser_by_claims_callback_entry() {
    for kind in ["memory", "file", "sqlite"] {
        for explicit in [false, true] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            fixture
                .storage
                .transaction(caller(), Lane::Entities, |unit| {
                    let row = unit.get(EntityKind::Agent, "agent")?.unwrap();
                    let Entity::Agent(mut agent) = row.entity else {
                        panic!("agent")
                    };
                    agent.id = "agent-other".into();
                    unit.create(Entity::Agent(agent))?;
                    Ok(())
                })
                .await
                .unwrap();
            let view = fixture.storage.read(caller()).await.unwrap();
            let agents = [
                view.get(EntityKind::Agent, "agent").await.unwrap().unwrap(),
                view.get(EntityKind::Agent, "agent-other")
                    .await
                    .unwrap()
                    .unwrap(),
            ];
            drop(view);
            let left_count = Arc::new(AtomicUsize::new(0));
            let right_count = Arc::new(AtomicUsize::new(0));
            let left_store = CountClaims {
                inner: fixture.storage.clone(),
                callbacks: left_count.clone(),
                callback_error: false,
            };
            let right_store = CountClaims {
                inner: fixture.storage.clone(),
                callbacks: right_count.clone(),
                callback_error: false,
            };
            let mut left = request();
            left.explicit = explicit;
            let mut right = request();
            right.explicit = explicit;
            right.selection.agent_id = "agent-other".into();
            right.selection.run_id = "run-other".into();
            right.key = "synthetic-start-2".into();
            let (a, b) = tokio::join!(
                prepare_start(
                    &left_store,
                    caller(),
                    left,
                    NoopSpawnAdmission.reserve().await,
                    CancellationToken::new()
                ),
                prepare_start(
                    &right_store,
                    caller(),
                    right,
                    NoopSpawnAdmission.reserve().await,
                    CancellationToken::new()
                )
            );
            let results = [a, b];
            let counts = [
                left_count.load(Ordering::SeqCst),
                right_count.load(Ordering::SeqCst),
            ];
            let winner = results
                .iter()
                .position(|result| matches!(result, Ok(PrepareOutcome::Prepared(_))))
                .expect("one winner");
            let loser = 1 - winner;
            assert_eq!(
                results
                    .iter()
                    .filter(|result| matches!(result, Ok(PrepareOutcome::Prepared(_))))
                    .count(),
                1
            );
            assert_eq!(counts[winner], 1);
            assert!(
                classified_loser(&results[loser], counts[loser], kind == "sqlite"),
                "{kind}/{explicit}: counts={counts:?} loser={:?}",
                results[loser].as_ref().err()
            );
            let Ok(PrepareOutcome::Prepared(prepared)) = &results[winner] else {
                unreachable!()
            };
            let view = fixture.storage.read(caller()).await.unwrap();
            let leases = view.read_leases().await.unwrap();
            assert_eq!(leases, vec![prepared.lease.clone()]);
            let intents = view.read_pending_intents(0, 1000).await.unwrap();
            assert_eq!(intents, vec![prepared.intent.clone()]);
            assert_eq!(
                intents[0].payload,
                IntentPayload::ProcessStart {
                    run: prepared.lease.run.clone()
                }
            );
            assert_eq!(
                view.get(EntityKind::Task, "task").await.unwrap().as_ref(),
                Some(&prepared.task)
            );
            assert_eq!(
                prepared.task.revision,
                orch_core::store::Revision::ONE.next().unwrap()
            );
            assert_eq!(
                view.get(EntityKind::Agent, &prepared.lease.agent)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(&prepared.agent)
            );
            assert_eq!(
                prepared.agent.revision,
                orch_core::store::Revision::ONE.next().unwrap()
            );
            assert_eq!(
                view.get(EntityKind::Agent, agents[loser].entity.id())
                    .await
                    .unwrap()
                    .as_ref(),
                Some(&agents[loser])
            );
            assert_eq!(
                view.get(EntityKind::Run, &prepared.lease.run)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(&prepared.run)
            );
            let losing_run = if loser == 0 { "run" } else { "run-other" };
            assert!(
                view.get(EntityKind::Run, losing_run)
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(view);
            // Positive semantic control, admitted separately with the original
            // stale selection and ordinary budget. No retry loop or waiver.
            let count = Arc::new(AtomicUsize::new(0));
            let positive = CountClaims {
                inner: fixture.storage.clone(),
                callbacks: count.clone(),
                callback_error: false,
            };
            let mut stale = request();
            stale.explicit = explicit;
            stale.selection.agent_id = agents[loser].entity.id().into();
            stale.selection.run_id = "run-stale-positive".into();
            stale.key = "synthetic-stale-positive".into();
            let stale = prepare_start(
                &positive,
                caller(),
                stale,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
            )
            .await;
            assert!(classified_loser(
                &stale,
                count.load(Ordering::SeqCst),
                false
            ));
            let count = Arc::new(AtomicUsize::new(0));
            let injected = CountClaims {
                inner: fixture.storage.clone(),
                callbacks: count.clone(),
                callback_error: true,
            };
            let mut input = request();
            input.key = "synthetic-callback-overload".into();
            let error = prepare_start(
                &injected,
                caller(),
                input,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
            )
            .await;
            assert_eq!(count.load(Ordering::SeqCst), 1);
            assert!(
                !classified_loser(&error, 1, true),
                "callback overload must not qualify as admission refusal"
            );
            assert!(!classified_loser(
                &Err(StartError::Store(StoreError::Backend(
                    orch_core::Error::other("different backend")
                ))),
                0,
                true
            ));
            eprintln!(
                "I1_CLASSIFIED kind={kind} explicit={explicit} callbacks={counts:?} one_winner=true exact_loser_unchanged=true stale_positive=true callback_overload_rejected=true"
            );
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn automatic_and_explicit_start_rollback_restores_retry_key_and_epoch() {
    for kind in ["memory", "file", "sqlite"] {
        for explicit in [false, true] {
            let fixture = Fixture::new(kind).await;
            seed(
                fixture.storage.as_ref(),
                if explicit {
                    TaskStatus::Failed
                } else {
                    TaskStatus::Retrying
                },
                if explicit { 3 } else { 1 },
                true,
            )
            .await;
            let before = state(fixture.storage.as_ref()).await;
            let fault = FaultStorage {
                inner: fixture.storage.clone(),
                mode: 2,
                writes: AtomicUsize::new(0),
                reads: AtomicUsize::new(0),
            };
            let mut req = request();
            req.explicit = explicit;
            req.selection.now_ms = 20_000;
            let result = prepare_start(
                &fault,
                caller(),
                req,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
            )
            .await;
            assert!(matches!(
                result,
                Err(StartError::Store(StoreError::Backend(_)))
            ));
            assert_eq!(state(fixture.storage.as_ref()).await, before);
            let mut req = request();
            req.explicit = explicit;
            req.selection.now_ms = 20_000;
            let PrepareOutcome::Prepared(prepared) = prepare(fixture.storage.as_ref(), req).await
            else {
                panic!("key must remain New")
            };
            assert_eq!(prepared.lease.epoch, 1);
            let Entity::Run(run) = prepared.run.entity else {
                panic!("run")
            };
            assert_eq!(run.attempt, if explicit { 1 } else { 2 });
            assert!(state(fixture.storage.as_ref()).await.3.is_none());
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn failed_release_preserves_exact_postclaim_identity() {
    use orch_core::process::{ExitOutcome, IdentifiedStop};
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        let PrepareOutcome::Prepared(mut prepared) =
            prepare(fixture.storage.as_ref(), request()).await
        else {
            panic!("prepare")
        };
        let manager = Arc::new(FakeHeldProcessManager::new());
        let child = held(&mut prepared, &manager).await;
        manager.exit_held(
            child.identity(),
            ExitOutcome {
                code: Some(1),
                signal: None,
            },
        );
        let error = complete(fixture.storage.as_ref(), *prepared, child, manager.clone())
            .await
            .err()
            .unwrap();
        let StartError::AfterClaim(failure) = error else {
            panic!("claim handoff")
        };
        assert_eq!(failure.phase, StartPhase::RunningConfirmed);
        assert_eq!(failure.claim.caller, caller());
        assert_eq!(failure.claim.lease.task, "task");
        assert_eq!(failure.claim.lease.run, "run");
        assert!(failure.claim.process.is_some());
        assert!(matches!(*failure.cause, StartError::Process(_)));
        assert_eq!(
            failure.cleanup_outcome,
            Some(CleanupOutcome::Identified(IdentifiedStop::NotRunning)),
        );
        assert!(manager.markers().is_empty());
        let durable = state(fixture.storage.as_ref()).await;
        assert_eq!(durable.1.len(), 1);
        assert!(durable.2.is_empty());
        assert_eq!(durable.4.len(), 1);
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

struct FailingAbort(orch_core::process::ProcessIdentity);
#[async_trait]
impl orch_core::process::HeldOwner for FailingAbort {
    fn identity(&self) -> &orch_core::process::ProcessIdentity {
        &self.0
    }
    fn try_exit(&self) -> Option<orch_core::process::ExitOutcome> {
        None
    }
    fn release(self: Box<Self>) -> orch_core::Result<SpawnedChild> {
        panic!("must abort")
    }
    async fn abort(self: Box<Self>) -> orch_core::Result<()> {
        Err(orch_core::Error::other("reap timeout"))
    }
}

#[tokio::test]
async fn failed_abort_keeps_stale_revision_and_secondary_reap_failure() {
    let fixture = Fixture::new("memory").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let PrepareOutcome::Prepared(mut prepared) = prepare(fixture.storage.as_ref(), request()).await
    else {
        panic!("prepare")
    };
    fixture
        .storage
        .transaction(caller(), Lane::Entities, |u| {
            let row = u.get(EntityKind::Run, "run")?.unwrap();
            u.update(row.entity, row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    drop(prepared.admission.take());
    let child = HeldChild::new(Box::new(FailingAbort(
        orch_core::process::ProcessIdentity {
            pid: 4242,
            start: orch_core::process::ProcessStart::from_recorded("synthetic:1").unwrap(),
        },
    )));
    let error = complete(
        fixture.storage.as_ref(),
        *prepared,
        child,
        Arc::new(FakeHeldProcessManager::new()),
    )
    .await
    .err()
    .unwrap();
    let StartError::AfterClaim(failure) = error else {
        panic!("claim handoff")
    };
    assert_eq!(failure.phase, StartPhase::Preparing);
    assert!(matches!(
        *failure.cause,
        StartError::Store(StoreError::StaleRevision { .. })
    ));
    assert_eq!(failure.cleanup.unwrap().to_string(), "reap timeout");
}

struct CancelReceipt {
    inner: Arc<dyn Storage>,
    token: CancellationToken,
    receipt: bool,
}
#[async_trait]
impl Storage for CancelReceipt {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await?;
        self.token.cancel();
        if !self.receipt {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn cancellation_after_commit_distinguishes_confirmed_from_unknown_receipt() {
    for kind in ["memory", "file", "sqlite"] {
        for receipt in [false, true] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let PrepareOutcome::Prepared(mut prepared) =
                prepare(fixture.storage.as_ref(), request()).await
            else {
                panic!("prepare")
            };
            let manager = Arc::new(FakeHeldProcessManager::new());
            let child = held(&mut prepared, &manager).await;
            let expected = prepared.identity(caller());
            let identity = child.identity().clone();
            let token = CancellationToken::new();
            let storage = CancelReceipt {
                inner: fixture.storage.clone(),
                token: token.clone(),
                receipt,
            };
            let error = commit_held_start(
                &storage,
                caller(),
                *prepared,
                child,
                manager.clone(),
                HeldPublication {
                    branch: None,
                    prompt: "p".into(),
                    workspace_display: "d".into(),
                    events: events(),
                },
                token,
            )
            .await
            .err()
            .unwrap();
            let StartError::AfterClaim(failure) = error else {
                panic!("claim handoff")
            };
            assert_eq!(
                failure.phase,
                if receipt {
                    StartPhase::RunningConfirmed
                } else {
                    StartPhase::CommitUnknown
                }
            );
            assert_eq!(failure.claim.task, expected.task);
            assert_eq!(failure.claim.run, expected.run);
            assert_eq!(failure.claim.lease, expected.lease);
            assert_eq!(failure.claim.intent, expected.intent);
            assert_eq!(failure.claim.process, Some(identity));
            assert!(matches!(*failure.cause, StartError::Cancelled));
            assert_eq!(manager.counts(), (1, 0, 1, 1));
            let durable = state(fixture.storage.as_ref()).await;
            assert!(durable.2.is_empty());
            assert_eq!(durable.4.len(), 1);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn an_unconsumed_admission_aborts_without_a_running_write() {
    let fixture = Fixture::new("memory").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let PrepareOutcome::Prepared(mut prepared) = prepare(fixture.storage.as_ref(), request()).await
    else {
        panic!("prepare")
    };
    let manager = Arc::new(FakeHeldProcessManager::new());
    let child = held(&mut prepared, &manager).await;
    prepared.admission = Some(NoopSpawnAdmission.reserve().await);
    let before = state(fixture.storage.as_ref()).await;
    let error = complete(fixture.storage.as_ref(), *prepared, child, manager.clone())
        .await
        .err()
        .unwrap();
    let StartError::AfterClaim(failure) = error else {
        panic!("claim handoff")
    };
    assert_eq!(failure.phase, StartPhase::Preparing);
    assert!(matches!(*failure.cause, StartError::Admission));
    assert_eq!(manager.counts(), (1, 0, 1, 1));
    assert_eq!(state(fixture.storage.as_ref()).await, before);
}

#[tokio::test]
async fn duplicate_run_leases_are_refused_before_even_a_stale_run_update() {
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    for stale_run in [false, true] {
        let (_root, data, storage) = sqlite_fixture();
        seed(&storage, TaskStatus::Todo, 0, false).await;
        let PrepareOutcome::Prepared(mut prepared) = prepare(&storage, request()).await else {
            panic!("prepare")
        };
        let manager = Arc::new(FakeHeldProcessManager::new());
        let child = held(&mut prepared, &manager).await;
        if stale_run {
            storage
                .transaction(caller(), Lane::Entities, |u| {
                    let row = u.get(EntityKind::Run, "run")?.unwrap();
                    u.update(row.entity, row.revision)?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        assert_eq!(conn.execute("INSERT INTO leases(project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at) SELECT project_id,'other-task',run_id,'other-agent',worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at FROM leases WHERE project_id='synthetic' AND task_id='task'", []).unwrap(),1);
        let before = state(&storage).await;
        assert_eq!(before.1.len(), 2);
        let error = complete(&storage, *prepared, child, manager.clone())
            .await
            .err()
            .unwrap();
        let StartError::AfterClaim(failure) = error else {
            panic!("claim handoff")
        };
        // The second fault is an ordering oracle: without the engine fence the
        // stale Run revision wins, even though storage fences event appends too.
        assert!(matches!(
            *failure.cause,
            StartError::Store(StoreError::StaleEpoch)
        ));
        assert_eq!(state(&storage).await, before);
        assert_eq!(manager.counts(), (1, 0, 1, 1));
        drop(conn);
        storage.close().await.unwrap();
    }
}

struct PausedWriter {
    inner: Arc<dyn Storage>,
    admitted: Arc<tokio::sync::Notify>,
    resume: Arc<tokio::sync::Notify>,
    settled: Arc<tokio::sync::Notify>,
    rollback: bool,
}
#[async_trait]
impl Storage for PausedWriter {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let inner = self.inner.clone();
        let admitted = self.admitted.clone();
        let resume = self.resume.clone();
        let settled = self.settled.clone();
        let rollback = self.rollback;
        tokio::spawn(async move {
            admitted.notify_one();
            resume.notified().await;
            let work: WriteWork = if rollback {
                Box::new(move |u| {
                    work(u)?;
                    Err(StoreError::Backend(orch_core::Error::other(
                        "paused rollback",
                    )))
                })
            } else {
                work
            };
            let result = inner.write(caller, lane, work).await;
            settled.notify_one();
            result
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn an_admitted_cancelled_write_remains_unknown_until_it_settles() {
    for kind in ["memory", "file", "sqlite"] {
        for rollback in [false, true] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let PrepareOutcome::Prepared(mut prepared) =
                prepare(fixture.storage.as_ref(), request()).await
            else {
                panic!("prepare")
            };
            let manager = Arc::new(FakeHeldProcessManager::new());
            let child = held(&mut prepared, &manager).await;
            let before = state(fixture.storage.as_ref()).await;
            let storage = PausedWriter {
                inner: fixture.storage.clone(),
                admitted: Default::default(),
                resume: Default::default(),
                settled: Default::default(),
                rollback,
            };
            let token = CancellationToken::new();
            let cancel = async {
                storage.admitted.notified().await;
                token.cancel();
            };
            let (result, ()) = tokio::join!(
                commit_held_start(
                    &storage,
                    caller(),
                    *prepared,
                    child,
                    manager.clone(),
                    HeldPublication {
                        branch: None,
                        prompt: "p".into(),
                        workspace_display: "d".into(),
                        events: events()
                    },
                    token.clone()
                ),
                cancel
            );
            let StartError::AfterClaim(failure) = result.err().unwrap() else {
                panic!("claim handoff")
            };
            assert_eq!(failure.phase, StartPhase::CommitUnknown);
            assert_eq!(
                state(fixture.storage.as_ref()).await,
                before,
                "early Preparing is not rollback evidence"
            );
            assert_eq!(failure.claim.lease, before.1[0]);
            assert_eq!(failure.claim.intent, before.2[0]);
            assert!(matches!(*failure.cause, StartError::Cancelled));
            assert_eq!(manager.counts(), (1, 0, 1, 1));
            storage.resume.notify_one();
            storage.settled.notified().await;
            let after = state(fixture.storage.as_ref()).await;
            if rollback {
                assert_eq!(after, before);
            } else {
                assert_eq!(after.1, before.1);
                assert!(after.2.is_empty());
                assert_eq!(after.4, events());
                let run = after
                    .0
                    .iter()
                    .find(|r| matches!(r.entity, Entity::Run(_)))
                    .unwrap();
                assert!(
                    matches!(&run.entity,Entity::Run(r) if r.status == RunStatus::Running && r.prompt == "p" && r.process_start.is_some())
                );
            }
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

struct FailingStop(std::sync::Mutex<Vec<orch_core::process::ProcessIdentity>>);
#[async_trait]
impl HeldProcessManager for FailingStop {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("never relaunch")
    }
    fn observe(&self, _: u32) -> orch_core::Result<Option<orch_core::process::ProcessStart>> {
        panic!("no PID-only lookup")
    }
    async fn stop_identified(
        &self,
        identity: &orch_core::process::ProcessIdentity,
        _: Duration,
    ) -> orch_core::Result<orch_core::process::IdentifiedStop> {
        self.0.lock().unwrap().push(identity.clone());
        Err(orch_core::Error::other("identified cleanup failed"))
    }
}

#[tokio::test]
async fn failed_release_keeps_original_error_and_exact_identified_cleanup_failure() {
    let fixture = Fixture::new("memory").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let PrepareOutcome::Prepared(mut prepared) = prepare(fixture.storage.as_ref(), request()).await
    else {
        panic!("prepare")
    };
    let manager = FakeHeldProcessManager::new();
    let child = held(&mut prepared, &manager).await;
    let identity = child.identity().clone();
    manager.exit_held(
        &identity,
        orch_core::process::ExitOutcome {
            code: Some(1),
            signal: None,
        },
    );
    let process = Arc::new(FailingStop(Default::default()));
    let error = commit_held_start(
        fixture.storage.as_ref(),
        caller(),
        *prepared,
        child,
        process.clone(),
        HeldPublication {
            branch: None,
            prompt: "p".into(),
            workspace_display: "d".into(),
            events: events(),
        },
        CancellationToken::new(),
    )
    .await
    .err()
    .unwrap();
    let StartError::AfterClaim(failure) = error else {
        panic!("claim handoff")
    };
    assert_eq!(failure.phase, StartPhase::RunningConfirmed);
    assert!(
        matches!(*failure.cause,StartError::Process(ref e) if e.to_string()=="synthetic held child is no longer live")
    );
    assert_eq!(
        failure.cleanup.unwrap().to_string(),
        "identified cleanup failed"
    );
    assert_eq!(failure.cleanup_outcome, None);
    assert_eq!(failure.claim.process, Some(identity.clone()));
    assert_eq!(*process.0.lock().unwrap(), [identity]);
}

#[tokio::test]
async fn preparation_error_hands_the_exact_preparing_claim_to_recovery() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        let error = start_lifecycle(
            StartContext {
                owned: false,
                storage: fixture.storage.as_ref(),
                caller: caller(),
                scratch: fixture.scratch.clone(),
                diagnostic_limit: 2,
                cancellation: CancellationToken::new(),
            },
            request(),
            NoopSpawnAdmission.reserve().await,
            |_| Ok(()),
            |_| async {
                Err(StartError::Process(orch_core::Error::other(
                    "preparation failed",
                )))
            },
            Arc::new(FakeHeldProcessManager::new()),
        )
        .await
        .err()
        .unwrap();
        let StartError::AfterClaim(failure) = error else {
            panic!("claim handoff")
        };
        assert_eq!(failure.phase, StartPhase::Preparing);
        let durable = state(fixture.storage.as_ref()).await;
        assert!(durable.0.contains(&failure.claim.task));
        assert!(durable.0.contains(&failure.claim.run));
        assert_eq!(
            durable.1.as_slice(),
            std::slice::from_ref(&failure.claim.lease)
        );
        assert_eq!(
            durable.2.as_slice(),
            std::slice::from_ref(&failure.claim.intent)
        );
        assert!(
            matches!(*failure.cause,StartError::Process(ref e) if e.to_string()=="preparation failed")
        );
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn cancellation_during_preparation_hands_the_exact_preparing_claim_to_recovery() {
    for kind in ["memory", "file", "sqlite"] {
        let fixture = Fixture::new(kind).await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        let cancellation = CancellationToken::new();
        let cancel = cancellation.clone();
        let entered = Arc::new(AtomicUsize::new(0));
        let prepared_count = entered.clone();
        let process = Arc::new(FakeHeldProcessManager::new());
        let error = start_lifecycle(
            StartContext {
                owned: false,
                storage: fixture.storage.as_ref(),
                caller: caller(),
                scratch: fixture.scratch.clone(),
                diagnostic_limit: 2,
                cancellation,
            },
            request(),
            NoopSpawnAdmission.reserve().await,
            |_| Ok(()),
            move |_prepared| async move {
                prepared_count.fetch_add(1, Ordering::SeqCst);
                // Cancel only once the committed claim has reached preparation.
                // Keep preparation pending so the lifecycle's cancellation arm wins.
                cancel.cancel();
                std::future::pending::<Result<PreparedLaunch>>().await
            },
            process.clone(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        let StartError::AfterClaim(failure) = error else {
            panic!("claim handoff")
        };
        assert_eq!(failure.phase, StartPhase::Preparing);
        assert!(matches!(*failure.cause, StartError::Cancelled));
        assert!(failure.cleanup.is_none());
        assert!(failure.claim.process.is_none());
        assert_eq!(failure.claim.caller, caller());
        let durable = state(fixture.storage.as_ref()).await;
        assert!(durable.0.contains(&failure.claim.task));
        assert!(durable.0.contains(&failure.claim.run));
        assert_eq!(
            durable.1.as_slice(),
            std::slice::from_ref(&failure.claim.lease)
        );
        assert_eq!(
            durable.2.as_slice(),
            std::slice::from_ref(&failure.claim.intent)
        );
        assert!(durable.4.is_empty());
        assert_eq!(process.counts(), (0, 0, 0, 0));
        assert!(process.markers().is_empty());
        if let Some(sql) = fixture.sqlite {
            sql.close().await.unwrap();
        }
    }
}

// Producer-interface witness for the finish consumer. A parked selection must
// remain intact, while later records still need independent application/retirement.
#[tokio::test]
async fn finish_spool_selection_cannot_advance_past_a_retained_head() {
    use orch_infra::data_dir::{
        DataDir, Holder, LockKind,
        spool::{FinishRecord, FinishSpool},
    };
    let root = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let spool = FinishSpool::open(data.root()).unwrap();
    for run in ["parked-or-committed-a", "parked-or-committed-b"] {
        spool
            .write(&FinishRecord {
                project: "p".into(),
                run: run.into(),
                lineage: "l".into(),
                epoch: 1,
                status: RunStatus::Failed,
                finished_at: "synthetic".into(),
                result: None,
                usage: None,
                last_event_number: None,
            })
            .unwrap();
    }
    let first = spool.select().unwrap().selected.unwrap();
    for _ in 0..3 {
        let next = spool.select().unwrap().selected.unwrap();
        assert_eq!(next.finish(), first.finish());
    }
    assert_eq!(
        std::fs::read_dir(root.path().join("data/spool/finish"))
            .unwrap()
            .count(),
        2
    );
}

#[cfg(target_os = "linux")]
struct NativeAfterClaimFault {
    fault: FaultStorage,
    armed: std::sync::atomic::AtomicBool,
}
#[async_trait]
#[cfg(target_os = "linux")]
impl Storage for NativeAfterClaimFault {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        if self.armed.load(Ordering::SeqCst) {
            self.fault.read(caller).await
        } else {
            self.fault.inner.read(caller).await
        }
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        if self.armed.load(Ordering::SeqCst) {
            self.fault.write(caller, lane, work).await
        } else {
            self.fault.inner.write(caller, lane, work).await
        }
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.fault
            .inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_adapter_receipt_faults_release_only_the_exact_confirmed_child() {
    use crate::container::held_launch::tests::{factory_for, params, real};
    use futures::StreamExt;
    for kind in ["memory", "file", "sqlite"] {
        for mode in [1, 2, 3, 4, 5, 6] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let storage = NativeAfterClaimFault {
                fault: FaultStorage {
                    inner: fixture.storage.clone(),
                    mode,
                    writes: AtomicUsize::new(0),
                    reads: AtomicUsize::new(0),
                },
                armed: std::sync::atomic::AtomicBool::new(false),
            };
            let root = tempfile::tempdir().unwrap();
            let (manager, work, _seal) = real(root.path());
            let factory = factory_for(
                Arc::new(orch_infra::process::SystemProcessManager),
                manager.clone(),
                1,
            );
            let mut input = params(root.path());
            input.config.command = Some("printf x >> marker; printf actual-output".into());
            let path = root.path();
            let fault = &storage;
            let identity = Arc::new(std::sync::Mutex::new(None));
            let observed = identity.clone();
            let result = start_adapter_lifecycle(
                StartContext {
                    owned: false,
                    storage: &storage,
                    caller: caller(),
                    scratch: fixture.scratch.clone(),
                    diagnostic_limit: 2,
                    cancellation: CancellationToken::new(),
                },
                request(),
                NoopSpawnAdmission.reserve().await,
                |reader| {
                    std::io::copy(reader, &mut std::io::sink()).unwrap();
                    Ok(())
                },
                move |mut prepared| async move {
                    let launch = factory
                        .start("shell", input, prepared.admission.take().unwrap())?
                        .hold(HeldEntry::SharedRoot(path))
                        .await?;
                    *observed.lock().unwrap() = Some(launch.child().identity().clone());
                    assert!(!path.join("marker").exists());
                    fault.armed.store(true, Ordering::SeqCst);
                    Ok(PreparedAdapterLaunch {
                        prepared,
                        launch,
                        publication: HeldPublication {
                            branch: None,
                            prompt: "actual receipt boundary".into(),
                            workspace_display: path.display().to_string(),
                            events: vec![],
                        },
                    })
                },
                manager.clone(),
            )
            .await;
            let identity = identity.lock().unwrap().clone().unwrap();
            assert_eq!(storage.fault.writes.load(Ordering::SeqCst), 1);
            assert_eq!(storage.fault.reads.load(Ordering::SeqCst), 1);
            if mode == 1 {
                let AdapterLifecycleOutcome::Released(started) = result.unwrap() else {
                    panic!("release")
                };
                let mut supervised = started.supervised;
                let events = supervised.handle.events.by_ref().collect::<Vec<_>>().await;
                assert!(events.iter().all(|event| event.is_ok()));
                let exit =
                    tokio::time::timeout(Duration::from_secs(5), supervised.wait_original_exit())
                        .await
                        .unwrap();
                assert!(exit.is_affirmed());
                assert_eq!(exit.code, Some(0));
                assert_eq!(supervised.original_exit(), Some(exit));
                supervised.reap().await.unwrap();
                assert_eq!(std::fs::read(path.join("marker")).unwrap(), b"x");
            } else {
                let Err(StartError::AfterClaim(failure)) = result else {
                    panic!("unconfirmed release")
                };
                assert_eq!(failure.phase, StartPhase::CommitUnknown);
                assert!(
                    matches!(*failure.cause, StartError::Store(StoreError::Backend(ref error))
                    if error.to_string() == if mode == 2 { "exact rolled back commit" } else { "exact lost commit receipt" })
                );
                assert!(failure.cleanup.is_none());
                assert!(failure.delivery_cleanup.is_none());
                assert_eq!(failure.cleanup_outcome, Some(CleanupOutcome::Reaped));
                assert_eq!(failure.claim.process.as_ref(), Some(&identity));
                assert!(!path.join("marker").exists());
            }
            assert!(manager.observe(identity.pid).unwrap().is_none());
            assert!(work.is_idle());
            eprintln!(
                "NATIVE_RECEIPT kind={kind} mode={mode} writes=1 reads=1 marker={} reaped=true",
                usize::from(mode == 1)
            );
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_failed_release_reports_the_original_reap() {
    use crate::container::held_launch::tests::{factory_for, params, real};
    use orch_core::process::{IdentifiedStop, ProcessIdentity, ProcessStart};

    let fixture = Fixture::new("sqlite").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let root = tempfile::tempdir().expect("synthetic launch directory");
    let path = root.path();
    let (manager, work, _seal) = real(path);
    let factory = factory_for(
        Arc::new(orch_infra::process::SystemProcessManager),
        manager.clone(),
        1,
    );
    let mut input = params(path);
    input.config.command = Some("printf unexpected > marker".into());
    let held_work = work.clone();
    let held_manager = manager.clone();
    let preparation = AtomicUsize::new(0);
    let entered = &preparation;
    let outcome = start_adapter_lifecycle(
        StartContext {
            owned: false,
            storage: fixture.storage.as_ref(),
            caller: caller(),
            scratch: fixture.scratch.clone(),
            diagnostic_limit: 2,
            cancellation: CancellationToken::new(),
        },
        request(),
        NoopSpawnAdmission.reserve().await,
        |_| Ok(()),
        move |mut prepared| async move {
            entered.fetch_add(1, Ordering::SeqCst);
            let launch = factory
                .start("shell", input, prepared.admission.take().expect("admitted"))?
                .hold(HeldEntry::SharedRoot(path))
                .await?;
            let actual = launch.child().identity();
            let wrong = ProcessIdentity {
                pid: actual.pid,
                start: ProcessStart::from_recorded("synthetic-wrong-start")
                    .expect("valid different start identity"),
            };
            let signals = held_manager.reap_faults().signals_sent();
            assert_eq!(
                held_manager.stop_identified(&wrong, Duration::ZERO).await?,
                IdentifiedStop::Replaced,
            );
            assert_eq!(held_manager.reap_faults().signals_sent(), signals);
            assert_eq!(
                held_manager.observe(actual.pid)?.as_ref(),
                Some(&actual.start)
            );
            held_work.seal();
            Ok(PreparedAdapterLaunch {
                prepared,
                launch,
                publication: HeldPublication {
                    branch: None,
                    prompt: "prompt".into(),
                    workspace_display: "display".into(),
                    events: vec![],
                },
            })
        },
        manager.clone(),
    )
    .await;
    let Err(StartError::AfterClaim(failure)) = outcome else {
        panic!("expected the original child release to fail");
    };
    assert_eq!(failure.phase, StartPhase::RunningConfirmed);
    assert!(matches!(
        *failure.cause,
        StartError::Process(ref error) if error.to_string() == "held child unavailable"
    ));
    assert_eq!(failure.cleanup_outcome, Some(CleanupOutcome::Reaped));
    assert!(failure.cleanup.is_none());
    assert!(failure.delivery_cleanup.is_none());
    assert_eq!(preparation.load(Ordering::SeqCst), 1);
    assert!(manager.reap_faults().release_frames().is_empty());
    let identity = failure.claim.process.expect("original held identity");
    assert!(
        manager
            .observe(identity.pid)
            .expect("observe original child")
            .is_none()
    );
    let signals = manager.reap_faults().signals_sent();
    assert_eq!(
        manager
            .stop_identified(&identity, Duration::ZERO)
            .await
            .expect("gone original"),
        IdentifiedStop::NotRunning,
    );
    assert_eq!(manager.reap_faults().signals_sent(), signals);
    assert!(work.is_idle());
    assert!(!path.join("marker").exists());
    let (rows, leases, intents, _, _) = state(fixture.storage.as_ref()).await;
    assert!(rows.iter().any(|row| matches!(&row.entity,
        Entity::Run(run) if run.status == RunStatus::Running
            && run.pid == Some(identity.pid)
            && run.process_start.as_deref() == Some(identity.start.as_str())
    )));
    assert_eq!(leases, [failure.claim.lease]);
    assert!(intents.is_empty());
    fixture
        .sqlite
        .expect("SQLite fixture")
        .close()
        .await
        .expect("close SQLite");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn native_adapter_cancellation_keeps_signals_with_the_bound_supervisor() {
    use crate::container::held_launch::tests::{factory_for, params, real};
    use futures::StreamExt;
    use orch_core::test_support::process::FakeProcessManager;

    let fixture = Fixture::new("memory").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let root = tempfile::tempdir().expect("synthetic launch directory");
    let path = root.path();
    let (manager, work, _seal) = real(path);
    let ordinary = Arc::new(FakeProcessManager::new());
    let factory = factory_for(ordinary.clone(), manager.clone(), 1);
    let mut input = params(path);
    input.config.command = Some("printf 'ready\\n'; exec /bin/sleep 30".into());
    let cancel = input.cancel.clone();
    let outcome = start_adapter_lifecycle(
        StartContext {
            owned: false,
            storage: fixture.storage.as_ref(),
            caller: caller(),
            scratch: fixture.scratch.clone(),
            diagnostic_limit: 2,
            cancellation: CancellationToken::new(),
        },
        request(),
        NoopSpawnAdmission.reserve().await,
        |_| Ok(()),
        move |mut prepared| async move {
            let launch = factory
                .start("shell", input, prepared.admission.take().expect("admitted"))?
                .hold(HeldEntry::SharedRoot(path))
                .await?;
            Ok(PreparedAdapterLaunch {
                prepared,
                launch,
                publication: HeldPublication {
                    branch: None,
                    prompt: "prompt".into(),
                    workspace_display: "display".into(),
                    events: vec![],
                },
            })
        },
        manager.clone(),
    )
    .await
    .expect("start the synthetic adapter");
    let AdapterLifecycleOutcome::Released(started) = outcome else {
        panic!("expected a released original child");
    };
    let mut supervised = started.supervised;
    tokio::time::timeout(Duration::from_secs(5), supervised.handle.events.next())
        .await
        .expect("adapter entered the synthetic command")
        .expect("synthetic event")
        .expect("read synthetic event");
    cancel.cancel();
    let exit = supervised
        .wait_for_original_completion(Duration::from_secs(8))
        .await
        .expect("the bound supervisor reaped the original after cancellation");
    assert!(exit.is_affirmed());
    assert!(ordinary.spawned().is_empty());
    assert!(ordinary.killed().is_empty());
    assert!(ordinary.killed_with_grace().is_empty());
    supervised
        .reap()
        .await
        .expect("finish original supervision");
    assert!(work.is_idle());
}

#[tokio::test]
async fn branch_revision_exhaustion_keeps_the_file_claim_and_awaited_abort_error() {
    let fixture = Fixture::new("file").await;
    seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
    let path = fixture
        .root
        .path()
        .join("file/p-73796e746865746963/state.json");
    let mut doc: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let rows = doc["records"].as_array_mut().unwrap();
    let task = rows
        .iter_mut()
        .find(|row| {
            let record: Record = serde_json::from_value((*row).clone()).unwrap();
            matches!(record.entity, Entity::Task(_))
        })
        .unwrap();
    task["revision"] = serde_json::json!(u64::MAX - 1);
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();

    let mut input = request();
    input.selection.task_revision =
        serde_json::from_value(serde_json::json!(u64::MAX - 1)).unwrap();
    let PrepareOutcome::Prepared(mut prepared) = prepare(fixture.storage.as_ref(), input).await
    else {
        panic!("file claim at maximum revision")
    };
    assert_eq!(prepared.task.revision.get(), u64::MAX);
    let durable = state(fixture.storage.as_ref()).await;
    let expected = prepared.identity(caller());
    drop(prepared.admission.take());
    let identity = orch_core::process::ProcessIdentity {
        pid: 4242,
        start: orch_core::process::ProcessStart::from_recorded("synthetic:1").unwrap(),
    };
    let child = HeldChild::new(Box::new(FailingAbort(identity.clone())));
    let result = commit_held_start(
        fixture.storage.as_ref(),
        caller(),
        *prepared,
        child,
        Arc::new(FakeHeldProcessManager::new()),
        HeldPublication {
            branch: Some("orch/task".into()),
            prompt: "p".into(),
            workspace_display: "d".into(),
            events: events(),
        },
        CancellationToken::new(),
    )
    .await;
    let Err(StartError::AfterClaim(failure)) = result else {
        panic!("revision exhaustion must return the preparing claim and abort failure")
    };
    assert_eq!(failure.phase, StartPhase::Preparing);
    assert_eq!(failure.claim.task, expected.task);
    assert_eq!(failure.claim.run, expected.run);
    assert_eq!(failure.claim.lease, expected.lease);
    assert_eq!(failure.claim.intent, expected.intent);
    assert_eq!(failure.claim.process, Some(identity));
    assert!(matches!(
        *failure.cause,
        StartError::Store(StoreError::CounterExhausted)
    ));
    assert_eq!(failure.cleanup.unwrap().to_string(), "reap timeout");
    assert_eq!(state(fixture.storage.as_ref()).await, durable);
}

#[tokio::test]
async fn owned_policy_only_enumerates_tasks_for_dependencies_or_scope() {
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    for (paused, deps, scope, corrupt) in [
        (false, false, None, true),
        (false, false, Some(vec![]), true),
        (true, true, Some(vec!["src/**".into()]), true),
        (false, true, None, true),
        (false, false, Some(vec!["src/**".into()]), true),
        (false, true, None, false),
        (false, false, Some(vec!["src/**".into()]), false),
    ] {
        let constrained = deps || scope.as_ref().is_some_and(|paths| !paths.is_empty());
        let (_root, data, storage) = sqlite_fixture();
        seed(&storage, TaskStatus::Todo, 0, false).await;
        let revision = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Task, "task")?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    panic!("task")
                };
                let mut other = task.clone();
                other.id = "other".into();
                other.status = TaskStatus::InProgress;
                other.scope = Some(vec!["src/start.rs".into()]);
                unit.create(Entity::Task(other))?;
                task.scope = scope;
                if deps {
                    task.depends_on.push("other".into());
                }
                if paused {
                    let goal = serde_json::from_value(serde_json::json!({
                    "id":"paused", "title":"paused", "description":"", "status":"paused",
                    "created_at":"1970-01-01T00:00:00.000Z", "updated_at":"1970-01-01T00:00:00.000Z"
                })).unwrap();
                    unit.create(Entity::Goal(Box::new(goal)))?;
                    task.goal_id = Some("paused".into());
                }
                Ok(unit.update(Entity::Task(task), row.revision)?.revision)
            })
            .await
            .unwrap();
        if corrupt {
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            assert_eq!(conn.execute(
                "UPDATE task_details SET detail_sha256=printf('%064d',0) WHERE project_id='synthetic' AND task_id='other'",
                [],
            ).unwrap(), 1);
        }
        let mut input = request();
        input.selection.task_revision = revision;
        // The damaged row differentiates skipped enumeration from merely
        // reading the full store and reaching the same policy result.
        let outcome = prepare_start_mode(
            &storage,
            caller(),
            input,
            NoopSpawnAdmission.reserve().await,
            CancellationToken::new(),
            true,
        )
        .await;
        if paused || !corrupt {
            assert!(matches!(
                outcome,
                Ok(PrepareOutcome::Refused(Refusal::TaskUnavailable))
            ));
        } else if constrained {
            assert!(matches!(outcome, Err(StartError::PrepareUnknown { .. })));
        } else {
            assert!(
                matches!(outcome, Ok(PrepareOutcome::Prepared(_))),
                "{:?}",
                outcome.err()
            );
        }
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_claim_expires_after_enqueue_without_entering_its_callback() {
    use std::{task::Poll, time::Instant};
    for explicit in [false, true] {
        let fixture = Fixture::with_production_admission("sqlite").await;
        seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
        let before = state(fixture.storage.as_ref()).await;
        let sql = fixture.sqlite.as_ref().unwrap();
        let (entered, running) = tokio::sync::oneshot::channel();
        let (unblock, wait) = std::sync::mpsc::channel();
        let mut hold = sql.retained_write(caller(), Lane::Claims, None);
        let blocker = hold.attempt(Box::new(move |_| {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        }));
        let exercise = async {
            let unblock = unblock;
            tokio::time::timeout(Duration::from_secs(5), running)
                .await
                .unwrap()
                .unwrap();
            let callbacks = Arc::new(AtomicUsize::new(0));
            let counted = CountClaims {
                inner: fixture.storage.clone(),
                callbacks: callbacks.clone(),
                callback_error: false,
            };
            let mut req = request();
            req.explicit = explicit;
            let mut loser = std::pin::pin!(prepare_start(
                &counted,
                caller(),
                req,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
            ));
            // SQLite submits synchronously before the first receipt await. The
            // occupied writer makes Pending evidence of a queued request.
            assert!(matches!(futures::poll!(loser.as_mut()), Poll::Pending));
            let after_enqueue = Instant::now() + Duration::from_millis(50);
            tokio::time::sleep_until(after_enqueue.into()).await;
            assert!(Instant::now() >= after_enqueue);
            unblock.send(()).unwrap();
            let result = tokio::time::timeout(Duration::from_secs(5), loser)
                .await
                .unwrap();
            assert!(classified_loser(
                &result,
                callbacks.load(Ordering::SeqCst),
                true
            ));
            assert_eq!(callbacks.load(Ordering::SeqCst), 0);
            assert_eq!(state(fixture.storage.as_ref()).await, before);
        };
        let (blocker, ()) = tokio::join!(blocker, exercise);
        blocker.unwrap().result.unwrap();
        fixture.sqlite.unwrap().close().await.unwrap();
    }
}

#[tokio::test]
async fn owned_preparing_recovery_orders_readback_and_does_not_replay_the_claim() {
    for kind in ["memory", "file", "sqlite"] {
        for mode in [1, 2, 3, 10, 11, 12, 13, 20] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, true).await;
            let before = state(fixture.storage.as_ref()).await;
            let storage = FaultStorage {
                inner: fixture.storage.clone(),
                mode,
                writes: AtomicUsize::new(0),
                reads: AtomicUsize::new(0),
            };
            let request = request();
            let key = request.key.clone();
            let hash = request.request_sha256.clone();
            let outcome = prepare_start_mode(
                &storage,
                caller(),
                request,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
                true,
            )
            .await;
            assert_eq!(storage.writes.load(Ordering::SeqCst), 1);
            assert_eq!(storage.reads.load(Ordering::SeqCst), 1);
            let durable = state(fixture.storage.as_ref()).await;
            let receipt = replay_start(fixture.storage.as_ref(), caller(), key, hash, 1000)
                .await
                .unwrap();
            match (mode, outcome) {
                (1, Ok(PrepareOutcome::Prepared(prepared))) => {
                    assert_eq!(durable.0, [prepared.task, prepared.agent, prepared.run]);
                    assert_eq!(durable.1, [prepared.lease]);
                    assert_eq!(durable.2, [prepared.intent]);
                    assert!(durable.3.is_none());
                    assert!(durable.4.is_empty());
                    assert_eq!(receipt, Some(Some("run".into())));
                }
                (
                    2,
                    Err(StartError::PrepareUnknown {
                        primary,
                        settlement: None,
                        ..
                    }),
                ) => {
                    assert_eq!(primary.to_string(), "exact rolled back commit");
                    assert_eq!(durable, before);
                    assert_eq!(receipt, None);
                }
                (
                    3,
                    Err(StartError::PrepareUnknown {
                        primary,
                        settlement: Some(settlement),
                        ..
                    }),
                ) => {
                    assert_eq!(primary.to_string(), "exact lost commit receipt");
                    assert_eq!(settlement.to_string(), "unreadable fresh snapshot");
                    assert_eq!(durable.1.len(), 1);
                    assert_eq!(receipt, Some(Some("run".into())));
                }
                (
                    10..=13 | 20,
                    Err(StartError::PrepareUnknown {
                        primary,
                        settlement,
                        ..
                    }),
                ) => {
                    assert_eq!(primary.to_string(), "exact lost commit receipt");
                    assert_eq!(
                        settlement.as_ref().map(ToString::to_string).as_deref(),
                        (mode == 12).then_some("unreadable lease inventory")
                    );
                    assert_eq!(durable.1.len(), 1);
                    assert_eq!(receipt, Some(Some("run".into())));
                }
                (_, outcome) => panic!("{kind}/{mode}: {:?}", outcome.err()),
            }
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn ambiguous_preparing_receipt_needs_a_unique_run_lease_before_creating_a_child() {
    for kind in ["memory", "file", "sqlite"] {
        for (mode, unique) in [(1, true), (10, false)] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let storage = FaultStorage {
                inner: fixture.storage.clone(),
                mode,
                writes: AtomicUsize::new(0),
                reads: AtomicUsize::new(0),
            };
            let manager = Arc::new(FakeHeldProcessManager::new());
            let process = manager.clone();
            let preparation = AtomicUsize::new(0);
            let entered = &preparation;
            let answer = start_lifecycle(
                StartContext {
                    owned: true,
                    storage: &storage,
                    caller: caller(),
                    scratch: fixture.scratch.clone(),
                    diagnostic_limit: 2,
                    cancellation: CancellationToken::new(),
                },
                request(),
                NoopSpawnAdmission.reserve().await,
                |_| Ok(()),
                move |mut prepared| async move {
                    entered.fetch_add(1, Ordering::SeqCst);
                    let child = held(&mut prepared, &process).await;
                    Ok(PreparedLaunch {
                        prepared,
                        child,
                        publication: HeldPublication {
                            branch: None,
                            prompt: "one held child".into(),
                            workspace_display: "display".into(),
                            events: vec![],
                        },
                    })
                },
                manager.clone(),
            )
            .await;

            assert_eq!(
                preparation.load(Ordering::SeqCst),
                usize::from(unique),
                "{kind}"
            );
            assert_eq!(
                storage.writes.load(Ordering::SeqCst),
                1 + usize::from(unique),
                "{kind}"
            );
            // Initial diagnostics, TX1's fresh snapshot, and TX2's fresh
            // snapshot only if TX1 allowed preparation to begin.
            assert_eq!(
                storage.reads.load(Ordering::SeqCst),
                2 + usize::from(unique),
                "{kind}"
            );
            if unique {
                assert!(
                    matches!(answer, Ok(LifecycleOutcome::Released(_))),
                    "{kind}"
                );
                assert_eq!(manager.counts(), (1, 1, 0, 1), "{kind}");
            } else {
                let Err(StartError::PrepareUnknown {
                    primary,
                    settlement: None,
                    ..
                }) = answer
                else {
                    panic!("{kind}: expected an unknown TX1 outcome");
                };
                assert_eq!(primary.to_string(), "exact lost commit receipt");
                assert_eq!(manager.counts(), (0, 0, 0, 0), "{kind}");
                assert!(manager.markers().is_empty(), "{kind}");
            }
            if let Some(sqlite) = fixture.sqlite {
                sqlite.close().await.expect("close synthetic SQLite");
            }
        }
    }
}

struct RunningReceiptGate {
    inner: Arc<dyn Storage>,
    settled: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    receipt: tokio::sync::Notify,
}
#[async_trait]
impl Storage for RunningReceiptGate {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await?;
        self.hold_receipt().await;
        Ok(())
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await?;
        self.hold_receipt().await;
        Ok(())
    }
}
impl RunningReceiptGate {
    /// Hold the answer of the first write, which is the publication.
    async fn hold_receipt(&self) {
        let settled = self.settled.lock().unwrap().take();
        if let Some(settled) = settled {
            settled.send(()).unwrap();
            self.receipt.notified().await;
        }
    }
}

#[tokio::test]
async fn owned_running_settles_before_cancellation_or_already_committed_revocation_can_return() {
    for kind in ["memory", "file", "sqlite"] {
        for cancel in [false, true] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let PrepareOutcome::Prepared(mut prepared) =
                prepare(fixture.storage.as_ref(), request()).await
            else {
                panic!("prepare")
            };
            let (send, settled) = tokio::sync::oneshot::channel();
            let gate = RunningReceiptGate {
                inner: fixture.storage.clone(),
                settled: std::sync::Mutex::new(Some(send)),
                receipt: tokio::sync::Notify::new(),
            };
            let token = CancellationToken::new();
            let manager = Arc::new(FakeHeldProcessManager::new());
            let child = held(&mut prepared, &manager).await;
            let identity = child.identity().clone();
            let lease = prepared.lease.clone();
            let mut start = std::pin::pin!(commit_held_start_mode(
                &gate,
                caller(),
                *prepared,
                child,
                manager.clone(),
                HeldPublication {
                    branch: None,
                    prompt: "p".into(),
                    workspace_display: "d".into(),
                    events: events(),
                },
                token.clone(),
                true,
            ));
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    _ = &mut start => panic!("returned before Running receipt"),
                    result = settled => result.unwrap(),
                }
            })
            .await
            .unwrap();
            if cancel {
                token.cancel();
            } else {
                let lease = lease.clone();
                fixture
                    .storage
                    .transaction(caller(), Lane::Claims, move |unit| {
                        unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            assert!(
                futures::poll!(start.as_mut()).is_pending(),
                "receipt still held"
            );
            assert_eq!(manager.counts(), (1, 0, 0, 0));
            gate.receipt.notify_one();
            let Err(StartError::AfterClaim(failure)) =
                tokio::time::timeout(Duration::from_secs(5), start)
                    .await
                    .unwrap()
            else {
                panic!("confirmed child was released")
            };
            assert_eq!(failure.phase, StartPhase::RunningConfirmed);
            assert_eq!(failure.claim.lease, lease);
            assert_eq!(failure.claim.process, Some(identity));
            if cancel {
                assert!(matches!(*failure.cause, StartError::Cancelled));
            } else {
                assert!(matches!(
                    *failure.cause,
                    StartError::Store(StoreError::StaleEpoch)
                ));
            }
            assert!(failure.cleanup.is_none());
            assert_eq!(manager.counts(), (1, 0, 1, 1));
            let durable = state(fixture.storage.as_ref()).await;
            assert_eq!(durable.1.len(), usize::from(cancel));
            assert!(durable.2.is_empty());
            assert_eq!(durable.4, events());
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn owned_branch_publication_round_trips_and_mismatched_metadata_blocks_receipt_recovery() {
    for kind in ["memory", "file", "sqlite"] {
        for mode in [7, 8] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), TaskStatus::Todo, 0, false).await;
            let PrepareOutcome::Prepared(mut prepared) =
                prepare(fixture.storage.as_ref(), request()).await
            else {
                panic!("prepare")
            };
            let manager = Arc::new(FakeHeldProcessManager::new());
            let child = held(&mut prepared, &manager).await;
            let before = prepared.task.clone();
            let fault = FaultStorage {
                inner: fixture.storage.clone(),
                mode,
                writes: AtomicUsize::new(0),
                reads: AtomicUsize::new(0),
            };
            let result = commit_held_start_mode(
                &fault,
                caller(),
                *prepared,
                child,
                manager.clone(),
                HeldPublication {
                    branch: Some("orch/task".into()),
                    prompt: "p".into(),
                    workspace_display: "workspace-display".into(),
                    events: events(),
                },
                CancellationToken::new(),
                true,
            )
            .await;
            let durable = state(fixture.storage.as_ref()).await;
            let task = &durable.0[0];
            let Entity::Task(payload) = &task.entity else {
                panic!("task")
            };
            assert_eq!(payload.workspace.as_deref(), Some("workspace-display"));
            assert_eq!(
                payload.proof.as_ref().unwrap().branch.as_deref(),
                Some(if mode == 7 {
                    "orch/task"
                } else {
                    "orch/changed"
                }),
            );
            assert_eq!(
                task.revision.get(),
                before.revision.get() + if mode == 7 { 1 } else { 2 },
            );
            assert_eq!(durable.4, events());
            assert_eq!(fault.reads.load(Ordering::SeqCst), 1);
            if mode == 7 {
                let started = result.unwrap();
                assert_eq!(started.run, durable.0[2]);
                assert_eq!(manager.counts(), (1, 1, 0, 1));
            } else {
                let Err(StartError::AfterClaim(failure)) = result else {
                    panic!("metadata mismatch")
                };
                assert_eq!(failure.phase, StartPhase::CommitUnknown);
                assert_eq!(manager.counts(), (1, 0, 1, 1));
            }
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn join_retry_due_boundary_and_budget_are_typed_on_both_ports() {
    for kind in ["sqlite", "file"] {
        for (attempts, now, explicit) in [
            (1, 9_999, false),
            (1, 10_000, false),
            (1, 9_999, true),
            (3, 10_000, false),
            (3, 10_000, true),
        ] {
            let fixture = Fixture::new(kind).await;
            let storage = fixture.storage.as_ref();
            seed(storage, TaskStatus::Retrying, attempts, true).await;
            let before = state(storage).await;
            let mut req = request();
            req.selection.now_ms = now;
            req.explicit = explicit;
            let mut replay = request();
            replay.selection.now_ms = now;
            replay.explicit = explicit;
            let outcome = prepare(storage, req).await;
            match (attempts, now, explicit, outcome) {
                (3, _, _, PrepareOutcome::Exhausted(row)) => {
                    assert_eq!(row, before.0[0]);
                    assert_eq!(state(storage).await, before);
                }
                (_, 9_999, false, PrepareOutcome::Refused(Refusal::RetryNotDue { due_at })) => {
                    assert_eq!(due_at, 10_000);
                    assert_eq!(state(storage).await, before);
                }
                (1, 10_000, _, PrepareOutcome::Prepared(prepared))
                | (1, 9_999, true, PrepareOutcome::Prepared(prepared)) => {
                    assert!(matches!(&prepared.run.entity, Entity::Run(run) if run.attempt == 2));
                    let after = state(storage).await;
                    assert!(matches!(&after.0[0].entity, Entity::Task(task) if task.attempts == 2));
                    assert_eq!(after.1.as_slice(), std::slice::from_ref(&prepared.lease));
                    assert!(after.3.is_none());
                    assert!(matches!(
                        prepare(storage, replay).await,
                        PrepareOutcome::Replay(Some(run)) if run == prepared.lease.run
                    ));
                    let mut changed = request();
                    changed.selection.now_ms = now;
                    changed.explicit = !explicit;
                    changed.request_sha256 = "b".repeat(64);
                    assert!(matches!(
                        prepare_start(
                            storage,
                            caller(),
                            changed,
                            NoopSpawnAdmission.reserve().await,
                            CancellationToken::new()
                        )
                        .await,
                        Err(StartError::RequestKeyConflict)
                    ));
                    assert_eq!(state(storage).await, after);
                }
                _ => panic!(
                    "retry admission classification: {kind} attempts={attempts} now={now} explicit={explicit}"
                ),
            }
            eprintln!("{kind}: typed retry attempts={attempts} now={now} explicit={explicit}");
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }
}

/// What a Running publication records as completion, and whether its own
/// confirmation can still find it after intent retention has run (#985).
#[cfg(target_os = "linux")]
mod completion_clock {
    use super::*;
    use crate::maintenance::finished_intents;
    use orch_core::{
        clock::Clock,
        store::{CommitEvidence, intents::DONE_RETENTION_MS},
    };
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    use std::sync::{Mutex, atomic::AtomicI64};

    /// `request()`'s claim time, so the intent's creation time.
    const CLAIMED_AT: i64 = 1000;
    /// Completion of an intent that has been pending for longer than retention.
    const COMPLETED_AT: i64 = CLAIMED_AT + DONE_RETENTION_MS + 60_000;
    /// What the clock says until the writer is reached.
    const BEFORE_THE_WRITER: i64 = CLAIMED_AT + 1;

    /// Each answer is one millisecond later than the one before, so a second
    /// reading can never stand in for the first.
    struct CompletionClock {
        now: AtomicI64,
        reads: AtomicUsize,
    }
    impl Clock for CompletionClock {
        fn now_ms(&self) -> i64 {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.now.fetch_add(1, Ordering::SeqCst)
        }
        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(self.now.load(Ordering::SeqCst))
        }
    }

    /// Commits the publication through the real writer, then does what may happen
    /// before its acknowledgement is lost: a retention pass, or a damaged row.
    struct LostAcknowledgement {
        inner: Arc<dyn Storage>,
        clock: Arc<CompletionClock>,
        sweep_at: i64,
        /// SQLite only: overwrite the stored completion time.
        stored_done_at: Option<(Arc<orch_infra::data_dir::DataDir>, i64)>,
        writes: AtomicUsize,
        swept: AtomicUsize,
        /// What the write's own commit evidence answered after all of that.
        evidence: Mutex<Vec<orch_core::store::Result<bool>>>,
    }
    impl LostAcknowledgement {
        fn new(inner: Arc<dyn Storage>, clock: Arc<CompletionClock>, sweep_at: i64) -> Self {
            Self {
                inner,
                clock,
                sweep_at,
                stored_done_at: None,
                writes: AtomicUsize::new(0),
                swept: AtomicUsize::new(0),
                evidence: Mutex::default(),
            }
        }

        /// The claim's wait for the writer ends here, at `COMPLETED_AT`.
        fn reach_writer(&self) {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.clock.now.store(COMPLETED_AT, Ordering::SeqCst);
        }

        async fn committed(&self) -> orch_core::store::Result<()> {
            if let Some((data, done_at)) = &self.stored_done_at {
                let conn =
                    open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
                assert_eq!(
                    conn.execute("UPDATE intents SET done_at=?1", [done_at])
                        .unwrap(),
                    1
                );
            }
            let swept =
                finished_intents::delete(self.inner.as_ref(), caller(), self.sweep_at).await?;
            self.swept.fetch_add(swept, Ordering::SeqCst);
            Ok(())
        }
    }
    #[async_trait]
    impl Storage for LostAcknowledgement {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.inner.read(caller).await
        }
        async fn write(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            self.reach_writer();
            self.inner.write(caller, lane, work).await?;
            self.committed().await?;
            Err(StoreError::Backend(orch_core::Error::other(
                "lost publication acknowledgement",
            )))
        }
        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            // Claims is the publication; the barriers pass through.
            if lane != Lane::Claims {
                return self
                    .inner
                    .write_daemon_owned(caller, lane, work, evidence)
                    .await;
            }
            self.reach_writer();
            self.inner
                .write_daemon_owned(caller.clone(), lane, work, evidence.clone())
                .await?;
            self.committed().await?;
            let view = self.inner.read(caller).await?;
            let answer = evidence.committed(view.as_ref()).await;
            self.evidence.lock().unwrap().push(answer);
            Err(StoreError::Backend(orch_core::Error::other(
                "lost publication acknowledgement",
            )))
        }
    }

    struct Claimed {
        prepared: PreparedStart,
        child: HeldChild,
        manager: Arc<FakeHeldProcessManager>,
        clock: Arc<CompletionClock>,
        intent: Intent,
    }

    /// A claimed, held start whose intent is still pending.
    async fn claimed(storage: &dyn Storage) -> Claimed {
        seed(storage, TaskStatus::Todo, 0, false).await;
        let PrepareOutcome::Prepared(mut prepared) = prepare(storage, request()).await else {
            panic!("prepare")
        };
        let manager = Arc::new(FakeHeldProcessManager::new());
        let child = held(&mut prepared, &manager).await;
        let clock = Arc::new(CompletionClock {
            now: AtomicI64::new(BEFORE_THE_WRITER),
            reads: AtomicUsize::new(0),
        });
        prepared.supervision_clock = Some(clock.clone());
        let intent = prepared.intent.clone();
        assert_eq!((intent.created_at, intent.done_at), (CLAIMED_AT, None));
        Claimed {
            prepared: *prepared,
            child,
            manager,
            clock,
            intent,
        }
    }

    async fn publish(
        storage: &dyn Storage,
        prepared: PreparedStart,
        child: HeldChild,
        manager: Arc<FakeHeldProcessManager>,
        owned: bool,
    ) -> Result<ReleasedStart> {
        commit_held_start_mode(
            storage,
            caller(),
            prepared,
            child,
            manager,
            HeldPublication {
                branch: None,
                prompt: "p".into(),
                workspace_display: "d".into(),
                events: events(),
            },
            CancellationToken::new(),
            owned,
        )
        .await
    }

    async fn stored_intent(storage: &dyn Storage, id: u64) -> Option<Intent> {
        let view = storage.read(caller()).await.unwrap();
        view.read_intent(id).await.unwrap()
    }

    #[tokio::test]
    async fn an_old_start_is_confirmed_by_its_completion_time_after_a_retention_pass() {
        for kind in ["memory", "file", "sqlite"] {
            for owned in [false, true] {
                let fixture = Fixture::new(kind).await;
                let storage = fixture.storage.as_ref();
                let start = claimed(storage).await;
                let id = start.intent.id;

                // Pending rows are not retention's, however old they are.
                let other = storage
                    .transaction(caller(), Lane::Entities, |u| {
                        u.add_intent(
                            &IntentPayload::WorkspaceRemove {
                                task: "other".into(),
                            },
                            0,
                        )
                    })
                    .await
                    .unwrap();
                assert_eq!(
                    finished_intents::delete(storage, caller(), COMPLETED_AT)
                        .await
                        .unwrap(),
                    0
                );
                assert_eq!(stored_intent(storage, id).await, Some(start.intent.clone()));

                let lost = LostAcknowledgement::new(
                    fixture.storage.clone(),
                    start.clock.clone(),
                    COMPLETED_AT,
                );
                let released = publish(
                    &lost,
                    start.prepared,
                    start.child,
                    start.manager.clone(),
                    owned,
                )
                .await
                .unwrap_or_else(|e| panic!("{kind} owned={owned}: {e:?}"));
                assert_eq!(start.manager.counts(), (1, 1, 0, 1), "one launch");
                assert_eq!(lost.writes.load(Ordering::SeqCst), 1);
                assert_eq!(lost.swept.load(Ordering::SeqCst), 0);
                assert_eq!(start.clock.reads.load(Ordering::SeqCst), 1, "one sample");
                assert_evidence(&lost, owned, |answer| matches!(answer, Ok(true)));

                let done = Intent {
                    done_at: Some(COMPLETED_AT),
                    ..start.intent
                };
                assert_eq!(stored_intent(storage, id).await, Some(done.clone()));
                let boundary = COMPLETED_AT + DONE_RETENTION_MS;
                assert_eq!(
                    finished_intents::delete(storage, caller(), boundary - 1)
                        .await
                        .unwrap(),
                    0
                );
                assert_eq!(stored_intent(storage, id).await, Some(done));
                assert_eq!(
                    finished_intents::delete(storage, caller(), boundary)
                        .await
                        .unwrap(),
                    1
                );
                assert_eq!(stored_intent(storage, id).await, None);
                assert_eq!(stored_intent(storage, other.id).await, Some(other));
                drop(released);
                if let Some(sql) = fixture.sqlite {
                    sql.close().await.unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn a_completion_row_gone_before_confirmation_is_refused_without_a_second_launch() {
        for kind in ["memory", "file", "sqlite"] {
            for owned in [false, true] {
                let fixture = Fixture::new(kind).await;
                let start = claimed(fixture.storage.as_ref()).await;
                // Retention has really elapsed by the time of the fresh snapshot.
                let lost = LostAcknowledgement::new(
                    fixture.storage.clone(),
                    start.clock.clone(),
                    COMPLETED_AT + DONE_RETENTION_MS,
                );
                let result = publish(
                    &lost,
                    start.prepared,
                    start.child,
                    start.manager.clone(),
                    owned,
                )
                .await;
                assert_refused(result);
                assert_eq!(start.manager.counts(), (1, 0, 1, 1), "{kind} {owned}");
                assert_eq!(lost.writes.load(Ordering::SeqCst), 1);
                assert_eq!(lost.swept.load(Ordering::SeqCst), 1);
                assert_stale(&lost, owned);
                assert_eq!(
                    stored_intent(fixture.storage.as_ref(), start.intent.id).await,
                    None
                );
                if let Some(sql) = fixture.sqlite {
                    sql.close().await.unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn a_stored_completion_time_other_than_the_sampled_one_is_refused() {
        for owned in [false, true] {
            // A neighbour of the sample, and the claim time.
            for wrong in [COMPLETED_AT + 1, COMPLETED_AT - 1, CLAIMED_AT] {
                let (_root, data, storage) = sqlite_fixture();
                let storage = Arc::new(storage);
                let start = claimed(storage.as_ref()).await;
                let mut lost = LostAcknowledgement::new(storage.clone(), start.clock.clone(), 0);
                lost.stored_done_at = Some((data, wrong));
                let result = publish(
                    &lost,
                    start.prepared,
                    start.child,
                    start.manager.clone(),
                    owned,
                )
                .await;
                assert_refused(result);
                assert_eq!(start.manager.counts(), (1, 0, 1, 1), "{wrong} {owned}");
                assert_eq!(lost.writes.load(Ordering::SeqCst), 1);
                assert_stale(&lost, owned);
            }
        }
    }

    #[tokio::test]
    async fn a_start_without_an_injected_clock_completes_on_the_system_clock() {
        for kind in ["memory", "file", "sqlite"] {
            let fixture = Fixture::new(kind).await;
            let storage = fixture.storage.as_ref();
            let mut start = claimed(storage).await;
            start.prepared.supervision_clock = None;
            let system = orch_infra::SystemClock::new();
            let before = system.now_ms();
            let released = publish(
                storage,
                start.prepared,
                start.child,
                start.manager.clone(),
                false,
            )
            .await
            .unwrap();
            let after = system.now_ms();
            let done = stored_intent(storage, start.intent.id).await.unwrap();
            assert_eq!(done.created_at, CLAIMED_AT);
            assert!(
                done.done_at
                    .is_some_and(|at| (before..=after).contains(&at)),
                "{kind}: {before} {:?} {after}",
                done.done_at
            );
            drop(released);
            if let Some(sql) = fixture.sqlite {
                sql.close().await.unwrap();
            }
        }
    }

    fn assert_refused(result: Result<ReleasedStart>) {
        let Err(StartError::AfterClaim(failure)) = result else {
            panic!("unconfirmed child was released")
        };
        assert_eq!(failure.phase, StartPhase::CommitUnknown);
    }

    fn assert_stale(lost: &LostAcknowledgement, owned: bool) {
        assert_evidence(lost, owned, |answer| {
            matches!(answer, Err(StoreError::StaleEpoch))
        });
    }

    /// Only an owned write asks for commit evidence, and it asks once.
    fn assert_evidence(
        lost: &LostAcknowledgement,
        owned: bool,
        expected: fn(&orch_core::store::Result<bool>) -> bool,
    ) {
        let evidence = lost.evidence.lock().unwrap();
        assert_eq!(evidence.len(), usize::from(owned));
        assert!(evidence.iter().all(expected), "{evidence:?}");
    }
}

#[cfg(target_os = "linux")]
mod reconciliation {
    use super::*;
    use crate::{
        container::{
            RetryDiagnosticScratch, finish_spool, held_launch::Factory,
            restart_authority::Authority,
        },
        events::EventBus,
        orchestrator::lifecycle_v2::{
            assembly::{self, Lifecycle, TrustedNormalSource, typed::Settled},
            coordinator,
            outbound::{Dispatched, Outbound, RemoteReads, Request, tests as peer_fixture},
        },
        peer_facade::runtime::{Error as PeerError, PeerRuns, Phase},
    };
    use orch_core::{
        store::{
            CommitEvidence, Filter,
            leases::restart::{PeerDiscovery, PeerReservationRecord, PeerReservationState},
            request_keys::KEY_TTL_MS,
        },
        test_support::{
            FakeProcessManager, FakeSkillLoader, FixedClock, SeqIdGenerator, make_agent, make_task,
            stores::FakeConfigStore, workspace::FakeTaskWorkspaceManager,
        },
    };
    use orch_domain::Agent;
    use orch_infra::{
        adapters::registry::AdapterRegistryFactory,
        data_dir::{DataDir, Holder, LockKind},
        process::{
            gate::{SpawnDomain, SpawnWork},
            held::LinuxHeldProcessManager,
        },
        sqlite::{
            SqliteStorage, StorageOptions,
            test_support::{self, CommitControl, CommitFault},
        },
        template::LiquidTemplateEngine,
    };
    use std::{
        future::Future,
        io::{self, Read, Write},
        os::unix::{fs::PermissionsExt, process::ExitStatusExt},
        panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
        path::{Path, PathBuf},
        process::{Child, Command, ExitStatus, Stdio},
        sync::{Mutex as StdMutex, mpsc},
        task::Poll,
        time::Instant,
    };
    use tokio::runtime::Builder;

    const NOW: i64 = 1_000;
    const TASK: &str = "task";
    const LOCAL: &str = "agent";
    const OTHER: &str = "w-agent@other";
    const FIRST_RUN: &str = "run_0000001";
    const DEADLINE: Duration = Duration::from_secs(15);

    async fn within<T>(step: &str, work: impl Future<Output = T>) -> T {
        tokio::time::timeout(DEADLINE, work)
            .await
            .unwrap_or_else(|_| panic!("{step} timed out"))
    }

    const FIXTURE_CHILD: &str = "ORCH_T17_FIXTURE_CHILD";
    const FIXTURE_LIMIT: Duration = Duration::from_secs(90);

    const REAP_LIMIT: Duration = Duration::from_secs(5);
    const CHILD_POLL_INTERVAL: Duration = Duration::from_millis(10);

    struct FixtureChild {
        child: Child,
        root: tempfile::TempDir,
        deadline: Instant,
        status: Option<ExitStatus>,
    }

    impl FixtureChild {
        fn spawn(name: &str, limit: Duration) -> Self {
            let root = tempfile::Builder::new()
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir()
                .unwrap();
            let log = std::fs::File::create(root.path().join("output")).unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", name, "--nocapture", "--test-threads=1"])
                .env_clear()
                .env(FIXTURE_CHILD, name)
                .env("TMPDIR", root.path())
                .env("HOME", root.path())
                .env("XDG_CONFIG_HOME", root.path())
                .env("XDG_DATA_HOME", root.path())
                .env("XDG_CACHE_HOME", root.path())
                .env("XDG_STATE_HOME", root.path())
                .env("XDG_RUNTIME_DIR", root.path())
                .env(
                    "ORCHESTRY_GLOBAL_CONFIG_PATH",
                    root.path().join("global.yml"),
                )
                .env("LANG", "C.UTF-8")
                .env("LC_ALL", "C.UTF-8")
                .stdin(Stdio::null())
                .stdout(log.try_clone().unwrap())
                .stderr(log);
            let deadline = Instant::now() + limit;
            // No reactor registration or other fallible operation separates a
            // successful spawn from custody of both the child and its root.
            Self {
                child: command.spawn().expect("spawn exact fixture test"),
                root,
                deadline,
                status: None,
            }
        }

        fn wait(&mut self) -> std::result::Result<ExitStatus, ExitStatus> {
            match self.wait_for_exit().expect("monitor fixture child") {
                Some(status) => Ok(status),
                None => Err(self
                    .kill_and_reap()
                    .expect("kill and reap timed-out fixture child")),
            }
        }

        fn collect(&mut self) -> io::Result<Option<ExitStatus>> {
            // try_wait also reaps an exited direct child. Once collected the
            // PID must never be signalled, even if Linux has already reused it.
            if self.status.is_none() {
                self.status = self.child.try_wait()?;
            }
            Ok(self.status)
        }

        fn wait_for_exit(&mut self) -> io::Result<Option<ExitStatus>> {
            loop {
                match self.collect() {
                    Ok(None) => {}
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    result => return result,
                }
                if !poll_before(self.deadline) {
                    return Ok(None);
                }
            }
        }

        fn kill_and_reap(&mut self) -> io::Result<ExitStatus> {
            // Keep trying collection even when a signal races natural exit.
            // If wait fails, recheck ownership before signalling again. The
            // deadlines assume spawn and nonblocking OS calls return, and
            // SIGKILL can take effect. Linux can delay exit in kernel I/O.
            let deadline = Instant::now() + REAP_LIMIT;
            let mut signalled = false;
            let mut last_error = None;
            loop {
                match self.collect() {
                    Ok(Some(status)) => return Ok(status),
                    Ok(None) if !signalled => match self.child.kill() {
                        Ok(()) => signalled = true,
                        Err(error) => last_error = Some(error),
                    },
                    Ok(None) => {}
                    Err(error) => last_error = Some(error),
                }
                if !poll_before(deadline) {
                    return Err(last_error.unwrap_or_else(|| {
                        io::Error::new(io::ErrorKind::TimedOut, "fixture child did not exit")
                    }));
                }
            }
        }

        fn saw(&self, stage: &str) -> bool {
            self.root.path().join(stage).is_file()
        }

        fn output(&self) -> String {
            String::from_utf8_lossy(&std::fs::read(self.root.path().join("output")).unwrap())
                .into_owned()
        }
    }

    impl Drop for FixtureChild {
        fn drop(&mut self) {
            if self.status.is_none()
                && let Err(error) = self.kill_and_reap()
            {
                // There is no safe in-process recovery from permanent OS
                // failure. Keep the root and report the unresolved child even
                // during unwind, when panicking here would abort sibling tests.
                self.root.disable_cleanup(true);
                let _ = writeln!(
                    io::stderr().lock(),
                    "unresolved fixture child custody: PID {}, root {:?}: {error}",
                    self.child.id(),
                    self.root.path(),
                );
            }
        }
    }

    fn poll_before(deadline: Instant) -> bool {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return false;
        }
        // Pace OS polling without using time as a fixture synchronization
        // signal. A spurious wake only causes another nonblocking collection.
        std::thread::park_timeout(remaining.min(CHILD_POLL_INTERVAL));
        true
    }

    fn in_fixture_runtime(root: &Path, workers: Option<usize>, body: impl Future<Output = ()>) {
        let mut builder = match workers {
            Some(workers) => {
                let mut builder = Builder::new_multi_thread();
                builder.worker_threads(workers);
                builder
            }
            None => Builder::new_current_thread(),
        };
        let runtime = builder.enable_all().build().unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| runtime.block_on(body)));
        mark(
            root,
            if result.is_ok() {
                "dropping-runtime"
            } else {
                "unwinding-runtime"
            },
        );
        drop(runtime);
        if let Err(panic) = result {
            resume_unwind(panic);
        }
        mark(root, "completed");
    }

    fn mark(root: &Path, stage: &str) {
        std::fs::write(root.join(stage), []).expect("record fixture progress");
    }

    fn fixture_selector(test: &str) -> String {
        // libtest prints module paths without the crate name.
        let (_, module) = module_path!().split_once("::").unwrap();
        format!("{module}::{test}")
    }

    fn fixture_child_root(name: &str) -> Option<PathBuf> {
        std::env::var_os(FIXTURE_CHILD).map(|selected| {
            assert_eq!(selected, name, "fixture child selected the wrong test");
            std::env::temp_dir()
        })
    }

    fn run_fixture(name: &str, workers: Option<usize>, body: impl Future<Output = ()>) {
        if let Some(root) = fixture_child_root(name) {
            mark(&root, "entered");
            in_fixture_runtime(&root, workers, body);
            return;
        }

        let mut fixture = FixtureChild::spawn(name, FIXTURE_LIMIT);
        match fixture.wait() {
            Ok(status) => assert!(
                status.success() && fixture.saw("entered") && fixture.saw("completed"),
                "{name} failed or did not execute through runtime drop ({status})\n{}",
                fixture.output()
            ),
            Err(status) => panic!(
                "{name} exceeded fixture lifetime deadline ({status})\n{}",
                fixture.output()
            ),
        }
    }

    macro_rules! fixture_tests {
        ($($name:ident => $body:ident, $workers:expr;)+) => {
            $(
                #[test]
                fn $name() {
                    run_fixture(&fixture_selector(stringify!($name)), $workers, $body());
                }
            )+
        };
    }

    fixture_tests! {
        local_claim_unknown_sqlite_twins_outlive_the_receipt_scope => local_unknown_twins, None;
        preflight_drop_releases_blocking_work_after_join_timeout => preflight_drop, Some(2);
        outbound_completed_unknown_twins_have_the_same_error_and_distinct_reservations => outbound_unknown_twins, Some(2);
        outbound_missing_completion_retains_the_gate_until_the_retained_phase_ends => missing_completion, Some(2);
        queued_and_late_receipts_bypass_claims_at_different_checks_on_both_routes => queued_and_late_receipts, None;
        held_original_excludes_same_task_across_routes_and_fresh_fixture_submits => held_original, None;
        queued_outbound_duplicate_checks_again_after_the_original_finishes_preflight => queued_outbound_duplicate, Some(2);
        outbound_typed_preflight_refusal_has_no_claim_effect_and_preserves_fresh_admission => typed_preflight_refusal, None;
        dropping_queued_local_job_preserves_same_task_exclusion_until_the_worker_joins => dropping_queued_local_job, None;
    }

    const CONTROL_LIMIT: Duration = Duration::from_secs(5);

    // This descriptor refers to the original process even if Linux reuses its PID.
    fn child_stat(fixture: &FixtureChild) -> std::fs::File {
        assert!(fixture.status.is_none(), "control child already reaped");
        let pid = fixture.child.id();
        std::fs::File::open(format!("/proc/{pid}/stat")).expect("open control child stat")
    }

    fn proc_stat_reaped(mut stat: std::fs::File) -> io::Result<bool> {
        const ESRCH: i32 = 3;
        match stat.read_to_end(&mut Vec::new()) {
            Ok(_) => Ok(false),
            // Linux procfs reports ESRCH on this open stat descriptor after
            // the original task has been collected. A zombie remains readable.
            Err(error) if error.raw_os_error() == Some(ESRCH) => Ok(true),
            Err(error) => Err(error),
        }
    }

    fn assert_reaped(stat: std::fs::File) {
        assert!(
            proc_stat_reaped(stat).expect("read control child stat"),
            "control child still exists, possibly as a zombie"
        );
    }

    #[test]
    fn fixture_normal_exit_reaps_child_and_reports_unrelated_proc_read_error() {
        let name = &fixture_selector(stringify!(
            fixture_normal_exit_reaps_child_and_reports_unrelated_proc_read_error
        ));
        if let Some(root) = fixture_child_root(name) {
            mark(&root, "entered");
            in_fixture_runtime(&root, None, async {});
            return;
        }

        let mut fixture = FixtureChild::spawn(name, CONTROL_LIMIT);
        let stat = child_stat(&fixture);
        assert!(!proc_stat_reaped(child_stat(&fixture)).unwrap());
        let directory = std::fs::File::open(fixture.root.path()).unwrap();
        assert_eq!(
            proc_stat_reaped(directory).unwrap_err().kind(),
            io::ErrorKind::IsADirectory,
        );
        let status = fixture.wait().expect("normal control met deadline");
        assert!(status.success() && fixture.saw("entered") && fixture.saw("completed"));
        assert_reaped(stat);
    }

    #[test]
    fn fixture_setup_error_reaps_owned_child_before_removing_root() {
        let name = &fixture_selector(stringify!(
            fixture_setup_error_reaps_owned_child_before_removing_root
        ));
        if let Some(root) = fixture_child_root(name) {
            stalled_write(&root, true);
            return;
        }

        let mut observation = None;
        let result = (|| -> io::Result<()> {
            let fixture = FixtureChild::spawn(name, CONTROL_LIMIT);
            observation = Some((child_stat(&fixture), fixture.root.path().to_owned()));
            // Fail after successful spawn and propagate the original error
            // through the same Drop path as other post-spawn setup failures.
            std::fs::File::open(fixture.root.path().join("missing-monitor-input"))?;
            Ok(())
        })();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
        let (stat, root) = observation.expect("observed the owned child");
        assert_reaped(stat);
        assert!(!root.exists(), "root should be removed after collection");
    }

    #[test]
    fn fixture_deadline_reaps_stalled_sqlite_close() {
        let name = &fixture_selector("fixture_deadline_reaps_stalled_sqlite_close");
        if let Some(root) = fixture_child_root(name) {
            stalled_write(&root, true);
            return;
        }

        let mut fixture = FixtureChild::spawn(name, CONTROL_LIMIT);
        let stat = child_stat(&fixture);
        let status = fixture
            .wait()
            .expect_err("SQLite close should exceed the fixture deadline");
        assert!(
            fixture.saw("writer-entered") && fixture.saw("close-pending"),
            "{}",
            fixture.output()
        );
        assert!(!fixture.saw("completed"));
        assert_eq!(status.signal(), Some(9), "expected SIGKILL");
        assert_reaped(stat);
    }

    #[test]
    fn fixture_unwind_reaps_preclose_blocking_receipt() {
        let name = &fixture_selector("fixture_unwind_reaps_preclose_blocking_receipt");
        if let Some(root) = fixture_child_root(name) {
            stalled_write(&root, false);
            return;
        }

        struct ParentUnwind;
        let fixture = FixtureChild::spawn(name, CONTROL_LIMIT);
        let stat = child_stat(&fixture);
        let result = catch_unwind(AssertUnwindSafe(move || {
            let mut fixture = fixture;
            assert!(
                fixture.wait_for_exit().unwrap().is_none(),
                "{}",
                fixture.output()
            );
            assert!(
                fixture.saw("writer-entered") && fixture.saw("unwinding-runtime"),
                "{}",
                fixture.output()
            );
            assert!(!fixture.saw("close-pending") && !fixture.saw("completed"));
            assert!(
                fixture
                    .output()
                    .contains("pre-close writer barrier timed out")
            );
            resume_unwind(Box::new(ParentUnwind));
        }));
        assert_reaped(stat);
        assert!(result.unwrap_err().is::<ParentUnwind>());
    }

    fn stalled_write(root: &Path, close: bool) {
        // Keep the sender outside the runtime so dropping the receipt future
        // or unwinding its body cannot release the admitted SQLite write.
        let (release, blocked) = mpsc::channel::<()>();
        mark(root, "entered");
        in_fixture_runtime(root, None, async move {
            let (_temp, data) = data_dir();
            let (sql, _) = test_support::open(data, StorageOptions::default()).unwrap();
            let callback = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let evidence = Arc::new(PreparingBoundary {
                entered: callback.clone(),
                caller: caller(),
            });
            let (started, entered) = tokio::sync::oneshot::channel();
            let write = sql.write_daemon_owned(
                caller(),
                Lane::Entities,
                Box::new(move |_| {
                    callback.store(true, Ordering::Release);
                    started.send(()).unwrap();
                    blocked.recv().expect("release the held SQLite writer");
                    Ok(())
                }),
                evidence,
            );
            tokio::pin!(write);
            within("stalled control writer entry", async {
                tokio::select! {
                    result = &mut write => panic!("write returned before release: {result:?}"),
                    result = entered => result.expect("writer entered its transaction"),
                }
            })
            .await;
            mark(root, "writer-entered");
            if close {
                let closing = close_sql(&sql);
                tokio::pin!(closing);
                assert!(futures::poll!(&mut closing).is_pending());
                mark(root, "close-pending");
                closing.await;
            } else {
                tokio::time::timeout(Duration::ZERO, barrier(&sql))
                    .await
                    .expect("pre-close writer barrier timed out");
            }
            panic!("held writer unexpectedly finished");
        });
        drop(release);
    }

    async fn close_sql(sql: &SqliteStorage) {
        within("SQLite worker join", sql.close()).await.unwrap();
    }

    fn hash(agent: &str, explicit: bool) -> String {
        let body = serde_json::to_vec(&("run.start", TASK, agent, explicit)).unwrap();
        crate::container::held_launch::request_hash(&body)
    }

    async fn lookup(
        storage: &dyn Storage,
        owner: Caller,
        key: &str,
        hash: &str,
        now: i64,
    ) -> Result<Option<Option<String>>> {
        replay_start(storage, owner, key.into(), hash.into(), now).await
    }

    async fn barrier(storage: &dyn Storage) {
        let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let callback = entered.clone();
        storage
            .write_daemon_owned(
                caller(),
                Lane::Entities,
                Box::new(move |_| {
                    callback.store(true, Ordering::Release);
                    Ok(())
                }),
                Arc::new(PreparingBoundary {
                    entered,
                    caller: caller(),
                }),
            )
            .await
            .unwrap();
    }

    async fn local_unknown_twins() {
        for fault in [
            CommitFault::CommittedUnknown,
            CommitFault::RolledBackUnknown,
        ] {
            let (_temp, data) = data_dir();
            let (sql, control) = test_support::open(data, StorageOptions::default()).unwrap();
            seed(&sql, TaskStatus::Todo, 0, true).await;
            let before = state(&sql).await;
            let mut req = request();
            req.request_sha256 = hash(LOCAL, req.explicit);
            let (key, digest) = (req.key.clone(), req.request_sha256.clone());
            control.arm(fault).unwrap();
            let received = prepare_start_mode(
                &sql,
                caller(),
                req,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
                true,
            )
            .await;
            // The native local boundary already ran. Read the original id on a
            // fresh snapshot after the operation returned, before touching its key.
            let after = state(&sql).await;
            let committed = fault == CommitFault::CommittedUnknown;
            if committed {
                let Ok(PrepareOutcome::Prepared(prepared)) = received else {
                    panic!("the local boundary failed to confirm the SQLite commit");
                };
                assert_eq!(after.0, [prepared.task, prepared.agent, prepared.run]);
                assert_eq!(after.1, [prepared.lease]);
                assert_eq!(after.2, [prepared.intent]);
                assert!(after.3.is_none());
                assert!(after.4.is_empty());
            } else {
                assert!(matches!(
                    received,
                    Err(StartError::PrepareUnknown {
                        settlement: None,
                        ..
                    })
                ));
                assert_eq!(after, before, "rollback retained a partial claim");
            }
            let receipt = committed.then(|| Some("run".to_owned()));
            assert_eq!(
                lookup(&sql, caller(), &key, &digest, NOW).await.unwrap(),
                receipt
            );
            assert_eq!(
                lookup(&sql, caller(), &key, &hash("other-agent", false), NOW)
                    .await
                    .err()
                    .map(|e| matches!(e, StartError::RequestKeyConflict)),
                committed.then_some(true)
            );
            let wrong_owner = Caller {
                principal: Principal::Owner {
                    identity: "other-owner".into(),
                },
                ..caller()
            };
            assert_eq!(
                lookup(&sql, wrong_owner, &key, &digest, NOW).await.unwrap(),
                None
            );
            let end = NOW + KEY_TTL_MS;
            assert_eq!(
                lookup(&sql, caller(), &key, &digest, end).await.unwrap(),
                None
            );
            assert_eq!(
                sql.transaction(caller(), Lane::Entities, move |u| u
                    .delete_expired_request_keys(end, 10))
                    .await
                    .unwrap(),
                usize::from(committed),
            );
            assert_eq!(
                lookup(&sql, caller(), &key, &digest, end).await.unwrap(),
                None
            );
            assert_eq!(state(&sql).await, after);
            close_sql(&sql).await;
        }
    }

    fn data_dir() -> (tempfile::TempDir, Arc<DataDir>) {
        let temp = tempfile::tempdir().unwrap();
        let data = Arc::new(
            DataDir::acquire(
                &temp.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        (temp, data)
    }

    // Observe the outbound entry probes. The local lifecycle and PeerRuns
    // take their storage directly from the restart authority.
    struct EntryWrites {
        sql: Arc<SqliteStorage>,
        submitted: StdMutex<Vec<Lane>>,
        returned: AtomicUsize,
    }

    #[async_trait]
    impl Storage for EntryWrites {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.sql.read(caller).await
        }

        async fn write(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            self.submitted.lock().unwrap().push(lane);
            let result = self.sql.write(caller, lane, work).await;
            self.returned.fetch_add(1, Ordering::SeqCst);
            result
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            self.submitted.lock().unwrap().push(lane);
            let result = self
                .sql
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
            self.returned.fetch_add(1, Ordering::SeqCst);
            result
        }
    }

    struct Directory;

    #[async_trait]
    impl RemoteReads for Directory {
        async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>> {
            let primary = peer_fixture::projection();
            let mut other = primary.clone();
            other.id = OTHER.into();
            other.name = "Other worker".into();
            other.remote.as_mut().unwrap().alias = "other".into();
            Ok(vec![
                (primary, Some(peer_fixture::INSTANCE.into())),
                (other, Some(peer_fixture::INSTANCE.into())),
            ])
        }

        async fn roster(&self, limit: usize) -> orch_core::Result<Option<Vec<Agent>>> {
            let agents = self.observe().await?;
            assert!(agents.len() <= limit);
            Ok(Some(agents.into_iter().map(|(agent, _)| agent).collect()))
        }

        async fn controller_id(&self) -> orch_core::Result<String> {
            Ok(peer_fixture::CONTROLLER.into())
        }
    }

    struct Native {
        sql: Arc<SqliteStorage>,
        writes: Arc<EntryWrites>,
        faults: CommitControl,
        lifecycle: Arc<Lifecycle>,
        outbound: Outbound,
        peer: Arc<PeerRuns>,
        link: Arc<peer_fixture::Link>,
        ids: Arc<SeqIdGenerator>,
        _temp: tempfile::TempDir,
    }

    #[derive(Debug, PartialEq)]
    struct Durable {
        tasks: Vec<Record>,
        agents: Vec<Record>,
        runs: Vec<Record>,
        leases: Vec<Lease>,
        discovery: Vec<PeerDiscovery>,
        intents: Vec<Intent>,
        reservation: Option<PeerReservationRecord>,
        retry: Option<Retry>,
    }

    impl Native {
        async fn new() -> Self {
            let (temp, data) = data_dir();
            let clock = Arc::new(FixedClock::at(NOW));
            let (sql, faults) = test_support::open(
                data.clone(),
                StorageOptions {
                    clock: clock.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
            let sql = Arc::new(sql);
            sql.transaction(caller(), Lane::Entities, |u| {
                u.create(Entity::Task(Box::new(orch_domain::Task {
                    id: TASK.into(),
                    workspace_mode: Some(orch_domain::WorkspaceMode::Shared),
                    ..make_task()
                })))?;
                u.create(Entity::Agent(Box::new(Agent {
                    id: LOCAL.into(),
                    ..make_agent()
                })))?;
                Ok(())
            })
            .await
            .unwrap();
            let authority = Arc::new(Authority::begin(sql.clone(), caller()).await.unwrap());
            let writes = Arc::new(EntryWrites {
                sql: sql.clone(),
                submitted: StdMutex::default(),
                returned: AtomicUsize::new(0),
            });
            let events = Arc::new(EventBus::new());
            let config = orch_domain::default_config();
            let ids = Arc::new(SeqIdGenerator::new());
            let process = Arc::new(FakeProcessManager::new());
            let image = temp.path().join("unused-held-image");
            std::fs::write(&image, b"#!/bin/sh\nexit 1\n").unwrap();
            std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o500)).unwrap();
            let held = Arc::new(
                LinuxHeldProcessManager::new(&image, None, Arc::new(SpawnWork::default()), 1)
                    .unwrap(),
            );
            let factory = Factory::new(
                process,
                AdapterRegistryFactory::new(clock.clone(), SpawnDomain::default(), None),
                held.clone(),
                1,
            )
            .unwrap();
            let workspace = Arc::new(FakeTaskWorkspaceManager::new());
            // Any unexpected local workspace preparation stops before child creation.
            workspace
                .faults
                .fail_always("unexpected start in reconciliation fixture");
            let lifecycle = Arc::new(
                Lifecycle::assemble(
                    sql.clone(),
                    caller(),
                    RetryDiagnosticScratch::new(data.clone()).await.unwrap(),
                    held,
                    Arc::new(factory),
                    Arc::new(NoopSpawnAdmission),
                    workspace,
                    config.clone(),
                    Arc::new(TrustedNormalSource {
                        config: Arc::new(FakeConfigStore::new()),
                    }),
                    clock.clone(),
                    ids.clone(),
                    events.clone(),
                    finish_spool::open(data.clone()).await.unwrap(),
                    authority.clone(),
                    None,
                    None,
                )
                .await
                .unwrap(),
            );
            assert_eq!(
                within("initial lifecycle drain", lifecycle.drain())
                    .await
                    .restart_remaining(),
                0
            );
            let peer = Arc::new(
                PeerRuns::new(
                    caller(),
                    authority,
                    sql.install_peer_authority(&data).unwrap(),
                )
                .await
                .unwrap(),
            );
            let link = peer_fixture::Link::new(sql.clone(), peer.take_issuer().unwrap());
            assert!(peer.prepare().await.unwrap().is_empty());
            peer.install(link.clone(), link.clone(), vec![]).unwrap();
            let outbound = Outbound::new(
                writes.clone(),
                caller(),
                lifecycle.clone(),
                peer.clone(),
                Arc::new(Directory),
                Arc::new(LiquidTemplateEngine::new()),
                Arc::new(FakeSkillLoader::new()),
                config,
                clock,
                ids.clone(),
                events,
            );
            Self {
                sql,
                writes,
                faults,
                lifecycle,
                outbound,
                peer,
                link,
                ids,
                _temp: temp,
            }
        }

        async fn durable(&self) -> Durable {
            let view = self.sql.read(caller()).await.unwrap();
            Durable {
                tasks: coordinator::rows(
                    view.as_ref(),
                    Filter::Tasks {
                        status: None,
                        goal: None,
                    },
                )
                .await
                .unwrap(),
                agents: coordinator::rows(view.as_ref(), Filter::Agents)
                    .await
                    .unwrap(),
                runs: coordinator::rows(
                    view.as_ref(),
                    Filter::Runs {
                        task: None,
                        agent: None,
                        finished_since: None,
                    },
                )
                .await
                .unwrap(),
                leases: view.read_leases().await.unwrap(),
                discovery: view.read_peer_discovery().await.unwrap(),
                intents: view.read_pending_intents(0, 1000).await.unwrap(),
                reservation: view
                    .read_peer_reservation(peer_fixture::ALIAS, FIRST_RUN)
                    .await
                    .unwrap(),
                retry: view.read_retry(TASK).await.unwrap(),
            }
        }

        async fn key(&self, key: &str, agent: &str, explicit: bool) -> Option<Option<String>> {
            lookup(
                self.sql.as_ref(),
                caller(),
                key,
                &hash(agent, explicit),
                NOW,
            )
            .await
            .unwrap()
        }

        async fn join_peer(&self) -> Vec<crate::peer_facade::runtime::JoinedPhase> {
            within("peer phase join", self.peer.shutdown()).await
        }

        async fn stop(self) {
            self.join_peer().await;
            let report = within("lifecycle shutdown", self.lifecycle.shutdown()).await;
            close_sql(&self.sql).await;
            assert_eq!(report.failed(), 0);
        }
    }

    impl Drop for Native {
        fn drop(&mut self) {
            // The normal path joins before abandoning. On unwind, abort
            // retained async phases and release their transport.
            self.peer.abandon();
        }
    }

    fn local(key: &str, explicit: bool) -> assembly::Request {
        assembly::Request {
            task: TASK.into(),
            agent: LOCAL.into(),
            key: key.into(),
            explicit,
        }
    }

    fn remote(key: &str, agent: &str, explicit: bool) -> Request {
        Request {
            task: TASK.into(),
            agent: agent.into(),
            key: key.into(),
            explicit,
        }
    }

    // Stopping at preflight means the peer phase is alive but has constructed no
    // Claims future. Dropping the caller here loses completion, not a COMMIT reply.
    struct Preflight {
        entered: tokio::sync::oneshot::Receiver<()>,
        release: std::sync::mpsc::Sender<()>,
        relay: tokio::task::JoinHandle<()>,
    }

    impl Preflight {
        fn hold(f: &Native) -> Self {
            let (at_preflight, wait_for_entry) = std::sync::mpsc::channel();
            let (unblock, wait) = std::sync::mpsc::channel();
            let (witness, entered) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            assert!(
                f.link
                    .preflight_gate
                    .lock()
                    .unwrap()
                    .replace((at_preflight, wait))
                    .is_none()
            );
            let relay = tokio::task::spawn_blocking(move || {
                if wait_for_entry.recv_timeout(DEADLINE).is_ok() {
                    let _ = witness.send(());
                    // The shared link blocks on recv(). Always send the
                    // release, including after timeout or caller unwind.
                    let result = released.recv_timeout(DEADLINE);
                    let _ = unblock.send(());
                    assert_ne!(
                        result,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout),
                        "preflight release timed out"
                    );
                } else {
                    let _ = unblock.send(());
                }
            });
            Self {
                entered,
                release,
                relay,
            }
        }

        async fn entered(&mut self) {
            (&mut self.entered).await.expect("peer entered preflight");
        }

        async fn release(self) {
            self.release.send(()).expect("release held preflight");
            within("preflight relay join", self.relay).await.unwrap();
        }
    }

    async fn preflight_drop() {
        let f = Native::new().await;
        let key = peer_fixture::full("teardown");
        let mut preflight = Preflight::hold(&f);
        let mut dispatch = Box::pin(
            f.outbound
                .dispatch(remote(&key, peer_fixture::REMOTE, false)),
        );
        within("teardown control preflight entry", async {
            tokio::select! {
                result = &mut dispatch => panic!("phase completed before release: {result:?}"),
                () = preflight.entered() => {},
            }
        })
        .await;
        let timed_out = tokio::time::timeout(Duration::ZERO, f.peer.shutdown()).await;

        // Exercise the same sender drop as unwinding, then join the relay
        // and phase explicitly before asserting how the first join ended.
        let Preflight { release, relay, .. } = preflight;
        drop(release);
        within("teardown control relay join", relay).await.unwrap();
        let phases = f.join_peer().await;
        drop(dispatch);
        f.stop().await;
        assert!(timed_out.is_err(), "held peer join should time out");
        assert!(matches!(phases.as_slice(), [Ok(phase)] if phase.is_ok()));
    }

    #[tokio::test]
    async fn stop_after_claim_commit_keeps_the_submit_reader() {
        use crate::peer_facade::runtime::{CLAIM_HANDOFF, ClaimHandoffBarrier, Claimed};
        use tokio::sync::oneshot;

        let f = Native::new().await;
        let key = peer_fixture::full("stop-after-commit");
        let (committed, at_commit) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (reader_present, reader) = oneshot::channel();
        let mut dispatch = Box::pin(
            CLAIM_HANDOFF.scope(
                std::cell::Cell::new(Some(ClaimHandoffBarrier {
                    committed,
                    release: released,
                    reader_present,
                })),
                f.outbound
                    .dispatch(remote(&key, peer_fixture::REMOTE, false)),
            ),
        );
        within("commit before Submit", async {
            tokio::select! {
                result = &mut dispatch => panic!("dispatch ended before handoff: {result:?}"),
                result = at_commit => result.expect("claim committed"),
            }
        })
        .await;
        let snapshot = f.durable().await;
        let [PeerDiscovery::Uncertain(reservation)] = snapshot.discovery.as_slice() else {
            panic!(
                "expected one committed reservation: {:?}",
                snapshot.discovery
            );
        };
        assert_eq!(reservation.lease.run, FIRST_RUN);
        assert_eq!(f.link.count("submit"), 0);

        let mut stop = Box::pin(f.peer.shutdown());
        assert!(
            futures::poll!(stop.as_mut()).is_pending(),
            "claim is still open"
        );
        assert!(matches!(
            f.peer.bind(reservation.clone()),
            Err(PeerError::Stopped)
        ));
        release.send(()).expect("release the admitted claim");
        assert!(
            within("reader at Submit", reader)
                .await
                .expect("reader witness")
        );
        let phases = within("Stop joins the claim and reader", stop).await;
        assert!(matches!(
            phases.as_slice(),
            [Ok(phase)] if matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Created(_))))
        ));
        assert_eq!(f.link.count("submit"), 1);
        assert_eq!(f.durable().await, snapshot);
        drop(dispatch);
        f.stop().await;
    }

    async fn outbound_unknown_twins() {
        let mut errors = Vec::new();
        for fault in [
            CommitFault::CommittedUnknown,
            CommitFault::RolledBackUnknown,
        ] {
            let f = Native::new().await;
            let key = peer_fixture::full("unknown");
            let before = f.durable().await;
            let mut preflight = Preflight::hold(&f);
            let respond = async {
                preflight.entered().await;
                f.faults.arm(fault).unwrap();
                preflight.release().await;
            };
            let (answer, ()) = within("unknown outbound dispatch and preflight", async {
                tokio::join!(
                    f.outbound
                        .dispatch(remote(&key, peer_fixture::REMOTE, false)),
                    respond
                )
            })
            .await;
            let error = answer.unwrap_err();
            errors.push(error.to_string());

            let phases = f.join_peer().await;
            assert!(
                matches!(phases.as_slice(), [Ok(phase)] if matches!(phase.as_ref(), Err(PeerError::Store(StoreError::Backend(_)))))
            );
            within("ordered writer barrier", barrier(f.sql.as_ref())).await;
            let after = f.durable().await;
            let committed = fault == CommitFault::CommittedUnknown;
            if committed {
                let [PeerDiscovery::Uncertain(original)] = after.discovery.as_slice() else {
                    panic!("expected an uncertain original");
                };
                let [lease] = after.leases.as_slice() else {
                    panic!("expected the original lease");
                };
                assert_eq!(&original.lease, lease);
                assert_eq!(
                    (original.alias.as_str(), original.execution_key.as_str()),
                    (peer_fixture::ALIAS, FIRST_RUN)
                );
                assert_eq!(after.reservation.as_ref().unwrap().reservation, *original);
                assert_eq!(after.runs.len(), 1);
                assert_eq!(after.runs[0].entity.id(), FIRST_RUN);
            } else {
                assert_eq!(after, before);
            }
            assert_eq!(
                f.key(&key, peer_fixture::REMOTE, false).await,
                committed.then(|| Some(FIRST_RUN.into()))
            );
            assert_eq!(
                lookup(
                    f.sql.as_ref(),
                    caller(),
                    &key,
                    &hash(peer_fixture::REMOTE, false),
                    NOW + KEY_TTL_MS
                )
                .await
                .unwrap(),
                None,
            );
            let end = NOW + KEY_TTL_MS;
            assert_eq!(
                f.sql
                    .transaction(caller(), Lane::Entities, move |u| {
                        u.delete_expired_request_keys(end, 10)
                    })
                    .await
                    .unwrap(),
                usize::from(committed)
            );
            let view = f.sql.read(caller()).await.unwrap();
            assert_eq!(
                view.read_peer_reservation("other", FIRST_RUN)
                    .await
                    .unwrap(),
                None
            );
            assert_eq!(
                view.read_peer_reservation(peer_fixture::ALIAS, FIRST_RUN)
                    .await
                    .unwrap(),
                after.reservation
            );
            drop(view);
            assert_eq!(f.link.calls(), [format!("pin:{FIRST_RUN}")]);
            assert!(f.link.sent.lock().unwrap().is_empty());
            f.stop().await;
        }
        assert_eq!(errors[0], errors[1]);
    }

    async fn missing_completion() {
        let key = peer_fixture::full("dropped");
        let live = Native::new().await;
        let result = within(
            "live outbound completion",
            live.outbound
                .dispatch(remote(&key, peer_fixture::REMOTE, false)),
        )
        .await
        .unwrap();
        assert!(matches!(result, Dispatched::Submitted { run, .. } if run == FIRST_RUN));
        let mut live_end = live.durable().await;
        let live_receipt = live.key(&key, peer_fixture::REMOTE, false).await;
        assert_eq!(live_receipt, Some(Some(FIRST_RUN.into())));
        live.stop().await;

        let f = Native::new().await;
        let before = f.durable().await;
        let mut preflight = Preflight::hold(&f);
        let mut dispatch = Box::pin(
            f.outbound
                .dispatch(remote(&key, peer_fixture::REMOTE, false)),
        );
        within("caller-loss preflight entry", async {
            tokio::select! {
                result = &mut dispatch => panic!("phase completed before release: {result:?}"),
                () = preflight.entered() => {},
            }
        })
        .await;

        let mut contender = Box::pin(f.lifecycle.admit_claim());
        assert!(
            futures::poll!(contender.as_mut()).is_pending(),
            "live caller still owns the gate"
        );
        drop(dispatch);

        within("ordered writer barrier", barrier(f.sql.as_ref())).await;
        assert_eq!(f.durable().await, before);
        assert_eq!(f.key(&key, peer_fixture::REMOTE, false).await, None);
        assert!(f.link.calls().is_empty());
        assert!(
            futures::poll!(contender.as_mut()).is_pending(),
            "the retained preflight still owns admission after caller drop"
        );

        preflight.release().await;
        let gate = within("admission after the retained phase ends", contender)
            .await
            .unwrap()
            .unwrap();
        let after = f.durable().await;
        let receipt = f.key(&key, peer_fixture::REMOTE, false).await;
        drop(gate);

        let phases = f.join_peer().await;
        use crate::peer_facade::runtime::Claimed;
        let [Ok(phase)] = phases.as_slice() else {
            panic!("expected exactly one completed phase: {phases:?}");
        };
        let Ok(Phase::Claimed(Claimed::Created(created))) = phase.as_ref() else {
            panic!("expected the retained phase to create the claim: {phase:?}");
        };
        let [PeerDiscovery::Uncertain(reservation)] = after.discovery.as_slice() else {
            panic!(
                "expected exactly one durable reservation: {:?}",
                after.discovery
            );
        };
        assert_eq!(reservation, &created.reservation);
        assert_eq!(
            &after
                .reservation
                .as_ref()
                .expect("durable reservation")
                .reservation,
            reservation
        );
        assert_eq!(reservation.lease.run, FIRST_RUN);
        assert_eq!(
            after.leases.as_slice(),
            std::slice::from_ref(&created.lease)
        );

        // Each fixture has its own SQLite lineage. Verify that the live
        // records agree before aligning their lineage for the comparison.
        let [live_lease] = live_end.leases.as_mut_slice() else {
            panic!("expected one live lease");
        };
        let [PeerDiscovery::Uncertain(live_discovery)] = live_end.discovery.as_mut_slice() else {
            panic!("expected one live reservation");
        };
        let live_reservation = live_end
            .reservation
            .as_mut()
            .expect("live durable reservation");
        assert_eq!(&live_reservation.reservation, live_discovery);
        assert_eq!(&live_discovery.lease, live_lease);
        live_lease.lineage.clone_from(&created.lease.lineage);
        live_discovery.lease.lineage.clone_from(&live_lease.lineage);
        live_reservation
            .reservation
            .lease
            .lineage
            .clone_from(&live_lease.lineage);
        assert_eq!(after, live_end);
        assert_eq!(receipt, live_receipt);
        assert_eq!(
            f.link
                .sent
                .lock()
                .unwrap()
                .iter()
                .map(|s| s.exec_key.as_str())
                .collect::<Vec<_>>(),
            [FIRST_RUN]
        );
        f.stop().await;
    }

    async fn queued_and_late_receipts() {
        for outbound in [false, true] {
            let f = Native::new().await;
            let key = peer_fixture::full("queued");
            let agent = if outbound {
                peer_fixture::REMOTE
            } else {
                LOCAL
            };
            let before = f.durable().await;
            let gate = f.lifecycle.admit_claim().await.unwrap().unwrap();
            let start = f.writes.returned.load(Ordering::SeqCst);
            let mut waiting_remote = Box::pin(f.outbound.dispatch(remote(&key, agent, false)));
            let waiting_local = if outbound {
                tokio::time::timeout(
                    DEADLINE,
                    std::future::poll_fn(|cx| {
                        assert!(waiting_remote.as_mut().poll(cx).is_pending());
                        if f.writes.returned.load(Ordering::SeqCst) == start + 1 {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    }),
                )
                .await
                .unwrap();
                None
            } else {
                let (pending, observed) = tokio::sync::oneshot::channel();
                let job = within(
                    "queued local registration",
                    coordinator::WORKER_GATE_PENDING.scope(
                        std::cell::Cell::new(Some(pending)),
                        f.lifecycle.dispatch(local(&key, false)),
                    ),
                )
                .await
                .unwrap();
                // Registration establishes the entry miss. The worker itself
                // must poll the same held gate before the receipt is inserted.
                let poll = tokio::time::timeout(DEADLINE, observed).await;
                if !matches!(poll, Ok(Ok(()))) {
                    let cancelled =
                        within("cancel unwitnessed worker", f.lifecycle.cancel(TASK)).await;
                    drop(gate);
                    let completion = within("join unwitnessed worker", job.wait()).await;
                    drop(waiting_remote);
                    f.stop().await;
                    panic!(
                        "queued local worker never polled the held gate: {poll:?}, cancel accepted: {cancelled}, completion returned: {}",
                        completion.is_ok()
                    );
                }
                Some(job)
            };
            if outbound {
                assert_eq!(f.writes.returned.load(Ordering::SeqCst), start + 1);
            }
            assert_eq!(f.ids.issued("run"), 0);
            assert_eq!(f.durable().await, before);

            // A control supplies the exact receipt between checks. This exercises
            // the local recheck without claiming to queue behind a same-task local A.
            let scope = RequestScope::of(&caller(), &key).unwrap();
            let digest = hash(agent, false);
            f.sql
                .transaction(caller(), Lane::Entities, move |u| {
                    u.store_request_key(&scope, "run.start", &digest, FIRST_RUN, NOW)
                })
                .await
                .unwrap();
            assert_eq!(
                f.key(&key, agent, false).await,
                Some(Some(FIRST_RUN.into()))
            );

            // A later invocation completes while the gate is still held.
            let late_local = within("late duplicate completion", async {
                if outbound {
                    assert_eq!(
                        f.outbound
                            .dispatch(remote(&key, agent, false))
                            .await
                            .unwrap(),
                        Dispatched::Replay(Some(FIRST_RUN.into()))
                    );
                    None
                } else {
                    Some(
                        f.lifecycle
                            .dispatch(local(&key, false))
                            .await
                            .unwrap()
                            .wait()
                            .await
                            .unwrap(),
                    )
                }
            })
            .await;
            if outbound {
                assert_eq!(f.writes.returned.load(Ordering::SeqCst), start + 2);
            }
            drop(gate);

            let queued_local = within("queued duplicate completion", async {
                if let Some(job) = waiting_local {
                    Some(job.wait().await.unwrap())
                } else {
                    assert_eq!(
                        waiting_remote.await.unwrap(),
                        Dispatched::Replay(Some(FIRST_RUN.into()))
                    );
                    None
                }
            })
            .await;
            within("duplicate lifecycle drain", f.lifecycle.drain()).await;
            if outbound {
                assert_eq!(f.writes.returned.load(Ordering::SeqCst), start + 3);
                assert_eq!(
                    &f.writes.submitted.lock().unwrap()[start..],
                    &[Lane::Entities; 3]
                );
            }
            assert_eq!(f.ids.issued("run"), 0);
            assert_eq!(f.link.preflights.load(Ordering::SeqCst), 0);
            assert!(f.join_peer().await.is_empty());
            assert_eq!(f.durable().await, before);
            f.stop().await;
            if !outbound {
                let late = late_local.expect("late local completion");
                let queued = queued_local.expect("queued local completion");
                assert_eq!(
                    late.replay_receipt(),
                    Some(Some(FIRST_RUN)),
                    "late local replay receipt"
                );
                assert_eq!(
                    queued.replay_receipt(),
                    Some(Some(FIRST_RUN)),
                    "queued local replay receipt"
                );
            }
        }
    }

    async fn held_original() {
        for held in [true, false] {
            let f = Native::new().await;
            let key = peer_fixture::full("original");
            f.link.fail_submit.store(held, Ordering::SeqCst);
            let initial = f.durable().await;
            let result = f
                .outbound
                .dispatch(remote(&key, peer_fixture::REMOTE, false))
                .await
                .unwrap();
            if held {
                assert!(
                    matches!(result, Dispatched::Held { run, alias, epoch: 1, .. }
                if run == FIRST_RUN && alias == peer_fixture::ALIAS)
                );
            } else {
                assert_eq!(
                    result,
                    Dispatched::Submitted {
                        task: TASK.into(),
                        run: FIRST_RUN.into(),
                        agent: peer_fixture::REMOTE.into(),
                        alias: peer_fixture::ALIAS.into(),
                        epoch: 1,
                    }
                );
            }
            let claimed = f.durable().await;
            assert_ne!(claimed, initial);
            assert_eq!(claimed.leases.len(), 1);
            assert_eq!(claimed.runs.len(), 1);
            assert_eq!(claimed.intents, initial.intents);
            assert_eq!(claimed.agents, initial.agents);
            assert_eq!(f.link.sent.lock().unwrap().len(), usize::from(!held));

            for explicit in [false, true] {
                let local_key = peer_fixture::full(if explicit {
                    "local-explicit"
                } else {
                    "local-auto"
                });
                let remote_key = peer_fixture::full(if explicit {
                    "remote-explicit"
                } else {
                    "remote-auto"
                });
                let local = within("same-task local contender completion", async {
                    f.lifecycle
                        .dispatch(local(&local_key, explicit))
                        .await
                        .unwrap()
                        .wait()
                        .await
                        .unwrap()
                })
                .await;
                assert_eq!(local.typed(), Settled::Blocked("unavailable"));
                assert_eq!(
                    f.outbound
                        .dispatch(remote(&remote_key, OTHER, explicit))
                        .await
                        .unwrap(),
                    Dispatched::Blocked("unavailable")
                );
                assert_eq!(f.key(&local_key, LOCAL, explicit).await, None);
                assert_eq!(f.key(&remote_key, OTHER, explicit).await, None);
                assert_eq!(f.durable().await, claimed);
            }
            assert_eq!(
                f.link.calls(),
                [format!("pin:{FIRST_RUN}"), format!("submit:{FIRST_RUN}")]
            );
            assert_eq!(f.join_peer().await.len(), 1);
            f.stop().await;
        }
    }

    async fn queued_outbound_duplicate() {
        let f = Native::new().await;
        let key = peer_fixture::full("same-body");
        let mut preflight = Preflight::hold(&f);
        let mut original = Box::pin(
            f.outbound
                .dispatch(remote(&key, peer_fixture::REMOTE, false)),
        );
        within("original preflight entry", async {
            tokio::select! {
                result = &mut original => panic!("original completed before release: {result:?}"),
                () = preflight.entered() => {},
            }
        })
        .await;
        let count = f.writes.returned.load(Ordering::SeqCst);
        let mut queued = Box::pin(
            f.outbound
                .dispatch(remote(&key, peer_fixture::REMOTE, false)),
        );
        tokio::time::timeout(
            DEADLINE,
            std::future::poll_fn(|cx| {
                assert!(queued.as_mut().poll(cx).is_pending());
                if f.writes.returned.load(Ordering::SeqCst) == count + 1 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(f.ids.issued("run"), 1);
        assert!(f.link.calls().is_empty());
        assert_eq!(f.key(&key, peer_fixture::REMOTE, false).await, None);
        preflight.release().await;
        let (submitted, replayed) = within("outbound original and queued completion", async {
            tokio::join!(original, queued)
        })
        .await;
        assert!(
            matches!(submitted.unwrap(), Dispatched::Submitted { run, .. } if run == FIRST_RUN)
        );
        assert_eq!(
            replayed.unwrap(),
            Dispatched::Replay(Some(FIRST_RUN.into()))
        );
        assert_eq!(f.writes.returned.load(Ordering::SeqCst), count + 2);
        assert_eq!(f.ids.issued("run"), 1);
        assert_eq!(
            f.link.calls(),
            [format!("pin:{FIRST_RUN}"), format!("submit:{FIRST_RUN}")]
        );
        assert_eq!(f.join_peer().await.len(), 1);
        assert_eq!(f.durable().await.runs.len(), 1);
        f.stop().await;
    }

    async fn typed_preflight_refusal() {
        let f = Native::new().await;
        let before = f.durable().await;
        let refused_key = peer_fixture::full("refused");
        f.link.refuse_preflight.store(true, Ordering::SeqCst);
        assert!(matches!(
            within(
                "outbound preflight refusal",
                f.outbound
                    .dispatch(remote(&refused_key, peer_fixture::REMOTE, false)),
            )
            .await
            .unwrap(),
            Dispatched::Unsendable(_)
        ));
        within("ordered writer barrier", barrier(f.sql.as_ref())).await;
        assert_eq!(f.durable().await, before);
        assert_eq!(f.key(&refused_key, peer_fixture::REMOTE, false).await, None);
        assert!(f.link.calls().is_empty());
        assert!(f.link.sent.lock().unwrap().is_empty());

        f.link.refuse_preflight.store(false, Ordering::SeqCst);
        let fresh_key = peer_fixture::full("fresh");
        let fresh = "run_0000002";
        let dispatched = within(
            "fresh outbound dispatch",
            f.outbound
                .dispatch(remote(&fresh_key, peer_fixture::REMOTE, false)),
        )
        .await
        .unwrap();
        assert!(matches!(
            dispatched, Dispatched::Submitted { run, epoch: 1, .. } if run == fresh
        ));
        let phases = f.join_peer().await;
        let mut refusals = 0;
        let mut created = None;
        for phase in &phases {
            match phase.as_ref().unwrap().as_ref() {
                Ok(Phase::Claimed(crate::peer_facade::runtime::Claimed::Unsendable(_))) => {
                    refusals += 1
                }
                Ok(Phase::Claimed(crate::peer_facade::runtime::Claimed::Created(claim))) => {
                    assert!(
                        created.replace(claim.as_ref()).is_none(),
                        "duplicate creation"
                    );
                }
                other => panic!("unexpected phase: {other:?}"),
            }
        }
        assert_eq!(refusals, 1);
        let created = created.expect("one fresh claim");
        let final_state = f.durable().await;
        assert_eq!(
            final_state.leases.as_slice(),
            std::slice::from_ref(&created.lease)
        );
        assert_eq!(
            final_state.runs.as_slice(),
            std::slice::from_ref(&created.run)
        );
        assert_eq!(created.run.entity.id(), fresh);
        assert_eq!(
            (
                created.lease.task.as_str(),
                created.lease.agent.as_str(),
                created.lease.run.as_str(),
                created.lease.epoch
            ),
            (TASK, peer_fixture::REMOTE, fresh, 1)
        );
        assert!(final_state.reservation.is_none());
        let view = f.sql.read(caller()).await.unwrap();
        let record = view
            .read_peer_reservation(peer_fixture::ALIAS, fresh)
            .await
            .unwrap()
            .expect("fresh durable reservation");
        drop(view);
        assert_eq!(record.state, PeerReservationState::Uncertain);
        assert_eq!(record.reservation, created.reservation);
        assert_eq!(record.reservation.lease, created.lease);
        assert_eq!(record.reservation.alias, peer_fixture::ALIAS);
        assert_eq!(record.reservation.controller_id, peer_fixture::CONTROLLER);
        assert_eq!(record.reservation.execution_key, fresh);
        assert_eq!(
            f.key(&fresh_key, peer_fixture::REMOTE, false).await,
            Some(Some(fresh.into()))
        );
        assert_eq!(
            f.link
                .sent
                .lock()
                .unwrap()
                .iter()
                .map(|submission| submission.exec_key.as_str())
                .collect::<Vec<_>>(),
            [fresh],
            "exactly one fresh submission was accepted"
        );
        assert_eq!(
            f.link.calls(),
            [format!("pin:{fresh}"), format!("submit:{fresh}")]
        );
        assert_eq!(f.key(&refused_key, peer_fixture::REMOTE, false).await, None);
        f.stop().await;
    }

    async fn dropping_queued_local_job() {
        use assembly::typed::Failure;

        let f = Native::new().await;
        let key = peer_fixture::full("local-dropped");
        let other_key = peer_fixture::full("local-other");
        let before = f.durable().await;
        let gate = f.lifecycle.admit_claim().await.unwrap().unwrap();
        let job = f.lifecycle.dispatch(local(&key, false)).await.unwrap();
        drop(job);

        // The entry gave us a Job, but the worker cannot yet reach the second
        // check. Its task registration survives even a fresh ordered read.
        within("ordered writer barrier", barrier(f.sql.as_ref())).await;
        assert_eq!(f.durable().await, before);
        assert_eq!(f.key(&key, LOCAL, false).await, None);
        let contender = f.lifecycle.dispatch(local(&other_key, true)).await;
        assert!(matches!(contender, Err(error) if error.typed() == Failure::Stopped));

        // Cleanly retire the original invocation by cancelling its actual
        // worker. That operation requires the registration to still be live.
        assert!(f.lifecycle.cancel(TASK).await);
        drop(gate);
        let report = within("cancelled local worker drain", f.lifecycle.drain()).await;
        assert_eq!(report.completed(), 1);
        assert_eq!(report.failed(), 0);
        assert_eq!(f.ids.issued("run"), 0);
        assert_eq!(f.durable().await, before);
        assert_eq!(f.key(&key, LOCAL, false).await, None);
        assert_eq!(f.key(&other_key, LOCAL, true).await, None);
        let admission = f.lifecycle.admit_claim().await.unwrap().unwrap();
        drop(admission);
        f.stop().await;
    }
}
