use super::*;
use crate::container::diagnostic_fixture::Fixture;
use async_trait::async_trait;
use orch_core::{
    process::{
        EnvInheritance, HeldEntry, HeldSpawn, NoopSpawnAdmission, SpawnAdmission, StdioMode,
    },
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
        run_cap: Some(2),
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
    super::super::exhaustion_tests::exhaustion_cascade_proof().await;
    for kind in ["memory", "file", "sqlite"] {
        for (status, attempts, row, explicit) in [
            (TaskStatus::Retrying, 1, false, false),
            (TaskStatus::Retrying, 1, true, true),
            (TaskStatus::Failed, 3, true, true),
            (TaskStatus::Retrying, 3, true, true),
            (TaskStatus::Todo, 3, false, false),
            (TaskStatus::Todo, 3, true, true),
        ] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), status, attempts, row).await;
            let before = state(fixture.storage.as_ref()).await;
            let mut req = request();
            req.explicit = explicit;
            match prepare(fixture.storage.as_ref(), req).await {
                PrepareOutcome::Prepared(prepared) => {
                    assert!(
                        attempts < 3 || matches!(status, TaskStatus::Failed | TaskStatus::Todo)
                    );
                    let Entity::Run(run) = prepared.run.entity else {
                        panic!("run")
                    };
                    assert_eq!(
                        run.attempt,
                        if status == TaskStatus::Failed {
                            1
                        } else {
                            attempts + 1
                        }
                    );
                    assert!(state(fixture.storage.as_ref()).await.3.is_none());
                }
                PrepareOutcome::Exhausted(task) => {
                    assert_eq!(
                        status,
                        TaskStatus::Retrying,
                        "todo retains its legacy attempt count"
                    );
                    assert_eq!(task, before.0[0]);
                    assert_eq!(state(fixture.storage.as_ref()).await, before);
                }
                _ => panic!("unexpected retry outcome"),
            }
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
        let mut req = request();
        req.explicit = true;
        req.run_cap = Some(0);
        assert!(matches!(
            prepare(fixture.storage.as_ref(), req).await,
            PrepareOutcome::AtCapacity
        ));
        assert_eq!(state(fixture.storage.as_ref()).await, before);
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
        self.inner.write(caller.clone(), lane, work).await?;
        if matches!(self.mode, 4..=6 | 8) {
            let mode = self.mode;
            self.inner
                .transaction(caller, Lane::Entities, move |u| {
                    if mode == 4 {
                        assert_eq!(
                            u.delete_finished_intents(
                                1000 + orch_core::store::intents::DONE_RETENTION_MS,
                                1000
                            )?,
                            1
                        );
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
        for mode in [1, 2, 3, 4, 5] {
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
    use orch_core::process::ExitOutcome;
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
        let fixture = Fixture::new("sqlite").await;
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
        for mode in [1, 2, 3] {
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
                    }),
                ) => {
                    assert_eq!(primary.to_string(), "exact lost commit receipt");
                    assert_eq!(settlement.to_string(), "unreadable fresh snapshot");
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
        let settled = self.settled.lock().unwrap().take();
        if let Some(settled) = settled {
            settled.send(()).unwrap();
            self.receipt.notified().await;
        }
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
            .await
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
