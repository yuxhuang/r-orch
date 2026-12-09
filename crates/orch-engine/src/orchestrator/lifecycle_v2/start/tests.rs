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
    for kind in ["memory", "file", "sqlite"] {
        for (status, attempts, row, explicit) in [
            (TaskStatus::Retrying, 1, false, false),
            (TaskStatus::Retrying, 1, true, true),
            (TaskStatus::Failed, 3, true, true),
            (TaskStatus::Retrying, 3, true, true),
        ] {
            let fixture = Fixture::new(kind).await;
            seed(fixture.storage.as_ref(), status, attempts, row).await;
            let before = state(fixture.storage.as_ref()).await;
            let mut req = request();
            req.explicit = explicit;
            match prepare(fixture.storage.as_ref(), req).await {
                PrepareOutcome::Prepared(prepared) => {
                    assert!(attempts < 3 || status == TaskStatus::Failed);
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
        assert!(matches!(
            prepare_start(
                fixture.storage.as_ref(),
                caller(),
                req,
                NoopSpawnAdmission.reserve().await,
                CancellationToken::new()
            )
            .await,
            Err(StartError::Store(StoreError::InvalidRequestKey(_)))
        ));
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
        self.inner.write(caller, lane, work).await?;
        Err(StoreError::Backend(orch_core::Error::other(
            "exact lost commit receipt",
        )))
    }
}

#[tokio::test]
async fn lost_receipt_releases_only_after_exact_fresh_snapshot_and_never_retries() {
    for kind in ["memory", "file", "sqlite"] {
        for mode in [1, 2, 3] {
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
                assert!(
                    matches!(result,Err(StartError::Store(StoreError::Backend(ref e))) if e.to_string()==if mode==2 {"exact rolled back commit"} else {"exact lost commit receipt"})
                );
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
                    prompt: "prompt".into(),
                    workspace_display: "display".into(),
                    events: events(),
                },
                token,
            )
            .await;
            assert!(result.is_err());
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
