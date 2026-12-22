use super::*;
use crate::orchestrator::{
    claim_v2::ClaimRequest,
    lifecycle_v2::{
        assembly::recovery_fixture,
        start::{PrepareOutcome, StartError, StartRequest, prepare_start},
    },
};
use orch_core::{
    process::{NoopSpawnAdmission, SpawnAdmission},
    store::{
        Principal, Storage,
        leases::{ClaimOutcome, LEASE_MS, Lease, NewLease},
        retries::Retry,
    },
    test_support::clock::FixedClock,
};
use tokio_util::sync::CancellationToken;

const TASK: &str = "tsk_cancel1";
const AGENT: &str = "agt_cancel1";
const RUN: &str = "run_cancel1";
const NOW: i64 = 1_000;

struct Fixture {
    cancel: Transaction,
    storage: Arc<dyn Storage>,
    fault: Option<recovery_fixture::CommitControl>,
    _root: tempfile::TempDir,
}

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

fn request() -> Request {
    Request {
        task: TASK.into(),
        revision: Revision::ONE,
        key: "synthetic-cancel-1".into(),
    }
}

impl Fixture {
    async fn new(sqlite: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let data = recovery_fixture::data(&root.path().join("data"));
        let (authority, fault) = if sqlite {
            let (storage, fault) = recovery_fixture::sqlite(&data);
            (
                Authority::begin(storage, caller()).await.unwrap(),
                Some(fault),
            )
        } else {
            (recovery_fixture::file(&data, caller()).await, None)
        };
        let storage = authority.storage(&caller()).unwrap();
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let at = iso_from_epoch_ms(0);
                let task = serde_json::from_value(serde_json::json!({
                    "id": TASK, "title": "synthetic", "description": "", "status": "retrying",
                    "priority": 2, "labels": [], "depends_on": [], "created_at": at,
                    "updated_at": at, "attempts": 1, "max_attempts": 3
                }))
                .unwrap();
                unit.create(Entity::Task(Box::new(task)))?;
                let agent = serde_json::from_value(serde_json::json!({
                    "id": AGENT, "name": "synthetic", "adapter": "shell", "status": "idle",
                    "config": {}, "stats": {"tasks_completed": 0, "tasks_failed": 0,
                        "total_runs": 0, "total_runtime_ms": 0}
                }))
                .unwrap();
                unit.create(Entity::Agent(Box::new(agent)))?;
                unit.put_retry(&Retry {
                    task: TASK.into(),
                    attempt: 2,
                    due_at: 0,
                    error: "synthetic retry".into(),
                })?;
                Ok(())
            })
            .await
            .unwrap();
        Self {
            cancel: Transaction::new(Arc::new(authority), caller(), Arc::new(FixedClock::at(NOW))),
            storage,
            fault,
            _root: root,
        }
    }

    async fn view(&self) -> Box<dyn orch_core::store::ReadSnapshot> {
        self.storage.read(caller()).await.unwrap()
    }

    async fn claim(&self) -> Result<PrepareOutcome, StartError> {
        prepare_start(
            self.storage.as_ref(),
            caller(),
            StartRequest {
                selection: ClaimRequest {
                    task_id: TASK.into(),
                    task_revision: Revision::ONE,
                    agent_id: AGENT.into(),
                    agent_revision: Revision::ONE,
                    run_id: RUN.into(),
                    now_ms: NOW,
                },
                explicit: false,
                run_cap: None,
                key: "synthetic-start-1".into(),
                request_sha256: "a".repeat(64),
            },
            NoopSpawnAdmission.reserve().await,
            CancellationToken::new(),
        )
        .await
    }
}

async fn assert_cancelled(f: &Fixture) {
    let view = f.view().await;
    let row = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
    assert_eq!(row.revision, Revision::ONE.next().unwrap());
    let Entity::Task(task) = row.entity else {
        panic!("expected task")
    };
    assert_eq!(task.status, TaskStatus::Cancelled);
    assert_eq!(task.updated_at, iso_from_epoch_ms(NOW));
    assert_eq!(task.attempts, 1);
    assert!(view.read_retry(TASK).await.unwrap().is_none());
    assert!(view.read_leases().await.unwrap().is_empty());
    assert!(view.get(EntityKind::Run, RUN).await.unwrap().is_none());
    assert!(view.read_pending_intents(0, 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn cancel_clears_retry_and_keyed_repeat_does_not_write_again() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let req = request();
        assert_eq!(
            f.cancel.apply(req.clone()).await.unwrap(),
            Outcome::Cancelled
        );
        assert_cancelled(&f).await;
        assert_eq!(f.cancel.apply(req.clone()).await.unwrap(), Outcome::Replay);
        let revision = req.revision.next().unwrap();
        assert_eq!(
            f.cancel
                .apply(Request {
                    revision,
                    ..req.clone()
                })
                .await
                .unwrap(),
            Outcome::KeyConflict
        );
        assert_eq!(
            f.cancel
                .apply(Request {
                    revision,
                    key: "synthetic-cancel-2".into(),
                    ..req
                })
                .await
                .unwrap(),
            Outcome::NotCancellable
        );
        assert_cancelled(&f).await;
    }
}

#[tokio::test]
async fn sqlite_commit_rollback_keeps_task_retry_and_key_unspent() {
    let f = Fixture::new(true).await;
    let view = f.view().await;
    let task = view.get(EntityKind::Task, TASK).await.unwrap();
    let retry = view.read_retry(TASK).await.unwrap();
    drop(view);
    recovery_fixture::roll_back_next_commit(f.fault.as_ref().unwrap());
    assert!(f.cancel.apply(request()).await.is_err());
    let view = f.view().await;
    assert_eq!(view.get(EntityKind::Task, TASK).await.unwrap(), task);
    assert_eq!(view.read_retry(TASK).await.unwrap(), retry);
    drop(view);
    assert_eq!(f.cancel.apply(request()).await.unwrap(), Outcome::Cancelled);
    assert_cancelled(&f).await;
}

#[tokio::test]
async fn claim_and_cancel_of_the_same_revision_have_one_winner() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let (cancel, claim) = tokio::join!(f.cancel.apply(request()), f.claim());
        match (cancel, claim) {
            (Ok(Outcome::Cancelled), Err(StartError::Store(StoreError::StaleRevision { .. }))) => {
                assert_cancelled(&f).await;
            }
            (Err(StoreError::StaleRevision { .. }), Ok(PrepareOutcome::Prepared(prepared))) => {
                assert_claim_preserved(&f, *prepared).await;
            }
            _ => panic!("expected a single winner"),
        }
    }
}

async fn assert_claim_preserved(f: &Fixture, prepared: super::super::start::PreparedStart) {
    let view = f.view().await;
    let before = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
    drop(view);
    assert_eq!(
        f.cancel
            .apply(Request {
                revision: before.revision,
                ..request()
            })
            .await
            .unwrap(),
        Outcome::ActiveExecution
    );
    let view = f.view().await;
    assert_eq!(
        view.get(EntityKind::Task, TASK).await.unwrap(),
        Some(before)
    );
    assert_eq!(
        view.get(EntityKind::Run, RUN).await.unwrap(),
        Some(prepared.run)
    );
    assert_eq!(view.read_leases().await.unwrap(), vec![prepared.lease]);
    assert_eq!(
        view.read_pending_intents(0, 10).await.unwrap(),
        vec![prepared.intent]
    );
}

#[tokio::test]
async fn fresh_cancel_refuses_the_lease_after_claim_commits() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let Ok(PrepareOutcome::Prepared(prepared)) = f.claim().await else {
            panic!("expected a claim");
        };
        assert_claim_preserved(&f, *prepared).await;
    }
}

async fn assert_refusal_preserves_custody(f: &Fixture, leases: &[Lease]) {
    let before = f.view().await;
    let task = before.get(EntityKind::Task, TASK).await.unwrap().unwrap();
    let retry = before
        .read_retry(TASK)
        .await
        .unwrap()
        .expect("seeded retry");
    assert_eq!(before.read_leases().await.unwrap(), leases);
    drop(before);

    let request = Request {
        revision: task.revision,
        ..request()
    };
    assert_eq!(
        f.cancel.apply(request.clone()).await.unwrap(),
        Outcome::ActiveExecution
    );

    let after = f.view().await;
    assert_eq!(after.get(EntityKind::Task, TASK).await.unwrap(), Some(task));
    assert_eq!(after.read_retry(TASK).await.unwrap(), Some(retry));
    assert_eq!(after.read_leases().await.unwrap(), leases);
    assert!(after.get(EntityKind::Run, RUN).await.unwrap().is_none());
    assert!(after.read_pending_intents(0, 10).await.unwrap().is_empty());
    drop(after);

    let scope = RequestScope::of(&caller(), &request.key).unwrap();
    let body = serde_json::to_vec(&(&request.task, request.revision)).unwrap();
    let hash = request_hash(&body);
    assert_eq!(
        f.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.check_request_key(&scope, OP, &hash, NOW)
            })
            .await
            .unwrap(),
        KeyCheck::New
    );
}

async fn seed_residual_lease(f: &Fixture, claimed_at: i64) -> Lease {
    f.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            // Standalone custody leaves the task in its cancellable Retrying state.
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: RUN.into(),
                },
                claimed_at,
            )?
            else {
                panic!("expected an unoccupied synthetic lease");
            };
            Ok(lease)
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn cancel_refuses_active_lease_on_retrying_task() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let lease = seed_residual_lease(&f, NOW).await;
        assert!(lease.expires_at > NOW);
        assert_refusal_preserves_custody(&f, &[lease]).await;
    }
}

#[tokio::test]
async fn cancel_refuses_expired_lease_on_retrying_task() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let lease = seed_residual_lease(&f, NOW - LEASE_MS - 1).await;
        assert!(lease.expires_at < NOW);
        assert_refusal_preserves_custody(&f, &[lease]).await;
    }
}

#[tokio::test]
async fn cancel_refuses_in_progress_task_without_a_lease() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        f.storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Task, TASK)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected task");
                };
                task.status = TaskStatus::InProgress;
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        assert_refusal_preserves_custody(&f, &[]).await;
    }
}

#[tokio::test]
async fn stale_restart_session_cannot_cancel() {
    for sqlite in [true, false] {
        let mut f = Fixture::new(sqlite).await;
        // Simulate a stale request owner without opening a second daemon on
        // the same directory or mutating the authoritative restart head.
        Arc::get_mut(&mut f.cancel.authority)
            .unwrap()
            .session
            .sequence += 1;
        assert!(matches!(
            f.cancel.apply(request()).await,
            Err(StoreError::StaleEpoch)
        ));
        let view = f.view().await;
        assert_eq!(
            view.get(EntityKind::Task, TASK)
                .await
                .unwrap()
                .unwrap()
                .revision,
            Revision::ONE
        );
        assert!(view.read_retry(TASK).await.unwrap().is_some());
    }
}
