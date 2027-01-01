mod peer;
mod retention;

use std::{
    path::Path,
    sync::{Mutex, mpsc},
    time::Duration,
};

use async_trait::async_trait;
use orch_core::{
    process::{
        EnvInheritance, HeldChild, HeldEntry, HeldProcessManager, HeldSpawn, IdentifiedStop,
        NoopSpawnAdmission, ProcessIdentity, ProcessStart, SpawnAdmission, SpawnReservation,
        StdioMode,
    },
    store::{
        CommitEvidence, Principal, ReadSnapshot, Record, WriteWork,
        finish::{FinishOutcome, RunOnlyWrite},
        intents::{Intent, IntentPayload},
        leases::{ClaimOutcome, LEASE_MS, Lease, NewLease},
        retries::Retry,
    },
    test_support::{clock::FixedClock, process::FakeHeldProcessManager},
};
use orch_domain::{AgentStatus, RunStatus};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    container::finish_spool::port::FinishRecord,
    orchestrator::{
        claim_v2::ClaimRequest,
        lifecycle_v2::{
            assembly::recovery_fixture,
            evaluate_finish,
            finish::disposal_record_for,
            process_stop::{ReplayPage, replay_page},
            start::{
                HeldPublication, PrepareOutcome, StartError, StartRequest, commit_held_start,
                prepare_start,
            },
        },
    },
};

const TASK: &str = "tsk_cancel1";
const AGENT: &str = "agt_cancel1";
const RUN: &str = "run_cancel1";
const NOW: i64 = 1_000;
const PID: u32 = 1234;
const START: &str = "synthetic-start";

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
async fn a_waiting_cancel_replays_its_merge_conflict_and_a_new_key_cancels() {
    let fixture = Fixture::new(true).await;
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    let stored_warning = warning.clone();
    fixture
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            break_task(unit, TaskStatus::Review)?;
            let mut run = orch_core::test_support::make_run();
            run.id = RUN.into();
            run.task_id = TASK.into();
            run.agent_id = AGENT.into();
            run.status = RunStatus::Succeeded;
            run.finished_at = Some(iso_from_epoch_ms(NOW));
            run.error = Some(stored_warning);
            unit.create(Entity::Run(Box::new(run)))?;
            Ok(())
        })
        .await
        .expect("seed the settled run and review task");
    let view = fixture.view().await;
    let original_task = view
        .get(EntityKind::Task, TASK)
        .await
        .expect("read review task");
    let original_run = view
        .get(EntityKind::Run, RUN)
        .await
        .expect("read settled run");
    drop(view);

    let expected = Outcome::MergeConflict(format!("Task is review; {warning}"));
    let waiting = Order::from(request());
    waiting
        .seen
        .waiting_run
        .set(RUN.into())
        .expect("sample the in-flight run");
    // The original reply is discarded; the same key comes back without
    // any running worker to observe.
    assert_eq!(
        fixture.cancel.apply(waiting).await.expect("record refusal"),
        expected
    );
    let resent = Order::from(request());
    assert_eq!(
        fixture
            .cancel
            .answered(&resent)
            .await
            .expect("look up refusal"),
        Some(expected)
    );
    let view = fixture.view().await;
    assert_eq!(
        view.get(EntityKind::Task, TASK).await.expect("read task"),
        original_task
    );
    assert_eq!(
        view.get(EntityKind::Run, RUN).await.expect("read run"),
        original_run
    );
    drop(view);

    let revision = original_task.expect("task is present").revision;
    assert_eq!(
        fixture
            .cancel
            .apply(Request {
                revision,
                ..request()
            })
            .await
            .expect("check request body"),
        Outcome::KeyConflict
    );
    assert_eq!(
        fixture
            .cancel
            .apply(Request {
                revision,
                key: "synthetic-renewed-cancel".into(),
                ..request()
            })
            .await
            .expect("renew cancellation"),
        Outcome::Cancelled
    );
    let view = fixture.view().await;
    assert_eq!(
        view.get(EntityKind::Run, RUN)
            .await
            .expect("warning remains"),
        original_run
    );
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
    assert_eq!(
        view.get(EntityKind::Task, TASK).await.unwrap(),
        Some(prepared.task)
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

/// Everything a leased cancellation may write, and everything it must leave.
#[derive(Debug, Clone, PartialEq)]
struct State {
    task: Record,
    agent: Option<Record>,
    run: Option<Record>,
    retry: Option<Retry>,
    leases: Vec<Lease>,
    intents: Vec<Intent>,
}

impl Fixture {
    /// A claim as the start transaction commits it: a `preparing` run, its
    /// lease, the agent bound to the task and a pending `process.start`.
    async fn claimed(sqlite: bool) -> Self {
        let f = Self::new(sqlite).await;
        assert!(matches!(f.claim().await, Ok(PrepareOutcome::Prepared(_))));
        f
    }

    /// The claim after the start's second transaction recorded its process.
    async fn launched(sqlite: bool, start: Option<&'static str>) -> Self {
        let f = Self::claimed(sqlite).await;
        f.write(move |unit| {
            let row = unit.get(EntityKind::Run, RUN)?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run");
            };
            run.status = RunStatus::Running;
            run.pid = Some(PID);
            run.process_start = start.map(str::to_owned);
            unit.update(Entity::Run(run), row.revision)?;
            unit.finish_intent(1, NOW)?;
            Ok(())
        })
        .await;
        f
    }

    async fn write<F>(&self, work: F)
    where
        F: FnOnce(&mut dyn orch_core::store::UnitOfWork) -> orch_core::store::Result<()>
            + Send
            + 'static,
    {
        self.storage
            .transaction(caller(), Lane::Entities, work)
            .await
            .unwrap();
    }

    async fn state_of(&self, task: &str, agent: &str, run: &str) -> State {
        let view = self.view().await;
        State {
            task: view.get(EntityKind::Task, task).await.unwrap().unwrap(),
            agent: view.get(EntityKind::Agent, agent).await.unwrap(),
            run: view.get(EntityKind::Run, run).await.unwrap(),
            retry: view.read_retry(task).await.unwrap(),
            leases: view.read_leases().await.unwrap(),
            intents: view.read_pending_intents(0, 100).await.unwrap(),
        }
    }

    async fn state(&self) -> State {
        self.state_of(TASK, AGENT, RUN).await
    }

    /// A cancel of the task as it is stored now.
    async fn current(&self) -> Request {
        Request {
            revision: self.state().await.task.revision,
            ..request()
        }
    }

    async fn key(&self, request: &Request) -> KeyCheck {
        let scope = RequestScope::of(&caller(), &request.key).unwrap();
        let body = serde_json::to_vec(&(&request.task, request.revision)).unwrap();
        let hash = request_hash(&body);
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.check_request_key(&scope, OP, &hash, NOW)
            })
            .await
            .unwrap()
    }

    /// One R28 pass with `answers` for its identity-aware stops.
    async fn replay(&self, script: &Script) -> ReplayPage {
        replay_page(
            self.storage.as_ref(),
            &caller(),
            script,
            &FixedClock::at(NOW),
            0,
            100,
        )
        .await
        .unwrap()
    }
}

fn updated(mut record: Record, change: impl FnOnce(&mut Entity)) -> Record {
    change(&mut record.entity);
    record.revision = record.revision.next().unwrap();
    record
}

/// `before` as one leased cancellation leaves it, apart from its intents.
fn ended(mut before: State) -> State {
    let at = iso_from_epoch_ms(NOW);
    before.task = updated(before.task, |entity| {
        let Entity::Task(task) = entity else {
            panic!("expected task")
        };
        task.status = TaskStatus::Cancelled;
        task.updated_at = at.clone();
    });
    before.agent = before.agent.map(|agent| {
        updated(agent, |entity| {
            let Entity::Agent(agent) = entity else {
                panic!("expected agent")
            };
            agent.status = AgentStatus::Idle;
            agent.current_task = None;
        })
    });
    before.run = before.run.map(|run| {
        updated(run, |entity| {
            let Entity::Run(run) = entity else {
                panic!("expected run")
            };
            run.status = RunStatus::Cancelled;
            run.finished_at = Some(at.clone());
        })
    });
    before.retry = None;
    before.leases.clear();
    before
}

fn stop_intent(id: u64) -> Intent {
    Intent {
        id,
        payload: IntentPayload::ProcessStop { run: RUN.into() },
        created_at: NOW,
        done_at: None,
    }
}

/// Answers identity-aware stops from a script and records what was asked.
struct Script {
    answers: Mutex<Vec<orch_core::Result<IdentifiedStop>>>,
    calls: Mutex<Vec<ProcessIdentity>>,
}

impl Script {
    fn new(answers: impl IntoIterator<Item = orch_core::Result<IdentifiedStop>>) -> Self {
        Self {
            answers: Mutex::new(answers.into_iter().collect()),
            calls: Mutex::default(),
        }
    }

    /// Every scripted answer was used, each on the run's recorded identity.
    fn assert_calls(&self, count: usize) {
        assert!(self.answers.lock().unwrap().is_empty());
        let identity = ProcessIdentity {
            pid: PID,
            start: ProcessStart::from_recorded(START).unwrap(),
        };
        assert_eq!(*self.calls.lock().unwrap(), vec![identity; count]);
    }
}

#[async_trait]
impl HeldProcessManager for Script {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("a cancellation never launches")
    }

    fn observe(&self, _: u32) -> orch_core::Result<Option<ProcessStart>> {
        panic!("a stop goes through the identity-aware call")
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        _: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        self.calls.lock().unwrap().push(identity.clone());
        let mut answers = self.answers.lock().unwrap();
        assert!(!answers.is_empty(), "unexpected stop");
        answers.remove(0)
    }
}

#[tokio::test]
async fn cancel_ends_a_launched_run_and_records_one_stop_intent() {
    for sqlite in [true, false] {
        let f = Fixture::launched(sqlite, Some(START)).await;
        // Another task's execution must come through untouched.
        disposal_record_for(
            f.storage.as_ref(),
            "synthetic",
            "run_other",
            "tsk_other",
            "agt_other",
        )
        .await;
        let other = f.state_of("tsk_other", "agt_other", "run_other").await;
        // The claim consumed the seeded retry; a row left beside the lease
        // must go with it.
        f.write(|unit| {
            unit.put_retry(&Retry {
                task: TASK.into(),
                attempt: 2,
                due_at: 0,
                error: "synthetic retry".into(),
            })
        })
        .await;
        let before = f.state().await;
        assert!(before.retry.is_some() && before.intents.is_empty());
        let request = f.current().await;

        assert_eq!(
            f.cancel.apply(request.clone()).await.unwrap(),
            Outcome::Cancelled
        );

        let after = f.state().await;
        let mut expected = ended(before);
        expected.leases = other
            .leases
            .iter()
            .filter(|l| l.run != RUN)
            .cloned()
            .collect();
        expected.intents = vec![stop_intent(2)];
        assert_eq!(after, expected, "sqlite={sqlite}");
        let other_after = f.state_of("tsk_other", "agt_other", "run_other").await;
        assert_eq!(
            (other_after.task, other_after.agent, other_after.run),
            (other.task, other.agent, other.run)
        );

        assert_eq!(
            f.cancel.apply(request.clone()).await.unwrap(),
            Outcome::Replay
        );
        let later = f.current().await;
        assert_eq!(
            f.cancel
                .apply(Request {
                    revision: later.revision,
                    ..request
                })
                .await
                .unwrap(),
            Outcome::KeyConflict
        );
        assert_eq!(
            f.cancel
                .apply(Request {
                    key: "synthetic-cancel-2".into(),
                    ..later
                })
                .await
                .unwrap(),
            Outcome::NotCancellable
        );
        assert_eq!(f.state().await, after);
    }
}

#[tokio::test]
async fn cancel_of_a_preparing_run_records_no_stop_intent() {
    for sqlite in [true, false] {
        let f = Fixture::claimed(sqlite).await;
        let before = f.state().await;

        assert_eq!(
            f.cancel.apply(f.current().await).await.unwrap(),
            Outcome::Cancelled
        );

        // No process was recorded, so R28 could never complete a stop for it.
        // The pending start stays for recovery, which finishes it.
        assert_eq!(f.state().await, ended(before), "sqlite={sqlite}");
    }
}

#[tokio::test]
async fn a_held_child_of_a_cancelled_preparing_run_is_aborted_unreleased() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let Ok(PrepareOutcome::Prepared(mut prepared)) = f.claim().await else {
            panic!("expected a claim");
        };
        let process = Arc::new(FakeHeldProcessManager::new());
        let child = process
            .spawn_held(
                prepared.admission.take().unwrap(),
                HeldSpawn {
                    command: "synthetic-never-executed",
                    args: &[],
                    entry: HeldEntry::SharedRoot(Path::new("/synthetic")),
                    env: Default::default(),
                    stdin: StdioMode::Ignore,
                    inherit_env: EnvInheritance::WithoutSecrets,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            f.cancel.apply(f.current().await).await.unwrap(),
            Outcome::Cancelled
        );
        let cancelled = f.state().await;

        let started = commit_held_start(
            f.storage.as_ref(),
            caller(),
            *prepared,
            child,
            process.clone(),
            HeldPublication {
                branch: None,
                prompt: "synthetic".into(),
                workspace_display: "synthetic".into(),
                events: Vec::new(),
            },
            CancellationToken::new(),
        )
        .await;

        assert!(
            matches!(started, Err(StartError::AfterClaim(_))),
            "sqlite={sqlite}"
        );
        // Created, released, aborted, reaped.
        assert_eq!(process.counts(), (1, 0, 1, 1), "sqlite={sqlite}");
        assert_eq!(f.state().await, cancelled, "sqlite={sqlite}");
    }
}

#[tokio::test]
async fn an_expired_lease_still_names_the_run_that_is_cancelled() {
    for sqlite in [true, false] {
        let mut f = Fixture::launched(sqlite, Some(START)).await;
        f.cancel.clock = Arc::new(FixedClock::at(NOW + LEASE_MS + 1));
        assert!(f.state().await.leases[0].expires_at < NOW + LEASE_MS + 1);
        assert_eq!(
            f.cancel.apply(f.current().await).await.unwrap(),
            Outcome::Cancelled
        );
        assert!(f.state().await.leases.is_empty());
    }
}

/// Holds the real writer after the cancellation staged every write.
struct WriterCut {
    inner: Arc<dyn Storage>,
    staged: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Arc<Mutex<mpsc::Receiver<bool>>>,
}

#[async_trait]
impl Storage for WriterCut {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        assert_eq!(lane, Lane::Entities);
        let entered = self.staged.lock().unwrap().take().unwrap();
        let release = self.release.clone();
        self.inner
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    work(unit)?;
                    entered.send(()).unwrap();
                    match release
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(60))
                    {
                        Ok(true) => Ok(()),
                        Ok(false) => Err(StoreError::Unrepresentable),
                        Err(error) => panic!("writer cut was not released: {error}"),
                    }
                }),
            )
            .await
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        unreachable!("a cancel is a caller's write")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn leased_cancel_is_all_or_nothing_and_signals_nothing_before_commit() {
    for sqlite in [true, false] {
        let f = Fixture::launched(sqlite, Some(START)).await;
        let before = f.state().await;
        let request = f.current().await;

        for commit in [false, true] {
            let (entered, staged) = tokio::sync::oneshot::channel();
            let (release, decision) = mpsc::channel();
            let cut = WriterCut {
                inner: f.storage.clone(),
                staged: Mutex::new(Some(entered)),
                release: Arc::new(Mutex::new(decision)),
            };
            let observe = async {
                tokio::time::timeout(Duration::from_secs(60), staged)
                    .await
                    .expect("the cancel never staged a write")
                    .unwrap();
                assert_eq!(f.state().await, before);
                // The consumer finds nothing to stop before the commit.
                let none = Script::new([]);
                assert_eq!(f.replay(&none).await, ReplayPage::default());
                none.assert_calls(0);
                release.send(commit).unwrap();
            };
            let (outcome, ()) = tokio::join!(f.cancel.commit(&cut, request.clone()), observe);
            if commit {
                assert_eq!(outcome.unwrap(), Outcome::Cancelled);
            } else {
                assert!(matches!(outcome, Err(StoreError::Unrepresentable)));
                assert_eq!(f.state().await, before);
                assert_eq!(f.key(&request).await, KeyCheck::New);
            }
        }

        let script = Script::new([Ok(IdentifiedStop::Stopped)]);
        assert_eq!(f.replay(&script).await.finished, 1);
        script.assert_calls(1);
    }
}

#[tokio::test]
async fn sqlite_commit_rollback_keeps_the_lease_and_leaves_no_stop_intent() {
    let f = Fixture::launched(true, Some(START)).await;
    let before = f.state().await;
    let request = f.current().await;
    recovery_fixture::roll_back_next_commit(f.fault.as_ref().unwrap());
    assert!(f.cancel.apply(request.clone()).await.is_err());
    assert_eq!(f.state().await, before);
    assert_eq!(f.cancel.apply(request).await.unwrap(), Outcome::Cancelled);
    let mut expected = ended(before);
    expected.intents = vec![stop_intent(2)];
    assert_eq!(f.state().await, expected);
}

#[tokio::test]
async fn stop_intent_is_repeated_until_the_process_is_gone() {
    for sqlite in [true, false] {
        let f = Fixture::launched(sqlite, Some(START)).await;
        f.cancel.apply(f.current().await).await.unwrap();

        let script = Script::new([
            Err(orch_core::Error::other("synthetic refusal")),
            Ok(IdentifiedStop::NotRunning),
        ]);
        assert_eq!(f.replay(&script).await.retained, 1);
        assert_eq!(f.state().await.intents, vec![stop_intent(2)]);
        assert_eq!(f.replay(&script).await.finished, 1);
        assert!(f.state().await.intents.is_empty());
        script.assert_calls(2);
    }
}

#[tokio::test]
async fn a_pid_without_a_start_identity_is_recorded_and_completes_unsignalled() {
    for sqlite in [true, false] {
        let f = Fixture::launched(sqlite, None).await;
        f.cancel.apply(f.current().await).await.unwrap();
        assert_eq!(f.state().await.intents, vec![stop_intent(2)]);

        let none = Script::new([]);
        assert_eq!(f.replay(&none).await.finished, 1);
        none.assert_calls(0);
    }
}

/// A pending removal that no ticket owns is kept for the report (E451), and the
/// cancellation asks for no removal of its own.
#[tokio::test]
async fn a_pending_workspace_removal_is_kept_beside_a_leased_cancel() {
    for sqlite in [true, false] {
        let f = Fixture::launched(sqlite, Some(START)).await;
        f.write(|unit| {
            unit.add_intent(&IntentPayload::WorkspaceRemove { task: TASK.into() }, 0)?;
            Ok(())
        })
        .await;
        let leftover = f.state().await.intents;
        assert_eq!(leftover.len(), 1);

        assert_eq!(
            f.cancel.apply(f.current().await).await.unwrap(),
            Outcome::Cancelled
        );
        assert_eq!(
            f.state().await.intents,
            vec![leftover[0].clone(), stop_intent(3)]
        );

        let script = Script::new([Ok(IdentifiedStop::Stopped)]);
        f.replay(&script).await;
        script.assert_calls(1);
        assert_eq!(f.state().await.intents, leftover);
    }
}

/// Stored rows that do not describe one execution of this task.
#[derive(Debug, Clone, Copy)]
enum Broken {
    RunAbsent,
    RunFinished,
    RunOfAnotherTask,
    RunOfAnotherAgent,
    RunningWithoutPid,
    AgentAbsent,
    AgentOnNoTask,
    AgentOnAnotherTask,
    TaskRetrying,
    TaskInReview,
}

fn break_run(
    unit: &mut dyn orch_core::store::UnitOfWork,
    change: impl FnOnce(&mut orch_domain::Run),
) -> orch_core::store::Result<()> {
    let row = unit.get(EntityKind::Run, RUN)?.unwrap();
    let Entity::Run(mut run) = row.entity else {
        panic!("expected run");
    };
    change(&mut run);
    unit.update(Entity::Run(run), row.revision)?;
    Ok(())
}

/// A store keeps a run's owners once written, so a disagreeing run can only be
/// another row under the leased run's id.
fn replace_run(
    unit: &mut dyn orch_core::store::UnitOfWork,
    change: impl FnOnce(&mut orch_domain::Run),
) -> orch_core::store::Result<()> {
    let row = unit.get(EntityKind::Run, RUN)?.unwrap();
    let Entity::Run(mut run) = row.entity else {
        panic!("expected run");
    };
    change(&mut run);
    unit.delete(EntityKind::Run, RUN, row.revision)?;
    unit.create(Entity::Run(run))?;
    Ok(())
}

fn break_task(
    unit: &mut dyn orch_core::store::UnitOfWork,
    status: TaskStatus,
) -> orch_core::store::Result<()> {
    let row = unit.get(EntityKind::Task, TASK)?.unwrap();
    let Entity::Task(mut task) = row.entity else {
        panic!("expected task");
    };
    task.status = status;
    unit.update(Entity::Task(task), row.revision)?;
    Ok(())
}

fn break_agent(
    unit: &mut dyn orch_core::store::UnitOfWork,
    current_task: Option<&str>,
) -> orch_core::store::Result<()> {
    let row = unit.get(EntityKind::Agent, AGENT)?.unwrap();
    let Entity::Agent(mut agent) = row.entity else {
        panic!("expected agent");
    };
    agent.current_task = current_task.map(str::to_owned);
    unit.update(Entity::Agent(agent), row.revision)?;
    Ok(())
}

#[tokio::test]
async fn cancel_refuses_custody_that_does_not_describe_one_execution() {
    use Broken::*;
    for broken in [
        RunAbsent,
        RunFinished,
        RunOfAnotherTask,
        RunOfAnotherAgent,
        RunningWithoutPid,
        AgentAbsent,
        AgentOnNoTask,
        AgentOnAnotherTask,
        TaskRetrying,
        TaskInReview,
    ] {
        for sqlite in [true, false] {
            let f = Fixture::launched(sqlite, Some(START)).await;
            f.storage
                .transaction(caller(), Lane::Entities, move |unit| match broken {
                    RunAbsent => {
                        let row = unit.get(EntityKind::Run, RUN)?.unwrap();
                        unit.delete(EntityKind::Run, RUN, row.revision)
                    }
                    RunFinished => break_run(unit, |run| run.status = RunStatus::Succeeded),
                    RunOfAnotherTask => {
                        replace_run(unit, |run| run.task_id = "tsk_elsewhere".into())
                    }
                    RunOfAnotherAgent => {
                        replace_run(unit, |run| run.agent_id = "agt_elsewhere".into())
                    }
                    RunningWithoutPid => break_run(unit, |run| {
                        run.pid = None;
                        run.process_start = None;
                    }),
                    AgentAbsent => {
                        let row = unit.get(EntityKind::Agent, AGENT)?.unwrap();
                        unit.delete(EntityKind::Agent, AGENT, row.revision)
                    }
                    AgentOnNoTask => break_agent(unit, None),
                    AgentOnAnotherTask => break_agent(unit, Some("tsk_elsewhere")),
                    TaskRetrying => break_task(unit, TaskStatus::Retrying),
                    TaskInReview => break_task(unit, TaskStatus::Review),
                })
                .await
                .unwrap_or_else(|e| panic!("{broken:?} sqlite={sqlite}: {e}"));
            let before = f.state().await;
            let request = f.current().await;

            assert_eq!(
                f.cancel.apply(request.clone()).await.unwrap(),
                Outcome::ActiveExecution,
                "{broken:?} sqlite={sqlite}"
            );
            assert_eq!(f.state().await, before, "{broken:?} sqlite={sqlite}");
            assert_eq!(f.key(&request).await, KeyCheck::New);
        }
    }
}

#[tokio::test]
async fn a_stale_revision_leaves_the_newer_claim_and_its_lease() {
    for sqlite in [true, false] {
        let f = Fixture::launched(sqlite, Some(START)).await;
        let before = f.state().await;
        // The revision a caller read before this claim.
        assert!(matches!(
            f.cancel.apply(request()).await,
            Err(StoreError::StaleRevision {
                kind: EntityKind::Task,
                ..
            })
        ));
        assert_eq!(f.state().await, before);
        assert_eq!(f.key(&request()).await, KeyCheck::New);
    }
}

#[tokio::test]
async fn stale_restart_session_cannot_cancel_a_leased_task() {
    for sqlite in [true, false] {
        let mut f = Fixture::launched(sqlite, Some(START)).await;
        let before = f.state().await;
        let request = f.current().await;
        Arc::get_mut(&mut f.cancel.authority)
            .unwrap()
            .session
            .sequence += 1;
        assert!(matches!(
            f.cancel.apply(request).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(f.state().await, before);
    }
}

const FINISH_TASK: &str = "tsk_finish1";
const FINISH_AGENT: &str = "agt_finish1";
const FINISH_RUN: &str = "run_finish1";

/// A running execution with its supervisor's finish record.
async fn finishing(sqlite: bool) -> (Fixture, FinishRecord, Request) {
    let f = Fixture::new(sqlite).await;
    let record = disposal_record_for(
        f.storage.as_ref(),
        "synthetic",
        FINISH_RUN,
        FINISH_TASK,
        FINISH_AGENT,
    )
    .await;
    f.write(|unit| {
        let row = unit.get(EntityKind::Run, FINISH_RUN)?.unwrap();
        let Entity::Run(mut run) = row.entity else {
            panic!("expected run");
        };
        run.pid = Some(PID);
        run.process_start = Some(START.into());
        unit.update(Entity::Run(run), row.revision)?;
        Ok(())
    })
    .await;
    let request = Request {
        task: FINISH_TASK.into(),
        revision: f.finish_state().await.task.revision,
        key: "synthetic-cancel-finish".into(),
    };
    (f, record, request)
}

impl Fixture {
    async fn finish_state(&self) -> State {
        self.state_of(FINISH_TASK, FINISH_AGENT, FINISH_RUN).await
    }

    async fn finish(&self, record: FinishRecord) -> Result<FinishOutcome, StoreError> {
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let finish = evaluate_finish(unit, &record)?;
                unit.finish_run(&finish, record.policy.now_ms)
            })
            .await
    }
}

#[tokio::test]
async fn a_finish_after_the_cancel_records_usage_and_changes_nothing_else() {
    for sqlite in [true, false] {
        let (f, record, request) = finishing(sqlite).await;
        assert_eq!(f.cancel.apply(request).await.unwrap(), Outcome::Cancelled);
        let cancelled = f.finish_state().await;

        assert!(matches!(
            f.finish(record).await,
            Ok(FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Usage,
                ..
            })
        ));

        let after = f.finish_state().await;
        assert_eq!(after.task, cancelled.task);
        assert_eq!(after.agent, cancelled.agent);
        assert_eq!(after.retry, None);
        assert!(after.leases.is_empty());
        assert_eq!(after.intents, cancelled.intents);
        assert!(matches!(
            after.run.map(|row| row.entity),
            Some(Entity::Run(run)) if run.status == RunStatus::Cancelled && run.error.is_none()
        ));
    }
}

#[tokio::test]
async fn a_cancel_after_the_finish_is_stale_and_keeps_the_outcome() {
    for sqlite in [true, false] {
        let (f, record, request) = finishing(sqlite).await;
        assert!(matches!(
            f.finish(record).await,
            Ok(FinishOutcome::Finished(_))
        ));
        let finished = f.finish_state().await;

        assert!(matches!(
            f.cancel.apply(request.clone()).await,
            Err(StoreError::StaleRevision { .. })
        ));
        assert_eq!(f.finish_state().await, finished);
        assert_eq!(f.key(&request).await, KeyCheck::New);
    }
}

/// SQLite answers `overloaded` to a write it did not admit, which wrote
/// nothing. Such a contest proves no order, so a fresh one takes its place.
fn refused<T>(answer: &Result<T, StoreError>) -> bool {
    matches!(answer, Err(StoreError::Backend(cause)) if cause.to_string() == "overloaded")
}

/// True when both sides answered and one of them won the execution.
async fn contest(sqlite: bool, cancel_first: bool) -> bool {
    let (f, record, request) = finishing(sqlite).await;
    let (cancel, finish) = if cancel_first {
        tokio::join!(f.cancel.apply(request), f.finish(record))
    } else {
        let (finish, cancel) = tokio::join!(f.finish(record), f.cancel.apply(request));
        (cancel, finish)
    };
    if refused(&cancel) || refused(&finish) {
        assert!(sqlite, "only SQLite refuses admission");
        return false;
    }
    let state = f.finish_state().await;
    assert!(state.leases.is_empty());
    let Entity::Task(task) = &state.task.entity else {
        panic!("expected task")
    };
    match (cancel, finish) {
        (Ok(Outcome::Cancelled), Ok(FinishOutcome::RunOnly { .. })) => {
            assert_eq!(task.status, TaskStatus::Cancelled);
            assert!(state.retry.is_none());
            assert_eq!(state.intents.len(), 1);
        }
        (Err(StoreError::StaleRevision { .. }), Ok(FinishOutcome::Finished(_))) => {
            assert_eq!(task.status, TaskStatus::Retrying);
            assert!(state.retry.is_some() && state.intents.is_empty());
        }
        other => panic!("expected a single winner: {other:?}"),
    }
    true
}

#[tokio::test]
async fn finish_and_cancel_of_one_execution_have_one_winner() {
    for sqlite in [true, false] {
        for cancel_first in [true, false] {
            let mut answered = false;
            for _ in 0..20 {
                answered = contest(sqlite, cancel_first).await;
                if answered {
                    break;
                }
            }
            assert!(answered, "every contest was refused admission");
        }
    }
}

/// #1591: a run that may be merging can only be ended by its finish or by a
/// closure. A cancel finds it active and writes nothing.
#[tokio::test]
async fn a_running_run_with_the_merge_warning_refuses_a_cancel() {
    for sqlite in [true, false] {
        let f = Fixture::launched(sqlite, Some(START)).await;
        f.storage
            .transaction(caller(), Lane::Entities, |unit| {
                break_run(unit, |run| {
                    run.error = Some(format!(
                        "{}branch synthetic",
                        orch_domain::Run::MERGE_STARTED_PREFIX
                    ));
                })
            })
            .await
            .unwrap();
        let before = f.state().await;
        let request = f.current().await;
        assert_eq!(
            f.cancel.apply(request.clone()).await.unwrap(),
            Outcome::ActiveExecution,
            "sqlite={sqlite}"
        );
        assert_eq!(f.state().await, before, "sqlite={sqlite}");
        assert_eq!(f.key(&request).await, KeyCheck::New);
        // R38's pause reads the same execution, and agent stop refuses it.
        f.storage
            .transaction(caller(), Lane::Entities, |unit| {
                let lease = unit.get_lease(TASK)?.expect("the lease");
                let records = [
                    unit.get(EntityKind::Task, &lease.task)?,
                    unit.get(EntityKind::Run, &lease.run)?,
                    unit.get(EntityKind::Agent, &lease.agent)?,
                ];
                assert!(Execution::of(unit, lease.clone())?.is_none(), "pause");
                let refused = StopExecution::validate(&lease, records)
                    .err()
                    .expect("agent stop");
                assert_eq!(refused.to_string(), agent_stop_unverified().to_string());
                Ok(())
            })
            .await
            .unwrap();
    }
}

/// The stored refusal lasts as long as every request key. Afterwards the same
/// key is a new request, and it cancels the task out of review.
#[tokio::test]
async fn a_stored_merge_refusal_expires_with_its_request_key() {
    use orch_core::store::request_keys::KEY_TTL_MS;

    for sqlite in [true, false] {
        let mut fixture = Fixture::new(sqlite).await;
        let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
        let stored_warning = warning.clone();
        fixture
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                break_task(unit, TaskStatus::Review)?;
                let mut run = orch_core::test_support::make_run();
                run.id = RUN.into();
                run.task_id = TASK.into();
                run.agent_id = AGENT.into();
                run.status = RunStatus::Succeeded;
                run.finished_at = Some(iso_from_epoch_ms(NOW));
                run.error = Some(stored_warning);
                unit.create(Entity::Run(Box::new(run)))?;
                Ok(())
            })
            .await
            .expect("seed the settled run and review task");
        let revision = fixture
            .view()
            .await
            .get(EntityKind::Task, TASK)
            .await
            .expect("read review task")
            .expect("task is present")
            .revision;
        let same = || Request {
            revision,
            ..request()
        };
        let expected = Outcome::MergeConflict(format!("Task is review; {warning}"));
        let waiting = Order::from(same());
        waiting
            .seen
            .waiting_run
            .set(RUN.into())
            .expect("sample the in-flight run");
        assert_eq!(
            fixture.cancel.apply(waiting).await.expect("record refusal"),
            expected,
            "sqlite={sqlite}"
        );

        fixture.cancel.clock = Arc::new(FixedClock::at(NOW + KEY_TTL_MS - 1));
        assert_eq!(
            fixture.cancel.apply(same()).await.expect("still stored"),
            expected,
            "sqlite={sqlite}"
        );
        fixture.cancel.clock = Arc::new(FixedClock::at(NOW + KEY_TTL_MS));
        assert_eq!(
            fixture.cancel.apply(same()).await.expect("expired"),
            Outcome::Cancelled,
            "sqlite={sqlite}"
        );
    }
}
