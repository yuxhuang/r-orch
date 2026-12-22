use std::{
    sync::{Mutex, mpsc},
    time::Duration,
};

use async_trait::async_trait;
use orch_core::{
    process::{NoopSpawnAdmission, SpawnAdmission},
    store::{
        CommitEvidence, Principal, ReadSnapshot, Record, WriteWork,
        intents::Intent,
        leases::{ClaimOutcome, LEASE_MS, Lease, NewLease},
        retries::Retry,
    },
    test_support::clock::FixedClock,
};
use orch_domain::{AUTONOMOUS_LABEL, AWAITING_APPROVAL_LABEL};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::orchestrator::{
    claim_v2::{ClaimRequest, Refusal},
    lifecycle_v2::{
        assembly::recovery_fixture,
        start::{PrepareOutcome, StartError, StartRequest, prepare_start},
    },
};

const NOW: i64 = 10 * LEASE_MS;
const GOAL: &str = "gol_pausing";
const AGENT: &str = "agt_assigned";
/// More rows in each selected status than the default page holds.
const ACROSS_PAGES: usize = 101;

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

fn goal(id: &str, status: &str, assignee: Option<&str>) -> Entity {
    let at = iso_from_epoch_ms(0);
    Entity::Goal(Box::new(
        serde_json::from_value(serde_json::json!({
            "id": id, "title": "synthetic", "description": "", "status": status,
            "assignee": assignee, "created_at": at
        }))
        .unwrap(),
    ))
}

fn task(id: &str, status: &str, goal: Option<&str>, assignee: &str, labels: &[&str]) -> Entity {
    let at = iso_from_epoch_ms(0);
    Entity::Task(Box::new(
        serde_json::from_value(serde_json::json!({
            "id": id, "title": "synthetic", "description": "", "status": status,
            "priority": 2, "assignee": assignee, "goalId": goal,
            "labels": labels, "depends_on": [], "created_at": at, "updated_at": at,
            "attempts": 1, "max_attempts": 3
        }))
        .unwrap(),
    ))
}

fn pending(id: &str, status: &str) -> Entity {
    task(id, status, Some(GOAL), AGENT, &[AUTONOMOUS_LABEL])
}

fn agent(id: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(serde_json::json!({
            "id": id, "name": id, "adapter": "shell", "status": "idle", "autonomous": true,
            "config": {}, "stats": {"tasks_completed": 0, "tasks_failed": 0,
                "total_runs": 0, "total_runtime_ms": 0}
        }))
        .unwrap(),
    ))
}

fn retry(task: &str) -> Retry {
    Retry {
        task: task.into(),
        attempt: 1,
        due_at: 0,
        error: "synthetic retry".into(),
    }
}

fn request(revision: Revision) -> Request {
    Request {
        goal: GOAL.into(),
        revision,
        key: "synthetic-pause-1".into(),
    }
}

struct Fixture {
    pause: Transaction,
    storage: Arc<dyn Storage>,
    fault: Option<recovery_fixture::CommitControl>,
    _root: tempfile::TempDir,
}

/// Every row a pause could touch, so one equality covers the second task and
/// its retry as much as the first.
#[derive(Debug, PartialEq)]
struct State {
    goals: Vec<Record>,
    tasks: Vec<Record>,
    agents: Vec<Record>,
    runs: Vec<Record>,
    retries: Vec<Retry>,
    leases: Vec<Lease>,
    intents: Vec<Intent>,
}

impl State {
    fn task(&self, id: &str) -> &orch_domain::Task {
        self.tasks
            .iter()
            .find_map(|row| match &row.entity {
                Entity::Task(task) if task.id == id => Some(task.as_ref()),
                _ => None,
            })
            .unwrap()
    }

    fn goal(&self, id: &str) -> &orch_domain::Goal {
        self.goals
            .iter()
            .find_map(|row| match &row.entity {
                Entity::Goal(goal) if goal.id == id => Some(goal.as_ref()),
                _ => None,
            })
            .unwrap()
    }

    fn autonomous(&self, id: &str) -> Option<bool> {
        self.agents
            .iter()
            .find_map(|row| match &row.entity {
                Entity::Agent(agent) if agent.id == id => Some(agent.autonomous),
                _ => None,
            })
            .unwrap()
    }
}

async fn all(view: &dyn ReadSnapshot, filter: Filter) -> Vec<Record> {
    let mut page = PageRequest::default();
    let mut rows = Vec::new();
    loop {
        let next = view.list(&filter, &page).await.unwrap();
        rows.extend(next.items);
        match next.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return rows,
        }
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
        Self {
            pause: Transaction::new(Arc::new(authority), caller(), Arc::new(FixedClock::at(NOW))),
            storage,
            fault,
            _root: root,
        }
    }

    async fn write<F>(&self, work: F)
    where
        F: FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
    {
        self.storage
            .transaction(caller(), Lane::Entities, work)
            .await
            .unwrap();
    }

    /// The goal, its assignee and one dispatchable autonomous task of each
    /// selected status, the retrying one with its retry row.
    async fn seed(&self) {
        self.write(|unit| {
            unit.create(agent(AGENT))?;
            unit.create(goal(GOAL, "active", Some(AGENT)))?;
            unit.create(pending("tsk_todo", "todo"))?;
            unit.create(pending("tsk_retrying", "retrying"))?;
            unit.put_retry(&retry("tsk_retrying"))
        })
        .await;
    }

    async fn state(&self) -> State {
        let view = self.storage.read(caller()).await.unwrap();
        let view = view.as_ref();
        let tasks = all(
            view,
            Filter::Tasks {
                status: None,
                goal: None,
            },
        )
        .await;
        let mut retries = Vec::new();
        for row in &tasks {
            let Entity::Task(task) = &row.entity else {
                panic!("expected task")
            };
            retries.extend(view.read_retry(&task.id).await.unwrap());
        }
        State {
            goals: all(view, Filter::Goals { status: None }).await,
            agents: all(view, Filter::Agents).await,
            runs: all(
                view,
                Filter::Runs {
                    task: None,
                    agent: None,
                },
            )
            .await,
            leases: view.read_leases().await.unwrap(),
            intents: view.read_pending_intents(0, 1000).await.unwrap(),
            tasks,
            retries,
        }
    }

    async fn record(&self, kind: EntityKind, id: &str) -> Record {
        let view = self.storage.read(caller()).await.unwrap();
        view.get(kind, id).await.unwrap().unwrap()
    }

    async fn pause(&self) -> Result<Outcome, StoreError> {
        let revision = self.record(EntityKind::Goal, GOAL).await.revision;
        self.pause.apply(request(revision)).await
    }
}

fn assert_paused(state: &State) {
    let goal = state.goal(GOAL);
    assert_eq!(goal.status, GoalStatus::Paused);
    assert_eq!(goal.updated_at, Some(iso_from_epoch_ms(NOW)));
}

fn assert_cancelled(state: &State, id: &str) {
    let task = state.task(id);
    assert_eq!(task.status, TaskStatus::Cancelled, "{id}");
    assert_eq!(task.updated_at, iso_from_epoch_ms(NOW), "{id}");
    assert_eq!(task.attempts, 1, "{id}");
    assert!(state.retries.iter().all(|retry| retry.task != id), "{id}");
}

/// Id, status, goal, assignee and labels.
type Row = (
    &'static str,
    &'static str,
    Option<&'static str>,
    &'static str,
    &'static [&'static str],
);

/// Rows the 1.0 pause leaves alone.
const UNSELECTED: [Row; 8] = [
    ("tsk_manual", "todo", Some(GOAL), AGENT, &[]),
    (
        "tsk_other_agent",
        "todo",
        Some(GOAL),
        "agt_other",
        &[AUTONOMOUS_LABEL],
    ),
    (
        "tsk_other_goal",
        "todo",
        Some("gol_other"),
        AGENT,
        &[AUTONOMOUS_LABEL],
    ),
    ("tsk_no_goal", "retrying", None, AGENT, &[AUTONOMOUS_LABEL]),
    (
        "tsk_running",
        "in_progress",
        Some(GOAL),
        AGENT,
        &[AUTONOMOUS_LABEL],
    ),
    (
        "tsk_review",
        "review",
        Some(GOAL),
        AGENT,
        &[AUTONOMOUS_LABEL],
    ),
    (
        "tsk_failed",
        "failed",
        Some(GOAL),
        AGENT,
        &[AUTONOMOUS_LABEL],
    ),
    ("tsk_done", "done", Some(GOAL), AGENT, &[AUTONOMOUS_LABEL]),
];

#[tokio::test]
async fn pause_goal_cancels_what_the_1_0_pause_cancels() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        f.seed().await;
        f.write(|unit| {
            unit.create(goal("gol_other", "active", Some(AGENT)))?;
            for (id, status, goal_id, assignee, labels) in UNSELECTED {
                unit.create(task(id, status, goal_id, assignee, labels))?;
            }
            // Held for approval is still Todo, so 1.0 cancels it too.
            unit.create(task(
                "tsk_held",
                "todo",
                Some(GOAL),
                AGENT,
                &[AUTONOMOUS_LABEL, AWAITING_APPROVAL_LABEL],
            ))?;
            unit.put_retry(&retry("tsk_no_goal"))
        })
        .await;
        let before = f.state().await;

        assert_eq!(f.pause().await.unwrap(), Outcome::Paused);

        let after = f.state().await;
        assert_paused(&after);
        for id in ["tsk_todo", "tsk_retrying", "tsk_held"] {
            assert_cancelled(&after, id);
        }
        for (id, ..) in UNSELECTED {
            assert_eq!(
                f.record(EntityKind::Task, id).await,
                *before
                    .tasks
                    .iter()
                    .find(|row| matches!(&row.entity, Entity::Task(task) if task.id == id))
                    .unwrap(),
                "{id}"
            );
        }
        assert_eq!(after.retries, vec![retry("tsk_no_goal")]);
        // Another active goal keeps the assignee autonomous.
        assert_eq!(after.agents, before.agents);
        assert!(after.intents.is_empty() && after.runs.is_empty() && after.leases.is_empty());
    }
}

#[tokio::test]
async fn pausing_the_last_active_goal_disables_autonomy() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        f.seed().await;
        // Only an active goal keeps autonomy.
        f.write(|unit| {
            unit.create(goal("gol_paused", "paused", Some(AGENT)))?;
            unit.create(goal("gol_achieved", "achieved", Some(AGENT)))?;
            unit.create(goal("gol_elsewhere", "active", Some("agt_other")))?;
            Ok(())
        })
        .await;

        assert_eq!(f.pause().await.unwrap(), Outcome::Paused);
        assert_eq!(f.state().await.autonomous(AGENT), Some(false));
    }
}

#[tokio::test]
async fn a_goal_without_a_stored_assignee_changes_no_task_or_agent() {
    for sqlite in [true, false] {
        // Unassigned, the empty spelling, a deleted agent and a peer's agent.
        for assignee in [None, Some(""), Some("agt_deleted"), Some("agt_far@peer")] {
            let f = Fixture::new(sqlite).await;
            f.write(move |unit| {
                unit.create(agent(AGENT))?;
                unit.create(goal(GOAL, "active", assignee))?;
                unit.create(pending("tsk_todo", "todo"))?;
                // An empty assignee is unassigned, not a name to match.
                unit.create(task(
                    "tsk_blank",
                    "todo",
                    Some(GOAL),
                    "",
                    &[AUTONOMOUS_LABEL],
                ))?;
                Ok(())
            })
            .await;
            let before = f.state().await;

            assert_eq!(f.pause().await.unwrap(), Outcome::Paused, "{assignee:?}");

            let after = f.state().await;
            assert_paused(&after);
            assert_eq!(after.tasks, before.tasks, "{assignee:?}");
            assert_eq!(after.agents, before.agents, "{assignee:?}");
        }
    }
}

/// Pauses the real writer after the production callback staged every write, so
/// a fresh reader observes committed state before the commit or rollback.
struct WriterCut {
    inner: Arc<dyn Storage>,
    staged: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Arc<Mutex<mpsc::Receiver<bool>>>,
}

impl WriterCut {
    fn new(
        inner: Arc<dyn Storage>,
    ) -> (Self, tokio::sync::oneshot::Receiver<()>, mpsc::Sender<bool>) {
        let (entered, staged) = tokio::sync::oneshot::channel();
        let (release, decision) = mpsc::channel();
        (
            Self {
                inner,
                staged: Mutex::new(Some(entered)),
                release: Arc::new(Mutex::new(decision)),
            },
            staged,
            release,
        )
    }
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
        unreachable!("a pause is a caller's write")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pause_goal_is_all_or_nothing_across_pages() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        f.write(|unit| {
            unit.create(agent(AGENT))?;
            unit.create(goal(GOAL, "active", Some(AGENT)))?;
            for index in 0..ACROSS_PAGES {
                unit.create(pending(&format!("tsk_todo_{index}"), "todo"))?;
                let id = format!("tsk_retrying_{index}");
                unit.create(pending(&id, "retrying"))?;
                unit.put_retry(&retry(&id))?;
            }
            Ok(())
        })
        .await;
        let before = f.state().await;
        assert_eq!(before.retries.len(), ACROSS_PAGES);

        for commit in [false, true] {
            let (cut, staged, release) = WriterCut::new(f.storage.clone());
            let observe = async {
                tokio::time::timeout(Duration::from_secs(60), staged)
                    .await
                    .expect("the pause never staged a write")
                    .unwrap();
                // Nothing is visible before the commit.
                assert_eq!(f.state().await, before);
                release.send(commit).unwrap();
            };
            let (outcome, ()) = tokio::join!(f.pause.commit(&cut, request(Revision::ONE)), observe);
            if commit {
                assert_eq!(outcome.unwrap(), Outcome::Paused);
            } else {
                assert!(matches!(outcome, Err(StoreError::Unrepresentable)));
                assert_eq!(f.state().await, before);
            }
        }

        let after = f.state().await;
        assert_paused(&after);
        for index in 0..ACROSS_PAGES {
            assert_cancelled(&after, &format!("tsk_todo_{index}"));
            assert_cancelled(&after, &format!("tsk_retrying_{index}"));
        }
        assert!(after.retries.is_empty() && after.intents.is_empty());
        assert_eq!(after.autonomous(AGENT), Some(false));
    }
}

#[tokio::test]
async fn sqlite_commit_rollback_keeps_the_pause_unspent() {
    let f = Fixture::new(true).await;
    f.seed().await;
    let before = f.state().await;
    recovery_fixture::roll_back_next_commit(f.fault.as_ref().unwrap());
    assert!(f.pause.apply(request(Revision::ONE)).await.is_err());
    assert_eq!(f.state().await, before);
    assert_eq!(
        f.pause.apply(request(Revision::ONE)).await.unwrap(),
        Outcome::Paused
    );
}

#[tokio::test]
async fn a_selected_task_that_holds_a_lease_refuses_the_whole_pause() {
    for sqlite in [true, false] {
        // A live lease and one that expired long ago.
        for claimed_at in [NOW, 0] {
            let f = Fixture::new(sqlite).await;
            f.seed().await;
            // The leased task is beyond the first page of its status.
            f.write(move |unit| {
                for index in 0..ACROSS_PAGES {
                    unit.create(pending(&format!("tsk_more_{index}"), "todo"))?;
                }
                unit.create(pending("tsk_leased", "todo"))?;
                let claim = NewLease {
                    task: "tsk_leased".into(),
                    agent: AGENT.into(),
                    run: "run_leased".into(),
                };
                assert!(matches!(
                    unit.claim_lease(&claim, claimed_at)?,
                    ClaimOutcome::Granted(_)
                ));
                Ok(())
            })
            .await;
            let before = f.state().await;

            assert_eq!(f.pause().await.unwrap(), Outcome::ActiveExecution);
            assert_eq!(f.state().await, before);

            // The refusal left the request key unspent.
            let lease = before.leases[0].clone();
            f.write(move |unit| {
                unit.release_lease("tsk_leased", &lease.lineage, lease.epoch)
                    .map(|_| ())
            })
            .await;
            assert_eq!(f.pause().await.unwrap(), Outcome::Paused);
        }
    }
}

#[tokio::test]
async fn stale_duplicate_and_conflicting_pauses_write_nothing() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        f.seed().await;
        let before = f.state().await;
        let stale = Revision::ONE.next().unwrap();
        assert!(matches!(
            f.pause.apply(request(stale)).await,
            Err(StoreError::StaleRevision {
                kind: EntityKind::Goal,
                ..
            })
        ));
        assert_eq!(f.state().await, before);

        let (first, second) = tokio::join!(
            f.pause.apply(request(Revision::ONE)),
            f.pause.apply(request(Revision::ONE))
        );
        let mut outcomes = [first.unwrap(), second.unwrap()];
        if outcomes[0] == Outcome::Replay {
            outcomes.swap(0, 1);
        }
        assert_eq!(outcomes, [Outcome::Paused, Outcome::Replay]);

        // A replay after the goal moved on does not pause it again.
        let row = f.record(EntityKind::Goal, GOAL).await;
        f.write(move |unit| {
            let Entity::Goal(mut goal) = row.entity else {
                panic!("expected goal")
            };
            goal.status = GoalStatus::Active;
            unit.update(Entity::Goal(goal), row.revision).map(|_| ())
        })
        .await;
        let active = f.state().await;
        assert_eq!(
            f.pause.apply(request(Revision::ONE)).await.unwrap(),
            Outcome::Replay
        );
        assert_eq!(
            f.pause.apply(request(stale)).await.unwrap(),
            Outcome::KeyConflict
        );
        let other_key = Request {
            key: "synthetic-pause-2".into(),
            ..request(Revision::ONE)
        };
        assert!(matches!(
            f.pause.apply(other_key).await,
            Err(StoreError::StaleRevision { .. })
        ));
        assert_eq!(f.state().await, active);
    }
}

#[tokio::test]
async fn a_goal_that_cannot_be_paused_is_left_alone() {
    for sqlite in [true, false] {
        for status in ["paused", "achieved", "abandoned"] {
            let f = Fixture::new(sqlite).await;
            f.write(move |unit| {
                unit.create(agent(AGENT))?;
                unit.create(goal(GOAL, status, Some(AGENT)))?;
                unit.create(pending("tsk_todo", "todo"))?;
                Ok(())
            })
            .await;
            let before = f.state().await;
            assert_eq!(f.pause().await.unwrap(), Outcome::NotPausable, "{status}");
            assert_eq!(f.state().await, before, "{status}");
        }
    }
}

#[tokio::test]
async fn stale_restart_session_cannot_pause() {
    for sqlite in [true, false] {
        let mut f = Fixture::new(sqlite).await;
        f.seed().await;
        let before = f.state().await;
        // Simulate a stale request owner without opening a second daemon on
        // the same directory or mutating the authoritative restart head.
        Arc::get_mut(&mut f.pause.authority)
            .unwrap()
            .session
            .sequence += 1;
        assert!(matches!(
            f.pause.apply(request(Revision::ONE)).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(f.state().await, before);
    }
}

/// One goal, agent and task per `tag`, so many contests share one project.
struct Contest {
    goal: String,
    agent: String,
    task: String,
    run: String,
}

impl Contest {
    async fn new(f: &Fixture, tag: usize) -> Self {
        let this = Self {
            goal: format!("gol_{tag}"),
            agent: format!("agt_{tag}"),
            task: format!("tsk_{tag}"),
            run: format!("run_{tag}"),
        };
        let (goal_id, agent_id, task_id) =
            (this.goal.clone(), this.agent.clone(), this.task.clone());
        f.write(move |unit| {
            unit.create(agent(&agent_id))?;
            unit.create(goal(&goal_id, "active", Some(&agent_id)))?;
            unit.create(task(
                &task_id,
                "todo",
                Some(&goal_id),
                &agent_id,
                &[AUTONOMOUS_LABEL],
            ))?;
            Ok(())
        })
        .await;
        this
    }

    async fn pause(&self, f: &Fixture) -> Result<Outcome, StoreError> {
        f.pause
            .apply(Request {
                goal: self.goal.clone(),
                revision: Revision::ONE,
                key: format!("synthetic-pause-{}", self.goal),
            })
            .await
    }

    async fn claim(
        &self,
        f: &Fixture,
        task_revision: Revision,
        agent_revision: Revision,
    ) -> Result<PrepareOutcome, StartError> {
        prepare_start(
            f.storage.as_ref(),
            caller(),
            StartRequest {
                selection: ClaimRequest {
                    task_id: self.task.clone(),
                    task_revision,
                    agent_id: self.agent.clone(),
                    agent_revision,
                    run_id: self.run.clone(),
                    now_ms: NOW,
                },
                explicit: false,
                run_cap: None,
                key: format!("synthetic-claim-{}", self.task),
                request_sha256: "a".repeat(64),
            },
            NoopSpawnAdmission.reserve().await,
            CancellationToken::new(),
        )
        .await
    }

    async fn assert_claim_won(&self, f: &Fixture, claim: &super::super::start::PreparedStart) {
        let task = f.record(EntityKind::Task, &self.task).await;
        assert_eq!(task, claim.task);
        assert_eq!(f.record(EntityKind::Run, &self.run).await, claim.run);
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_lease(&self.task).await.unwrap().as_ref(),
            Some(&claim.lease)
        );
    }

    async fn assert_pause_won(&self, f: &Fixture) {
        let task = f.record(EntityKind::Task, &self.task).await;
        let agent = f.record(EntityKind::Agent, &self.agent).await;
        assert!(matches!(
            &task.entity,
            Entity::Task(task) if task.status == TaskStatus::Cancelled
        ));
        {
            let view = f.storage.read(caller()).await.unwrap();
            assert!(view.read_lease(&self.task).await.unwrap().is_none());
            assert!(
                view.get(EntityKind::Run, &self.run)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        // A claimer that rereads both revisions is still refused.
        assert!(matches!(
            self.claim(f, task.revision, agent.revision).await,
            Ok(PrepareOutcome::Refused(Refusal::TaskUnavailable))
        ));
    }
}

#[tokio::test]
async fn claim_first_keeps_its_run_and_pause_first_refuses_the_claim() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;

        let first = Contest::new(&f, 0).await;
        let Ok(PrepareOutcome::Prepared(claim)) =
            first.claim(&f, Revision::ONE, Revision::ONE).await
        else {
            panic!("expected a claim")
        };
        assert_eq!(first.pause(&f).await.unwrap(), Outcome::Paused);
        first.assert_claim_won(&f, &claim).await;
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_pending_intents(0, 10).await.unwrap(),
            vec![claim.intent.clone()]
        );
        drop(view);

        let second = Contest::new(&f, 1).await;
        assert_eq!(second.pause(&f).await.unwrap(), Outcome::Paused);
        assert!(matches!(
            second.claim(&f, Revision::ONE, Revision::ONE).await,
            Err(StartError::Store(StoreError::StaleRevision {
                kind: EntityKind::Task,
                ..
            }))
        ));
        second.assert_pause_won(&f).await;
    }
}

/// R38's named test.
#[tokio::test]
async fn pause_goal_is_atomic_with_dispatch() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        let mut claims_first = 0;
        for index in 0..1000 {
            let contest = Contest::new(&f, index).await;
            let claim = || contest.claim(&f, Revision::ONE, Revision::ONE);
            let (paused, claimed) = if index.is_multiple_of(2) {
                tokio::join!(contest.pause(&f), claim())
            } else {
                let (claimed, paused) = tokio::join!(claim(), contest.pause(&f));
                (paused, claimed)
            };
            assert_eq!(paused.unwrap(), Outcome::Paused, "race {index}");
            match claimed {
                Ok(PrepareOutcome::Prepared(claim)) => {
                    contest.assert_claim_won(&f, &claim).await;
                    claims_first += 1;
                }
                Err(StartError::Store(StoreError::StaleRevision {
                    kind: EntityKind::Task,
                    ..
                })) => contest.assert_pause_won(&f).await,
                Err(error) => panic!("race {index}: {error}"),
                Ok(_) => panic!("race {index}: unexpected claim outcome"),
            }
        }
        eprintln!(
            "sqlite={sqlite}: 1000 races, {claims_first} claim first, {} pause first",
            1000 - claims_first
        );
    }
}
