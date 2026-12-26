mod leased;

use std::{
    sync::{Mutex, mpsc},
    time::Duration,
};

use async_trait::async_trait;
use orch_core::{
    process::{NoopSpawnAdmission, SpawnAdmission},
    store::{
        CommitEvidence, Principal, ReadSnapshot, Record, WriteWork,
        intents::{Intent, IntentPayload},
        leases::{ClaimOutcome, LEASE_MS, Lease, NewLease},
        retries::Retry,
    },
    test_support::clock::FixedClock,
};
use orch_domain::{AUTONOMOUS_LABEL, AWAITING_APPROVAL_LABEL};
use tokio::time::{Instant, timeout, timeout_at};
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
/// Completed races R38's named test counts on each store.
const RACES: usize = 1000;
/// Reuse a migrated SQLite fixture while limiting the work of each sweep.
const SQLITE_CONTESTS_PER_PROJECT: usize = 50;
/// A file transaction loads the whole project and rewrites it on commit.
const FILE_CONTESTS_PER_PROJECT: usize = 8;
/// Renewed only after a completed and checked race.
const NO_PROGRESS: Duration = Duration::from_secs(60);
/// Attempt limit for the separate pause-versus-finish test.
const SUBMISSIONS: usize = 20;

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

/// Whether SQLite refused the request at admission. It answers `overloaded` to
/// a write only when nothing was committed (never queued, expired before its
/// callback ran, or rolled back), and a read writes nothing.
fn refused(error: &StoreError) -> bool {
    matches!(error, StoreError::Backend(cause) if cause.to_string() == "overloaded")
}

/// Setup and postchecks may resubmit a request that did no work. A raced
/// request is judged as submitted.
async fn admitted<T>(what: &str, mut submit: impl AsyncFnMut() -> Result<T, StoreError>) -> T {
    timeout(NO_PROGRESS, async {
        loop {
            match submit().await {
                Ok(value) => return value,
                Err(error) if refused(&error) => tokio::task::yield_now().await,
                Err(error) => panic!("{what}: {error}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}: no admitted answer in {NO_PROGRESS:?}"))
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

async fn pending_intents(view: &dyn ReadSnapshot) -> Vec<Intent> {
    let mut intents: Vec<Intent> = Vec::new();
    loop {
        let after = intents.last().map_or(0, |intent| intent.id);
        let next = view.read_pending_intents(after, 1000).await.unwrap();
        if next.is_empty() {
            return intents;
        }
        intents.extend(next);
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
        Self::over(sqlite.then_some(recovery_fixture::sqlite)).await
    }

    /// SQLite storage when `open` is given, the file reference otherwise.
    async fn over(open: Option<recovery_fixture::OpenSqlite>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let data = recovery_fixture::data(&root.path().join("data"));
        let (authority, fault) = if let Some(open) = open {
            let (storage, fault) = open(&data);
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

    async fn view(&self) -> Box<dyn ReadSnapshot> {
        admitted("open a snapshot", async || {
            self.storage.read(caller()).await
        })
        .await
    }

    async fn state(&self) -> State {
        let view = self.view().await;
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
                    finished_since: None,
                },
            )
            .await,
            leases: view.read_leases().await.unwrap(),
            intents: pending_intents(view).await,
            tasks,
            retries,
        }
    }

    async fn record(&self, kind: EntityKind, id: &str) -> Record {
        let view = self.view().await;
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

#[tokio::test]
async fn another_active_goal_beyond_the_first_page_keeps_autonomy() {
    for sqlite in [true, false] {
        let f = Fixture::new(sqlite).await;
        f.seed().await;
        f.write(|unit| {
            for index in 0..ACROSS_PAGES {
                let id = format!("gol_filler_{index}");
                unit.create(goal(&id, "active", Some("agt_other")))?;
            }
            unit.create(goal("gol_beyond", "active", Some(AGENT)))?;
            Ok(())
        })
        .await;
        let before = f.state().await;
        let filter = Filter::Goals {
            status: Some(GoalStatus::Active),
        };
        let first = f
            .view()
            .await
            .list(&filter, &PageRequest::default())
            .await
            .unwrap();
        assert!(first.next_cursor.is_some());
        assert!(
            first
                .items
                .iter()
                .all(|row| !matches!(&row.entity, Entity::Goal(goal) if goal.id == "gol_beyond"))
        );

        assert_eq!(f.pause().await.unwrap(), Outcome::Paused);

        let after = f.state().await;
        assert_paused(&after);
        assert_cancelled(&after, "tsk_todo");
        assert_cancelled(&after, "tsk_retrying");
        assert_eq!(after.agents, before.agents);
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
async fn a_lease_without_its_run_refuses_the_whole_pause() {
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
    seeded: Rows,
}

/// Every row one contest can write, and whether each side spent its key.
#[derive(Debug, Clone, PartialEq)]
struct Rows {
    goal: Record,
    agent: Record,
    task: Record,
    run: Option<Record>,
    lease: Option<Lease>,
    intents: Vec<Intent>,
    retry: Option<Retry>,
    pause_spent: bool,
    claim_spent: bool,
}

/// `record` as one update of `change` leaves it.
fn updated(mut record: Record, change: impl FnOnce(&mut Entity)) -> Record {
    change(&mut record.entity);
    record.revision = record.revision.next().unwrap();
    record
}

/// `rows` after the pause committed all of its writes.
fn after_pause(mut rows: Rows) -> Rows {
    let at = iso_from_epoch_ms(NOW);
    rows.goal = updated(rows.goal, |entity| {
        let Entity::Goal(goal) = entity else {
            panic!("expected goal")
        };
        goal.status = GoalStatus::Paused;
        goal.updated_at = Some(at.clone());
    });
    rows.task = updated(rows.task, |entity| {
        let Entity::Task(task) = entity else {
            panic!("expected task")
        };
        task.status = TaskStatus::Cancelled;
        task.updated_at = at.clone();
    });
    rows.agent = updated(rows.agent, |entity| {
        let Entity::Agent(agent) = entity else {
            panic!("expected agent")
        };
        agent.autonomous = Some(false);
    });
    rows.pause_spent = true;
    rows
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    ClaimFirst,
    PauseFirst,
    ClaimRefused,
    PauseRefused,
    BothRefused,
}

impl Contest {
    async fn new(f: &Fixture, tag: usize) -> Self {
        Self::seed_batch(f, tag..tag + 1).await.pop().unwrap()
    }

    async fn seed_batch(f: &Fixture, tags: std::ops::Range<usize>) -> Vec<Self> {
        admitted("seed contests", async || {
            let tags = tags.clone();
            f.storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    tags.map(|tag| {
                        let goal_id = format!("gol_{tag}");
                        let agent_id = format!("agt_{tag}");
                        let task_id = format!("tsk_{tag}");
                        let seeded_agent = unit.create(agent(&agent_id))?;
                        let seeded_goal = unit.create(goal(&goal_id, "active", Some(&agent_id)))?;
                        let seeded_task = unit.create(task(
                            &task_id,
                            "todo",
                            Some(&goal_id),
                            &agent_id,
                            &[AUTONOMOUS_LABEL],
                        ))?;
                        Ok(Self {
                            goal: goal_id,
                            agent: agent_id,
                            task: task_id,
                            run: format!("run_{tag}"),
                            seeded: Rows {
                                goal: seeded_goal,
                                agent: seeded_agent,
                                task: seeded_task,
                                run: None,
                                lease: None,
                                intents: Vec::new(),
                                retry: None,
                                pause_spent: false,
                                claim_spent: false,
                            },
                        })
                    })
                    .collect()
                })
                .await
        })
        .await
    }

    fn pause_key(&self) -> String {
        format!("synthetic-pause-{}", self.goal)
    }

    fn claim_key(&self) -> String {
        format!("synthetic-claim-{}", self.task)
    }

    async fn pause(&self, f: &Fixture) -> Result<Outcome, StoreError> {
        f.pause
            .apply(Request {
                goal: self.goal.clone(),
                revision: Revision::ONE,
                key: self.pause_key(),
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
                key: self.claim_key(),
                request_sha256: "a".repeat(64),
            },
            NoopSpawnAdmission.reserve().await,
            CancellationToken::new(),
        )
        .await
    }

    /// The pause and the first claim in flight together.
    async fn race(
        &self,
        f: &Fixture,
        pause_polled_first: bool,
    ) -> (
        Result<Outcome, StoreError>,
        Result<PrepareOutcome, StartError>,
    ) {
        let claim = self.claim(f, Revision::ONE, Revision::ONE);
        if pause_polled_first {
            tokio::join!(biased; self.pause(f), claim)
        } else {
            let (claimed, paused) = tokio::join!(biased; claim, self.pause(f));
            (paused, claimed)
        }
    }

    /// Checks every write of both sides. Any other pair of answers fails.
    async fn judge(
        &self,
        f: &Fixture,
        paused: Result<Outcome, StoreError>,
        claimed: Result<PrepareOutcome, StartError>,
    ) -> Verdict {
        match (paused, claimed) {
            (Ok(Outcome::Paused), Ok(PrepareOutcome::Prepared(claim))) => {
                self.assert_claim_won(f, &claim).await;
                Verdict::ClaimFirst
            }
            (
                Ok(Outcome::Paused),
                Err(StartError::Store(StoreError::StaleRevision {
                    kind: EntityKind::Task,
                    ..
                })),
            ) => {
                self.assert_pause_won(f).await;
                Verdict::PauseFirst
            }
            (Ok(Outcome::Paused), Err(StartError::Store(error))) if refused(&error) => {
                assert!(f.fault.is_some(), "only SQLite refuses admission");
                assert_eq!(self.rows(f).await, after_pause(self.seeded.clone()));
                self.assert_pause_won(f).await;
                Verdict::ClaimRefused
            }
            (Err(error), Ok(PrepareOutcome::Prepared(claim))) if refused(&error) => {
                assert!(f.fault.is_some(), "only SQLite refuses admission");
                assert!(matches!(
                    &claim.agent.entity,
                    Entity::Agent(agent) if agent.autonomous == Some(true)
                ));
                let only_the_claim = Rows {
                    task: claim.task.clone(),
                    agent: claim.agent.clone(),
                    run: Some(claim.run.clone()),
                    lease: Some(claim.lease.clone()),
                    intents: vec![claim.intent.clone()],
                    claim_spent: true,
                    ..self.seeded.clone()
                };
                assert_eq!(self.rows(f).await, only_the_claim);
                Verdict::PauseRefused
            }
            (Err(pause), Err(StartError::Store(claim))) if refused(&pause) && refused(&claim) => {
                assert!(f.fault.is_some(), "only SQLite refuses admission");
                assert_eq!(self.rows(f).await, self.seeded);
                Verdict::BothRefused
            }
            (paused, claimed) => {
                let claimed = match claimed {
                    Ok(PrepareOutcome::Prepared(_)) => "prepared".into(),
                    Ok(PrepareOutcome::Refused(reason)) => format!("refused: {reason:?}"),
                    Ok(_) => "another outcome".into(),
                    Err(error) => error.to_string(),
                };
                panic!("{}: pause {paused:?}, claim {claimed}", self.task);
            }
        }
    }

    async fn rows(&self, f: &Fixture) -> Rows {
        let (pause_spent, claim_spent) = admitted("check contest request keys", async || {
            let pause = RequestScope::of(&caller(), &self.pause_key()).unwrap();
            let claim = RequestScope::of(&caller(), &self.claim_key()).unwrap();
            // A live row answers something other than New, regardless of its hash.
            f.storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let hash = "0".repeat(64);
                    let pause = unit.check_request_key(&pause, OP, &hash, NOW)?;
                    let claim = unit.check_request_key(&claim, "run.start", &hash, NOW)?;
                    Ok((
                        !matches!(pause, KeyCheck::New),
                        !matches!(claim, KeyCheck::New),
                    ))
                })
                .await
        })
        .await;
        let view = f.view().await;
        let mut intents = pending_intents(view.as_ref()).await;
        intents.retain(|intent| match &intent.payload {
            IntentPayload::ProcessStart { run } | IntentPayload::ProcessStop { run } => {
                *run == self.run
            }
            IntentPayload::WorkspaceRemove { task } => *task == self.task,
            IntentPayload::BlobDelete { .. } => true,
        });
        Rows {
            goal: f.record(EntityKind::Goal, &self.goal).await,
            agent: f.record(EntityKind::Agent, &self.agent).await,
            task: f.record(EntityKind::Task, &self.task).await,
            run: view.get(EntityKind::Run, &self.run).await.unwrap(),
            lease: view.read_lease(&self.task).await.unwrap(),
            intents,
            retry: view.read_retry(&self.task).await.unwrap(),
            pause_spent,
            claim_spent,
        }
    }

    async fn assert_claim_won(&self, f: &Fixture, claim: &super::super::start::PreparedStart) {
        let view = f.view().await;
        assert_eq!(
            view.get(EntityKind::Task, &self.task)
                .await
                .unwrap()
                .as_ref(),
            Some(&claim.task)
        );
        assert_eq!(
            view.get(EntityKind::Run, &self.run).await.unwrap().as_ref(),
            Some(&claim.run)
        );
        assert_eq!(
            view.read_lease(&self.task).await.unwrap().as_ref(),
            Some(&claim.lease)
        );
    }

    async fn assert_pause_won(&self, f: &Fixture) {
        let (task, agent) = {
            let view = f.view().await;
            let task = view
                .get(EntityKind::Task, &self.task)
                .await
                .unwrap()
                .unwrap();
            let agent = view
                .get(EntityKind::Agent, &self.agent)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                &task.entity,
                Entity::Task(task) if task.status == TaskStatus::Cancelled
            ));
            assert!(view.read_lease(&self.task).await.unwrap().is_none());
            assert!(
                view.get(EntityKind::Run, &self.run)
                    .await
                    .unwrap()
                    .is_none()
            );
            (task, agent)
        };
        // A claimer that rereads both revisions is still refused.
        let reread = admitted("claim again", async || {
            match self.claim(f, task.revision, agent.revision).await {
                Err(StartError::Store(error)) => Err(error),
                answer => Ok(answer),
            }
        })
        .await;
        assert!(matches!(
            reread,
            Ok(PrepareOutcome::Refused(Refusal::TaskUnavailable))
        ));
    }
}

/// What one store's contests came to.
#[derive(Debug, Default)]
struct Tally {
    claim_first: usize,
    pause_first: usize,
    claim_refused: usize,
    pause_refused: usize,
    both_refused: usize,
}

impl Tally {
    fn add(&mut self, verdict: Verdict) {
        *match verdict {
            Verdict::ClaimFirst => &mut self.claim_first,
            Verdict::PauseFirst => &mut self.pause_first,
            Verdict::ClaimRefused => &mut self.claim_refused,
            Verdict::PauseRefused => &mut self.pause_refused,
            Verdict::BothRefused => &mut self.both_refused,
        } += 1;
    }

    /// Races both sides of which answered. A refused contest is not one.
    fn completed(&self) -> usize {
        self.claim_first + self.pause_first
    }

    fn refused(&self) -> usize {
        self.claim_refused + self.pause_refused + self.both_refused
    }

    fn contests(&self) -> usize {
        self.completed() + self.refused()
    }

    /// The whole store holds these contests' writes and no other.
    async fn assert_store(&self, f: &Fixture) {
        let state = f.state().await;
        let paused = self.claim_first + self.pause_first + self.claim_refused;
        let claimed = self.claim_first + self.pause_refused;
        let goals = state.goals.iter().filter(
            |row| matches!(&row.entity, Entity::Goal(goal) if goal.status == GoalStatus::Paused),
        );
        let agents = state.agents.iter().filter(
            |row| matches!(&row.entity, Entity::Agent(agent) if agent.autonomous == Some(false)),
        );
        let tasks = |status: TaskStatus| {
            state
                .tasks
                .iter()
                .filter(|row| matches!(&row.entity, Entity::Task(task) if task.status == status))
                .count()
        };
        assert_eq!(state.goals.len(), self.contests());
        assert_eq!(state.agents.len(), self.contests());
        assert_eq!(state.tasks.len(), self.contests());
        assert_eq!(goals.count(), paused);
        assert_eq!(agents.count(), paused);
        assert_eq!(
            tasks(TaskStatus::Cancelled),
            self.pause_first + self.claim_refused
        );
        assert_eq!(tasks(TaskStatus::InProgress), claimed);
        assert_eq!(tasks(TaskStatus::Todo), self.both_refused);
        assert_eq!(state.runs.len(), claimed);
        assert_eq!(state.leases.len(), claimed);
        assert_eq!(state.intents.len(), claimed);
        assert!(state.retries.is_empty());
    }
}

/// Runs `request` while another transaction holds the writer for longer than a
/// claim or an entity change may wait, so what it writes is refused unrun.
async fn behind_a_held_writer<T>(f: &Fixture, request: impl Future<Output = T>) -> T {
    let (entered, holding) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel();
    let storage = f.storage.clone();
    let holder = tokio::spawn(async move {
        storage
            .transaction(caller(), Lane::Maintenance, move |_| {
                entered.send(()).unwrap();
                released
                    .recv_timeout(Duration::from_secs(60))
                    .expect("the writer was not released");
                Ok(())
            })
            .await
    });
    holding.await.expect("the writer was never held");
    let (answer, ()) = tokio::join!(request, async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        release.send(()).unwrap();
    });
    holder.await.unwrap().unwrap();
    answer
}

#[tokio::test]
async fn a_refused_contest_wrote_nothing_on_its_refused_side() {
    let f = Fixture::over(Some(recovery_fixture::sqlite_with_production_admission)).await;
    let mut tally = Tally::default();

    let both = Contest::new(&f, 0).await;
    let (paused, claimed) = behind_a_held_writer(&f, both.race(&f, true)).await;
    let verdict = both.judge(&f, paused, claimed).await;
    assert_eq!(verdict, Verdict::BothRefused);
    tally.add(verdict);

    let claim = Contest::new(&f, 1).await;
    let claimed = behind_a_held_writer(&f, claim.claim(&f, Revision::ONE, Revision::ONE)).await;
    let paused = admitted("pause", async || claim.pause(&f).await).await;
    let verdict = claim.judge(&f, Ok(paused), claimed).await;
    assert_eq!(verdict, Verdict::ClaimRefused);
    tally.add(verdict);

    let pause = Contest::new(&f, 2).await;
    let paused = behind_a_held_writer(&f, pause.pause(&f)).await;
    let claimed = admitted("claim", async || {
        match pause.claim(&f, Revision::ONE, Revision::ONE).await {
            Err(StartError::Store(error)) => Err(error),
            answer => Ok(answer),
        }
    })
    .await;
    let verdict = pause.judge(&f, paused, claimed).await;
    assert_eq!(verdict, Verdict::PauseRefused);
    tally.add(verdict);

    assert_eq!((tally.completed(), tally.refused()), (0, 3));
    tally.assert_store(&f).await;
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

/// R38 requires 1,000 completed claim/pause races on each store. Check every
/// refusal for stray writes and use a fresh contest to make up the shortfall.
#[tokio::test]
async fn pause_goal_is_atomic_with_dispatch() {
    for (sqlite, per_project) in [
        (true, SQLITE_CONTESTS_PER_PROJECT),
        (false, FILE_CONTESTS_PER_PROJECT),
    ] {
        let mut total = Tally::default();
        let mut deadline = Instant::now() + NO_PROGRESS;
        while total.completed() < RACES {
            let count = per_project.min(RACES - total.completed());
            let first = total.contests();
            let (f, contests) = timeout_at(deadline, async {
                let f = Fixture::new(sqlite).await;
                // Every winning claim keeps its lease, so the project stores room
                // for all of them; with no stored limit it would hold six (T21-O1).
                admitted("store the run cap", async || {
                    f.storage
                        .transaction(caller(), Lane::Entities, move |unit| {
                            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                                key: crate::run_cap::KEY.into(),
                                value: count.to_string(),
                            }))
                        })
                        .await
                })
                .await;
                let contests = Contest::seed_batch(&f, first..first + count).await;
                (f, contests)
            })
            .await
            .unwrap_or_else(|_| {
                panic!("sqlite={sqlite}: no race progress during setup: {total:?}")
            });
            let mut project = Tally::default();
            for contest in contests {
                let index = total.contests();
                let verdict = timeout_at(deadline, async {
                    let (paused, claimed) = contest.race(&f, index.is_multiple_of(2)).await;
                    contest.judge(&f, paused, claimed).await
                })
                .await
                .unwrap_or_else(|_| {
                    panic!("sqlite={sqlite}: no race progress at contest {index}: {total:?}")
                });
                project.add(verdict);
                total.add(verdict);
                if matches!(verdict, Verdict::ClaimFirst | Verdict::PauseFirst) {
                    deadline = Instant::now() + NO_PROGRESS;
                }
                // Check explicitly even if every operation happened to return ready.
                assert!(
                    Instant::now() < deadline,
                    "sqlite={sqlite}: no race progress after contest {index}: {total:?}"
                );
            }
            timeout_at(deadline, project.assert_store(&f))
                .await
                .unwrap_or_else(|_| {
                    panic!("sqlite={sqlite}: no race progress during store check: {total:?}")
                });
        }
        assert_eq!(total.completed(), RACES);
        assert!(
            total.claim_first > 0 && total.pause_first > 0,
            "sqlite={sqlite}: expected both transaction orders: {total:?}"
        );
        eprintln!(
            "sqlite={sqlite}: {} races, {} claim first, {} pause first; {} refused: {total:?}",
            total.completed(),
            total.claim_first,
            total.pause_first,
            total.refused()
        );
    }
}
