//! S2 custody through the assembled pause entry on the two native stores.
use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use orch_core::{
    store::{
        Principal,
        events::SequencedEvent,
        leases::{ClaimedRunOutcome, Lease},
    },
    test_support::{FakeSkillLoader, FixedClock, SeqIdGenerator},
};
use orch_domain::{AgentStatus, RunEvent, RunEventType, RunStatus};

use super::*;
use crate::{
    container::{
        assembly::{CommitControl, CommitFault},
        diagnostic_fixture::{self, native_runtime_ports},
        held_launch::tests::{Seal, factory_for, real},
    },
    orchestrator::lifecycle_v2::{
        assembly::{Job, Lifecycle, Request as Dispatch, recovery_fixture},
        cancel,
        coordinator::{Dependencies, Runtime},
        finish::collector::Collector,
    },
};

const GOAL: &str = "gol_retained_pause";
const ASSIGNEE: &str = "pause-owner";
const FIRST: &str = "tsk_pause_first";
const SECOND: &str = "tsk_pause_second";
const THIRD: &str = "tsk_pause_third";
const THIRD_RUN: &str = "run_pause_uncaptured";
const OTHER: &str = "tsk_pause_other";
const OTHER_RUN: &str = "run_pause_other";
const WAIT: Duration = Duration::from_secs(15);

fn caller() -> Caller {
    Caller {
        project: "synthetic-retained-pause".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

fn request() -> Request {
    Request {
        goal: GOAL.into(),
        revision: Revision::ONE,
        key: "synthetic-retained-pause".into(),
    }
}

struct Fixture {
    lifecycle: Lifecycle,
    authority: Arc<Authority>,
    faults: Option<CommitControl>,
    refuse_reap: Box<dyn Fn() + Send + Sync>,
    resume_reap: Box<dyn Fn() + Send + Sync>,
    storage: Arc<dyn Storage>,
    sqlite: Option<Arc<recovery_fixture::SqliteStorage>>,
    _seal: Seal,
    _scratch: diagnostic_fixture::Fixture,
    root: tempfile::TempDir,
}

impl Fixture {
    async fn new(sqlite: bool) -> Self {
        Self::with_sqlite(sqlite.then_some(recovery_fixture::sqlite)).await
    }

    async fn with_sqlite(open: Option<recovery_fixture::OpenSqlite>) -> Self {
        Self::with_retainer(open, super::super::assembly::retainer).await
    }

    async fn with_retainer(
        open: Option<recovery_fixture::OpenSqlite>,
        retainer: fn(recovery_fixture::SqliteStorage) -> super::super::coordinator::Retainer,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        orch_core::test_support::assert_hermetic(root.path());
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let data = recovery_fixture::data(&root.path().join("data"));
        let (sqlite, faults) = if let Some(open) = open {
            let (storage, faults) = open(&data);
            (Some(storage), Some(faults))
        } else {
            (None, None)
        };
        let authority = Arc::new(match &sqlite {
            Some(store) => Authority::begin(store.clone(), caller()).await.unwrap(),
            None => recovery_fixture::file(&data, caller()).await,
        });
        let storage = authority.storage(&caller()).unwrap();
        let ports = native_runtime_ports(root.path()).await;
        let scratch = diagnostic_fixture::Fixture::new("memory").await;
        let (manager, _, seal) = real(root.path());
        let reap = manager.reap_faults();
        let resume = reap.clone();
        let clock = Arc::new(FixedClock::new());
        let mut config = orch_domain::default_config();
        config.scheduling.max_concurrent_agents = 4;
        let runtime = Runtime::new_bound(
            Dependencies {
                storage: storage.clone(),
                caller: caller(),
                scratch: scratch.scratch.clone(),
                process: manager.clone(),
                factory: Arc::new(factory_for(ports.process, manager, 2)),
                admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                workspace: ports.workspace,
                config,
                normal: None,
                inbound: None,
                templates: ports.templates,
                skills: Arc::new(FakeSkillLoader::new()),
                clock: clock.clone(),
                ids: Arc::new(SeqIdGenerator::new()),
                events: Arc::new(crate::events::EventBus::new()),
                drop_completion_workspace: false,
            },
            ports.spool,
            authority.clone(),
        )
        .await
        .unwrap();
        if let Some(store) = &sqlite {
            runtime.retain_through(retainer((**store).clone()));
        }
        let lifecycle = Lifecycle::over(runtime, authority.clone(), caller(), clock);
        let fixture = Self {
            lifecycle,
            authority,
            faults,
            refuse_reap: Box::new(move || reap.inject_inconclusive_wait()),
            resume_reap: Box::new(move || resume.resume_reap()),
            storage,
            sqlite,
            _seal: seal,
            _scratch: scratch,
            root,
        };
        fixture
            .write(|unit| {
                unit.create(Entity::Goal(Box::new(
                    serde_json::from_value(serde_json::json!({
                        "id": GOAL, "title": "synthetic", "description": "", "status": "active",
                        "assignee": ASSIGNEE, "created_at": iso_from_epoch_ms(0)
                    }))
                    .unwrap(),
                )))?;
                Ok(())
            })
            .await;
        fixture
    }

    async fn write(
        &self,
        work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
    ) {
        self.storage
            .transaction(caller(), Lane::Entities, work)
            .await
            .unwrap();
    }

    async fn start(&self, task: &'static str) -> (String, Collector) {
        let (run, collector, _) = self.launch(task).await;
        (run, collector)
    }

    async fn launch(&self, task: &'static str) -> (String, Collector, Job) {
        let root = self.root.path().display().to_string();
        let agent = format!("{task}-agent");
        let dispatch_agent = agent.clone();
        self.write(move |unit| {
            let mut task_row = orch_core::test_support::make_task();
            task_row.id = task.into();
            task_row.status = TaskStatus::Todo;
            task_row.assignee = None;
            task_row.attempts = 0;
            task_row.review_criteria = None;
            task_row.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.create(Entity::Task(Box::new(task_row)))?;
            let mut row = orch_core::test_support::make_agent();
            row.id = agent;
            row.adapter = "shell".into();
            row.status = AgentStatus::Idle;
            row.current_task = None;
            row.config.command = Some(format!(
                "while [ -d '{root}' ] && [ ! -e '{root}/exit' ] && [ ! -e '{root}/exit-{task}' ]; do /bin/sleep 0.02; done; : > '{root}/exited-{task}'"
            ));
            row.config.timeout_ms = Some(30_000);
            row.config.stall_timeout_ms = Some(30_000);
            unit.create(Entity::Agent(Box::new(row)))?;
            Ok(())
        })
        .await;
        let job = self
            .lifecycle
            .dispatch(Dispatch {
                task: task.into(),
                agent: dispatch_agent,
                key: format!("synthetic-start-{task}"),
                explicit: false,
            })
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            loop {
                if let Some((lease, collector)) = self
                    .lifecycle
                    .runtime()
                    .retained_runs()
                    .into_iter()
                    .find(|(lease, _)| lease.task == task)
                {
                    return (lease.run, collector, job);
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("run registered its output in Control")
    }

    async fn select(&self, task: &'static str) {
        self.write(move |unit| select(unit, task)).await;
    }

    async fn reopen(self) -> (tempfile::TempDir, Arc<dyn Storage>) {
        std::fs::write(self.root.path().join("exit"), b"").unwrap();
        let _ = tokio::time::timeout(WAIT, self.lifecycle.shutdown())
            .await
            .expect("fixture shutdown");
        self.reopen_after_shutdown().await
    }

    async fn reopen_after_shutdown(self) -> (tempfile::TempDir, Arc<dyn Storage>) {
        let Self {
            lifecycle,
            authority,
            storage,
            sqlite,
            _seal,
            _scratch,
            root,
            ..
        } = self;
        drop(lifecycle);
        drop(authority);
        drop(storage);
        if let Some(sqlite) = sqlite {
            sqlite.close().await.unwrap();
            drop(sqlite);
            let data = recovery_fixture::reacquired(&root.path().join("data")).await;
            (root, recovery_fixture::sqlite(&data).0)
        } else {
            let data = recovery_fixture::reacquired(&root.path().join("data")).await;
            let authority = recovery_fixture::file(&data, caller()).await;
            (root, authority.storage(&caller()).unwrap())
        }
    }
}

fn select(unit: &mut dyn UnitOfWork, id: &str) -> orch_core::store::Result<()> {
    let row = unit.get(EntityKind::Task, id)?.unwrap();
    let Entity::Task(mut task) = row.entity else {
        panic!("test task")
    };
    // A later edit can make a task eligible without touching its lease.
    task.goal_id = Some(GOAL.into());
    task.assignee = Some(ASSIGNEE.into());
    task.labels = vec![orch_domain::AUTONOMOUS_LABEL.into()];
    task.status = TaskStatus::Retrying;
    unit.update(Entity::Task(task), row.revision)?;
    Ok(())
}

fn unregistered(
    unit: &mut dyn UnitOfWork,
    task: &str,
    run: &str,
) -> orch_core::store::Result<orch_core::store::leases::Lease> {
    let agent_id = format!("{task}-agent");
    let mut row = orch_core::test_support::make_task();
    row.id = task.into();
    row.status = TaskStatus::InProgress;
    unit.create(Entity::Task(Box::new(row)))?;
    let mut agent = orch_core::test_support::make_agent();
    agent.id = agent_id.clone();
    agent.status = AgentStatus::Running;
    agent.current_task = Some(task.into());
    unit.create(Entity::Agent(Box::new(agent)))?;
    let mut row = orch_core::test_support::make_run();
    row.id = run.into();
    row.agent_id = agent_id;
    row.task_id = task.into();
    row.status = RunStatus::Preparing;
    row.pid = None;
    row.process_start = None;
    let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(row, 0)? else {
        panic!("fixture lease was refused");
    };
    Ok(lease)
}

fn line(collector: &mut Collector, content: &str) -> Option<u64> {
    collector
        .keep(RunEvent {
            timestamp: iso_from_epoch_ms(0),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!(content),
        })
        .unwrap()
}

async fn stored_line(view: &dyn orch_core::store::ReadSnapshot, run: &str, marker: &str) {
    let rows = view.read_events(run, 0, 100).await.unwrap();
    let matching: Vec<&SequencedEvent> = rows
        .iter()
        .filter(|row| row.event.data == serde_json::json!(marker))
        .collect();
    assert_eq!(matching.len(), 1, "{run} lost or duplicated {marker}");
    assert_eq!(matching[0].seq, 1);
    assert!(view.read_event_gaps(run).await.unwrap().is_empty(), "{run}");
}

#[tokio::test]
async fn p1_pause_settles_selected_controls_before_release() {
    for sqlite in [false, true] {
        let fixture = Fixture::new(sqlite).await;
        let (first, mut first_control) = fixture.start(FIRST).await;
        let (second, mut second_control) = fixture.start(SECOND).await;
        let other_lease = fixture
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                unregistered(unit, OTHER, OTHER_RUN)
            })
            .await
            .unwrap();
        let mut other_control = match &fixture.sqlite {
            Some(store) => {
                super::super::assembly::retainer((**store).clone())(&caller(), &other_lease, 0)
                    .unwrap()
            }
            None => Collector::default(),
        };
        assert_eq!(line(&mut first_control, "first output"), Some(1));
        assert_eq!(line(&mut second_control, "second output"), Some(1));
        assert_eq!(line(&mut other_control, "unrelated output"), Some(1));
        fixture.select(FIRST).await;
        fixture.select(SECOND).await;
        fixture
            .write(|unit| {
                unregistered(unit, THIRD, THIRD_RUN)?;
                select(unit, THIRD)
            })
            .await;
        let outcome = fixture.lifecycle.pause_goal(request()).await.unwrap();
        let observed = fixture.storage.read(caller()).await.unwrap();
        let leases = observed.read_leases().await.unwrap();
        assert_eq!(
            leases
                .iter()
                .map(|lease| lease.run.as_str())
                .collect::<Vec<_>>(),
            [OTHER_RUN]
        );
        assert_eq!(line(&mut other_control, "unrelated second output"), Some(2));
        // Observe before the still-running workers can finish and supply
        // fallback loss records, then reopen for the durable oracle.
        let selected = [first, second];
        let live_rows = observed.read_events(&selected[0], 0, 100).await.unwrap();
        drop(observed);
        drop((first_control, second_control, other_control));
        let (_root, reopened) = fixture.reopen().await;
        assert_eq!(outcome, Outcome::Paused);
        assert_eq!(
            live_rows.len(),
            1,
            "pause released before settling the selected Control"
        );
        let view = reopened.read(caller()).await.unwrap();
        stored_line(view.as_ref(), &selected[0], "first output").await;
        stored_line(view.as_ref(), &selected[1], "second output").await;
        assert!(
            view.read_events(THIRD_RUN, 0, 100)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(view.read_event_gaps(THIRD_RUN).await.unwrap().is_empty());
        assert!(matches!(
            view.get(EntityKind::Run, THIRD_RUN).await.unwrap().unwrap().entity,
            Entity::Run(run) if run.status == RunStatus::Cancelled
        ));
    }
}

type Hook = Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send>;

#[derive(Default)]
pub(super) struct PauseHooks {
    pub(super) after_preflight: Option<Hook>,
    pub(super) release_deferred: Option<Hook>,
    before_settlement: Option<SettleHook>,
    before_release: Option<ReleaseHook>,
    pub(super) after_settlement: Option<Hook>,
    before_readback: Option<ReleaseHook>,
    stale_session: bool,
}

type SettleHook = Box<dyn FnMut(&Lease) -> orch_core::store::Result<()> + Send>;
type ReleaseHook = Box<dyn FnOnce() -> orch_core::store::Result<()> + Send>;

pub(super) fn before_settlement(lease: &Lease) -> orch_core::store::Result<()> {
    PAUSE_HOOKS
        .try_with(|hooks| match &mut hooks.borrow_mut().before_settlement {
            Some(hook) => hook(lease),
            None => Ok(()),
        })
        .unwrap_or(Ok(()))
}

pub(super) fn before_release() -> orch_core::store::Result<()> {
    PAUSE_HOOKS
        .try_with(|hooks| match hooks.borrow_mut().before_release.take() {
            Some(hook) => hook(),
            None => Ok(()),
        })
        .unwrap_or(Ok(()))
}

pub(super) fn before_readback() -> orch_core::store::Result<()> {
    PAUSE_HOOKS
        .try_with(|hooks| match hooks.borrow_mut().before_readback.take() {
            Some(hook) => hook(),
            None => Ok(()),
        })
        .unwrap_or(Ok(()))
}

tokio::task_local! {
    pub(super) static PAUSE_HOOKS: std::cell::RefCell<PauseHooks>;
}

pub(super) fn stale_session() -> bool {
    PAUSE_HOOKS
        .try_with(|hooks| hooks.borrow().stale_session)
        .unwrap_or(false)
}

pub(super) async fn run_hook(take: impl FnOnce(&mut PauseHooks) -> Option<Hook>) {
    if let Ok(Some(hook)) = PAUSE_HOOKS.try_with(|hooks| take(&mut hooks.borrow_mut())) {
        hook().await;
    }
}

#[tokio::test]
async fn p3_pause_reselects_before_writing_anything() {
    for sqlite in [false, true] {
        let fixture = Fixture::new(sqlite).await;
        let (first, mut first_control) = fixture.start(FIRST).await;
        let (second, mut second_control) = fixture.start(SECOND).await;
        assert_eq!(line(&mut first_control, "first output"), Some(1));
        assert_eq!(line(&mut second_control, "late member output"), Some(1));
        fixture.select(FIRST).await;

        let add_member = fixture.storage.clone();
        let check_refused = fixture.storage.clone();
        let second_run = second.clone();
        let (observed, evidence) = tokio::sync::oneshot::channel();
        let hooks = PauseHooks {
            after_preflight: Some(Box::new(move || {
                Box::pin(async move {
                    add_member
                        .transaction(caller(), Lane::Entities, |unit| select(unit, SECOND))
                        .await
                        .unwrap();
                })
            })),
            release_deferred: Some(Box::new(move || {
                Box::pin(async move {
                    let view = check_refused.read(caller()).await.unwrap();
                    let goal = view.get(EntityKind::Goal, GOAL).await.unwrap().unwrap();
                    assert!(
                        matches!(goal.entity, Entity::Goal(goal) if goal.status == GoalStatus::Active)
                    );
                    assert_eq!(view.read_leases().await.unwrap().len(), 2);
                    assert!(
                        view.read_events(&second_run, 0, 100)
                            .await
                            .unwrap()
                            .is_empty()
                    );
                    drop(view);
                    let scope = RequestScope::of(&caller(), &request().key).unwrap();
                    let key = check_refused
                        .transaction(caller(), Lane::Entities, move |unit| {
                            unit.check_request_key(&scope, OP, &"0".repeat(64), 0)
                        })
                        .await
                        .unwrap();
                    assert_eq!(key, KeyCheck::New);
                    observed.send(()).unwrap();
                })
            })),
            ..Default::default()
        };
        let outcome = PAUSE_HOOKS
            .scope(
                std::cell::RefCell::new(hooks),
                fixture.lifecycle.pause_goal(request()),
            )
            .await
            .unwrap();
        let view = fixture.storage.read(caller()).await.unwrap();
        let leases = view.read_leases().await.unwrap();
        drop(view);
        drop((first_control, second_control));
        let (_root, reopened) = fixture.reopen().await;
        assert_eq!(outcome, Outcome::Paused);
        assert!(
            leases.is_empty(),
            "the pause missed a member entering after preflight"
        );
        assert!(
            evidence.await.is_ok(),
            "no release unit deferred before touching the key"
        );
        let view = reopened.read(caller()).await.unwrap();
        stored_line(view.as_ref(), &first, "first output").await;
        stored_line(view.as_ref(), &second, "late member output").await;
    }
}

fn refused() -> StoreError {
    StoreError::Backend(orch_core::Error::other("synthetic refused settlement"))
}

#[tokio::test]
async fn p2_refused_second_settlement_preserves_both_leases_and_intake() {
    for sqlite in [false, true] {
        let fixture = Fixture::new(sqlite).await;
        let (first, mut first_control) = fixture.start(FIRST).await;
        let (second, mut second_control) = fixture.start(SECOND).await;
        fixture.select(FIRST).await;
        fixture.select(SECOND).await;
        assert_eq!(line(&mut first_control, "first output"), Some(1));
        assert_eq!(line(&mut second_control, "second output"), Some(1));
        let mut seen = false;
        let hooks = PauseHooks {
            before_settlement: Some(Box::new(move |_| {
                if std::mem::replace(&mut seen, true) {
                    Err(refused())
                } else {
                    Ok(())
                }
            })),
            ..Default::default()
        };
        let outcome = PAUSE_HOOKS
            .scope(
                std::cell::RefCell::new(hooks),
                fixture.lifecycle.pause_goal(request()),
            )
            .await;
        let view = fixture.storage.read(caller()).await.unwrap();
        let before_finish = [
            view.read_events(&first, 0, 10).await.unwrap().len(),
            view.read_events(&second, 0, 10).await.unwrap().len(),
        ];
        let leases = view.read_leases().await.unwrap();
        let goal = view.get(EntityKind::Goal, GOAL).await.unwrap().unwrap();
        drop(view);
        assert_eq!(line(&mut first_control, "first resumed"), Some(2));
        assert_eq!(line(&mut second_control, "second resumed"), Some(2));
        drop((first_control, second_control));
        fixture
            .write(|unit| {
                for id in [FIRST, SECOND] {
                    let lease = unit.get_lease(id)?.unwrap();
                    let row = unit.get(EntityKind::Task, id)?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!("fixture task")
                    };
                    task.assignee = Some(lease.agent);
                    task.status = TaskStatus::InProgress;
                    unit.update(Entity::Task(task), row.revision)?;
                }
                Ok(())
            })
            .await;
        let (_root, reopened) = fixture.reopen().await;
        let view = reopened.read(caller()).await.unwrap();
        for (run, initial, resumed) in [
            (&first, "first output", "first resumed"),
            (&second, "second output", "second resumed"),
        ] {
            let rows = view.read_events(run, 0, 10).await.unwrap();
            assert_eq!(
                rows.iter()
                    .map(|row| (row.seq, row.event.data.as_str()))
                    .collect::<Vec<_>>(),
                [(1, Some(initial)), (2, Some(resumed))]
            );
            assert!(view.read_event_gaps(run).await.unwrap().is_empty());
        }
        assert!(matches!(
            outcome,
            Err(crate::orchestrator::lifecycle_v2::cancel::Error::Store(
                StoreError::Backend(_)
            ))
        ));
        assert_eq!(before_finish.into_iter().sum::<usize>(), 1);
        assert_eq!(leases.len(), 2);
        assert!(matches!(goal.entity, Entity::Goal(goal) if goal.status == GoalStatus::Active));
    }
}

fn retained(fixture: &Fixture, lease: &Lease) -> Collector {
    match &fixture.sqlite {
        Some(store) => {
            super::super::assembly::retainer((**store).clone())(&caller(), lease, 0).unwrap()
        }
        None => Collector::default(),
    }
}

#[tokio::test]
async fn p8_stop_after_settlement_reopens_with_an_owned_run_and_its_line() {
    for sqlite in [false, true] {
        let fixture = Fixture::new(sqlite).await;
        let lease = fixture
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let lease = unregistered(unit, FIRST, THIRD_RUN)?;
                select(unit, FIRST)?;
                Ok(lease)
            })
            .await
            .unwrap();
        let mut collector = retained(&fixture, &lease);
        assert_eq!(line(&mut collector, "stored before interruption"), Some(1));
        let pause = Transaction::new(
            fixture.authority.clone(),
            caller(),
            Arc::new(FixedClock::new()),
        );
        let hooks = PauseHooks {
            before_release: Some(Box::new(|| Err(refused()))),
            ..Default::default()
        };
        let outcome = PAUSE_HOOKS
            .scope(
                std::cell::RefCell::new(hooks),
                pause.apply_retained(request(), vec![(lease.clone(), collector)], |_| {}),
            )
            .await;
        assert!(matches!(outcome, Err(StoreError::Backend(_))));
        drop(pause);
        let (_root, reopened) = fixture.reopen().await;
        let view = reopened.read(caller()).await.unwrap();
        assert_eq!(view.read_leases().await.unwrap(), [lease]);
        let goal = view.get(EntityKind::Goal, GOAL).await.unwrap().unwrap();
        assert!(matches!(goal.entity, Entity::Goal(goal) if goal.status == GoalStatus::Active));
        stored_line(view.as_ref(), THIRD_RUN, "stored before interruption").await;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReleaseResult {
    Commit,
    Rollback,
    LostReply,
}

#[tokio::test]
async fn p9_release_sample_excludes_later_lines_unless_it_rolls_back() {
    for sqlite in [false, true] {
        for pause in [false, true] {
            for result in [
                ReleaseResult::Commit,
                ReleaseResult::Rollback,
                ReleaseResult::LostReply,
            ] {
                if result == ReleaseResult::LostReply && !sqlite {
                    continue;
                }
                let fixture = Fixture::new(sqlite).await;
                let (lease, revision) = fixture
                    .storage
                    .transaction(caller(), Lane::Entities, move |unit| {
                        let lease = unregistered(unit, FIRST, THIRD_RUN)?;
                        if pause {
                            select(unit, FIRST)?;
                        }
                        Ok((lease, unit.get(EntityKind::Task, FIRST)?.unwrap().revision))
                    })
                    .await
                    .unwrap();
                let mut collector = retained(&fixture, &lease);
                assert_eq!(line(&mut collector, "numbered output"), Some(1));
                let faults = fixture.faults.clone();
                collector.on_sample(Box::new(move |collector, sampled| {
                    let mut collector = collector.share();
                    if sampled {
                        assert_eq!(line(&mut collector, "line after sample"), None);
                        match result {
                            ReleaseResult::Commit => {}
                            ReleaseResult::Rollback => return Err(refused()),
                            ReleaseResult::LostReply => faults
                                .as_ref()
                                .unwrap()
                                .arm(CommitFault::CommittedUnknown)
                                .unwrap(),
                        }
                    } else {
                        assert_eq!(line(&mut collector, "line before sample"), None);
                    }
                    Ok(())
                }));

                let release = async |replay: bool| -> orch_core::store::Result<()> {
                    let retained = Some((lease.clone(), collector.share()));
                    if pause {
                        let transaction = Transaction::new(
                            fixture.authority.clone(),
                            caller(),
                            Arc::new(FixedClock::new()),
                        );
                        assert_eq!(
                            transaction
                                .apply_retained(request(), retained.into_iter().collect(), |_| {})
                                .await?,
                            if replay {
                                Outcome::Replay
                            } else {
                                Outcome::Paused
                            }
                        );
                    } else {
                        let transaction = Arc::new(cancel::Transaction::new(
                            fixture.authority.clone(),
                            caller(),
                            Arc::new(FixedClock::new()),
                        ));
                        let request = cancel::Request {
                            task: FIRST.into(),
                            revision,
                            key: "synthetic-cancel-sample".into(),
                        };
                        assert_eq!(
                            transaction.apply_owned((), request, retained).await?,
                            if replay {
                                cancel::Outcome::Replay
                            } else {
                                cancel::Outcome::Cancelled
                            }
                        );
                    }
                    Ok(())
                };
                let answer = release(false).await;
                assert_eq!(
                    answer.is_ok(),
                    result == ReleaseResult::Commit,
                    "{answer:?}"
                );
                if result == ReleaseResult::Rollback {
                    let before = fixture.storage.read(caller()).await.unwrap();
                    assert_eq!(
                        before.read_leases().await.unwrap(),
                        std::slice::from_ref(&lease)
                    );
                    assert!(before.read_event_gaps(THIRD_RUN).await.unwrap().is_empty());
                    drop(before);
                    release(false).await.unwrap();
                }
                if result == ReleaseResult::LostReply {
                    release(true).await.unwrap();
                }
                assert!(collector.released());
                let mut finish = bound_finish(&lease);
                assert!(
                    collector
                        .drain(fixture.storage.as_ref(), caller(), &mut finish)
                        .await
                );
                assert!(finish.event_gaps.is_empty());
                let (_root, reopened) = fixture.reopen().await;
                let view = reopened.read(caller()).await.unwrap();
                assert!(view.read_leases().await.unwrap().is_empty());
                let rows = view.read_events(THIRD_RUN, 0, 10).await.unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].seq, 1);
                assert_eq!(rows[0].event.data, serde_json::json!("numbered output"));
                let gaps = view.read_event_gaps(THIRD_RUN).await.unwrap();
                assert_eq!(gaps.len(), 1, "{sqlite} {pause} {result:?}: {gaps:?}");
                assert_eq!(gaps[0].after_seq, 1);
                assert_eq!(
                    gaps[0].dropped,
                    if result == ReleaseResult::Rollback {
                        2
                    } else {
                        1
                    }
                );
            }
        }
    }
}

#[tokio::test]
async fn p9_cancel_resumes_after_rollback_past_the_sqlite_request_deadline() {
    let fixture =
        Fixture::with_sqlite(Some(recovery_fixture::sqlite_with_production_admission)).await;
    let (lease, revision) = fixture
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let lease = unregistered(unit, FIRST, THIRD_RUN)?;
            Ok((lease, unit.get(EntityKind::Task, FIRST)?.unwrap().revision))
        })
        .await
        .unwrap();
    let mut collector = retained(&fixture, &lease);
    assert_eq!(line(&mut collector, "before the cut"), Some(1));
    let (sampled, sample_seen) = tokio::sync::oneshot::channel();
    let (rollback, release_sample) = std::sync::mpsc::channel();
    let mut latch = Some((sampled, release_sample));
    collector.on_sample(Box::new(move |collector, sampled| {
        if sampled {
            let (notify, release) = latch.take().unwrap();
            notify.send(()).unwrap();
            release.recv_timeout(WAIT).unwrap();
            return Err(refused());
        }
        assert_eq!(line(&mut collector.share(), "before the sample"), None);
        Ok(())
    }));

    let transaction = cancel::Transaction::new(
        fixture.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    );
    let (readback, readback_seen) = tokio::sync::oneshot::channel();
    *transaction.readback_started.lock().unwrap() = Some(readback);
    {
        let mut cancel = std::pin::pin!(transaction.apply_retained(
            cancel::Request {
                task: FIRST.into(),
                revision,
                key: "synthetic-cancel-delayed-readback".into(),
            },
            Some((lease.clone(), collector.share())),
        ));
        tokio::select! {
            outcome = &mut cancel => panic!("cancel answered before sampling: {outcome:?}"),
            reached = tokio::time::timeout(WAIT, sample_seen) => reached.unwrap().unwrap(),
        }
        assert_eq!(line(&mut collector, "after the sample"), None);

        // Queue a real write behind the sampled release while it still owns
        // the writer. This write can only enter after the rollback.
        let (entered, writer_held) = tokio::sync::oneshot::channel();
        let (unblock, release_writer) = std::sync::mpsc::channel();
        let sqlite = fixture.sqlite.as_ref().unwrap();
        let mut write = sqlite.retained_write(caller(), Lane::Entities, None);
        let mut busy = std::pin::pin!(write.attempt(Box::new(move |_| {
            entered.send(()).unwrap();
            release_writer.recv_timeout(WAIT).unwrap();
            Ok(())
        })));
        assert!(futures::poll!(&mut busy).is_pending());
        rollback.send(()).unwrap();
        tokio::time::timeout(WAIT, writer_held)
            .await
            .unwrap()
            .unwrap();

        // Poll cancel itself so an ordinary readback has already queued when
        // we start waiting past its 200 ms Entities admission deadline.
        tokio::select! {
            outcome = &mut cancel => panic!("cancel answered before readback: {outcome:?}"),
            reached = tokio::time::timeout(WAIT, readback_seen) => reached.unwrap().unwrap(),
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        unblock.send(()).unwrap();
        tokio::time::timeout(WAIT, busy)
            .await
            .unwrap()
            .unwrap()
            .result
            .unwrap();
        let outcome = tokio::time::timeout(WAIT, cancel).await.unwrap();
        assert!(
            matches!(outcome, Err(StoreError::Backend(cause)) if cause.to_string() == "synthetic refused settlement")
        );
    }
    assert_eq!(
        line(&mut collector, "numbering resumed"),
        Some(4),
        "the surviving run must resume numbering after delayed readback"
    );
    let before = fixture.storage.read(caller()).await.unwrap();
    assert_eq!(
        before.read_leases().await.unwrap(),
        std::slice::from_ref(&lease)
    );
    assert!(before.read_event_gaps(THIRD_RUN).await.unwrap().is_empty());
    drop(before);
    collector
        .settle(fixture.storage.clone(), &caller(), &lease)
        .await
        .unwrap();
    drop((collector, transaction));
    let (_root, reopened) = fixture.reopen().await;
    let view = reopened.read(caller()).await.unwrap();
    let rows = view.read_events(THIRD_RUN, 0, 10).await.unwrap();
    assert_eq!(
        rows.into_iter()
            .map(|row| (row.seq, row.event.data))
            .collect::<Vec<_>>(),
        [
            (1, serde_json::json!("before the cut")),
            (4, serde_json::json!("numbering resumed"))
        ],
    );
    let gaps = view.read_event_gaps(THIRD_RUN).await.unwrap();
    assert_eq!(gaps.len(), 1);
    assert_eq!((gaps[0].after_seq, gaps[0].dropped), (1, 2));
    assert_eq!(view.read_leases().await.unwrap(), [lease]);
}

#[tokio::test]
async fn p6_lost_reply_and_refused_readback_keep_the_cut_for_replay() {
    let fixture = Fixture::new(true).await;
    let lease = fixture
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let lease = unregistered(unit, FIRST, THIRD_RUN)?;
            select(unit, FIRST)?;
            Ok(lease)
        })
        .await
        .unwrap();
    let mut collector = retained(&fixture, &lease);
    assert_eq!(line(&mut collector, "before lost reply"), Some(1));
    let faults = fixture.faults.clone().unwrap();
    collector.on_sample(Box::new(move |_, sampled| {
        if sampled {
            faults.arm(CommitFault::CommittedUnknown).unwrap();
        }
        Ok(())
    }));
    let pause = Transaction::new(
        fixture.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    );
    let hooks = PauseHooks {
        before_readback: Some(Box::new(|| Err(refused()))),
        ..Default::default()
    };
    let first = PAUSE_HOOKS
        .scope(
            std::cell::RefCell::new(hooks),
            pause.apply_retained(request(), vec![(lease.clone(), collector.share())], |_| {
                panic!("an unconfirmed release must keep its entry")
            }),
        )
        .await;
    assert!(first.is_err());
    assert!(!collector.released());
    assert_eq!(line(&mut collector, "after unconfirmed release"), None);
    let retirements = std::cell::Cell::new(0);
    assert_eq!(
        pause
            .apply_retained(
                request(),
                vec![(lease.clone(), collector.share())],
                |retired| {
                    assert!(crate::orchestrator::lifecycle_v2::start::same_lease(
                        retired, &lease
                    ));
                    retirements.set(retirements.get() + 1);
                }
            )
            .await
            .unwrap(),
        Outcome::Replay,
    );
    assert_eq!(
        retirements.get(),
        1,
        "replay must retire the exact released entry once"
    );
    assert!(collector.released());
    drop((pause, collector));
    let (_root, reopened) = fixture.reopen().await;
    let view = reopened.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty());
    stored_line(view.as_ref(), THIRD_RUN, "before lost reply").await;
}

/// A release of two selected runs answers nothing and its confirmation is
/// refused too, so both stay cut until the same request is sent again. Each run
/// counts a different number of lines, so a gap that covered more than its own
/// run lost would show.
async fn unconfirmed_pause(sqlite: bool, committed: bool) {
    // (task, run, lines printed between the settlement and the release sample)
    const MEMBERS: [(&str, &str, u64); 2] =
        [(FIRST, "run_unheard_a", 1), (SECOND, "run_unheard_b", 2)];
    let case = format!("sqlite: {sqlite}, committed: {committed}");
    let fixture = Fixture::new(sqlite).await;
    let leases = fixture
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            MEMBERS
                .iter()
                .map(|&(task, run, _)| {
                    let lease = unregistered(unit, task, run)?;
                    select(unit, task)?;
                    Ok(lease)
                })
                .collect::<orch_core::store::Result<Vec<_>>>()
        })
        .await
        .unwrap();

    let samples = Arc::new(AtomicUsize::new(0));
    let mut collectors = Vec::new();
    for (lease, &(_, _, early)) in leases.iter().zip(&MEMBERS) {
        let mut collector = retained(&fixture, lease);
        assert_eq!(line(&mut collector, "kept line"), Some(1));
        let faults = fixture.faults.clone();
        let samples = samples.clone();
        collector.on_sample(Box::new(move |collector, sampled| {
            let mut collector = collector.share();
            if !sampled {
                for _ in 0..early {
                    assert_eq!(line(&mut collector, "before the sample"), None);
                }
                return Ok(());
            }
            assert_eq!(line(&mut collector, "after the sample"), None);
            // The second sample decides the unit, with both gaps staged.
            if samples.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(());
            }
            match &faults {
                Some(faults) => faults
                    .arm(if committed {
                        CommitFault::CommittedUnknown
                    } else {
                        CommitFault::RolledBackUnknown
                    })
                    .unwrap(),
                // The file store has no unheard commit: it refuses instead.
                None => return Err(refused()),
            }
            Ok(())
        }));
        collectors.push(collector);
    }

    let pause = Transaction::new(
        fixture.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    );
    let retired = Arc::new(Mutex::new(Vec::new()));
    let attempt = || {
        let roster = leases
            .iter()
            .cloned()
            .zip(collectors.iter().map(Collector::share))
            .collect();
        let retired = retired.clone();
        pause.apply_owned((), request(), roster, move |lease| {
            retired.lock().unwrap().push(lease.run.clone());
        })
    };
    let hooks = PauseHooks {
        before_readback: Some(Box::new(|| Err(refused()))),
        ..Default::default()
    };
    let first = PAUSE_HOOKS
        .scope(std::cell::RefCell::new(hooks), attempt())
        .await;
    assert!(first.is_err(), "{case}: {first:?}");
    assert_eq!(samples.load(Ordering::SeqCst), 2, "{case}");
    assert!(retired.lock().unwrap().is_empty(), "{case}");

    let view = fixture.storage.read(caller()).await.unwrap();
    let standing = view.read_leases().await.unwrap();
    let goal = view.get(EntityKind::Goal, GOAL).await.unwrap().unwrap();
    let Entity::Goal(goal) = goal.entity else {
        panic!("fixture goal")
    };
    if committed {
        assert!(standing.is_empty(), "{case}: {standing:?}");
        assert_eq!(goal.status, GoalStatus::Paused, "{case}");
    } else {
        assert_eq!(standing.len(), 2, "{case}");
        assert!(leases.iter().all(|lease| standing.contains(lease)));
        assert_eq!(goal.status, GoalStatus::Active, "{case}");
        for (_, run, _) in MEMBERS {
            assert!(view.read_event_gaps(run).await.unwrap().is_empty());
        }
    }
    drop(view);
    for mut probe in collectors.iter().map(Collector::share) {
        assert!(!probe.released(), "{case}");
        assert_eq!(line(&mut probe, "between the attempts"), None, "{case}");
    }

    let outcome = attempt().await.unwrap();
    assert_eq!(
        outcome,
        if committed {
            Outcome::Replay
        } else {
            Outcome::Paused
        },
        "{case}"
    );
    assert!(collectors.iter().all(Collector::released), "{case}");
    let mut ended = retired.lock().unwrap().clone();
    ended.sort();
    assert_eq!(ended, MEMBERS.map(|(_, run, _)| run), "{case}");

    drop((pause, collectors));
    let (_root, reopened) = fixture.reopen().await;
    let view = reopened.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty(), "{case}");
    for (_, run, early) in MEMBERS {
        let rows = view.read_events(run, 0, 10).await.unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| (row.seq, row.event.data.as_str()))
                .collect::<Vec<_>>(),
            [(1, Some("kept line"))],
            "{case} {run}"
        );
        // A committed release owns the lines up to its sample. A rolled-back
        // one leaves the run, so the line after the sample and the line
        // between the attempts are its losses too.
        let lost = if committed { early } else { early + 2 };
        let gaps = view.read_event_gaps(run).await.unwrap();
        assert_eq!(
            gaps.iter()
                .map(|gap| (gap.after_seq, gap.dropped))
                .collect::<Vec<_>>(),
            [(1, lost)],
            "{case} {run}"
        );
    }
}

#[tokio::test]
async fn p6b_rolled_back_pause_without_readback_counts_each_line_once() {
    for sqlite in [false, true] {
        unconfirmed_pause(sqlite, false).await;
    }
}

/// SQLite only: the native file store answers every commit it publishes.
#[tokio::test]
async fn p6c_committed_pause_without_readback_keeps_each_runs_own_gap() {
    unconfirmed_pause(true, true).await;
}

#[tokio::test]
async fn p4_readback_resolves_ended_renewed_replaced_and_ineligible_separately() {
    const MEMBERS: [(&str, &str); 4] = [
        ("tsk_finished", "run_will_finish"),
        ("tsk_renewed", "run_will_renew"),
        ("tsk_replaced", "run_will_replace"),
        ("tsk_ineligible", "run_will_remain"),
    ];
    for sqlite in [false, true] {
        let fixture = Fixture::new(sqlite).await;
        let leases = fixture
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                MEMBERS
                    .iter()
                    .map(|&(task, run)| {
                        let lease = unregistered(unit, task, run)?;
                        select(unit, task)?;
                        Ok(lease)
                    })
                    .collect::<orch_core::store::Result<Vec<_>>>()
            })
            .await
            .unwrap();
        let mut roster = leases
            .iter()
            .map(|lease| {
                let mut collector = retained(&fixture, lease);
                assert_eq!(line(&mut collector, &lease.task), Some(1));
                (lease.clone(), collector)
            })
            .collect::<Vec<_>>();
        let authority = fixture.authority.clone();
        let change = fixture.storage.clone();
        let changed_leases = leases.clone();
        let hooks = PauseHooks {
            after_settlement: Some(Box::new(move || {
                Box::pin(async move {
                    change
                        .transaction(caller(), Lane::Entities, move |unit| {
                            for lease in &changed_leases {
                                let row = unit.get(EntityKind::Task, &lease.task)?.unwrap();
                                let Entity::Task(mut task) = row.entity else {
                                    panic!("fixture task")
                                };
                                task.status = TaskStatus::InProgress;
                                unit.update(Entity::Task(task), row.revision)?;
                            }
                            let [finished, renewed, replaced, _] = changed_leases.as_slice() else {
                                panic!("four fixture leases")
                            };
                            Execution::of(unit, finished.clone())?
                                .unwrap()
                                .end(unit, 100)?;
                            unit.renew_lease(&renewed.task, &renewed.lineage, renewed.epoch, 100)?;
                            unit.release_lease(&replaced.task, &replaced.lineage, replaced.epoch)?;
                            let row = unit.get(EntityKind::Run, &replaced.run)?.unwrap();
                            let Entity::Run(mut run) = row.entity else {
                                panic!("fixture run")
                            };
                            run.id = "run_successor".into();
                            let ClaimedRunOutcome::Granted { .. } =
                                unit.allocate_claimed_run(*run, 100)?
                            else {
                                panic!("successor claim was refused")
                            };
                            Ok(())
                        })
                        .await
                        .unwrap();
                })
            })),
            ..Default::default()
        };
        let txn = Transaction::new(authority, caller(), Arc::new(FixedClock::new()));
        let roster_for_pause = roster
            .iter()
            .map(|(lease, collector)| (lease.clone(), collector.share()))
            .collect();
        let mut retired = Vec::new();
        let outcome = PAUSE_HOOKS
            .scope(
                std::cell::RefCell::new(hooks),
                txn.apply_retained(request(), roster_for_pause, |_| {}),
            )
            .await
            .unwrap();
        for (lease, collector) in &mut roster {
            if collector.released() {
                retired.push(lease.run.clone());
                assert_eq!(line(collector, "released"), None);
            } else {
                assert_eq!(line(collector, "survives"), Some(2));
            }
        }
        assert_eq!(outcome, Outcome::Paused);
        assert_eq!(retired, ["run_will_finish", "run_will_replace"]);
        drop((txn, roster));
        let (_root, reopened) = fixture.reopen().await;
        let view = reopened.read(caller()).await.unwrap();
        let stored_leases = view.read_leases().await.unwrap();
        assert_eq!(stored_leases.len(), 3);
        let renewed = stored_leases
            .iter()
            .find(|lease| lease.run == "run_will_renew")
            .unwrap();
        assert_eq!(renewed.expires_at, leases[1].expires_at + 100);
        assert!(
            stored_leases
                .iter()
                .any(|lease| lease.run == "run_successor" && lease.epoch > leases[2].epoch)
        );
        assert!(stored_leases.contains(&leases[3]));
        for (task, run) in MEMBERS {
            stored_line(view.as_ref(), run, task).await;
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum InvalidPause {
    Replay,
    Conflict,
    Revision,
    AlreadyPaused,
    Session,
    BrokenExecution,
}

#[tokio::test]
async fn p5_validation_outcomes_leave_the_collector_open() {
    for sqlite in [false, true] {
        for case in [
            InvalidPause::Replay,
            InvalidPause::Conflict,
            InvalidPause::Revision,
            InvalidPause::AlreadyPaused,
            InvalidPause::Session,
            InvalidPause::BrokenExecution,
        ] {
            let fixture = Fixture::new(sqlite).await;
            let (lease, request) = fixture
                .storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let lease = unregistered(unit, FIRST, THIRD_RUN)?;
                    select(unit, FIRST)?;
                    let mut request = request();
                    match case {
                        InvalidPause::Replay | InvalidPause::Conflict => {
                            let hash = if matches!(case, InvalidPause::Replay) {
                                request_hash(
                                    &serde_json::to_vec(&(
                                        &request.goal,
                                        GoalStatus::Paused,
                                        request.revision,
                                    ))
                                    .unwrap(),
                                )
                            } else {
                                "0".repeat(64)
                            };
                            let scope = RequestScope::of(&caller(), &request.key)?;
                            unit.store_request_key(
                                &scope,
                                OP,
                                &hash,
                                "paused",
                                FixedClock::new().now_ms(),
                            )?;
                        }
                        InvalidPause::Revision => request.revision = Revision::ONE.next().unwrap(),
                        InvalidPause::AlreadyPaused => {
                            let row = unit.get(EntityKind::Goal, GOAL)?.unwrap();
                            let Entity::Goal(mut goal) = row.entity else {
                                panic!("fixture goal")
                            };
                            goal.status = GoalStatus::Paused;
                            request.revision =
                                unit.update(Entity::Goal(goal), row.revision)?.revision;
                        }
                        InvalidPause::Session => {}
                        InvalidPause::BrokenExecution => {
                            let row = unit.get(EntityKind::Agent, &lease.agent)?.unwrap();
                            unit.delete(EntityKind::Agent, &lease.agent, row.revision)?;
                        }
                    }
                    Ok((lease, request))
                })
                .await
                .unwrap();
            let mut collector = retained(&fixture, &lease);
            assert_eq!(line(&mut collector, "before validation"), Some(1));
            let txn = Transaction::new(
                fixture.authority.clone(),
                caller(),
                Arc::new(FixedClock::new()),
            );
            let hooks = PauseHooks {
                before_settlement: Some(Box::new(|_| panic!("invalid pause cut its collector"))),
                stale_session: matches!(case, InvalidPause::Session),
                ..Default::default()
            };
            let outcome = PAUSE_HOOKS
                .scope(
                    std::cell::RefCell::new(hooks),
                    txn.apply_retained(request, vec![(lease.clone(), collector.share())], |_| {}),
                )
                .await;
            match case {
                InvalidPause::Replay => assert_eq!(outcome.unwrap(), Outcome::Replay),
                InvalidPause::Conflict => assert_eq!(outcome.unwrap(), Outcome::KeyConflict),
                InvalidPause::AlreadyPaused => assert_eq!(outcome.unwrap(), Outcome::NotPausable),
                InvalidPause::BrokenExecution => {
                    assert_eq!(outcome.unwrap(), Outcome::ActiveExecution)
                }
                InvalidPause::Revision => assert!(outcome.is_err()),
                InvalidPause::Session => assert!(matches!(outcome, Err(StoreError::StaleEpoch))),
            }
            assert_eq!(
                line(&mut collector, "after validation"),
                Some(2),
                "{case:?}"
            );
            assert_eq!(collector.inventory(), 2);
            drop((txn, collector));
            let (_root, reopened) = fixture.reopen().await;
            let view = reopened.read(caller()).await.unwrap();
            assert!(view.read_events(THIRD_RUN, 0, 10).await.unwrap().is_empty());
            assert!(view.read_event_gaps(THIRD_RUN).await.unwrap().is_empty());
            assert_eq!(view.read_leases().await.unwrap(), [lease]);
        }
    }
}

#[tokio::test]
async fn p7_abandoned_pause_retires_left_entries_before_shutdown() {
    for sqlite in [false, true] {
        for join_during_release in [false, true] {
            // Joining an already-confirmed run drops its collector and leaves
            // no release sample to hold. Keep this line until pause cuts it.
            let fixture = Fixture::with_retainer(
                sqlite.then_some(recovery_fixture::sqlite),
                recovery_fixture::retain_until_sealed,
            )
            .await;
            let (run, mut collector) = fixture.start(FIRST).await;
            fixture.select(FIRST).await;
            assert_eq!(line(&mut collector, "kept across abandoned pause"), Some(1));
            if !join_during_release {
                join_unreaped(&fixture).await;
                assert_eq!(fixture.lifecycle.runtime().retained_runs().len(), 1);
            }

            let (sampled, reached) = tokio::sync::oneshot::channel();
            let (proceed, waiting) = std::sync::mpsc::channel();
            let mut latch = Some((sampled, waiting));
            collector.on_sample(Box::new(move |_, sampled| {
                if sampled {
                    let (reached, waiting) = latch.take().unwrap();
                    reached.send(()).unwrap();
                    waiting
                        .recv_timeout(WAIT)
                        .expect("release the paused writer");
                }
                Ok(())
            }));
            tokio::select! {
                outcome = fixture.lifecycle.pause_goal(request()) => panic!("pause completed before abandoning its wait: {outcome:?}"),
                reached = tokio::time::timeout(WAIT, reached) => reached.unwrap().unwrap(),
            }
            assert_eq!(line(&mut collector, "line behind the release sample"), None);
            if join_during_release {
                join_unreaped(&fixture).await;
            }
            assert_eq!(fixture.lifecycle.runtime().retained_runs().len(), 1);
            assert!(
                tokio::time::timeout(Duration::from_millis(30), fixture.lifecycle.admit_claim(),)
                    .await
                    .is_err(),
                "a claim passed the gate held by the abandoned pause"
            );
            {
                let mut stopping = std::pin::pin!(fixture.lifecycle.shutdown());
                assert!(
                    futures::poll!(&mut stopping).is_pending(),
                    "shutdown passed the held release"
                );
                proceed.send(()).unwrap();
                assert_eq!(
                    tokio::time::timeout(WAIT, stopping).await.unwrap().failed(),
                    0
                );
            }
            assert!(collector.released());
            assert!(fixture.lifecycle.runtime().retained_runs().is_empty());
            drop(collector);
            let (_root, reopened) = fixture.reopen_after_shutdown().await;
            let view = reopened.read(caller()).await.unwrap();
            assert!(view.read_leases().await.unwrap().is_empty());
            stored_line(view.as_ref(), &run, "kept across abandoned pause").await;
        }
    }
}

async fn join_unreaped(fixture: &Fixture) {
    (fixture.refuse_reap)();
    std::fs::write(fixture.root.path().join("exit"), b"").unwrap();
    let joined = tokio::time::timeout(WAIT, fixture.lifecycle.runtime().drain()).await;
    (fixture.resume_reap)();
    joined.expect("worker joined after the synthetic unresolved reap");
    let results = fixture.lifecycle.runtime().take_results().await;
    assert!(matches!(
        results.as_slice(),
        [result] if matches!(
            result.as_ref(),
            Err(crate::orchestrator::lifecycle_v2::coordinator::Error::Reap { .. })
        )
    ));
}

struct NoWrites;

#[async_trait::async_trait]
impl orch_core::store::CommitEvidence for NoWrites {
    async fn committed(
        &self,
        _: &dyn orch_core::store::ReadSnapshot,
    ) -> orch_core::store::Result<bool> {
        Ok(true)
    }
}

#[tokio::test]
async fn p2b_a_refused_sqlite_tail_finishes_with_its_exact_gap() {
    use crate::orchestrator::lifecycle_v2::finish::{owner::Owner, tests::seed_for};

    let fixture = Fixture::new(true).await;
    let record = seed_for(
        fixture.storage.as_ref(),
        &caller().project,
        THIRD_RUN,
        FIRST,
        ASSIGNEE,
    )
    .await;
    let view = fixture.storage.read(caller()).await.unwrap();
    let lease = view.read_lease(FIRST).await.unwrap().unwrap();
    drop(view);
    let mut collector = retained(&fixture, &lease);
    assert_eq!(line(&mut collector, "retained first line"), Some(1));
    let cut = collector.cut();
    collector
        .settle(fixture.storage.clone(), &caller(), &lease)
        .await
        .unwrap();
    cut.give_up();
    assert_eq!(line(&mut collector, "tail line two"), Some(2));
    assert_eq!(line(&mut collector, "tail line three"), Some(3));

    let spool_root = tempfile::tempdir().unwrap();
    let spool = native_runtime_ports(spool_root.path()).await.spool;
    let owner = Owner::new_runtime(
        fixture.storage.clone(),
        spool,
        caller(),
        lease.lineage.clone(),
    );
    let (started, entered) = tokio::sync::oneshot::channel();
    let (proceed, blocked) = std::sync::mpsc::channel();
    let storage = fixture.storage.clone();
    let running = tokio::spawn(async move {
        storage
            .write_daemon_owned(
                caller(),
                Lane::Events,
                Box::new(move |_| {
                    started.send(()).unwrap();
                    blocked.recv_timeout(WAIT).unwrap();
                    Ok(())
                }),
                Arc::new(NoWrites),
            )
            .await
    });
    tokio::time::timeout(WAIT, entered).await.unwrap().unwrap();
    {
        let mut queued = std::pin::pin!(fixture.storage.write_daemon_owned(
            caller(),
            Lane::Events,
            Box::new(|_| Ok(())),
            Arc::new(NoWrites)
        ));
        assert!(futures::poll!(&mut queued).is_pending());
        let overflow = tokio::time::timeout(
            WAIT,
            fixture.storage.write_daemon_owned(
                caller(),
                Lane::Events,
                Box::new(|_| Ok(())),
                Arc::new(NoWrites),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            matches!(overflow, StoreError::Backend(cause) if cause.to_string() == "overloaded")
        );

        let mut finishing = std::pin::pin!(owner.submit_collected(record, collector));
        let hold_time = Duration::from_millis(1200);
        assert!(
            tokio::time::timeout(hold_time, &mut finishing)
                .await
                .is_err(),
            "a refused port tail must not be treated as an unsettled claim"
        );
        proceed.send(()).unwrap();
        tokio::time::timeout(WAIT, running)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, queued).await.unwrap().unwrap();
        assert!(tokio::time::timeout(WAIT, finishing).await.unwrap().is_ok());
    }
    let report = owner.shutdown().await.unwrap();
    assert!(!report.recovery_required);
    drop(owner);
    let (_root, reopened) = fixture.reopen().await;
    let view = reopened.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty());
    let rows = view.read_events(THIRD_RUN, 0, 10).await.unwrap();
    assert_eq!(rows.iter().map(|row| row.seq).collect::<Vec<_>>(), [1]);
    assert_eq!(rows[0].event.data, serde_json::json!("retained first line"));
    let gaps = view.read_event_gaps(THIRD_RUN).await.unwrap();
    assert_eq!(gaps.len(), 1);
    assert_eq!((gaps[0].after_seq, gaps[0].dropped), (1, 2));
}

#[tokio::test]
async fn p10_assembled_pause_holds_the_claim_gate_across_a_finish() {
    for sqlite in [false, true] {
        let fixture = Fixture::new(sqlite).await;
        let (selected, mut collector) = fixture.start(FIRST).await;
        let (finishing_run, mut other, finish) = fixture.launch(OTHER).await;
        fixture.select(FIRST).await;
        assert_eq!(line(&mut collector, "selected output"), Some(1));
        assert_eq!(line(&mut other, "finishing output"), Some(1));
        let (reached, sampled) = tokio::sync::oneshot::channel();
        let (release, waiting) = std::sync::mpsc::channel();
        let mut latch = Some((reached, waiting));
        collector.on_sample(Box::new(move |_, sampled| {
            if sampled {
                let (reached, waiting) = latch.take().unwrap();
                reached.send(()).unwrap();
                waiting.recv_timeout(WAIT).expect("permit the release");
            }
            Ok(())
        }));
        {
            let mut pause = std::pin::pin!(fixture.lifecycle.pause_goal(request()));
            tokio::select! {
                result = &mut pause => panic!("pause answered before its release sample: {result:?}"),
                ready = tokio::time::timeout(WAIT, sampled) => ready.unwrap().unwrap(),
            }
            // Probe before the other worker can contend for the gate and
            // make the claim wait on its finish.
            assert!(
                tokio::time::timeout(Duration::from_millis(30), fixture.lifecycle.admit_claim())
                    .await
                    .is_err(),
                "a claim passed the pause gate before the unrelated finish"
            );
            std::fs::write(fixture.root.path().join(format!("exit-{OTHER}")), b"").unwrap();
            let exited = fixture.root.path().join(format!("exited-{OTHER}"));
            tokio::time::timeout(WAIT, async {
                while !exited.exists() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("unrelated child exited while pause held the gate");
            let mut finishing = std::pin::pin!(finish.wait());
            assert!(
                tokio::time::timeout(Duration::from_millis(30), &mut finishing)
                    .await
                    .is_err()
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(30), fixture.lifecycle.admit_claim())
                    .await
                    .is_err()
            );
            release.send(()).unwrap();
            assert_eq!(
                tokio::time::timeout(WAIT, pause).await.unwrap().unwrap(),
                Outcome::Paused
            );
            tokio::time::timeout(WAIT, finishing)
                .await
                .unwrap()
                .unwrap();
        }
        drop((collector, other));
        let (_root, reopened) = fixture.reopen().await;
        let view = reopened.read(caller()).await.unwrap();
        assert!(view.read_leases().await.unwrap().is_empty());
        stored_line(view.as_ref(), &selected, "selected output").await;
        stored_line(view.as_ref(), &finishing_run, "finishing output").await;
        let row = view
            .get(EntityKind::Run, &finishing_run)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Succeeded));
    }
}

fn bound_finish(lease: &Lease) -> crate::container::finish_spool::port::FinishRecord {
    use crate::container::finish_spool::port::{DecisionContext, FinishPolicy, FinishRecord};
    use orch_core::store::finish::RunOutcome;

    FinishRecord {
        project: caller().project,
        run: lease.run.clone(),
        task: lease.task.clone(),
        agent: lease.agent.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        outcome: RunOutcome {
            status: RunStatus::Succeeded,
            finished_at: iso_from_epoch_ms(1),
            error: None,
            error_kind: None,
            tokens: None,
        },
        result: None,
        usage: Default::default(),
        last_event_number: None,
        event_gaps: Vec::new(),
        policy: FinishPolicy {
            decision: Some(DecisionContext::Ordinary),
            attempt: 1,
            max_attempts: 1,
            task_autonomous: false,
            remote_controlled: false,
            approval_policy: None,
            completion_override: None,
            local_accounting: false,
            runtime_ms: 0,
            remove_workspace: false,
            now_ms: 1,
            retry: None,
        },
    }
}
