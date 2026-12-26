//! Claim admission beside leases that startup left in place (R41, R35).
mod joined;
use super::*;
use crate::container::finish_spool::port::{
    FinishRecord, FinishSpool, FinishTraversal, Result as SpoolResult, SelectedFinish, Selection,
    SpoolError, TraversalStep,
};
use crate::orchestrator::claim_v2::{self, ClaimRequest, ClaimResult, Refusal};
use crate::orchestrator::lifecycle_v2::coordinator::tests::BoundProbe;
use crate::orchestrator::lifecycle_v2::coordinator::{
    BOUND_TEST, Blocked, Dispatch, Error, Outcome, rows,
};
use crate::orchestrator::lifecycle_v2::finish::owner::Failure as FinishFailure;
use crate::orchestrator::lifecycle_v2::outbound::tests as outbound;
use crate::orchestrator::lifecycle_v2::start::{PrepareOutcome, StartRequest, prepare_start};
use crate::peer_facade::runtime::Claimed;
use orch_core::store::retries::Retry;

/// Above Linux's `pid_max`, so no child that a test launches can be one of these.
const SURVIVOR: u32 = 5_000_000;
/// A recorded process whose observation fails.
const UNREADABLE: u32 = 5_000_001;
/// Above `pid_max` too, and no process: the host's own observation finds none.
const GONE: u32 = 4_999_999;
/// A live process recorded with the start identity that local evidence spells.
const BOUND: u32 = 5_000_002;
const BOUND_START: &str = "linux:synthetic-boot:1";

/// Real launches, with one synthetic process of an earlier generation alive.
struct Host(Arc<dyn HeldProcessManager>);

#[async_trait::async_trait]
impl HeldProcessManager for Host {
    async fn spawn_held(
        &self,
        admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        self.0.spawn_held(admission, request).await
    }
    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        match pid {
            SURVIVOR => Ok(Some(ProcessStart::from_recorded(IDENTITY).unwrap())),
            UNREADABLE => Err(orch_core::Error::other(OBSERVATION_FAULT)),
            BOUND => Ok(Some(ProcessStart::from_recorded(BOUND_START).unwrap())),
            _ => self.0.observe(pid),
        }
    }
    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        self.0.stop_identified(identity, grace).await
    }
}

/// The earlier generation: run `r1` of task `t1` and agent `a1` holds a lease,
/// and tasks `u1` to `u4` with agents `b1` to `b4` are free. `u2` and `u4` are
/// retries that are due.
struct Earlier {
    sqlite: bool,
    // Declaration order is drop order: every handle goes before the lock holder.
    storage: Arc<dyn Storage>,
    store: Option<Arc<SqliteStorage>>,
    authority: Authority,
    ports: NativeRuntimePorts,
    holder: Arc<DataDir>,
    fixture: diagnostic_fixture::Fixture,
}

impl Earlier {
    async fn new(sqlite: bool) -> Self {
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        std::fs::create_dir_all(fixture.root.path().join(".orchestry")).unwrap();
        let holder = real::data(&fixture.root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        let ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
        let earlier = Self {
            sqlite,
            storage,
            store,
            authority,
            ports,
            holder,
            fixture,
        };
        earlier.leased(1, SURVIVOR).await;
        earlier
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                for n in 1..=4 {
                    let due = n % 2 == 0;
                    let mut task = orch_core::test_support::make_task();
                    task.id = format!("u{n}");
                    task.status = if due {
                        TaskStatus::Retrying
                    } else {
                        TaskStatus::Todo
                    };
                    task.assignee = None;
                    task.attempts = u32::from(due);
                    task.max_attempts = 3;
                    task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                    unit.create(Entity::Task(Box::new(task)))?;
                    if due {
                        unit.put_retry(&Retry {
                            task: format!("u{n}"),
                            attempt: 2,
                            due_at: 0,
                            error: String::new(),
                        })?;
                    }
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = format!("b{n}");
                    agent.name = format!("free-{n}");
                    agent.adapter = "shell".into();
                    agent.status = AgentStatus::Idle;
                    agent.current_task = None;
                    agent.config.command = Some("printf x >> \"claimed-$ORCH_TASK_ID\"".into());
                    unit.create(Entity::Agent(Box::new(agent)))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        earlier
    }

    /// A running run `rN` with its lease and a recorded process.
    async fn leased(
        &self,
        n: usize,
        pid: u32,
    ) -> crate::container::finish_spool::port::FinishRecord {
        let id = format!("r{n}");
        let record = disposal_record_for(
            self.storage.as_ref(),
            "proj",
            &id,
            &format!("t{n}"),
            &format!("a{n}"),
        )
        .await;
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Run, &id)?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    unreachable!()
                };
                run.pid = Some(pid);
                run.process_start = Some(IDENTITY.into());
                unit.update(Entity::Run(run), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        record
    }

    /// Record run `r1` as `BOUND` and bind local evidence that names `ticks`.
    /// Seeded offline: the store itself reserves only agreeing evidence.
    async fn bind(&self, ticks: u64) {
        self.storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Run, "r1")?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    unreachable!()
                };
                run.pid = Some(BOUND);
                run.process_start = Some(BOUND_START.into());
                unit.update(Entity::Run(run), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let view = self.storage.read(caller()).await.unwrap();
        let binding = RestartBinding {
            lease: view.read_lease("t1").await.unwrap().unwrap(),
            session: self.authority.session.sequence,
            evidence: ExecutionIdentity::Local {
                boot_id: "synthetic-boot".into(),
                pid: BOUND,
                start_ticks: ticks,
            },
        };
        drop(view);
        let (holder, sqlite) = (self.holder.clone(), self.sqlite);
        tokio::task::spawn_blocking(move || seed_offline_binding(&holder, sqlite, &binding))
            .await
            .unwrap();
    }

    /// Name run `r1` by a pending start, so that the pending-start pass judges it.
    async fn pending_start(&self) {
        self.storage
            .transaction(caller(), Lane::Entities, |unit| {
                unit.add_intent(&IntentPayload::ProcessStart { run: "r1".into() }, 1)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn add_intent(&self, intent: IntentPayload) {
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.add_intent(&intent, 1)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// A pending removal of `task` with no ticket in any process (E451).
    async fn leftover(&self, task: &str) {
        self.add_intent(IntentPayload::WorkspaceRemove { task: task.into() })
            .await;
    }

    /// Restart over the same data. `r41` selects the composition that judges
    /// unfinished runs; the other one only replays finishes.
    async fn restart(self, r41: bool, cap: usize) -> Started {
        let Self {
            sqlite,
            storage,
            store,
            authority,
            ports,
            holder,
            fixture,
        } = self;
        let prior = authority.session.sequence;
        if let Some(store) = store {
            store.close().await.unwrap();
        }
        drop((storage, authority, holder));
        let holder = real::data(&fixture.root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        assert_eq!(authority.session.previous, Some(prior));
        let authority = Arc::new(authority);
        let storage = authority.storage(&caller()).unwrap();
        let (manager, _work, seal) = held_manager(fixture.root.path());
        let mut config = orch_domain::default_config();
        config.scheduling.max_concurrent_agents = cap;
        let deps = Dependencies {
            storage: storage.clone(),
            caller: caller(),
            scratch: fixture.scratch.clone(),
            process: Arc::new(Host(manager.clone())),
            factory: Arc::new(factory_for(ports.process, manager, 2)),
            admission: Arc::new(NoopSpawnAdmission),
            workspace: ports.workspace,
            config,
            normal: None,
            inbound: None,
            templates: ports.templates,
            skills: Arc::new(FakeSkillLoader::new()),
            clock: Arc::new(FixedClock::at(100)),
            ids: Arc::new(SeqIdGenerator::new()),
            events: Arc::new(crate::events::EventBus::new()),
            drop_completion_workspace: false,
        };
        let runtime = if r41 {
            Runtime::new_bound_r41(deps, ports.spool, authority.clone()).await
        } else {
            Runtime::new_bound(deps, ports.spool, authority.clone()).await
        }
        .unwrap();
        Started {
            runtime,
            storage,
            _authority: authority,
            store,
            _holder: holder,
            _seal: Box::new(seal),
            fixture,
        }
    }
}

#[derive(Debug, PartialEq)]
struct Footprint {
    records: Vec<Record>,
    leases: Vec<Lease>,
    retries: [Option<Retry>; 2],
    intents: Vec<Intent>,
}

struct Started {
    runtime: Runtime,
    storage: Arc<dyn Storage>,
    _authority: Arc<Authority>,
    store: Option<Arc<SqliteStorage>>,
    _holder: Arc<DataDir>,
    /// Native launches stay admitted while this lives.
    _seal: Box<dyn std::any::Any + Send>,
    fixture: diagnostic_fixture::Fixture,
}

impl Started {
    async fn offer(
        &self,
        task: &str,
        agent: &str,
    ) -> std::result::Result<super::super::super::Job, Error> {
        self.runtime
            .dispatch(Dispatch {
                task: task.into(),
                agent: agent.into(),
                key: format!("synthetic-claim-{task}-{agent}"),
                explicit: false,
            })
            .await
    }

    /// Dispatch, wait for the worker and join it. A refusal stores no key.
    async fn run(&self, task: &str, agent: &str) -> Arc<std::result::Result<Outcome, Error>> {
        let outcome = self
            .offer(task, agent)
            .await
            .unwrap_or_else(|error| panic!("{task}/{agent} refused: {error:?}"))
            .wait()
            .await
            .unwrap();
        self.runtime.drain().await;
        outcome
    }

    async fn assert_runs(&self, task: &str, agent: &str, attempts: u32) {
        let outcome = self.run(task, agent).await;
        assert!(
            matches!(outcome.as_ref(), Ok(Outcome::Finished(_))),
            "{task}/{agent}: {outcome:?}"
        );
        let Entity::Task(stored) = self.row(EntityKind::Task, task).await.entity else {
            unreachable!()
        };
        assert_eq!(stored.attempts, attempts, "{task}");
        assert!(
            self.fixture
                .root
                .path()
                .join(format!("claimed-{task}"))
                .exists(),
            "{task} never ran"
        );
    }

    async fn assert_blocked(&self, task: &str, agent: &str) {
        let outcome = self.run(task, agent).await;
        assert!(
            matches!(outcome.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
            "{task}/{agent}: {outcome:?}"
        );
    }

    /// Both admission paths refuse every claim.
    async fn assert_stopped(&self) {
        self.assert_blocked("u1", "b1").await;
        assert!(matches!(
            self.runtime.admit_claim().await.unwrap(),
            Err(Blocked::Recovery)
        ));
    }

    /// Claim on the path that launches no child, under its admission guard.
    async fn claim(&self, task: &str, agent: &str, due: bool) -> ClaimResult {
        let _guard = self.runtime.admit_claim().await.unwrap().expect("admitted");
        let request = ClaimRequest {
            task_id: task.into(),
            task_revision: self.row(EntityKind::Task, task).await.revision,
            agent_id: agent.into(),
            agent_revision: self.row(EntityKind::Agent, agent).await.revision,
            run_id: format!("claimed-{task}-{agent}"),
            now_ms: 100,
        };
        if due {
            claim_v2::claim_due_retry(self.storage.as_ref(), caller(), request).await
        } else {
            claim_v2::claim(self.storage.as_ref(), caller(), request).await
        }
        .unwrap()
    }

    async fn outbound(&self, task: &str) -> orch_core::store::Result<Claimed> {
        let _guard = self.runtime.admit_claim().await.unwrap().expect("admitted");
        let task = self.row(EntityKind::Task, task).await;
        let run = format!("outbound-{}", task.entity.id());
        let session = self._authority.session.clone();
        let sqlite = self.store.is_some();
        self.storage
            .transaction(caller(), Lane::Claims, move |unit| {
                outbound::reserve_with_readback(unit, &session, &task, &run, sqlite)
            })
            .await
    }

    /// The local start's claim transaction, which launches nothing.
    async fn start(&self, task: &str, agent: &str) -> PrepareOutcome {
        use orch_core::process::SpawnAdmission as _;
        let request = StartRequest {
            selection: ClaimRequest {
                task_id: task.into(),
                task_revision: self.row(EntityKind::Task, task).await.revision,
                agent_id: agent.into(),
                agent_revision: self.row(EntityKind::Agent, agent).await.revision,
                run_id: format!("started-{task}"),
                now_ms: 100,
            },
            explicit: false,
            key: format!("synthetic-start-{task}"),
            request_sha256: "a".repeat(64),
        };
        prepare_start(
            self.storage.as_ref(),
            caller(),
            request,
            NoopSpawnAdmission.reserve().await,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap()
    }

    async fn row(&self, kind: EntityKind, id: &str) -> Record {
        let view = self.storage.read(caller()).await.unwrap();
        view.get(kind, id).await.unwrap().unwrap()
    }

    /// Every row and the lease of the survivor.
    async fn survivor(&self) -> ([Record; 3], Option<Lease>) {
        let rows = [
            self.row(EntityKind::Run, "r1").await,
            self.row(EntityKind::Task, "t1").await,
            self.row(EntityKind::Agent, "a1").await,
        ];
        let view = self.storage.read(caller()).await.unwrap();
        (rows, view.read_lease("t1").await.unwrap())
    }

    async fn release(&self, task: &str) {
        let task = task.to_owned();
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let lease = unit.get_lease(&task)?.unwrap();
                unit.release_lease(&task, &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn set_run_cap(&self, cap: usize) {
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let entry = Entity::Config(orch_core::store::ConfigEntry {
                    key: "run_cap".into(),
                    value: cap.to_string(),
                });
                match unit.get(EntityKind::Config, "run_cap")? {
                    Some(row) => unit.update(entry, row.revision)?,
                    None => unit.create(entry)?,
                };
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn remaining(&self) -> usize {
        self.runtime.drain().await.restart_remaining
    }

    /// The pending removals the Owner counts, from a complete inventory.
    async fn unowned(&self) -> usize {
        let report = self.runtime.finish.report().await;
        assert!(!report.inventory_incomplete);
        report.unowned_removals
    }

    /// Everything a claim can write, so a refusal can be shown to leave none.
    async fn footprint(&self) -> Footprint {
        let view = self.storage.read(caller()).await.unwrap();
        let mut records = Vec::new();
        for filter in [
            Filter::Tasks {
                status: None,
                goal: None,
            },
            Filter::Agents,
            Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
        ] {
            records.extend(rows(view.as_ref(), filter).await.unwrap());
        }
        Footprint {
            records,
            leases: view.read_leases().await.unwrap(),
            retries: [
                view.read_retry("u2").await.unwrap(),
                view.read_retry("u4").await.unwrap(),
            ],
            intents: view.read_pending_intents(0, 1_000).await.unwrap(),
        }
    }

    async fn set_task(&self, id: &str, status: TaskStatus, attempts: u32) {
        let id = id.to_owned();
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Task, &id)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    unreachable!()
                };
                task.status = status;
                task.attempts = attempts;
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn close(self) {
        assert_eq!(self.runtime.shutdown().await.failed, 0);
        drop((self.runtime, self.storage, self._authority));
        if let Some(store) = self.store {
            store.close().await.unwrap();
        }
    }
}

async fn unrelated_work_beside_a_survivor(sqlite: bool) {
    for pending in [false, true] {
        let earlier = Earlier::new(sqlite).await;
        if pending {
            earlier.pending_start().await;
        }
        let started = earlier.restart(true, 6).await;
        let survivor = started.survivor().await;

        // Local dispatch: an ordinary task and a due retry.
        started.assert_runs("u1", "b1", 1).await;
        started.assert_runs("u2", "b2", 2).await;
        // The path that launches no child.
        assert!(matches!(
            started.claim("u3", "b3", false).await,
            ClaimResult::Reserved { .. }
        ));
        assert!(matches!(
            started.claim("u4", "b4", true).await,
            ClaimResult::Reserved { .. }
        ));

        assert_eq!(started.survivor().await, survivor, "pending={pending}");
        assert_eq!(started.remaining().await, 1);
        started.close().await;
    }
}

#[tokio::test]
async fn file_unrelated_work_is_claimed_beside_a_live_survivor() {
    unrelated_work_beside_a_survivor(false).await;
}

#[tokio::test]
async fn sqlite_unrelated_work_is_claimed_beside_a_live_survivor() {
    unrelated_work_beside_a_survivor(true).await;
}

/// Edit task `t1` and agent `a1` so that only the lease still protects them.
async fn loosen_rows(
    started: &Started,
    task: &str,
    agent: &str,
    status: TaskStatus,
    attempts: u32,
) {
    let (task, agent) = (task.to_owned(), agent.to_owned());
    started
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Task, &task)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.status = status;
            task.attempts = attempts;
            task.assignee = None;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.update(Entity::Task(task), row.revision)?;
            let row = unit.get(EntityKind::Agent, &agent)?.unwrap();
            let Entity::Agent(mut agent) = row.entity else {
                unreachable!()
            };
            agent.status = AgentStatus::Idle;
            agent.current_task = None;
            agent.adapter = "shell".into();
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn survivor_keeps_its_task_and_agent(sqlite: bool) {
    let started = Earlier::new(sqlite).await.restart(true, 6).await;
    started.assert_blocked("t1", "b1").await;
    started.assert_blocked("u1", "a1").await;

    loosen_rows(&started, "t1", "a1", TaskStatus::Todo, 1).await;
    let survivor = started.survivor().await;
    let lease = survivor.1.clone().expect("survivor lease");
    started.assert_blocked("t1", "b1").await;
    started.assert_blocked("u1", "a1").await;
    for (task, agent, due) in [("t1", "b1", false), ("u1", "a1", false), ("u2", "a1", true)] {
        assert_eq!(
            started.claim(task, agent, due).await,
            ClaimResult::Refused(Refusal::Held(lease.clone())),
            "{task}/{agent}"
        );
    }
    assert_eq!(started.survivor().await, survivor);

    // A spent retry budget must not reach the exhaustion writer, whose refusal
    // of a leased task would stop all admission.
    loosen_rows(&started, "t1", "a1", TaskStatus::Retrying, 3).await;
    let survivor = started.survivor().await;
    started.assert_blocked("t1", "b1").await;
    assert_eq!(started.survivor().await, survivor);

    started.assert_runs("u1", "b1", 1).await;
    assert_eq!(started.remaining().await, 1);
    started.close().await;
}

#[tokio::test]
async fn file_a_live_survivor_keeps_its_own_task_and_agent() {
    survivor_keeps_its_task_and_agent(false).await;
}

#[tokio::test]
async fn sqlite_a_live_survivor_keeps_its_own_task_and_agent() {
    survivor_keeps_its_task_and_agent(true).await;
}

async fn survivor_is_charged_once(sqlite: bool) {
    // The daemon's worker bound is the project's stored limit (T21-O1). The
    // configured number above it must not be what refuses.
    let started = Earlier::new(sqlite).await.restart(true, 6).await;
    started.set_run_cap(2).await;
    let guard = started
        .runtime
        .admit_claim()
        .await
        .unwrap()
        .expect("admitted");
    let first = started.offer("u1", "b1").await.expect("one free slot");
    assert!(matches!(
        started.offer("u2", "b2").await,
        Err(Error::Stopped)
    ));
    drop(guard);
    let outcome = first.wait().await.unwrap();
    assert!(
        matches!(outcome.as_ref(), Ok(Outcome::Finished(_))),
        "{outcome:?}"
    );
    started.runtime.drain().await;
    // The finished worker's slot is free again, and only that one.
    started.assert_runs("u2", "b2", 2).await;

    // The owner's project cap counts the survivor's lease once.
    started.set_run_cap(1).await;
    let capped = started.run("u3", "b3").await;
    assert!(
        matches!(capped.as_ref(), Ok(Outcome::AtCapacity)),
        "{capped:?}"
    );
    started.set_run_cap(2).await;
    started.assert_runs("u3", "b3", 1).await;
    started.close().await;

    // A survivor alone can fill the limit, and its removal frees the slot.
    // With no worker in flight the claiming writer answers, not the daemon.
    let started = Earlier::new(sqlite).await.restart(true, 6).await;
    started.set_run_cap(1).await;
    let full = started.run("u1", "b1").await;
    assert!(matches!(full.as_ref(), Ok(Outcome::AtCapacity)), "{full:?}");
    started.release("t1").await;
    started.assert_runs("u1", "b1", 1).await;
    started.close().await;
}

#[tokio::test]
async fn file_a_live_survivor_is_charged_once_against_capacity() {
    survivor_is_charged_once(false).await;
}

#[tokio::test]
async fn sqlite_a_live_survivor_is_charged_once_against_capacity() {
    survivor_is_charged_once(true).await;
}

async fn count_follows_lease_removal(sqlite: bool) {
    // Replay alone clears no lease: it stops every claim until it is gone.
    let started = Earlier::new(sqlite).await.restart(false, 6).await;
    assert_eq!(started.remaining().await, 1);
    started.assert_stopped().await;
    started.release("t1").await;
    assert_eq!(started.remaining().await, 0);
    started.assert_runs("u1", "b1", 1).await;
    started.close().await;

    let started = Earlier::new(sqlite).await.restart(true, 6).await;
    assert_eq!(started.remaining().await, 1);
    loosen_rows(&started, "t1", "a1", TaskStatus::Todo, 1).await;
    started.assert_blocked("u1", "a1").await;
    started.release("t1").await;
    assert_eq!(started.remaining().await, 0);
    assert!(matches!(
        started.claim("u1", "a1", false).await,
        ClaimResult::Reserved { .. }
    ));
    // This generation's own lease is not an earlier one.
    assert_eq!(started.remaining().await, 0);
    started.close().await;
}

#[tokio::test]
async fn file_the_restart_count_follows_a_lease_removal() {
    count_follows_lease_removal(false).await;
}

#[tokio::test]
async fn sqlite_the_restart_count_follows_a_lease_removal() {
    count_follows_lease_removal(true).await;
}

async fn unresolved_lease_stops_every_claim(sqlite: bool) {
    let earlier = Earlier::new(sqlite).await;
    earlier.leased(9, UNREADABLE).await;
    let started = earlier.restart(true, 6).await;
    assert_eq!(started.remaining().await, 2);
    started.assert_stopped().await;
    // A second recovery pass must not turn an uncleared lease into a survivor,
    // nor forget the one already matched.
    started.runtime.recover_startup_r41().await.unwrap();
    started.assert_stopped().await;

    started.release("t9").await;
    assert_eq!(started.remaining().await, 1);
    started.assert_runs("u1", "b1", 1).await;
    started.assert_blocked("t1", "b2").await;
    started.close().await;
}

#[tokio::test]
async fn file_an_uncleared_lease_still_stops_every_claim() {
    unresolved_lease_stops_every_claim(false).await;
}

#[tokio::test]
async fn sqlite_an_uncleared_lease_still_stops_every_claim() {
    unresolved_lease_stops_every_claim(true).await;
}

async fn contradicted_binding_is_no_survivor(sqlite: bool) {
    for pending in [false, true] {
        for agrees in [true, false] {
            let earlier = Earlier::new(sqlite).await;
            earlier.bind(if agrees { 1 } else { 2 }).await;
            if pending {
                earlier.pending_start().await;
            }
            let started = earlier.restart(true, 6).await;
            let survivor = started.survivor().await;
            if agrees {
                started.assert_runs("u1", "b1", 1).await;
            } else {
                started.assert_stopped().await;
            }
            assert_eq!(started.remaining().await, 1, "pending={pending}");
            assert_eq!(started.survivor().await, survivor, "pending={pending}");
            started.close().await;
        }
    }
}

#[tokio::test]
async fn file_a_contradicted_binding_is_not_a_survivor() {
    contradicted_binding_is_no_survivor(false).await;
}

#[tokio::test]
async fn sqlite_a_contradicted_binding_is_not_a_survivor() {
    contradicted_binding_is_no_survivor(true).await;
}

async fn parked_finish_stops_every_claim(sqlite: bool) {
    // A leftover removal alone holds only its own task (E451); it must not
    // loosen the parked finish's hold on every other one.
    for leftover in [false, true] {
        let earlier = Earlier::new(sqlite).await;
        if leftover {
            earlier.leftover("u3").await;
        }
        let mut parked = earlier.leased(9, SURVIVOR).await;
        parked.lineage = "earlier-synthetic-lineage".into();
        earlier.ports.spool.persist(parked).await.unwrap();
        let started = earlier.restart(true, 6).await;
        started.assert_stopped().await;

        // Without its lease, only the parked finish stands, beside the survivor.
        started.release("t9").await;
        assert_eq!(started.remaining().await, 1);
        let before = started.footprint().await;
        started.assert_stopped().await;
        assert!(matches!(
            started.runtime.admit_task_claim("u1").await.unwrap(),
            Err(Blocked::Recovery)
        ));
        assert_eq!(started.footprint().await, before, "leftover={leftover}");
        assert_eq!(started.unowned().await, usize::from(leftover));
        started.close().await;
    }
}

#[tokio::test]
async fn file_a_parked_finish_stops_every_claim_beside_a_survivor() {
    parked_finish_stops_every_claim(false).await;
}

#[tokio::test]
async fn sqlite_a_parked_finish_stops_every_claim_beside_a_survivor() {
    parked_finish_stops_every_claim(true).await;
}

async fn repeat_pending_judgment_discards_old_match(sqlite: bool) {
    let earlier = Earlier::new(sqlite).await;
    earlier.bind(1).await;
    earlier.pending_start().await;
    let started = earlier.restart(true, 6).await;
    assert!(started.runtime.admit_claim().await.unwrap().is_ok());
    let original = started.survivor().await;
    let binding = read_binding(started.storage.as_ref()).await.unwrap();

    // The current observation still matches the recorded process, but the
    // unchanged binding disagrees. The exact lease and pending intent survive.
    started
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Run, "r1")?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                unreachable!()
            };
            run.pid = Some(SURVIVOR);
            run.process_start = Some(IDENTITY.into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    let contradicted = started.survivor().await;
    assert_eq!(contradicted.1, original.1);
    started.runtime.recover_startup_r41().await.unwrap();
    started.assert_stopped().await;
    assert_eq!(started.remaining().await, 1);
    assert_eq!(started.survivor().await, contradicted);
    assert_eq!(read_binding(started.storage.as_ref()).await, Some(binding));
    started.close().await;
}

#[tokio::test]
async fn file_repeated_pending_judgment_discards_an_obsolete_match() {
    repeat_pending_judgment_discards_old_match(false).await;
}

#[tokio::test]
async fn sqlite_repeated_pending_judgment_discards_an_obsolete_match() {
    repeat_pending_judgment_discards_old_match(true).await;
}

async fn outbound_refuses_held_exhaustion(sqlite: bool) {
    let started = Earlier::new(sqlite).await.restart(true, 6).await;
    loosen_rows(&started, "t1", "a1", TaskStatus::Retrying, 3).await;
    started
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.put_retry(&Retry {
                task: "t1".into(),
                attempt: 4,
                due_at: 0,
                error: String::new(),
            })
        })
        .await
        .unwrap();
    let survivor = started.survivor().await;
    let outcome = started.outbound("t1").await.unwrap();
    assert!(
        matches!(
            &outcome,
            Claimed::Refused(Refusal::Held(lease)) if Some(lease) == survivor.1.as_ref()
        ),
        "{outcome:?}"
    );
    assert_eq!(started.survivor().await, survivor);
    assert_eq!(started.remaining().await, 1);
    started.close().await;
}

#[tokio::test]
async fn file_outbound_refuses_a_held_task_before_exhaustion() {
    outbound_refuses_held_exhaustion(false).await;
}

#[tokio::test]
async fn sqlite_outbound_refuses_a_held_task_before_exhaustion() {
    outbound_refuses_held_exhaustion(true).await;
}

/// A full local limit refuses no peer's run (T21-O1): the survivor holds the one
/// place, the reservation is made all the same, and the remote agent's own
/// lease is what refuses it a second task.
async fn outbound_is_not_refused_by_a_full_local_limit(sqlite: bool) {
    for task in ["u1", "u2"] {
        let started = Earlier::new(sqlite).await.restart(true, 6).await;
        started.set_run_cap(1).await;
        let before = started.row(EntityKind::Task, task).await;
        let made = started.outbound(task).await;
        if sqlite {
            let Claimed::Created(created) = made.unwrap() else {
                panic!("the local limit holds no peer's run back");
            };
            assert_eq!(created.lease.task, task);
            let replay = started.outbound(task).await.unwrap();
            assert!(matches!(replay, Claimed::Replay(Some(run)) if run == created.lease.run));
            let second = started.outbound("u3").await.unwrap();
            assert!(
                matches!(second, Claimed::Refused(Refusal::Held(_))),
                "{second:?}"
            );
        } else {
            // The file reference has no peer reservation port. Reaching its
            // refusal shows that the limit let it pass, and the unit rolls back.
            assert!(matches!(made, Err(StoreError::StaleEpoch)), "{made:?}");
            assert_eq!(started.row(EntityKind::Task, task).await, before);
            let view = started.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_leases().await.unwrap().len(), 1);
            assert!(
                view.get(EntityKind::Run, &format!("outbound-{task}"))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        started.close().await;
    }
}

/// Five leases beside the survivor's, six in all.
async fn hold_five_more(started: &Started) {
    started
        .storage
        .transaction(caller(), Lane::Claims, |unit| {
            for n in 1..6 {
                let new = orch_core::store::leases::NewLease {
                    task: format!("held-{n}"),
                    agent: format!("held-agent-{n}"),
                    run: format!("held-run-{n}"),
                };
                assert!(matches!(
                    unit.claim_lease(&new, 100)?,
                    orch_core::store::leases::ClaimOutcome::Granted(_)
                ));
            }
            Ok(())
        })
        .await
        .unwrap();
}

/// The limit counts local runs only (T21-O1), with nothing stored and with a
/// stored six. Beside six local runs a peer's run is reserved. While it is held
/// the sixth local start still fits, the seventh is refused, and a stored twelve
/// takes it.
async fn outbound_is_outside_the_limit_of_six(sqlite: bool) {
    for stored in [None, Some(6)] {
        let started = Earlier::new(sqlite).await.restart(true, 12).await;
        if let Some(cap) = stored {
            started.set_run_cap(cap).await;
        }
        // Six local runs, the survivor's among them.
        hold_five_more(&started).await;
        let peer = started.outbound("u1").await;
        if !sqlite {
            // As above: past the limit, and no peer's run can be held here.
            assert!(matches!(peer, Err(StoreError::StaleEpoch)), "{peer:?}");
            assert!(matches!(
                started.start("u3", "b3").await,
                PrepareOutcome::AtCapacity
            ));
            started.close().await;
            continue;
        }
        assert!(matches!(peer, Ok(Claimed::Created(_))), "{peer:?}");
        assert!(
            matches!(started.start("u3", "b3").await, PrepareOutcome::AtCapacity),
            "a seventh local run, {stored:?}"
        );
        // Five local runs and the peer's: six leases, one local place free.
        started.release("held-5").await;
        assert!(
            matches!(started.start("u3", "b3").await, PrepareOutcome::Prepared(_)),
            "the peer's run takes no local place, {stored:?}"
        );
        assert!(
            matches!(started.start("u4", "b4").await, PrepareOutcome::AtCapacity),
            "a seventh local run beside the peer's, {stored:?}"
        );
        started.set_run_cap(12).await;
        assert!(
            matches!(started.start("u4", "b4").await, PrepareOutcome::Prepared(_)),
            "a stored twelve takes the seventh, {stored:?}"
        );
        started.close().await;
    }
}

#[tokio::test]
async fn file_outbound_is_outside_the_limit_of_six() {
    outbound_is_outside_the_limit_of_six(false).await;
}

#[tokio::test]
async fn sqlite_outbound_is_outside_the_limit_of_six() {
    outbound_is_outside_the_limit_of_six(true).await;
}

#[tokio::test]
async fn file_outbound_is_not_refused_by_a_full_local_limit() {
    outbound_is_not_refused_by_a_full_local_limit(false).await;
}

#[tokio::test]
async fn sqlite_outbound_is_not_refused_by_a_full_local_limit() {
    outbound_is_not_refused_by_a_full_local_limit(true).await;
}

/// E451: a pending removal with no ticket in this process is counted and holds
/// only its own task. `u3` (todo) and `u4` (a due retry) are left with one each.
async fn leftover_removal_holds_only_its_own_task(sqlite: bool) {
    let earlier = Earlier::new(sqlite).await;
    earlier.leftover("u3").await;
    earlier.leftover("u4").await;
    // Beside them, a start whose process is gone is still settled.
    earlier.leased(9, GONE).await;
    earlier
        .add_intent(IntentPayload::ProcessStart { run: "r9".into() })
        .await;
    let started = earlier.restart(true, 6).await;
    assert_eq!(started.unowned().await, 2);
    assert_eq!(
        started.remaining().await,
        1,
        "only the survivor's lease stays"
    );

    let before = started.footprint().await;
    for (task, agent) in [("u3", "b3"), ("u4", "b4")] {
        started.assert_blocked(task, agent).await;
        assert!(
            matches!(
                started.runtime.admit_task_claim(task).await.unwrap(),
                Err(Blocked::Recovery)
            ),
            "{task}"
        );
    }
    assert_eq!(
        started.footprint().await,
        before,
        "a refusal writes nothing"
    );

    // Neither an explicit rerun nor a spent retry budget gets past it; the
    // latter would otherwise reach the exhaustion writer.
    started.set_task("u3", TaskStatus::Failed, 1).await;
    started.set_task("u4", TaskStatus::Retrying, 3).await;
    let before = started.footprint().await;
    let rerun = started
        .runtime
        .dispatch(Dispatch {
            task: "u3".into(),
            agent: "b3".into(),
            key: "synthetic-leftover-rerun".into(),
            explicit: true,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        matches!(rerun.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
        "{rerun:?}"
    );
    started.assert_blocked("u4", "b4").await;
    assert_eq!(
        started.footprint().await,
        before,
        "a refusal writes nothing"
    );
    for task in ["u3", "u4"] {
        let marker = started.fixture.root.path().join(format!("claimed-{task}"));
        assert!(!marker.exists(), "{task} ran");
    }

    // Unrelated work is claimed on both paths, with the refused tasks' agents.
    started.assert_runs("u1", "b3", 1).await;
    drop(
        started
            .runtime
            .admit_task_claim("u2")
            .await
            .unwrap()
            .expect("an unrelated task is admitted"),
    );
    assert!(matches!(
        started.claim("u2", "b4", true).await,
        ClaimResult::Reserved { .. }
    ));
    assert_eq!(started.unowned().await, 2, "reported, never removed");
    started.assert_blocked("u3", "b1").await;
    started.close().await;
}

#[tokio::test]
async fn file_a_leftover_removal_holds_only_its_own_task() {
    leftover_removal_holds_only_its_own_task(false).await;
}

#[tokio::test]
async fn sqlite_a_leftover_removal_holds_only_its_own_task() {
    leftover_removal_holds_only_its_own_task(true).await;
}

/// E464: the exhaustion writer fails its task for good and asks for no removal,
/// so nothing holds that task's workspace and an explicit rerun is claimed.
async fn exhaustion_leaves_no_removal_to_hold_its_task(sqlite: bool) {
    let started = Earlier::new(sqlite).await.restart(true, 6).await;
    started.set_task("u4", TaskStatus::Retrying, 3).await;
    let exhausted = started.run("u4", "b4").await;
    assert!(
        matches!(exhausted.as_ref(), Ok(Outcome::Exhausted(1))),
        "{exhausted:?}"
    );

    started.assert_runs("u1", "b1", 1).await;
    assert_eq!(started.unowned().await, 0);
    let rerun = started
        .runtime
        .dispatch(Dispatch {
            task: "u4".into(),
            agent: "b4".into(),
            key: "synthetic-exhausted-rerun".into(),
            explicit: true,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        matches!(rerun.as_ref(), Ok(Outcome::Finished(_))),
        "{rerun:?}"
    );
    started.runtime.drain().await;
    assert!(started.fixture.root.path().join("claimed-u4").exists());
    started.close().await;
}

#[tokio::test]
async fn file_an_exhaustion_leaves_no_removal_to_hold_its_task() {
    exhaustion_leaves_no_removal_to_hold_its_task(false).await;
}

#[tokio::test]
async fn sqlite_an_exhaustion_leaves_no_removal_to_hold_its_task() {
    exhaustion_leaves_no_removal_to_hold_its_task(true).await;
}

/// Arms the store when the first finish is published, so that the refusal
/// meets that finish's own submission. `unwritable` also fails every
/// publication.
struct ArmOnPersist {
    inner: Arc<dyn FinishSpool>,
    gate: Arc<Gate>,
    armed: AtomicBool,
    unwritable: bool,
}

#[async_trait::async_trait]
impl FinishSpool for ArmOnPersist {
    async fn persist(&self, finish: FinishRecord) -> SpoolResult<()> {
        self.gate.published.lock().unwrap().push(finish.run.clone());
        if !self.armed.swap(true, Ordering::SeqCst) {
            self.gate.arm();
        }
        if self.unwritable {
            return Err(SpoolError::Unavailable);
        }
        self.inner.persist(finish).await
    }
    async fn select(&self) -> SpoolResult<Selection> {
        self.inner.select().await
    }
    async fn traverse(&self, cursor: &FinishTraversal) -> SpoolResult<TraversalStep> {
        self.inner.traverse(cursor).await
    }
    async fn select_exact(
        &self,
        finish: FinishRecord,
    ) -> SpoolResult<Option<Arc<dyn SelectedFinish>>> {
        self.inner.select_exact(finish).await
    }
}

/// A probe that puts the gated store and the short budget under the next bound
/// runtime, and arms the store at the first publication when `arm` says how
/// publications behave.
fn gated(gate: &Arc<Gate>, arm: Option<bool>) -> Arc<BoundProbe> {
    let gate = gate.clone();
    BoundProbe::installing(
        move |deps, spool| {
            deps.storage = Arc::new(Refusing {
                inner: deps.storage.clone(),
                gate: gate.clone(),
            });
            match arm {
                Some(unwritable) => Arc::new(ArmOnPersist {
                    inner: spool,
                    gate,
                    armed: AtomicBool::new(false),
                    unwritable,
                }),
                None => spool,
            }
        },
        |runtime| shorten(&runtime.finish),
    )
}

fn spool_file(started: &Started, run: &str) -> std::path::PathBuf {
    let dir = started.fixture.root.path().join("finish-data/spool/finish");
    dir.join(finish_file_name("proj", run))
}

async fn lease(started: &Started, task: &str) -> Option<Lease> {
    let view = started.storage.read(caller()).await.unwrap();
    view.read_lease(task).await.unwrap()
}

async fn parked_rows(started: &Started, lease: &Lease) -> [Record; 3] {
    [
        started.row(EntityKind::Run, &lease.run).await,
        started.row(EntityKind::Task, &lease.task).await,
        started.row(EntityKind::Agent, &lease.agent).await,
    ]
}

async fn a_start_holds_only_the_parked_task(sqlite: bool) {
    let earlier = Earlier::new(sqlite).await;
    let (spent, other) = traversal_order(5, 6);
    let held = earlier.leased(spent, GONE).await;
    let applied = earlier.leased(other, GONE).await;
    earlier.ports.spool.persist(held.clone()).await.unwrap();
    earlier.ports.spool.persist(applied.clone()).await.unwrap();
    let gate = Arc::new(Gate::default());
    gate.arm();
    let started = BOUND_TEST
        .scope(gated(&gate, None), earlier.restart(true, 6))
        .await;

    let kept = lease(&started, &held.task).await.expect("parked lease");
    assert_eq!(lease(&started, &applied.task).await, None);
    assert!(!spool_file(&started, &applied.run).exists());
    let bytes = std::fs::read(spool_file(&started, &held.run)).unwrap();
    let drained = started.runtime.drain().await;
    assert_eq!(drained.restart_remaining, 2);
    let report = drained.finish;
    assert_eq!(
        (report.retry_spent, report.pending, report.kept_runs),
        (1, 1, 1)
    );
    assert!(report.claims_allowed());

    loosen_rows(&started, &held.task, &held.agent, TaskStatus::Retrying, 3).await;
    let before = parked_rows(&started, &kept).await;
    started.assert_blocked(&held.task, "b1").await;
    assert_eq!(parked_rows(&started, &kept).await, before);

    // Unrelated work is claimed on both admission paths, more than once.
    started.assert_runs("u1", "b1", 1).await;
    started.assert_runs("u2", "b2", 2).await;
    assert!(matches!(
        started.claim("u3", "b3", false).await,
        ClaimResult::Reserved { .. }
    ));
    // The parked run keeps its own agent and task through its lease.
    assert_eq!(
        started.claim("u4", &format!("a{spent}"), true).await,
        ClaimResult::Refused(Refusal::Held(kept.clone()))
    );
    assert!(!matches!(
        started.claim(&held.task, "b4", false).await,
        ClaimResult::Reserved { .. }
    ));
    assert_eq!(lease(&started, &held.task).await, Some(kept.clone()));
    assert_eq!(
        std::fs::read(spool_file(&started, &held.run)).unwrap(),
        bytes
    );
    assert_eq!(started.remaining().await, 2);
    started.release(&held.task).await;
    assert_eq!(started.remaining().await, 1);
    started.close().await;
}

#[tokio::test]
async fn file_a_start_holds_only_the_parked_task() {
    a_start_holds_only_the_parked_task(false).await;
}

#[tokio::test]
async fn sqlite_a_start_holds_only_the_parked_task() {
    a_start_holds_only_the_parked_task(true).await;
}

#[tokio::test]
async fn a_spent_file_with_a_different_fence_keeps_both_admissions_closed() {
    for sqlite in [false, true] {
        for wrong_lineage in [false, true] {
            let earlier = Earlier::new(sqlite).await;
            let mut record = earlier.leased(5, GONE).await;
            if wrong_lineage {
                record.lineage = "earlier-synthetic-lineage".into();
            } else {
                record.epoch += 1;
            }
            earlier.ports.spool.persist(record.clone()).await.unwrap();
            let gate = Arc::new(Gate::default());
            gate.arm();
            let started = BOUND_TEST
                .scope(gated(&gate, None), earlier.restart(true, 6))
                .await;
            let durable = lease(&started, &record.task).await.unwrap();
            assert_eq!(started.remaining().await, 2);
            started.assert_stopped().await;
            assert_eq!(lease(&started, &record.task).await, Some(durable));
            assert!(spool_file(&started, &record.run).exists());
            assert_eq!(gate.submissions.load(Ordering::SeqCst), 1);
            started.close().await;
        }
    }
}

async fn a_live_spent_finish_stops_no_other_claim(sqlite: bool) {
    let gate = Arc::new(Gate::default());
    let earlier = Earlier::new(sqlite).await;
    let spool = earlier.ports.spool.clone();
    let started = BOUND_TEST
        .scope(gated(&gate, Some(false)), earlier.restart(true, 6))
        .await;

    let job = started.offer("u1", "b1").await.unwrap();
    let outcome = job.wait().await.unwrap();
    assert!(
        matches!(
            outcome.as_ref(),
            Err(Error::Finish {
                failure: FinishFailure::RetrySpent,
                primary: None,
            })
        ),
        "{outcome:?}"
    );
    // Before any pass recounts it: the failed job itself raised no global hold.
    assert!(!started.runtime.finish.report().await.recovery_required);
    assert_eq!(started.runtime.drain().await.failed, 0);
    let kept = lease(&started, "u1").await.expect("parked lease");
    loosen_rows(&started, "u1", "b1", TaskStatus::Retrying, 3).await;
    let before = parked_rows(&started, &kept).await;
    started.assert_blocked("u1", "b2").await;
    assert_eq!(parked_rows(&started, &kept).await, before);
    let parked = spool_file(&started, &kept.run);
    let bytes = std::fs::read(&parked).unwrap();

    // A second finish waits behind the parked one in the traversal.
    let n = (5..)
        .find(|n| finish_file_name("proj", &format!("r{n}")) > finish_file_name("proj", &kept.run))
        .unwrap();
    let waiting = disposal_record_for(
        started.storage.as_ref(),
        "proj",
        &format!("r{n}"),
        &format!("t{n}"),
        &format!("a{n}"),
    )
    .await;
    spool.persist(waiting.clone()).await.unwrap();

    started.assert_runs("u2", "b2", 2).await;
    assert_eq!(lease(&started, &waiting.task).await, None);
    assert!(!spool_file(&started, &waiting.run).exists());

    // Further admissions submit nothing and leave the parked finish as it is.
    let submissions = gate.submissions.load(Ordering::SeqCst);
    for _ in 0..2 {
        drop(
            started
                .runtime
                .admit_claim()
                .await
                .unwrap()
                .expect("admitted"),
        );
    }
    assert_eq!(gate.submissions.load(Ordering::SeqCst), submissions);
    // Publishing it again would mark a pass in progress as changed, and a
    // backlog longer than one call would then never finish.
    let published = gate.published.lock().unwrap().clone();
    assert_eq!(
        published.iter().filter(|run| **run == kept.run).count(),
        1,
        "{published:?}"
    );
    assert_eq!(std::fs::read(&parked).unwrap(), bytes);
    assert_eq!(lease(&started, "u1").await, Some(kept.clone()));
    assert_eq!(
        started.claim("u3", "b1", false).await,
        ClaimResult::Refused(Refusal::Held(kept.clone()))
    );
    let report = started.runtime.drain().await.finish;
    assert_eq!((report.retry_spent, report.pending), (1, 1));
    assert!(report.claims_allowed());
    // A stable inventory without the file must hold both admission paths and
    // report the memory-only finish without another writer or publication.
    std::fs::remove_file(&parked).unwrap();
    let submissions = gate.submissions.load(Ordering::SeqCst);
    let outcome = started.run("u3", "b3").await;
    assert!(matches!(
        outcome.as_ref(),
        Ok(Outcome::Blocked(Blocked::Recovery))
    ));
    assert!(matches!(
        started.runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    let report = started.runtime.drain().await.finish;
    assert_eq!((report.pending, report.unspooled), (0, 1));
    assert_eq!(
        started.runtime.finish.unsafe_finishes().await.as_slice(),
        std::slice::from_ref(&kept.run)
    );
    assert_eq!(lease(&started, "u1").await, Some(kept));
    assert_eq!(gate.submissions.load(Ordering::SeqCst), submissions);
    assert!(!parked.exists());
    started.close().await;
}

#[tokio::test]
async fn file_a_live_spent_finish_stops_no_other_claim() {
    a_live_spent_finish_stops_no_other_claim(false).await;
}

#[tokio::test]
async fn sqlite_a_live_spent_finish_stops_no_other_claim() {
    a_live_spent_finish_stops_no_other_claim(true).await;
}

async fn an_unpublished_spent_finish_still_holds_claims(sqlite: bool) {
    let gate = Arc::new(Gate::default());
    let earlier = Earlier::new(sqlite).await;
    let started = BOUND_TEST
        .scope(gated(&gate, Some(true)), earlier.restart(true, 6))
        .await;

    let job = started.offer("u1", "b1").await.unwrap();
    let outcome = job.wait().await.unwrap();
    assert!(matches!(outcome.as_ref(), Err(Error::Finish { .. })));
    // The only copy is in memory, so R129 holds every claim. The admission
    // still answers instead of repeating its pass.
    for _ in 0..2 {
        let admitted = tokio::time::timeout(Duration::from_secs(10), started.runtime.admit_claim())
            .await
            .expect("admission answered")
            .unwrap();
        assert!(matches!(admitted, Err(Blocked::Recovery)));
    }
    let report = started.runtime.drain().await.finish;
    assert_eq!((report.retry_spent, report.unspooled), (1, 1));
    assert_eq!(started.runtime.finish.unsafe_finishes().await.len(), 1);
    started.close().await;
}

#[tokio::test]
async fn file_an_unpublished_spent_finish_still_holds_claims() {
    an_unpublished_spent_finish_still_holds_claims(false).await;
}

#[tokio::test]
async fn sqlite_an_unpublished_spent_finish_still_holds_claims() {
    an_unpublished_spent_finish_still_holds_claims(true).await;
}

/// E461 measures the inactive bound R41 startup over a reopened SQLite store.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "E461 timing proof; run explicitly in the Linux release profile"]
async fn e461_startup_recovers_one_hundred_finishes_within_fifteen_seconds() {
    const RECORDS: usize = 100;
    for (shape, error_bytes) in [
        ("no-error", 0),
        ("200-byte-error", 200),
        ("140-kB-error", 140_000),
    ] {
        let earlier = Earlier::new(true).await;
        earlier
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let lease = unit.get_lease("t1")?.unwrap();
                unit.release_lease("t1", &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await
            .unwrap();
        let seeded = std::time::Instant::now();
        for n in 2..=RECORDS + 1 {
            let mut record = earlier.leased(n, GONE).await;
            record.outcome.error = (error_bytes != 0).then(|| {
                // Different real error objects per finish, with the same byte length.
                format!("{n:03}{}", "e".repeat(error_bytes - 3))
            });
            earlier.ports.spool.persist(record).await.unwrap();
        }
        let seed_elapsed = seeded.elapsed();
        let dir = earlier.fixture.root.path().join("finish-data/spool/finish");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), RECORDS);

        let before = std::time::Instant::now();
        let started = earlier.restart(true, 6).await;
        let elapsed = before.elapsed();

        let report = started.runtime.drain().await;
        let files = std::fs::read_dir(&dir).unwrap().count();
        let view = started.storage.read(caller()).await.unwrap();
        let leases = view.read_leases().await.unwrap().len();
        let mut finished = 0;
        for n in 2..=RECORDS + 1 {
            let row = view
                .get(EntityKind::Run, &format!("r{n}"))
                .await
                .unwrap()
                .unwrap();
            let Entity::Run(run) = row.entity else {
                panic!("expected run");
            };
            assert_eq!(run.status, RunStatus::Failed);
            assert_eq!(run.error.as_ref().map_or(0, String::len), error_bytes);
            finished += 1;
        }
        drop(view);
        let admitted = started.runtime.admit_claim().await.unwrap().is_ok();
        eprintln!(
            "E461 shape={shape} records={RECORDS} elapsed_ms={} seed_ms={}              finished={finished} leases={leases} files={files} removed={} admitted={admitted}",
            elapsed.as_millis(),
            seed_elapsed.as_millis(),
            report.finish.removed,
        );
        assert!(elapsed < Duration::from_secs(15), "{shape}: {elapsed:?}");
        assert_eq!((report.finish.removed, files, leases), (RECORDS, 0, 0));
        assert_eq!(
            (
                report.restart_remaining,
                report.finish.pending,
                report.finish.unexamined,
                report.finish.retry_spent
            ),
            (0, 0, 0, 0)
        );
        assert!(report.finish.claims_allowed() && admitted);
        started.close().await;
    }
}
