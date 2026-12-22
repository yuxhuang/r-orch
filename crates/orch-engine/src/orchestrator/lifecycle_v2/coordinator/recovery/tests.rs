mod claims;
mod custody;
mod pagination;

use super::*;
use crate::container::{
    diagnostic_fixture::{self, NativeRuntimePorts},
    held_launch::tests::{factory_for, real as held_manager},
};
use crate::orchestrator::lifecycle_v2::{
    assembly::recovery_fixture as real,
    coordinator::{Dependencies, Runtime},
    finish::{CommitControl, CommitFault, disposal_record_for},
};
use orch_core::{
    process::{
        HeldChild, HeldSpawn, IdentifiedStop, NoopSpawnAdmission, ProcessIdentity, ProcessStart,
        SpawnReservation,
    },
    store::{Lane, Principal, Record, StorageExt, leases::restart::RestartBinding},
    test_support::{FakeSkillLoader, FixedClock, SeqIdGenerator},
};
use orch_domain::{AgentStatus, TaskStatus};
use orch_infra::{
    data_dir::{DataDir, spool::finish_file_name},
    sqlite::{ConnectionRole, SqliteStorage, Synchronous, open_connection},
    storage::v2::{DiskBinding, DiskLease},
};
use std::{
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

const PID: u32 = 12345;
const IDENTITY: &str = "synthetic-start-1";
const OBSERVATION_FAULT: &str = "synthetic observation fault";

fn caller() -> Caller {
    Caller {
        project: "proj".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

struct Processes {
    observed: Mutex<Option<ProcessStart>>,
    probes: AtomicUsize,
    absent_pid: Option<u32>,
    fail_next_observation: AtomicBool,
}

impl Processes {
    fn set_observation(&self, identity: Option<&str>) {
        *self.observed.lock().unwrap() =
            identity.map(|value| ProcessStart::from_recorded(value).unwrap());
    }

    fn new(identity: Option<&str>) -> Self {
        Self {
            observed: Mutex::new(identity.map(|value| ProcessStart::from_recorded(value).unwrap())),
            probes: AtomicUsize::new(0),
            absent_pid: None,
            fail_next_observation: AtomicBool::new(false),
        }
    }
}

#[async_trait::async_trait]
impl HeldProcessManager for Processes {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("recovery attempted to launch a process");
    }

    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        if self.absent_pid == Some(pid) {
            return Ok(None);
        }
        assert_eq!(pid, PID);
        if self.fail_next_observation.swap(false, Ordering::SeqCst) {
            return Err(orch_core::Error::other(OBSERVATION_FAULT));
        }
        Ok(self.observed.lock().unwrap().clone())
    }

    async fn stop_identified(
        &self,
        _: &ProcessIdentity,
        _: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        panic!("recovery attempted to signal a process");
    }
}

#[derive(Clone, Copy, Debug)]
enum Vector {
    Preparing,
    HeldChild,
    Dead,
    Alive,
    Unleased,
}
impl Vector {
    const ALL: [Self; 5] = [
        Self::Preparing,
        Self::HeldChild,
        Self::Dead,
        Self::Alive,
        Self::Unleased,
    ];

    fn status(self) -> RunStatus {
        match self {
            Self::Preparing | Self::HeldChild => RunStatus::Preparing,
            _ => RunStatus::Running,
        }
    }
    fn process(self) -> Processes {
        Processes::new(match self {
            Self::HeldChild | Self::Alive | Self::Unleased => Some(IDENTITY),
            _ => None,
        })
    }
    fn should_probe(self) -> bool {
        matches!(self, Self::Dead | Self::Alive)
    }
    fn should_retain(self) -> bool {
        matches!(self, Self::Alive)
    }
}

async fn seed(
    storage: &dyn Storage,
    vector: Vector,
) -> (crate::container::finish_spool::port::FinishRecord, Intent) {
    let record = disposal_record_for(storage, "proj", "r1", "t1", "a1").await;
    let intent = storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let edit = unit.get(EntityKind::Run, "r1")?.unwrap();
            let Entity::Run(mut run) = edit.entity else {
                unreachable!()
            };
            run.status = vector.status();
            if run.status == RunStatus::Running {
                run.pid = Some(PID);
                run.process_start = Some(IDENTITY.into());
            }
            unit.update(Entity::Run(run), edit.revision)?;
            let intent = unit.add_intent(&IntentPayload::ProcessStart { run: "r1".into() }, 1)?;
            if matches!(vector, Vector::Unleased) {
                let lease = unit.get_lease("t1")?.unwrap();
                unit.release_lease("t1", &lease.lineage, lease.epoch)?;
            }
            Ok(intent)
        })
        .await
        .unwrap();
    (record, intent)
}

#[derive(Debug, Eq, PartialEq)]
struct Durable {
    status: RunStatus,
    finished: Option<String>,
    lease: Option<Lease>,
    intent: Intent,
    pending: Vec<u64>,
    task: TaskStatus,
    agent: AgentStatus,
    records: [Record; 3],
}

async fn readback(storage: &dyn Storage) -> Durable {
    let view = storage.read(caller()).await.unwrap();
    let run_row = view.get(EntityKind::Run, "r1").await.unwrap().unwrap();
    let task_row = view.get(EntityKind::Task, "t1").await.unwrap().unwrap();
    let agent_row = view.get(EntityKind::Agent, "a1").await.unwrap().unwrap();
    let (Entity::Run(run), Entity::Task(task), Entity::Agent(agent)) =
        (&run_row.entity, &task_row.entity, &agent_row.entity)
    else {
        unreachable!()
    };
    Durable {
        status: run.status,
        finished: run.finished_at.clone(),
        lease: view.read_lease("t1").await.unwrap(),
        intent: view.read_intent(1).await.unwrap().unwrap(),
        pending: view
            .read_pending_intents(0, MAX_ROWS)
            .await
            .unwrap()
            .into_iter()
            .map(|i| i.id)
            .collect(),
        task: task.status,
        agent: agent.status,
        records: [run_row, task_row, agent_row],
    }
}

fn startup<'a>(
    authority: &'a Authority,
    process: &'a Processes,
    caller: &'a Caller,
    clock: &'a dyn Clock,
) -> PendingStarts<'a> {
    PendingStarts::new(authority, caller, process, clock).unwrap()
}

fn assert_settled(actual: &Durable, original: &Durable, retain: bool, now: i64) {
    if retain {
        assert_eq!(actual, original);
    } else {
        assert!(actual.pending.is_empty());
        assert_eq!(actual.intent.done_at, Some(now));
        assert_eq!(actual.intent.payload, original.intent.payload);
        assert_eq!(actual.lease, None);
        assert_eq!(actual.status, RunStatus::Cancelled);
        assert_eq!(actual.finished, Some(iso_from_epoch_ms(now)));
        assert_eq!(actual.task, TaskStatus::Cancelled);
        assert_eq!(actual.agent, AgentStatus::Idle);
    }
}

#[tokio::test]
async fn recovery_matches_1_0_for_dead_alive_and_preparing_runs() {
    for vector in [
        Vector::Dead,
        Vector::Alive,
        Vector::Preparing,
        Vector::HeldChild,
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file-store");
        let holder = real::data(&path);
        let owner = real::file(&holder, caller()).await;
        let storage = owner.storage(&caller()).unwrap();
        seed(storage.as_ref(), vector).await;
        let before = readback(storage.as_ref()).await;
        let session = owner.session.clone();
        drop((storage, owner, holder));

        let holder = real::data(&path);
        let owner = real::file(&holder, caller()).await;
        assert_eq!(owner.session.previous, Some(session.sequence));
        assert_eq!(owner.session.lineage, session.lineage);
        let storage = owner.storage(&caller()).unwrap();
        let process = vector.process();
        let clock = FixedClock::at(100);
        startup(&owner, &process, &caller(), &clock)
            .settle()
            .await
            .unwrap();
        assert_settled(
            &readback(storage.as_ref()).await,
            &before,
            vector.should_retain(),
            100,
        );
        assert_eq!(
            process.probes.load(Ordering::SeqCst),
            usize::from(vector.should_probe())
        );
    }
}

#[tokio::test]
async fn an_unfinished_run_without_a_lease_is_ended_without_a_signal() {
    for sqlite in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let holder = real::data(&root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        seed(storage.as_ref(), Vector::Unleased).await;
        let before = readback(storage.as_ref()).await;
        let process = Vector::Unleased.process();
        startup(&authority, &process, &caller(), &FixedClock::at(100))
            .settle()
            .await
            .unwrap();
        assert_settled(&readback(storage.as_ref()).await, &before, false, 100);
        assert_eq!(process.probes.load(Ordering::SeqCst), 0);
        if let Some(store) = store {
            store.close().await.unwrap();
        }
    }
}

async fn runtime(
    fixture: &diagnostic_fixture::Fixture,
    ports: NativeRuntimePorts,
    authority: Arc<Authority>,
    process: Arc<Processes>,
    clock: Arc<FixedClock>,
) -> Runtime {
    let (manager, _work, _seal) = held_manager(fixture.root.path());
    Runtime::new_bound_r41(
        Dependencies {
            storage: authority.storage(&caller()).unwrap(),
            caller: caller(),
            scratch: fixture.scratch.clone(),
            process,
            factory: Arc::new(factory_for(ports.process, manager, 2)),
            admission: Arc::new(NoopSpawnAdmission),
            workspace: ports.workspace,
            config: orch_domain::default_config(),
            normal: None,
            inbound: None,
            templates: ports.templates,
            skills: Arc::new(FakeSkillLoader::new()),
            clock,
            ids: Arc::new(SeqIdGenerator::new()),
            events: Arc::new(crate::events::EventBus::new()),
            drop_completion_workspace: false,
        },
        ports.spool,
        authority,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_spooled_finish_is_applied_before_recovery_judges_the_run() {
    for earlier_lineage in [false, true] {
        let fixture = diagnostic_fixture::Fixture::new("sqlite").await;
        let storage = Arc::new(fixture.sqlite.as_ref().unwrap().clone());
        let authority = Arc::new(Authority::begin(storage.clone(), caller()).await.unwrap());
        let (mut record, _) = seed(storage.as_ref(), Vector::Alive).await;
        let before = readback(storage.as_ref()).await;
        if earlier_lineage {
            record.lineage = "earlier-synthetic-lineage".into();
        }
        let ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
        let process = Arc::new(Vector::Alive.process());
        ports.spool.persist(record.clone()).await.unwrap();
        let runtime = runtime(
            &fixture,
            ports,
            authority,
            process.clone(),
            Arc::new(FixedClock::at(100)),
        )
        .await;
        let actual = readback(storage.as_ref()).await;
        if earlier_lineage {
            assert_eq!(actual, before);
            assert!(runtime.finish.report().await.recovery_required);
        } else {
            assert!(runtime.finish.report().await.claims_allowed());
            assert_eq!(actual.status, record.outcome.status);
            assert_eq!(actual.finished, Some(record.outcome.finished_at));
            assert_eq!(actual.intent.done_at, Some(100));
            assert_eq!(actual.lease, None);
        }
        assert_eq!(process.probes.load(Ordering::SeqCst), 0);
        runtime.shutdown().await;
        storage.close().await.unwrap();
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Schedule {
    ScanThenRestart,
    StaleScanAfterRecovery,
    RollbackThenRestart,
    RepeatRecovery,
    RestoreFencesCachedScan,
}

struct RollbackOnSettlement<'a>(&'a CommitControl);
impl Clock for RollbackOnSettlement<'_> {
    fn now_ms(&self) -> i64 {
        self.0.arm(CommitFault::RolledBackUnknown).unwrap();
        100
    }
    fn now_iso(&self) -> String {
        unreachable!("startup uses one timestamp for both rows")
    }
}

#[tokio::test]
async fn a_start_intent_of_an_earlier_generation_is_not_performed() {
    for vector in Vector::ALL {
        for schedule in [
            Schedule::ScanThenRestart,
            Schedule::StaleScanAfterRecovery,
            Schedule::RollbackThenRestart,
            Schedule::RepeatRecovery,
            Schedule::RestoreFencesCachedScan,
        ] {
            eprintln!("{vector:?} {schedule:?}");
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("sqlite");
            let holder = real::data(&path);
            let (storage, control) = real::sqlite(&holder);
            let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
            let (_, cached) = seed(storage.as_ref(), vector).await;
            let before = readback(storage.as_ref()).await;
            assert_eq!(before.pending, vec![cached.id]);
            let old_session = authority.session.clone();
            let process = vector.process();
            let caller = caller();
            let clock = FixedClock::at(100);
            let initial = startup(&authority, &process, &caller, &clock);
            let settled_before_restart = matches!(
                schedule,
                Schedule::StaleScanAfterRecovery | Schedule::RepeatRecovery
            );
            if settled_before_restart {
                initial.settle().await.unwrap();
                assert_settled(
                    &readback(storage.as_ref()).await,
                    &before,
                    vector.should_retain(),
                    100,
                );
                if schedule == Schedule::StaleScanAfterRecovery {
                    initial.settle_start(cached.clone()).await.unwrap();
                } else {
                    initial.settle().await.unwrap();
                }
                assert_eq!(
                    process.probes.load(Ordering::SeqCst),
                    usize::from(vector.should_probe()) + usize::from(vector.should_retain())
                );
            }
            if schedule == Schedule::RollbackThenRestart {
                let cut = RollbackOnSettlement(&control);
                let initial = startup(&authority, &process, &caller, &cut);
                assert!(initial.settle().await.is_err());
                assert_eq!(readback(storage.as_ref()).await, before);
                assert_eq!(
                    process.probes.load(Ordering::SeqCst),
                    usize::from(vector.should_probe())
                );
            }
            let restored = schedule == Schedule::RestoreFencesCachedScan;
            if restored {
                real::restore(&storage).await;
            } else {
                storage.close().await.unwrap();
            }
            drop((authority, storage, holder));
            let holder = real::data(&path);
            let (storage, control) = real::sqlite(&holder);
            let authority = Authority::begin(storage.clone(), caller.clone())
                .await
                .unwrap();
            assert_eq!(authority.session.previous, Some(old_session.sequence));
            assert_eq!(authority.session.lineage != old_session.lineage, restored);
            let selected = readback(storage.as_ref()).await;
            clock.set_ms(200);
            let current = startup(&authority, &process, &caller, &clock);
            let previous_generation = old_session.clone();
            let previous_intent = cached.clone();
            assert!(matches!(
                current
                    .step(move |u| select(u, &previous_generation, &previous_intent))
                    .await,
                Err(Error::Store(StoreError::StaleEpoch)),
            ));
            if restored {
                assert_eq!(selected.lease, None);
                assert_eq!(selected.intent, before.intent);
                let cut = RollbackOnSettlement(&control);
                let current = startup(&authority, &process, &caller, &cut);
                assert!(current.settle().await.is_err());
                assert_eq!(readback(storage.as_ref()).await, selected);
                assert_eq!(process.probes.load(Ordering::SeqCst), 0);
                storage.close().await.unwrap();
                drop((authority, storage, holder));
                let holder = real::data(&path);
                let (storage, _) = real::sqlite(&holder);
                let authority = Authority::begin(storage.clone(), caller.clone())
                    .await
                    .unwrap();
                let current = startup(&authority, &process, &caller, &clock);
                current.settle().await.unwrap();
                current.settle_start(cached).await.unwrap();
                assert_settled(&readback(storage.as_ref()).await, &before, false, 200);
                assert_eq!(process.probes.load(Ordering::SeqCst), 0);
                storage.close().await.unwrap();
                continue;
            }
            current.settle().await.unwrap();
            let actual = readback(storage.as_ref()).await;
            assert_settled(
                &actual,
                &before,
                vector.should_retain(),
                if settled_before_restart { 100 } else { 200 },
            );
            clock.set_ms(300);
            current.settle_start(cached).await.unwrap();
            assert_eq!(readback(storage.as_ref()).await, actual);
            let probes = if vector.should_retain() {
                // A live start is still pending after every pass, including
                // the cached scan. Reopening preserves that recovery entry.
                2 + 2 * usize::from(settled_before_restart)
                    + usize::from(schedule == Schedule::RollbackThenRestart)
            } else {
                (1 + usize::from(schedule == Schedule::RollbackThenRestart))
                    * usize::from(vector.should_probe())
            };
            assert_eq!(process.probes.load(Ordering::SeqCst), probes);
            storage.close().await.unwrap();
        }
    }
}

async fn replace_lease(storage: &dyn Storage) -> Lease {
    storage
        .transaction(caller(), Lane::Entities, |u| {
            let old = u.get_lease("t1")?.unwrap();
            u.release_lease("t1", &old.lineage, old.epoch)?;
            let mut run = orch_core::test_support::make_run();
            run.id = "r2".into();
            run.task_id = "t1".into();
            run.agent_id = "a1".into();
            let orch_core::store::leases::ClaimedRunOutcome::Granted { lease, .. } =
                u.allocate_claimed_run(run, 1)?
            else {
                unreachable!()
            };
            Ok(lease)
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn inactive_startup_reconciles_retained_live_run_after_exit() {
    for kind in ["file", "sqlite"] {
        for (after_exit, replace) in [
            (None, false),
            (Some("different-start-2"), false),
            (Some("different-start-2"), true),
        ] {
            eprintln!("{kind} after_exit={after_exit:?} replace={replace}");
            let fixture = diagnostic_fixture::Fixture::new("memory").await;
            let path = fixture.root.path().join("recovery-data");
            let holder = real::data(&path);
            let (previous, sqlite) = if kind == "file" {
                (real::file(&holder, caller()).await, None)
            } else {
                let (storage, _) = real::sqlite(&holder);
                let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
                (authority, Some(storage))
            };
            let storage = previous.storage(&caller()).unwrap();
            let (_, intent) = seed(storage.as_ref(), Vector::Alive).await;
            let original = readback(storage.as_ref()).await;
            let prior_session = previous.session.clone();
            if let Some(sqlite) = sqlite {
                sqlite.close().await.unwrap();
            }
            drop((storage, previous, holder));

            let holder = real::data(&path);
            let (current, sqlite) = if kind == "file" {
                (real::file(&holder, caller()).await, None)
            } else {
                let (storage, _) = real::sqlite(&holder);
                let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
                (authority, Some(storage))
            };
            assert_eq!(current.session.previous, Some(prior_session.sequence));
            assert_eq!(current.session.lineage, prior_session.lineage);
            let storage = current.storage(&caller()).unwrap();
            let process = Arc::new(Vector::Alive.process());
            let clock = Arc::new(FixedClock::at(100));
            let ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
            let runtime = runtime(
                &fixture,
                ports,
                Arc::new(current),
                process.clone(),
                clock.clone(),
            )
            .await;
            assert_eq!(runtime.drain().await.restart_remaining, 1);
            assert_eq!(readback(storage.as_ref()).await, original);
            assert_eq!(process.probes.load(Ordering::SeqCst), 1);

            clock.set_ms(150);
            assert_eq!(
                runtime
                    .recover_startup_r41()
                    .await
                    .unwrap()
                    .restart_remaining,
                1
            );
            assert_eq!(readback(storage.as_ref()).await, original);
            assert_eq!(process.probes.load(Ordering::SeqCst), 2);

            let replacement = if replace {
                Some(replace_lease(storage.as_ref()).await)
            } else {
                None
            };
            let view = storage.read(caller()).await.unwrap();
            let successor = view.get(EntityKind::Run, "r2").await.unwrap();
            let totals = view.read_totals().await.unwrap();
            drop(view);

            process.set_observation(after_exit);
            clock.set_ms(200);
            let report = runtime.recover_startup_r41().await.unwrap();
            assert_eq!(report.restart_remaining, usize::from(replace));
            let closed = readback(storage.as_ref()).await;
            assert_eq!(closed.finished, Some(iso_from_epoch_ms(200)));
            assert_eq!(closed.status, RunStatus::Cancelled);
            assert_eq!(closed.lease, replacement);
            assert_eq!(
                closed.intent,
                Intent {
                    done_at: Some(200),
                    ..intent
                }
            );
            assert!(closed.pending.is_empty());
            assert_ne!(closed.records[0].revision, original.records[0].revision);
            if replace {
                assert_eq!(closed.records[1..], original.records[1..]);
                assert_eq!(closed.task, original.task);
                assert_eq!(closed.agent, original.agent);
            } else {
                assert_eq!(closed.task, TaskStatus::Cancelled);
                assert_eq!(closed.agent, AgentStatus::Idle);
            }

            clock.set_ms(300);
            for _ in 0..2 {
                let report = runtime.recover_startup_r41().await.unwrap();
                assert_eq!(report.restart_remaining, usize::from(replace));
                assert_eq!(readback(storage.as_ref()).await, closed);
            }
            assert_eq!(
                process.probes.load(Ordering::SeqCst),
                2 + usize::from(!replace)
            );

            let view = storage.read(caller()).await.unwrap();
            assert_eq!(view.get(EntityKind::Run, "r2").await.unwrap(), successor);
            assert_eq!(view.read_totals().await.unwrap(), totals);
            assert!(view.read_intent(2).await.unwrap().is_none());
            assert!(view.read_run_result("r1").await.unwrap().is_none());
            assert!(view.read_events_tail("r1", 10).await.unwrap().is_empty());
            assert!(view.read_event_gaps("r1").await.unwrap().is_empty());
            drop(view);
            runtime.shutdown().await;
            if let Some(sqlite) = sqlite {
                sqlite.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn stale_process_identity_and_replacement_do_not_inherit_ownership() {
    for (replace, has_identity) in [(false, true), (false, false), (true, true)] {
        let root = tempfile::tempdir().unwrap();
        let holder = real::data(&root.path().join("sqlite"));
        let (storage, _) = real::sqlite(&holder);
        let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
        let (_, intent) = seed(storage.as_ref(), Vector::Alive).await;
        if !has_identity {
            storage
                .transaction(caller(), Lane::Entities, |u| {
                    let row = u.get(EntityKind::Run, "r1")?.unwrap();
                    let Entity::Run(mut run) = row.entity else {
                        unreachable!()
                    };
                    run.process_start = None;
                    u.update(Entity::Run(run), row.revision)?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        let process = Processes::new(Some("different-start-2"));
        let clock = FixedClock::at(100);
        let caller = caller();
        let recovery = startup(&authority, &process, &caller, &clock);
        let initial = readback(storage.as_ref()).await;
        if replace {
            let session = authority.session.clone();
            let cached = intent.clone();
            let candidate = recovery
                .step(move |u| select(u, &session, &cached))
                .await
                .unwrap()
                .unwrap();
            let successor = replace_lease(storage.as_ref()).await;
            assert!(matches!(
                recovery.commit(intent, candidate, false).await,
                Err(Error::Store(StoreError::StaleEpoch))
            ));
            let replacement = readback(storage.as_ref()).await;
            assert_eq!(replacement.lease.as_ref(), Some(&successor));
            assert_eq!(replacement.intent.done_at, None);
            assert_eq!(replacement.status, RunStatus::Running);
            recovery.settle().await.unwrap();
            let after = readback(storage.as_ref()).await;
            assert_eq!(after.lease, Some(successor));
            assert_eq!(after.task, initial.task);
            assert_eq!(after.agent, initial.agent);
            assert_eq!(after.status, RunStatus::Cancelled);
            assert_eq!(after.intent.done_at, Some(100));
            assert_eq!(process.probes.load(Ordering::SeqCst), 0);
        } else {
            recovery.settle().await.unwrap();
            assert_settled(&readback(storage.as_ref()).await, &initial, false, 100);
            assert_eq!(
                process.probes.load(Ordering::SeqCst),
                usize::from(has_identity)
            );
        }
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn unowned_preparing_run_ends_without_updating_task_or_agent() {
    for current_task in [None, Some("replacement")] {
        let root = tempfile::tempdir().unwrap();
        let holder = real::data(&root.path().join("sqlite"));
        let (storage, _) = real::sqlite(&holder);
        let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
        seed(storage.as_ref(), Vector::Preparing).await;
        let rows = storage
            .transaction(caller(), Lane::Entities, move |u| {
                let row = u.get(EntityKind::Agent, "a1")?.unwrap();
                let Entity::Agent(mut agent) = row.entity else {
                    unreachable!()
                };
                agent.current_task = current_task.map(str::to_owned);
                let agent = u.update(Entity::Agent(agent), row.revision)?;
                let task = u.get(EntityKind::Task, "t1")?.unwrap();
                Ok((task, agent))
            })
            .await
            .unwrap();
        let process = Vector::HeldChild.process();
        startup(&authority, &process, &caller(), &FixedClock::at(100))
            .settle()
            .await
            .unwrap();
        let after = readback(storage.as_ref()).await;
        assert_eq!(after.status, RunStatus::Cancelled);
        assert_eq!(after.lease, None);
        assert_eq!(after.intent.done_at, Some(100));
        assert_eq!(process.probes.load(Ordering::SeqCst), 0);
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(
            view.get(EntityKind::Task, "t1").await.unwrap(),
            Some(rows.0)
        );
        assert_eq!(
            view.get(EntityKind::Agent, "a1").await.unwrap(),
            Some(rows.1)
        );
        drop(view);
        storage.close().await.unwrap();
    }
}

/// The observation fails before any judgment: nothing is settled, released or
/// written, and the error reaches the caller untouched.
async fn assert_observation_error_changes_nothing(
    authority: &Authority,
    storage: &dyn Storage,
    process: &Processes,
    original: &Durable,
) {
    let caller = caller();
    let clock = FixedClock::at(100);
    let error = startup(authority, process, &caller, &clock)
        .settle()
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Process(source) if source.to_string() == OBSERVATION_FAULT),
        "{error:?}"
    );
    assert_eq!(process.probes.load(Ordering::SeqCst), 1);
    let after = readback(storage).await;
    assert_eq!(after.pending, vec![1]);
    assert_eq!(after.intent.done_at, None);
    assert_eq!(after.status, RunStatus::Running);
    assert_eq!(after.finished, None);
    assert!(after.lease.is_some());
    assert_eq!(&after, original);
}

/// A known dead observation converges once. A later pass finds nothing to judge.
async fn assert_retry_converges_once(
    authority: &Authority,
    storage: &dyn Storage,
    process: &Processes,
    original: &Durable,
) {
    let caller = caller();
    assert_eq!(&readback(storage).await, original);
    let clock = FixedClock::at(200);
    let recovery = startup(authority, process, &caller, &clock);
    recovery.settle().await.unwrap();
    assert_eq!(process.probes.load(Ordering::SeqCst), 2);
    let settled = readback(storage).await;
    assert_settled(&settled, original, false, 200);
    clock.set_ms(300);
    recovery.settle().await.unwrap();
    assert_eq!(readback(storage).await, settled);
    assert_eq!(process.probes.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn file_startup_retries_dead_start_once_after_observation_error() {
    for restart in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file-store");
        let holder = real::data(&path);
        let owner = real::file(&holder, caller()).await;
        let storage = owner.storage(&caller()).unwrap();
        seed(storage.as_ref(), Vector::Dead).await;
        let original = readback(storage.as_ref()).await;
        let process = Vector::Dead.process();
        process.fail_next_observation.store(true, Ordering::SeqCst);
        assert_observation_error_changes_nothing(&owner, storage.as_ref(), &process, &original)
            .await;
        let (owner, storage, _holder) = if restart {
            let session = owner.session.clone();
            drop((storage, owner, holder));
            let holder = real::data(&path);
            let owner = real::file(&holder, caller()).await;
            assert_eq!(owner.session.previous, Some(session.sequence));
            let storage = owner.storage(&caller()).unwrap();
            (owner, storage, holder)
        } else {
            (owner, storage, holder)
        };
        assert_retry_converges_once(&owner, storage.as_ref(), &process, &original).await;
    }
}

#[tokio::test]
async fn sqlite_startup_retries_dead_start_once_after_observation_error() {
    for restart in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("sqlite");
        let holder = real::data(&path);
        let (storage, _) = real::sqlite(&holder);
        let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
        seed(storage.as_ref(), Vector::Dead).await;
        let original = readback(storage.as_ref()).await;
        let process = Vector::Dead.process();
        process.fail_next_observation.store(true, Ordering::SeqCst);
        assert_observation_error_changes_nothing(&authority, storage.as_ref(), &process, &original)
            .await;
        let (authority, storage, _holder) = if restart {
            let session = authority.session.clone();
            storage.close().await.unwrap();
            drop((authority, storage, holder));
            let holder = real::data(&path);
            let (storage, _) = real::sqlite(&holder);
            let authority = Authority::begin(storage.clone(), caller()).await.unwrap();
            assert_eq!(authority.session.previous, Some(session.sequence));
            (authority, storage, holder)
        } else {
            (authority, storage, holder)
        };
        assert_retry_converges_once(&authority, storage.as_ref(), &process, &original).await;
        storage.close().await.unwrap();
    }
}

async fn open_recovery_store(
    holder: &Arc<DataDir>,
    sqlite: bool,
) -> (Authority, Option<Arc<SqliteStorage>>) {
    if sqlite {
        let (store, _) = real::sqlite(holder);
        let authority = Authority::begin(store.clone(), caller()).await.unwrap();
        (authority, Some(store))
    } else {
        (real::file(holder, caller()).await, None)
    }
}

async fn read_binding(storage: &dyn Storage) -> Option<RestartBinding> {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.get_restart_binding("t1")
        })
        .await
        .unwrap()
}

async fn record_local_start(storage: &dyn Storage, start: &'static str) {
    seed(storage, Vector::Alive).await;
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, "r1")?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                unreachable!()
            };
            run.process_start = Some(start.into());
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

fn file_restart_document(holder: &DataDir) -> std::path::PathBuf {
    holder
        .database_path()
        .with_file_name("file-native")
        .join("p-70726f6a") // Encoded fixture project "proj".
        .join("state.json")
}

// Both reserve paths verify a real kernel process. Seed the historical binding
// while the synthetic store has no active writer so recovery gets a durable row
// without involving any process other than the scripted observer.
fn seed_offline_binding(holder: &DataDir, sqlite: bool, binding: &RestartBinding) {
    let lease = &binding.lease;
    if sqlite {
        let conn = open_connection(holder, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        let inserted = conn
            .execute(
                "INSERT INTO restart_bindings
                    (project_id, task_id, agent_id, run_id, lineage, epoch, expires_at, session, evidence)
                 SELECT project_id, task_id, agent_id, run_id, lineage, epoch, ?1, ?2, ?3
                 FROM leases WHERE project_id = ?4 AND task_id = ?5",
                (
                    lease.expires_at,
                    binding.session,
                    serde_json::to_string(&binding.evidence).unwrap(),
                    caller().project,
                    lease.task.as_str(),
                ),
            )
            .unwrap();
        assert_eq!(inserted, 1);
    } else {
        let path = file_restart_document(holder);
        let mut document: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let bindings = document["restart"]["bindings"].as_object_mut().unwrap();
        let old = bindings.insert(
            lease.task.clone(),
            serde_json::to_value(DiskBinding {
                lease: DiskLease {
                    task: lease.task.clone(),
                    agent: lease.agent.clone(),
                    run: lease.run.clone(),
                    lineage: lease.lineage.clone(),
                    epoch: lease.epoch,
                    expires_at: lease.expires_at,
                },
                session: binding.session,
                evidence: binding.evidence.clone(),
            })
            .unwrap(),
        );
        assert!(old.is_none());
        std::fs::write(path, serde_json::to_vec(&document).unwrap()).unwrap();
    }
}

async fn assert_live_start_recovers_from_observation_error(
    root: &Path,
    sqlite: bool,
    reopen: bool,
) {
    const START: &str = "linux:synthetic-boot:1";
    let path = &root.join("recovery-data");
    let holder = real::data(path);
    let (previous, store) = open_recovery_store(&holder, sqlite).await;
    let storage = previous.storage(&caller()).unwrap();
    record_local_start(storage.as_ref(), START).await;
    let original = readback(storage.as_ref()).await;
    let prior_session = previous.session.clone();
    let binding = RestartBinding {
        lease: original.lease.clone().unwrap(),
        session: prior_session.sequence,
        evidence: ExecutionIdentity::Local {
            boot_id: "synthetic-boot".into(),
            pid: PID,
            start_ticks: 1,
        },
    };
    if let Some(store) = store {
        store.close().await.unwrap();
    }
    drop((storage, previous));
    let binding = tokio::task::spawn_blocking(move || {
        seed_offline_binding(&holder, sqlite, &binding);
        binding
    })
    .await
    .unwrap();

    // A local binding is eligible only in a newer session of its lineage.
    let holder = real::data(path);
    let (authority, store) = open_recovery_store(&holder, sqlite).await;
    assert_eq!(authority.session.previous, Some(prior_session.sequence));
    assert_eq!(authority.session.lineage, prior_session.lineage);
    let storage = authority.storage(&caller()).unwrap();
    assert_eq!(
        read_binding(storage.as_ref()).await.as_ref(),
        Some(&binding)
    );
    let process = Processes::new(Some(START));
    process.fail_next_observation.store(true, Ordering::SeqCst);
    assert_observation_error_changes_nothing(&authority, storage.as_ref(), &process, &original)
        .await;
    assert_eq!(
        read_binding(storage.as_ref()).await.as_ref(),
        Some(&binding)
    );

    let (authority, store, storage, _holder) = if reopen {
        let failed_session = authority.session.clone();
        if let Some(store) = store {
            store.close().await.unwrap();
        }
        drop((storage, authority, holder));
        let holder = real::data(path);
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        assert_eq!(authority.session.previous, Some(failed_session.sequence));
        assert_eq!(authority.session.lineage, failed_session.lineage);
        let storage = authority.storage(&caller()).unwrap();
        (authority, store, storage, holder)
    } else {
        (authority, store, storage, holder)
    };
    assert!(binding.session < authority.session.sequence);
    assert_eq!(readback(storage.as_ref()).await, original);
    assert_eq!(
        read_binding(storage.as_ref()).await.as_ref(),
        Some(&binding)
    );

    let caller = caller();
    let clock = FixedClock::at(200);
    let recovery = startup(&authority, &process, &caller, &clock);
    recovery.settle().await.unwrap();
    assert_eq!(process.probes.load(Ordering::SeqCst), 2);
    assert_eq!(
        readback(storage.as_ref()).await,
        original,
        "live retry must retain the original run, lease and pending intent"
    );
    assert_eq!(
        read_binding(storage.as_ref()).await.as_ref(),
        Some(&binding)
    );

    process.set_observation(None);
    clock.set_ms(300);
    recovery.settle().await.unwrap();
    assert_eq!(process.probes.load(Ordering::SeqCst), 3);
    let settled = readback(storage.as_ref()).await;
    assert_settled(&settled, &original, false, 300);
    let settled_binding = read_binding(storage.as_ref()).await;

    clock.set_ms(400);
    recovery.settle().await.unwrap();
    assert_eq!(process.probes.load(Ordering::SeqCst), 3);
    assert_eq!(readback(storage.as_ref()).await, settled);
    assert_eq!(read_binding(storage.as_ref()).await, settled_binding);
    if let Some(store) = store {
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn file_startup_retains_live_local_start_after_observation_error_until_death() {
    for reopen in [false, true] {
        eprintln!("reopen before retry: {reopen}");
        let root = tempfile::tempdir().unwrap();
        assert_live_start_recovers_from_observation_error(root.path(), false, reopen).await;
    }
}

#[tokio::test]
async fn sqlite_startup_retains_live_local_start_after_observation_error_until_death() {
    for reopen in [false, true] {
        eprintln!("reopen before retry: {reopen}");
        let root = tempfile::tempdir().unwrap();
        assert_live_start_recovers_from_observation_error(root.path(), true, reopen).await;
    }
}

#[tokio::test]
async fn ineligible_restart_bindings_refuse_before_observing() {
    const START: &str = "linux:synthetic-boot:1";
    for sqlite in [false, true] {
        for reason in ["stale lease", "same session", "peer binding"] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("recovery-data");
            let holder = real::data(&path);
            let (previous, store) = open_recovery_store(&holder, sqlite).await;
            let storage = previous.storage(&caller()).unwrap();
            record_local_start(storage.as_ref(), START).await;
            let before = readback(storage.as_ref()).await;
            let prior = previous.session.clone();

            // Persist the next session first so the same-session arm uses an
            // existing session row on both backends.
            if let Some(store) = store {
                store.close().await.unwrap();
            }
            drop((previous, storage, holder));
            let holder = real::data(&path);
            let (authority, store) = open_recovery_store(&holder, sqlite).await;
            let storage = authority.storage(&caller()).unwrap();
            assert_eq!(authority.session.previous, Some(prior.sequence));
            let mut binding = RestartBinding {
                lease: before.lease.clone().unwrap(),
                session: prior.sequence,
                evidence: ExecutionIdentity::Local {
                    boot_id: "synthetic-boot".into(),
                    pid: PID,
                    start_ticks: 1,
                },
            };
            match reason {
                "stale lease" => binding.lease.expires_at += 1,
                "same session" => binding.session = authority.session.sequence,
                "peer binding" => {
                    binding.evidence = ExecutionIdentity::Peer {
                        alias: "synthetic-peer".into(),
                        execution_key: "synthetic-execution".into(),
                        session: "synthetic-session".into(),
                    };
                }
                _ => unreachable!(),
            }

            // No storage operation is active while the fixture seeds this
            // row. Another session would turn the same-session arm into a
            // valid earlier-generation binding.
            let (holder, binding) = tokio::task::spawn_blocking(move || {
                seed_offline_binding(&holder, sqlite, &binding);
                (holder, binding)
            })
            .await
            .unwrap();
            let process = Processes::new(Some(START));
            let caller = caller();
            let clock = FixedClock::at(100);
            let recovery = startup(&authority, &process, &caller, &clock);

            if !sqlite && reason == "peer binding" {
                // The file reference refuses peer bindings while decoding the
                // fixture, before recovery can read a candidate.
                let path = file_restart_document(&holder);
                let persisted = std::fs::read(&path).unwrap();
                let error = recovery.settle().await.unwrap_err();
                assert!(
                    matches!(&error, Error::Store(StoreError::Backend(cause))
                        if cause.to_string().contains("is not local evidence")),
                    "{error:?}"
                );
                assert_eq!(std::fs::read(path).unwrap(), persisted);
                assert_eq!(process.probes.load(Ordering::SeqCst), 0, "{reason}");
                continue;
            }

            assert_eq!(read_binding(storage.as_ref()).await, Some(binding.clone()));
            assert!(
                matches!(
                    recovery.settle().await,
                    Err(Error::Store(StoreError::StaleEpoch))
                ),
                "sqlite={sqlite}: {reason}"
            );
            assert_eq!(process.probes.load(Ordering::SeqCst), 0, "{reason}");
            assert_eq!(readback(storage.as_ref()).await, before, "{reason}");
            assert_eq!(read_binding(storage.as_ref()).await, Some(binding));
            if let Some(store) = store {
                store.close().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn startup_preserves_a_closed_unleased_run_with_a_leftover_start_intent() {
    for sqlite in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let holder = real::data(&root.path().join("recovery-data"));
        let (authority, store) = open_recovery_store(&holder, sqlite).await;
        let storage = authority.storage(&caller()).unwrap();
        seed(storage.as_ref(), Vector::Unleased).await;
        // Model the closed persisted run at the recovery boundary, with
        // historical process fields and an independently seeded stale intent.
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Run, "r1")?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    unreachable!();
                };
                run.status = RunStatus::Cancelled;
                run.finished_at = Some(iso_from_epoch_ms(50));
                unit.update(Entity::Run(run), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let before = readback(storage.as_ref()).await;
        let process = Processes::new(Some(IDENTITY));
        let caller = caller();
        let clock = FixedClock::at(100);
        let recovery = startup(&authority, &process, &caller, &clock);
        recovery.settle().await.unwrap();
        let after = readback(storage.as_ref()).await;
        assert_eq!(after.records, before.records);
        assert!(after.lease.is_none());
        assert!(after.pending.is_empty());
        assert_eq!(after.intent.done_at, Some(100));
        assert_eq!(after.intent.payload, before.intent.payload);
        clock.set_ms(200);
        recovery.settle().await.unwrap();
        assert_eq!(readback(storage.as_ref()).await, after);
        assert_eq!(process.probes.load(Ordering::SeqCst), 0);
        if let Some(store) = store {
            store.close().await.unwrap();
        }
    }
}

async fn earlier_run_without_pending_start(sqlite: bool) {
    let fixture = diagnostic_fixture::Fixture::new("memory").await;
    let path = fixture.root.path().join("recovery-data");
    let holder = real::data(&path);
    let (previous, store) = open_recovery_store(&holder, sqlite).await;
    let storage = previous.storage(&caller()).unwrap();

    let (mut parked, _) = seed(storage.as_ref(), Vector::Alive).await;
    parked.lineage = "earlier-synthetic-lineage".into();
    let protected_before = readback(storage.as_ref()).await;

    disposal_record_for(storage.as_ref(), "proj", "r2", "t2", "a2").await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Run, "r2")?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                unreachable!()
            };
            run.status = RunStatus::Preparing;
            run.pid = None;
            run.process_start = None;
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(readback(storage.as_ref()).await.pending, [1]);
    let prior_session = previous.session.sequence;
    if let Some(store) = store {
        store.close().await.unwrap();
    }
    drop((storage, previous, holder));

    let holder = real::data(&path);
    let (current, store) = open_recovery_store(&holder, sqlite).await;
    assert_eq!(current.session.previous, Some(prior_session));
    let storage = current.storage(&caller()).unwrap();
    let ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
    ports.spool.persist(parked).await.unwrap();
    let owner = Owner::new_runtime(
        storage.clone(),
        ports.spool,
        caller(),
        current.session.lineage.clone(),
    );
    let process = Processes::new(None);
    let report = startup(&current, &process, &caller(), &FixedClock::at(100))
        .recover(&owner)
        .await
        .unwrap();

    let view = storage.read(caller()).await.unwrap();
    let ordinary = view.get(EntityKind::Run, "r2").await.unwrap().unwrap();
    let ordinary_lease = view.read_lease("t2").await.unwrap();
    drop(view);
    let protected_after = readback(storage.as_ref()).await;
    owner.shutdown().await.unwrap();
    if let Some(store) = store {
        store.close().await.unwrap();
    }

    assert_eq!(protected_after, protected_before);
    assert!(report.recovery_required);
    assert!(!report.claims_allowed());
    assert_eq!(process.probes.load(Ordering::SeqCst), 0);
    let Entity::Run(run) = ordinary.entity else {
        unreachable!()
    };
    assert_eq!(run.status, RunStatus::Cancelled, "ordinary no-intent run");
    assert_eq!(run.finished_at, Some(iso_from_epoch_ms(100)));
    assert!(ordinary_lease.is_none());
}

#[tokio::test]
async fn file_earlier_run_without_pending_start_progresses_past_parked_finish() {
    earlier_run_without_pending_start(false).await;
}

#[tokio::test]
async fn sqlite_earlier_run_without_pending_start_progresses_past_parked_finish() {
    earlier_run_without_pending_start(true).await;
}
