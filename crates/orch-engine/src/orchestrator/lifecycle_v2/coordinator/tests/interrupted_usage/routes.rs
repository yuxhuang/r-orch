//! T16 A3 §6, C1–C9. Synthetic claims, real inactive routes and durable reopen.

use super::*;
use crate::container::restart_authority::Authority;
use crate::orchestrator::lifecycle_v2::{
    assembly::{recovery_fixture, retainer},
    completion::Effects,
    finish::owner::{Disposition, Failure, Owner},
};
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::test_support::{make_agent, make_run, make_task};
use orch_domain::AgentStatus;

const ROOT_TASK: &str = "tsk_cascade_root";
const ROOT_RUN: &str = "run_cascade_root";
const ROOT_AGENT: &str = "cascade-agent";
const FREE_TASK: &str = "tsk_cascade_free";

fn route_finish_record(lease: &Lease) -> FinishRecord {
    let mut record = bound_finish_record(lease);
    // The task update uses this value verbatim and requires canonical milliseconds.
    record.outcome.finished_at = orch_core::clock::iso_from_epoch_ms(record.policy.now_ms);
    record.result = None;
    record
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FinishRoute {
    OwnedClosure,
    UnownedClosure,
    ReleasedOnly,
}

impl FinishRoute {
    fn status(self) -> RunStatus {
        if self == Self::ReleasedOnly {
            RunStatus::Failed
        } else {
            RunStatus::Cancelled
        }
    }

    fn disposition(self) -> Disposition {
        if self == Self::ReleasedOnly {
            Disposition::Committed
        } else {
            Disposition::Closed
        }
    }
}

async fn owner(storage: Arc<dyn Storage>, root: &Path, lease: &Lease) -> Arc<Owner> {
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root).await;
    Owner::new_runtime(storage, ports.spool, caller(), lease.lineage.clone())
}

async fn claim_route_run(storage: &dyn Storage) -> Lease {
    storage
        .transaction(caller(), Lane::Claims, |unit| {
            unit.create(Entity::Task(Box::new(orch_domain::Task {
                id: TASK.into(),
                status: TaskStatus::InProgress,
                assignee: Some(AGENT.into()),
                attempts: 1,
                ..make_task()
            })))?;
            unit.create(Entity::Agent(Box::new(orch_domain::Agent {
                id: AGENT.into(),
                status: AgentStatus::Running,
                current_task: Some(TASK.into()),
                ..make_agent()
            })))?;
            let run = orch_domain::Run {
                id: RUN.into(),
                task_id: TASK.into(),
                agent_id: AGENT.into(),
                ..make_run()
            };
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("route claim refused");
            };
            Ok(lease)
        })
        .await
        .unwrap()
}

async fn arrange_finish(storage: &dyn Storage, route: FinishRoute) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            if route == FinishRoute::UnownedClosure {
                // The exact run lease still stands, but the stored agent
                // names another task. Closure has no authority over the pair.
                unit.create(Entity::Task(Box::new(orch_domain::Task {
                    id: CANARY.into(),
                    ..make_task()
                })))?;
                let row = unit.get(EntityKind::Agent, AGENT)?.unwrap();
                let Entity::Agent(mut agent) = row.entity else {
                    unreachable!();
                };
                agent.current_task = Some(CANARY.into());
                unit.update(Entity::Agent(agent), row.revision)?;
            }
            if route == FinishRoute::ReleasedOnly {
                let row = unit.get(EntityKind::Run, RUN)?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    unreachable!();
                };
                run.status = RunStatus::Failed;
                run.finished_at = Some("2025-01-02T00:00:00.000Z".into());
                run.error = Some("synthetic earlier outcome".into());
                unit.update(Entity::Run(run), row.revision)?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

fn route_record(lease: &Lease, route: FinishRoute) -> FinishRecord {
    let mut record = route_finish_record(lease);
    if route != FinishRoute::ReleasedOnly {
        // Refuse the ordinary finish in its own transaction. The stored
        // run and exact fence still identify the closure.
        record.policy.attempt = 2;
        record.policy.max_attempts = 2;
    }
    record
}

async fn reopen_routes(kind: &str, f: Fixture, held: SteadyAuthority) -> Reopened {
    if let Some(sql) = &f.sqlite {
        if let Ok(custody) = sql.custody_owner() {
            assert!(
                custody
                    .close(std::time::Instant::now() + CLEANUP_WAIT)
                    .await
            );
        }
        sql.close().await.unwrap();
    }
    if kind == "file" {
        drop(f);
        held.reopen_file()
    } else {
        drop(held);
        reopen_fixture(kind, f).unwrap()
    }
}

async fn run_row(storage: &dyn Storage, id: &str) -> Record {
    let view = storage.read(caller()).await.unwrap();
    view.get(EntityKind::Run, id).await.unwrap().unwrap()
}

async fn assert_finish_route(route: FinishRoute, counted: u64) {
    for kind in BACKENDS {
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let lease = claim_route_run(held.storage.as_ref()).await;
        arrange_finish(held.storage.as_ref(), route).await;
        let before = cancelled_run_related_rows(held.storage.as_ref())
            .await
            .unwrap();
        let run_before = run_row(held.storage.as_ref(), RUN).await;
        let mut collector = collector_for(&f, &lease);
        let event = marker();
        assert_eq!(collector.keep(event.clone()).unwrap(), Some(1), "{kind}");
        assert_eq!(collector.inventory(), 1, "{kind}");
        let cut = (counted != 0).then(|| collector.cut());
        for number in 0..counted {
            let mut line = marker();
            line.data = serde_json::json!({ "text": format!("synthetic cut {number}") });
            assert_eq!(collector.keep(line).unwrap(), None, "{kind}");
        }
        let owner = owner(held.storage.clone(), f.root.path(), &lease).await;
        let answer = owner
            .submit_collected(route_record(&lease, route), collector.share())
            .await;
        let inventory = collector.inventory();
        owner.shutdown().await.unwrap();
        drop((owner, collector, cut));

        let reopened = reopen_routes(kind, f, held).await;
        let stored = read(reopened.storage.as_ref()).await.unwrap();
        let after = cancelled_run_related_rows(reopened.storage.as_ref())
            .await
            .unwrap();
        let run_after = run_row(reopened.storage.as_ref(), RUN).await;
        if let Some(sql) = &reopened.sqlite {
            sql.close().await.unwrap();
        }

        assert_eq!(answer, Ok(route.disposition()), "{kind} {route:?}");
        assert_eq!(inventory, 0, "{kind} {route:?}");
        assert_eq!(stored.leases, 0, "{kind} {route:?}");
        assert_eq!(stored.status, route.status(), "{kind} {route:?}");
        let expected = SequencedEvent { seq: 1, event };
        assert_eq!(
            stored.events.as_slice(),
            std::slice::from_ref(&expected),
            "{kind} {route:?}"
        );
        assert_eq!(
            witnessed_once(&stored.events, &stored.gaps, &expected),
            Ok(())
        );
        let gaps: Vec<_> = (counted != 0)
            .then_some(EventGap {
                after_seq: 1,
                dropped: counted,
            })
            .into_iter()
            .collect();
        assert_eq!(stored.gaps, gaps, "{kind} {route:?}");
        match route {
            FinishRoute::OwnedClosure => {
                assert!(matches!(&after.0.unwrap().entity,
                    Entity::Task(task) if task.status == TaskStatus::Cancelled));
                assert!(matches!(&after.1.unwrap().entity,
                    Entity::Agent(agent) if agent.status == AgentStatus::Idle
                        && agent.current_task.is_none()));
            }
            FinishRoute::UnownedClosure => assert_eq!(after, before, "{kind}"),
            FinishRoute::ReleasedOnly => {
                assert_eq!(after, before, "{kind}");
                assert_eq!(run_after, run_before, "{kind}");
            }
        }
    }
}

#[tokio::test]
async fn c1_owned_closure_keeps_the_retained_line() {
    assert_finish_route(FinishRoute::OwnedClosure, 0).await;
}

#[tokio::test]
async fn c2_unowned_closure_keeps_the_line_and_preserves_the_pair() {
    assert_finish_route(FinishRoute::UnownedClosure, 0).await;
}

#[tokio::test]
async fn c3_released_only_finish_keeps_the_line_and_earlier_outcome() {
    assert_finish_route(FinishRoute::ReleasedOnly, 0).await;
}

/// The alternate port path gets a definite refusal at the event write
/// boundary, before its callback. The real entity writer still handles finish.
struct RefuseEventWrite(Arc<dyn Storage>);

#[async_trait::async_trait]
impl Storage for RefuseEventWrite {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.0.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.0.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        if lane == Lane::Events {
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic event write refused",
            )));
        }
        self.0
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

#[tokio::test]
async fn c4_unconfirmed_finish_keeps_its_exact_lease_through_recovery() {
    for kind in BACKENDS {
        for route in [
            FinishRoute::OwnedClosure,
            FinishRoute::UnownedClosure,
            FinishRoute::ReleasedOnly,
        ] {
            for retained in [true, false] {
                let f = Fixture::new(kind).await;
                let held = steady_authority(&f, kind).await;
                let lease = claim_route_run(held.storage.as_ref()).await;
                arrange_finish(held.storage.as_ref(), route).await;
                let before = run_row(held.storage.as_ref(), RUN).await;
                let (storage, collector): (Arc<dyn Storage>, _) = if retained {
                    (held.storage.clone(), unconfirmed(&lease))
                } else {
                    let mut port = Collector::default();
                    one_line(&mut port);
                    (Arc::new(RefuseEventWrite(held.storage.clone())), port)
                };
                assert_eq!(collector.inventory(), 1, "{kind} {route:?}");
                let owner = owner(storage, f.root.path(), &lease).await;
                let answer = owner
                    .submit_collected(route_record(&lease, route), collector.share())
                    .await;
                owner.recover().await.unwrap_or_else(|error| {
                    panic!("{kind} {route:?} retained={retained}: recovery failed: {error:?}")
                });
                let unsettled = collector.owes_settlement();
                let inventory = collector.inventory();
                owner.shutdown().await.unwrap();
                drop((collector, owner));

                let reopened = reopen_routes(kind, f, held).await;
                let view = reopened.storage.read(caller()).await.unwrap();
                let leases = view.read_leases().await.unwrap();
                let run = view.get(EntityKind::Run, RUN).await.unwrap().unwrap();
                let rows = view.read_events(RUN, 0, 16).await.unwrap();
                let gaps = view.read_event_gaps(RUN).await.unwrap();
                drop(view);
                if let Some(sql) = &reopened.sqlite {
                    sql.close().await.unwrap();
                }
                assert!(rows.is_empty(), "{kind} {route:?}");
                if retained {
                    assert_eq!(answer, Err(Failure::Storage), "{kind} {route:?}");
                    // The attempted transfer moves the row out of the
                    // buffer, but its confirmation still belongs to the cut.
                    assert!(unsettled && inventory <= 1, "{kind} {route:?}");
                    assert_eq!(leases, [lease], "{kind} {route:?}");
                    assert_eq!(run, before, "{kind} {route:?}");
                    assert!(gaps.is_empty(), "{kind} {route:?}");
                } else {
                    // This is the prescribed failing control: the same
                    // lease-preservation assertion rejects the port route.
                    assert_eq!(answer, Ok(route.disposition()), "{kind} {route:?}");
                    assert!(leases.is_empty(), "{kind} {route:?}");
                    assert_eq!(
                        gaps,
                        [EventGap {
                            after_seq: 0,
                            dropped: 1
                        }]
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn c5_closure_records_the_three_lines_counted_behind_the_cut() {
    assert_finish_route(FinishRoute::OwnedClosure, 3).await;
}

/// Both cascade routes see the same free and leased dependents. Only the
/// ordinary finish starts with a lease on the root itself.
async fn cascade_pair(storage: &dyn Storage, finishing: bool) -> Option<Lease> {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Task, TASK)?.unwrap();
            let Entity::Task(mut dependent) = row.entity else {
                unreachable!();
            };
            dependent.assignee = Some(AGENT.into());
            dependent.attempts = 1;
            dependent.depends_on = vec![ROOT_TASK.into()];
            unit.update(Entity::Task(dependent), row.revision)?;
            unit.create(Entity::Task(Box::new(orch_domain::Task {
                id: FREE_TASK.into(),
                depends_on: vec![ROOT_TASK.into()],
                ..make_task()
            })))?;
            unit.create(Entity::Task(Box::new(orch_domain::Task {
                id: ROOT_TASK.into(),
                status: if finishing {
                    TaskStatus::InProgress
                } else {
                    TaskStatus::Retrying
                },
                assignee: finishing.then(|| ROOT_AGENT.into()),
                attempts: 1,
                max_attempts: 1,
                ..make_task()
            })))?;
            unit.create(Entity::Agent(Box::new(orch_domain::Agent {
                id: ROOT_AGENT.into(),
                status: if finishing {
                    AgentStatus::Running
                } else {
                    AgentStatus::Idle
                },
                current_task: finishing.then(|| ROOT_TASK.into()),
                ..make_agent()
            })))?;
            if !finishing {
                return Ok(None);
            }
            let run = orch_domain::Run {
                id: ROOT_RUN.into(),
                task_id: ROOT_TASK.into(),
                agent_id: ROOT_AGENT.into(),
                status: RunStatus::Running,
                ..make_run()
            };
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("root claim refused");
            };
            Ok(Some(lease))
        })
        .await
        .unwrap()
}

async fn cascade_tasks(storage: &dyn Storage) -> [Record; 3] {
    let view = storage.read(caller()).await.unwrap();
    [
        view.get(EntityKind::Task, ROOT_TASK)
            .await
            .unwrap()
            .unwrap(),
        view.get(EntityKind::Task, FREE_TASK)
            .await
            .unwrap()
            .unwrap(),
        view.get(EntityKind::Task, TASK).await.unwrap().unwrap(),
    ]
}

fn task_status(row: &Record) -> TaskStatus {
    let Entity::Task(task) = &row.entity else {
        unreachable!();
    };
    task.status
}

async fn assert_leased_dependent(kind: &str, store: &Reopened, lease: Lease, run_before: Record) {
    let stored = read(store.storage.as_ref()).await.unwrap();
    let view = store.storage.read(caller()).await.unwrap();
    assert_eq!(view.read_leases().await.unwrap(), [lease], "{kind}");
    assert_eq!(
        view.get(EntityKind::Run, RUN).await.unwrap(),
        Some(run_before),
        "{kind}"
    );
    // This route leaves the dependent running. Its witnessed lines are
    // still in the bounded collector, so this snapshot has no rows or gaps.
    assert!(stored.events.is_empty(), "{kind}");
    assert!(stored.gaps.is_empty(), "{kind}");
}

/// The sealed factory provides a valid held image but cannot admit a child.
async fn route_runtime(f: &Fixture, held: &SteadyAuthority, lineage: &str) -> Runtime {
    use orch_core::test_support::{FakeProcessManager, process::FakeHeldProcessManager};

    let work = Arc::new(SpawnWork::default());
    work.seal();
    use std::os::unix::fs::OpenOptionsExt;

    // The factory must open a private regular file with executable mode.
    // It is sealed before use and this empty image cannot start a process.
    let image = f.root.path().join("sealed-image");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o500)
        .open(&image)
        .unwrap();
    let manager = Arc::new(
        LinuxHeldProcessManager::new(&image, None, work, 1)
            .expect("trust the private image in the sealed route fixture"),
    );
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(f.root.path()).await;
    let deps = Dependencies {
        normal: None,
        inbound: None,
        storage: held.storage.clone(),
        caller: caller(),
        scratch: f.scratch.clone(),
        process: Arc::new(FakeHeldProcessManager::new()),
        factory: Arc::new(factory_for(Arc::new(FakeProcessManager::new()), manager, 1)),
        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
        workspace: ports.workspace,
        config: orch_domain::default_config(),
        templates: ports.templates,
        skills: Arc::new(FakeSkillLoader::new()),
        clock: Arc::new(FixedClock::new()),
        ids: Arc::new(SeqIdGenerator::new()),
        events: Arc::new(crate::events::EventBus::new()),
        drop_completion_workspace: false,
    };
    Runtime::new(deps, ports.spool, lineage.into()).unwrap()
}

fn register_dependent(f: &Fixture, runtime: &Runtime, lease: &Lease) -> Collector {
    // A collector hands its batch to the retained writer once the oldest line
    // is 250 ms old (R63), and closing that writer can then leave rows or a gap.
    // Keep the lines here until a settlement, however slowly the fixture runs.
    let mut collector = match &f.sqlite {
        Some(sql) => {
            recovery_fixture::retain_until_sealed(sql.clone())(&caller(), lease, 0).unwrap()
        }
        None => Collector::default(),
    };
    assert_eq!(collector.keep(marker()).unwrap(), Some(1));
    let control = Arc::new(Control::new());
    control.retain(lease.clone(), collector.share());
    assert!(
        runtime
            .cancels
            .lock()
            .unwrap()
            .insert(TASK.into(), control)
            .is_none()
    );
    collector
}

fn assert_next_dependent_line(
    kind: &str,
    runtime: &Runtime,
    lease: &Lease,
    worker: &mut Collector,
) {
    let control = runtime.cancels.lock().unwrap().get(TASK).unwrap().clone();
    assert!(!control.cancellation().is_cancelled(), "{kind}");
    let (registered, collector) = control.retained().expect("dependent lost its collector");
    assert_eq!(&registered, lease, "{kind}");
    assert_eq!(collector.last_sequence(), 1, "{kind}");
    let mut next = marker();
    next.data = serde_json::json!({ "text": "synthetic independent next line" });
    assert_eq!(
        worker.keep(next).unwrap(),
        Some(2),
        "{kind}: dependent intake"
    );
    assert_eq!(collector.last_sequence(), 2, "{kind}");
}

#[tokio::test]
async fn c6_r39_finish_fails_only_the_free_dependent_and_keeps_leased_intake() {
    for kind in BACKENDS {
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let dependent = claim_route_run(held.storage.as_ref()).await;
        let root = cascade_pair(held.storage.as_ref(), true).await.unwrap();
        let before = cascade_tasks(held.storage.as_ref()).await;
        let run_before = run_row(held.storage.as_ref(), RUN).await;
        let runtime = route_runtime(&f, &held, &root.lineage).await;
        let mut collector = register_dependent(&f, &runtime, &dependent);
        let mut record = route_finish_record(&root);
        record.outcome.status = RunStatus::Failed;
        let answer = settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            root,
            Ok(Effects {
                branch: None,
                approved: false,
                remove: false,
            }),
            record,
            Collector::default(),
        )
        .await;
        assert!(
            matches!(answer, Ok(Outcome::Finished(Disposition::Committed))),
            "{kind}: {answer:?}"
        );
        assert_next_dependent_line(kind, &runtime, &dependent, &mut collector);
        runtime.finish.shutdown().await.unwrap();
        drop((runtime, collector));

        let reopened = reopen_routes(kind, f, held).await;
        assert_leased_dependent(kind, &reopened, dependent, run_before).await;
        let after = cascade_tasks(reopened.storage.as_ref()).await;
        if let Some(sql) = &reopened.sqlite {
            sql.close().await.unwrap();
        }
        assert_eq!(task_status(&after[0]), TaskStatus::Failed, "{kind}");
        assert_eq!(task_status(&after[1]), TaskStatus::Failed, "{kind}");
        assert_eq!(after[2], before[2], "{kind}");
    }
}

#[tokio::test]
async fn c7_r39_exhaustion_refuses_the_whole_cascade_with_a_leased_row() {
    for kind in BACKENDS {
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let dependent = claim_route_run(held.storage.as_ref()).await;
        assert!(cascade_pair(held.storage.as_ref(), false).await.is_none());
        let before = cascade_tasks(held.storage.as_ref()).await;
        let run_before = run_row(held.storage.as_ref(), RUN).await;
        let runtime = route_runtime(&f, &held, &dependent.lineage).await;
        let mut collector = register_dependent(&f, &runtime, &dependent);
        let job = runtime
            .dispatch(Dispatch {
                task: ROOT_TASK.into(),
                agent: ROOT_AGENT.into(),
                key: "synthetic-exhaustion".into(),
                explicit: false,
            })
            .await
            .unwrap();
        let answer = job.wait().await.unwrap();
        assert_next_dependent_line(kind, &runtime, &dependent, &mut collector);
        runtime.shutdown().await;
        drop((runtime, collector));

        let reopened = reopen_routes(kind, f, held).await;
        assert_leased_dependent(kind, &reopened, dependent, run_before).await;
        let after = cascade_tasks(reopened.storage.as_ref()).await;
        if let Some(sql) = &reopened.sqlite {
            sql.close().await.unwrap();
        }
        assert!(
            matches!(answer.as_ref(), Err(Error::Store(StoreError::StaleEpoch))),
            "{kind} {answer:?}"
        );
        assert_eq!(after, before, "{kind}");
    }
}

#[derive(Debug, PartialEq, Eq)]
enum StoredEventBytes {
    File(String),
    Sqlite {
        rows: Vec<(i64, i64, String, Vec<u8>)>,
        gaps: Vec<(i64, i64)>,
    },
}

#[tokio::test]
async fn c8_startup_closes_the_run_without_changing_stored_rows_or_gap() {
    use super::super::super::recovery::{PendingStarts, tests::Processes};

    for kind in BACKENDS {
        let root = tempfile::tempdir().unwrap();
        orch_core::test_support::assert_hermetic(root.path());
        let data_path = root.path().join("data");
        let startup_store = async |observe: bool| {
            let data = recovery_fixture::data(&data_path);
            let elapsed = crate::container::assembly::ElapsedSeam::scripted(|session| {
                Ok(orch_core::clock::ElapsedSample {
                    origin: orch_core::clock::ElapsedOrigin {
                        boot_id: "00000000-0000-4000-8000-000000000001".into(),
                        session: session.to_owned(),
                    },
                    millis: 1_000,
                })
            });
            let (authority, sql) = if kind == "file" {
                let store = Arc::new(FileStorage::native(&data).unwrap());
                let authority = Authority::begin_file(store, caller(), elapsed.source)
                    .await
                    .unwrap();
                (authority, None)
            } else {
                let (store, _) = recovery_fixture::sqlite(&data);
                let authority =
                    Authority::begin_with_source(store.clone(), caller(), elapsed.source.unwrap())
                        .await
                        .unwrap();
                (authority, Some(store))
            };
            let event_bytes = observe.then(|| {
                if kind == "file" {
                    assert_eq!(caller().project, "p");
                    let file = data
                        .database_path()
                        .with_file_name("file-native")
                        .join("p-70/state.json");
                    let document = std::fs::read_to_string(file).unwrap();
                    // This fixture owns the only project and the document is pretty-printed.
                    // Use the exact emitted bytes of the top-level events member.
                    let (_, events) = document.split_once("\n  \"events\": {\n").unwrap();
                    let (events, _) = events.split_once("\n  },\n").unwrap();
                    return StoredEventBytes::File(events.to_owned());
                }

                let db = recovery_fixture::open_connection(
                    &data,
                    recovery_fixture::ConnectionRole::Reader,
                    recovery_fixture::Synchronous::Normal,
                )
                .unwrap();
                let mut rows = db
                    .prepare(
                        "SELECT seq, at, type, CAST(payload AS BLOB) FROM run_events
         WHERE project_id = ?1 AND run_id = ?2 ORDER BY seq",
                    )
                    .unwrap();
                let rows = rows
                    .query_map([caller().project.as_str(), RUN], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                    })
                    .unwrap()
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .unwrap();
                let mut gaps = db
                    .prepare(
                        "SELECT after_seq, dropped FROM run_event_gaps
         WHERE project_id = ?1 AND run_id = ?2 ORDER BY after_seq",
                    )
                    .unwrap();
                let gaps = gaps
                    .query_map([caller().project.as_str(), RUN], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .unwrap()
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .unwrap();
                StoredEventBytes::Sqlite { rows, gaps }
            });
            (authority, sql, event_bytes)
        };
        let (previous, sql, _) = startup_store(false).await;
        let storage = previous.storage(&caller()).unwrap();
        let lease = claim_route_run(storage.as_ref()).await;
        let mut tail = marker();
        tail.data = serde_json::json!({ "text": "synthetic line after gap" });
        let expected_rows = [
            SequencedEvent {
                seq: 1,
                event: marker(),
            },
            SequencedEvent {
                seq: 4,
                event: tail,
            },
        ];
        let rows = expected_rows.clone();
        storage
            .transaction(caller(), Lane::Events, move |unit| {
                unit.append_events(RUN, &lease.lineage, lease.epoch, &rows)?;
                unit.record_event_gap(RUN, 1, 2)?;
                Ok(())
            })
            .await
            .unwrap();
        let expected_gap = EventGap {
            after_seq: 1,
            dropped: 2,
        };
        let sequence = previous.session.sequence;
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }
        drop((storage, previous));

        let (current, sql, bytes_before) = startup_store(true).await;
        assert_eq!(current.session.previous, Some(sequence), "{kind}");
        let storage = current.storage(&caller()).unwrap();
        let before = read(storage.as_ref()).await.unwrap();
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
        let owner = Owner::new_runtime(
            storage.clone(),
            ports.spool,
            caller(),
            current.session.lineage.clone(),
        );
        let report = PendingStarts::new(
            &current,
            &caller(),
            &Processes::new(None),
            &FixedClock::new(),
        )
        .unwrap()
        .recover(&owner)
        .await
        .unwrap();
        owner.shutdown().await.unwrap();
        drop((owner, storage, current));
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }

        let (after_restart, sql, bytes_after) = startup_store(true).await;
        let storage = after_restart.storage(&caller()).unwrap();
        let after = read(storage.as_ref()).await.unwrap();
        if let Some(sql) = sql {
            sql.close().await.unwrap();
        }
        assert_eq!(before.status, RunStatus::Preparing, "{kind}");
        assert_eq!(before.leases, 1, "{kind}");
        assert_eq!(before.events, expected_rows, "{kind}");
        assert_eq!(before.gaps, [expected_gap], "{kind}");
        assert_eq!(report.kept_runs, 0, "{kind}");
        assert_eq!(after.status, RunStatus::Cancelled, "{kind}");
        assert_eq!(after.leases, 0, "{kind}");
        assert_eq!(after.events, before.events, "{kind}");
        assert_eq!(after.gaps, before.gaps, "{kind}");
        assert_eq!(bytes_after.unwrap(), bytes_before.unwrap(), "{kind}");
        for line in expected_rows {
            assert_eq!(
                witnessed_once(&after.events, &after.gaps, &line),
                Ok(()),
                "{kind}"
            );
        }
    }
}

#[tokio::test]
async fn c9_failed_start_after_claim_closes_without_numbering_output() {
    const START_TASK: &str = "tsk_stop0001";
    for kind in BACKENDS {
        let mut f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        f.storage = held.storage.clone();
        orch_core::test_support::assert_hermetic(f.root.path());
        std::fs::create_dir(f.root.path().join(".orchestry")).unwrap();
        super::super::elapsed_stop::seed_requesting(&f, None).await;
        f.storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Task, START_TASK)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    unreachable!()
                };
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let runtime = route_runtime(&f, &held, &held.authority.session.lineage).await;
        let observed = Arc::new(std::sync::Mutex::new(None));
        let witness = observed.clone();
        let retainer = f.sqlite.as_ref().map(|sql| retainer(sql.clone()));
        runtime.retain_through(Arc::new(move |caller, lease, high| {
            let collector = match &retainer {
                Some(retainer) => retainer(caller, lease, high)?,
                None => Collector::after(high),
            };
            assert!(
                witness
                    .lock()
                    .unwrap()
                    .replace((lease.clone(), collector.share()))
                    .is_none()
            );
            Ok(collector)
        }));
        let job = runtime
            .dispatch(Dispatch {
                task: START_TASK.into(),
                agent: AGENT.into(),
                key: "synthetic-failed-start".into(),
                explicit: false,
            })
            .await
            .unwrap();
        let control = runtime
            .cancels
            .lock()
            .unwrap()
            .get(START_TASK)
            .unwrap()
            .clone();
        let answer = job.wait().await.unwrap();
        let (lease, collector) = observed
            .lock()
            .unwrap()
            .take()
            .expect("start must reach collector setup under its committed claim");
        assert_eq!(lease.task, START_TASK, "{kind}");
        assert_eq!(lease.run, RUN, "{kind}");
        assert_eq!(
            collector.last_sequence(),
            0,
            "{kind}: failed start numbered output"
        );
        assert_eq!(collector.inventory(), 0, "{kind}");
        let registered = control.retained().is_some();
        let live = control.live.lock().unwrap().snapshot();
        runtime.shutdown().await;
        drop((runtime, collector, control));
        let reopened = reopen_routes(kind, f, held).await;
        let stored = read(reopened.storage.as_ref()).await.unwrap();
        if let Some(sql) = &reopened.sqlite {
            sql.close().await.unwrap();
        }
        // The failed start is settled by its finish: the run of its committed
        // claim is Failed with the admission's refusal, no output numbered.
        assert!(
            matches!(
                answer.as_ref(),
                Ok(Outcome::Finished(Disposition::Committed))
            ),
            "{kind}: a settled failed start, got {answer:?}"
        );
        assert!(!registered, "{kind}: failed start registered a collector");
        assert!(live.is_empty(), "{kind}");
        assert_eq!(stored.status, RunStatus::Failed, "{kind}");
        assert!(
            stored
                .error
                .as_deref()
                .is_some_and(|error| error.contains("held execute admission closed")),
            "{kind}: {:?}",
            stored.error
        );
        assert_eq!(stored.leases, 0, "{kind}");
        assert!(stored.events.is_empty(), "{kind}");
        assert!(stored.gaps.is_empty(), "{kind}");
    }
}
