//! Joined-store replacements for the hosted s17c, s17d and s17e of
//! `orch-cli/tests/remote_peers.rs`, whose half-saved 1.0 starts a joined
//! worker cannot hold as written there (E906 item 3). Each leaves a worker
//! mirror behind on the real SQLite writer and starts a runtime over it twice.

use super::*;
use orch_core::store::leases::Lease;
use orch_domain::{Agent, Run, Task};

/// What one snapshot holds of the mirror `t1`, its run `r1` and its agent `a1`.
struct Mirror {
    task: Task,
    agent: Agent,
    run: Run,
    lease: Option<Lease>,
    runs: usize,
    retries: bool,
    records: [Record; 3],
}

async fn mirror(storage: &dyn Storage) -> Mirror {
    let view = storage.read(caller()).await.unwrap();
    let task_row = view.get(EntityKind::Task, "t1").await.unwrap().unwrap();
    let agent_row = view.get(EntityKind::Agent, "a1").await.unwrap().unwrap();
    let run_row = view.get(EntityKind::Run, "r1").await.unwrap().unwrap();
    let (Entity::Task(task), Entity::Agent(agent), Entity::Run(run)) =
        (&task_row.entity, &agent_row.entity, &run_row.entity)
    else {
        unreachable!()
    };
    let runs = view
        .list(
            &Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        )
        .await
        .unwrap()
        .items
        .len();
    Mirror {
        task: (**task).clone(),
        agent: (**agent).clone(),
        run: (**run).clone(),
        lease: view.read_lease("t1").await.unwrap(),
        runs,
        retries: view.read_retry("t1").await.unwrap().is_some(),
        records: [task_row, agent_row, run_row],
    }
}

/// A leased mirror as a worker holds one: the controller's labels and one
/// attempt. `status` and the process fields are where the earlier start stopped.
async fn seed_mirror(
    storage: &dyn Storage,
    status: RunStatus,
    pid: Option<u32>,
    identity: Option<&str>,
) {
    disposal_record_for(storage, "proj", "r1", "t1", "a1").await;
    let identity = identity.map(str::to_owned);
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Task, "t1")?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.labels = vec![
                "remote:controller".into(),
                "remote-ctl:controller-1".into(),
                "exec:synthetic-execution".into(),
            ];
            task.max_attempts = 1;
            unit.update(Entity::Task(task), row.revision)?;
            let row = unit.get(EntityKind::Run, "r1")?.unwrap();
            let Entity::Run(mut run) = row.entity else {
                unreachable!()
            };
            run.status = status;
            run.pid = pid;
            run.process_start = identity;
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// The daemon that writes the mirror and is then gone.
async fn earlier_generation<F>(data: &Path, write: F)
where
    F: AsyncFnOnce(&dyn Storage),
{
    let holder = real::data(data);
    let (storage, _) = real::sqlite(&holder);
    Authority::begin(storage.clone(), caller()).await.unwrap();
    write(storage.as_ref()).await;
    storage.close().await.unwrap();
}

/// One later daemon start: a new session, then R41 as production composes it.
async fn restarted(
    fixture: &diagnostic_fixture::Fixture,
    data: &Path,
    process: Arc<dyn HeldProcessManager>,
    now: i64,
) -> (Runtime, Arc<SqliteStorage>) {
    let holder = real::data(data);
    let (storage, _) = real::sqlite(&holder);
    let authority = Arc::new(Authority::begin(storage.clone(), caller()).await.unwrap());
    let ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
    let runtime = runtime(
        fixture,
        ports,
        authority,
        process,
        Arc::new(FixedClock::at(now)),
    )
    .await;
    (runtime, storage)
}

async fn stop(runtime: Runtime, storage: Arc<SqliteStorage>) {
    runtime.shutdown().await;
    drop(runtime);
    storage.close().await.unwrap();
}

/// The closure of a mirror the agent still owns: run ended at `now`, task
/// cancelled without a retry, agent free, no claim and no second run.
fn assert_closed(actual: &Mirror, now: i64) {
    assert_eq!(actual.run.status, RunStatus::Cancelled);
    assert_eq!(actual.run.finished_at, Some(iso_from_epoch_ms(now)));
    assert_eq!(actual.task.status, TaskStatus::Cancelled);
    assert_eq!(actual.agent.status, AgentStatus::Idle);
    assert_eq!(actual.agent.current_task, None);
    assert_eq!(actual.lease, None);
    assert_eq!(actual.runs, 1);
    assert!(!actual.retries);
}

#[tokio::test]
async fn dead_worker_mirror_reports_collector_loss_at_startup() {
    let fixture = diagnostic_fixture::Fixture::new("memory").await;
    let data = fixture.root.path().join("mirror-data");
    earlier_generation(&data, async |storage| {
        seed_mirror(storage, RunStatus::Running, Some(PID), Some(IDENTITY)).await;
    })
    .await;
    let process = Arc::new(Processes::new(None));
    let (runtime, storage) = restarted(&fixture, &data, process.clone(), 100).await;
    let closed = mirror(storage.as_ref()).await;
    assert_closed(&closed, 100);
    assert_eq!(process.probes.load(Ordering::SeqCst), 1);
    let expected = Some("Worker execution collector lost; outcome unknown");
    assert_eq!(closed.task.feedback.as_deref(), expected);
    assert_eq!(closed.run.error.as_deref(), expected);
    stop(runtime, storage).await;
}

/// Replaces `s17c_worker_restart_without_running_entry_cancels_partial_reservation`.
/// The joined store cannot hold a claim without its running entry, both being the
/// lease and run row, so the partial reservation here is a run with no lease.
#[tokio::test]
async fn worker_mirror_without_lease_closes_once_without_pid_lookup() {
    let fixture = diagnostic_fixture::Fixture::new("memory").await;
    let data = fixture.root.path().join("mirror-data");
    earlier_generation(&data, async |storage| {
        seed_mirror(storage, RunStatus::Running, Some(PID), Some(IDENTITY)).await;
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let lease = unit.get_lease("t1")?.unwrap();
                unit.release_lease("t1", &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await
            .unwrap();
    })
    .await;
    // The table would call the recorded process alive, were it ever asked.
    let process = Arc::new(Processes::new(Some(IDENTITY)));

    let (runtime, storage) = restarted(&fixture, &data, process.clone(), 100).await;
    let first = mirror(storage.as_ref()).await;
    assert_closed(&first, 100);
    stop(runtime, storage).await;

    let (runtime, storage) = restarted(&fixture, &data, process.clone(), 200).await;
    let second = mirror(storage.as_ref()).await;
    assert_eq!(second.records, first.records);
    assert_eq!(second.lease, None);
    assert_eq!(second.runs, 1);
    assert_eq!(process.probes.load(Ordering::SeqCst), 0);
    stop(runtime, storage).await;
}

/// Replaces `s17d_worker_restart_with_preparing_run_and_no_saved_pid_releases_reservation`.
/// A claim that stopped before the PID transaction (R146): no child was released.
/// The stub panics on any launch or signal. Only the owning agent's task and row
/// are written.
#[tokio::test]
async fn worker_mirror_preparing_restart_releases_without_launch() {
    for owned in [true, false] {
        eprintln!("owned={owned}");
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let data = fixture.root.path().join("mirror-data");
        let mut before = None;
        earlier_generation(&data, async |storage| {
            seed_mirror(storage, RunStatus::Preparing, None, None).await;
            storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    unit.add_intent(&IntentPayload::ProcessStart { run: "r1".into() }, 1)?;
                    if !owned {
                        let row = unit.get(EntityKind::Agent, "a1")?.unwrap();
                        let Entity::Agent(mut agent) = row.entity else {
                            unreachable!()
                        };
                        agent.current_task = None;
                        unit.update(Entity::Agent(agent), row.revision)?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            before = Some(mirror(storage).await.records);
        })
        .await;
        let before = before.unwrap();
        let process = Arc::new(Processes::new(Some(IDENTITY)));

        let (runtime, storage) = restarted(&fixture, &data, process.clone(), 100).await;
        let first = mirror(storage.as_ref()).await;
        if owned {
            assert_closed(&first, 100);
        } else {
            assert_eq!(first.run.status, RunStatus::Cancelled);
            assert_eq!(first.lease, None);
            assert_eq!(first.records[..2], before[..2]);
        }
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_intent(1).await.unwrap().unwrap().done_at,
            Some(100)
        );
        drop(view);
        stop(runtime, storage).await;

        let (runtime, storage) = restarted(&fixture, &data, process.clone(), 200).await;
        let second = mirror(storage.as_ref()).await;
        assert_eq!(second.records, first.records);
        assert_eq!(second.lease, None);
        assert_eq!(second.runs, 1);
        assert_eq!(process.probes.load(Ordering::SeqCst), 0);
        stop(runtime, storage).await;
    }
}

/// Replaces `s17e_worker_restart_ignores_unrelated_recycled_saved_pid`. The
/// recorded PID now belongs to a real decoy, observed by the real process port,
/// under a recorded identity that is not the decoy's, or under none.
#[tokio::test]
async fn worker_mirror_reused_pid_does_not_signal_or_reserve() {
    for recorded in [Some("linux:synthetic-boot:1"), None] {
        eprintln!("recorded={recorded:?}");
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let data = fixture.root.path().join("mirror-data");
        let mut decoy = expiry_child(
            fixture.root.path(),
            None,
            "/bin/cat",
            &[],
            orch_core::process::StdioMode::Pipe,
        );
        let pid = decoy.pid;
        let (process, _work, _seal) = held_manager(fixture.root.path());
        let alive = process.observe(pid).unwrap().expect("running decoy");
        assert_ne!(Some(alive.as_str()), recorded);
        earlier_generation(&data, async |storage| {
            seed_mirror(storage, RunStatus::Running, Some(pid), recorded).await;
        })
        .await;

        let (runtime, storage) = restarted(&fixture, &data, process.clone(), 100).await;
        let first = mirror(storage.as_ref()).await;
        assert_closed(&first, 100);
        assert_eq!(first.run.pid, Some(pid));
        assert_eq!(first.run.process_start.as_deref(), recorded);
        assert_eq!(process.observe(pid).unwrap(), Some(alive.clone()));
        stop(runtime, storage).await;

        let (runtime, storage) = restarted(&fixture, &data, process.clone(), 200).await;
        let second = mirror(storage.as_ref()).await;
        assert_eq!(second.records, first.records);
        assert_eq!(second.lease, None);
        assert_eq!(process.observe(pid).unwrap(), Some(alive));

        // A replacement takes the freed agent while the decoy still runs.
        let task = storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = "replacement".into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                unit.create(Entity::Task(Box::new(task)))
            })
            .await
            .unwrap();
        let gate = runtime.admit_claim().await.unwrap().unwrap();
        let claimed = crate::orchestrator::claim_v2::claim(
            storage.as_ref(),
            caller(),
            crate::orchestrator::claim_v2::ClaimRequest {
                task_id: "replacement".into(),
                task_revision: task.revision,
                agent_id: "a1".into(),
                agent_revision: second.records[1].revision,
                run_id: "replacement-run".into(),
                now_ms: 200,
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            claimed,
            crate::orchestrator::claim_v2::ClaimResult::Reserved { lease, .. }
                if lease.agent == "a1" && lease.run == "replacement-run"
        ));
        drop(gate);
        stop(runtime, storage).await;
        drop(decoy.stdin.take());
        tokio::time::timeout(Duration::from_secs(10), decoy.exit.wait())
            .await
            .expect("the decoy exits when its stdin closes");
    }
}
