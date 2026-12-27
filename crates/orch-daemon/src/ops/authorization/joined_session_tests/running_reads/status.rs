//! `state.get` and `status.get` from one snapshot and its claims.
//!
//! Claims, runs and peer rows are invented and written through storage, or by
//! SQL while no one else holds the database: nothing claims work by dispatch.
//! Startup recovery closes an unfinished run of an earlier session unless its
//! binding is not judged here, so where the running owner must keep a claim,
//! only a bound one is stored before the start ([`start_claimed`]).
//! Where a case needs damaged rows, or an exact number of attention records,
//! the snapshot comes from storage alone, without the running owner, whose own
//! startup and maintenance would read and write those rows too.

use std::cell::Cell;
use std::future::Future;
use std::path::Path;

use orch_core::store::attention::{AttentionFacts, ResolutionReason};
use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::restart::{ExecutionIdentity, PeerReservation, ReservationOutcome};
use orch_core::store::leases::{ClaimOutcome, Lease, NewLease};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, ConfigEntry, Principal, Sort, Storage, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::{OrchestratorState, RunEvent, RunEventType, default_state};
use orch_engine::NativeReadError;
use orch_engine::container::NativeRuntime;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{ConnectionRole, SqliteStorage, Synchronous, open_connection};

use super::registry::standalone_failure;
use super::{
    Authenticated, COMMIT, CallerKind, Entity, EntityKind, ErrorBody, ErrorCode, Execution, Filter,
    Fixture, Lane, NOW, OpContext, PageRequest, Paths, ReadReply, RequestFrame3, SEEDED_TASK,
    SessionMode, StorageExt, Value, assert_refused, cli, fixture, frame, holder,
    iso_from_epoch_ms as iso, json, open_storage, owner, record, result, served_facts, session,
    start, stop_and_reopen, task, task_row, within, work_state, worker,
};
use crate::ops::authorization::joined_reads::status::{AdmittedStatus, StatusWork};
use crate::ops::authorization::joined_session_tests::running_changes::registry::legacy_handler;
use crate::ops::protocol3::read_error;
use crate::ops::state_projection::DaemonProcess;

/// The instant claims are granted and calls are served: far enough ahead that
/// no sweep of the running owner finds a seeded lease expired.
const GRANTED: i64 = 4_000_000_000_000;
const DAEMON_PID: u32 = 4242;
/// The session every seeded peer row belongs to.
const PEER_SESSION: &str = "0123456789abcdef0123456789abcdef";

fn daemon() -> DaemonProcess {
    DaemonProcess {
        pid: DAEMON_PID,
        started_at: iso(NOW),
    }
}

fn state_get() -> RequestFrame3 {
    frame("state.get", json!({}))
}

fn status_get() -> RequestFrame3 {
    frame("status.get", json!({}))
}

/// Where a seeded claim was sent.
#[derive(Clone, Copy)]
enum Sent {
    Local,
    Unanswered(&'static str),
    Acknowledged(&'static str),
}

#[derive(Clone, Copy)]
struct Seed {
    task: &'static str,
    agent: &'static str,
    /// The run's status, or no run row at all.
    run: Option<&'static str>,
    /// Seconds after `NOW` at which the run started.
    started: i64,
    sent: Sent,
}

impl Seed {
    const fn local(task: &'static str, agent: &'static str, run: &'static str) -> Self {
        Self {
            task,
            agent,
            run: Some(run),
            started: 0,
            sent: Sent::Local,
        }
    }

    fn run_id(&self) -> String {
        format!("run_{}", self.task)
    }
}

fn run_row(id: &str, task: &str, agent: &str, status: &str, started_at: i64) -> Entity {
    Entity::Run(Box::new(
        serde_json::from_value(json!({
            "id": id, "task_id": task, "agent_id": agent, "attempt": 1, "status": status,
            "started_at": iso(started_at), "workspace_path": "invented-workspace",
            "prompt": "invented prompt",
        }))
        .expect("the literal fixture row is a valid run"),
    ))
}

fn agent_row(id: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "claude", "status": "idle",
            "role": "Invented role",
            "config": {"env": {"SYNTHETIC_NAME": "invented-value"}},
            "stats": {
                "tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0,
            },
        }))
        .expect("the invented agent is valid"),
    ))
}

fn setting(key: &str, value: &str) -> Entity {
    Entity::Config(ConfigEntry {
        key: key.into(),
        value: value.into(),
    })
}

async fn store(data: &Path, project: &str, rows: Vec<Entity>) {
    let storage = open_storage(data);
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            for row in rows {
                unit.create(row)?;
            }
            Ok(())
        })
        .await
        .expect("the invented rows are stored");
    storage.close().await.expect("the seeding storage closes");
}

/// The task, any run and the claim of each seed, in one unit of work.
fn claim_rows(unit: &mut dyn UnitOfWork, seeds: &[Seed]) -> Result<Vec<Lease>, StoreError> {
    let mut leases = Vec::new();
    for seed in seeds {
        unit.create(Entity::Task(Box::new(task_row(
            seed.task,
            "Invented claimed task",
            "in_progress",
        ))))?;
        if let Some(status) = seed.run {
            unit.create(run_row(
                &seed.run_id(),
                seed.task,
                seed.agent,
                status,
                NOW + seed.started * 1000,
            ))?;
        }
        let claim = NewLease {
            task: seed.task.into(),
            agent: seed.agent.into(),
            run: seed.run_id(),
        };
        match unit.claim_lease(&claim, GRANTED)? {
            ClaimOutcome::Granted(lease) => leases.push(lease),
            ClaimOutcome::Held(held) => panic!("the claim is new: {held:?}"),
        }
    }
    Ok(leases)
}

/// Stores a task, a run and a lease for each seed, then its peer rows.
async fn seed_claims(data: &Path, project: &str, seeds: &[Seed]) -> Vec<Lease> {
    let owned = seeds.to_vec();
    let storage = open_storage(data);
    let leases = storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            claim_rows(unit, &owned)
        })
        .await
        .expect("the invented claims are stored");
    storage.close().await.expect("the seeding storage closes");
    seed_peer_rows(data, project, seeds, &leases);
    leases
}

/// One write through the running owner of the storage.
async fn write_running(runtime: &NativeRuntime, project: &str, work: WriteWork) {
    runtime
        .write(owner(project), work)
        .await
        .expect("the write is admitted")
        .result
        .expect("the invented rows commit");
}

/// Start the runtime over `seeds`: a bound claim is stored before the start,
/// which keeps it, and every other one after it, through the running owner.
/// Returns the leases by task, and each run with its revision as read in that
/// write, after the start and before any view.
async fn start_claimed(
    fixture: &Fixture,
    seeds: &[Seed],
) -> (NativeRuntime, Vec<Lease>, Vec<(String, u64)>) {
    let project = fixture.served.key.clone();
    let (bound, late): (Vec<Seed>, Vec<Seed>) = seeds
        .iter()
        .copied()
        .partition(|seed| matches!(seed.sent, Sent::Acknowledged(_)));
    let mut leases = seed_claims(&fixture.data, &project, &bound).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;

    let runs: Vec<String> = seeds
        .iter()
        .filter(|seed| seed.run.is_some())
        .map(Seed::run_id)
        .collect();
    let served = project.clone();
    let (sent, written) = std::sync::mpsc::channel();
    let work: WriteWork = Box::new(move |unit| {
        let claimed = claim_rows(unit, &late)?;
        for (seed, lease) in late.iter().zip(&claimed) {
            let Sent::Unanswered(key) = seed.sent else {
                continue;
            };
            let session = unit
                .get_restart_session()?
                .expect("the running owner began a session");
            let reservation = PeerReservation {
                lease: lease.clone(),
                session: session.sequence,
                controller_id: "controller".into(),
                alias: "peer".into(),
                execution_key: key.into(),
            };
            assert_eq!(
                unit.reserve_peer(&session, &reservation)?,
                ReservationOutcome::Created,
                "{served}"
            );
        }
        let mut revisions = Vec::new();
        for run in runs {
            let row = unit.get(EntityKind::Run, &run)?.expect("a seeded run");
            revisions.push((run, row.revision.get()));
        }
        sent.send((claimed, revisions))
            .expect("the test holds the receiver");
        Ok(())
    });
    write_running(&runtime, &project, work).await;
    let (claimed, revisions) = written.try_recv().expect("the write ran");
    leases.extend(claimed);
    leases.sort_by(|a, b| a.task.cmp(&b.task));
    (runtime, leases, revisions)
}

/// Runs SQL while no one else holds the database, and commits it. A macro, as
/// this crate does not name the transaction's type.
macro_rules! offline {
    ($data:expr, |$tx:ident| $work:block) => {{
        let directory = DataDir::acquire($data, &holder()).expect("the fixture writer is closed");
        let mut writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the offline fixture writer opens");
        let $tx = writer.transaction().expect("offline seeding begins");
        $work
        $tx.commit().expect("the offline rows commit");
    }};
}

fn seed_peer_rows(data: &Path, project: &str, seeds: &[Seed], leases: &[Lease]) {
    offline!(data, |tx| {
        let mut peer_session = None;
        for (seed, lease) in seeds.iter().zip(leases) {
            let (key, acknowledged) = match seed.sent {
                Sent::Local => continue,
                Sent::Unanswered(key) => (key, false),
                Sent::Acknowledged(key) => (key, true),
            };
            let sequence = *peer_session.get_or_insert_with(|| {
                tx.execute(
                    "INSERT INTO restart_sessions(identity,lineage,previous) \
                     VALUES(?1,?2,NULL)",
                    [PEER_SESSION, lease.lineage.as_str()],
                )
                .expect("the peer session is seeded");
                let sequence = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO restart_head(singleton,session) VALUES(1,?1)",
                    [sequence],
                )
                .expect("the peer session is the head");
                sequence
            });
            tx.execute(
                "INSERT INTO peer_reservations(project_id,task_id,agent_id,run_id,lineage,epoch,\
                 expires_at,session,controller_id,alias,execution_key,state) \
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'controller','peer',?9,\
                 CASE ?10 WHEN 1 THEN 'bound' ELSE 'uncertain' END)",
                (
                    project,
                    &lease.task,
                    &lease.agent,
                    &lease.run,
                    &lease.lineage,
                    i64::try_from(lease.epoch).expect("a small epoch"),
                    lease.expires_at,
                    sequence,
                    key,
                    acknowledged,
                ),
            )
            .expect("the reservation is seeded");
            if !acknowledged {
                continue;
            }
            let evidence = serde_json::to_string(&ExecutionIdentity::PeerV2 {
                controller_id: "controller".into(),
                alias: "peer".into(),
                execution_key: key.into(),
                worker_task_id: "mirror".into(),
                session: "worker:0123456789abcdef0123456789abcdef".into(),
            })
            .expect("the evidence serializes");
            tx.execute(
                "INSERT INTO restart_bindings(project_id,task_id,agent_id,run_id,lineage,epoch,\
                 expires_at,session,evidence) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                (
                    project,
                    &lease.task,
                    &lease.agent,
                    &lease.run,
                    &lease.lineage,
                    i64::try_from(lease.epoch).expect("a small epoch"),
                    lease.expires_at,
                    sequence,
                    &evidence,
                ),
            )
            .expect("the binding is seeded");
        }
    });
}

fn task_caller(project: &str, lease: &Lease) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Task {
            identity: "task".into(),
            task: lease.task.clone(),
            run: lease.run.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
        },
    }
}

/// Admit `request` and answer it, counting each time the owner of the storage is
/// asked for a snapshot.
async fn view<F>(
    project: &str,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    lease: Option<&Lease>,
    request: &RequestFrame3,
    asked: &Cell<usize>,
    read: impl FnOnce(Caller, StatusWork) -> F,
) -> Result<ReadReply, ErrorBody>
where
    F: Future<Output = Result<Result<ReadReply, ErrorBody>, NativeReadError>>,
{
    AdmittedStatus::admit(
        &served_facts(project, lease, GRANTED),
        connection,
        authenticated,
        request,
        COMMIT,
    )?
    .run(daemon(), |caller, work| {
        asked.set(asked.get() + 1);
        read(caller, work)
    })
    .await
}

/// The snapshot and claims of storage itself, with no owner running over it.
async fn from_storage(
    storage: &SqliteStorage,
    caller: Caller,
    work: StatusWork,
) -> Result<Result<ReadReply, ErrorBody>, NativeReadError> {
    let (snapshot, claims) = storage.read_with_activity(caller).await?;
    Ok(work(snapshot.as_ref(), claims).await)
}

/// One view for the owner through a connection of `kind`, from storage alone.
async fn stored_view(
    storage: &SqliteStorage,
    project: &str,
    kind: CallerKind,
    mode: SessionMode,
    request: &RequestFrame3,
) -> Result<ReadReply, ErrorBody> {
    let connection = session(kind, mode);
    let authenticated = record(&connection, owner(project), None);
    view(
        project,
        &connection,
        Some(&authenticated),
        None,
        request,
        &Cell::new(0),
        |caller, work| from_storage(storage, caller, work),
    )
    .await
}

fn expected_state(onboarding: bool) -> OrchestratorState {
    let mut state = default_state();
    state.pid = Some(DAEMON_PID);
    state.started_at = Some(iso(NOW));
    state.onboarding_completed = Some(onboarding);
    state
}

fn keys(object: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = object
        .as_object()
        .expect("an object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort();
    keys
}

const RUNNING_SET: [Seed; 3] = [
    Seed {
        task: "tsk_a_local",
        agent: "agt_local",
        run: Some("running"),
        started: 20,
        sent: Sent::Local,
    },
    Seed {
        task: "tsk_b_bound",
        agent: "agt_bound@peer",
        run: Some("running"),
        started: 10,
        sent: Sent::Acknowledged("key-bound"),
    },
    Seed {
        task: "tsk_c_wait",
        agent: "agt_wait",
        run: Some("preparing"),
        started: 0,
        sent: Sent::Local,
    },
];

async fn exercise_both_readers() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    store(
        &fixture.data,
        &project,
        vec![agent_row("agt_local"), agent_row("agt_bound@peer")],
    )
    .await;
    let (runtime, leases, _) = start_claimed(&fixture, &RUNNING_SET).await;
    let local = leases[0].clone();
    write_running(
        &runtime,
        &project,
        Box::new(move |unit| {
            let event = SequencedEvent {
                seq: 1,
                event: RunEvent {
                    timestamp: iso(NOW + 30_000),
                    event_type: RunEventType::AgentOutput,
                    data: json!({}),
                },
            };
            unit.append_events(&local.run, &local.lineage, local.epoch, &[event])?;
            Ok(())
        }),
    )
    .await;
    let asked = Cell::new(0);

    let owner_connection = cli();
    let owner_record = record(&owner_connection, owner(&project), None);
    let task_connection = session(CallerKind::Agent, SessionMode::Normal);
    let task_record = record(
        &task_connection,
        task_caller(&project, &leases[0]),
        Some(leases[0].clone()),
    );
    let mut states = Vec::new();
    let mut statuses = Vec::new();
    for (connection, authenticated, lease) in [
        (&owner_connection, &owner_record, None),
        (&task_connection, &task_record, Some(&leases[0])),
    ] {
        for (request, into) in [(state_get(), &mut states), (status_get(), &mut statuses)] {
            into.push(result(
                view(
                    &project,
                    connection,
                    Some(authenticated),
                    lease,
                    &request,
                    &asked,
                    |caller, work| runtime.read_active(caller, work),
                )
                .await,
            ));
        }
    }
    assert_eq!(asked.get(), 4);

    assert_eq!(states[0], states[1], "one running set for both");
    let state = &states[0];
    // By start, then task: here the reverse of the order by task.
    let order: Vec<&str> = state["running"]
        .as_object()
        .expect("running entries")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(order, ["tsk_b_bound", "tsk_a_local"]);
    assert_eq!(state["claimed"], json!(["tsk_c_wait"]));
    assert_eq!(
        state["running"]["tsk_b_bound"],
        json!({
            "run_id": "run_tsk_b_bound", "agent_id": "agt_bound@peer",
            "task_id": "tsk_b_bound", "pid": 0,
            "started_at": iso(NOW + 10_000), "last_event_at": iso(NOW + 10_000),
            "remote": {"alias": "peer", "exec_key": "key-bound", "phase": "running"},
        })
    );
    assert_eq!(
        state["running"]["tsk_a_local"],
        json!({
            "run_id": "run_tsk_a_local", "agent_id": "agt_local",
            "task_id": "tsk_a_local", "pid": 0,
            "started_at": iso(NOW + 20_000), "last_event_at": iso(NOW + 30_000),
        })
    );
    assert_eq!(state["pid"], DAEMON_PID);
    assert_eq!(state["started_at"], iso(NOW));

    for status in &statuses {
        assert_eq!(&status["state"], state);
    }
    // The task's own reply carries no agent environment and no count.
    let task_status = serde_json::to_string(&statuses[1]).expect("a result serializes");
    assert!(!task_status.contains("invented-value"), "{task_status}");
    assert!(!task_status.contains("\"env\""), "{task_status}");
    assert!(statuses[1].get("open_attention").is_none());
    assert_eq!(statuses[1]["agents"].as_array().expect("agents").len(), 2);
    assert!(statuses[0]["open_attention"].is_u64());

    // MCP is told the status and not the bare state.
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let mcp_record = record(&mcp, owner(&project), None);
    let status = result(
        view(
            &project,
            &mcp,
            Some(&mcp_record),
            None,
            &status_get(),
            &asked,
            |caller, work| runtime.read_active(caller, work),
        )
        .await,
    );
    assert_eq!(&status["state"], state);
    assert!(status.get("open_attention").is_none());
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn a_leased_task_sees_the_same_running_set_as_the_owner() {
    within(exercise_both_readers);
}

async fn exercise_phases() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let preparing = |task, agent, sent| Seed {
        task,
        agent,
        run: Some("preparing"),
        started: 0,
        sent,
    };
    let (runtime, _, _) = start_claimed(
        &fixture,
        &[
            Seed {
                task: "tsk_a_running",
                agent: "agt_a@peer",
                run: Some("running"),
                started: 0,
                sent: Sent::Unanswered("key-a"),
            },
            preparing("tsk_b_queued", "agt_b@peer", Sent::Acknowledged("key-b")),
            preparing("tsk_c_sent", "agt_c@peer", Sent::Unanswered("key-c")),
            preparing("tsk_d_local", "agt_d", Sent::Local),
        ],
    )
    .await;
    let connection = cli();
    let owner_record = record(&connection, owner(&project), None);
    let state = result(
        view(
            &project,
            &connection,
            Some(&owner_record),
            None,
            &state_get(),
            &Cell::new(0),
            |caller, work| runtime.read_active(caller, work),
        )
        .await,
    );
    let running = &state["running"];
    assert_eq!(
        keys(running),
        ["tsk_a_running", "tsk_b_queued", "tsk_c_sent"]
    );
    for (task, key, phase) in [
        ("tsk_a_running", "key-a", "running"),
        ("tsk_b_queued", "key-b", "queued"),
        ("tsk_c_sent", "key-c", "dispatched"),
    ] {
        assert_eq!(
            running[task]["remote"],
            json!({"alias": "peer", "exec_key": key, "phase": phase}),
            "{task}"
        );
    }
    assert_eq!(state["claimed"], json!(["tsk_d_local"]));
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn a_preparing_peer_run_is_running_and_a_preparing_local_run_is_claimed() {
    within(exercise_phases);
}

async fn exercise_refusals() {
    let fixture = fixture().await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let other_connection = cli();
    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: GRANTED + 100,
    };
    let newer = Lease {
        epoch: 2,
        ..held.clone()
    };
    let expired = Lease {
        expires_at: GRANTED - 1,
        ..held.clone()
    };
    let another_run = Lease {
        run: "run_2".into(),
        ..held.clone()
    };
    let in_project = |caller: Caller| Caller {
        project: project.into(),
        ..caller
    };
    let owner_record = record(&connection, owner(project), None);
    let worker_record = record(&connection, in_project(worker()), None);
    let foreign_record = record(&connection, owner("synthetic-other"), None);
    let unbound_task = record(&connection, in_project(task()), None);
    let bound_task = record(&connection, in_project(task()), Some(held.clone()));
    let others_record = record(&other_connection, owner(project), None);
    let asked = Cell::new(0);

    for request in [state_get(), status_get()] {
        for (what, served_project, lease, authenticated) in [
            ("a worker", project, None, Some(&worker_record)),
            (
                "another project's owner",
                project,
                None,
                Some(&foreign_record),
            ),
            (
                "another served project",
                "synthetic-other",
                None,
                Some(&owner_record),
            ),
            ("a task with no lease", project, None, Some(&unbound_task)),
            ("an older epoch", project, Some(&newer), Some(&bound_task)),
            (
                "an expired lease",
                project,
                Some(&expired),
                Some(&bound_task),
            ),
            (
                "another run's lease",
                project,
                Some(&another_run),
                Some(&bound_task),
            ),
            (
                "another connection's record",
                project,
                None,
                Some(&others_record),
            ),
            ("no record", project, None, None),
        ] {
            let reply = view(
                served_project,
                &connection,
                authenticated,
                lease,
                &request,
                &asked,
                |caller, work| runtime.read_active(caller, work),
            )
            .await;
            assert_refused(reply, ErrorCode::NotPermitted, what);
        }
    }

    let mcp = session(CallerKind::Mcp, SessionMode::Normal);
    let mcp_record = record(&mcp, owner(project), None);
    let reply = view(
        project,
        &mcp,
        Some(&mcp_record),
        None,
        &state_get(),
        &asked,
        |caller, work| runtime.read_active(caller, work),
    )
    .await;
    assert_refused(reply, ErrorCode::NotPermitted, "MCP state.get");

    let reply = view(
        project,
        &connection,
        Some(&owner_record),
        None,
        &frame("task.get", json!({"id": SEEDED_TASK})),
        &asked,
        |caller, work| runtime.read_active(caller, work),
    )
    .await;
    assert_refused(reply, ErrorCode::InvalidArguments, "task.get");
    assert_eq!(asked.get(), 0, "a refused call asks for no snapshot");

    // The supplier opens the snapshot for another caller of the same project.
    let stranger = Caller {
        principal: Principal::Owner {
            identity: "another-owner".into(),
        },
        project: project.into(),
    };
    for request in [state_get(), status_get()] {
        let reply = view(
            project,
            &connection,
            Some(&owner_record),
            None,
            &request,
            &asked,
            |_, work| runtime.read_active(stranger.clone(), work),
        )
        .await;
        assert_refused(reply, ErrorCode::NotPermitted, "another caller's snapshot");
    }

    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    for request in [state_get(), status_get()] {
        let reply = view(
            project,
            &connection,
            Some(&owner_record),
            None,
            &request,
            &asked,
            |caller, work| runtime.read_active(caller, work),
        )
        .await;
        assert_refused(reply, ErrorCode::ShuttingDown, "a sealed owner");
    }
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn state_and_status_refuse_before_any_supplier_call() {
    within(exercise_refusals);
}

/// A claim can be released between admission and the pin, and the admitted lease
/// can name another agent than the claim does.
async fn exercise_changed_claim() {
    for (request, agent) in [
        (state_get(), "/running/tsk_a/agent_id"),
        (status_get(), "/state/running/tsk_a/agent_id"),
    ] {
        let fixture = fixture().await;
        let project = fixture.served.key.clone();
        let leases = seed_claims(
            &fixture.data,
            &project,
            &[Seed::local("tsk_a", "agt_a", "running")],
        )
        .await;
        let held = leases[0].clone();
        let storage = open_storage(&fixture.data);
        let connection = cli();
        let answer = async |admitted: &Lease, release: bool| {
            let authenticated = record(
                &connection,
                task_caller(&project, admitted),
                Some(admitted.clone()),
            );
            view(
                &project,
                &connection,
                Some(&authenticated),
                Some(admitted),
                &request,
                &Cell::new(0),
                |caller, work| async {
                    // The call is admitted and no snapshot is pinned yet.
                    if release {
                        let (lineage, epoch) = (admitted.lineage.clone(), admitted.epoch);
                        storage
                            .transaction(owner(&project), Lane::Entities, move |unit| {
                                unit.release_lease("tsk_a", &lineage, epoch)
                            })
                            .await
                            .expect("the claim is released");
                    }
                    from_storage(&storage, caller, work).await
                },
            )
            .await
        };

        assert_eq!(
            result(answer(&held, false).await).pointer(agent),
            Some(&json!("agt_a"))
        );
        let other_agent = Lease {
            agent: "agt_other".into(),
            ..held.clone()
        };
        assert_refused(
            answer(&other_agent, false).await,
            ErrorCode::General,
            "another agent than the claim's",
        );
        assert_refused(
            answer(&held, true).await,
            ErrorCode::Conflict,
            "a lease released after admission",
        );
        storage.close().await.expect("the storage closes");
    }
}

#[test]
fn a_claim_that_changed_after_admission_gives_no_view() {
    within(exercise_changed_claim);
}

async fn exercise_attention_count() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let storage = open_storage(&fixture.data);
    let count = async |storage: &SqliteStorage, kind, mode| {
        result(stored_view(storage, &project, kind, mode, &status_get()).await)
    };
    let modes = [SessionMode::Normal, SessionMode::ReadOnly];
    let others = [
        CallerKind::Web,
        CallerKind::Tui,
        CallerKind::Agent,
        CallerKind::Mcp,
    ];

    for mode in modes {
        assert_eq!(
            count(&storage, CallerKind::Cli, mode).await["open_attention"],
            0
        );
    }

    let lineage = storage
        .transaction(owner(&project), Lane::Entities, |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "tsk_lineage".into(),
                    agent: "agt_lineage".into(),
                    run: "run_lineage".into(),
                },
                GRANTED,
            )?
            else {
                panic!("the claim is new")
            };
            unit.release_lease("tsk_lineage", &lease.lineage, lease.epoch)?;
            Ok(lease.lineage)
        })
        .await
        .expect("the database names its lineage");
    storage
        .transaction(owner(&project), Lane::Entities, move |unit| {
            for number in 0..1001 {
                unit.open_attention(
                    &AttentionFacts::StrandedLease {
                        run: format!("run_{number}"),
                        task: format!("tsk_{number}"),
                        lineage: lineage.clone(),
                        epoch: 1,
                        task_in_progress: true,
                        agent_busy: false,
                    },
                    1,
                )?;
            }
            let resolved = unit.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 1,
                    oldest_waiting_at: 1,
                },
                1,
            )?;
            unit.resolve_attention(
                resolved.id,
                resolved.revision,
                ResolutionReason::DispatchEnabled,
                2,
            )?;
            Ok(())
        })
        .await
        .expect("the invented records are stored");

    for mode in modes {
        assert_eq!(
            count(&storage, CallerKind::Cli, mode).await["open_attention"],
            1001,
            "every open record and no resolved one"
        );
        for kind in others {
            assert!(
                count(&storage, kind, mode)
                    .await
                    .get("open_attention")
                    .is_none()
            );
        }
    }
    storage.close().await.expect("the storage closes");

    // With records no read accepts, any call for them fails the view, so a view
    // which succeeds asked for none.
    offline!(&fixture.data, |tx| {
        let damaged = tx
            .execute("UPDATE attention SET kind='synthetic-damage'", [])
            .expect("the records are damaged");
        assert_eq!(damaged, 1002);
    });
    let storage = open_storage(&fixture.data);
    for mode in modes {
        for kind in others {
            let status = count(&storage, kind, mode).await;
            assert!(status.get("open_attention").is_none());
        }
        let reply = stored_view(&storage, &project, CallerKind::Cli, mode, &status_get()).await;
        assert_failed(
            reply,
            ErrorCode::InvalidArguments,
            "the owner's CLI reads the records",
        );
    }
    // The bare state names no count, so not even the CLI's asks for a record.
    result(
        stored_view(
            &storage,
            &project,
            CallerKind::Cli,
            SessionMode::Normal,
            &state_get(),
        )
        .await,
    );
    storage.close().await.expect("the storage closes");
}

#[test]
fn only_the_owners_cli_gets_the_open_count() {
    within(exercise_attention_count);
}

/// The ids and revisions of a whole list in its default order, in one page.
async fn listed(storage: &SqliteStorage, project: &str, filter: Filter) -> Vec<(String, u64)> {
    let snapshot = storage
        .read(owner(project))
        .await
        .expect("a snapshot opens");
    let page = PageRequest {
        limit: 1000,
        cursor: None,
        sort: Sort::Default,
        with_count: false,
    };
    let found = snapshot.list(&filter, &page).await.expect("the rows list");
    assert!(found.next_cursor.is_none(), "one page holds them all");
    found
        .items
        .iter()
        .map(|row| (row.entity.id().to_owned(), row.revision.get()))
        .collect()
}

fn named(rows: &Value) -> Vec<(String, u64)> {
    rows.as_array()
        .expect("a list of rows")
        .iter()
        .map(|row| {
            (
                row["id"].as_str().expect("an id").to_owned(),
                row["revision"].as_u64().expect("a revision"),
            )
        })
        .collect()
}

async fn exercise_status_order() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(&project), Lane::Entities, |unit| {
            for number in (0..105).rev() {
                let mut row = task_row(&format!("tsk_{number:03}"), "Invented task", "todo");
                row.priority = 1 + number % 4;
                unit.create(Entity::Task(Box::new(row)))?;
                unit.create(agent_row(&format!("agt_{number:03}")))?;
            }
            let first = unit.create(entry_task("tsk_updated", "Before update"))?;
            unit.update(entry_task("tsk_updated", "After update"), first.revision)?;
            unit.create(setting("project.name", "\"invented-name\""))?;
            Ok(())
        })
        .await
        .expect("the invented rows are stored");
    let tasks = listed(
        &storage,
        &project,
        Filter::Tasks {
            status: None,
            goal: None,
        },
    )
    .await;
    let agents = listed(&storage, &project, Filter::Agents).await;
    assert_eq!((tasks.len(), agents.len()), (106, 105));
    assert!(tasks.contains(&("tsk_updated".into(), 2)));

    let status = result(
        stored_view(
            &storage,
            &project,
            CallerKind::Web,
            SessionMode::Normal,
            &status_get(),
        )
        .await,
    );
    assert_eq!(status["project_name"], "invented-name");
    assert_eq!(named(&status["tasks"]), tasks);
    assert_eq!(named(&status["agents"]), agents);
    storage.close().await.expect("the storage closes");
}

fn entry_task(id: &str, title: &str) -> Entity {
    Entity::Task(Box::new(task_row(id, title, "todo")))
}

#[test]
fn status_keeps_the_first_order_and_names_revisions() {
    within(exercise_status_order);
}

async fn exercise_retries() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let due = |number: i64| NOW + (number % 3) * 1000;
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(&project), Lane::Entities, move |unit| {
            for number in (0..101).rev() {
                unit.put_retry(&Retry {
                    task: format!("tsk_{number:03}"),
                    attempt: 1,
                    due_at: due(number),
                    error: format!("invented failure {number}"),
                })?;
            }
            Ok(())
        })
        .await
        .expect("the invented retries are stored");
    let mut expected: Vec<(i64, String, i64)> = (0..101)
        .map(|number| (due(number), format!("tsk_{number:03}"), number))
        .collect();
    expected.sort();
    let expected: Vec<Value> = expected
        .into_iter()
        .map(|(due_at, task, number)| {
            json!({
                "task_id": task, "attempt": 1, "due_at": iso(due_at),
                "error": format!("invented failure {number}"),
            })
        })
        .collect();

    let state = result(
        stored_view(
            &storage,
            &project,
            CallerKind::Cli,
            SessionMode::Normal,
            &state_get(),
        )
        .await,
    );
    assert_eq!(state["retry_queue"], json!(expected));
    storage.close().await.expect("the storage closes");
}

#[test]
fn state_keeps_every_retry_in_order() {
    within(exercise_retries);
}

/// What is wrong with the one claim or setting of a damaged project.
#[derive(Debug, Clone, Copy)]
enum Damage {
    NoRun,
    OtherTask,
    OtherAgent,
    Finished,
    Onboarding,
    ProjectName,
}

async fn exercise_damage() {
    for damage in [
        Damage::NoRun,
        Damage::OtherTask,
        Damage::OtherAgent,
        Damage::Finished,
        Damage::Onboarding,
        Damage::ProjectName,
    ] {
        let fixture = fixture().await;
        let project = fixture.served.key.clone();
        let mut claim = Seed::local("tsk_a", "agt_a", "running");
        match damage {
            Damage::NoRun | Damage::OtherTask | Damage::OtherAgent => claim.run = None,
            Damage::Finished => claim.run = Some("succeeded"),
            Damage::Onboarding | Damage::ProjectName => {}
        }
        seed_claims(&fixture.data, &project, &[claim]).await;
        let extra = match damage {
            Damage::OtherTask => Some(run_row("run_tsk_a", "tsk_other", "agt_a", "running", NOW)),
            Damage::OtherAgent => Some(run_row("run_tsk_a", "tsk_a", "agt_other", "running", NOW)),
            Damage::Onboarding => Some(setting("onboarding_completed", "\"yes\"")),
            Damage::ProjectName => Some(setting("project.name", "42")),
            Damage::NoRun | Damage::Finished => None,
        };
        store(&fixture.data, &project, extra.into_iter().collect()).await;
        let storage = open_storage(&fixture.data);
        for request in [state_get(), status_get()] {
            let reply = stored_view(
                &storage,
                &project,
                CallerKind::Cli,
                SessionMode::Normal,
                &request,
            )
            .await;
            // The state has no project name to read.
            if matches!(damage, Damage::ProjectName) && request.req.name() == "state.get" {
                assert!(reply.is_ok(), "{damage:?}");
                continue;
            }
            assert_failed(reply, ErrorCode::General, &format!("{damage:?}"));
        }
        storage.close().await.expect("the storage closes");
    }
}

#[test]
fn state_fails_on_a_damaged_claim_run_or_setting() {
    within(exercise_damage);
}

async fn exercise_empty_project() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let connection = session(CallerKind::Web, SessionMode::Normal);
    let owner_record = record(&connection, owner(&project), None);
    let asked = Cell::new(0);
    // A 1.0 state file written under the running owner, which no view reads.
    let mut decoy = default_state();
    decoy.onboarding_completed = Some(true);
    decoy.claimed.insert("tsk_file_only".into());
    std::fs::write(
        Paths::new(fixture.root.path()).state_path(),
        serde_json::to_vec(&decoy).expect("the decoy state serializes"),
    )
    .expect("the decoy state file is written");
    let read = async |request: RequestFrame3| {
        result(
            view(
                &project,
                &connection,
                Some(&owner_record),
                None,
                &request,
                &asked,
                |caller, work| runtime.read_active(caller, work),
            )
            .await,
        )
    };
    let expected = serde_json::to_value(expected_state(false)).expect("the state serializes");
    assert_eq!(read(state_get()).await, expected);
    let status = read(status_get()).await;
    assert_eq!(
        keys(&status),
        ["agents", "project_name", "state", "tasks"],
        "no count for the web"
    );
    assert_eq!(status["project_name"], "my-project");
    assert_eq!(status["agents"], json!([]));
    assert_eq!(named(&status["tasks"]), [(SEEDED_TASK.to_owned(), 1)]);
    assert_eq!(status["state"], expected);
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn an_empty_project_has_the_default_state() {
    within(exercise_empty_project);
}

/// A 1.0 state file and a second project with the same ids, neither of which
/// may show through.
async fn decoys(fixture: &Fixture) -> Vec<u8> {
    seed_claims(
        &fixture.data,
        "synthetic-other",
        &[
            Seed::local("tsk_a", "agt_a", "running"),
            Seed::local("tsk_foreign", "agt_foreign", "running"),
        ],
    )
    .await;
    let mut state = default_state();
    state.onboarding_completed = Some(true);
    state.claimed.insert("tsk_file_only".into());
    let bytes = serde_json::to_vec(&state).expect("the decoy state serializes");
    let path = Paths::new(fixture.root.path()).state_path();
    std::fs::write(path, &bytes).expect("the decoy state file is written");
    bytes
}

async fn exercise_no_file_state() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let bytes = decoys(&fixture).await;
    seed_claims(
        &fixture.data,
        &project,
        &[Seed::local("tsk_a", "agt_a", "preparing")],
    )
    .await;
    let storage = open_storage(&fixture.data);
    let state = result(
        stored_view(
            &storage,
            &project,
            CallerKind::Cli,
            SessionMode::Normal,
            &state_get(),
        )
        .await,
    );
    let mut expected = expected_state(false);
    expected.claimed.insert("tsk_a".into());
    assert_eq!(
        state,
        serde_json::to_value(expected).expect("the state serializes")
    );
    assert_eq!(
        std::fs::read(Paths::new(fixture.root.path()).state_path()).expect("the decoy remains"),
        bytes
    );
    storage.close().await.expect("the storage closes");
}

#[test]
fn state_never_reads_the_file_state() {
    within(exercise_no_file_state);
}

/// A view which cannot be read: unknown, as the standalone handlers answer.
fn assert_failed(reply: Result<ReadReply, ErrorBody>, code: ErrorCode, what: &str) {
    let error = reply.expect_err(what);
    assert_eq!(
        (error.code, error.execution),
        (code, Execution::Unknown),
        "{what}"
    );
}

/// A view which fails to be read answers as the standalone handlers answer a
/// state they cannot read: unknown, with the same code and sanitized text. A
/// categorised storage failure has no standalone counterpart and answers as
/// `read_error` does.
async fn exercise_failures() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let claim = Seed {
        task: "tsk_a",
        agent: "agt_a@peer",
        run: Some("running"),
        started: 0,
        sent: Sent::Unanswered("key-a"),
    };
    seed_claims(&fixture.data, &project, &[claim]).await;
    // The standalone daemon of the same invented project, and a 1.0 state file
    // it cannot read. No joined view reads that file.
    let legacy = legacy_handler(fixture.root.path()).await;
    std::fs::write(Paths::new(fixture.root.path()).state_path(), "{")
        .expect("write a damaged 1.0 state file");
    let storage = open_storage(&fixture.data);
    let connection = cli();
    let owner_record = record(&connection, owner(&project), None);
    let stored = async |storage: &SqliteStorage, request: &RequestFrame3| {
        stored_view(
            storage,
            &project,
            CallerKind::Cli,
            SessionMode::Normal,
            request,
        )
        .await
    };
    for request in [state_get(), status_get()] {
        result(stored(&storage, &request).await);
        let expected = standalone_failure(&legacy, &request).await;
        assert_eq!(
            (expected.code, expected.execution),
            (ErrorCode::General, Execution::Unknown)
        );
        let unavailable = ErrorBody::new(
            ErrorCode::StorageUnavailable,
            "storage unavailable",
            Execution::NotExecuted,
        )
        .with_hint("restart the daemon");
        assert_eq!(
            read_error(&StoreError::Backend(orch_core::Error::other(
                "storage_unavailable: invented"
            ))),
            unavailable
        );
        for (failure, answer) in [
            (
                "invented storage failure",
                ErrorBody::new(
                    expected.code,
                    "storage operation failed",
                    expected.execution,
                ),
            ),
            ("storage_unavailable: invented", unavailable),
        ] {
            let reply = view(
                &project,
                &connection,
                Some(&owner_record),
                None,
                &request,
                &Cell::new(0),
                |_, _| {
                    std::future::ready(Err(NativeReadError::Store(StoreError::Backend(
                        orch_core::Error::other(failure),
                    ))))
                },
            )
            .await;
            assert_eq!(reply.expect_err(failure), answer, "{failure}");
        }
    }
    storage.close().await.expect("the storage closes");
    drop(storage);

    offline!(&fixture.data, |tx| {
        let damaged = tx
            .execute("UPDATE peer_reservations SET agent_id='agt_other'", [])
            .expect("the reservation is damaged");
        assert_eq!(damaged, 1);
    });
    let storage = open_storage(&fixture.data);
    for request in [state_get(), status_get()] {
        let expected = standalone_failure(&legacy, &request).await;
        assert_eq!(expected.execution, Execution::Unknown);
        assert_eq!(
            stored(&storage, &request)
                .await
                .expect_err("a contradictory peer row"),
            ErrorBody::new(
                expected.code,
                "storage operation failed",
                expected.execution
            )
        );
    }
    storage.close().await.expect("the storage closes");
}

#[test]
fn joined_state_and_status_failures_match_the_standalone_handlers() {
    within(exercise_failures);
}

fn all_runs() -> Filter {
    Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    }
}

/// Reading a view gives out nothing, and a stopped owner leaves every row as it
/// was seeded.
async fn exercise_stop_and_reopen() {
    let fixture = fixture().await;
    let project = fixture.served.key.clone();
    let caller = owner(&project);
    // A second project under the same ids.
    let twins: Vec<Seed> = RUNNING_SET
        .iter()
        .map(|seed| Seed::local(seed.task, seed.agent, "running"))
        .collect();
    let other = owner("synthetic-other");
    let other_leases = seed_claims(&fixture.data, &other.project, &twins).await;
    // Every run row with its revision, which any change to the row raises.
    let storage = open_storage(&fixture.data);
    let other_runs = listed(&storage, &other.project, all_runs()).await;
    assert_eq!(other_runs.len(), twins.len());
    storage
        .close()
        .await
        .expect("the inspection storage closes");
    drop(storage);
    let (runtime, leases, mut seeded_runs) = start_claimed(&fixture, &RUNNING_SET).await;
    // Neither the start nor the seeding changed a run it found or wrote.
    seeded_runs.sort();
    let unchanged: Vec<(String, u64)> = RUNNING_SET.iter().map(|seed| (seed.run_id(), 1)).collect();
    assert_eq!(seeded_runs, unchanged);
    let connection = cli();
    let owner_record = record(&connection, caller.clone(), None);
    let asked = Cell::new(0);
    let first = result(
        view(
            &project,
            &connection,
            Some(&owner_record),
            None,
            &state_get(),
            &asked,
            |caller, work| runtime.read_active(caller, work),
        )
        .await,
    );
    stop_and_reopen(runtime, &fixture.data).await;

    let seeded: Vec<(String, u64)> = RUNNING_SET
        .iter()
        .map(|seed| (seed.task.to_owned(), 1))
        .collect();
    let mut expected = seeded.clone();
    expected.push((SEEDED_TASK.to_owned(), 1));
    expected.sort();
    let untouched = (expected, RUNNING_SET.len(), leases.len(), Some(false));
    let observed = async || {
        let (mut tasks, runs, leases, saved) = work_state(&fixture.data, &caller).await;
        tasks.sort();
        (tasks, runs, leases, saved)
    };
    assert_eq!(observed().await, untouched);
    // Saved dispatch is shared by both projects in this daemon.
    assert_eq!(
        work_state(&fixture.data, &other).await,
        (seeded, RUNNING_SET.len(), other_leases.len(), Some(false))
    );
    // Every intent and request key of both projects, at any id.
    {
        let directory =
            DataDir::acquire(&fixture.data, &holder()).expect("the stopped directory reopens");
        let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the invented database read-only");
        for name in [project.as_str(), other.project.as_str()] {
            let counts: (i64, i64) = db
                .query_row(
                    "SELECT (SELECT count(*) FROM intents WHERE project_id = ?1),
                            (SELECT count(*) FROM request_keys WHERE project_id = ?1)",
                    [name],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .expect("inspect the stored history of the invented project");
            assert_eq!(counts, (0, 0), "{name}");
        }
    }

    let storage = open_storage(&fixture.data);
    let mut runs = listed(&storage, &project, all_runs()).await;
    runs.sort();
    assert_eq!(runs, seeded_runs, "no run row changed");
    assert_eq!(
        listed(&storage, &other.project, all_runs()).await,
        other_runs,
        "no run row changed"
    );
    let snapshot = storage
        .read(caller.clone())
        .await
        .expect("the reopened database is read");
    assert_eq!(snapshot.read_leases().await.expect("leases"), leases);
    assert_eq!(snapshot.read_intent(1).await.expect("no intent"), None);
    drop(snapshot);
    let snapshot = storage
        .read(other.clone())
        .await
        .expect("the second project is read");
    assert_eq!(
        snapshot.read_leases().await.expect("its leases"),
        other_leases
    );
    assert_eq!(snapshot.read_intent(1).await.expect("no intent"), None);
    drop(snapshot);
    let again = result(
        stored_view(
            &storage,
            &project,
            CallerKind::Cli,
            SessionMode::Normal,
            &state_get(),
        )
        .await,
    );
    assert_eq!(again, first);

    // The same observation sees a row changed through storage.
    let snapshot = storage
        .read(caller.clone())
        .await
        .expect("the database is read");
    let row = snapshot
        .get(EntityKind::Task, SEEDED_TASK)
        .await
        .expect("the seeded task is read")
        .expect("the seeded task is stored");
    drop(snapshot);
    storage
        .transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.update(row.entity, row.revision)
        })
        .await
        .expect("the control row is rewritten");
    storage.close().await.expect("the control storage closes");
    drop(storage);
    assert_ne!(observed().await, untouched);
}

#[test]
fn state_survives_stop_and_reopen() {
    within(exercise_stop_and_reopen);
}
