#![cfg(target_os = "linux")]

use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};

use orch_core::remote::RemoteOutcome;
use orch_core::store::{
    Caller, Entity, EntityKind, Principal, UnitOfWork,
    finish::{RunFinish, TaskFinish},
    leases::{
        ClaimOutcome, ClaimedRunOutcome, Lease, NewLease,
        restart::{
            ExecutionIdentity, PeerAction, PeerAuthority, PeerLink, PeerReservation,
            PeerReservationRecord, PeerReservationState, PeerTransition, RestartBinding,
            RestartSession,
        },
    },
};
use orch_core::test_support::{make_run, make_task};
use orch_domain::{RunStatus, TaskProof, TaskStatus};
use orch_engine::{
    container::{EngineSeams, NativeRuntime},
    peer_facade::PeerFacade,
};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    process::EnvSnapshot,
};

/// A facade over storage of its own, in a new project that starts nothing.
async fn facade() -> (tempfile::TempDir, NativeRuntime, Caller) {
    let root = tempfile::tempdir().expect("new synthetic project");
    let path = root.path();
    orch_core::test_support::assert_hermetic(path);
    fs::create_dir(path.join(".orchestry")).expect("project metadata");
    let image = path.join("unused-image");
    fs::write(&image, "This fixture never starts a process").expect("unused image");
    fs::set_permissions(&image, fs::Permissions::from_mode(0o500)).expect("private image");
    let data = DataDir::acquire(
        &path.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "unused-image".into(),
        },
    )
    .expect("private data lock");
    let caller = Caller {
        project: "late-result".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    };
    let runtime = NativeRuntime::build(
        path.into(),
        Arc::new(data),
        caller.clone(),
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), path.as_os_str().into())],
            forced: vec![],
        },
        EngineSeams {
            global_config_path: Some(path.join("global.yml")),
            ..EngineSeams::default()
        },
    )
    .await
    .expect("construct inactive facade");
    (root, runtime, caller)
}

#[tokio::test]
async fn an_outcome_without_a_lease_changes_nothing() {
    let (_root, runtime, caller) = facade().await;
    runtime
        .write(
            caller.clone(),
            Box::new(|unit| {
                for (task_id, run_id, is_closed) in [
                    ("tsk_closed", "run_closed", true),
                    ("tsk_leased", "run_leased", false),
                ] {
                    let mut task = make_task();
                    task.id = task_id.into();
                    task.status = if is_closed {
                        TaskStatus::Done
                    } else {
                        TaskStatus::InProgress
                    };
                    if is_closed {
                        task.proof = Some(TaskProof {
                            branch: Some("orch/synthetic".into()),
                            ..Default::default()
                        });
                    }
                    let mut run = make_run();
                    run.id = run_id.into();
                    run.task_id = task.id.clone();
                    run.agent_id = "agent@worker".into();
                    run.status = if is_closed {
                        RunStatus::Succeeded
                    } else {
                        RunStatus::Running
                    };
                    if is_closed {
                        run.finished_at = Some(run.started_at.clone());
                    }
                    unit.create(Entity::Task(Box::new(task)))?;
                    unit.create(Entity::Run(Box::new(run)))?;
                }
                Ok(())
            }),
        )
        .await
        .expect("fixture write receipt")
        .result
        .expect("fixture committed");

    let evidence = || {
        runtime.read(caller.clone(), |snapshot| {
            Box::pin(async move {
                (
                    snapshot
                        .get(EntityKind::Task, "tsk_closed")
                        .await
                        .expect("read closed task")
                        .expect("task"),
                    snapshot
                        .get(EntityKind::Run, "run_closed")
                        .await
                        .expect("read closed run")
                        .expect("run"),
                    snapshot.read_leases().await.expect("read leases"),
                )
            })
        })
    };
    let before = evidence().await.expect("baseline snapshot");
    let owner = runtime.owner();
    for _ in 0..2 {
        assert!(
            owner
                .lookup_reservation("controller", "worker", "run_closed")
                .await
                .expect("late outcome has no lease or live binding")
                .is_none()
        );
    }
    assert_eq!(evidence().await.expect("snapshot after discard"), before);

    runtime
        .write(
            caller.clone(),
            Box::new(|unit| {
                assert!(matches!(
                    unit.claim_lease(
                        &NewLease {
                            task: "tsk_leased".into(),
                            run: "run_leased".into(),
                            agent: "agent@worker".into(),
                        },
                        0
                    )?,
                    ClaimOutcome::Granted(_)
                ));
                Ok(())
            }),
        )
        .await
        .expect("lease receipt")
        .result
        .expect("lease stored");
    let before = evidence().await.expect("lease control snapshot");
    assert!(
        owner
            .lookup_reservation("controller", "worker", "run_leased")
            .await
            .expect_err("a stored lease forbids late classification")
            .to_string()
            .contains("stored lease")
    );
    assert_eq!(evidence().await.expect("snapshot after refusal"), before);
    drop(owner);
    runtime.shutdown().await;
}

const WORKER_SESSION: &str = "worker:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

async fn write<T: Send + 'static>(
    runtime: &NativeRuntime,
    caller: &Caller,
    body: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<T> + Send + 'static,
) -> T {
    let (sent, value) = std::sync::mpsc::channel();
    runtime
        .write(
            caller.clone(),
            Box::new(move |unit| {
                sent.send(body(unit)?).expect("the caller is waiting");
                Ok(())
            }),
        )
        .await
        .expect("fixture write receipt")
        .result
        .expect("fixture committed");
    value.try_recv().expect("the committed value")
}

async fn session(runtime: &NativeRuntime, caller: &Caller) -> RestartSession {
    // Construction began the one session this ownership admits.
    write(runtime, caller, |unit| unit.get_restart_session())
        .await
        .expect("the runtime's session")
}

/// One claimed attempt, `run_<name>` of `tsk_<name>`.
async fn attempt(runtime: &NativeRuntime, caller: &Caller, name: &'static str) -> Lease {
    write(runtime, caller, move |unit| {
        let mut task = make_task();
        task.id = format!("tsk_{name}");
        task.status = TaskStatus::InProgress;
        task.attempts = 1;
        let mut run = make_run();
        run.id = format!("run_{name}");
        run.task_id = task.id.clone();
        run.agent_id = format!("{name}@worker");
        unit.create(Entity::Task(Box::new(task)))?;
        let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)? else {
            panic!("the synthetic claim is held")
        };
        Ok(lease)
    })
    .await
}

fn reservation(lease: &Lease, session: &RestartSession) -> PeerReservation {
    PeerReservation {
        lease: lease.clone(),
        session: session.sequence,
        controller_id: "controller".into(),
        alias: "worker".into(),
        execution_key: lease.run.clone(),
    }
}

fn peer_v2(key: &str) -> ExecutionIdentity {
    ExecutionIdentity::PeerV2 {
        controller_id: "controller".into(),
        alias: "worker".into(),
        execution_key: key.into(),
        worker_task_id: "tsk_mirror".into(),
        session: WORKER_SESSION.into(),
    }
}

async fn reserve(
    runtime: &NativeRuntime,
    caller: &Caller,
    session: &RestartSession,
    row: &PeerReservation,
) {
    let (session, row) = (session.clone(), row.clone());
    write(runtime, caller, move |unit| {
        unit.reserve_peer(&session, &row)?;
        Ok(())
    })
    .await;
}

/// The storage's own issuer and a link on it, as a transport holds them.
/// Dropping either revokes every proof, so both live until the write is done.
struct Custody {
    link: Box<dyn PeerLink>,
    _issuer: Box<dyn PeerAuthority>,
}

/// Confirm the `Reserve` proof the next binding of this attempt needs.
fn custody(
    runtime: &NativeRuntime,
    caller: &Caller,
    session: &RestartSession,
    lease: &Lease,
    key: &str,
) -> Custody {
    let issuer = runtime.take_issuer().expect("the one issuer");
    let link = issuer.link("worker").expect("synthetic link");
    link.challenge(PeerTransition {
        project: caller.project.clone(),
        current: session.clone(),
        prior: None,
        lease: lease.clone(),
        evidence: peer_v2(key),
        action: PeerAction::Reserve,
    })
    .expect("challenge")
    .confirm()
    .expect("confirm");
    Custody {
        link,
        _issuer: issuer,
    }
}

async fn bind(
    runtime: &NativeRuntime,
    caller: &Caller,
    session: &RestartSession,
    row: &PeerReservation,
) {
    let held = custody(runtime, caller, session, &row.lease, &row.execution_key);
    let (session, row) = (session.clone(), row.clone());
    write(runtime, caller, move |unit| {
        unit.bind_peer(&session, &row, &peer_v2(&row.execution_key))
    })
    .await;
    held.link.invalidate();
}

/// Close as cancelled: the lease ends, the row and any binding stay.
async fn close(
    runtime: &NativeRuntime,
    caller: &Caller,
    session: &RestartSession,
    row: &PeerReservation,
) {
    let (session, row) = (session.clone(), row.clone());
    write(runtime, caller, move |unit| {
        let stored = unit
            .get(EntityKind::Task, &row.lease.task)?
            .expect("the claimed task");
        let Entity::Task(mut task) = stored.entity else {
            panic!("task")
        };
        task.status = TaskStatus::Cancelled;
        let (outcome, result) = RemoteOutcome::Cancelled {
            reason: "synthetic".into(),
        }
        .finish_fields("2026-12-31T00:00:00Z".into());
        unit.close_peer(
            &session,
            &row,
            &RunFinish {
                run: row.lease.run.clone(),
                lineage: row.lease.lineage.clone(),
                epoch: row.lease.epoch,
                outcome,
                result,
                usage: Default::default(),
                task: Some(TaskFinish {
                    next: *task,
                    expected: stored.revision,
                }),
                agent: None,
                retry: None,
                totals: Default::default(),
                remove_workspace: false,
            },
            1,
        )?;
        Ok(())
    })
    .await;
}

/// Lease, reservation and entity rows the late lookup could have touched.
async fn durable(runtime: &NativeRuntime, caller: &Caller, keys: &[&str]) -> String {
    let keys: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
    runtime
        .read(caller.clone(), move |snapshot| {
            Box::pin(async move {
                let leases = snapshot.read_leases().await.expect("read leases");
                let mut rows = Vec::new();
                for key in &keys {
                    rows.push(
                        snapshot
                            .read_peer_reservation("worker", key)
                            .await
                            .expect("read reservation"),
                    );
                }
                let mut records = Vec::new();
                for key in &keys {
                    let name = key.trim_start_matches("run_");
                    for (kind, id) in [
                        (EntityKind::Task, format!("tsk_{name}")),
                        (EntityKind::Run, key.clone()),
                    ] {
                        records.push(snapshot.get(kind, &id).await.expect("read record"));
                    }
                }
                format!("{leases:?} {rows:?} {records:?}")
            })
        })
        .await
        .expect("durable snapshot")
}

async fn binding(
    runtime: &NativeRuntime,
    caller: &Caller,
    task: &'static str,
) -> Option<RestartBinding> {
    write(runtime, caller, move |unit| unit.get_restart_binding(task)).await
}

async fn addressed_reservation(
    runtime: &NativeRuntime,
    caller: &Caller,
    key: &'static str,
) -> Option<PeerReservationRecord> {
    runtime
        .read(caller.clone(), move |snapshot| {
            Box::pin(async move { snapshot.read_peer_reservation("worker", key).await })
        })
        .await
        .expect("open a snapshot for the addressed reservation")
        .expect("read the addressed reservation")
}

async fn refusal(runtime: &NativeRuntime, controller: &str, key: &str) -> String {
    runtime
        .owner()
        .lookup_reservation(controller, "worker", key)
        .await
        .expect_err("a refusal, not an absence")
        .to_string()
}

async fn state(runtime: &NativeRuntime, key: &str) -> Option<PeerReservationState> {
    runtime
        .owner()
        .lookup_reservation("controller", "worker", key)
        .await
        .expect("a classification")
        .map(|record| record.state)
}

#[tokio::test]
async fn an_open_row_is_returned_and_another_controllers_row_is_refused() {
    let (_root, runtime, caller) = facade().await;
    let session = session(&runtime, &caller).await;
    let lease = attempt(&runtime, &caller, "open").await;
    let row = reservation(&lease, &session);
    reserve(&runtime, &caller, &session, &row).await;
    let before = durable(&runtime, &caller, &["run_open"]).await;
    assert_eq!(
        state(&runtime, "run_open").await,
        Some(PeerReservationState::Uncertain)
    );
    assert!(
        refusal(&runtime, "other", "run_open")
            .await
            .contains("controller differs")
    );
    assert_eq!(durable(&runtime, &caller, &["run_open"]).await, before);

    bind(&runtime, &caller, &session, &row).await;
    let before = durable(&runtime, &caller, &["run_open"]).await;
    assert_eq!(
        state(&runtime, "run_open").await,
        Some(PeerReservationState::Bound)
    );
    assert_eq!(durable(&runtime, &caller, &["run_open"]).await, before);
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_closed_row_keeps_its_old_binding_and_a_stored_lease_refuses_it() {
    let (_root, runtime, caller) = facade().await;
    let session = session(&runtime, &caller).await;
    let lease = attempt(&runtime, &caller, "closed").await;
    let row = reservation(&lease, &session);
    reserve(&runtime, &caller, &session, &row).await;
    bind(&runtime, &caller, &session, &row).await;
    close(&runtime, &caller, &session, &row).await;
    let retained = binding(&runtime, &caller, "tsk_closed").await;
    assert!(retained.is_some(), "the close left the old binding");
    let addressed = addressed_reservation(&runtime, &caller, "run_closed").await;
    assert_eq!(
        addressed.as_ref().map(|record| record.state),
        Some(PeerReservationState::Closed)
    );
    let before = durable(&runtime, &caller, &["run_closed"]).await;
    assert_eq!(
        state(&runtime, "run_closed").await,
        Some(PeerReservationState::Closed)
    );
    assert!(
        refusal(&runtime, "other", "run_closed")
            .await
            .contains("controller differs")
    );
    assert_eq!(durable(&runtime, &caller, &["run_closed"]).await, before);
    assert_eq!(binding(&runtime, &caller, "tsk_closed").await, retained);
    assert_eq!(
        addressed_reservation(&runtime, &caller, "run_closed").await,
        addressed
    );

    // A lease of the closed run, expired long ago, still forbids it.
    write(&runtime, &caller, |unit| {
        assert!(matches!(
            unit.claim_lease(
                &NewLease {
                    task: "tsk_again".into(),
                    run: "run_closed".into(),
                    agent: "again@worker".into(),
                },
                0
            )?,
            ClaimOutcome::Granted(_)
        ));
        Ok(())
    })
    .await;
    let before = durable(&runtime, &caller, &["run_closed"]).await;
    let binding_before_refusal = binding(&runtime, &caller, "tsk_closed").await;
    let row_before_refusal = addressed_reservation(&runtime, &caller, "run_closed").await;
    assert!(
        refusal(&runtime, "controller", "run_closed")
            .await
            .contains("stored lease")
    );
    assert_eq!(durable(&runtime, &caller, &["run_closed"]).await, before);
    assert_eq!(
        binding(&runtime, &caller, "tsk_closed").await,
        binding_before_refusal
    );
    assert_eq!(
        addressed_reservation(&runtime, &caller, "run_closed").await,
        row_before_refusal
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn an_absent_row_is_refused_only_while_its_binding_is_live() {
    let (_root, runtime, caller) = facade().await;
    let session = session(&runtime, &caller).await;
    let lease = attempt(&runtime, &caller, "bound").await;

    let (current, held) = (session.clone(), lease.clone());
    write(&runtime, &caller, move |unit| {
        let v1 = ExecutionIdentity::Peer {
            alias: "worker".into(),
            execution_key: "exec_live".into(),
            session: WORKER_SESSION.into(),
        };
        assert!(
            unit.reserve_restart_binding(&current, &held, &v1).is_err(),
            "no storage operation writes a v1 peer binding"
        );
        Ok(())
    })
    .await;

    let proof = custody(&runtime, &caller, &session, &lease, "exec_live");
    let held = lease.clone();
    write(&runtime, &caller, move |unit| {
        unit.reserve_restart_binding(&session, &held, &peer_v2("exec_live"))
    })
    .await;
    proof.link.invalidate();
    let before = durable(&runtime, &caller, &["run_bound"]).await;
    let live = binding(&runtime, &caller, "tsk_bound").await;
    assert_eq!(
        live.as_ref().map(|binding| &binding.evidence),
        Some(&peer_v2("exec_live"))
    );
    assert!(
        addressed_reservation(&runtime, &caller, "exec_live")
            .await
            .is_none()
    );
    assert!(
        addressed_reservation(&runtime, &caller, "exec_other")
            .await
            .is_none()
    );
    assert!(
        refusal(&runtime, "controller", "exec_live")
            .await
            .contains("live binding")
    );
    assert_eq!(state(&runtime, "exec_other").await, None);
    assert_eq!(durable(&runtime, &caller, &["run_bound"]).await, before);
    assert_eq!(binding(&runtime, &caller, "tsk_bound").await, live);
    assert!(
        addressed_reservation(&runtime, &caller, "exec_live")
            .await
            .is_none()
    );
    assert!(
        addressed_reservation(&runtime, &caller, "exec_other")
            .await
            .is_none()
    );

    // The retained binding of a released lease is history, not custody.
    write(&runtime, &caller, move |unit| {
        unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
        assert!(unit.get_restart_binding(&lease.task)?.is_some());
        Ok(())
    })
    .await;
    let before = durable(&runtime, &caller, &["run_bound"]).await;
    let retained = binding(&runtime, &caller, "tsk_bound").await;
    assert_eq!(retained, live);
    assert!(
        addressed_reservation(&runtime, &caller, "exec_live")
            .await
            .is_none()
    );
    assert_eq!(state(&runtime, "exec_live").await, None);
    assert_eq!(durable(&runtime, &caller, &["run_bound"]).await, before);
    assert_eq!(binding(&runtime, &caller, "tsk_bound").await, retained);
    assert!(
        addressed_reservation(&runtime, &caller, "exec_live")
            .await
            .is_none()
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn an_unrelated_preparing_lease_fails_an_absent_lookup_closed() {
    let (_root, runtime, caller) = facade().await;
    let session = session(&runtime, &caller).await;
    let lease = attempt(&runtime, &caller, "closed").await;
    let row = reservation(&lease, &session);
    reserve(&runtime, &caller, &session, &row).await;
    close(&runtime, &caller, &session, &row).await;
    attempt(&runtime, &caller, "preparing").await;
    let keys = ["run_closed", "run_preparing"];
    let before = durable(&runtime, &caller, &keys).await;
    // Discovery cannot be complete, so absence is not proven.
    refusal(&runtime, "controller", "run_unknown").await;
    // A closed row does not depend on discovery.
    assert_eq!(
        state(&runtime, "run_closed").await,
        Some(PeerReservationState::Closed)
    );
    assert_eq!(durable(&runtime, &caller, &keys).await, before);
    runtime.shutdown().await;
}
